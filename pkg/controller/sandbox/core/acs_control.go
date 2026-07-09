package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/openkruise/agents/pkg/agent-runtime/storages"
	"github.com/openkruise/agents/pkg/features"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	"github.com/openkruise/agents/pkg/utils/sidecarutils"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/configuration"
	"github.com/openkruise/agents/pkg/utils/expectations"
	"github.com/openkruise/agents/pkg/utils/inplaceupdate"
	"github.com/openkruise/agents/pkg/utils/tracing"
)

// 定义ACS控制器的操作阶段
const (
	// Patch操作（统一一个 Phase，不再按业务子类型细分）
	AcsPatch = "ACS-Patch"

	// Pod操作
	AcsCreatePod = "ACS-Create-Pod"
	AcsDeletePod = "ACS-Delete-Pod"
	AcsPausePod  = "ACS-Pause-Pod"
	AcsResumePod = "ACS-Resume-Pod"

	// 初始化操作（agent runtime 初始化，post-resume 与 post-upgrade 共用）
	AcsAgentRuntimeInit = "ACS-Agent-Runtime-Init"
)

const (
	AcsControlName                   = "acs"
	SandboxPodNotFoundMsg            = "Sandbox Pod Not Found"
	SandboxPausedReasonPausedSucceed = "PauseSucceed"
)

var (
	// 对于 2026.3.5 之前创建的 sandbox，保持使用 normalPausing 逻辑
	// 使用上海时间（UTC+8）
	loc, _     = time.LoadLocation("Asia/Shanghai")
	cutoffTime = time.Date(2026, 3, 5, 0, 0, 0, 0, loc)
)

type acsControl struct {
	client.Client
	recorder             record.EventRecorder
	inplaceUpdateControl *inplaceupdate.InPlaceUpdateControl
	rateLimiter          *RateLimiter
	lifecycleHookFunc    LifecycleHookFunc
	initializer          SandboxInitializer
	// podControl drives the actual Pod creation flow (CA bundle ensure, generate,
	// checkpoint delta apply, scale expectation, k8s create). ACS plugs its own
	// generator via NewPodControl below so that all the cross-cutting concerns
	// stay shared with the community CommonControl path.
	podControl        *PodControl
	checkpointControl *CheckpointControl
	recycleControl    *SandboxRecycleControl
}

func NewAcsControl(args SandboxControlArgs) SandboxControl {
	// 初始化 trace 日志文件（内部会检查 SandboxTraceLogGate 以决定是否真正打开文件）。
	// sync.Once 保证多次调用只生效一次。
	tracing.InitTraceFile()
	control := &acsControl{
		Client:               args.Client,
		recorder:             args.Recorder,
		rateLimiter:          args.RateLimiter,
		inplaceUpdateControl: inplaceupdate.NewInPlaceUpdateControl(args.Client, AcsGeneratePatchBodyFunc),
		lifecycleHookFunc:    ExecuteLifecycleHook,
		initializer: &defaultSandboxInitializer{
			client:          args.Client,
			apiReader:       args.APIReader,
			storageRegistry: storages.NewStorageProvider(),
			recorder:        args.Recorder,
		},
		checkpointControl: args.CheckpointControl,
	}
	if control.checkpointControl == nil {
		control.checkpointControl = NewCheckpointControl(args.Client, args.Recorder)
	}
	control.inplaceUpdateControl = inplaceupdate.NewInPlaceUpdateControl(control.Client, AcsGeneratePatchBodyFunc)
	// Build a dedicated PodControl whose generator wraps GenerateAcsPodFromSandbox
	// (ACS-specific customization + cache-backed sidecar injection) and adds
	// resume-only annotations when transitioning into the Resuming phase.
	recycleConfig := args.RecycleConfig
	if recycleConfig.Recycler == nil {
		recycleConfig.Recycler = NewAcsPodResetRecycler(args.Client)
	}
	control.recycleControl = NewSandboxRecycleControl(args.Client, args.Recorder, recycleConfig)
	control.podControl = NewPodControl(args.Client, args.Recorder, func(ctx context.Context, gargs PodGenerateArgs) (*corev1.Pod, error) {
		pod, err := GenerateAcsPodFromSandbox(ctx, gargs)
		if err != nil {
			return nil, err
		}
		if gargs.NewStatus != nil && gargs.NewStatus.Phase == agentsv1alpha1.SandboxResuming {
			utils.InjectResumedPod(gargs.Box, pod)
		}
		return pod, nil
	})
	return control
}

func (r *acsControl) EnsureSandboxRecycled(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	return r.recycleControl.ensureSandboxRecycled(ctx, args)
}

func (r *acsControl) EnsureSandboxRunning(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 如果 Pod 不存在，首先需要创建 Pod
	if pod == nil {
		if requeueAfter, shouldReturn := r.rateLimiter.getRateLimitDuration(ctx, pod, box); shouldReturn {
			return requeueAfter, nil
		}
		if box.Annotations[utils.SandboxAnnotationDisablePodCreation] == utils.True {
			klog.InfoS("pod creation disabled", "sandbox", klog.KObj(box))
			return 0, nil
		}
		// Delegate to the shared PodControl: CA bundle ensure, generator (ACS-specific
		// customization + resume injection wired up in NewAcsControl), checkpoint
		// delta apply, scale expectation, and k8s create are all handled inside.
		_, err := r.podControl.CreatePod(ctx, CreatePodArgs{Box: box, NewStatus: newStatus})
		return 0, err
	}

	if pod.Status.Phase == corev1.PodRunning || utils.NeedsBypassSandbox(pod) {
		// Sandbox 托管 Pod 进入到 Running 才会使 Sandbox 进入 Running 阶段
		// 旁路 Sandbox Pod 由于状态不可预测，将会尽快使 Sandbox 进入 Running 阶段
		newStatus.Phase = agentsv1alpha1.SandboxRunning
		syncSandboxStatusFromPod(pod, newStatus)
		//同步 ACS 相关配置
		syncAcsInfoFromPod(pod, newStatus)
	}
	return 0, nil
}

func (r *acsControl) EnsureSandboxUpdated(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// Running 状态如果 Pod 不在了，应该是异常情况。
	if pod == nil {
		newStatus.Phase = agentsv1alpha1.SandboxFailed
		newStatus.Message = SandboxPodNotFoundMsg
		return nil
	}

	// If RuntimeInitialized is pending (set during resume), wait for Pod Ready then run Initialize
	initCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.RuntimeInitialized))
	if initCond != nil && initCond.Status != metav1.ConditionTrue {
		pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
		if pCond == nil || pCond.Status != corev1.ConditionTrue {
			klog.InfoS("Waiting for pod ready before initialization", "sandbox", klog.KObj(box))
			return nil
		}
		if err := r.TraceOperation(ctx, AcsAgentRuntimeInit, box, func() error {
			return r.initializer.Initialize(ctx, box, newStatus)
		}); err != nil {
			return err
		}
	}

	// For non-Recreate upgrade policy (e.g., sandbox-manager triggered inplace update via annotation),
	// perform inplace update directly without entering the full upgrade lifecycle (PreUpgrade -> UpgradePod -> PostUpgrade).
	if box.Spec.UpgradePolicy == nil || box.Spec.UpgradePolicy.Type != agentsv1alpha1.SandboxUpgradePolicyRecreate {
		done, err := r.handleInplaceUpdateSandbox(ctx, args)
		if err != nil {
			return err
		} else if !done {
			return nil
		}
	}
	syncSandboxStatusFromPod(pod, newStatus)
	//同步 ACS 相关配置
	syncAcsInfoFromPod(pod, newStatus)
	return nil
}

func (r *acsControl) EnsureSandboxPaused(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 2026.3.5 号之前sandbox没有挂载checkpoint盘，因此，不能使用二合一的休眠/唤醒方式。需要默认走深休眠模式，参考如下文档：
	// https://alidocs.dingtalk.com/i/nodes/YMyQA2dXW7gYo6MzcMdgRA71WzlwrZgb?cid=234740840%3A4867279259&utm_source=im&utm_scene=person_space&iframeQuery=utm_medium%3Dportal_recent%26utm_source%3Dportal&utm_medium=im_card&corpId=dingd8e1123006514592
	if !utilfeature.DefaultFeatureGate.Enabled(features.FastResumingGate) || box.CreationTimestamp.Time.Before(cutoffTime) {
		return r.normalPausing(ctx, args)
	}

	cond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionPaused))
	if cond == nil {
		cond = &metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionPaused),
			Status:             metav1.ConditionFalse,
			Reason:             agentsv1alpha1.SandboxPausedReasonPausing,
			LastTransitionTime: metav1.Now(),
		}
		utils.SetSandboxCondition(newStatus, *cond)
		// Clean up checkpoint info on first entry into paused state
		// Fallback: normally no checkpoint delta should exist at this point
		r.checkpointControl.Cleanup(ctx, box)
	}

	// 这种阶段如果 Pod 不存在，是异常情况。
	if pod == nil && cond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
		klog.InfoS("sandbox pod is nil in paused phase, which is abnormal", "sandbox", klog.KObj(box), "condition", utils.DumpJson(cond))
		newStatus.Phase = agentsv1alpha1.SandboxFailed
		newStatus.Message = SandboxPodNotFoundMsg
		return nil
	}

	// paused 阶段将 ready 设置为 false
	if rCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady)); rCond != nil && rCond.Status == metav1.ConditionTrue {
		rCond.Status = metav1.ConditionFalse
		rCond.LastTransitionTime = metav1.Now()
		utils.SetSandboxCondition(newStatus, *rCond)
	}

	// Validate images and create pod-info checkpoint before deletion
	if rejected := r.checkpointControl.AssumePodCheckpointed(ctx, pod, box, newStatus, cond); rejected {
		return nil
	}
	// checkpoint 成功之后需要进行 Pause 操作
	if cond.Reason == agentsv1alpha1.SandboxPausedReasonCheckpointSucceeded {
		cond.Reason = agentsv1alpha1.SandboxPausedReasonSetPause
	}

	var err error
	switch cond.Reason {
	case agentsv1alpha1.SandboxPausedReasonSetPause:
		// 如果不包含 pause 涉及的annotations，需要 patch 上
		if !isContainPodPausedAnnotations(pod) {
			clone := pod.DeepCopy()
			// pause sandbox时默认加上 hibernate，保证可以走二合一模式
			body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s","%s":"%s"}}}`,
				utils.PodAnnotationSandboxPause, utils.True, utils.PodAnnotationPauseMode, utils.PodAnnotationHibernateMode)
			err = r.TraceOperation(ctx, AcsPausePod, pod, func() error {
				return r.Patch(ctx, clone, client.RawPatch(types.StrategicMergePatchType, []byte(body)))
			})
			if err != nil {
				klog.ErrorS(err, "patch pod paused annotation failed",
					"sandbox", klog.KObj(box), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
				return err
			}
			klog.InfoS("patch pod paused annotations success",
				"sandbox", klog.KObj(box), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return nil
		}

		podCond := utils.GetPodCondition(&pod.Status, utils.PodConditionContainersPaused)
		if podCond == nil || podCond.Status == corev1.ConditionFalse {
			klog.InfoS("sandbox is pausing", "sandbox", klog.KObj(box))
			return nil
		} else {
			cond.Reason = SandboxPausedReasonPausedSucceed
			// 基于虚拟化的方案，管控会直接上报Reason=PauseReleased，需要直接走删除Pod的逻辑
			if isPodReleasedAfterPaused(pod, podCond) {
				klog.InfoS("pod is released during SetPause, skip PauseSucceed and delete it directly", "sandbox", klog.KObj(box))
				cond.Reason = agentsv1alpha1.SandboxPausedReasonDeletePod
				r.deletePodAndReserveInstance(ctx, pod)
			}
			cond.Status = metav1.ConditionTrue
			utils.SetSandboxCondition(newStatus, *cond)
		}

	case SandboxPausedReasonPausedSucceed:
		podCond := utils.GetPodCondition(&pod.Status, utils.PodConditionContainersPaused)
		// 底层实例被释放，需要删除 Pod
		// 底层状态上报的问题：https://project.aone.alibaba-inc.com/v2/project/2007386/bug/80694173#
		// 0328 二合一/新算力 E2E 测试失败分析
		if isPodReleasedAfterPaused(pod, podCond) {
			klog.InfoS("pod is released, and delete it", "sandbox", klog.KObj(box))
			cond.Reason = agentsv1alpha1.SandboxPausedReasonDeletePod
			utils.SetSandboxCondition(newStatus, *cond)
		}

	case agentsv1alpha1.SandboxPausedReasonDeletePod:
		// 语法糖模式，关闭 Pod 生命周期管理则跳过 Pod 删除阶段
		if box.Annotations[utils.SandboxAnnotationDisablePodDeletion] == utils.True {
			cond.Status = metav1.ConditionTrue
			utils.SetSandboxCondition(newStatus, *cond)
			return nil
		}
		// Pod 删除完成，休眠完成
		if pod == nil {
			return nil
		}
		// Pod 删除未完成，等待
		if !pod.DeletionTimestamp.IsZero() {
			klog.InfoS("Sandbox wait pod paused", "sandbox", klog.KObj(box))
			return nil
		}
		// 删除之前需要先 patch reserved 标，保证底层不删除实例
		return r.deletePodAndReserveInstance(ctx, pod)
	}
	return nil
}

// deletePodAndReserveInstance 删除 pod 但是保留 ACS Instance 底层实例
func (r *acsControl) deletePodAndReserveInstance(ctx context.Context, pod *corev1.Pod) error {
	// 删除之前需要先 patch reserved 标，保证底层不删除实例
	if value, ok := pod.Annotations[utils.PodAnnotationReserveInstance]; !ok || value != utils.True {
		clone := pod.DeepCopy()
		body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, utils.PodAnnotationReserveInstance, utils.True)
		err := r.TraceOperation(ctx, AcsPatch, pod, func() error {
			return r.Patch(ctx, clone, client.RawPatch(types.StrategicMergePatchType, []byte(body)))
		})
		if err != nil {
			klog.ErrorS(err, "patch pod reserved annotation failed",
				"pod", klog.KObj(pod), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return err
		}
		klog.InfoS("patch pod reserved annotations success", "pod", klog.KObj(pod))
		pod = clone
	}
	// 删除 Pod
	err := r.TraceOperationTreatNotFoundAsSuccess(ctx, AcsDeletePod, pod, func() error {
		return r.Delete(ctx, pod)
	})
	if err != nil && !errors.IsNotFound(err) {
		klog.ErrorS(err, "Delete pod failed", "pod", klog.KObj(pod))
		return err
	}
	klog.InfoS("Delete pod and reserve instance success", "pod", klog.KObj(pod))
	return nil
}

func (r *acsControl) EnsureSandboxResumed(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 2026.3.5 号之前sandbox没有挂载checkpoint盘，因此，不能使用二合一的休眠/唤醒方式。需要默认走深休眠模式，参考如下文档：
	// https://alidocs.dingtalk.com/i/nodes/YMyQA2dXW7gYo6MzcMdgRA71WzlwrZgb?cid=234740840%3A4867279259&utm_source=im&utm_scene=person_space&iframeQuery=utm_medium%3Dportal_recent%26utm_source%3Dportal&utm_medium=im_card&corpId=dingd8e1123006514592
	if !utilfeature.DefaultFeatureGate.Enabled(features.FastResumingGate) || box.CreationTimestamp.Time.Before(cutoffTime) {
		return r.normalResuming(ctx, args)
	}
	if pod != nil && !pod.DeletionTimestamp.IsZero() {
		return nil
	}

	var err error
	// 底层实例已经释放，深休眠场景。先创建Pod，再 resume Pod
	if pod == nil {
		if box.Annotations[utils.SandboxAnnotationDisablePodCreation] == utils.True {
			klog.InfoS("pod creation disabled", "sandbox", klog.KObj(box))
			return nil
		}
		delta := r.checkpointControl.GetPodTemplateDelta(ctx, box)
		// Delegate to the shared PodControl: CA bundle ensure, generator (ACS-specific
		// customization + resume injection wired up in NewAcsControl), checkpoint
		// delta apply, scale expectation, and k8s create are all handled inside.
		if pod, err = r.podControl.CreatePod(ctx, CreatePodArgs{Box: box, NewStatus: newStatus, PodTemplateDelta: delta}); err != nil {
			return err
		}
	}

	ResourceVersionExpectations.Observe(pod)
	if isSatisfied, unsatisfiedDuration := ResourceVersionExpectations.IsSatisfied(pod); !isSatisfied {
		if unsatisfiedDuration < expectations.ExpectationTimeout {
			klog.InfoS("Not satisfied resourceVersion for Pod, wait for cache event", "pod", klog.KObj(pod))
			return nil
		}
		klog.InfoS("ResourceVersionExpectations unsatisfied overtime for Pod, wait for cache event timeout", "timeout", unsatisfiedDuration)
		ResourceVersionExpectations.Delete(pod)
	}

	// ACS场景Resume逻辑如下：
	// 1. 创建Pod带上 podInfo 中记录的 annotations、labels
	// 2. 创建 Pod 增加一个额外的 annotations ops.alibabacloud.com/recreating
	// 3. vk reconcile 时对于 annotations ops.alibabacloud.com/recreating 的Pod会跳过，不会处理
	// 4. sandbox-controller 创建Pod之后，立马 patch pod.status.condition[ContainersPaused]=true，并且去掉 pod annotations ops.alibabacloud.com/recreating
	// 5. vk 看到上述Pod，pod.status.condition[ContainersPaused]=true 并且 没有 annotations ops.alibabacloud.com/recreating 会直接调用 plm resume 接口
	if v, ok := pod.Annotations[utils.PodAnnotationPodRecreating]; ok && v == utils.True {
		return r.resumeAcsPod(ctx, pod)
	}

	// 底层实例没有释放，浅休眠场景，直接 resume Pod
	if value, ok := pod.Annotations[utils.PodAnnotationSandboxPause]; ok && value == utils.True {
		clone := pod.DeepCopy()
		body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":null}}}`, utils.PodAnnotationSandboxPause)
		err := r.TraceOperation(ctx, AcsResumePod, pod, func() error {
			return r.Patch(ctx, clone, client.RawPatch(types.StrategicMergePatchType, []byte(body)))
		})
		if err != nil {
			klog.ErrorS(err, "remove pod paused annotation failed",
				"sandbox", klog.KObj(box), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return err
		}
		klog.InfoS("remove pod paused annotations success",
			"sandbox", klog.KObj(box), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
		return nil
	}

	resumedCondition := utils.GetPodCondition(&pod.Status, utils.PodConditionContainersResumed)
	if resumedCondition != nil && resumedCondition.Reason == utils.PodResumedReasonResumeStageMismatch {
		klog.InfoS("sandbox resume stage mismatch, and delete pod to resume again", "sandbox", klog.KObj(box))
		return r.deletePodAndReserveInstance(ctx, pod)
	}

	if pod.Status.Phase == corev1.PodRunning {
		// ACS pods report ContainersResumed condition; wait until vk confirms resume.
		if resumedCondition == nil || resumedCondition.Status == corev1.ConditionFalse {
			klog.InfoS("pod not resumed yet, waiting", "sandbox", klog.KObj(box), "resumedCondition", resumedCondition)
			return nil
		}

		if !isContainersConsistent(pod, box) {
			return nil
		}

		// Transition sandbox from Resuming to Running
		newStatus.Phase = agentsv1alpha1.SandboxRunning
		// 休眠/唤醒之后 IP 地址可能会变化，所以这里需要同步IP地址
		newStatus.NodeName = pod.Spec.NodeName
		newStatus.SandboxIp = pod.Status.PodIP
		newStatus.PodInfo = agentsv1alpha1.PodInfo{
			PodIP:    pod.Status.PodIP,
			NodeName: pod.Spec.NodeName,
			PodUID:   pod.UID,
		}
		// Delete all Checkpoint CRs after successful resume
		r.checkpointControl.Cleanup(ctx, box)

		// Set SandboxResumed condition to True
		utils.SetSandboxCondition(newStatus, metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionResumed),
			Status:             metav1.ConditionTrue,
			Reason:             agentsv1alpha1.SandboxResumeReasonResumePod,
			LastTransitionTime: metav1.Now(),
		})

		// Every resume cycle needs fresh runtime re-init and CSI re-mount.
		// Set RuntimeInitialized=Pending so EnsureSandboxUpdated will run Initialize
		// after Pod Ready, regardless of any stale Succeeded from a prior cycle.
		utils.SetSandboxCondition(newStatus, metav1.Condition{
			Type:               string(agentsv1alpha1.RuntimeInitialized),
			Status:             metav1.ConditionFalse,
			Reason:             agentsv1alpha1.SandboxConditionRuntimeInitReasonPending,
			Message:            "Waiting for pod ready before initialization",
			LastTransitionTime: metav1.Now(),
		})
	}
	return nil
}

func (r *acsControl) EnsureSandboxUpgraded(ctx context.Context, args EnsureFuncArgs) (retErr error) {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus

	// Set Ready=False during upgrade
	utils.SetSandboxCondition(newStatus, metav1.Condition{
		Type:               string(agentsv1alpha1.SandboxConditionReady),
		Status:             metav1.ConditionFalse,
		Reason:             agentsv1alpha1.SandboxReadyReasonUpgrading,
		Message:            "sandbox is upgrading",
		LastTransitionTime: metav1.Now(),
	})
	upgradeCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionUpgrading))
	// Phase 1: First entry - execute preUpgrade and initialize
	if upgradeCond == nil {
		upgradeCond = &metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionUpgrading),
			Status:             metav1.ConditionFalse,
			Reason:             agentsv1alpha1.SandboxUpgradingReasonPreUpgrade,
			LastTransitionTime: metav1.Now(),
		}
		utils.SetSandboxCondition(newStatus, *upgradeCond)
	}

	switch upgradeCond.Reason {
	case agentsv1alpha1.SandboxUpgradingReasonPreUpgrade, agentsv1alpha1.SandboxUpgradingReasonPreUpgradeFailed:
		// Execute preUpgrade if configured
		if hasUpgradeAction(box, true) {
			var action *agentsv1alpha1.UpgradeAction
			if box.Spec.Lifecycle != nil {
				action = box.Spec.Lifecycle.PreUpgrade
			}
			result := r.executeUpgradeAction(ctx, pod, box, action)
			klog.InfoS("preUpgrade result", "sandbox", klog.KObj(box), "succeeded", result.Succeeded, "message", result.Message)
			if !result.Succeeded {
				// Record preUpgrade action failed
				upgradeCond.Message = result.Message
				upgradeCond.Reason = agentsv1alpha1.SandboxUpgradingReasonPreUpgradeFailed
				utils.SetSandboxCondition(newStatus, *upgradeCond)
				return nil
			}
		}

		// transfer to UpgradePod
		klog.InfoS("preUpgrade completed, transitioning to UpgradePod", "sandbox", klog.KObj(box))
		upgradeCond.Reason = agentsv1alpha1.SandboxUpgradingReasonUpgradePod
		upgradeCond.Message = ""
		utils.SetSandboxCondition(newStatus, *upgradeCond)
		fallthrough
	case agentsv1alpha1.SandboxUpgradingReasonUpgradePod, agentsv1alpha1.SandboxUpgradingReasonUpgradePodFailed:
		done, err := r.performRecreateUpgrade(ctx, args)
		if err != nil {
			klog.ErrorS(err, "UpgradePod step failed", "sandbox", klog.KObj(box))
			return err
		} else if !done {
			klog.InfoS("UpgradePod step in progress", "sandbox", klog.KObj(box))
			return nil // upgrade in progress
		}

		klog.InfoS("UpgradePod step completed, transitioning to PostUpgrade", "sandbox", klog.KObj(box))

		// Re-fetch the Pod after recreate upgrade, since the old pod object is stale (deleted and replaced).
		var freshPod corev1.Pod
		if err := r.Get(ctx, types.NamespacedName{Namespace: box.Namespace, Name: box.Name}, &freshPod); err != nil {
			klog.ErrorS(err, "Failed to re-fetch pod after recreate upgrade", "sandbox", klog.KObj(box))
			return err
		}
		pod = &freshPod

		// UpgradePod step completed
		upgradeCond.Reason = agentsv1alpha1.SandboxUpgradingReasonPostUpgrade
		upgradeCond.Message = ""
		utils.SetSandboxCondition(newStatus, *upgradeCond)
		fallthrough
	case agentsv1alpha1.SandboxUpgradingReasonPostUpgrade, agentsv1alpha1.SandboxUpgradingReasonPostUpgradeFailed:
		// Execute postUpgrade if configured
		if hasUpgradeAction(box, false) {
			var action *agentsv1alpha1.UpgradeAction
			if box.Spec.Lifecycle != nil {
				action = box.Spec.Lifecycle.PostUpgrade
			}
			result := r.executeUpgradeAction(ctx, pod, box, action)
			klog.InfoS("postUpgrade result", "sandbox", klog.KObj(box), "succeeded", result.Succeeded, "message", result.Message)
			if !result.Succeeded {
				// Record postUpgrade action failed
				upgradeCond.Message = result.Message
				upgradeCond.Reason = agentsv1alpha1.SandboxUpgradingReasonPostUpgradeFailed
				utils.SetSandboxCondition(newStatus, *upgradeCond)
				return nil
			}
		}

		klog.InfoS("postUpgrade completed, transitioning to Succeeded", "sandbox", klog.KObj(box))
		upgradeCond.Reason = agentsv1alpha1.SandboxUpgradingReasonSucceeded
		upgradeCond.Status = metav1.ConditionTrue
		upgradeCond.Message = ""
		upgradeCond.LastTransitionTime = metav1.Now()
		utils.SetSandboxCondition(newStatus, *upgradeCond)

		newStatus.Phase = agentsv1alpha1.SandboxRunning
		utils.SetSandboxCondition(newStatus, metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionReady),
			Status:             metav1.ConditionTrue,
			Reason:             agentsv1alpha1.SandboxReadyReasonPodReady,
			Message:            "",
			LastTransitionTime: metav1.Now(),
		})
	}

	return nil
}

func (r *acsControl) EnsureSandboxTerminated(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, _ := args.Pod, args.Box, args.NewStatus
	var err error
	// 当sandbox处于paused时，需要通过vk直接调用底层接口来删除底层Instance实例
	if box.Spec.Paused {
		if value, ok := box.Annotations[utils.SandboxAnnotationEnableVKDeleteInstance]; !ok || value != utils.True {
			clone := box.DeepCopy()
			body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, utils.SandboxAnnotationEnableVKDeleteInstance, utils.True)
			if err = r.Patch(ctx, clone, client.RawPatch(types.MergePatchType, []byte(body))); err != nil {
				klog.ErrorS(err, "update sandbox annotation[alibabacloud.com/enable-vk-delete-instance] failed", "sandbox", klog.KObj(box))
				return err
			}
			klog.InfoS("update sandbox annotation[alibabacloud.com/enable-vk-delete-instance]=true success", "sandbox", klog.KObj(box))
		}
		klog.InfoS("waiting vk delete instance", "sandbox", klog.KObj(box))
		return nil
	}

	// 其它阶段，直接删除Pod即可
	if pod == nil {
		_, err = utils.PatchFinalizer(ctx, r.Client, box, utils.RemoveFinalizerOpType, utils.SandboxFinalizer)
		if err != nil {
			klog.ErrorS(err, "update sandbox finalizer failed", "sandbox", klog.KObj(box))
			return err
		}
		klog.InfoS("remove sandbox finalizer success", "sandbox", klog.KObj(box))
		return nil
	} else if !pod.DeletionTimestamp.IsZero() {
		klog.InfoS("pod is in deleting, and wait a moment", "sandbox", klog.KObj(box))
		return nil
	}

	err = r.TraceOperationTreatNotFoundAsSuccess(ctx, AcsDeletePod, pod, func() error {
		return r.Delete(ctx, pod)
	})
	if err != nil && !errors.IsNotFound(err) {
		klog.ErrorS(err, "delete pod failed", "sandbox", klog.KObj(box))
		return err
	}
	klog.InfoS("delete pod success", "sandbox", klog.KObj(box))
	return nil
}

func GenerateAcsPodFromSandbox(ctx context.Context, args PodGenerateArgs) (*corev1.Pod, error) {
	box, cli := args.Box, args.Client
	pod, err := generateBasePodFromSandbox(ctx, args)
	if err != nil {
		return nil, err
	}
	// When the sandbox is NOT owned by a SandboxSet, it was created directly after
	// pool exhaustion (claim bypass). In this case, remove the update-with-image-cache
	// annotation inherited from the SandboxSet template, because image cache must be
	// disabled on the initial pod creation and re-enabled later during in-place updates
	// (see AcsGeneratePatchBodyFunc).
	if !isOwnedBySandboxSet(box) {
		delete(pod.Annotations, utils.PodAnnotationUpdateWithImageCache)
	}
	// 开启 ACS 休眠/唤醒能力
	// 允许用户显示配置 false，进而关闭 休眠/唤醒 能力
	if _, ok := pod.Annotations[utils.PodAnnotationEnablePaused]; !ok {
		pod.Annotations[utils.PodAnnotationEnablePaused] = utils.True
	}
	// ACS 场景，如果用户不配置，默认为false
	if pod.Spec.AutomountServiceAccountToken == nil {
		pod.Spec.AutomountServiceAccountToken = pointer.Bool(false)
	}
	// ACS 场景，休眠状态保留内容
	if len(box.Spec.PersistentContents) > 0 {
		contents := strings.Join(box.Spec.PersistentContents, ",")
		pod.Annotations[utils.PodAnnotationSandboxPersistentContent] = contents
	}
	// 2026.3.5 号之前sandbox没有挂载checkpoint盘，因此，不能使用二合一的休眠/唤醒方式。需要默认走深休眠模式，参考如下文档：
	// https://alidocs.dingtalk.com/i/nodes/YMyQA2dXW7gYo6MzcMdgRA71WzlwrZgb?cid=234740840%3A4867279259&utm_source=im&utm_scene=person_space&iframeQuery=utm_medium%3Dportal_recent%26utm_source%3Dportal&utm_medium=im_card&corpId=dingd8e1123006514592
	if utilfeature.DefaultFeatureGate.Enabled(features.FastResumingGate) && !box.CreationTimestamp.Time.Before(cutoffTime) {
		// 统一休眠模式（先浅休眠，后面深休眠）默认需要带上 hibernate 标
		pod.Annotations[utils.PodAnnotationPauseMode] = utils.PodAnnotationHibernateMode
	}

	// ACS sync-envs mechanism: when the annotation is enabled and the main
	// container uses command-args style, wrap the original entrypoint with
	// the run_with_envs script so env synchronization happens before the
	// user's 1st process starts.
	injectSyncEnvsWrapper(pod)

	// inner code using the controller to inject csi containers
	// fetch the configmap and parse the configuration based on the controller runtime
	injectErr := sidecarutils.InjectSandboxRuntimesUsingCache(ctx, box, pod, cli)
	if injectErr != nil {
		klog.ErrorS(injectErr, "failed to inject pod template with csi sidecar or runtime sidecar", "sandbox", klog.KObj(box))
		return nil, injectErr
	}
	return pod, nil
}

// isOwnedBySandboxSet returns true if the sandbox has an OwnerReference pointing to a SandboxSet.
func isOwnedBySandboxSet(box *agentsv1alpha1.Sandbox) bool {
	for _, ref := range box.OwnerReferences {
		if ref.Kind == agentsv1alpha1.SandboxSetControllerKind.Kind {
			return true
		}
	}
	return false
}

// injectSyncEnvsWrapper checks the sync-envs-enabled annotation and, if the
// main container (containers[0]) is using the command-args pattern, performs:
//  1. Adds ACS_SYNC_ENVS env with all existing env var names joined by "|".
//  2. Replaces the container command with the run_with_envs wrapper script and
//     passes the original command+args after a "--" separator, so env
//     synchronization executes before the user's original entrypoint starts.
func injectSyncEnvsWrapper(pod *corev1.Pod) {
	if pod.Annotations[utils.PodAnnotationSyncEnvsEnabled] != utils.True {
		return
	}
	if len(pod.Spec.Containers) == 0 {
		return
	}
	mainContainer := &pod.Spec.Containers[0]

	// The sync-envs wrapper only makes sense for command-args style containers.
	// If the annotation is enabled but the user does not define a Command,
	// there is no original entrypoint to exec into after env synchronization,
	// so the wrapper is skipped explicitly.
	if len(mainContainer.Command) == 0 {
		klog.InfoS("sync-envs wrapper skipped: annotation enabled but main container has no Command",
			"pod", klog.KObj(pod), "container", mainContainer.Name)
		return
	}

	// Step 1: Collect all env var names and build the ACS_SYNC_ENVS value
	envNames := make([]string, 0, len(mainContainer.Env))
	for _, env := range mainContainer.Env {
		envNames = append(envNames, env.Name)
	}
	syncEnvsValue := strings.Join(envNames, "|")

	// Inject ACS_SYNC_ENVS env var (prepend so it's visible to the wrapper)
	mainContainer.Env = append([]corev1.EnvVar{
		{
			Name:  utils.EnvAcsSyncEnvs,
			Value: syncEnvsValue,
		},
	}, mainContainer.Env...)

	// Step 2: Wrap the original command+args with run_with_envs script.
	// The script treats everything after "--" as the user's original entrypoint:
	//   /mnt/envd/run_with_envs.sh -- <original command> <original args>
	originalCommand := mainContainer.Command
	originalArgs := mainContainer.Args

	newArgs := make([]string, 0, 1+len(originalCommand)+len(originalArgs))
	newArgs = append(newArgs, "--")
	newArgs = append(newArgs, originalCommand...)
	newArgs = append(newArgs, originalArgs...)

	mainContainer.Command = []string{utils.AcsSyncEnvsScript}
	mainContainer.Args = newArgs
}

func (r *acsControl) resumeAcsPod(ctx context.Context, pod *corev1.Pod) error {
	// patch pod condition
	conditions := corev1.PodStatus{
		Conditions: []corev1.PodCondition{
			{
				Type:               corev1.PodConditionType(utils.PodConditionContainersPaused),
				Status:             corev1.ConditionTrue,
				LastTransitionTime: metav1.Now(),
			},
		},
	}
	patchBody := fmt.Sprintf(`{"metadata":{"annotations":{"%s":null}},"status":%s}`, utils.PodAnnotationPodRecreating, utils.DumpJson(conditions))
	rcvObject := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name}}
	err := r.TraceOperation(ctx, AcsResumePod, pod, func() error {
		return r.Status().Patch(ctx, rcvObject, client.RawPatch(types.StrategicMergePatchType, []byte(patchBody)))
	})
	if err != nil {
		klog.ErrorS(err, "resume and patch pod failed", "pod", klog.KObj(pod))
		return err
	}
	// 这个场景出现过 sandbox controller 多次patch的情况，极端场景下，sandbox patch 之后，vk 处理了，然后 sandbox 又进行了patch
	// 这种情况，会导致Sandbox处于没办法唤醒的情况。因此，sandbox controller 需要保证不会patch两次。
	ResourceVersionExpectations.Expect(rcvObject)
	klog.InfoS("resume and patch pod success with hibernate", "pod", klog.KObj(pod))
	return nil
}

// ACS场景，休眠 Pod 需要带上 PodAnnotationSandboxPause
func isContainPodPausedAnnotations(pod *corev1.Pod) bool {
	if value, ok := pod.Annotations[utils.PodAnnotationSandboxPause]; !ok || value != utils.True {
		return false
	}
	return true
}

func (r *acsControl) handleInplaceUpdateSandbox(ctx context.Context, args EnsureFuncArgs) (bool, error) {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	handler := &CommonInPlaceUpdateHandler{
		control:  r.inplaceUpdateControl,
		recorder: r.recorder,
	}
	return handleInPlaceUpdateCommon(ctx, handler, pod, box, newStatus)
}

func AcsGeneratePatchBodyFunc(opts inplaceupdate.InPlaceUpdateOptions) string {
	opts.ExtensionAnnotations = map[string]string{
		// sandbox 原地升级场景：
		// 1. 在 sandbox 创建的时候需要吧 imagecache 关闭掉（这部分配置在 sandboxset 用户加上的）
		// 2. 在原地升级的时候，需要把开关再打开
		utils.PodAnnotationEnableAcsImageCacheOld: "true",
		utils.PodAnnotationEnableAcsImageCacheNew: "true",
	}
	return inplaceupdate.DefaultGeneratePatchBodyFunc(opts)
}
func syncAcsInfoFromPod(pod *corev1.Pod, newStatus *agentsv1alpha1.SandboxStatus) {
	// resume pod 时需要带上这些 annotations
	newStatus.PodInfo.Annotations = map[string]string{
		utils.PodAnnotationRecoverFromInstanceID: pod.Annotations[utils.PodAnnotationAcsInstanceId],
		utils.PodAnnotationSourcePodUID:          string(pod.UID),
		utils.PodAnnotationPodRecreating:         utils.True,
	}
	// store pod info in sandbox status
	if content := configuration.GetSandboxResumePodPersistentContent(); content != nil {
		for _, key := range content.AnnotationKeys {
			if value, _ := pod.Annotations[key]; value != "" {
				newStatus.PodInfo.Annotations[key] = value
			}
		}
		newStatus.PodInfo.Labels = map[string]string{}
		for _, key := range content.LabelKeys {
			if value, _ := pod.Labels[key]; value != "" {
				newStatus.PodInfo.Labels[key] = value
			}
		}
	}
}

func isPodReleasedAfterPaused(pod *corev1.Pod, cond *corev1.PodCondition) bool {
	if cond == nil || pod == nil {
		return false
	}
	return cond.Reason == utils.PodConditionReasonPauseReleased ||
		(pod.Status.Phase == corev1.PodFailed && cond.Reason == "")
}

// executeUpgradeAction executes an upgrade action and returns the result.
// If action is nil (not configured), it returns success directly.
// If pod is nil and action is configured, it returns failure.
func (r *acsControl) executeUpgradeAction(ctx context.Context, pod *corev1.Pod, box *agentsv1alpha1.Sandbox, action *agentsv1alpha1.UpgradeAction) upgradeActionResult {
	if action == nil {
		return upgradeActionResult{Succeeded: true, Message: "no hook configured, skipped"}
	}
	if pod == nil {
		return upgradeActionResult{Succeeded: false, Message: "pod not found, cannot execute hook"}
	}

	exitCode, stdout, stderr, err := r.lifecycleHookFunc(ctx, box, action)
	if err != nil {
		return upgradeActionResult{Succeeded: false, Message: fmt.Sprintf("hook execution error: %v", err)}
	}
	if exitCode != 0 {
		return upgradeActionResult{Succeeded: false, Message: fmt.Sprintf("hook failed with exit code %d, stdout: %s, stderr: %s", exitCode, stdout, stderr)}
	}
	return upgradeActionResult{Succeeded: true, Message: fmt.Sprintf("hook succeeded, stdout: %s", stdout)}
}

// performRecreateUpgrade handles the Recreate upgrade step (delete old pod + create new pod).
func (r *acsControl) performRecreateUpgrade(ctx context.Context, args EnsureFuncArgs) (bool, error) {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus

	// Step 1: Delete old Pod (has old template hash)
	if pod != nil && pod.Labels[agentsv1alpha1.PodLabelTemplateHash] != newStatus.UpdateRevision {
		if !pod.DeletionTimestamp.IsZero() {
			klog.InfoS("Waiting for pod deletion to complete", "sandbox", klog.KObj(box))
			return false, nil
		}
		// Delete pod
		ScaleExpectation.ExpectScale(GetControllerKey(box), expectations.Delete, box.Name)
		if err := r.TraceOperationTreatNotFoundAsSuccess(ctx, AcsDeletePod, pod, func() error {
			return r.Delete(ctx, pod)
		}); err != nil {
			ScaleExpectation.ObserveScale(GetControllerKey(box), expectations.Delete, box.Name)
			if !errors.IsNotFound(err) {
				klog.ErrorS(err, "Failed to delete pod for upgrade", "sandbox", klog.KObj(box))
				return false, err
			}
		}
		klog.InfoS("Deleted old pod for upgrade", "sandbox", klog.KObj(box))
		return false, nil
	}

	// Step 2: Create new Pod (old pod deleted)
	if pod == nil {
		klog.InfoS("Creating new pod for upgrade", "sandbox", klog.KObj(box))
		newPod, err := r.podControl.CreatePod(ctx, CreatePodArgs{Box: box, NewStatus: newStatus})
		if err != nil {
			klog.ErrorS(err, "Failed to create new pod for upgrade", "sandbox", klog.KObj(box))
			return false, err
		}
		if newPod != nil {
			klog.InfoS("New pod created for upgrade", "sandbox", klog.KObj(box), "pod", klog.KObj(newPod))
		}
		return false, nil
	}

	if pod.Status.PodIP != "" && pod.Spec.NodeName != "" {
		newStatus.NodeName = pod.Spec.NodeName
		newStatus.SandboxIp = pod.Status.PodIP
		newStatus.PodInfo = agentsv1alpha1.PodInfo{
			PodIP:    pod.Status.PodIP,
			NodeName: pod.Spec.NodeName,
			PodUID:   pod.UID,
		}
	}

	// Step 3: Wait for new Pod to be running and ready
	pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
	cond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionUpgrading))
	if pCond == nil || pCond.Status != corev1.ConditionTrue {
		klog.InfoS("Waiting for new pod to be ready", "sandbox", klog.KObj(box))
		for _, cStatus := range pod.Status.ContainerStatuses {
			if cStatus.State.Waiting != nil {
				reason := cStatus.State.Waiting.Reason
				// PodInitializing and ContainerCreating are normal transient states during startup, skip them
				if reason == WaitingReasonPodInitializing || reason == WaitingReasonContainerCreating {
					continue
				}
				// Other waiting reasons indicate container startup failure
				klog.InfoS("container waiting with abnormal reason", "sandbox", klog.KObj(box),
					"container", cStatus.Name, "reason", reason, "message", cStatus.State.Waiting.Message)
				cond.Reason = agentsv1alpha1.SandboxUpgradingReasonUpgradePodFailed
				cond.Message = fmt.Sprintf("container %s: %s - %s", cStatus.Name, reason, cStatus.State.Waiting.Message)
				utils.SetSandboxCondition(newStatus, *cond)
			} else if cStatus.State.Terminated != nil {
				klog.InfoS("container terminated unexpectedly", "sandbox", klog.KObj(box),
					"container", cStatus.Name, "reason", cStatus.State.Terminated.Reason,
					"exitCode", cStatus.State.Terminated.ExitCode, "message", cStatus.State.Terminated.Message)
				cond.Reason = agentsv1alpha1.SandboxUpgradingReasonUpgradePodFailed
				cond.Message = fmt.Sprintf("container %s: terminated with exit code %d - %s",
					cStatus.Name, cStatus.State.Terminated.ExitCode, cStatus.State.Terminated.Reason)
				utils.SetSandboxCondition(newStatus, *cond)
			}
		}
		return false, nil
	}

	// Step 4: Perform post-recreate-upgrade initialization (re-init runtime, re-mount CSI).
	if err := r.TraceOperation(ctx, AcsAgentRuntimeInit, box, func() error {
		return r.initializer.Initialize(ctx, box, newStatus)
	}); err != nil {
		klog.ErrorS(err, "post-upgrade initialization failed", "sandbox", klog.KObj(box))
		r.recorder.Event(box, corev1.EventTypeWarning, string(agentsv1alpha1.RuntimeInitialized),
			fmt.Sprintf("Failed to perform post-upgrade initialization: %v", err))
		utils.SetSandboxCondition(newStatus, metav1.Condition{
			Type:   string(agentsv1alpha1.RuntimeInitialized),
			Status: metav1.ConditionFalse,
			Reason: agentsv1alpha1.SandboxConditionRuntimeInitReasonFailed,
			// TODO to differentiate init and mount errors
			Message:            utils.TruncateConditionMessage(fmt.Sprintf("Runtime initialization failed: %v", err)),
			LastTransitionTime: metav1.Now(),
		})
		return false, err
	}

	r.recorder.Event(box, corev1.EventTypeNormal, string(agentsv1alpha1.RuntimeInitialized),
		"Post-upgrade initialization completed successfully")
	utils.SetSandboxCondition(newStatus, metav1.Condition{
		Type:               string(agentsv1alpha1.RuntimeInitialized),
		Status:             metav1.ConditionTrue,
		Reason:             agentsv1alpha1.SandboxConditionRuntimeInitReasonSucceeded,
		Message:            "Runtime initialization completed",
		LastTransitionTime: metav1.Now(),
	})

	return true, nil
}

// AcsResetRequest is the JSON payload written to the Pod's reset-request annotation.
type AcsResetRequest struct {
	ResetID     string `json:"resetID"`
	RequestTime string `json:"requestTime"`
	GracePeriod int    `json:"gracePeriod"`
}

// AcsResetResult is the JSON payload in the ResetComplete Pod condition message.
type AcsResetResult struct {
	ResetID    string `json:"resetID"`
	StartTime  string `json:"startTime"`
	FinishTime string `json:"finishTime"`
	Error      string `json:"error,omitempty"`
}

// AcsPodResetRecycler implements SandboxRecycler for the ACS environment.
// It uses the ACS-specific annotation key (sandbox.alibabacloud.com/reset-request)
// to trigger a sandbox reset and polls the ResetComplete Pod condition for the
// result. The protocol is as follows:
//
//	Request:  Pod annotation sandbox.alibabacloud.com/reset-request = JSON{resetID, requestTime}
//	Response: Pod condition type=ResetComplete, status=True/False,
//	          reason=ResetSucceeded/ResetFailed/ResetTimeout,
//	          message=JSON{resetID, startTime, finishTime, error}
type AcsPodResetRecycler struct {
	client client.Client
}

// NewAcsPodResetRecycler creates a SandboxRecycler that uses the ACS-specific
// annotation key (sandbox.alibabacloud.com/reset-request) for the reset-request
// protocol.
func NewAcsPodResetRecycler(c client.Client) SandboxRecycler {
	return &AcsPodResetRecycler{client: c}
}

// Recycle patches the Pod with a reset-request annotation containing a JSON
// payload with resetID (idempotency key) and requestTime. The ACS runtime
// (vk / envd) observes this annotation and performs the actual cleanup.
func (r *AcsPodResetRecycler) Recycle(ctx context.Context, sandbox *agentsv1alpha1.Sandbox, pod *corev1.Pod) error {
	request := AcsResetRequest{
		ResetID:     fmt.Sprintf("%d", sandbox.Status.RecycledCount+1),
		RequestTime: time.Now().UTC().Format(time.RFC3339),
		GracePeriod: 1,
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("failed to marshal reset request: %w", err)
	}

	// Skip patch if the annotation already carries a request with the same resetID.
	if existing := pod.Annotations[utils.PodAnnotationAcsResetRequest]; existing != "" {
		var existingReq AcsResetRequest
		if err := json.Unmarshal([]byte(existing), &existingReq); err == nil && existingReq.ResetID == request.ResetID {
			klog.InfoS("ACS reset request already present, skipping patch", "sandbox", klog.KObj(sandbox), "resetID", request.ResetID)
			return nil
		}
	}

	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[utils.PodAnnotationAcsResetRequest] = string(raw)
	if err := r.client.Patch(ctx, pod, patch); err != nil {
		return &RetriableError{Err: fmt.Errorf("failed to patch pod with ACS reset request: %w", err)}
	}

	klog.InfoS("ACS reset request sent to pod", "sandbox", klog.KObj(sandbox), "resetID", request.ResetID)
	return nil
}

// IsRecycleComplete checks the Pod's ResetComplete condition for the result of
// a previously triggered reset. It validates the resetID in the condition message
// against the current reset request to prevent false-positive completion from
// stale conditions left by a previous reset cycle.
// Returns (true, nil) on success, (false, err) on failure, (false, nil) if
// still in progress.
func (r *AcsPodResetRecycler) IsRecycleComplete(_ context.Context, _ *agentsv1alpha1.Sandbox, pod *corev1.Pod) (bool, error) {
	cond := utils.GetPodCondition(&pod.Status, PodConditionResetComplete)
	if cond == nil {
		klog.InfoS("ACS reset waiting: condition not yet present", "pod", klog.KObj(pod))
		return false, nil
	}

	// Validate that the ResetComplete condition is for the CURRENT reset request.
	// Without this check, a stale condition from a previous reset cycle would
	// cause a false-positive completion, leading to premature recycle success.
	var result AcsResetResult
	if err := json.Unmarshal([]byte(cond.Message), &result); err != nil {
		klog.InfoS("ACS reset waiting: cannot parse ResetComplete message", "pod", klog.KObj(pod), "message", cond.Message)
		return false, nil
	}
	requestJSON := pod.Annotations[utils.PodAnnotationAcsResetRequest]
	if requestJSON == "" {
		klog.InfoS("ACS reset waiting: reset-request annotation not found", "pod", klog.KObj(pod))
		return false, nil
	}
	var request AcsResetRequest
	if err := json.Unmarshal([]byte(requestJSON), &request); err != nil {
		klog.InfoS("ACS reset waiting: cannot parse reset-request annotation", "pod", klog.KObj(pod), "annotation", requestJSON)
		return false, nil
	}
	if result.ResetID != request.ResetID {
		klog.InfoS("ACS reset waiting: resetID mismatch (stale condition)", "pod", klog.KObj(pod),
			"expectedResetID", request.ResetID, "gotResetID", result.ResetID)
		return false, nil
	}

	switch {
	case cond.Status == corev1.ConditionTrue && cond.Reason == PodConditionResetReasonSucceeded:
		klog.InfoS("ACS reset succeeded", "pod", klog.KObj(pod), "resetID", result.ResetID)
		return true, nil
	case cond.Status == corev1.ConditionFalse &&
		(cond.Reason == PodConditionResetReasonFailed || cond.Reason == PodConditionResetReasonTimeout):
		klog.InfoS("ACS reset failed", "pod", klog.KObj(pod), "reason", cond.Reason, "resetID", result.ResetID, "error", result.Error)
		return false, fmt.Errorf("reset %s: %s", cond.Reason, result.Error)
	default:
		klog.InfoS("ACS reset in progress", "pod", klog.KObj(pod), "status", cond.Status, "reason", cond.Reason, "resetID", result.ResetID)
		return false, nil
	}
}
