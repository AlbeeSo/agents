package core

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/openkruise/agents/pkg/agent-runtime/storages"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/identity"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	"github.com/openkruise/agents/pkg/utils/sidecarutils"
	trafficproxy "github.com/openkruise/agents/pkg/utils/sidecarutils/traffic-proxy"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
		},
	}
	control.inplaceUpdateControl = inplaceupdate.NewInPlaceUpdateControl(control.Client, AcsGeneratePatchBodyFunc)
	return control
}

func (r *acsControl) EnsureSandboxRunning(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 如果 Pod 不存在，首先需要创建 Pod
	if pod == nil {
		if requeueAfter, shouldReturn := r.rateLimiter.getRateLimitDuration(ctx, pod, box); shouldReturn {
			return requeueAfter, nil
		}
		_, err := r.createPod(ctx, box, newStatus)
		return 0, client.IgnoreNotFound(err)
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
			Reason:             agentsv1alpha1.SandboxPausedReasonSetPause,
			LastTransitionTime: metav1.Now(),
		}
		utils.SetSandboxCondition(newStatus, *cond)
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
		pod, err = r.createPod(ctx, box, newStatus)
		if err != nil {
			// 如果已经存在了，需要等待 informer 缓存数据
			if errors.IsAlreadyExists(err) {
				klog.InfoS("resume: pod already exists, wait for informer cache", "sandbox", klog.KObj(box))
				return nil
			}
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
		pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
		if pCond == nil || pCond.Status == corev1.ConditionFalse {
			klog.InfoS("pod not ready yet, waiting", "sandbox", klog.KObj(box), "podReadyCondition", pCond)
			return nil
		}
		// 正常情况下，休眠成功 Pod Ready=False，但是，极端场景底层eci-agent不能保证一定上报。
		// 唤醒时，需要判断 resumedCondition Status=True，主要是为了给休眠成功依旧保持 Pod Ready=True 进行兜底。
		if resumedCondition == nil || resumedCondition.Status == corev1.ConditionFalse {
			klog.InfoS("pod not resumed yet, waiting", "sandbox", klog.KObj(box), "resumedCondition", resumedCondition)
			return nil
		}
		// only pod ready, sandbox transfer to running phase
		newStatus.Phase = agentsv1alpha1.SandboxRunning

		syncSandboxStatusFromPod(pod, newStatus)

		// Perform post-resume initialization: re-init runtime and re-mount dynamic CSI volumes.
		// After a pause/resume cycle the pod is restored, so runtime and CSI mounts need
		// to be re-established before marking the sandbox as Ready.
		if err := r.TraceOperation(ctx, AcsAgentRuntimeInit, box, func() error {
			return r.initializer.Initialize(ctx, box, newStatus)
		}); err != nil {
			klog.ErrorS(err, "post-resume initialization failed", "sandbox", klog.KObj(box))
			r.recorder.Event(box, corev1.EventTypeWarning, "PostResumeInitFailed",
				fmt.Sprintf("Failed to perform post-resume initialization (runtime re-init + CSI storage re-mount): %v", err))
			utils.SetSandboxCondition(newStatus, metav1.Condition{
				Type:               string(agentsv1alpha1.RuntimeInitialized),
				Status:             metav1.ConditionFalse,
				Reason:             agentsv1alpha1.SandboxConditionRuntimeInitReasonFailed,
				Message:            utils.TruncateConditionMessage(fmt.Sprintf("Runtime initialization failed: %v", err)),
				LastTransitionTime: metav1.Now(),
			})
			return err
		}
		r.recorder.Event(box, corev1.EventTypeNormal, "PostResumeInitSucceeded",
			"Post-resume initialization completed successfully")
		utils.SetSandboxCondition(newStatus, metav1.Condition{
			Type:               string(agentsv1alpha1.RuntimeInitialized),
			Status:             metav1.ConditionTrue,
			Reason:             agentsv1alpha1.SandboxConditionRuntimeInitReasonSucceeded,
			Message:            "Runtime initialization completed",
			LastTransitionTime: metav1.Now(),
		})

		//同步 ACS 相关配置
		syncAcsInfoFromPod(pod, newStatus)
		// 设置 SandboxResumed Status=True
		rCond := metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionResumed),
			Status:             metav1.ConditionTrue,
			Reason:             agentsv1alpha1.SandboxResumeReasonResumePod,
			LastTransitionTime: metav1.Now(),
		}
		utils.SetSandboxCondition(newStatus, rCond)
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

func (r *acsControl) createPod(ctx context.Context, box *agentsv1alpha1.Sandbox, newStatus *agentsv1alpha1.SandboxStatus) (*corev1.Pod, error) {
	if box.Annotations[utils.SandboxAnnotationDisablePodCreation] == utils.True {
		klog.InfoS("pod creation disabled", "sandbox", klog.KObj(box))
		return nil, nil
	}

	// Ensure all registered CA bundle Secrets exist in the sandbox namespace
	// before creating the pod. Whether a given spec is actually copied is
	// decided by its CABundleSpec.EnabledFor predicate (e.g. the gateway CA
	// spec is bound at controller startup to require the traffic-proxy runtime),
	// so a missing source Secret only blocks creation when the spec applies.
	// On ACS, even if the cluster-level kill switch is off, a sandbox may
	// still opt into the enhanced traffic policy via its template annotation,
	// in which case the gateway CA bundle must be ensured before pod creation.
	if shouldInjectCABundles() || innerShouldInjectCABundles(box) {
		if err := identity.EnsureAllCACerts(ctx, r.Client, box, box.Namespace); err != nil {
			klog.ErrorS(err, "failed to ensure CA bundle secrets", "sandbox", klog.KObj(box))
			return nil, err
		}
	}

	pod, err := GenerateAcsPodFromSandbox(ctx, r.Client, box, newStatus.UpdateRevision)
	if err != nil {
		return nil, err
	}

	// 当sandbox在resume状态时，需要带上一些额外的annotations
	if newStatus.Phase == agentsv1alpha1.SandboxResuming {
		utils.InjectResumedPod(box, pod)
	}
	ScaleExpectation.ExpectScale(GetControllerKey(box), expectations.Create, box.Name)
	err = r.TraceOperation(ctx, AcsCreatePod, pod, func() error {
		return r.Create(ctx, pod)
	})
	if err != nil {
		ScaleExpectation.ObserveScale(GetControllerKey(box), expectations.Create, box.Name)
		klog.ErrorS(err, "create pod failed", "sandbox", klog.KObj(box))
		return nil, err
	}
	klog.InfoS("create pod success", "sandbox", klog.KObj(box), "Body", utils.DumpJson(pod))
	return pod, nil
}

// innerShouldInjectCABundles is the per-sandbox opt-in switch on ACS for the
// gateway CA bundle ensure/inject pipeline. When the sandbox template carries
// the annotation `network.alibabacloud.com/network-policy-mode=enhanced-traffic-policy`,
// the traffic-proxy sidecar will be injected and the gateway CA bundle must
// also be ensured in the sandbox namespace, even if the cluster-level
// SecurityIdentityProviderGate is disabled.

// TODO: TemplateRef mode is out of scope; revisit when sandbox.Spec.TemplateRef
// is allowed to opt into enhanced-traffic-policy.
func innerShouldInjectCABundles(box *agentsv1alpha1.Sandbox) bool {
	if box == nil || box.Spec.Template == nil {
		return false
	}
	return box.Spec.Template.Annotations[trafficproxy.AnnotationTrafficProxy] == trafficproxy.ModeEnhancedTrafficPolicy
}

func GenerateAcsPodFromSandbox(ctx context.Context, cli client.Client, box *agentsv1alpha1.Sandbox, revision string) (*corev1.Pod, error) {
	pod, err := GeneratePodFromSandbox(ctx, cli, box, revision)
	if err != nil {
		return nil, err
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

	// inner code using the controller to inject csi containers
	// fetch the configmap and parse the configuration based on the controller runtime
	injectErr := sidecarutils.InjectSandboxRuntimesUsingCache(ctx, box, pod, cli)
	if injectErr != nil {
		klog.ErrorS(injectErr, "failed to inject pod template with csi sidecar or runtime sidecar", "sandbox", klog.KObj(box))
		return nil, injectErr
	}
	return pod, nil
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
	if content := configuration.GetSandboxResumeAcsPodPersistentContent(); content != nil {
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
		newPod, err := r.createPod(ctx, box, newStatus)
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
