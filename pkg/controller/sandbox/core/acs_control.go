package core

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/openkruise/agents/pkg/features"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	"github.com/openkruise/agents/pkg/utils/sidecarutils"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/configuration"
	"github.com/openkruise/agents/pkg/utils/expectations"
	"github.com/openkruise/agents/pkg/utils/inplaceupdate"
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
}

func NewAcsControl(c client.Client, recorder record.EventRecorder, rl *RateLimiter) SandboxControl {
	control := &acsControl{
		Client:      c,
		recorder:    recorder,
		rateLimiter: rl,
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
		pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
		cond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady))
		if cond == nil {
			cond = &metav1.Condition{
				Type:               string(agentsv1alpha1.SandboxConditionReady),
				Status:             metav1.ConditionFalse,
				LastTransitionTime: metav1.Now(),
				Reason:             agentsv1alpha1.SandboxReadyReasonPodReady,
			}
		}
		if pCond != nil && string(pCond.Status) != string(cond.Status) {
			logf.FromContext(ctx).Info("pod ready status changed", "phase", args.NewStatus.Phase,
				"old", pCond.Status, "new", cond.Status)
			cond.Status = metav1.ConditionStatus(pCond.Status)
			cond.LastTransitionTime = pCond.LastTransitionTime
		}
		utils.SetSandboxCondition(newStatus, *cond)
		updateCond := metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionInplaceUpdate),
			Status:             metav1.ConditionTrue,
			Reason:             agentsv1alpha1.SandboxInplaceUpdateReasonSucceeded,
			LastTransitionTime: metav1.Now(),
		}
		utils.SetSandboxCondition(newStatus, updateCond)
		updateSandboxPodInfo(pod, newStatus)
	}
	return 0, nil
}

func (r *acsControl) EnsureSandboxUpdated(ctx context.Context, args EnsureFuncArgs) error {
	pod, _, newStatus := args.Pod, args.Box, args.NewStatus
	// Running 状态如果 Pod 不在了，应该是异常情况。
	if pod == nil {
		newStatus.Phase = agentsv1alpha1.SandboxFailed
		newStatus.Message = SandboxPodNotFoundMsg
		return nil
	}

	updateSandboxPodInfo(pod, newStatus)
	// inplace update
	done, err := r.handleInplaceUpdateSandbox(ctx, args)
	if err != nil {
		return err
	} else if !done {
		return nil
	}

	pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
	cond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady))
	if pCond != nil && string(pCond.Status) != string(cond.Status) {
		cond.Status = metav1.ConditionStatus(pCond.Status)
		cond.LastTransitionTime = pCond.LastTransitionTime
	}
	for _, cStatus := range pod.Status.ContainerStatuses {
		// indicating container startup failure
		if cond.Status == metav1.ConditionFalse && cStatus.State.Waiting != nil {
			cond.Reason = agentsv1alpha1.SandboxReadyReasonStartContainerFailed
			cond.Message = cStatus.State.Waiting.Message
		}
	}
	utils.SetSandboxCondition(newStatus, *cond)
	return nil
}

func (r *acsControl) EnsureSandboxPaused(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 2026.3.5 号之前sandbox没有挂载checkpoint盘，因此，不能使用二合一的休眠/唤醒方式。需要默认走深休眠模式，参考如下文档：
	// https://alidocs.dingtalk.com/i/nodes/YMyQA2dXW7gYo6MzcMdgRA71WzlwrZgb?cid=234740840%3A4867279259&utm_source=im&utm_scene=person_space&iframeQuery=utm_medium%3Dportal_recent%26utm_source%3Dportal&utm_medium=im_card&corpId=dingd8e1123006514592
	if !utilfeature.DefaultFeatureGate.Enabled(features.FastResumingGate) || box.CreationTimestamp.Time.Before(cutoffTime) {
		return r.normalPausing(ctx, args)
	}

	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(box))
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
		logger.Info("sandbox pod is nil in paused phase, which is abnormal", "condition", utils.DumpJson(cond))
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
			if err = r.Patch(context.TODO(), clone, client.RawPatch(types.StrategicMergePatchType, []byte(body))); err != nil {
				logger.Error(err, "patch pod paused annotation failed",
					"at", agentsv1alpha1.SandboxPausedReasonSetPause)
				return err
			}
			logger.Info("patch pod paused annotations success",
				"at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return nil
		}

		podCond := utils.GetPodCondition(&pod.Status, utils.PodConditionContainersPaused)
		if podCond == nil || podCond.Status == corev1.ConditionFalse {
			logger.Info("sandbox is pausing")
			return nil
		} else {
			cond.Reason = SandboxPausedReasonPausedSucceed
			// 基于虚拟化的方案，管控会直接上报Reason=PauseReleased，需要直接走删除Pod的逻辑
			if isPodReleasedAfterPaused(pod, podCond) {
				logger.Info("pod is released during SetPause, skip PauseSucceed and delete it directly")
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
			logger.Info("pod is released, and delete it")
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
			logger.Info("Sandbox wait pod paused")
			return nil
		}
		// 删除之前需要先 patch reserved 标，保证底层不删除实例
		return r.deletePodAndReserveInstance(ctx, pod)
	}
	return nil
}

// deletePodAndReserveInstance 删除 pod 但是保留 ACS Instance 底层实例
func (r *acsControl) deletePodAndReserveInstance(ctx context.Context, pod *corev1.Pod) error {
	logger := logf.FromContext(ctx).WithValues("pod", klog.KObj(pod))
	// 删除之前需要先 patch reserved 标，保证底层不删除实例
	if value, ok := pod.Annotations[utils.PodAnnotationReserveInstance]; !ok || value != utils.True {
		clone := pod.DeepCopy()
		body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, utils.PodAnnotationReserveInstance, utils.True)
		if err := r.Patch(ctx, clone, client.RawPatch(types.StrategicMergePatchType, []byte(body))); err != nil {
			logger.Error(err, "patch pod reserved annotation failed",
				"at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return err
		}
		logger.Info("patch pod reserved annotations success")
		pod = clone
	}
	// 删除 Pod
	err := r.Delete(ctx, pod)
	if err != nil && !errors.IsNotFound(err) {
		logger.Error(err, "Delete pod failed")
		return err
	}
	logger.Info("Delete pod and reserve instance success")
	return nil
}

func (r *acsControl) EnsureSandboxResumed(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 2026.3.5 号之前sandbox没有挂载checkpoint盘，因此，不能使用二合一的休眠/唤醒方式。需要默认走深休眠模式，参考如下文档：
	// https://alidocs.dingtalk.com/i/nodes/YMyQA2dXW7gYo6MzcMdgRA71WzlwrZgb?cid=234740840%3A4867279259&utm_source=im&utm_scene=person_space&iframeQuery=utm_medium%3Dportal_recent%26utm_source%3Dportal&utm_medium=im_card&corpId=dingd8e1123006514592
	if !utilfeature.DefaultFeatureGate.Enabled(features.FastResumingGate) || box.CreationTimestamp.Time.Before(cutoffTime) {
		return r.normalResuming(ctx, args)
	}
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(box))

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
				logger.Info("resume: pod already exists, wait for informer cache")
				return nil
			}
			return err
		}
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
		if err = r.Patch(context.TODO(), clone, client.RawPatch(types.StrategicMergePatchType, []byte(body))); err != nil {
			logger.Error(err, "remove pod paused annotation failed",
				"at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return err
		}
		logger.Info("remove pod paused annotations success",
			"at", agentsv1alpha1.SandboxPausedReasonSetPause)
		return nil
	}

	resumedCondition := utils.GetPodCondition(&pod.Status, utils.PodConditionContainersResumed)
	if resumedCondition != nil && resumedCondition.Reason == utils.PodResumedReasonResumeStageMismatch {
		logger.Info("sandbox resume stage mismatch, and delete pod to resume again")
		return r.deletePodAndReserveInstance(ctx, pod)
	}

	if pod.Status.Phase == corev1.PodRunning {
		pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
		if pCond == nil || pCond.Status == corev1.ConditionFalse {
			return nil
		}
		// only pod ready, sandbox transfer to running phase
		newStatus.Phase = agentsv1alpha1.SandboxRunning
		rCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady))
		if rCond == nil {
			rCond = &metav1.Condition{
				Type:               string(agentsv1alpha1.SandboxConditionReady),
				Status:             metav1.ConditionFalse,
				LastTransitionTime: metav1.Now(),
				Reason:             agentsv1alpha1.SandboxReadyReasonPodReady,
			}
		}
		if string(pCond.Status) != string(rCond.Status) {
			rCond.Status = metav1.ConditionStatus(pCond.Status)
			rCond.LastTransitionTime = pCond.LastTransitionTime
		}
		utils.SetSandboxCondition(newStatus, *rCond)
		updateSandboxPodInfo(pod, newStatus)
	}
	return nil
}

func (r *acsControl) EnsureSandboxTerminated(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, _ := args.Pod, args.Box, args.NewStatus
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(box))
	var err error
	// 当sandbox处于paused时，需要通过vk直接调用底层接口来删除底层Instance实例
	if box.Spec.Paused {
		if value, ok := box.Annotations[utils.SandboxAnnotationEnableVKDeleteInstance]; !ok || value != utils.True {
			clone := box.DeepCopy()
			body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, utils.SandboxAnnotationEnableVKDeleteInstance, utils.True)
			if err = r.Patch(context.TODO(), clone, client.RawPatch(types.MergePatchType, []byte(body))); err != nil {
				logger.Error(err, "update sandbox annotation[alibabacloud.com/enable-vk-delete-instance] failed")
				return err
			}
			logger.Info("update sandbox annotation[alibabacloud.com/enable-vk-delete-instance]=true success")
		}
		logger.Info("waiting vk delete instance")
		return nil
	}

	// 其它阶段，直接删除Pod即可
	if pod == nil {
		_, err = utils.PatchFinalizer(ctx, r.Client, box, utils.RemoveFinalizerOpType, utils.SandboxFinalizer)
		if err != nil {
			logger.Error(err, "update sandbox finalizer failed")
			return err
		}
		logger.Info("remove sandbox finalizer success")
		return nil
	} else if !pod.DeletionTimestamp.IsZero() {
		logger.Info("pod is in deleting, and wait a moment")
		return nil
	}

	err = r.Delete(ctx, pod)
	if err != nil && !errors.IsNotFound(err) {
		logger.Error(err, "delete pod failed")
		return err
	}
	logger.Info("delete pod success")
	return nil
}

func (r *acsControl) createPod(ctx context.Context, box *agentsv1alpha1.Sandbox, newStatus *agentsv1alpha1.SandboxStatus) (*corev1.Pod, error) {
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(box))

	if box.Annotations[utils.SandboxAnnotationDisablePodCreation] == utils.True {
		logger.Info("pod creation disabled")
		return nil, nil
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
	err = r.Create(ctx, pod)
	if err != nil {
		ScaleExpectation.ObserveScale(GetControllerKey(box), expectations.Create, box.Name)
		logger.Error(err, "create pod failed")
		return nil, err
	}
	logger.Info("create pod success", "Body", utils.DumpJson(pod))
	return pod, nil
}

func GenerateAcsPodFromSandbox(ctx context.Context, cli client.Client, box *agentsv1alpha1.Sandbox, revision string) (*corev1.Pod, error) {
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(box))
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
	if utilfeature.DefaultFeatureGate.Enabled(features.FastResumingGate) {
		// 统一休眠模式（先浅休眠，后面深休眠）默认需要带上 hibernate 标
		pod.Annotations[utils.PodAnnotationPauseMode] = utils.PodAnnotationHibernateMode
	}

	// inner code using the controller to inject csi containers
	// fetch the configmap and parse the configuration based on the controller runtime
	podTemplate := &pod.Spec
	injectErr := sidecarutils.InjectPodTemplateCSIAndRuntimeSidecar(ctx, box, podTemplate, cli)
	if injectErr != nil {
		logger.Error(injectErr, "failed to inject pod template with csi sidecar or runtime sidecar")
		return nil, injectErr
	}
	return pod, nil
}

func (r *acsControl) resumeAcsPod(ctx context.Context, pod *corev1.Pod) error {
	logger := logf.FromContext(ctx).WithValues("pod", klog.KObj(pod))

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
	err := r.Status().Patch(ctx, rcvObject, client.RawPatch(types.StrategicMergePatchType, []byte(patchBody)))
	if err != nil {
		logger.Error(err, "resume and patch pod failed")
		return err
	}
	logger.Info("resume and patch pod success with hibernate")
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
	box, pod, revision := opts.Box, opts.Pod, opts.Revision
	state := &inplaceupdate.InPlaceUpdateState{
		Revision:              revision,
		UpdateTimestamp:       metav1.Now(),
		LastContainerStatuses: map[string]inplaceupdate.InPlaceUpdateContainerStatus{},
	}
	// container.name -> container
	originContainers := map[string]corev1.Container{}
	for i := range box.Spec.Template.Spec.Containers {
		obj := box.Spec.Template.Spec.Containers[i]
		originContainers[obj.Name] = obj
	}
	// container.name -> imageId
	originStatus := map[string]string{}
	for _, status := range pod.Status.ContainerStatuses {
		originStatus[status.Name] = status.ImageID
	}

	patchSpec := corev1.PodSpec{}
	for i := range pod.Spec.Containers {
		container := pod.Spec.Containers[i]
		origin, ok := originContainers[container.Name]
		if !ok {
			continue
		}
		if origin.Image == container.Image {
			continue
		}
		patchContainer := corev1.Container{
			Name:  container.Name,
			Image: origin.Image,
		}
		patchSpec.Containers = append(patchSpec.Containers, patchContainer)
		state.UpdateImages = true
		imageId := originStatus[container.Name]
		state.LastContainerStatuses[container.Name] = inplaceupdate.InPlaceUpdateContainerStatus{
			ImageID: imageId,
		}
	}
	if len(patchSpec.Containers) == 0 {
		return ""
	}

	annotations := map[string]string{
		inplaceupdate.PodAnnotationInPlaceUpdateStateKey: utils.DumpJson(state),
		// sandbox 原地升级场景：
		// 1. 在 sandbox 创建的时候需要吧 imagecache 关闭掉（这部分配置在 sandboxset 用户加上的）
		// 2. 在原地升级的时候，需要把开关再打开
		utils.PodAnnotationEnableAcsImageCacheOld: "true",
		utils.PodAnnotationEnableAcsImageCacheNew: "true",
	}
	labels := map[string]string{
		agentsv1alpha1.PodLabelTemplateHash: revision,
	}
	return fmt.Sprintf(`{"metadata":{"annotations":%s,"labels":%s},"spec":%s}`, utils.DumpJson(annotations), utils.DumpJson(labels), utils.DumpJson(patchSpec))
}

// updateSandboxPodInfo updates sandbox status with pod information for resume scenarios.
func updateSandboxPodInfo(pod *corev1.Pod, newStatus *agentsv1alpha1.SandboxStatus) {
	newStatus.NodeName = pod.Spec.NodeName
	newStatus.SandboxIp = pod.Status.PodIP
	newStatus.PodInfo = agentsv1alpha1.PodInfo{
		PodIP:    pod.Status.PodIP,
		NodeName: pod.Spec.NodeName,
		PodUID:   pod.UID,
	}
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
