package core

import (
	"context"
	"fmt"
	"strings"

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
	"github.com/openkruise/agents/pkg/sandbox-manager/consts"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/configuration"
	"github.com/openkruise/agents/pkg/utils/inplaceupdate"
)

const (
	AcsControlName        = "acs"
	SandboxPodNotFoundMsg = "Sandbox Pod Not Found"
)

type acsControl struct {
	client.Client
	recorder             record.EventRecorder
	inplaceUpdateControl *inplaceupdate.InPlaceUpdateControl
}

func NewAcsControl(c client.Client, recorder record.EventRecorder) SandboxControl {
	control := &acsControl{
		Client:   c,
		recorder: recorder,
	}
	control.inplaceUpdateControl = inplaceupdate.NewInPlaceUpdateControl(control.Client, AcsGeneratePatchBodyFunc)
	return control
}

func (r *acsControl) EnsureSandboxRunning(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 如果 Pod 不存在，首先需要创建 Pod
	if pod == nil {
		if _, err := r.createPod(ctx, box, newStatus); err != nil && !errors.IsAlreadyExists(err) {
			return err
		}
		return nil

	} else if pod.Status.Phase == corev1.PodRunning || utils.NeedsBypassSandbox(pod) {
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
	}
	return nil
}

func (r *acsControl) EnsureSandboxUpdated(ctx context.Context, args EnsureFuncArgs) error {
	pod, _, newStatus := args.Pod, args.Box, args.NewStatus
	// Running 状态如果 Pod 不在了，应该是异常情况。
	if pod == nil {
		newStatus.Phase = agentsv1alpha1.SandboxFailed
		newStatus.Message = SandboxPodNotFoundMsg
		return nil
	}

	// resume pod 时需要使用 podInfo 来恢复一些重要的配置
	// update sandbox status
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
	} else if cond.Status == metav1.ConditionTrue {
		return nil
	}

	// paused 阶段将 ready 设置为 false
	if rCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady)); rCond.Status == metav1.ConditionTrue {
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
			body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s","%s":"%s"}}}`, utils.PodAnnotationSandboxPause, utils.True, utils.PodAnnotationReserveInstance, utils.True)
			if err = r.Patch(context.TODO(), clone, client.RawPatch(types.StrategicMergePatchType, []byte(body))); err != nil {
				logger.Error(err, "Patch Pod Annotation Failed",
					"at", agentsv1alpha1.SandboxPausedReasonSetPause)
				return err
			}
			logger.Info("Patch pod annotations success",
				"at", agentsv1alpha1.SandboxPausedReasonSetPause)
			return nil
		}

		podCond := utils.GetPodCondition(&pod.Status, utils.PodConditionContainersPaused)
		if podCond == nil || podCond.Status == corev1.ConditionFalse {
		} else {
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
			cond.Status = metav1.ConditionTrue
			utils.SetSandboxCondition(newStatus, *cond)
			return nil
		}
		// Pod 删除未完成，等待
		if !pod.DeletionTimestamp.IsZero() {
			logger.Info("Sandbox wait pod paused")
			return nil
		}
		// 删除 Pod
		err = r.Delete(ctx, pod, &client.DeleteOptions{GracePeriodSeconds: pointer.Int64(30)})
		if err != nil && !errors.IsNotFound(err) {
			logger.Error(err, "Delete pod failed")
			return err
		}
		logger.Info("Delete pod success")
	}
	return nil
}

func (r *acsControl) EnsureSandboxResumed(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 首先创建 Pod
	var err error
	if pod == nil {
		pod, err = r.createPod(ctx, box, newStatus)
		if err != nil && !errors.IsAlreadyExists(err) {
			return err
			// 如果已经存在了，需要等待 informer 缓存数据
		} else if errors.IsAlreadyExists(err) {
			return nil
		}
		// ACS场景Resume逻辑如下：
		// 1. 创建Pod带上 podInfo 中记录的 annotations、labels
		// 2. 创建 Pod 增加一个额外的 annotations ops.alibabacloud.com/recreating
		// 3. vk reconcile 时对于 annotations ops.alibabacloud.com/recreating 的Pod会跳过，不会处理
		// 4. sandbox-controller 创建Pod之后，立马 patch pod.status.condition[ContainersPaused]=true，并且去掉 pod annotations ops.alibabacloud.com/recreating
		// 5. vk 看到上述Pod，pod.status.condition[ContainersPaused]=true 并且 没有 annotations ops.alibabacloud.com/recreating 会直接调用 plm resume 接口
		if err = r.resumeAcsPod(ctx, pod); err != nil {
			return err
		}
		// 兜底场景：如果第一次创建 Create Pod成功了，但是 patch pod 失败了，需要这里进行兜底。
	} else if v, ok := pod.Annotations[utils.PodAnnotationPodRecreating]; ok && v == "true" {
		if err = r.resumeAcsPod(ctx, pod); err != nil {
			return err
		}
	}

	if pod != nil && pod.Status.Phase == corev1.PodRunning {
		newStatus.Phase = agentsv1alpha1.SandboxRunning
		pCond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
		rCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady))
		if pCond != nil && string(pCond.Status) != string(rCond.Status) {
			rCond.Status = metav1.ConditionStatus(pCond.Status)
			rCond.LastTransitionTime = pCond.LastTransitionTime
		}
		utils.SetSandboxCondition(newStatus, *rCond)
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
		logger.Info("Waiting VK delete instance")
		return nil
	}

	// 其它阶段，直接删除Pod即可
	if pod == nil {
		_, err = utils.PatchFinalizer(ctx, r.Client, box, utils.RemoveFinalizerOpType, utils.SandboxFinalizer)
		if err != nil {
			fmt.Println(err.Error())
			logger.Error(err, "update sandbox finalizer failed")
			return err
		}
		logger.V(consts.DebugLogLevel).Info("remove sandbox finalizer success")
		return nil
	} else if !pod.DeletionTimestamp.IsZero() {
		logger.Info("Pod is in deleting, and wait a moment")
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
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       box.Namespace,
			Name:            box.Name,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(box, sandboxControllerKind)},
			Labels:          box.Spec.Template.Labels,
			Annotations:     box.Spec.Template.Annotations,
		},
		Spec: box.Spec.Template.Spec,
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	// 如果用户不配置，默认为false
	if pod.Spec.AutomountServiceAccountToken == nil {
		pod.Spec.AutomountServiceAccountToken = pointer.Bool(false)
	}
	pod.Annotations[utils.PodAnnotationCreatedBy] = utils.CreatedBySandbox
	pod.Annotations[utils.PodAnnotationEnablePaused] = utils.True
	if len(box.Spec.PersistentContents) > 0 {
		contents := strings.Join(box.Spec.PersistentContents, ",")
		pod.Annotations[utils.PodAnnotationSandboxPersistentContent] = contents
	}
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	// todo, when resume, create Pod based on the revision from the paused state.
	pod.Labels[agentsv1alpha1.PodLabelTemplateHash] = newStatus.UpdateRevision
	// 当sandbox在resume状态时，需要带上一些额外的annotations
	if newStatus.Phase == agentsv1alpha1.SandboxResuming {
		utils.InjectResumedPod(box, pod)
	}
	err := r.Create(ctx, pod)
	if err != nil {
		logger.Error(err, "create pod failed")
		return nil, err
	}
	logger.Info("Create pod success", "Body", utils.DumpJson(pod))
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
	logger.Info("resume and patch pod success")
	return nil
}

// ACS场景，休眠 Pod 需要带上 PodAnnotationSandboxPause 和 PodAnnotationReserveInstance 标
func isContainPodPausedAnnotations(pod *corev1.Pod) bool {
	if value, ok := pod.Annotations[utils.PodAnnotationSandboxPause]; !ok || value != utils.True {
		return false
	}
	if value, ok := pod.Annotations[utils.PodAnnotationReserveInstance]; !ok || value != utils.True {
		return false
	}
	return true
}

func (r *acsControl) handleInplaceUpdateSandbox(ctx context.Context, args EnsureFuncArgs) (bool, error) {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(box))

	_, hashWithoutImageAndResource := HashSandbox(box)
	// old Pod do not include Labels[pod-template-hash] and do not support inplace update.
	if pod.Labels[agentsv1alpha1.PodLabelTemplateHash] == "" {
		return true, nil
		// todo, update inplaceupdate condition
	} else if box.Annotations[agentsv1alpha1.SandboxHashWithoutImageAndResources] != hashWithoutImageAndResource {
		logger.Info("sandbox hash-without-image-resources changed, and does not permit in-place upgrades", "old hash",
			box.Annotations[agentsv1alpha1.SandboxHashWithoutImageAndResources], "new hash", hashWithoutImageAndResource)
		r.recorder.Eventf(box, corev1.EventTypeWarning, "InplaceUpdateForbidden", "InplaceUpdate only support image, resources")
		return true, nil
	}
	// revision consistent
	if pod.Labels[agentsv1alpha1.PodLabelTemplateHash] == newStatus.UpdateRevision {
		// inplace update is incompleted
		if !inplaceupdate.IsInplaceUpdateCompleted(ctx, pod) {
			return false, nil
		}
		cond := metav1.Condition{
			Type:               string(agentsv1alpha1.SandboxConditionInplaceUpdate),
			Status:             metav1.ConditionTrue,
			Reason:             agentsv1alpha1.SandboxInplaceUpdateReasonSucceeded,
			LastTransitionTime: metav1.Now(),
		}
		utils.SetSandboxCondition(newStatus, cond)
		return true, nil
	}

	state, err := inplaceupdate.GetPodInPlaceUpdateState(pod)
	if err != nil {
		return false, err
		// state!=nil indicates that an in-place upgrade has already been performed previously.
	} else if state != nil {
		// currently, multiple in-place updates are not supported.
		logger.Info("currently, multiple in-place updates are not supported")
		r.recorder.Eventf(box, corev1.EventTypeWarning, "InplaceUpdateForbidden", "currently, multiple in-place updates are not supported")
		// inplace update is incompleted
		if !inplaceupdate.IsInplaceUpdateCompleted(ctx, pod) {
			return false, nil
		}
		return true, nil
	}

	// start inplace update sandbox
	opts := inplaceupdate.InPlaceUpdateOptions{Pod: pod, Box: box, Revision: newStatus.UpdateRevision}
	changed, err := r.inplaceUpdateControl.Update(ctx, opts)
	if err != nil {
		return false, err
	} else if !changed {
		return true, nil
	}
	// update sandbox inplace-update
	cond := metav1.Condition{
		Type:               string(agentsv1alpha1.SandboxConditionInplaceUpdate),
		Status:             metav1.ConditionFalse,
		Reason:             agentsv1alpha1.SandboxInplaceUpdateReasonInplaceUpdating,
		LastTransitionTime: metav1.Now(),
	}
	utils.SetSandboxCondition(newStatus, cond)
	cond = metav1.Condition{
		Type:               string(agentsv1alpha1.SandboxConditionReady),
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.Now(),
		Reason:             agentsv1alpha1.SandboxReadyReasonInplaceUpdating,
		Message:            "inplace update is incompleted",
	}
	utils.SetSandboxCondition(newStatus, cond)
	return false, nil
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
