/*
Copyright 2026.
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package core

import (
	"context"
	"fmt"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (r *acsControl) normalPausing(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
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
	if rCond := utils.GetSandboxCondition(newStatus, string(agentsv1alpha1.SandboxConditionReady)); rCond != nil && rCond.Status == metav1.ConditionTrue {
		rCond.Status = metav1.ConditionFalse
		rCond.LastTransitionTime = metav1.Now()
		utils.SetSandboxCondition(newStatus, *rCond)
	}

	var err error
	switch cond.Reason {
	case agentsv1alpha1.SandboxPausedReasonSetPause:
		// 如果不包含 pause 涉及的annotations，需要 patch 上
		if !isContainPodNormalPausedAnnotations(pod) {
			clone := pod.DeepCopy()
			body := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s","%s":"%s"}}}`, utils.PodAnnotationSandboxPause, utils.True, utils.PodAnnotationReserveInstance, utils.True)
			err = r.TraceOperation(ctx, AcsPausePod, pod, func() error {
				return r.Patch(ctx, clone, client.RawPatch(types.StrategicMergePatchType, []byte(body)))
			})
			if err != nil {
				klog.ErrorS(err, "Patch Pod Annotation Failed",
					"sandbox", klog.KObj(box), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
				return err
			}
			klog.InfoS("Patch pod annotations success",
				"sandbox", klog.KObj(box), "at", agentsv1alpha1.SandboxPausedReasonSetPause)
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
			klog.InfoS("Sandbox wait pod paused", "sandbox", klog.KObj(box))
			return nil
		}
		// 删除 Pod
		err = r.TraceOperationTreatNotFoundAsSuccess(ctx, AcsDeletePod, pod, func() error {
			return r.Delete(ctx, pod, &client.DeleteOptions{GracePeriodSeconds: pointer.Int64(30)})
		})
		if err != nil && !errors.IsNotFound(err) {
			klog.ErrorS(err, "Delete pod failed", "sandbox", klog.KObj(box))
			return err
		}
		klog.InfoS("Delete pod success", "sandbox", klog.KObj(box))
	}
	return nil
}

func (r *acsControl) normalResuming(ctx context.Context, args EnsureFuncArgs) error {
	pod, box, newStatus := args.Pod, args.Box, args.NewStatus
	// 首先创建 Pod
	var err error
	// 底层实例已经释放，深休眠场景。先创建Pod，再 resume Pod
	if pod == nil {
		if box.Annotations[utils.SandboxAnnotationDisablePodCreation] == utils.True {
			klog.InfoS("pod creation disabled", "sandbox", klog.KObj(box))
			return nil
		}
		delta := r.checkpointControl.GetPodTemplateDelta(ctx, box)
		if pod, err = r.podControl.CreatePod(ctx, CreatePodArgs{Box: box, NewStatus: newStatus, PodTemplateDelta: delta}); err != nil {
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
	}
	return nil
}

// ACS场景，休眠 Pod 需要带上 PodAnnotationSandboxPause 和 PodAnnotationReserveInstance 标
func isContainPodNormalPausedAnnotations(pod *corev1.Pod) bool {
	if value, ok := pod.Annotations[utils.PodAnnotationSandboxPause]; !ok || value != utils.True {
		return false
	}
	if value, ok := pod.Annotations[utils.PodAnnotationReserveInstance]; !ok || value != utils.True {
		return false
	}
	return true
}
