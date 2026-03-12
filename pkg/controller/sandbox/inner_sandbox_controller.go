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

package sandbox

import (
	"context"
	"strconv"
	"time"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/sandbox/core"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/utils"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

func isAutoCreateSandboxPod(pod *corev1.Pod) bool {
	return pod != nil && pod.DeletionTimestamp.IsZero() && pod.Annotations[utils.PodAnnotationEnableAutoCreateSandbox] == utils.True
}
func (r *SandboxReconciler) createSandboxFromPod(ctx context.Context, pod *corev1.Pod) (time.Duration, error) {
	logger := logf.FromContext(ctx).WithValues("pod", klog.KObj(pod))
	pod.ManagedFields = nil
	box := &agentsv1alpha1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:        pod.Name,
			Namespace:   pod.Namespace,
			Annotations: pod.Annotations,
			Labels:      pod.Labels,
		},
		Spec: agentsv1alpha1.SandboxSpec{
			EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
				Template: &corev1.PodTemplateSpec{
					ObjectMeta: pod.ObjectMeta,
					Spec:       pod.Spec,
				},
			},
		},
	}
	controllerutil.AddFinalizer(box, utils.SandboxFinalizer)
	if box.Annotations == nil {
		box.Annotations = make(map[string]string)
	}
	// 这种场景默认是高优先级
	box.Annotations[agentsv1alpha1.SandboxAnnotationPriority] = "100"
	_, hashWithoutImageAndResource := core.HashSandbox(box)
	box.Annotations[agentsv1alpha1.SandboxHashWithoutImageAndResources] = hashWithoutImageAndResource
	if str, ok := pod.Annotations[utils.PodAnnotationPauseTime]; ok && str != "" {
		nanoTimestamp, err := strconv.ParseInt(str, 10, 64)
		if err != nil {
			logger.Error(err, "ParseInt PodAnnotationPauseTime failed", "PodAnnotationPauseTime", str)
		} else {
			t := time.Unix(0, nanoTimestamp)
			metaTime := metav1.NewTime(t)
			box.Spec.PauseTime = &metaTime
		}
	}
	if str, ok := pod.Annotations[utils.PodAnnotationShutdownTime]; ok && str != "" {
		nanoTimestamp, err := strconv.ParseInt(str, 10, 64)
		if err != nil {
			logger.Error(err, "ParseInt PodAnnotationShutdownTime failed", "PodAnnotationShutdownTime", str)
		} else {
			t := time.Unix(0, nanoTimestamp)
			metaTime := metav1.NewTime(t)
			box.Spec.ShutdownTime = &metaTime
		}
	}
	if err := client.IgnoreAlreadyExists(r.Client.Create(ctx, box)); err != nil {
		logger.Error(err, "create sandbox failed")
		return 0, err
	}
	logger.Info("Create sandbox success", "Body", utils.DumpJson(box))
	if !utilfeature.DefaultFeatureGate.Enabled(features.SandboxCreatePodRateLimitGate) {
		return 0, nil
	}

	var requeueDuration time.Duration
	// At this point, the sandbox status may have changed, so we need to process it
	if inCreatingTrack := r.rateLimiter.UpdateRateLimiter(box); inCreatingTrack {
		requeueDuration = box.CreationTimestamp.Time.Add(time.Duration(core.MaxSandboxCreateDelay()) * time.Second).Sub(time.Now())
	}
	return requeueDuration, nil
}
