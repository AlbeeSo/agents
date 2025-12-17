/*
Copyright 2025.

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

package e2e

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	utils2 "github.com/openkruise/agents/test/e2e/utils"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("Test Checkpoint", Ordered, func() {

	BeforeAll(func() {
		By("cleaning up legacy pods")
		ctx := context.Background()
		Expect(k8sClient.DeleteAllOf(ctx, &corev1.Pod{},
			client.InNamespace(Namespace),
			client.MatchingLabels(utils2.GetE2EMarker()),
		)).To(Succeed())
		Expect(k8sClient.DeleteAllOf(ctx, &agentsv1alpha1.Checkpoint{},
			client.InNamespace(Namespace),
			client.MatchingLabels(utils2.GetE2EMarker()),
		)).To(Succeed())
	})

	It("create memory,filesystem checkpoint", func() {
		ctx := context.Background()
		ns := createNamespace(ctx)
		defer func() {
			Expect(k8sClient.DeleteAllOf(ctx, &corev1.Pod{},
				client.InNamespace(ns),
				client.MatchingLabels(utils2.GetE2EMarker()),
			)).To(Succeed())
			Expect(k8sClient.DeleteAllOf(ctx, &agentsv1alpha1.Checkpoint{},
				client.InNamespace(ns),
				client.MatchingLabels(utils2.GetE2EMarker()),
			)).To(Succeed())
		}()

		By("create first pod")
		pod, _ := createCheckpointPod(ctx, ns, "checkpoint", "enabled", func(template *corev1.PodTemplateSpec) {
			template.Annotations = map[string]string{
				utils.PodAnnotationEnablePaused: utils.True,
			}
			template.Spec.Containers[0].Env = append(template.Spec.Containers[0].Env, corev1.EnvVar{
				Name:  "__ECI_VM_IMAGE_ID__",
				Value: "m-bp124d6nzmj20iv4rjur",
			})
		})
		fmt.Printf("pod %s/%s created\n", pod.Namespace, pod.Name)

		By("wait pod ready")
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name:      pod.Name,
				Namespace: pod.Namespace,
			}, pod)).To(Succeed())
			g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
			cond := utils.GetPodCondition(&pod.Status, corev1.PodReady)
			g.Expect(cond.Status).To(Equal(corev1.ConditionTrue))
		}, time.Minute, time.Second).Should(Succeed())

		By("checkpoint pod first time")
		checkpoint := createCheckpoint(ctx, ns, agentsv1alpha1.CheckpointSpec{
			PodName: pointer.String(pod.Name),
		})
		By("wait checkpoint succeed")
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name:      checkpoint.Name,
				Namespace: checkpoint.Namespace,
			}, checkpoint)).To(Succeed())
			g.Expect(checkpoint.Status.Phase).To(Equal(agentsv1alpha1.CheckpointSucceeded))
		}, time.Minute, time.Second).Should(Succeed())
	})
})

func createCheckpoint(ctx context.Context, ns string, spec agentsv1alpha1.CheckpointSpec) *agentsv1alpha1.Checkpoint {
	obj := &agentsv1alpha1.Checkpoint{
		ObjectMeta: metav1.ObjectMeta{
			Name:      *spec.PodName,
			Namespace: ns,
		},
		Spec: spec,
	}
	Expect(k8sClient.Create(ctx, obj)).To(Succeed())
	return obj
}

func createCheckpointPod(ctx context.Context, ns, describe, it string, modifiers ...func(*corev1.PodTemplateSpec)) (pod *corev1.Pod, cleanup func()) {
	template := getInnerPodTemplate(map[string]string{
		LabelDescribe: describe,
		LabelIt:       it,
	}, nil, modifiers...)
	pod = &corev1.Pod{
		ObjectMeta: template.ObjectMeta,
		Spec:       template.Spec,
	}
	pod.Name = fmt.Sprintf("%s-%s-%s", describe, it, rand.String(5))
	pod.Namespace = ns
	Expect(k8sClient.Create(ctx, pod)).To(Succeed())
	return pod, func() {
		Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
	}
}

func getInnerPodTemplate(labels, annotations map[string]string,
	modifiers ...func(*corev1.PodTemplateSpec)) corev1.PodTemplateSpec {
	container := corev1.Container{
		Name:            "main-container",
		Image:           "anolis-registry.cn-zhangjiakou.cr.aliyuncs.com/openanolis/nginx:1.14.1-8.6",
		ImagePullPolicy: corev1.PullIfNotPresent,
		Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("1"),
				corev1.ResourceMemory:           resource.MustParse("1Gi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("30Gi"),
			},
		},
	}

	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{container},
		},
	}
	for _, processor := range modifiers {
		processor(&template)
	}
	return template
}

func createNamespace(ctx context.Context) string {
	rand.Seed(time.Now().UnixNano())
	chars := "abcdefghijklmnopqrstuvwxyz0123456789"
	suffix := make([]byte, 5)
	for i := range suffix {
		suffix[i] = chars[rand.Intn(len(chars))]
	}
	name := "checkpoint-e2e-" + string(suffix)
	obj := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
	}
	Expect(k8sClient.Create(ctx, obj)).To(Succeed())
	return name
}
