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
	"testing"
	"time"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/sandbox/core"
	"github.com/openkruise/agents/pkg/utils"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestIsAutoCreateSandboxPod(t *testing.T) {
	testCases := []struct {
		name     string
		pod      *corev1.Pod
		expected bool
	}{
		{
			name:     "pod is nil",
			pod:      nil,
			expected: false,
		},
		{
			name: "pod with deletion timestamp",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "test-pod",
					Namespace:         "default",
					DeletionTimestamp: &metav1.Time{Time: time.Now()},
					Annotations: map[string]string{
						utils.PodAnnotationEnableAutoCreateSandbox: utils.True,
					},
				},
			},
			expected: false,
		},
		{
			name: "pod without annotation",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
				},
			},
			expected: false,
		},
		{
			name: "pod with annotation set to false",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationEnableAutoCreateSandbox: utils.False,
					},
				},
			},
			expected: false,
		},
		{
			name: "pod with annotation set to true",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationEnableAutoCreateSandbox: utils.True,
					},
				},
			},
			expected: true,
		},
		{
			name: "pod with annotation set to empty string",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationEnableAutoCreateSandbox: "",
					},
				},
			},
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := isAutoCreateSandboxPod(tc.pod)
			if result != tc.expected {
				t.Errorf("expected %v, got %v", tc.expected, result)
			}
		})
	}
}

func TestSandboxReconciler_CreateSandboxFromPod(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	testCases := []struct {
		name            string
		pod             *corev1.Pod
		expectedError   bool
		expectedRequeue time.Duration
		setupGate       func() func()
		validateSandbox func(t *testing.T, fakeClient client.Client, pod *corev1.Pod)
	}{
		{
			name: "create sandbox from basic pod",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					Labels: map[string]string{
						"app": "test",
					},
					Annotations: map[string]string{
						"key1": "value1",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证基本属性
				if sandbox.Name != pod.Name {
					t.Errorf("expected sandbox name %s, got %s", pod.Name, sandbox.Name)
				}
				if sandbox.Namespace != pod.Namespace {
					t.Errorf("expected sandbox namespace %s, got %s", pod.Namespace, sandbox.Namespace)
				}

				// 验证 finalizer
				found := false
				for _, f := range sandbox.Finalizers {
					if f == utils.SandboxFinalizer {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("expected finalizer %s not found", utils.SandboxFinalizer)
				}

				// 验证 annotations
				if sandbox.Annotations["key1"] != "value1" {
					t.Errorf("expected annotation key1=value1, got %s", sandbox.Annotations["key1"])
				}
				
				// 验证高优先级注解
				if sandbox.Annotations[agentsv1alpha1.SandboxAnnotationPriority] != "100" {
					t.Errorf("expected priority annotation to be 100, got %s", sandbox.Annotations[agentsv1alpha1.SandboxAnnotationPriority])
				}
				
				// 验证 hash annotation
				if sandbox.Annotations[agentsv1alpha1.SandboxHashWithoutImageAndResources] == "" {
					t.Errorf("expected hash annotation to be set")
				}

				// 验证 spec
				if sandbox.Spec.Template == nil {
					t.Errorf("expected sandbox spec template to be set")
				}
				if len(sandbox.Spec.Template.Spec.Containers) != 1 {
					t.Errorf("expected 1 container, got %d", len(sandbox.Spec.Template.Spec.Containers))
				}
			},
		},
		{
			name: "create sandbox with pause time annotation",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-pause",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationPauseTime: "1704067200000000000", // 2024-01-01 00:00:00 UTC in nanoseconds
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证 pause time
				if sandbox.Spec.PauseTime == nil {
					t.Errorf("expected pause time to be set")
				} else {
					expectedTime := time.Unix(0, 1704067200000000000)
					if !sandbox.Spec.PauseTime.Time.Equal(expectedTime) {
						t.Errorf("expected pause time %v, got %v", expectedTime, sandbox.Spec.PauseTime.Time)
					}
				}
			},
		},
		{
			name: "create sandbox with shutdown time annotation",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-shutdown",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationShutdownTime: "1704153600000000000", // 2024-01-02 00:00:00 UTC in nanoseconds
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证 shutdown time
				if sandbox.Spec.ShutdownTime == nil {
					t.Errorf("expected shutdown time to be set")
				} else {
					expectedTime := time.Unix(0, 1704153600000000000)
					if !sandbox.Spec.ShutdownTime.Time.Equal(expectedTime) {
						t.Errorf("expected shutdown time %v, got %v", expectedTime, sandbox.Spec.ShutdownTime.Time)
					}
				}
			},
		},
		{
			name: "create sandbox with both pause and shutdown time annotations",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-both",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationPauseTime:    "1704067200000000000",
						utils.PodAnnotationShutdownTime: "1704153600000000000",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证 pause time 和 shutdown time
				if sandbox.Spec.PauseTime == nil {
					t.Errorf("expected pause time to be set")
				}
				if sandbox.Spec.ShutdownTime == nil {
					t.Errorf("expected shutdown time to be set")
				}
			},
		},
		{
			name: "create sandbox with invalid pause time annotation - should succeed but not set pause time",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-invalid-pause",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationPauseTime: "invalid-timestamp",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证 pause time 没有被设置
				if sandbox.Spec.PauseTime != nil {
					t.Errorf("expected pause time to be nil for invalid annotation, got %v", sandbox.Spec.PauseTime)
				}
			},
		},
		{
			name: "create sandbox with invalid shutdown time annotation - should succeed but not set shutdown time",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-invalid-shutdown",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationShutdownTime: "invalid-timestamp",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证 shutdown time 没有被设置
				if sandbox.Spec.ShutdownTime != nil {
					t.Errorf("expected shutdown time to be nil for invalid annotation, got %v", sandbox.Spec.ShutdownTime)
				}
			},
		},
		{
			name: "create sandbox with empty pause time annotation - should not set pause time",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-empty-pause",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationPauseTime: "",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				sandbox := &agentsv1alpha1.Sandbox{}
				err := fakeClient.Get(context.TODO(), types.NamespacedName{
					Name:      pod.Name,
					Namespace: pod.Namespace,
				}, sandbox)
				if err != nil {
					t.Fatalf("failed to get created sandbox: %v", err)
				}

				// 验证 pause time 没有被设置
				if sandbox.Spec.PauseTime != nil {
					t.Errorf("expected pause time to be nil for empty annotation, got %v", sandbox.Spec.PauseTime)
				}
			},
		},
		{
			name: "create sandbox when sandbox already exists - should not return error",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-exists",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				// 这个测试用例会预先创建一个同名的 sandbox
				// 验证不会返回错误
			},
		},
		{
			name:            "create sandbox with SandboxCreatePodRateLimitGate enabled - not in creating track",
			expectedRequeue: 0,
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-ratelimit",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "nginx", Image: "nginx:latest"}},
				},
			},
			setupGate: func() func() {
				_ = utilfeature.DefaultMutableFeatureGate.Set("SandboxCreatePodRateLimitGate=true")
				return func() {
					_ = utilfeature.DefaultMutableFeatureGate.Set("SandboxCreatePodRateLimitGate=false")
				}
			},
			expectedError: false,
			validateSandbox: func(t *testing.T, fakeClient client.Client, pod *corev1.Pod) {
				// sandbox 刚创建，CreationTimestamp 为零小，不在 creating track，应返回 0 duration
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// 设置 feature gate
			if tc.setupGate != nil {
				teardown := tc.setupGate()
				defer teardown()
			}

			// 创建 fake client
			var initObjs []client.Object
			if tc.name == "create sandbox when sandbox already exists - should not return error" {
				// 预先创建一个同名的 sandbox
				existingSandbox := &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      tc.pod.Name,
						Namespace: tc.pod.Namespace,
					},
				}
				initObjs = append(initObjs, existingSandbox)
			}

			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(initObjs...).
				Build()

			// 创建 reconciler
			reconciler := &SandboxReconciler{
				Client:      fakeClient,
				Scheme:      scheme,
				rateLimiter: core.NewRateLimiter(),
			}

			// 执行测试
			requeue, err := reconciler.createSandboxFromPod(context.TODO(), tc.pod)

			// 验证错误
			if tc.expectedError && err == nil {
				t.Errorf("expected error but got nil")
			}
			if !tc.expectedError && err != nil {
				t.Errorf("expected no error but got: %v", err)
			}

			// 验证 requeue duration
			if tc.expectedRequeue > 0 && requeue <= 0 {
				t.Errorf("expected requeue duration > 0, got %v", requeue)
			}

			// 执行自定义验证
			if tc.validateSandbox != nil && !tc.expectedError {
				tc.validateSandbox(t, fakeClient, tc.pod)
			}
		})
	}
}
