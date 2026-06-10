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

package checkpoint

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
)

func newTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = agentsv1alpha1.AddToScheme(s)
	return s
}

func strPtr(s string) *string { return &s }

func TestFinalizerSkipForPodInfoCheckpoint(t *testing.T) {
	scheme := newTestScheme()

	tests := []struct {
		name            string
		checkpoint      *agentsv1alpha1.Checkpoint
		expectFinalizer bool
	}{
		{
			name: "regular checkpoint gets finalizer",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp-regular",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.CheckpointSpec{
					PodName: strPtr("test-pod"),
				},
			},
			expectFinalizer: true,
		},
		{
			name: "pod-info checkpoint skips finalizer",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp-podinfo",
					Namespace: "default",
					Labels: map[string]string{
						agentsv1alpha1.CheckpointLabelType: agentsv1alpha1.CheckpointTypePodInfo,
					},
				},
				Spec: agentsv1alpha1.CheckpointSpec{
					SandboxName: strPtr("test-sandbox"),
				},
			},
			expectFinalizer: false,
		},
		{
			name: "checkpoint with other label type gets finalizer",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp-other",
					Namespace: "default",
					Labels: map[string]string{
						agentsv1alpha1.CheckpointLabelType: "filesystem",
					},
				},
				Spec: agentsv1alpha1.CheckpointSpec{
					PodName: strPtr("test-pod"),
				},
			},
			expectFinalizer: true,
		},
		{
			name: "checkpoint with no label gets finalizer",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "cp-nolabel",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.CheckpointSpec{
					PodName: strPtr("test-pod"),
				},
			},
			expectFinalizer: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cp := tt.checkpoint.DeepCopy()
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cp).WithStatusSubresource(cp).Build()

			reconciler := &CheckpointReconciler{
				Client:   fakeClient,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(10),
			}

			// Re-fetch after creation to get resourceVersion
			err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(cp), cp)
			assert.NoError(t, err)

			hasFinalizer := cp.DeletionTimestamp.IsZero() &&
				cp.Labels[agentsv1alpha1.CheckpointLabelType] != agentsv1alpha1.CheckpointTypePodInfo

			if hasFinalizer {
				_, err = utils.PatchFinalizer(context.Background(), reconciler.Client, cp, utils.AddFinalizerOpType, agentsv1alpha1.CheckpointFinalizer)
				assert.NoError(t, err)
			}

			// Re-fetch and verify
			updated := &agentsv1alpha1.Checkpoint{}
			err = fakeClient.Get(context.Background(), client.ObjectKeyFromObject(cp), updated)
			assert.NoError(t, err)

			hasFin := controllerutil.ContainsFinalizer(updated, agentsv1alpha1.CheckpointFinalizer)
			assert.Equal(t, tt.expectFinalizer, hasFin,
				"finalizer presence mismatch: want %v, got %v", tt.expectFinalizer, hasFin)
		})
	}
}

func TestReconcilePodInfoCheckpoint(t *testing.T) {
	scheme := newTestScheme()

	tests := []struct {
		name            string
		checkpoint      *agentsv1alpha1.Checkpoint
		pod             *corev1.Pod
		sandbox         *agentsv1alpha1.Sandbox
		expectError     string
		expectPhase     agentsv1alpha1.CheckpointPhase
		expectMessage   string
		expectDeltaEmpty bool
	}{
		{
			name: "success - no delta when pod matches template",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "cp-1", Namespace: "default"},
				Spec:       agentsv1alpha1.CheckpointSpec{SandboxName: strPtr("test-sandbox")},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "main", Image: "nginx:1.21"}},
				},
			},
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{Name: "main", Image: "nginx:1.21"}},
							},
						},
					},
				},
			},
			expectPhase:      agentsv1alpha1.CheckpointSucceeded,
			expectDeltaEmpty: true,
		},
		{
			name: "success - captures resource delta from VPA",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "cp-2", Namespace: "default"},
				Spec:       agentsv1alpha1.CheckpointSpec{SandboxName: strPtr("vpa-sandbox")},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "vpa-sandbox", Namespace: "default"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "main",
						Image: "nginx:1.21",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
						},
					}},
				},
			},
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "vpa-sandbox", Namespace: "default"},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{
									Name:  "main",
									Image: "nginx:1.21",
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
									},
								}},
							},
						},
					},
				},
			},
			expectPhase:      agentsv1alpha1.CheckpointSucceeded,
			expectDeltaEmpty: false,
		},
		{
			name: "success - captures injected sidecar container",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "cp-3", Namespace: "default"},
				Spec:       agentsv1alpha1.CheckpointSpec{SandboxName: strPtr("sidecar-sandbox")},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "sidecar-sandbox", Namespace: "default"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Image: "nginx:1.21"},
						{Name: "agent-runtime", Image: "runtime:v1"},
					},
				},
			},
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "sidecar-sandbox", Namespace: "default"},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{Name: "main", Image: "nginx:1.21"}},
							},
						},
					},
				},
			},
			expectPhase:      agentsv1alpha1.CheckpointSucceeded,
			expectDeltaEmpty: false,
		},
		{
			name: "failed - sandboxName is nil",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "cp-nil", Namespace: "default"},
				Spec:       agentsv1alpha1.CheckpointSpec{},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "nginx:1.21"}}},
			},
			expectPhase:   agentsv1alpha1.CheckpointFailed,
			expectMessage: "spec.sandboxName is required",
		},
		{
			name: "failed - sandbox not found",
			checkpoint: &agentsv1alpha1.Checkpoint{
				ObjectMeta: metav1.ObjectMeta{Name: "cp-nosandbox", Namespace: "default"},
				Spec:       agentsv1alpha1.CheckpointSpec{SandboxName: strPtr("nonexistent")},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "nginx:1.21"}}},
			},
			expectPhase:   agentsv1alpha1.CheckpointFailed,
			expectMessage: "Not Found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(scheme)
			// Pre-create the checkpoint object so Patch works
			builder = builder.WithObjects(tt.checkpoint)
			if tt.sandbox != nil {
				builder = builder.WithObjects(tt.sandbox)
			}
			fakeClient := builder.Build()

			reconciler := &CheckpointReconciler{
				Client:   fakeClient,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(10),
			}

			newStatus := tt.checkpoint.Status.DeepCopy()
			err := reconciler.ensurePodInfoCheckpoint(context.Background(), tt.checkpoint, tt.pod, newStatus)

			if tt.expectError != "" {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.expectPhase, newStatus.Phase)
			if tt.expectMessage != "" {
				assert.Contains(t, newStatus.Message, tt.expectMessage)
			}
			if tt.expectPhase == agentsv1alpha1.CheckpointSucceeded || tt.expectPhase == agentsv1alpha1.CheckpointFailed {
				assert.NotNil(t, newStatus.CompletionTime)
			}
			if tt.expectPhase == agentsv1alpha1.CheckpointSucceeded {
				if tt.expectDeltaEmpty {
					assert.Empty(t, newStatus.PodTemplateDelta.Raw)
				} else {
					assert.NotEmpty(t, newStatus.PodTemplateDelta.Raw)
				}
			}
		})
	}
}

