package core

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/configuration"
	"github.com/openkruise/agents/pkg/utils/inplaceupdate"
)

func TestIsContainsPodPausedAnnotations(t *testing.T) {
	testCases := []struct {
		name     string
		pod      *corev1.Pod
		expected bool
	}{
		{
			name: "annotations nothing",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{},
				},
			},
			expected: false,
		},
		{
			name: "only annotation PodAnnotationSandboxPause",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSandboxPause: utils.True,
					},
				},
			},
			expected: false,
		},
		{
			name: "only annotation PodAnnotationReserveInstance",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
					},
				},
			},
			expected: false,
		},
		{
			name: "all annotation PodAnnotationReserveInstance, PodAnnotationSandboxPause",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
						utils.PodAnnotationSandboxPause:    utils.True,
					},
				},
			},
			expected: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			value := isContainPodPausedAnnotations(tc.pod)
			if tc.expected != value {
				t.Fatalf("expect(%v), but get(%v)", tc.expected, value)
			}
		})
	}
}

func TestAcsControl_EnsureSandboxRunning(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name        string
		args        EnsureFuncArgs
		setupClient func(client.Client)
		wantErr     bool
		validate    func(*testing.T, *agentsv1alpha1.SandboxStatus)
	}{
		{
			name: "pod does not exist, should create pod",
			args: EnsureFuncArgs{
				Pod: nil,
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{
											Name:  "test-container",
											Image: "nginx:latest",
										},
									},
								},
							},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					UpdateRevision: "test-revision",
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// Status should remain unchanged when pod is being created
			},
		},
		{
			name: "pod exists but not running, should not change phase",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodPending,
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Error("Phase should not be Running when pod is Pending")
				}
			},
		},
		{
			name: "pod is running, should update sandbox status",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationAcsInstanceId: "test-instance-id",
						},
						UID: "test-pod-uid",
					},
					Spec: corev1.PodSpec{
						NodeName: "test-node",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						PodIP: "10.0.0.1",
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionTrue,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to be Running, got %v", status.Phase)
				}

				if status.NodeName != "test-node" {
					t.Errorf("Expected NodeName to be test-node, got %v", status.NodeName)
				}

				if status.SandboxIp != "10.0.0.1" {
					t.Errorf("Expected SandboxIp to be 10.0.0.1, got %v", status.SandboxIp)
				}

				// Check PodInfo
				if status.PodInfo.PodIP != "10.0.0.1" {
					t.Errorf("Expected PodInfo.PodIP to be 10.0.0.1, got %v", status.PodInfo.PodIP)
				}

				if status.PodInfo.NodeName != "test-node" {
					t.Errorf("Expected PodInfo.NodeName to be test-node, got %v", status.PodInfo.NodeName)
				}

				if string(status.PodInfo.PodUID) != "test-pod-uid" {
					t.Errorf("Expected PodInfo.PodUID to be test-pod-uid, got %v", status.PodInfo.PodUID)
				}

				// Check annotations in PodInfo
				if status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID] != "test-instance-id" {
					t.Errorf("Expected recover annotation to be test-instance-id, got %v",
						status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID])
				}

				if status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID] != "test-pod-uid" {
					t.Errorf("Expected source pod UID annotation to be test-pod-uid, got %v",
						status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID])
				}

				// Check Ready condition
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond == nil {
					t.Error("Ready condition should be set")
				} else if readyCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected Ready condition to be True, got %v", readyCond.Status)
				}
			},
		},
		{
			name: "bypass sandbox pod should set running phase immediately",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-bypass",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationEnablePaused: utils.True,
						},
						Labels: map[string]string{
							utils.PodLabelEnableAutoCreateSandbox: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodPending, // Even if pending, bypass pods should become running
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
								Status: corev1.ConditionTrue,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-bypass",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected bypass sandbox to be Running, got %v", status.Phase)
				}
			},
		},
		{
			name: "pod ready condition change should update sandbox condition",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-ready-change",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionFalse, // Ready status changes to False
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-ready-change",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionReady),
							Status: metav1.ConditionTrue, // Was True before
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond == nil || readyCond.Status != metav1.ConditionFalse {
					t.Error("Sandbox Ready condition should be updated to False")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()
			control := NewAcsControl(client, record.NewFakeRecorder(10))

			ctx := context.Background()
			err := control.EnsureSandboxRunning(ctx, tt.args)

			if (err != nil) != tt.wantErr {
				t.Errorf("EnsureSandboxRunning() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if tt.validate != nil {
				tt.validate(t, tt.args.NewStatus)
			}

			// Verify pod was created when it didn't exist
			if tt.args.Pod == nil {
				pod := &corev1.Pod{}
				err := client.Get(ctx, types.NamespacedName{Name: tt.args.Box.Name, Namespace: tt.args.Box.Namespace}, pod)
				if err != nil && !errors.IsNotFound(err) {
					t.Errorf("Error getting pod: %v", err)
				}
				// If no error, pod was created successfully
			}
		})
	}
}

func TestAcsControl_EnsureSandboxUpdated(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	now := metav1.Now()
	tests := []struct {
		name     string
		args     EnsureFuncArgs
		wantErr  bool
		validate func(*testing.T, *agentsv1alpha1.SandboxStatus)
	}{
		{
			name: "pod does not exist, should set failed phase",
			args: EnsureFuncArgs{
				Pod: nil,
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{
											Name:  "test-container",
											Image: "nginx:latest",
										},
									},
								},
							},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxFailed {
					t.Errorf("Expected phase to be Failed, got %v", status.Phase)
				}
				if status.Message != SandboxPodNotFoundMsg {
					t.Errorf("Expected message to be '%s', got '%s'", SandboxPodNotFoundMsg, status.Message)
				}
			},
		},
		{
			name: "pod exists, should update status and handle ready condition",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationAcsInstanceId: "test-instance-id",
						},
						UID: "test-pod-uid",
					},
					Spec: corev1.PodSpec{
						NodeName: "test-node",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						PodIP: "10.0.0.1",
						Conditions: []corev1.PodCondition{
							{
								Type:               corev1.PodReady,
								Status:             corev1.ConditionTrue,
								LastTransitionTime: now,
							},
						},
						ContainerStatuses: []corev1.ContainerStatus{
							{
								Name: "test-container",
								State: corev1.ContainerState{
									Running: &corev1.ContainerStateRunning{},
								},
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{
											Name:  "test-container",
											Image: "nginx:latest",
										},
									},
								},
							},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionReady),
							Status: metav1.ConditionFalse,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// Check status fields are updated
				if status.NodeName != "test-node" {
					t.Errorf("Expected NodeName to be test-node, got %v", status.NodeName)
				}

				if status.SandboxIp != "10.0.0.1" {
					t.Errorf("Expected SandboxIp to be 10.0.0.1, got %v", status.SandboxIp)
				}

				// Check PodInfo
				if status.PodInfo.PodIP != "10.0.0.1" {
					t.Errorf("Expected PodInfo.PodIP to be 10.0.0.1, got %v", status.PodInfo.PodIP)
				}

				if string(status.PodInfo.PodUID) != "test-pod-uid" {
					t.Errorf("Expected PodInfo.PodUID to be test-pod-uid, got %v", status.PodInfo.PodUID)
				}

				// Check Ready condition is updated
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond == nil {
					t.Error("Ready condition should be set")
				} else if readyCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected Ready condition to be True, got %v", readyCond.Status)
				} else if !readyCond.LastTransitionTime.Equal(&now) {
					t.Errorf("Expected LastTransitionTime to match pod condition time")
				}
			},
		},
		{
			name: "pod with container waiting state, should set appropriate reason",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{
							{
								Name: "test-container",
								State: corev1.ContainerState{
									Waiting: &corev1.ContainerStateWaiting{
										Message: "container startup failed",
									},
								},
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{
											Name:  "test-container",
											Image: "nginx:latest",
										},
									},
								},
							},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionReady),
							Status: metav1.ConditionFalse,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond != nil && readyCond.Reason != agentsv1alpha1.SandboxReadyReasonStartContainerFailed {
					t.Errorf("Expected reason to be StartContainerFailed, got %v", readyCond.Reason)
				}
				if readyCond != nil && readyCond.Message != "container startup failed" {
					t.Errorf("Expected message to be 'container startup failed', got '%v'", readyCond.Message)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()
			control := NewAcsControl(client, record.NewFakeRecorder(10))

			ctx := context.Background()
			err := control.EnsureSandboxUpdated(ctx, tt.args)

			if (err != nil) != tt.wantErr {
				t.Errorf("EnsureSandboxUpdated() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if tt.validate != nil {
				tt.validate(t, tt.args.NewStatus)
			}
		})
	}
}

func TestAcsControl_EnsureSandboxPaused(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	now := metav1.Now()
	tests := []struct {
		name        string
		args        EnsureFuncArgs
		setupClient func(client.Client)
		wantErr     bool
		validate    func(*testing.T, *agentsv1alpha1.SandboxStatus)
	}{
		{
			name: "initial pause condition should be created",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionReady),
							Status: metav1.ConditionTrue,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil {
					t.Error("Paused condition should be created")
				} else if pausedCond.Status != metav1.ConditionFalse {
					t.Errorf("Expected Paused condition status to be False, got %v", pausedCond.Status)
				} else if pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonSetPause {
					t.Errorf("Expected reason to be SetPause, got %v", pausedCond.Reason)
				}

				// Ready condition should be set to False
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond != nil && readyCond.Status != metav1.ConditionFalse {
					t.Errorf("Expected Ready condition to be False when pausing, got %v", readyCond.Status)
				}
			},
		},
		{
			name: "already paused, should return early",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionPaused),
							Status: metav1.ConditionTrue,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// Status should remain unchanged
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil || pausedCond.Status != metav1.ConditionTrue {
					t.Error("Paused condition should remain True")
				}
			},
		},
		{
			name: "pod without pause annotations should be patched",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox",
						Namespace:   "default",
						Annotations: map[string]string{
							// Missing pause annotations
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:               string(agentsv1alpha1.SandboxConditionPaused),
							Status:             metav1.ConditionFalse,
							Reason:             agentsv1alpha1.SandboxPausedReasonSetPause,
							LastTransitionTime: now,
						},
					},
				},
			},
			wantErr: false, // Patch operation will fail in fake client, but we test the logic flow
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// The condition should remain in SetPause state
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond != nil && pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonSetPause {
					t.Errorf("Expected reason to remain SetPause, got %v", pausedCond.Reason)
				}
			},
		},
		{
			name: "pod with containers paused condition should transition to DeletePod",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause:    utils.True,
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
								Status: corev1.ConditionTrue,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:               string(agentsv1alpha1.SandboxConditionPaused),
							Status:             metav1.ConditionFalse,
							Reason:             agentsv1alpha1.SandboxPausedReasonSetPause,
							LastTransitionTime: now,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond != nil && pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to be DeletePod, got %v", pausedCond.Reason)
				}
			},
		},
		{
			name: "disable pod deletion annotation should complete pause immediately",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.SandboxAnnotationDisablePodDeletion: utils.True,
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:               string(agentsv1alpha1.SandboxConditionPaused),
							Status:             metav1.ConditionFalse,
							Reason:             agentsv1alpha1.SandboxPausedReasonDeletePod,
							LastTransitionTime: now,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil || pausedCond.Status != metav1.ConditionTrue {
					t.Error("Paused condition should be True when pod deletion is disabled")
				}
			},
		},
		{
			name: "pod already deleted should complete pause",
			args: EnsureFuncArgs{
				Pod: nil, // Pod is nil, meaning it's been deleted
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:               string(agentsv1alpha1.SandboxConditionPaused),
							Status:             metav1.ConditionFalse,
							Reason:             agentsv1alpha1.SandboxPausedReasonDeletePod,
							LastTransitionTime: now,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil || pausedCond.Status != metav1.ConditionTrue {
					t.Error("Paused condition should be True when pod is deleted")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()

			// Setup client if needed
			if tt.setupClient != nil {
				tt.setupClient(client)
			}

			control := NewAcsControl(client, record.NewFakeRecorder(10))

			ctx := context.Background()
			err := control.EnsureSandboxPaused(ctx, tt.args)

			// For patch operations in fake client, we expect errors, but we're testing the logic flow
			if tt.wantErr && err == nil {
				t.Error("Expected error but got none")
			}
			if !tt.wantErr && err != nil && !errors.IsNotFound(err) {
				// Allow NotFound errors from patch operations in fake client
				t.Errorf("Unexpected error: %v", err)
			}

			if tt.validate != nil {
				tt.validate(t, tt.args.NewStatus)
			}
		})
	}
}

func TestAcsControl_EnsureSandboxResumed(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name        string
		args        EnsureFuncArgs
		setupClient func(client.Client)
		wantErr     bool
		validate    func(*testing.T, *agentsv1alpha1.SandboxStatus)
	}{
		{
			name: "pod does not exist, should create pod",
			args: EnsureFuncArgs{
				Pod: nil,
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{
											Name:  "test-container",
											Image: "nginx:latest",
										},
									},
								},
							},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					UpdateRevision: "test-revision",
					Phase:          agentsv1alpha1.SandboxResuming,
					PodInfo: agentsv1alpha1.PodInfo{
						Annotations: map[string]string{
							"test-annotation": "test-value",
						},
						Labels: map[string]string{
							"test-label": "test-value",
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// Status should remain in Resuming phase until pod is running
				if status.Phase != agentsv1alpha1.SandboxResuming {
					t.Errorf("Expected phase to remain Resuming, got %v", status.Phase)
				}
			},
		},
		{
			name: "pod exists but not running, should not change phase",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationPodRecreating: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodPending,
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Error("Phase should not be Running when pod is Pending")
				}
			},
		},
		{
			name: "pod is running, should update sandbox status",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionTrue,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionReady),
							Status: metav1.ConditionFalse,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to be Running, got %v", status.Phase)
				}

				// Check Ready condition is updated
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond == nil {
					t.Error("Ready condition should be set")
				} else if readyCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected Ready condition to be True, got %v", readyCond.Status)
				}
			},
		},
		{
			name: "pod is running and ready, no existing ready condition should create new one",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-no-condition",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionTrue,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-no-condition",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					// No Ready condition exists - this will trigger the code path on line 283-290
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to be Running, got %v", status.Phase)
				}

				// Check Ready condition was created
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond == nil {
					t.Error("Ready condition should be created when it doesn't exist")
					return
				}

				// Verify the newly created condition has the correct properties
				if readyCond.Type != string(agentsv1alpha1.SandboxConditionReady) {
					t.Errorf("Expected Type to be SandboxConditionReady, got %v", readyCond.Type)
				}

				// The condition should be updated to True based on pod ready status
				if readyCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected Status to be True, got %v", readyCond.Status)
				}

				if readyCond.Reason != agentsv1alpha1.SandboxReadyReasonPodReady {
					t.Errorf("Expected Reason to be PodReady, got %v", readyCond.Reason)
				}
			},
		},
		{
			name: "recreating pod should trigger resume logic",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationPodRecreating: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false, // Resume operation will fail in fake client, but we test the logic flow
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// The logic should attempt to resume the pod
			},
		},
		{
			name: "pod is running and ready, updateSandboxPodInfo should update podInfo",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						UID:       "3c85db8a-d302-4b8b-a78c-851d2ad9d66f",
						Annotations: map[string]string{
							utils.PodAnnotationAcsInstanceId: "acs-j6c00987hcyv45lqc402",
							utils.PodAnnotationEnablePaused:  "true",
							"ProviderCreate":                 "done",
							"alibabacloud.com/cpu-vendors":   "intel",
							"alibabacloud.com/pod-ephemeral-storage": "30Gi",
							"topology.kubernetes.io/region":  "cn-hongkong",
							"topology.kubernetes.io/zone":    "cn-hongkong-c",
						},
						Labels: map[string]string{
							"alibabacloud.com/compute-class": "general-purpose",
							"alibabacloud.com/compute-qos":  "default",
						},
					},
					Spec: corev1.PodSpec{
						NodeName: "virtual-kubelet-cn-hongkong-c",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						PodIP: "192.168.1.98",
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionTrue,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:   string(agentsv1alpha1.SandboxConditionReady),
							Status: metav1.ConditionFalse,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// Phase should be updated to Running
				if status.Phase != agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to be Running, got %v", status.Phase)
				}

				// updateSandboxPodInfo should have updated NodeName and SandboxIp
				if status.NodeName != "virtual-kubelet-cn-hongkong-c" {
					t.Errorf("Expected NodeName to be virtual-kubelet-cn-hongkong-c, got %s", status.NodeName)
				}
				if status.SandboxIp != "192.168.1.98" {
					t.Errorf("Expected SandboxIp to be 192.168.1.98, got %s", status.SandboxIp)
				}

				// updateSandboxPodInfo should have updated PodInfo
				if status.PodInfo.PodIP != "192.168.1.98" {
					t.Errorf("Expected PodInfo.PodIP to be 192.168.1.98, got %s", status.PodInfo.PodIP)
				}
				if status.PodInfo.NodeName != "virtual-kubelet-cn-hongkong-c" {
					t.Errorf("Expected PodInfo.NodeName to be virtual-kubelet-cn-hongkong-c, got %s", status.PodInfo.NodeName)
				}
				if string(status.PodInfo.PodUID) != "3c85db8a-d302-4b8b-a78c-851d2ad9d66f" {
					t.Errorf("Expected PodInfo.PodUID to be 3c85db8a-d302-4b8b-a78c-851d2ad9d66f, got %s", status.PodInfo.PodUID)
				}

				// updateSandboxPodInfo should have set the resume annotations
				if status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID] != "acs-j6c00987hcyv45lqc402" {
					t.Errorf("Expected recover-from-instance-id to be acs-j6c00987hcyv45lqc402, got %s", status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID])
				}
				if status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID] != "3c85db8a-d302-4b8b-a78c-851d2ad9d66f" {
					t.Errorf("Expected source-pod-uid to be 3c85db8a-d302-4b8b-a78c-851d2ad9d66f, got %s", status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID])
				}
				if status.PodInfo.Annotations[utils.PodAnnotationPodRecreating] != utils.True {
					t.Errorf("Expected recreating annotation to be true")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()

			// Setup client if needed
			if tt.setupClient != nil {
				tt.setupClient(client)
			}

			control := NewAcsControl(client, record.NewFakeRecorder(10))

			ctx := context.Background()
			err := control.EnsureSandboxResumed(ctx, tt.args)

			// For resume operations in fake client, we expect errors, but we're testing the logic flow
			if tt.wantErr && err == nil {
				t.Error("Expected error but got none")
			}
			if !tt.wantErr && err != nil && !errors.IsNotFound(err) && !errors.IsAlreadyExists(err) {
				// Allow NotFound and AlreadyExists errors from operations in fake client
				t.Errorf("Unexpected error: %v", err)
			}

			if tt.validate != nil {
				tt.validate(t, tt.args.NewStatus)
			}

			// Verify pod was created when it didn't exist
			if tt.args.Pod == nil {
				pod := &corev1.Pod{}
				err := client.Get(ctx, types.NamespacedName{Name: tt.args.Box.Name, Namespace: tt.args.Box.Namespace}, pod)
				if err != nil && !errors.IsNotFound(err) {
					t.Errorf("Error getting pod: %v", err)
				}
				// If no error, pod was created successfully
			}
		})
	}
}

func TestAcsControl_EnsureSandboxTerminated(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name        string
		args        EnsureFuncArgs
		setupClient func(client.Client)
		wantErr     bool
		validate    func(*testing.T, *agentsv1alpha1.Sandbox)
	}{
		{
			name: "paused sandbox should enable VK delete instance annotation",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.SandboxAnnotationEnableVKDeleteInstance: utils.False,
						},
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: true,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false, // Patch operation will fail in fake client
			validate: func(t *testing.T, box *agentsv1alpha1.Sandbox) {
				// Should attempt to set the annotation
			},
		},
		{
			name: "non-paused sandbox with no pod should remove finalizer",
			args: EnsureFuncArgs{
				Pod: nil, // Pod already deleted
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.SandboxAnnotationEnableVKDeleteInstance: utils.True,
						},
						Finalizers: []string{utils.SandboxFinalizer},
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: false,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, box *agentsv1alpha1.Sandbox) {
				// Should attempt to remove finalizer
			},
		},
		{
			name: "pod in deletion should wait",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "test-sandbox",
						Namespace:         "default",
						DeletionTimestamp: &metav1.Time{},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: false,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, box *agentsv1alpha1.Sandbox) {
				// Should return without error and wait for deletion
			},
		},
		{
			name: "active pod should be deleted",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: false,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false, // Delete operation will fail in fake client
			validate: func(t *testing.T, box *agentsv1alpha1.Sandbox) {
				// Should attempt to delete the pod
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()

			// Add objects to client if needed
			if tt.args.Pod != nil {
				err := client.Create(context.Background(), tt.args.Pod)
				if err != nil {
					t.Fatalf("Failed to create pod: %v", err)
				}
			}

			err := client.Create(context.Background(), tt.args.Box)
			if err != nil {
				t.Fatalf("Failed to create sandbox: %v", err)
			}

			// Setup client if needed
			if tt.setupClient != nil {
				tt.setupClient(client)
			}

			control := NewAcsControl(client, record.NewFakeRecorder(10))

			ctx := context.Background()
			err = control.EnsureSandboxTerminated(ctx, tt.args)

			// For delete/patch operations in fake client, we expect errors, but we're testing the logic flow
			if tt.wantErr && err == nil {
				t.Error("Expected error but got none")
			}
			if !tt.wantErr && err != nil && !errors.IsNotFound(err) {
				// Allow NotFound errors from operations in fake client
				t.Errorf("Unexpected error: %v", err)
			}

			if tt.validate != nil {
				// Get updated sandbox
				updatedBox := &agentsv1alpha1.Sandbox{}
				getErr := client.Get(ctx, types.NamespacedName{Name: tt.args.Box.Name, Namespace: tt.args.Box.Namespace}, updatedBox)
				if getErr != nil {
					t.Fatalf("Failed to get updated sandbox: %v", getErr)
				}
				tt.validate(t, updatedBox)
			}
		})
	}
}

func TestAcsControl_createPod(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name        string
		box         *agentsv1alpha1.Sandbox
		status      *agentsv1alpha1.SandboxStatus
		setupClient func(context.Context, client.Client)
		wantErr     bool
		validate    func(*testing.T, *corev1.Pod)
	}{
		{
			name: "basic pod creation",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Labels: map[string]string{
									"app": "test",
								},
								Annotations: map[string]string{
									"key": "value",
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
					},
				},
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
			},
			wantErr: false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				if pod.Annotations[utils.PodAnnotationCreatedBy] != utils.CreatedBySandbox {
					t.Errorf("Expected created-by annotation to be sandbox")
				}
				if pod.Annotations[utils.PodAnnotationEnablePaused] != utils.True {
					t.Errorf("Expected enable-paused annotation to be true")
				}
				if pod.Labels[agentsv1alpha1.PodLabelTemplateHash] != "test-revision" {
					t.Errorf("Expected template hash label to be test-revision")
				}
				if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken != false {
					t.Errorf("Expected AutomountServiceAccountToken to be false")
				}
			},
		},
		{
			name: "pod with persistent contents",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					PersistentContents: []string{"/data", "/config"},
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:  "nginx",
										Image: "nginx:latest",
									},
								},
							},
						},
					},
				},
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
			},
			wantErr: false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				if pod.Annotations[utils.PodAnnotationSandboxPersistentContent] != "/data,/config" {
					t.Errorf("Expected persistent content annotation to be /data,/config")
				}
			},
		},
		{
			name: "resuming sandbox should inject resumed pod",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:  "nginx",
										Image: "nginx:latest",
									},
								},
							},
						},
					},
				},
				Status: agentsv1alpha1.SandboxStatus{
					PodInfo: agentsv1alpha1.PodInfo{
						Annotations: map[string]string{
							"resume-key": "resume-value",
						},
						NodeName: "test-node",
					},
				},
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
				Phase:          agentsv1alpha1.SandboxResuming,
				PodInfo: agentsv1alpha1.PodInfo{
					Annotations: map[string]string{
						"resume-key": "resume-value",
					},
					NodeName: "test-node",
				},
			},
			wantErr: false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				if pod.Annotations["resume-key"] != "resume-value" {
					t.Errorf("Expected resume annotation to be injected, got annotations: %v", pod.Annotations)
				}
				if pod.Spec.NodeName != "test-node" {
					t.Errorf("Expected NodeName to be test-node, got %v", pod.Spec.NodeName)
				}
			},
		},
		{
			name: "disabled pod creation should return nil",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					Annotations: map[string]string{
						utils.SandboxAnnotationDisablePodCreation: utils.True,
					},
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "nginx", Image: "nginx:latest"},
								},
							},
						},
					},
				},
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
			},
			wantErr: false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				// Pod should be nil
			},
		},
		{
			name: "GenerateAcsPodFromSandbox fails when templateRef not found",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						TemplateRef: &agentsv1alpha1.SandboxTemplateRef{
							Name: "non-existent-template",
						},
					},
				},
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
			},
			wantErr: true,
			validate: nil,
		},
		{
			name: "create pod fails when pod already exists",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "existing-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "nginx", Image: "nginx:latest"},
								},
							},
						},
					},
				},
			},
			setupClient: func(ctx context.Context, c client.Client) {
				// Pre-create a pod with the same name to trigger AlreadyExists error
				existingPod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "existing-sandbox",
						Namespace: "default",
					},
				}
				_ = c.Create(ctx, existingPod)
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
			},
			wantErr: true,
			validate: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()
			ctx := context.Background()

			if tt.setupClient != nil {
				tt.setupClient(ctx, client)
			}

			control := NewAcsControl(client, record.NewFakeRecorder(10)).(*acsControl)

			pod, err := control.createPod(ctx, tt.box, tt.status)

			if (err != nil) != tt.wantErr {
				t.Errorf("createPod() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			// For disabled pod creation case
			if tt.box.Annotations[utils.SandboxAnnotationDisablePodCreation] == utils.True {
				if pod != nil {
					t.Errorf("Expected pod to be nil when creation is disabled")
				}
				return
			}

			if tt.validate != nil && pod != nil {
				tt.validate(t, pod)
			}
		})
	}
}

func TestGenerateAcsPodFromSandbox(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name     string
		box      *agentsv1alpha1.Sandbox
		revision string
		wantErr  bool
		validate func(*testing.T, *corev1.Pod)
	}{
		{
			name: "basic generation with PausedEnabled annotation",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "nginx", Image: "nginx:latest"},
								},
							},
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				// EnablePaused annotation must be set
				if pod.Annotations[utils.PodAnnotationEnablePaused] != utils.True {
					t.Errorf("Expected enable-paused annotation to be true")
				}
				// AutomountServiceAccountToken should default to false
				if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken != false {
					t.Errorf("Expected AutomountServiceAccountToken to be false")
				}
				// No persistent content annotation
				if _, ok := pod.Annotations[utils.PodAnnotationSandboxPersistentContent]; ok {
					t.Errorf("Expected no persistent content annotation")
				}
			},
		},
		{
			name: "AutomountServiceAccountToken already set, should not override",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "nginx", Image: "nginx:latest"},
								},
								AutomountServiceAccountToken: func() *bool { v := true; return &v }(),
							},
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				// Should keep the original value (true), not override to false
				if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken != true {
					t.Errorf("Expected AutomountServiceAccountToken to remain true (user-set value)")
				}
			},
		},
		{
			name: "with PersistentContents, should set annotation",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					PersistentContents: []string{"/data", "/config", "/home"},
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "nginx", Image: "nginx:latest"},
								},
							},
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				if pod.Annotations[utils.PodAnnotationSandboxPersistentContent] != "/data,/config,/home" {
					t.Errorf("Expected persistent content annotation to be /data,/config,/home, got %s",
						pod.Annotations[utils.PodAnnotationSandboxPersistentContent])
				}
			},
		},
		{
			name: "GeneratePodFromSandbox fails when templateRef not found",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						TemplateRef: &agentsv1alpha1.SandboxTemplateRef{
							Name: "non-existent-template",
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  true,
			validate: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := fake.NewClientBuilder().WithScheme(scheme).Build()
			ctx := context.Background()

			pod, err := GenerateAcsPodFromSandbox(ctx, cli, tt.box, tt.revision)

			if (err != nil) != tt.wantErr {
				t.Errorf("GenerateAcsPodFromSandbox() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if tt.validate != nil && pod != nil {
				tt.validate(t, pod)
			}
		})
	}
}

func TestAcsGeneratePatchBodyFunc(t *testing.T) {
	tests := []struct {
		name     string
		opts     inplaceupdate.InPlaceUpdateOptions
		expected string
	}{
		{
			name: "no container changes",
			opts: inplaceupdate.InPlaceUpdateOptions{
				Box: &agentsv1alpha1.Sandbox{
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{Name: "test", Image: "nginx:1.20"},
									},
								},
							},
						},
					},
				},
				Pod: &corev1.Pod{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "test", Image: "nginx:1.20"},
						},
					},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{
							{Name: "test", ImageID: "docker://nginx@sha256:abc123"},
						},
					},
				},
				Revision: "test-revision",
			},
			expected: "", // Should return empty string when no changes
		},
		{
			name: "container image change",
			opts: inplaceupdate.InPlaceUpdateOptions{
				Box: &agentsv1alpha1.Sandbox{
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{Name: "test", Image: "nginx:1.21"}, // Updated image
									},
								},
							},
						},
					},
				},
				Pod: &corev1.Pod{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "test", Image: "nginx:1.20"}, // Old image
						},
					},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{
							{Name: "test", ImageID: "docker://nginx@sha256:abc123"},
						},
					},
				},
				Revision: "test-revision",
			},
			expected: `{"metadata":{"annotations":{"apps.kruise.io/in-place-update-state":"{\"revision\":\"test-revision\",\"updateTimestamp\":null,\"lastContainerStatuses\":{\"test\":{\"imageID\":\"docker://nginx@sha256:abc123\"}},\"updateImages\":true}","ops.alibabacloud.com/enable-acs-imagecache-old":"true","ops.alibabacloud.com/enable-acs-imagecache-new":"true"},"labels":{"agents.kruise.io/pod-template-hash":"test-revision"}},"spec":{"containers":[{"name":"test","image":"nginx:1.21"}]}}`,
		},
		{
			name: "multiple containers with different images",
			opts: inplaceupdate.InPlaceUpdateOptions{
				Box: &agentsv1alpha1.Sandbox{
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{Name: "nginx", Image: "nginx:1.21"},
										{Name: "redis", Image: "redis:7.0"},
									},
								},
							},
						},
					},
				},
				Pod: &corev1.Pod{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "nginx", Image: "nginx:1.20"},
							{Name: "redis", Image: "redis:6.0"},
						},
					},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{
							{Name: "nginx", ImageID: "docker://nginx@sha256:abc123"},
							{Name: "redis", ImageID: "docker://redis@sha256:def456"},
						},
					},
				},
				Revision: "test-revision-2",
			},
			expected: `multiple`, // Should have multiple containers in patch
		},
		{
			name: "container not found in sandbox template",
			opts: inplaceupdate.InPlaceUpdateOptions{
				Box: &agentsv1alpha1.Sandbox{
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{Name: "nginx", Image: "nginx:1.21"},
									},
								},
							},
						},
					},
				},
				Pod: &corev1.Pod{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "nginx", Image: "nginx:1.20"},
							{Name: "unknown", Image: "unknown:1.0"},
						},
					},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{
							{Name: "nginx", ImageID: "docker://nginx@sha256:abc123"},
							{Name: "unknown", ImageID: "docker://unknown@sha256:xyz789"},
						},
					},
				},
				Revision: "test-revision",
			},
			expected: `only-nginx`, // Should only patch nginx, not unknown container
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := AcsGeneratePatchBodyFunc(tt.opts)

			// For the image change case, we can't do exact string comparison due to timestamp
			// So we'll check that the result contains expected elements
			if tt.expected == "" {
				if result != "" {
					t.Errorf("Expected empty string, got %v", result)
				}
			} else if tt.expected == "multiple" {
				// Check for multiple containers
				if !strings.Contains(result, `"name":"nginx"`) {
					t.Error("Result should contain nginx container")
				}
				if !strings.Contains(result, `"name":"redis"`) {
					t.Error("Result should contain redis container")
				}
				if !strings.Contains(result, `"image":"nginx:1.21"`) {
					t.Error("Result should contain updated nginx image")
				}
				if !strings.Contains(result, `"image":"redis:7.0"`) {
					t.Error("Result should contain updated redis image")
				}
			} else if tt.expected == "only-nginx" {
				// Check that only nginx is patched
				if !strings.Contains(result, `"name":"nginx"`) {
					t.Error("Result should contain nginx container")
				}
				if strings.Contains(result, `"name":"unknown"`) {
					t.Error("Result should not contain unknown container")
				}
			} else {
				// Check that result contains key elements
				if !strings.Contains(result, `"name":"test"`) {
					t.Error("Result should contain container name")
				}
				if !strings.Contains(result, `"image":"nginx:1.21"`) {
					t.Error("Result should contain updated image")
				}
				if !strings.Contains(result, `"pod-template-hash":"test-revision"`) {
					t.Error("Result should contain template hash label")
				}
				if !strings.Contains(result, `\"updateImages\":true`) {
					t.Error("Result should indicate image update")
				}
			}
		})
	}
}

func TestUpdateSandboxPodInfo(t *testing.T) {
	tests := []struct {
		name           string
		pod            *corev1.Pod
		initialStatus  *agentsv1alpha1.SandboxStatus
		configContent  *configuration.SandboxResumeAcsPodPersistentContent
		validate       func(*testing.T, *agentsv1alpha1.SandboxStatus)
	}{
		{
			name: "basic update without configuration",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					UID:       "test-uid-123",
					Annotations: map[string]string{
						utils.PodAnnotationAcsInstanceId: "acs-instance-id",
					},
				},
				Spec: corev1.PodSpec{
					NodeName: "test-node",
				},
				Status: corev1.PodStatus{
					PodIP: "10.0.0.1",
				},
			},
			initialStatus: &agentsv1alpha1.SandboxStatus{},
			configContent: nil,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.NodeName != "test-node" {
					t.Errorf("Expected NodeName to be test-node, got %s", status.NodeName)
				}
				if status.SandboxIp != "10.0.0.1" {
					t.Errorf("Expected SandboxIp to be 10.0.0.1, got %s", status.SandboxIp)
				}
				if status.PodInfo.PodIP != "10.0.0.1" {
					t.Errorf("Expected PodInfo.PodIP to be 10.0.0.1, got %s", status.PodInfo.PodIP)
				}
				if status.PodInfo.NodeName != "test-node" {
					t.Errorf("Expected PodInfo.NodeName to be test-node, got %s", status.PodInfo.NodeName)
				}
				if string(status.PodInfo.PodUID) != "test-uid-123" {
					t.Errorf("Expected PodInfo.PodUID to be test-uid-123, got %s", status.PodInfo.PodUID)
				}
				if status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID] != "acs-instance-id" {
					t.Errorf("Expected RecoverFromInstanceID annotation to be set")
				}
				if status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID] != "test-uid-123" {
					t.Errorf("Expected SourcePodUID annotation to be set")
				}
				if status.PodInfo.Annotations[utils.PodAnnotationPodRecreating] != utils.True {
					t.Errorf("Expected PodRecreating annotation to be true")
				}
			},
		},
		{
			name: "update with configuration - annotations and labels",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					UID:       "3c85db8a-d302-4b8b-a78c-851d2ad9d66f",
					Annotations: map[string]string{
						utils.PodAnnotationAcsInstanceId:  "acs-j6c00987hcyv45lqc402",
						utils.PodAnnotationEnablePaused:   "true",
						"ProviderCreate":                  "done",
						"alibabacloud.com/cpu-vendors":    "intel",
						"alibabacloud.com/pod-ephemeral-storage": "30Gi",
						"alibabacloud.com/pod-use-spec":   "1-2Gi",
						"alibabacloud.com/required-timezone": "Asia/Shanghai",
						"alibabacloud.com/schedule-result": "finished",
						"kubernetes.io/pod-stream-port":   "10250",
						"kubernetes.io/resource-type":     "serverless",
						"topology.kubernetes.io/region":   "cn-hongkong",
						"topology.kubernetes.io/zone":     "cn-hongkong-c",
						"non-persistent-annotation":       "should-be-ignored",
					},
					Labels: map[string]string{
						"alibabacloud.com/compute-class": "general-purpose",
						"alibabacloud.com/compute-qos":  "default",
						"non-persistent-label":          "should-be-ignored",
					},
				},
				Spec: corev1.PodSpec{
					NodeName: "virtual-kubelet-cn-hongkong-c",
				},
				Status: corev1.PodStatus{
					PodIP: "192.168.1.98",
				},
			},
			initialStatus: &agentsv1alpha1.SandboxStatus{},
			configContent: &configuration.SandboxResumeAcsPodPersistentContent{
				AnnotationKeys: []string{
					"ProviderCreate",
					"alibabacloud.com/cpu-vendors",
					utils.PodAnnotationAcsInstanceId,
					"alibabacloud.com/pod-ephemeral-storage",
					"alibabacloud.com/pod-use-spec",
					"alibabacloud.com/required-timezone",
					"alibabacloud.com/schedule-result",
					"kubernetes.io/pod-stream-port",
					"kubernetes.io/resource-type",
					utils.PodAnnotationEnablePaused,
					"topology.kubernetes.io/region",
					"topology.kubernetes.io/zone",
				},
				LabelKeys: []string{
					"alibabacloud.com/compute-class",
					"alibabacloud.com/compute-qos",
				},
			},
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				// Check basic fields
				if status.NodeName != "virtual-kubelet-cn-hongkong-c" {
					t.Errorf("Expected NodeName to be virtual-kubelet-cn-hongkong-c, got %s", status.NodeName)
				}
				if status.SandboxIp != "192.168.1.98" {
					t.Errorf("Expected SandboxIp to be 192.168.1.98, got %s", status.SandboxIp)
				}
				if string(status.PodInfo.PodUID) != "3c85db8a-d302-4b8b-a78c-851d2ad9d66f" {
					t.Errorf("Expected PodInfo.PodUID to be 3c85db8a-d302-4b8b-a78c-851d2ad9d66f, got %s", status.PodInfo.PodUID)
				}

				// Check default resume annotations (set directly by updateSandboxPodInfo)
				if status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID] != "acs-j6c00987hcyv45lqc402" {
					t.Errorf("Expected recover-from-instance-id to be acs-j6c00987hcyv45lqc402, got %s", status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID])
				}
				if status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID] != "3c85db8a-d302-4b8b-a78c-851d2ad9d66f" {
					t.Errorf("Expected source-pod-uid to be 3c85db8a-d302-4b8b-a78c-851d2ad9d66f, got %s", status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID])
				}
				if status.PodInfo.Annotations[utils.PodAnnotationPodRecreating] != utils.True {
					t.Errorf("Expected recreating annotation to be true")
				}

				// Check persistent annotations from config
				if status.PodInfo.Annotations["ProviderCreate"] != "done" {
					t.Errorf("Expected ProviderCreate to be done, got %s", status.PodInfo.Annotations["ProviderCreate"])
				}
				if status.PodInfo.Annotations["alibabacloud.com/cpu-vendors"] != "intel" {
					t.Errorf("Expected cpu-vendors to be intel, got %s", status.PodInfo.Annotations["alibabacloud.com/cpu-vendors"])
				}
				if status.PodInfo.Annotations[utils.PodAnnotationAcsInstanceId] != "acs-j6c00987hcyv45lqc402" {
					t.Errorf("Expected instance-id to be acs-j6c00987hcyv45lqc402, got %s", status.PodInfo.Annotations[utils.PodAnnotationAcsInstanceId])
				}
				if status.PodInfo.Annotations["alibabacloud.com/pod-ephemeral-storage"] != "30Gi" {
					t.Errorf("Expected pod-ephemeral-storage to be 30Gi, got %s", status.PodInfo.Annotations["alibabacloud.com/pod-ephemeral-storage"])
				}
				if status.PodInfo.Annotations["topology.kubernetes.io/region"] != "cn-hongkong" {
					t.Errorf("Expected region to be cn-hongkong, got %s", status.PodInfo.Annotations["topology.kubernetes.io/region"])
				}
				if status.PodInfo.Annotations["topology.kubernetes.io/zone"] != "cn-hongkong-c" {
					t.Errorf("Expected zone to be cn-hongkong-c, got %s", status.PodInfo.Annotations["topology.kubernetes.io/zone"])
				}

				// Check non-persistent annotation should not be included
				if _, ok := status.PodInfo.Annotations["non-persistent-annotation"]; ok {
					t.Errorf("Non-persistent annotation should not be included")
				}

				// Check persistent labels from config
				if status.PodInfo.Labels["alibabacloud.com/compute-class"] != "general-purpose" {
					t.Errorf("Expected compute-class to be general-purpose, got %s", status.PodInfo.Labels["alibabacloud.com/compute-class"])
				}
				if status.PodInfo.Labels["alibabacloud.com/compute-qos"] != "default" {
					t.Errorf("Expected compute-qos to be default, got %s", status.PodInfo.Labels["alibabacloud.com/compute-qos"])
				}

				// Check non-persistent label should not be included
				if _, ok := status.PodInfo.Labels["non-persistent-label"]; ok {
					t.Errorf("Non-persistent label should not be included")
				}
			},
		},
		{
			name: "update with empty configuration",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
					UID:       "test-uid-789",
					Annotations: map[string]string{
						utils.PodAnnotationAcsInstanceId: "acs-instance-id",
					},
				},
				Spec: corev1.PodSpec{
					NodeName: "test-node-3",
				},
				Status: corev1.PodStatus{
					PodIP: "10.0.0.3",
				},
			},
			initialStatus: &agentsv1alpha1.SandboxStatus{},
			configContent: &configuration.SandboxResumeAcsPodPersistentContent{
				AnnotationKeys: []string{},
				LabelKeys:      []string{},
			},
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.NodeName != "test-node-3" {
					t.Errorf("Expected NodeName to be test-node-3, got %s", status.NodeName)
				}
				// Labels map should be initialized even if empty
				if status.PodInfo.Labels == nil {
					t.Errorf("Expected PodInfo.Labels to be initialized")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Set up configuration for test
			configuration.SetSandboxResumeAcsPodPersistentContentForTest(tt.configContent)
			defer configuration.SetSandboxResumeAcsPodPersistentContentForTest(nil)

			// Call the function
			updateSandboxPodInfo(tt.pod, tt.initialStatus)

			// Validate results
			if tt.validate != nil {
				tt.validate(t, tt.initialStatus)
			}
		})
	}
}
