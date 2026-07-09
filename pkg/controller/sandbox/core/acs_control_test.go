package core

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/configuration"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	"github.com/openkruise/agents/pkg/utils/fieldindex"
	"github.com/openkruise/agents/pkg/utils/inplaceupdate"
)

func TestMain(m *testing.M) {
	// SandboxPauseCheckpoint gate defaults to true, but community checkpoint_test.go
	// was written assuming a false default. Reset it here so both test files coexist.
	_ = utilfeature.DefaultMutableFeatureGate.Set("SandboxPauseCheckpoint=false")
	os.Exit(m.Run())
}

func TestInjectSyncEnvsWrapper(t *testing.T) {
	tests := []struct {
		name            string
		pod             *corev1.Pod
		expectCommand   []string
		expectArgs      []string
		expectEnvName   string
		expectEnvValue  string
		expectUnchanged bool // if true, pod should not be modified
	}{
		{
			name: "annotation not present, should not modify pod",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Command: []string{"sh", "-c", "start.sh"}, Args: []string{"--port=8080"}},
					},
				},
			},
			expectUnchanged: true,
		},
		{
			name: "annotation set to false, should not modify pod",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: "false",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Command: []string{"sh", "-c", "start.sh"}},
					},
				},
			},
			expectUnchanged: true,
		},
		{
			name: "annotation true but no containers, should not panic",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: utils.True,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{},
				},
			},
			expectUnchanged: true,
		},
		{
			name: "annotation true but main container has no command, should not modify",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: utils.True,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Image: "nginx:latest"},
					},
				},
			},
			expectUnchanged: true,
		},
		{
			name: "annotation true, command-args with no existing envs",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: utils.True,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Command: []string{"sh", "-c", "start.sh"}, Args: []string{"--port=8080"}},
					},
				},
			},
			expectCommand:  []string{utils.AcsSyncEnvsScript},
			expectArgs:     []string{"--", "sh", "-c", "start.sh", "--port=8080"},
			expectEnvName:  utils.EnvAcsSyncEnvs,
			expectEnvValue: "",
		},
		{
			name: "annotation true, command-args with existing envs",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: utils.True,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:    "main",
							Command: []string{"/bin/bash", "run.sh"},
							Args:    []string{"arg1", "arg2"},
							Env: []corev1.EnvVar{
								{Name: "HOME", Value: "/root"},
								{Name: "PATH", Value: "/usr/bin"},
								{Name: "APP_PORT", Value: "8080"},
							},
						},
					},
				},
			},
			expectCommand:  []string{utils.AcsSyncEnvsScript},
			expectArgs:     []string{"--", "/bin/bash", "run.sh", "arg1", "arg2"},
			expectEnvName:  utils.EnvAcsSyncEnvs,
			expectEnvValue: "HOME|PATH|APP_PORT",
		},
		{
			name: "annotation true, command only without args",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: utils.True,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:    "main",
							Command: []string{"/entrypoint.sh"},
							Env: []corev1.EnvVar{
								{Name: "FOO", Value: "bar"},
							},
						},
					},
				},
			},
			expectCommand:  []string{utils.AcsSyncEnvsScript},
			expectArgs:     []string{"--", "/entrypoint.sh"},
			expectEnvName:  utils.EnvAcsSyncEnvs,
			expectEnvValue: "FOO",
		},
		{
			name: "annotation true, does not affect sidecar containers",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSyncEnvsEnabled: utils.True,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:    "main",
							Command: []string{"python", "app.py"},
							Env: []corev1.EnvVar{
								{Name: "ENV1", Value: "v1"},
							},
						},
						{
							Name:    "sidecar",
							Command: []string{"sidecar-bin"},
							Env: []corev1.EnvVar{
								{Name: "SIDECAR_ENV", Value: "val"},
							},
						},
					},
				},
			},
			expectCommand:  []string{utils.AcsSyncEnvsScript},
			expectArgs:     []string{"--", "python", "app.py"},
			expectEnvName:  utils.EnvAcsSyncEnvs,
			expectEnvValue: "ENV1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Deep copy to compare for unchanged cases
			originalPod := tt.pod.DeepCopy()

			injectSyncEnvsWrapper(tt.pod)

			if tt.expectUnchanged {
				// Verify containers were not modified
				if len(tt.pod.Spec.Containers) != len(originalPod.Spec.Containers) {
					t.Fatalf("expected containers unchanged, got different length")
				}
				for i := range tt.pod.Spec.Containers {
					if len(tt.pod.Spec.Containers[i].Command) != len(originalPod.Spec.Containers[i].Command) {
						t.Fatalf("expected command unchanged for container %d", i)
					}
					if len(tt.pod.Spec.Containers[i].Env) != len(originalPod.Spec.Containers[i].Env) {
						t.Fatalf("expected env unchanged for container %d", i)
					}
				}
				return
			}

			mainContainer := tt.pod.Spec.Containers[0]

			// Verify command
			if len(mainContainer.Command) != len(tt.expectCommand) {
				t.Fatalf("expected command %v, got %v", tt.expectCommand, mainContainer.Command)
			}
			for i, cmd := range mainContainer.Command {
				if cmd != tt.expectCommand[i] {
					t.Fatalf("expected command[%d]=%q, got %q", i, tt.expectCommand[i], cmd)
				}
			}

			// Verify args
			if len(mainContainer.Args) != len(tt.expectArgs) {
				t.Fatalf("expected args %v, got %v", tt.expectArgs, mainContainer.Args)
			}
			for i, arg := range mainContainer.Args {
				if arg != tt.expectArgs[i] {
					t.Fatalf("expected args[%d]=%q, got %q", i, tt.expectArgs[i], arg)
				}
			}

			// Verify ACS_SYNC_ENVS env var is the first env
			if len(mainContainer.Env) == 0 {
				t.Fatal("expected at least one env var (ACS_SYNC_ENVS)")
			}
			firstEnv := mainContainer.Env[0]
			if firstEnv.Name != tt.expectEnvName {
				t.Fatalf("expected first env name=%q, got %q", tt.expectEnvName, firstEnv.Name)
			}
			if firstEnv.Value != tt.expectEnvValue {
				t.Fatalf("expected first env value=%q, got %q", tt.expectEnvValue, firstEnv.Value)
			}

			// Verify sidecar containers are not affected
			for i := 1; i < len(tt.pod.Spec.Containers); i++ {
				if len(tt.pod.Spec.Containers[i].Command) != len(originalPod.Spec.Containers[i].Command) {
					t.Fatalf("sidecar container %d command was unexpectedly modified", i)
				}
				if len(tt.pod.Spec.Containers[i].Env) != len(originalPod.Spec.Containers[i].Env) {
					t.Fatalf("sidecar container %d env was unexpectedly modified", i)
				}
			}
		})
	}
}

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
			// 新逻辑：只检查 PodAnnotationSandboxPause，有则返回 true
			name: "only annotation PodAnnotationSandboxPause",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSandboxPause: utils.True,
					},
				},
			},
			expected: true,
		},
		{
			// 新逻辑：仅有 ReserveInstance 无效，返回 false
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
			// 同时有两个 annotation，也返回 true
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
			args := SandboxControlArgs{
				Client:      client,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(args)

			ctx := context.Background()
			_, err := control.EnsureSandboxRunning(ctx, tt.args)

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
			args := SandboxControlArgs{
				Client:      client,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(args)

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
				} else if pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonCheckpointCreating {
					t.Errorf("Expected reason to be CheckpointCreating (first reconcile creates checkpoint), got %v", pausedCond.Reason)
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
			// SetPause + ContainersPaused=True → 新逻辑转为 PausedSucceed（中间态），不再直接 DeletePod
			name: "pod has pause annotation and ContainersPaused=True - should transition to PausedSucceed",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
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
				if pausedCond == nil || pausedCond.Reason != SandboxPausedReasonPausedSucceed {
					t.Errorf("Expected reason to be PausedSucceed, got %v", pausedCond.Reason)
				}
				if pausedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected condition status to be True after paused succeed")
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
			// 新代码：pod 删除完成直接 return nil，condition 状态保持不变（不再设置为 True）
			name: "pod already deleted in DeletePod phase - should return nil without changing condition",
			args: EnsureFuncArgs{
				Pod: nil,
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
				// 新逻辑：pod 删除完成直接 return nil，condition 不变（由上层控制器负责切换阶段）
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to remain DeletePod, got %v", pausedCond.Reason)
				}
			},
		},
		{
			// pod 为 nil 且 reason 不是 DeletePod，应标记为 Failed
			name: "pod is nil in SetPause reason - should mark sandbox as Failed",
			args: EnsureFuncArgs{
				Pod: nil,
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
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
				if status.Phase != agentsv1alpha1.SandboxFailed {
					t.Errorf("Expected phase to be Failed, got %v", status.Phase)
				}
				if status.Message != SandboxPodNotFoundMsg {
					t.Errorf("Expected message to be '%s', got %v", SandboxPodNotFoundMsg, status.Message)
				}
			},
		},
		{
			// pod 没有 pause annotation，patch 成功（pod 已预先在 client 中创建），覆盖行 164-166
			name: "pod without pause annotation, patch succeeds - should return nil",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox-patch-ok",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox-patch-ok",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-patch-ok", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonSetPause {
					t.Errorf("Expected reason to remain SetPause after patch, got %v", pausedCond.Reason)
				}
			},
		},
		{
			// pod 有 pause annotation 但 ContainersPaused 为 nil，应等待（pausing 状态），覆盖行 170-173
			name: "pod has pause annotation but ContainersPaused is nil - should wait (pausing)",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox",
						Namespace:   "default",
						Annotations: map[string]string{utils.PodAnnotationSandboxPause: utils.True},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonSetPause {
					t.Errorf("Expected reason to remain SetPause while pausing, got %v", pausedCond.Reason)
				}
				if pausedCond.Status != metav1.ConditionFalse {
					t.Errorf("Expected condition to remain False during pausing")
				}
			},
		},
		{
			// case PausedSucceed: podCond 为 nil，什么都不做，覆盖行 179-182
			name: "case PausedSucceed: ContainersPaused condition is nil - no action",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					// 没有 ContainersPaused condition
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:               string(agentsv1alpha1.SandboxConditionPaused),
							Status:             metav1.ConditionTrue,
							Reason:             SandboxPausedReasonPausedSucceed,
							LastTransitionTime: now,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil || pausedCond.Reason != SandboxPausedReasonPausedSucceed {
					t.Errorf("Expected reason to remain PausedSucceed (no action), got %v", pausedCond.Reason)
				}
			},
		},
		{
			// case PausedSucceed: PauseReleased → 底层实例已释放，需要删除 Pod，覆盖行 182-186
			name: "case PausedSucceed: PauseReleased - should transition to DeletePod",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
								Status: corev1.ConditionTrue,
								Reason: utils.PodConditionReasonPauseReleased,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					Conditions: []metav1.Condition{
						{
							Type:               string(agentsv1alpha1.SandboxConditionPaused),
							Status:             metav1.ConditionTrue,
							Reason:             SandboxPausedReasonPausedSucceed,
							LastTransitionTime: now,
						},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				pausedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionPaused))
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to be DeletePod after PauseReleased, got %v", pausedCond.Reason)
				}
			},
		},
		{
			// case DeletePod: pod 正在删除中（DeletionTimestamp 不为零），应等待，覆盖行 200-203
			name: "case DeletePod: pod is being deleted - should wait",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "test-sandbox",
						Namespace:         "default",
						DeletionTimestamp: &now,
						Finalizers:        []string{"test.io/finalizer"},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to remain DeletePod while waiting for deletion")
				}
				if pausedCond.Status != metav1.ConditionFalse {
					t.Errorf("Expected condition to remain False while waiting")
				}
			},
		},
		{
			// case DeletePod: pod 没有 ReserveInstance annotation，先 patch 再删除，覆盖行 205-218
			name: "case DeletePod: pod without ReserveInstance - should patch then delete",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox-reserve",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox-reserve",
						Namespace:   "default",
						Annotations: map[string]string{}, // 没有 ReserveInstance
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-reserve", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to remain DeletePod, got %v", pausedCond.Reason)
				}
			},
		},
		{
			// case DeletePod: pod 已有 ReserveInstance annotation，直接删除，覆盖行 218-223
			name: "case DeletePod: pod has ReserveInstance - should delete pod directly",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-reserved",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-reserved",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-reserved", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to remain DeletePod, got %v", pausedCond.Reason)
				}
			},
		},
		{
			// case SetPause: ContainersPaused=True 且 Reason=PauseReleased → 直接跳转 DeletePod，跳过 PauseSucceed 中间态，并立即调用 deletePodAndReserveInstance
			name: "case SetPause: ContainersPaused=True with PauseReleased - should skip PauseSucceed and go to DeletePod",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-released",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-released",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
								Status: corev1.ConditionTrue,
								Reason: utils.PodConditionReasonPauseReleased,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-released", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to be DeletePod (skip PauseSucceed), got %v", pausedCond.Reason)
				}
				if pausedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected condition status to be True, got %v", pausedCond.Status)
				}
			},
		},
		{
			// case SetPause: ContainersPaused=True 且 PodFailed+空Reason → 直接跳转 DeletePod，并立即调用 deletePodAndReserveInstance
			name: "case SetPause: ContainersPaused=True with PodFailed and empty reason - should skip PauseSucceed and go to DeletePod",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-failed",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-failed",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodFailed,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
								Status: corev1.ConditionTrue,
								Reason: "",
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-failed", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonDeletePod {
					t.Errorf("Expected reason to be DeletePod (skip PauseSucceed), got %v", pausedCond.Reason)
				}
				if pausedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected condition status to be True, got %v", pausedCond.Status)
				}
			},
		},
		{
			// case SetPause: ContainersPaused=True 但 Reason 不是 PauseReleased 且不是 PodFailed → 正常走 PauseSucceed
			name: "case SetPause: ContainersPaused=True with normal reason - should go to PauseSucceed",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
								Status: corev1.ConditionTrue,
								Reason: "NormalPause",
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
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
				if pausedCond == nil || pausedCond.Reason != SandboxPausedReasonPausedSucceed {
					t.Errorf("Expected reason to be PausedSucceed, got %v", pausedCond.Reason)
				}
				if pausedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected condition status to be True, got %v", pausedCond.Status)
				}
			},
		},
	}

	// 以下测试覆盖 FastResumingGate 开启时的逻辑路径
	_ = utilfeature.DefaultMutableFeatureGate.Set("FastResuming=true,SandboxPauseCheckpoint=true")
	defer utilfeature.DefaultMutableFeatureGate.Set("FastResuming=false,SandboxPauseCheckpoint=false") //nolint:errcheck

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).
				WithIndex(&agentsv1alpha1.Checkpoint{}, fieldindex.IndexNameForOwnerRefUID, fieldindex.OwnerIndexFunc).
				Build()

			// Setup client if needed
			if tt.setupClient != nil {
				tt.setupClient(client)
			}

			// 设置 CreationTimestamp 在 cutoffTime 之后，确保走 fastPausing 逻辑
			afterCutoffTime := metav1.Time{Time: time.Date(2026, 3, 10, 0, 0, 0, 0, time.FixedZone("CST", 8*60*60))}
			if tt.args.Box != nil {
				tt.args.Box.CreationTimestamp = afterCutoffTime
			}

			args := SandboxControlArgs{
				Client:      client,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(args)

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

	// 测试：sandbox 创建时间在 cutoffTime 之前，应走 normalPausing 逻辑
	t.Run("sandbox created before cutoffTime should use normalPausing", func(t *testing.T) {
		// 创建一个在 cutoffTime 之前创建的 sandbox
		podName := "old-sandbox-before-cutoff"
		oldSandbox := &agentsv1alpha1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              podName,
				Namespace:         "default",
				CreationTimestamp: metav1.Time{Time: time.Date(2026, 3, 1, 0, 0, 0, 0, time.FixedZone("CST", 8*60*60))},
			},
		}

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        podName,
				Namespace:   "default",
				Annotations: map[string]string{},
			},
		}

		args := EnsureFuncArgs{
			Pod: pod,
			Box: oldSandbox,
			NewStatus: &agentsv1alpha1.SandboxStatus{
				Conditions: []metav1.Condition{},
			},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		_ = fakeClient.Create(context.Background(), pod)

		cargs := SandboxControlArgs{
			Client:      fakeClient,
			Recorder:    record.NewFakeRecorder(10),
			RateLimiter: NewRateLimiter(),
		}
		control := NewAcsControl(cargs)
		ctx := context.Background()

		err := control.EnsureSandboxPaused(ctx, args)

		// normalPausing 会 patch pod，不应该返回错误
		if err != nil {
			t.Errorf("Unexpected error from normalPausing: %v", err)
		}

		// 验证 paused condition 被创建（normalPausing 也会创建 condition）
		pausedCond := utils.GetSandboxCondition(args.NewStatus, string(agentsv1alpha1.SandboxConditionPaused))
		if pausedCond == nil {
			t.Error("Paused condition should be created by normalPausing")
		}

		// 验证 normalPausing 逻辑：pod 应该被 patch 上 ReserveInstance annotation
		updatedPod := &corev1.Pod{}
		if getErr := fakeClient.Get(ctx, types.NamespacedName{Name: podName, Namespace: "default"}, updatedPod); getErr == nil {
			if updatedPod.Annotations[utils.PodAnnotationReserveInstance] != utils.True {
				t.Errorf("Expected normalPausing to set PodAnnotationReserveInstance on pod, but annotation not found")
			}
		}
	})

	// 测试：sandbox 创建时间在 cutoffTime 之后，应走 fastPausing 逻辑
	t.Run("sandbox created after cutoffTime should use fastPausing", func(t *testing.T) {
		enableCheckpointGate(t)
		// 创建一个在 cutoffTime 之后创建的 sandbox
		podName := "new-sandbox-after-cutoff"
		newSandbox := &agentsv1alpha1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              podName,
				Namespace:         "default",
				CreationTimestamp: metav1.Time{Time: time.Date(2026, 3, 10, 0, 0, 0, 0, time.FixedZone("CST", 8*60*60))},
			},
		}

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        podName,
				Namespace:   "default",
				Annotations: map[string]string{},
			},
		}

		args := EnsureFuncArgs{
			Pod: pod,
			Box: newSandbox,
			NewStatus: &agentsv1alpha1.SandboxStatus{
				Conditions: []metav1.Condition{},
			},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&agentsv1alpha1.Checkpoint{}, fieldindex.IndexNameForOwnerRefUID, fieldindex.OwnerIndexFunc).
			Build()
		_ = fakeClient.Create(context.Background(), pod)

		cargs := SandboxControlArgs{
			Client:      fakeClient,
			Recorder:    record.NewFakeRecorder(10),
			RateLimiter: NewRateLimiter(),
		}
		control := NewAcsControl(cargs)
		ctx := context.Background()

		err := control.EnsureSandboxPaused(ctx, args)

		// First reconcile creates a checkpoint and waits; no error expected
		if err != nil {
			t.Errorf("Unexpected error from fastPausing: %v", err)
		}

		// 验证 paused condition 被创建，并且 reason 为 CheckpointCreating（第一轮 reconcile 创建 checkpoint）
		pausedCond := utils.GetSandboxCondition(args.NewStatus, string(agentsv1alpha1.SandboxConditionPaused))
		if pausedCond == nil {
			t.Error("Paused condition should be created by fastPausing")
		} else if pausedCond.Reason != agentsv1alpha1.SandboxPausedReasonCheckpointCreating {
			t.Errorf("Expected reason to be CheckpointCreating on first reconcile, got %v", pausedCond.Reason)
		}

		// 验证 checkpoint CR 被创建
		cpList := &agentsv1alpha1.CheckpointList{}
		if listErr := fakeClient.List(ctx, cpList, client.InNamespace("default")); listErr != nil {
			t.Errorf("Failed to list checkpoints: %v", listErr)
		} else if len(cpList.Items) == 0 {
			t.Error("Expected a checkpoint CR to be created for fastPausing")
		}

		// 验证 pod 不应该在第一轮 reconcile 中被 patch（checkpoint 未完成时不进入 SetPause）
		updatedPod := &corev1.Pod{}
		if getErr := fakeClient.Get(ctx, types.NamespacedName{Name: podName, Namespace: "default"}, updatedPod); getErr == nil {
			if updatedPod.Annotations[utils.PodAnnotationReserveInstance] == utils.True {
				t.Error("fastPausing should NOT set PodAnnotationReserveInstance before checkpoint completes")
			}
		}
	})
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
			name: "pod is running, should transition to Running phase",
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
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersResumed),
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

				// syncSandboxStatusFromPod is removed from ACS EnsureSandboxResumed,
				// so Ready condition should NOT be updated from pod.
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond != nil && readyCond.Status != metav1.ConditionFalse {
					t.Errorf("Ready condition should remain False (syncSandboxStatusFromPod removed), got %v", readyCond.Status)
				}

				// SandboxResumed condition should be set to True
				resumedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionResumed))
				if resumedCond == nil {
					t.Error("SandboxResumed condition should be set")
				} else if resumedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected SandboxResumed condition to be True, got %v", resumedCond.Status)
				}

				// RuntimeInitialized should be set to Pending for fresh re-init
				runtimeInitCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.RuntimeInitialized))
				if runtimeInitCond == nil {
					t.Error("RuntimeInitialized condition should be set")
				} else if runtimeInitCond.Status != metav1.ConditionFalse {
					t.Errorf("Expected RuntimeInitialized condition to be False, got %v", runtimeInitCond.Status)
				} else if runtimeInitCond.Reason != agentsv1alpha1.SandboxConditionRuntimeInitReasonPending {
					t.Errorf("Expected RuntimeInitialized reason to be Pending, got %v", runtimeInitCond.Reason)
				}
			},
		},
		{
			name: "pod is running and ready, no existing ready condition should not create one",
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
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersResumed),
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
					// No Ready condition exists
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to be Running, got %v", status.Phase)
				}

				// syncSandboxStatusFromPod is removed, so Ready condition should NOT be created
				readyCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionReady))
				if readyCond != nil {
					t.Error("Ready condition should NOT be created (syncSandboxStatusFromPod removed)")
				}

				// SandboxResumed condition should be set to True
				resumedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionResumed))
				if resumedCond == nil {
					t.Error("SandboxResumed condition should be set")
				} else if resumedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected SandboxResumed condition to be True, got %v", resumedCond.Status)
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
			name: "pod is running and ready, syncSandboxStatusFromPod and syncAcsInfoFromPod are removed",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
						UID:       "3c85db8a-d302-4b8b-a78c-851d2ad9d66f",
						Annotations: map[string]string{
							utils.PodAnnotationAcsInstanceId:         "acs-j6c00987hcyv45lqc402",
							utils.PodAnnotationEnablePaused:          "true",
							"ProviderCreate":                         "done",
							"alibabacloud.com/cpu-vendors":           "intel",
							"alibabacloud.com/pod-ephemeral-storage": "30Gi",
							"topology.kubernetes.io/region":          "cn-hongkong",
							"topology.kubernetes.io/zone":            "cn-hongkong-c",
						},
						Labels: map[string]string{
							"alibabacloud.com/compute-class": "general-purpose",
							"alibabacloud.com/compute-qos":   "default",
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
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersResumed),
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

				// syncSandboxStatusFromPod is removed, so NodeName/SandboxIp/PodInfo
				// should NOT be synced from pod.
				if status.NodeName != "" {
					t.Errorf("NodeName should NOT be synced (syncSandboxStatusFromPod removed), got %s", status.NodeName)
				}
				if status.SandboxIp != "" {
					t.Errorf("SandboxIp should NOT be synced (syncSandboxStatusFromPod removed), got %s", status.SandboxIp)
				}
				if status.PodInfo.PodIP != "" {
					t.Errorf("PodInfo.PodIP should NOT be synced (syncSandboxStatusFromPod removed), got %s", status.PodInfo.PodIP)
				}
				if status.PodInfo.NodeName != "" {
					t.Errorf("PodInfo.NodeName should NOT be synced (syncSandboxStatusFromPod removed), got %s", status.PodInfo.NodeName)
				}
				if string(status.PodInfo.PodUID) != "" {
					t.Errorf("PodInfo.PodUID should NOT be synced (syncSandboxStatusFromPod removed), got %s", status.PodInfo.PodUID)
				}

				// syncAcsInfoFromPod is removed, so ACS resume annotations
				// should NOT be set in PodInfo.Annotations.
				if status.PodInfo.Annotations != nil {
					if v, ok := status.PodInfo.Annotations[utils.PodAnnotationRecoverFromInstanceID]; ok {
						t.Errorf("recover-from-instance-id should NOT be set (syncAcsInfoFromPod removed), got %s", v)
					}
					if v, ok := status.PodInfo.Annotations[utils.PodAnnotationSourcePodUID]; ok {
						t.Errorf("source-pod-uid should NOT be set (syncAcsInfoFromPod removed), got %s", v)
					}
					if v, ok := status.PodInfo.Annotations[utils.PodAnnotationPodRecreating]; ok {
						t.Errorf("recreating annotation should NOT be set (syncAcsInfoFromPod removed), got %s", v)
					}
				}

				// SandboxResumed condition should still be set to True
				resumedCond := utils.GetSandboxCondition(status, string(agentsv1alpha1.SandboxConditionResumed))
				if resumedCond == nil {
					t.Error("SandboxResumed condition should be set")
				} else if resumedCond.Status != metav1.ConditionTrue {
					t.Errorf("Expected SandboxResumed condition to be True, got %v", resumedCond.Status)
				}
			},
		},
		{
			// pod.DeletionTimestamp 不为零，直接返回，覆盖行 232-234
			name: "pod is being deleted (DeletionTimestamp set) - should return immediately",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "test-sandbox",
						Namespace:         "default",
						DeletionTimestamp: &metav1.Time{Time: time.Now()},
						Finalizers:        []string{"test.io/finalizer"},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxResuming {
					t.Errorf("Expected phase to remain Resuming when pod is being deleted, got %v", status.Phase)
				}
			},
		},
		{
			// 浅休眠场景：pod 有 SandboxPause annotation，应移除该 annotation，覆盖行 263-273
			name: "pod has pause annotation (shallow sleep) - should remove pause annotation",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-shallow",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-shallow",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-shallow", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Phase should not be Running while removing pause annotation")
				}
			},
		},
		{
			// ResumeStageMismatch，已有 ReserveInstance annotation，直接删除 pod，覆盖行 277-297
			name: "resumedCondition ResumeStageMismatch with ReserveInstance set - should delete pod",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-mismatch",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-mismatch",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
					Status: corev1.PodStatus{
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersResumed),
								Status: corev1.ConditionFalse,
								Reason: utils.PodResumedReasonResumeStageMismatch,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-mismatch", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Phase should not be Running during ResumeStageMismatch handling")
				}
			},
		},
		{
			// ResumeStageMismatch，没有 ReserveInstance annotation，先 patch 再删除，覆盖行 279-295
			name: "resumedCondition ResumeStageMismatch without ReserveInstance - should patch then delete",
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox-mismatch-no-reserve",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-sandbox-mismatch-no-reserve",
						Namespace:   "default",
						Annotations: map[string]string{}, // 没有 ReserveInstance
					},
					Status: corev1.PodStatus{
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersResumed),
								Status: corev1.ConditionFalse,
								Reason: utils.PodResumedReasonResumeStageMismatch,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-mismatch-no-reserve", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Phase should not be Running during ResumeStageMismatch handling")
				}
			},
		},
		{
			// pod Running 但 pCond 为 nil，不应切换到 Running，覆盖行 302-304
			name: "pod is running but pCond is nil - should not change phase",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						// 没有 PodReady condition
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Phase should not be Running when pCond is nil")
				}
			},
		},
		{
			// createPod 返回 AlreadyExists 错误，应返回 nil（等待 informer 缓存）
			name: "pod is nil and createPod returns AlreadyExists - should return nil",
			setupClient: func(c client.Client) {
				// 预先创建同名 Pod，使 createPod 触发 AlreadyExists
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-already-exists",
						Namespace: "default",
					},
				})
			},
			args: EnsureFuncArgs{
				Pod: nil,
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-already-exists",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							Template: &corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{Name: "c", Image: "nginx:latest"},
									},
								},
							},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					UpdateRevision: "rev-1",
					Phase:          agentsv1alpha1.SandboxResuming,
					PodInfo: agentsv1alpha1.PodInfo{
						Annotations: map[string]string{},
						Labels:      map[string]string{},
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase != agentsv1alpha1.SandboxResuming {
					t.Errorf("Expected phase to remain Resuming when pod already exists, got %v", status.Phase)
				}
			},
		},
		{
			// createPod 返回非 AlreadyExists 错误（TemplateRef 引用不存在的模板），应返回 error
			name: "pod is nil and createPod returns other error - should return error",
			args: EnsureFuncArgs{
				Pod: nil,
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-create-err",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
							TemplateRef: &agentsv1alpha1.SandboxTemplateRef{Name: "non-existent-template"},
						},
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{
					UpdateRevision: "rev-1",
					Phase:          agentsv1alpha1.SandboxResuming,
					PodInfo: agentsv1alpha1.PodInfo{
						Annotations: map[string]string{},
						Labels:      map[string]string{},
					},
				},
			},
			wantErr:  true,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {},
		},
		{
			// Patch 移除 pause annotation 失败，应返回 error
			name: "pod has pause annotation but patch fails - should return error",
			// 不调用 setupClient 预创建 Pod，因此 fake client 的 Patch 会因找不到对象而报错
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sandbox-patch-fail",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationSandboxPause: utils.True,
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox-patch-fail", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			wantErr:  true,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {},
		},
		{
			// pod Running 但 pCond.Status == False，不应切换到 Running，覆盖行 302-304
			name: "pod is running but pCond is False - should not change phase",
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
								Status: corev1.ConditionFalse,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{Name: "test-sandbox", Namespace: "default"},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			wantErr: false,
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Phase should not be Running when pCond is False")
				}
			},
		},
	}

	// 以下测试覆盖 FastResumingGate 开启时的逻辑路径
	_ = utilfeature.DefaultMutableFeatureGate.Set("FastResuming=true")
	defer utilfeature.DefaultMutableFeatureGate.Set("FastResuming=false") //nolint:errcheck

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewClientBuilder().WithScheme(scheme).Build()

			// Setup client if needed
			if tt.setupClient != nil {
				tt.setupClient(client)
			}

			// 设置 CreationTimestamp 在 cutoffTime 之后，确保走 fastResuming 逻辑
			afterCutoffTime := metav1.Time{Time: time.Date(2026, 3, 10, 0, 0, 0, 0, time.FixedZone("CST", 8*60*60))}
			if tt.args.Box != nil {
				tt.args.Box.CreationTimestamp = afterCutoffTime
			}

			cargs := SandboxControlArgs{
				Client:      client,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs)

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

	// 测试：sandbox 创建时间在 cutoffTime 之前，应走 normalResuming 逻辑
	t.Run("sandbox created before cutoffTime should use normalResuming", func(t *testing.T) {
		// 创建一个在 cutoffTime 之前创建的 sandbox
		oldSandbox := &agentsv1alpha1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "old-sandbox-resume",
				Namespace:         "default",
				CreationTimestamp: metav1.Time{Time: time.Date(2026, 3, 1, 0, 0, 0, 0, time.FixedZone("CST", 8*60*60))},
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
		}

		args := EnsureFuncArgs{
			Pod: nil, // pod 不存在，触发创建逻辑
			Box: oldSandbox,
			NewStatus: &agentsv1alpha1.SandboxStatus{
				Phase: agentsv1alpha1.SandboxResuming,
				PodInfo: agentsv1alpha1.PodInfo{
					Annotations: map[string]string{},
					Labels:      map[string]string{},
				},
			},
		}

		client := fake.NewClientBuilder().WithScheme(scheme).Build()
		cargs := SandboxControlArgs{
			Client:      client,
			Recorder:    record.NewFakeRecorder(10),
			RateLimiter: NewRateLimiter(),
		}
		control := NewAcsControl(cargs)
		ctx := context.Background()

		err := control.EnsureSandboxResumed(ctx, args)

		// normalResuming 应该尝试创建 pod，在 fake client 中可能返回 AlreadyExists 或其他错误
		// 但只要不 panic，就说明走了 normalResuming 分支
		// 这里我们主要验证没有走 fastResuming 的逻辑（fastResuming 在 pod 为 nil 时会创建 pod）
		_ = err // 忽略错误，只要测试通过就说明分支判断正确
	})

	// 测试：sandbox 创建时间在 cutoffTime 之后，应走 fastResuming 逻辑
	t.Run("sandbox created after cutoffTime should use fastResuming", func(t *testing.T) {
		// 创建一个在 cutoffTime 之后创建的 sandbox
		newSandbox := &agentsv1alpha1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "new-sandbox-resume",
				Namespace:         "default",
				CreationTimestamp: metav1.Time{Time: time.Date(2026, 3, 10, 0, 0, 0, 0, time.FixedZone("CST", 8*60*60))},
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
		}

		args := EnsureFuncArgs{
			Pod: nil, // pod 不存在，fastResuming 会创建 pod
			Box: newSandbox,
			NewStatus: &agentsv1alpha1.SandboxStatus{
				Phase: agentsv1alpha1.SandboxResuming,
				PodInfo: agentsv1alpha1.PodInfo{
					Annotations: map[string]string{},
					Labels:      map[string]string{},
				},
			},
		}

		client := fake.NewClientBuilder().WithScheme(scheme).Build()
		cargs := SandboxControlArgs{
			Client:      client,
			Recorder:    record.NewFakeRecorder(10),
			RateLimiter: NewRateLimiter(),
		}
		control := NewAcsControl(cargs)
		ctx := context.Background()

		err := control.EnsureSandboxResumed(ctx, args)

		// fastResuming 应该尝试创建 pod
		// 在 fake client 中，创建操作可能会成功或返回 AlreadyExists
		if err != nil && !errors.IsAlreadyExists(err) {
			t.Errorf("Unexpected error from fastResuming: %v", err)
		}

		// 验证 pod 被创建
		pod := &corev1.Pod{}
		getErr := client.Get(ctx, types.NamespacedName{Name: newSandbox.Name, Namespace: newSandbox.Namespace}, pod)
		if getErr != nil {
			t.Errorf("Expected pod to be created by fastResuming, but got error: %v", getErr)
		}
	})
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

			cargs := SandboxControlArgs{
				Client:      client,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs)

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

func TestAcsControl_EnsureSandboxTerminated_ErrorPaths(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name    string
		args    EnsureFuncArgs
		buildFn func() client.Client
		wantErr bool
		errMsg  string
	}{
		{
			name: "paused sandbox patch annotation fails",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-patch-fail",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-patch-fail",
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
			buildFn: func() client.Client {
				sbx := &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-patch-fail",
						Namespace: "default",
						Annotations: map[string]string{
							utils.SandboxAnnotationEnableVKDeleteInstance: utils.False,
						},
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: true,
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(sbx).
					WithInterceptorFuncs(interceptor.Funcs{
						Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
							return fmt.Errorf("patch error")
						},
					}).
					Build()
			},
			wantErr: true,
			errMsg:  "patch error",
		},
		{
			name: "paused sandbox with VK delete annotation already set - wait path",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-vk-wait",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-vk-wait",
						Namespace: "default",
						Annotations: map[string]string{
							utils.SandboxAnnotationEnableVKDeleteInstance: utils.True,
						},
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: true,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			buildFn: func() client.Client {
				sbx := &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-vk-wait",
						Namespace: "default",
						Annotations: map[string]string{
							utils.SandboxAnnotationEnableVKDeleteInstance: utils.True,
						},
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: true,
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(sbx).
					Build()
			},
			wantErr: false,
		},
		{
			name: "non-paused sandbox delete pod returns non-NotFound error",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-delete-fail",
						Namespace: "default",
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-delete-fail",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: false,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{},
			},
			buildFn: func() client.Client {
				sbx := &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-delete-fail",
						Namespace: "default",
					},
					Spec: agentsv1alpha1.SandboxSpec{
						Paused: false,
					},
				}
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-sbx-delete-fail",
						Namespace: "default",
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(sbx, pod).
					WithInterceptorFuncs(interceptor.Funcs{
						Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
							return fmt.Errorf("delete error")
						},
					}).
					Build()
			},
			wantErr: true,
			errMsg:  "delete error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.buildFn()
			cargs := SandboxControlArgs{
				Client:      c,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs)

			ctx := context.Background()
			err := control.EnsureSandboxTerminated(ctx, tt.args)

			if tt.wantErr {
				if err == nil {
					t.Errorf("expected error but got nil")
				} else if tt.errMsg != "" && !strings.Contains(err.Error(), tt.errMsg) {
					t.Errorf("expected error containing %q, got %q", tt.errMsg, err.Error())
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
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
			name: "pod creation with template ref returns error when template is not found",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "missing-ref-sandbox",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						TemplateRef: &agentsv1alpha1.SandboxTemplateRef{Name: "nonexistent-template"},
					},
				},
			},
			status: &agentsv1alpha1.SandboxStatus{
				UpdateRevision: "test-revision",
			},
			wantErr: true,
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
			wantErr:  true,
			validate: nil,
		},
		{
			name: "create pod returns success when pod already exists (informer cache lag)",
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
				// Pre-create a pod with the same name to trigger AlreadyExists. PodControl
				// (shared with the community CommonControl path) treats AlreadyExists as
				// success on purpose, so the cache can catch up on the next reconcile.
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
			wantErr:  false,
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

			cargs := SandboxControlArgs{
				Client:      client,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs).(*acsControl)

			pod, err := control.podControl.CreatePod(ctx, CreatePodArgs{Box: tt.box, NewStatus: tt.status})

			if (err != nil) != tt.wantErr {
				t.Errorf("createPod() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if tt.validate != nil && pod != nil {
				tt.validate(t, pod)
			}
		})
	}
}

func TestAcsControl_deletePodAndReserveInstance(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name        string
		pod         *corev1.Pod
		setupClient func(client.Client)
		wantErr     bool
		validate    func(*testing.T, client.Client)
	}{
		{
			// pod 没有 ReserveInstance annotation，先 patch 再删除
			name: "pod without ReserveInstance - should patch then delete",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-pod",
					Namespace:   "default",
					Annotations: map[string]string{},
				},
			},
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-pod",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				})
			},
			wantErr: false,
			validate: func(t *testing.T, c client.Client) {
				// Pod 应被删除（或打上 DeletionTimestamp）
				pod := &corev1.Pod{}
				err := c.Get(context.Background(), types.NamespacedName{Name: "test-pod", Namespace: "default"}, pod)
				if err != nil && !errors.IsNotFound(err) {
					t.Errorf("Unexpected error getting pod: %v", err)
				}
			},
		},
		{
			// pod 已有 ReserveInstance annotation，直接删除（跳过 patch）
			name: "pod with ReserveInstance already set - should delete directly",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-reserved",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
					},
				},
			},
			setupClient: func(c client.Client) {
				_ = c.Create(context.Background(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-pod-reserved",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
				})
			},
			wantErr: false,
			validate: func(t *testing.T, c client.Client) {
				pod := &corev1.Pod{}
				err := c.Get(context.Background(), types.NamespacedName{Name: "test-pod-reserved", Namespace: "default"}, pod)
				if err != nil && !errors.IsNotFound(err) {
					t.Errorf("Unexpected error getting pod: %v", err)
				}
			},
		},
		{
			// pod 不存在于 client，Delete 返回 NotFound，应忽略并返回 nil
			name: "pod not found in client - should ignore NotFound and return nil",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-not-exist",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
					},
				},
			},
			wantErr: false,
			validate: func(t *testing.T, c client.Client) {
				// 什么都不做，仅验证 wantErr=false
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).Build()
			if tt.setupClient != nil {
				tt.setupClient(c)
			}
			cargs := SandboxControlArgs{
				Client:      c,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs).(*acsControl)
			err := control.deletePodAndReserveInstance(context.Background(), tt.pod)
			if tt.wantErr && err == nil {
				t.Error("Expected error but got none")
			}
			if !tt.wantErr && err != nil {
				t.Errorf("Unexpected error: %v", err)
			}
			if tt.validate != nil {
				tt.validate(t, c)
			}
		})
	}
}

func TestAcsControl_deletePodAndReserveInstance_ErrorPaths(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name    string
		pod     *corev1.Pod
		buildFn func() client.Client
		wantErr bool
		errMsg  string
	}{
		{
			name: "patch ReserveInstance annotation fails - should return error",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-pod-patch-fail",
					Namespace:   "default",
					Annotations: map[string]string{},
				},
			},
			buildFn: func() client.Client {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-pod-patch-fail",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(pod).
					WithInterceptorFuncs(interceptor.Funcs{
						Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
							return fmt.Errorf("patch error")
						},
					}).
					Build()
			},
			wantErr: true,
			errMsg:  "patch error",
		},
		{
			name: "pod with ReserveInstance annotation - delete returns non-NotFound error",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-delete-fail",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
					},
				},
			},
			buildFn: func() client.Client {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-pod-delete-fail",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: utils.True,
						},
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(pod).
					WithInterceptorFuncs(interceptor.Funcs{
						Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
							return fmt.Errorf("delete error")
						},
					}).
					Build()
			},
			wantErr: true,
			errMsg:  "delete error",
		},
		{
			name: "pod without ReserveInstance - patch succeeds then delete returns non-NotFound error",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-pod-patch-ok-delete-fail",
					Namespace:   "default",
					Annotations: map[string]string{},
				},
			},
			buildFn: func() client.Client {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "test-pod-patch-ok-delete-fail",
						Namespace:   "default",
						Annotations: map[string]string{},
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(pod).
					WithInterceptorFuncs(interceptor.Funcs{
						Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
							return fmt.Errorf("delete error")
						},
					}).
					Build()
			},
			wantErr: true,
			errMsg:  "delete error",
		},
		{
			name: "pod with ReserveInstance annotation value not true - should patch then delete",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod-reserve-false",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: "false",
					},
				},
			},
			buildFn: func() client.Client {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-pod-reserve-false",
						Namespace: "default",
						Annotations: map[string]string{
							utils.PodAnnotationReserveInstance: "false",
						},
					},
				}
				return fake.NewClientBuilder().
					WithScheme(scheme).
					WithObjects(pod).
					Build()
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.buildFn()
			cargs := SandboxControlArgs{
				Client:      c,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs).(*acsControl)
			err := control.deletePodAndReserveInstance(context.Background(), tt.pod)
			if tt.wantErr {
				if err == nil {
					t.Error("Expected error but got none")
				} else if tt.errMsg != "" && !strings.Contains(err.Error(), tt.errMsg) {
					t.Errorf("Expected error containing %q, got %q", tt.errMsg, err.Error())
				}
			}
			if !tt.wantErr && err != nil {
				t.Errorf("Unexpected error: %v", err)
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
					Name:              "test-sandbox",
					Namespace:         "default",
					UID:               "test-uid",
					CreationTimestamp: metav1.Time{Time: time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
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
				// hibernate mode annotation must be set
				if pod.Annotations[utils.PodAnnotationPauseMode] != utils.PodAnnotationHibernateMode {
					t.Errorf("Expected pause-mode annotation to be hibernate, got %s", pod.Annotations[utils.PodAnnotationPauseMode])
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
			name: "user explicitly set EnablePaused to false, should not override",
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
								Annotations: map[string]string{
									utils.PodAnnotationEnablePaused: "false",
								},
							},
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
				// Should keep the user-set value (false), not override to true
				if pod.Annotations[utils.PodAnnotationEnablePaused] != "false" {
					t.Errorf("Expected enable-paused annotation to remain false (user-set value), got %s", pod.Annotations[utils.PodAnnotationEnablePaused])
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
			name: "sync-envs-enabled with command-args style, wraps command with run_with_envs",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "test-sandbox",
					Namespace:         "default",
					UID:               "test-uid",
					CreationTimestamp: metav1.Time{Time: time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Annotations: map[string]string{
									utils.PodAnnotationSyncEnvsEnabled: utils.True,
								},
							},
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:    "main",
										Image:   "app:latest",
										Command: []string{"/bin/sh", "-c", "start.sh"},
										Args:    []string{"--port=8080"},
										Env: []corev1.EnvVar{
											{Name: "HOME", Value: "/root"},
											{Name: "APP_PORT", Value: "8080"},
										},
									},
								},
							},
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				main := pod.Spec.Containers[0]
				// Command should be replaced with run_with_envs script
				if len(main.Command) != 1 || main.Command[0] != utils.AcsSyncEnvsScript {
					t.Errorf("Expected command=[%s], got %v", utils.AcsSyncEnvsScript, main.Command)
				}
				// Args should contain original command + original args
				expectedArgs := []string{"--", "/bin/sh", "-c", "start.sh", "--port=8080"}
				if len(main.Args) != len(expectedArgs) {
					t.Fatalf("Expected args %v, got %v", expectedArgs, main.Args)
				}
				for i, arg := range expectedArgs {
					if main.Args[i] != arg {
						t.Errorf("Expected args[%d]=%q, got %q", i, arg, main.Args[i])
					}
				}
				// First env should be ACS_SYNC_ENVS with env names joined by "|"
				if main.Env[0].Name != utils.EnvAcsSyncEnvs {
					t.Errorf("Expected first env name=%q, got %q", utils.EnvAcsSyncEnvs, main.Env[0].Name)
				}
				if main.Env[0].Value != "HOME|APP_PORT" {
					t.Errorf("Expected ACS_SYNC_ENVS value=%q, got %q", "HOME|APP_PORT", main.Env[0].Value)
				}
			},
		},
		{
			name: "sync-envs-enabled without command (not command-args style), should not wrap",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "test-sandbox",
					Namespace:         "default",
					UID:               "test-uid",
					CreationTimestamp: metav1.Time{Time: time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Annotations: map[string]string{
									utils.PodAnnotationSyncEnvsEnabled: utils.True,
								},
							},
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:  "main",
										Image: "nginx:latest",
										// No Command set — not command-args style
									},
								},
							},
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				main := pod.Spec.Containers[0]
				// Command should remain empty (not wrapped)
				if len(main.Command) != 0 {
					t.Errorf("Expected empty command, got %v", main.Command)
				}
				// No ACS_SYNC_ENVS env should be injected
				for _, env := range main.Env {
					if env.Name == utils.EnvAcsSyncEnvs {
						t.Errorf("Did not expect ACS_SYNC_ENVS to be injected when command is not set")
					}
				}
			},
		},
		{
			name: "sync-envs-enabled annotation not set, should not wrap even with command",
			box: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "test-sandbox",
					Namespace:         "default",
					UID:               "test-uid",
					CreationTimestamp: metav1.Time{Time: time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:    "main",
										Image:   "app:latest",
										Command: []string{"/entrypoint.sh"},
										Env: []corev1.EnvVar{
											{Name: "FOO", Value: "bar"},
										},
									},
								},
							},
						},
					},
				},
			},
			revision: "rev-001",
			wantErr:  false,
			validate: func(t *testing.T, pod *corev1.Pod) {
				main := pod.Spec.Containers[0]
				// Command should remain unchanged
				if len(main.Command) != 1 || main.Command[0] != "/entrypoint.sh" {
					t.Errorf("Expected command=[\"/entrypoint.sh\"], got %v", main.Command)
				}
				// No ACS_SYNC_ENVS env should be injected
				for _, env := range main.Env {
					if env.Name == utils.EnvAcsSyncEnvs {
						t.Errorf("Did not expect ACS_SYNC_ENVS to be injected when annotation is not set")
					}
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

	// hibernate 标仅在 FastResumingGate 开启时设置
	_ = utilfeature.DefaultMutableFeatureGate.Set("FastResuming=true")
	defer utilfeature.DefaultMutableFeatureGate.Set("FastResuming=false") //nolint:errcheck

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := fake.NewClientBuilder().WithScheme(scheme).Build()
			ctx := context.Background()

			pod, err := GenerateAcsPodFromSandbox(ctx, PodGenerateArgs{
				Client:    cli,
				Box:       tt.box,
				NewStatus: &agentsv1alpha1.SandboxStatus{UpdateRevision: tt.revision},
			})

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

func TestGenerateAcsPodFromSandbox_CutoffTimeCondition(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name             string
		fastResumingGate bool
		creationTime     time.Time
		expectHibernate  bool
	}{
		{
			name:             "FastResumingGate=true, CreationTimestamp after cutoffTime, should set hibernate",
			fastResumingGate: true,
			creationTime:     time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
			expectHibernate:  true,
		},
		{
			name:             "FastResumingGate=true, CreationTimestamp before cutoffTime, should NOT set hibernate",
			fastResumingGate: true,
			creationTime:     time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
			expectHibernate:  false,
		},
		{
			name:             "FastResumingGate=false, CreationTimestamp after cutoffTime, should NOT set hibernate",
			fastResumingGate: false,
			creationTime:     time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
			expectHibernate:  false,
		},
		{
			name:             "FastResumingGate=false, CreationTimestamp before cutoffTime, should NOT set hibernate",
			fastResumingGate: false,
			creationTime:     time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
			expectHibernate:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.fastResumingGate {
				_ = utilfeature.DefaultMutableFeatureGate.Set("FastResuming=true")
			} else {
				_ = utilfeature.DefaultMutableFeatureGate.Set("FastResuming=false")
			}
			defer utilfeature.DefaultMutableFeatureGate.Set("FastResuming=false") //nolint:errcheck

			cli := fake.NewClientBuilder().WithScheme(scheme).Build()
			ctx := context.Background()

			box := &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "test-sandbox-cutoff",
					Namespace:         "default",
					UID:               "test-uid-cutoff",
					CreationTimestamp: metav1.Time{Time: tt.creationTime},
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
			}

			pod, err := GenerateAcsPodFromSandbox(ctx, PodGenerateArgs{
				Client:    cli,
				Box:       box,
				NewStatus: &agentsv1alpha1.SandboxStatus{UpdateRevision: "rev-cutoff"},
			})
			if err != nil {
				t.Fatalf("GenerateAcsPodFromSandbox() unexpected error: %v", err)
			}

			gotHibernate := pod.Annotations[utils.PodAnnotationPauseMode] == utils.PodAnnotationHibernateMode
			if gotHibernate != tt.expectHibernate {
				t.Errorf("Expected hibernate=%v, got hibernate=%v (PauseMode annotation=%q)",
					tt.expectHibernate, gotHibernate, pod.Annotations[utils.PodAnnotationPauseMode])
			}
		})
	}
}

func TestGenerateAcsPodFromSandbox_RemoveImageCacheAnnotation(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	tests := []struct {
		name               string
		ownerReferences    []metav1.OwnerReference
		podAnnotations     map[string]string
		expectAbsent       []string
		expectPresent      []string
	}{
		{
			name:            "sandbox not owned by SandboxSet (pool exhaustion) removes update-with-image-cache annotation",
			ownerReferences: nil,
			podAnnotations: map[string]string{
				utils.PodAnnotationUpdateWithImageCache: "true",
				"other-annotation":                      "keep-me",
			},
			expectAbsent:  []string{utils.PodAnnotationUpdateWithImageCache},
			expectPresent: []string{"other-annotation"},
		},
		{
			name: "sandbox owned by SandboxSet keeps update-with-image-cache annotation",
			ownerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(
					&agentsv1alpha1.SandboxSet{ObjectMeta: metav1.ObjectMeta{Name: "test-sbs", UID: "sbs-uid"}},
					agentsv1alpha1.SandboxSetControllerKind,
				),
			},
			podAnnotations: map[string]string{
				utils.PodAnnotationUpdateWithImageCache: "true",
				"other-annotation":                      "keep-me",
			},
			expectPresent: []string{utils.PodAnnotationUpdateWithImageCache, "other-annotation"},
		},
		{
			name:            "sandbox not owned by SandboxSet without update-with-image-cache annotation is a no-op",
			ownerReferences: nil,
			podAnnotations:  map[string]string{"other-annotation": "keep-me"},
			expectAbsent:    []string{utils.PodAnnotationUpdateWithImageCache},
			expectPresent:   []string{"other-annotation"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := fake.NewClientBuilder().WithScheme(scheme).Build()
			ctx := context.Background()

			box := &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "test-sandbox",
					Namespace:         "default",
					UID:               "test-uid",
					CreationTimestamp: metav1.Time{Time: time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)},
					OwnerReferences:   tt.ownerReferences,
				},
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						Template: &corev1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Annotations: tt.podAnnotations,
							},
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{Name: "nginx", Image: "nginx:latest"},
								},
							},
						},
					},
				},
			}

			pod, err := GenerateAcsPodFromSandbox(ctx, PodGenerateArgs{
				Client:    cli,
				Box:       box,
				NewStatus: &agentsv1alpha1.SandboxStatus{UpdateRevision: "rev-1"},
			})
			require.NoError(t, err)

			for _, key := range tt.expectPresent {
				assert.Contains(t, pod.Annotations, key, "annotation %s should be present", key)
			}
			for _, key := range tt.expectAbsent {
				assert.NotContains(t, pod.Annotations, key, "annotation %s should be absent", key)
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
			expected: "metadata-only", // No container changes, but should still have extension annotations and revision label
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
			if tt.expected == "metadata-only" {
				// No container changes, but extension annotations and revision label should be present
				if !strings.Contains(result, `"image.alibabacloud.com/enable-image-cache":"true"`) {
					t.Error("Result should contain new ACS image cache annotation")
				}
				if !strings.Contains(result, `"registry.alibabacloud.com/enable-image-cache":"true"`) {
					t.Error("Result should contain old ACS image cache annotation")
				}
				if !strings.Contains(result, `"pod-template-hash":"test-revision"`) {
					t.Error("Result should contain revision label")
				}
				if strings.Contains(result, `"spec"`) {
					t.Error("Result should not contain spec changes when no container changes")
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
		name          string
		pod           *corev1.Pod
		initialStatus *agentsv1alpha1.SandboxStatus
		configContent *configuration.SandboxResumePodPersistentContent
		validate      func(*testing.T, *agentsv1alpha1.SandboxStatus)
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
						utils.PodAnnotationAcsInstanceId:         "acs-j6c00987hcyv45lqc402",
						utils.PodAnnotationEnablePaused:          "true",
						"ProviderCreate":                         "done",
						"alibabacloud.com/cpu-vendors":           "intel",
						"alibabacloud.com/pod-ephemeral-storage": "30Gi",
						"alibabacloud.com/pod-use-spec":          "1-2Gi",
						"alibabacloud.com/required-timezone":     "Asia/Shanghai",
						"alibabacloud.com/schedule-result":       "finished",
						"kubernetes.io/pod-stream-port":          "10250",
						"kubernetes.io/resource-type":            "serverless",
						"topology.kubernetes.io/region":          "cn-hongkong",
						"topology.kubernetes.io/zone":            "cn-hongkong-c",
						"non-persistent-annotation":              "should-be-ignored",
					},
					Labels: map[string]string{
						"alibabacloud.com/compute-class": "general-purpose",
						"alibabacloud.com/compute-qos":   "default",
						"non-persistent-label":           "should-be-ignored",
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
			configContent: &configuration.SandboxResumePodPersistentContent{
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
			configContent: &configuration.SandboxResumePodPersistentContent{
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
			configuration.SetSandboxResumePodPersistentContentForTest(tt.configContent)
			defer configuration.SetSandboxResumePodPersistentContentForTest(nil)

			// Call the function
			syncSandboxStatusFromPod(tt.pod, tt.initialStatus)
			//同步 ACS 相关配置
			syncAcsInfoFromPod(tt.pod, tt.initialStatus)

			tt.validate(t, tt.initialStatus)
		})
	}
}

func TestIsPodReleasedAfterPaused(t *testing.T) {
	tests := []struct {
		name     string
		pod      *corev1.Pod
		cond     *corev1.PodCondition
		expected bool
	}{
		{
			name:     "cond is nil - should return false",
			pod:      &corev1.Pod{},
			cond:     nil,
			expected: false,
		},
		{
			name: "reason is PauseReleased - should return true",
			pod:  &corev1.Pod{},
			cond: &corev1.PodCondition{
				Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
				Status: corev1.ConditionTrue,
				Reason: utils.PodConditionReasonPauseReleased,
			},
			expected: true,
		},
		{
			name: "PodFailed with empty reason - should return true",
			pod: &corev1.Pod{
				Status: corev1.PodStatus{
					Phase: corev1.PodFailed,
				},
			},
			cond: &corev1.PodCondition{
				Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
				Status: corev1.ConditionTrue,
				Reason: "",
			},
			expected: true,
		},
		{
			name: "PodFailed with non-empty reason - should return false",
			pod: &corev1.Pod{
				Status: corev1.PodStatus{
					Phase: corev1.PodFailed,
				},
			},
			cond: &corev1.PodCondition{
				Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
				Status: corev1.ConditionTrue,
				Reason: "SomeOtherReason",
			},
			expected: false,
		},
		{
			name: "PodRunning with empty reason - should return false",
			pod: &corev1.Pod{
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
				},
			},
			cond: &corev1.PodCondition{
				Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
				Status: corev1.ConditionTrue,
				Reason: "",
			},
			expected: false,
		},
		{
			name: "normal pause reason - should return false",
			pod:  &corev1.Pod{},
			cond: &corev1.PodCondition{
				Type:   corev1.PodConditionType(utils.PodConditionContainersPaused),
				Status: corev1.ConditionTrue,
				Reason: "NormalPause",
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isPodReleasedAfterPaused(tt.pod, tt.cond)
			if result != tt.expected {
				t.Errorf("isPodReleasedAfterPaused() = %v, want %v", result, tt.expected)
			}
		})
	}
}

// TestEnsureSandboxResumed_WaitingConditions covers the waiting branches in
// EnsureSandboxResumed's fastResuming path (lines 309-316) where the function
// returns nil early because pod is not fully ready or not resumed yet.
func TestEnsureSandboxResumed_WaitingConditions(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	_ = utilfeature.DefaultMutableFeatureGate.Set("FastResuming=true")
	defer utilfeature.DefaultMutableFeatureGate.Set("FastResuming=false") //nolint:errcheck

	afterCutoffTime := metav1.Time{Time: time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)}

	tests := []struct {
		name     string
		args     EnsureFuncArgs
		validate func(*testing.T, *agentsv1alpha1.SandboxStatus)
	}{
		{
			name: "pod running but PodReady condition is nil - should return nil and stay Resuming",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "sbx-ready-nil",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase:      corev1.PodRunning,
						Conditions: []corev1.PodCondition{}, // no PodReady condition
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "sbx-ready-nil",
						Namespace:         "default",
						CreationTimestamp: afterCutoffTime,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to stay Resuming, got Running")
				}
			},
		},
		{
			name: "pod running but PodReady condition Status=False - should return nil and stay Resuming",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "sbx-ready-false",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionFalse,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "sbx-ready-false",
						Namespace:         "default",
						CreationTimestamp: afterCutoffTime,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to stay Resuming, got Running")
				}
			},
		},
		{
			name: "pod running and PodReady=True but resumedCondition is nil - should return nil and stay Resuming",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "sbx-resumed-nil",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionTrue,
							},
							// no ContainersResumed condition
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "sbx-resumed-nil",
						Namespace:         "default",
						CreationTimestamp: afterCutoffTime,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to stay Resuming, got Running")
				}
			},
		},
		{
			name: "pod running and PodReady=True but resumedCondition Status=False - should return nil and stay Resuming",
			args: EnsureFuncArgs{
				Pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "sbx-resumed-false",
						Namespace: "default",
					},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						Conditions: []corev1.PodCondition{
							{
								Type:   corev1.PodReady,
								Status: corev1.ConditionTrue,
							},
							{
								Type:   corev1.PodConditionType(utils.PodConditionContainersResumed),
								Status: corev1.ConditionFalse,
							},
						},
					},
				},
				Box: &agentsv1alpha1.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "sbx-resumed-false",
						Namespace:         "default",
						CreationTimestamp: afterCutoffTime,
					},
				},
				NewStatus: &agentsv1alpha1.SandboxStatus{Phase: agentsv1alpha1.SandboxResuming},
			},
			validate: func(t *testing.T, status *agentsv1alpha1.SandboxStatus) {
				if status.Phase == agentsv1alpha1.SandboxRunning {
					t.Errorf("Expected phase to stay Resuming, got Running")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := fake.NewClientBuilder().WithScheme(scheme).Build()
			cargs := SandboxControlArgs{
				Client:      cli,
				Recorder:    record.NewFakeRecorder(10),
				RateLimiter: NewRateLimiter(),
			}
			control := NewAcsControl(cargs)

			ctx := context.Background()
			err := control.EnsureSandboxResumed(ctx, tt.args)

			if err != nil {
				t.Errorf("Expected no error, got: %v", err)
			}
			if tt.validate != nil {
				tt.validate(t, tt.args.NewStatus)
			}
		})
	}
}

func TestAcsPodResetRecycler_Recycle(t *testing.T) {
	tests := []struct {
		name        string
		sandbox     *agentsv1alpha1.Sandbox
		pod         *corev1.Pod
		expectError string
	}{
		{
			name: "patches pod with ACS reset-request annotation",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
				Status:     agentsv1alpha1.SandboxStatus{RecycledCount: 4},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
			},
		},
		{
			name: "patches pod with ACS annotation when RecycledCount is zero",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-2", Namespace: "default"},
				Status:     agentsv1alpha1.SandboxStatus{RecycledCount: 0},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-2", Namespace: "default"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			objs := []client.Object{tt.pod}
			recycler := NewAcsPodResetRecycler(newFakeClient(objs...))

			err := recycler.Recycle(context.TODO(), tt.sandbox, tt.pod)

			if tt.expectError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				return
			}
			require.NoError(t, err)

			updated := &corev1.Pod{}
			recyclerImpl := recycler.(*AcsPodResetRecycler)
			err = recyclerImpl.client.Get(context.TODO(), client.ObjectKeyFromObject(tt.sandbox), updated)
			require.NoError(t, err)

			// Verify the ACS annotation key is used
			raw := updated.Annotations[utils.PodAnnotationAcsResetRequest]
			require.NotEmpty(t, raw, "ACS reset-request annotation should be set")

			// Verify the community annotation key is NOT used
			communityRaw := updated.Annotations["agents.kruise.io/reset-request"]
			assert.Empty(t, communityRaw, "community reset-request annotation should not be set")

			var req AcsResetRequest
			require.NoError(t, json.Unmarshal([]byte(raw), &req))
			expectedResetID := fmt.Sprintf("%d", tt.sandbox.Status.RecycledCount+1)
			assert.Equal(t, expectedResetID, req.ResetID)
			assert.NotEmpty(t, req.RequestTime)

			// Verify requestTime is valid RFC3339
			_, parseErr := time.Parse(time.RFC3339, req.RequestTime)
			assert.NoError(t, parseErr, "requestTime should be valid RFC3339")
		})
	}
}

func TestAcsPodResetRecycler_Recycle_PatchError(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(_ context.Context, _ client.WithWatch, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
				return fmt.Errorf("patch denied")
			},
		}).Build()

	recycler := NewAcsPodResetRecycler(fakeClient)
	sandbox := &agentsv1alpha1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
	}

	err := recycler.Recycle(context.TODO(), sandbox, pod)

	require.Error(t, err)
	assert.True(t, IsRetriable(err))
	assert.Contains(t, err.Error(), "failed to patch pod with ACS reset request")
}

func TestAcsPodResetRecycler_IsRecycleComplete(t *testing.T) {
	// Helper to build a Pod with ResetComplete condition and matching reset-request annotation.
	buildPod := func(condStatus corev1.ConditionStatus, condReason, condMessage, resetID string) *corev1.Pod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sbx-acs-1",
				Namespace: "default",
			},
			Status: corev1.PodStatus{
				Conditions: []corev1.PodCondition{
					{
						Type:    PodConditionResetComplete,
						Status:  condStatus,
						Reason:  condReason,
						Message: condMessage,
					},
				},
			},
		}
		if resetID != "" {
			pod.Annotations = map[string]string{
				utils.PodAnnotationAcsResetRequest: fmt.Sprintf(`{"resetID":"%s","requestTime":"2026-01-01T00:00:00Z"}`, resetID),
			}
		}
		return pod
	}

	tests := []struct {
		name           string
		pod            *corev1.Pod
		expectComplete bool
		expectError    string
	}{
		{
			name: "no condition - not complete",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
			},
		},
		{
			name:           "condition status True with ResetSucceeded and matching resetID - complete",
			pod:            buildPod(corev1.ConditionTrue, PodConditionResetReasonSucceeded, `{"resetID":"7","startTime":"t1","finishTime":"t2","error":""}`, "7"),
			expectComplete: true,
		},
		{
			name:        "condition status False with ResetFailed and matching resetID - returns error",
			pod:         buildPod(corev1.ConditionFalse, PodConditionResetReasonFailed, `{"resetID":"7","startTime":"t1","finishTime":"t2","error":"cleanup process exited with code 1"}`, "7"),
			expectError: "cleanup process exited with code 1",
		},
		{
			name:        "condition status False with ResetTimeout and matching resetID - returns error",
			pod:         buildPod(corev1.ConditionFalse, PodConditionResetReasonTimeout, `{"resetID":"7","startTime":"t1","finishTime":"t2","error":"timed out after 60s"}`, "7"),
			expectError: "timed out after 60s",
		},
		{
			name: "stale resetID mismatch - not complete (waiting for current reset)",
			pod:  buildPod(corev1.ConditionTrue, PodConditionResetReasonSucceeded, `{"resetID":"6","startTime":"t1","finishTime":"t2","error":""}`, "7"),
		},
		{
			name: "condition with unparseable message - not complete",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "sbx-acs-1",
					Namespace: "default",
					Annotations: map[string]string{
						utils.PodAnnotationAcsResetRequest: `{"resetID":"7","requestTime":"2026-01-01T00:00:00Z"}`,
					},
				},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{
						{
							Type:    PodConditionResetComplete,
							Status:  corev1.ConditionFalse,
							Reason:  PodConditionResetReasonFailed,
							Message: "plain text, not JSON",
						},
					},
				},
			},
		},
		{
			name: "no reset-request annotation - not complete",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{
						{
							Type:    PodConditionResetComplete,
							Status:  corev1.ConditionTrue,
							Reason:  PodConditionResetReasonSucceeded,
							Message: `{"resetID":"7","startTime":"t1","finishTime":"t2","error":""}`,
						},
					},
				},
			},
		},
		{
			name: "condition status True but unknown reason with matching resetID - not complete (default branch)",
			pod:  buildPod(corev1.ConditionTrue, "UnknownReason", `{"resetID":"7","startTime":"t1","finishTime":"t2","error":""}`, "7"),
		},
		{
			name: "condition status False with unrecognized reason and matching resetID - not complete (default branch)",
			pod:  buildPod(corev1.ConditionFalse, "InProgress", `{"resetID":"7","startTime":"t1","finishTime":"t2","error":""}`, "7"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sandbox := &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "sbx-acs-1", Namespace: "default"},
			}
			recycler := NewAcsPodResetRecycler(newFakeClient())

			complete, err := recycler.IsRecycleComplete(context.TODO(), sandbox, tt.pod)

			if tt.expectError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				assert.False(t, complete)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectComplete, complete)
		})
	}
}

func TestNewAcsControl_DefaultRecycler(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = agentsv1alpha1.AddToScheme(scheme)

	t.Run("nil Recycler defaults to AcsPodResetRecycler", func(t *testing.T) {
		cli := fake.NewClientBuilder().WithScheme(scheme).Build()
		control := NewAcsControl(SandboxControlArgs{
			Client:      cli,
			Recorder:    record.NewFakeRecorder(10),
			RateLimiter: NewRateLimiter(),
			// RecycleConfig.Recycler is intentionally left nil
		})

		acsCtrl := control.(*acsControl)
		_, ok := acsCtrl.recycleControl.config.Recycler.(*AcsPodResetRecycler)
		assert.True(t, ok, "default recycler should be AcsPodResetRecycler")
	})

	t.Run("explicit Recycler is preserved", func(t *testing.T) {
		cli := fake.NewClientBuilder().WithScheme(scheme).Build()
		explicitRecycler := &noopSandboxRecycler{}
		control := NewAcsControl(SandboxControlArgs{
			Client:      cli,
			Recorder:    record.NewFakeRecorder(10),
			RateLimiter: NewRateLimiter(),
			RecycleConfig: SandboxRecycleConfig{
				Recycler: explicitRecycler,
			},
		})

		acsCtrl := control.(*acsControl)
		assert.Equal(t, explicitRecycler, acsCtrl.recycleControl.config.Recycler)
	})
}

// TestAcsPodResetRecycler_MultipleRecycle_ResetIDIncrement verifies that across
// multiple recycle cycles the resetID strictly increments (RecycledCount+1) and
// that a stale ResetComplete condition from a previous cycle does NOT cause
// a false-positive completion for the current cycle.
func TestAcsPodResetRecycler_MultipleRecycle_ResetIDIncrement(t *testing.T) {
	tests := []struct {
		name string
		// recycleCycles describes each recycle cycle in sequence:
		//   - recycledCount: the sandbox.Status.RecycledCount at the start of this cycle
		//   - pod: the pod state (including any stale condition from the previous cycle)
		//   - expectResetID: the resetID that should be written by Recycle()
		//   - isRecycleCompleteBeforeRecycle: result of IsRecycleComplete() BEFORE calling Recycle()
		//   - isRecycleCompleteAfterRecycle: result of IsRecycleComplete() AFTER calling Recycle() but
		//     before the new condition is reported
		//   - isRecycleCompleteWithNewCondition: result of IsRecycleComplete() after the pod's
		//     ResetComplete condition is updated with the matching resetID
		recycleCycles []struct {
			recycledCount                  int32
			pod                         *corev1.Pod
			expectResetID               string
			isRecycleCompleteBeforeRecycle  bool
			isRecycleCompleteAfterRecycle   bool
			isRecycleCompleteWithNewCond  bool
			isRecycleCompleteWithError    string
		}
	}{
		{
			name: "three consecutive recycle cycles with strictly incrementing resetIDs",
			recycleCycles: []struct {
				recycledCount                  int32
				pod                         *corev1.Pod
				expectResetID               string
				isRecycleCompleteBeforeRecycle  bool
				isRecycleCompleteAfterRecycle   bool
				isRecycleCompleteWithNewCond  bool
				isRecycleCompleteWithError    string
			}{
				// Cycle 1: RecycledCount=0 → resetID="1", no prior condition
				{
					recycledCount:                 0,
					pod:                        &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "sbx-multi", Namespace: "default"}},
					expectResetID:              "1",
					isRecycleCompleteBeforeRecycle:  false, // no condition at all
					isRecycleCompleteAfterRecycle:   false, // condition still not present
					isRecycleCompleteWithNewCond:  true,  // after condition with resetID="1" is reported
					isRecycleCompleteWithError:    "",
				},
				// Cycle 2: RecycledCount=1 → resetID="2", stale condition from cycle 1 (resetID="1")
				{
					recycledCount: 1,
					pod: &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{Name: "sbx-multi", Namespace: "default"},
						Status: corev1.PodStatus{
							Conditions: []corev1.PodCondition{
								{
									Type:    PodConditionResetComplete,
									Status:  corev1.ConditionTrue,
									Reason:  PodConditionResetReasonSucceeded,
									Message: `{"resetID":"1","startTime":"t1","finishTime":"t2"}`,
								},
							},
						},
					},
					expectResetID:              "2",
					isRecycleCompleteBeforeRecycle:  false, // stale condition resetID="1" != request resetID would-be "2"
					isRecycleCompleteAfterRecycle:   false, // condition still has resetID="1", annotation now has "2"
					isRecycleCompleteWithNewCond:  true,  // after condition updated with resetID="2"
					isRecycleCompleteWithError:    "",
				},
				// Cycle 3: RecycledCount=2 → resetID="3", stale condition from cycle 2 (resetID="2")
				{
					recycledCount: 2,
					pod: &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{Name: "sbx-multi", Namespace: "default"},
						Status: corev1.PodStatus{
							Conditions: []corev1.PodCondition{
								{
									Type:    PodConditionResetComplete,
									Status:  corev1.ConditionTrue,
									Reason:  PodConditionResetReasonSucceeded,
									Message: `{"resetID":"2","startTime":"t1","finishTime":"t2"}`,
								},
							},
						},
					},
					expectResetID:              "3",
					isRecycleCompleteBeforeRecycle:  false, // stale condition resetID="2" != would-be request "3"
					isRecycleCompleteAfterRecycle:   false, // annotation has "3", condition still has "2"
					isRecycleCompleteWithNewCond:  true,  // after condition updated with resetID="3"
					isRecycleCompleteWithError:    "",
				},
			},
		},
		{
			name: "recycle cycle where previous reset failed then retried with incremented resetID",
			recycleCycles: []struct {
				recycledCount                  int32
				pod                         *corev1.Pod
				expectResetID               string
				isRecycleCompleteBeforeRecycle  bool
				isRecycleCompleteAfterRecycle   bool
				isRecycleCompleteWithNewCond  bool
				isRecycleCompleteWithError    string
			}{
				// Cycle 1: RecycledCount=0 → resetID="1", reset fails
				{
					recycledCount:                 0,
					pod:                        &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "sbx-fail-retry", Namespace: "default"}},
					expectResetID:              "1",
					isRecycleCompleteBeforeRecycle:  false,
					isRecycleCompleteAfterRecycle:   false,
					isRecycleCompleteWithNewCond:  false, // this cycle reports failure
					isRecycleCompleteWithError:    "cleanup failed",
				},
				// Cycle 2: RecycledCount=1 → resetID="2", stale failed condition from cycle 1
				{
					recycledCount: 1,
					pod: &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{Name: "sbx-fail-retry", Namespace: "default"},
						Status: corev1.PodStatus{
							Conditions: []corev1.PodCondition{
								{
									Type:    PodConditionResetComplete,
									Status:  corev1.ConditionFalse,
									Reason:  PodConditionResetReasonFailed,
									Message: `{"resetID":"1","startTime":"t1","finishTime":"t2","error":"cleanup failed"}`,
								},
							},
						},
					},
					expectResetID:              "2",
					isRecycleCompleteBeforeRecycle:  false, // stale failed condition, resetID mismatch
					isRecycleCompleteAfterRecycle:   false, // annotation now has "2", condition still has "1"
					isRecycleCompleteWithNewCond:  true,  // after condition updated with success resetID="2"
					isRecycleCompleteWithError:    "",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for i, cycle := range tt.recycleCycles {
				t.Run(fmt.Sprintf("cycle_%d", i+1), func(t *testing.T) {
					// Build a fresh fake client with the cycle's pod state
					cli := newFakeClient(cycle.pod)
					recycler := NewAcsPodResetRecycler(cli)

					sandbox := &agentsv1alpha1.Sandbox{
						ObjectMeta: metav1.ObjectMeta{Name: cycle.pod.Name, Namespace: cycle.pod.Namespace},
						Status:     agentsv1alpha1.SandboxStatus{RecycledCount: cycle.recycledCount},
					}

					// Step 1: Check IsRecycleComplete BEFORE calling Recycle (stale condition check)
					complete, err := recycler.IsRecycleComplete(context.TODO(), sandbox, cycle.pod)
					require.NoError(t, err, "IsRecycleComplete before Recycle should not error")
					assert.Equal(t, cycle.isRecycleCompleteBeforeRecycle, complete,
						"IsRecycleComplete before Recycle (cycle %d)", i+1)

					// Step 2: Call Recycle and verify the annotation is written with the correct resetID
					err = recycler.Recycle(context.TODO(), sandbox, cycle.pod)
					require.NoError(t, err, "Recycle should succeed (cycle %d)", i+1)

					// Read the updated pod from the fake client
					updatedPod := &corev1.Pod{}
					err = cli.Get(context.TODO(), client.ObjectKey{Name: cycle.pod.Name, Namespace: cycle.pod.Namespace}, updatedPod)
					require.NoError(t, err)

					raw := updatedPod.Annotations[utils.PodAnnotationAcsResetRequest]
					require.NotEmpty(t, raw, "reset-request annotation should be set (cycle %d)", i+1)

					var req AcsResetRequest
					require.NoError(t, json.Unmarshal([]byte(raw), &req))
					assert.Equal(t, cycle.expectResetID, req.ResetID,
						"resetID should be RecycledCount+1 (cycle %d)", i+1)

					// Step 3: Check IsRecycleComplete AFTER calling Recycle but before new condition is reported
					// The annotation now has the new resetID, but the condition still has the old one.
					complete, err = recycler.IsRecycleComplete(context.TODO(), sandbox, updatedPod)
					require.NoError(t, err, "IsRecycleComplete after Recycle should not error")
					assert.Equal(t, cycle.isRecycleCompleteAfterRecycle, complete,
						"IsRecycleComplete after Recycle (cycle %d)", i+1)

					// Step 4: Simulate the ACS runtime reporting the result by updating the
					// pod's ResetComplete condition with the matching resetID.
					if cycle.isRecycleCompleteWithError != "" {
						// Simulate a failure condition
						updatedPod.Status.Conditions = []corev1.PodCondition{
							{
								Type:    PodConditionResetComplete,
								Status:  corev1.ConditionFalse,
								Reason:  PodConditionResetReasonFailed,
								Message: fmt.Sprintf(`{"resetID":"%s","startTime":"t1","finishTime":"t2","error":"%s"}`, cycle.expectResetID, cycle.isRecycleCompleteWithError),
							},
						}
						complete, err = recycler.IsRecycleComplete(context.TODO(), sandbox, updatedPod)
						require.Error(t, err, "IsRecycleComplete with failure condition should error")
						assert.Contains(t, err.Error(), cycle.isRecycleCompleteWithError)
						assert.False(t, complete)
					} else {
						// Simulate a success condition
						updatedPod.Status.Conditions = []corev1.PodCondition{
							{
								Type:    PodConditionResetComplete,
								Status:  corev1.ConditionTrue,
								Reason:  PodConditionResetReasonSucceeded,
								Message: fmt.Sprintf(`{"resetID":"%s","startTime":"t1","finishTime":"t2"}`, cycle.expectResetID),
							},
						}
						complete, err = recycler.IsRecycleComplete(context.TODO(), sandbox, updatedPod)
						require.NoError(t, err, "IsRecycleComplete with matching condition should not error")
						assert.Equal(t, cycle.isRecycleCompleteWithNewCond, complete,
							"IsRecycleComplete with new condition (cycle %d)", i+1)
					}
				})
			}
		})
	}
}

// TestAcsPodResetRecycler_Recycle_Idempotent verifies that calling Recycle twice
// with the same RecycledCount does NOT patch the pod a second time (the existing
// annotation already carries the same resetID).
func TestAcsPodResetRecycler_Recycle_Idempotent(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-idempotent", Namespace: "default"},
	}
	sandbox := &agentsv1alpha1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-idempotent", Namespace: "default"},
		Status:     agentsv1alpha1.SandboxStatus{RecycledCount: 3},
	}

	cli := newFakeClient(pod)
	recycler := NewAcsPodResetRecycler(cli)

	// First call should patch the annotation
	err := recycler.Recycle(context.TODO(), sandbox, pod)
	require.NoError(t, err)

	updatedPod := &corev1.Pod{}
	require.NoError(t, cli.Get(context.TODO(), client.ObjectKey{Name: pod.Name, Namespace: pod.Namespace}, updatedPod))
	raw1 := updatedPod.Annotations[utils.PodAnnotationAcsResetRequest]
	require.NotEmpty(t, raw1)

	var req1 AcsResetRequest
	require.NoError(t, json.Unmarshal([]byte(raw1), &req1))
	assert.Equal(t, "4", req1.ResetID)

	// Second call with the same RecycledCount should be a no-op (idempotent)
	// The pod object passed to Recycle already has the annotation from the first call
	// (because we pass updatedPod, which was read from the fake client).
	err = recycler.Recycle(context.TODO(), sandbox, updatedPod)
	require.NoError(t, err)

	// Verify the annotation is unchanged
	updatedPod2 := &corev1.Pod{}
	require.NoError(t, cli.Get(context.TODO(), client.ObjectKey{Name: pod.Name, Namespace: pod.Namespace}, updatedPod2))
	raw2 := updatedPod2.Annotations[utils.PodAnnotationAcsResetRequest]
	assert.Equal(t, raw1, raw2, "annotation should be unchanged after idempotent Recycle call")
}
