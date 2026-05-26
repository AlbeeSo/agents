package sidecarutils

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	trafficproxy "github.com/openkruise/agents/pkg/utils/sidecarutils/traffic-proxy"
)

func TestInjectSandboxRuntimesUsingCache(t *testing.T) {
	tests := []struct {
		name                   string
		sandbox                *agentsv1alpha1.Sandbox
		pod                    *corev1.Pod
		configMap              *corev1.ConfigMap
		expectError            bool
		errorContains          string
		expectInitContainers   int
		expectContainers       int
		expectMainEnvCount     int
		expectMainVolumeMounts int
	}{
		{
			name: "no injection needed - no annotations",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap:            nil,
			expectError:          false,
			expectInitContainers: 0,
			expectContainers:     1,
		},
		{
			name: "configmap not found - no injection",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
						{Name: agentsv1alpha1.RuntimeConfigForInjectCsiMount},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap:            nil, // configmap not found
			expectError:          false,
			expectInitContainers: 0, // no injection
			expectContainers:     1, // only main container
		},
		{
			name: "client get returns non-notfound error",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap:            nil,
			expectError:          false, // NotFound error returns nil
			expectInitContainers: 0,
			expectContainers:     1,
		},
		{
			name: "configmap exists with empty data - returns error",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{}, // empty data
			},
			// runtime declared in spec but operator did not provide a template:
			// treated as misconfiguration and surfaced as an error.
			expectError:   true,
			errorContains: "injection template agent-runtime not found",
		},
		{
			name: "runtime injection from configmap",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{
					KEY_RUNTIME_INJECTION_CONFIG: `{
						"mainContainer": {
							"name": "",
							"env": [{"name": "RUNTIME_ENV", "value": "test"}],
							"volumeMounts": []
						},
						"csiSidecar": [{"name": "runtime-sidecar", "image": "runtime:v1"}],
						"volume": []
					}`,
				},
			},
			expectError:          false,
			expectInitContainers: 1, // runtime-sidecar
			expectContainers:     1,
			expectMainEnvCount:   1,
		},
		{
			name: "csi injection from configmap",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectCsiMount},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{
					KEY_CSI_INJECTION_CONFIG: `{
						"mainContainer": {
							"name": "",
							"volumeMounts": [{"name": "csi-vol", "mountPath": "/csi"}]
						},
						"csiSidecar": [{"name": "csi-sidecar", "image": "csi:v1"}],
						"volume": [{"name": "csi-vol", "emptyDir": {}}]
					}`,
				},
			},
			expectError:            false,
			expectInitContainers:   1, // csi-sidecar injected to InitContainers
			expectContainers:       1, // only main container
			expectMainVolumeMounts: 1,
		},
		{
			name: "both runtime and csi injection from configmap",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
						{Name: agentsv1alpha1.RuntimeConfigForInjectCsiMount},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{
					KEY_RUNTIME_INJECTION_CONFIG: `{
						"mainContainer": {
							"name": "",
							"env": [{"name": "RUNTIME", "value": "enabled"}],
							"volumeMounts": []
						},
						"csiSidecar": [{"name": "runtime-sidecar", "image": "runtime:v1"}],
						"volume": []
					}`,
					KEY_CSI_INJECTION_CONFIG: `{
						"mainContainer": {
							"name": "",
							"volumeMounts": [{"name": "csi-vol", "mountPath": "/csi"}]
						},
						"csiSidecar": [{"name": "csi-sidecar", "image": "csi:v1"}],
						"volume": [{"name": "csi-vol", "emptyDir": {}}]
					}`,
				},
			},
			expectError:            false,
			expectInitContainers:   2, // runtime-sidecar + csi-sidecar both in InitContainers
			expectContainers:       1, // only main container
			expectMainEnvCount:     1,
			expectMainVolumeMounts: 1,
		},
		{
			name: "skip injection when container name conflicts - runtime",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{
					{Name: "runtime-sidecar", Image: "existing:v1"}, // already exists
				},
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{
					KEY_RUNTIME_INJECTION_CONFIG: `{
						"mainContainer": {
							"name": "",
							"env": [{"name": "RUNTIME_ENV", "value": "test"}],
							"volumeMounts": []
						},
						"csiSidecar": [{"name": "runtime-sidecar", "image": "runtime:v1"}],
						"volume": []
					}`,
				},
			},
			expectError:          false,
			expectInitContainers: 1, // existing one, no new injection
			expectContainers:     1,
			expectMainEnvCount:   0, // no env injection due to conflict
		},
		{
			name: "skip injection when container name conflicts - csi",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectCsiMount},
					},
				},
			},
			pod: &corev1.Pod{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{
					{Name: "csi-sidecar", Image: "existing:v1"}, // already exists in InitContainers
				},
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			}},
			configMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{
					KEY_CSI_INJECTION_CONFIG: `{
						"mainContainer": {
							"name": "",
							"volumeMounts": [{"name": "csi-vol", "mountPath": "/csi"}]
						},
						"csiSidecar": [{"name": "csi-sidecar", "image": "csi:v1"}],
						"volume": [{"name": "csi-vol", "emptyDir": {}}]
					}`,
				},
			},
			expectError:            false,
			expectInitContainers:   1, // existing one, no new injection
			expectContainers:       1, // only main
			expectMainVolumeMounts: 0, // no volumeMount injection due to conflict
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// Build scheme
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			_ = agentsv1alpha1.AddToScheme(scheme)

			// Build fake client with optional configmap
			var clientObjects []ctrlclient.Object
			if tt.configMap != nil {
				clientObjects = append(clientObjects, tt.configMap)
			}
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(clientObjects...).
				Build()

			// Call the function
			err := InjectSandboxRuntimesUsingCache(ctx, tt.sandbox, tt.pod, fakeClient)

			// Verify error
			if tt.expectError {
				if err == nil {
					t.Error("expected error, got nil")
				} else if tt.errorContains != "" && !strings.Contains(err.Error(), tt.errorContains) {
					t.Errorf("expected error to contain %q, got %q", tt.errorContains, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			// Verify InitContainers count
			if len(tt.pod.Spec.InitContainers) != tt.expectInitContainers {
				t.Errorf("expected %d InitContainers, got %d", tt.expectInitContainers, len(tt.pod.Spec.InitContainers))
			}

			// Verify Containers count
			if len(tt.pod.Spec.Containers) != tt.expectContainers {
				t.Errorf("expected %d Containers, got %d", tt.expectContainers, len(tt.pod.Spec.Containers))
			}

			// Verify main container
			for _, container := range tt.pod.Spec.Containers {
				if container.Name == "main" {
					if tt.expectMainEnvCount > 0 && len(container.Env) != tt.expectMainEnvCount {
						t.Errorf("expected %d env vars in main container, got %d", tt.expectMainEnvCount, len(container.Env))
					}
					if tt.expectMainVolumeMounts > 0 && len(container.VolumeMounts) != tt.expectMainVolumeMounts {
						t.Errorf("expected %d volume mounts in main container, got %d", tt.expectMainVolumeMounts, len(container.VolumeMounts))
					}
					break
				}
			}
		})
	}
}

func TestShouldInjectRuntimes(t *testing.T) {
	tests := []struct {
		name    string
		sandbox *agentsv1alpha1.Sandbox
		pod     *corev1.Pod
		expect  bool
	}{
		{
			name: "no runtimes and no annotation",
			sandbox: &agentsv1alpha1.Sandbox{
				Spec: agentsv1alpha1.SandboxSpec{},
			},
			pod:    &corev1.Pod{},
			expect: false,
		},
		{
			name: "has runtimes",
			sandbox: &agentsv1alpha1.Sandbox{
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
					},
				},
			},
			pod:    &corev1.Pod{},
			expect: true,
		},
		{
			name: "no runtimes but has traffic proxy annotation",
			sandbox: &agentsv1alpha1.Sandbox{
				Spec: agentsv1alpha1.SandboxSpec{},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						trafficproxy.AnnotationTrafficProxy: trafficproxy.ModeEnhancedTrafficPolicy,
					},
				},
			},
			expect: true,
		},
		{
			name: "no runtimes with unrelated annotation value",
			sandbox: &agentsv1alpha1.Sandbox{
				Spec: agentsv1alpha1.SandboxSpec{},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						trafficproxy.AnnotationTrafficProxy: "some-other-mode",
					},
				},
			},
			expect: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := shouldInjectRuntimes(tt.sandbox, tt.pod)
			if got != tt.expect {
				t.Errorf("shouldInjectRuntimes() = %v, want %v", got, tt.expect)
			}
		})
	}
}

func TestTrafficProxyAnnotationTriggersInjection(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name             string
		sandbox          *agentsv1alpha1.Sandbox
		pod              *corev1.Pod
		configData       map[string]string
		expectContainers int
		expectLabels     map[string]string
	}{
		{
			name: "annotation triggers traffic proxy injection without runtimes spec",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						trafficproxy.AnnotationTrafficProxy: trafficproxy.ModeEnhancedTrafficPolicy,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Image: "nginx"},
					},
				},
			},
			configData: map[string]string{
				KEY_TRAFFIC_PROXY_INJECTION_CONFIG: `{
					"mainContainer": {},
					"csiSidecar": [],
					"volume": [],
					"initContainers": [],
					"containers": [{"name": "traffic-proxy", "image": "proxy:v1"}],
					"labels": {"traffic-proxy": "enabled"},
					"annotations": {}
				}`,
			},
			expectContainers: 2,
			expectLabels:     map[string]string{"traffic-proxy": "enabled"},
		},
		{
			name: "annotation combined with explicit runtimes",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{
					Runtimes: []agentsv1alpha1.RuntimeConfig{
						{Name: agentsv1alpha1.RuntimeConfigForInjectAgentRuntime},
					},
				},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						trafficproxy.AnnotationTrafficProxy: trafficproxy.ModeEnhancedTrafficPolicy,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Image: "nginx"},
					},
				},
			},
			configData: map[string]string{
				KEY_RUNTIME_INJECTION_CONFIG: `{
					"mainContainer": {
						"name": "",
						"env": [{"name": "RUNTIME", "value": "enabled"}],
						"volumeMounts": []
					},
					"csiSidecar": [{"name": "runtime-sidecar", "image": "runtime:v1"}],
					"volume": []
				}`,
				KEY_TRAFFIC_PROXY_INJECTION_CONFIG: `{
					"mainContainer": {},
					"csiSidecar": [],
					"volume": [],
					"initContainers": [],
					"containers": [{"name": "traffic-proxy", "image": "proxy:v1"}],
					"labels": {},
					"annotations": {}
				}`,
			},
			expectContainers: 2, // main + traffic-proxy
		},
		{
			name: "no injection when annotation value does not match",
			sandbox: &agentsv1alpha1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-sandbox",
					Namespace: "default",
				},
				Spec: agentsv1alpha1.SandboxSpec{},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						trafficproxy.AnnotationTrafficProxy: "other-mode",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "main", Image: "nginx"},
					},
				},
			},
			configData:       nil,
			expectContainers: 1, // only main, no injection
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var objs []client.Object
			if tt.configData != nil {
				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      SandboxInjectionConfigName,
						Namespace: utils.DefaultSandboxDeployNamespace,
					},
					Data: tt.configData,
				}
				objs = append(objs, cm)
			}
			fakeClient := fake.NewClientBuilder().WithObjects(objs...).Build()

			err := InjectSandboxRuntimesUsingCache(ctx, tt.sandbox, tt.pod, fakeClient)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(tt.pod.Spec.Containers) != tt.expectContainers {
				t.Errorf("expected %d containers, got %d", tt.expectContainers, len(tt.pod.Spec.Containers))
			}

			for k, v := range tt.expectLabels {
				if tt.pod.Labels[k] != v {
					t.Errorf("expected label %s=%s, got %s", k, v, tt.pod.Labels[k])
				}
			}
		})
	}
}
