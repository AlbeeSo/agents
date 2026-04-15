package sidecarutils

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
)

// mockCacheProvider implements infra.CacheProvider for testing
type mockCacheProvider struct {
	configMap *corev1.ConfigMap
	err       error
}

func (m *mockCacheProvider) GetPersistentVolume(name string) (*corev1.PersistentVolume, error) {
	return nil, nil
}

func (m *mockCacheProvider) GetSecret(namespace, name string) (*corev1.Secret, error) {
	return nil, nil
}

func (m *mockCacheProvider) GetConfigmap(namespace, name string) (*corev1.ConfigMap, error) {
	return m.configMap, m.err
}

func (m *mockCacheProvider) GetClaimedSandbox(sandboxID string) (*agentsv1alpha1.Sandbox, error) {
	return nil, nil
}

func (m *mockCacheProvider) ListSandboxWithUser(user string) ([]*agentsv1alpha1.Sandbox, error) {
	return nil, nil
}

func (m *mockCacheProvider) ListSandboxesInPool(pool string) ([]*agentsv1alpha1.Sandbox, error) {
	return nil, nil
}

func (m *mockCacheProvider) GetCheckpoint(checkpointID string) (*agentsv1alpha1.Checkpoint, error) {
	return nil, nil
}

func (m *mockCacheProvider) GetSandboxSet(name string) (*agentsv1alpha1.SandboxSet, error) {
	return nil, nil
}

func (m *mockCacheProvider) ListSandboxSets(namespace string) ([]*agentsv1alpha1.SandboxSet, error) {
	return nil, nil
}

func TestInjectPodTemplateCSIAndRuntimeUsingCache(t *testing.T) {
	tests := []struct {
		name                   string
		sandbox                *agentsv1alpha1.Sandbox
		podSpecTemplate        *corev1.PodSpec
		cacheConfigMap         *corev1.ConfigMap
		cacheError             error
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap:       nil,
			expectError:          false,
			expectInitContainers: 0,
			expectContainers:     1,
		},
		{
			name: "configmap not found in cache - no injection",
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap:       nil, // configmap not found
			expectError:          false,
			expectInitContainers: 0, // no injection
			expectContainers:     1, // only main container
		},
		{
			name: "cache returns error",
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap:       nil,
			cacheError:           errors.New("cache connection failed"),
			expectError:          true,
			errorContains:        "cache connection failed",
			expectInitContainers: 0,
			expectContainers:     1,
		},
		{
			name: "configmap exists with empty data - no injection",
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap: &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SandboxInjectionConfigName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string]string{}, // empty data
			},
			expectError:          false,
			expectInitContainers: 0, // no config means no sidecars added
			expectContainers:     1,
		},
		{
			name: "runtime injection from cache",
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap: &corev1.ConfigMap{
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
			name: "csi injection from cache",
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap: &corev1.ConfigMap{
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
			name: "both runtime and csi injection from cache",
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
			podSpecTemplate: &corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap: &corev1.ConfigMap{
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
			podSpecTemplate: &corev1.PodSpec{
				InitContainers: []corev1.Container{
					{Name: "runtime-sidecar", Image: "existing:v1"}, // already exists
				},
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap: &corev1.ConfigMap{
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
			podSpecTemplate: &corev1.PodSpec{
				InitContainers: []corev1.Container{
					{Name: "csi-sidecar", Image: "existing:v1"}, // already exists in InitContainers
				},
				Containers: []corev1.Container{
					{Name: "main", Image: "nginx"},
				},
			},
			cacheConfigMap: &corev1.ConfigMap{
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

			// Create mock cache provider
			mockCache := &mockCacheProvider{
				configMap: tt.cacheConfigMap,
				err:       tt.cacheError,
			}

			// Call the function
			err := InjectPodTemplateCSIAndRuntimeUsingCache(ctx, tt.sandbox, tt.podSpecTemplate, mockCache)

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
			if len(tt.podSpecTemplate.InitContainers) != tt.expectInitContainers {
				t.Errorf("expected %d InitContainers, got %d", tt.expectInitContainers, len(tt.podSpecTemplate.InitContainers))
			}

			// Verify Containers count
			if len(tt.podSpecTemplate.Containers) != tt.expectContainers {
				t.Errorf("expected %d Containers, got %d", tt.expectContainers, len(tt.podSpecTemplate.Containers))
			}

			// Verify main container
			for _, container := range tt.podSpecTemplate.Containers {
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
