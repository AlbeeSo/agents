package sidecarutils

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openkruise/agents/pkg/utils"
)

func TestGenerateDefaultCSISidecar(t *testing.T) {
	tests := []struct {
		name                  string
		csiSidecarImage       string
		regionID              string
		expectedName          string
		expectedImage         string
		expectedArgs          []string
		expectedEnvCount      int
		expectedVolumeMounts  int
		expectedCPULimit      string
		expectedMemoryLimit   string
		expectedCPURequest    string
		expectedMemoryRequest string
	}{
		{
			name:            "default csi sidecar with region",
			csiSidecarImage: "csi-plugin:v1.35.1",
			regionID:        "cn-hangzhou",
			expectedName:    "csi-sidecar",
			expectedImage:   "csi-plugin:v1.35.1",
			expectedArgs: []string{
				"--endpoint=unix://var/run/csi/sockets/driverplugin.csi.alibabacloud.com-replace/csi.sock",
				"--driver=nas,oss",
				"--v=1",
				"--run-controller-service=false",
				"--run-node-service=true",
				"--feature-gates=AlinasMountProxy=true",
			},
			expectedEnvCount:      6,
			expectedVolumeMounts:  7,
			expectedCPULimit:      "500m",
			expectedMemoryLimit:   "1Gi",
			expectedCPURequest:    "100m",
			expectedMemoryRequest: "128Mi",
		},
		{
			name:            "default csi sidecar with empty region",
			csiSidecarImage: "csi-plugin:v1.35.1",
			regionID:        "",
			expectedName:    "csi-sidecar",
			expectedImage:   "csi-plugin:v1.35.1",
			expectedArgs: []string{
				"--endpoint=unix://var/run/csi/sockets/driverplugin.csi.alibabacloud.com-replace/csi.sock",
				"--driver=nas,oss",
				"--v=1",
				"--run-controller-service=false",
				"--run-node-service=true",
				"--feature-gates=AlinasMountProxy=true",
			},
			expectedEnvCount:      6,
			expectedVolumeMounts:  7,
			expectedCPULimit:      "500m",
			expectedMemoryLimit:   "1Gi",
			expectedCPURequest:    "100m",
			expectedMemoryRequest: "128Mi",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			container := generateDefaultCSISidecar(tt.csiSidecarImage, tt.regionID)

			if container.Name != tt.expectedName {
				t.Errorf("expected name %q, got %q", tt.expectedName, container.Name)
			}

			if container.Image != tt.expectedImage {
				t.Errorf("expected image %q, got %q", tt.expectedImage, container.Image)
			}

			if container.ImagePullPolicy != corev1.PullIfNotPresent {
				t.Errorf("expected image pull policy %v, got %v", corev1.PullIfNotPresent, container.ImagePullPolicy)
			}

			if len(container.Args) != len(tt.expectedArgs) {
				t.Errorf("expected %d args, got %d", len(tt.expectedArgs), len(container.Args))
			}

			if len(container.Env) != tt.expectedEnvCount {
				t.Errorf("expected %d env vars, got %d", tt.expectedEnvCount, len(container.Env))
			}

			if len(container.VolumeMounts) != tt.expectedVolumeMounts {
				t.Errorf("expected %d volume mounts, got %d", tt.expectedVolumeMounts, len(container.VolumeMounts))
			}

			if tt.expectedCPULimit != "" {
				cpuLimit := container.Resources.Limits[corev1.ResourceCPU]
				if cpuLimit.String() != tt.expectedCPULimit {
					t.Errorf("expected CPU limit %q, got %q", tt.expectedCPULimit, cpuLimit.String())
				}
			}

			if tt.expectedMemoryLimit != "" {
				memoryLimit := container.Resources.Limits[corev1.ResourceMemory]
				if memoryLimit.String() != tt.expectedMemoryLimit {
					t.Errorf("expected memory limit %q, got %q", tt.expectedMemoryLimit, memoryLimit.String())
				}
			}

			if tt.expectedCPURequest != "" {
				cpuRequest := container.Resources.Requests[corev1.ResourceCPU]
				if cpuRequest.String() != tt.expectedCPURequest {
					t.Errorf("expected CPU request %q, got %q", tt.expectedCPURequest, cpuRequest.String())
				}
			}

			if tt.expectedMemoryRequest != "" {
				memoryRequest := container.Resources.Requests[corev1.ResourceMemory]
				if memoryRequest.String() != tt.expectedMemoryRequest {
					t.Errorf("expected memory request %q, got %q", tt.expectedMemoryRequest, memoryRequest.String())
				}
			}

			if container.SecurityContext == nil {
				t.Error("expected security context to be set")
			} else if container.SecurityContext.Privileged == nil {
				t.Error("expected privileged to be set")
			} else if !*container.SecurityContext.Privileged {
				t.Error("expected container to be privileged")
			}
		})
	}
}

func TestGenerateDefaultCSIAgentSidecar(t *testing.T) {
	tests := []struct {
		name                 string
		csiAgentSidecarImage string
		expectedName         string
		expectedImage        string
		expectedArgs         []string
		expectedEnvCount     int
		expectedVolumeMounts int
	}{
		{
			name:                 "default csi agent sidecar",
			csiAgentSidecarImage: "csi-agent:v1.35.2",
			expectedName:         "csi-agent-sidecar",
			expectedImage:        "csi-agent:v1.35.2",
			expectedArgs: []string{
				"--socket=/run/cnfs/alinas-mounter.sock",
				"--v=4",
			},
			expectedEnvCount:     1,
			expectedVolumeMounts: 6, // mount-root, cgroup-net-cls, csi-agent-config(x2), run-cnfs, nas-subpath-dir
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			container := generateDefaultCSIAgentSidecar(tt.csiAgentSidecarImage)

			if container.Name != tt.expectedName {
				t.Errorf("expected name %q, got %q", tt.expectedName, container.Name)
			}

			if container.Image != tt.expectedImage {
				t.Errorf("expected image %q, got %q", tt.expectedImage, container.Image)
			}

			if container.ImagePullPolicy != corev1.PullIfNotPresent {
				t.Errorf("expected image pull policy %v, got %v", corev1.PullIfNotPresent, container.ImagePullPolicy)
			}

			if len(container.Args) != len(tt.expectedArgs) {
				t.Errorf("expected %d args, got %d", len(tt.expectedArgs), len(container.Args))
			}

			if len(container.Env) != tt.expectedEnvCount {
				t.Errorf("expected %d env vars, got %d", tt.expectedEnvCount, len(container.Env))
			}

			if len(container.VolumeMounts) != tt.expectedVolumeMounts {
				t.Errorf("expected %d volume mounts, got %d", tt.expectedVolumeMounts, len(container.VolumeMounts))
			}

			if container.SecurityContext == nil {
				t.Error("expected security context to be set")
			} else if container.SecurityContext.Privileged == nil {
				t.Error("expected privileged to be set")
			} else if !*container.SecurityContext.Privileged {
				t.Error("expected container to be privileged")
			}

			cpuLimit := container.Resources.Limits[corev1.ResourceCPU]
			if cpuLimit.String() != "500m" {
				t.Errorf("expected CPU limit 500m, got %q", cpuLimit.String())
			}

			memoryLimit := container.Resources.Limits[corev1.ResourceMemory]
			if memoryLimit.String() != "1Gi" {
				t.Errorf("expected memory limit 1Gi, got %q", memoryLimit.String())
			}
		})
	}
}

func TestGenerateDefaultVolumes(t *testing.T) {
	volumes := generateDefaultVolumes()

	expectedVolumes := map[string]bool{
		"fuse-device":       false,
		"cgroup-net-cls":    false,
		"mount-root":        false,
		"nas-plugin-dir":    false,
		"oss-plugin-dir":    false,
		"run-cnfs":          false,
		"efc-metrics-dir":   false,
		"ossfs-metrics-dir": false,
		"csi-agent-config":  false,
		"nas-subpath-dir":   false,
	}

	if len(volumes) != len(expectedVolumes) {
		t.Errorf("expected %d volumes, got %d", len(expectedVolumes), len(volumes))
	}

	for _, volume := range volumes {
		if _, exists := expectedVolumes[volume.Name]; !exists {
			t.Errorf("unexpected volume %q", volume.Name)
		} else {
			expectedVolumes[volume.Name] = true
		}

		if volume.VolumeSource.EmptyDir == nil && volume.VolumeSource.HostPath == nil {
			t.Errorf("volume %q should have either EmptyDir or HostPath", volume.Name)
		}
	}

	for name, found := range expectedVolumes {
		if !found {
			t.Errorf("missing expected volume %q", name)
		}
	}

	fuseDeviceFound := false
	for _, volume := range volumes {
		if volume.Name == "fuse-device" {
			fuseDeviceFound = true
			if volume.VolumeSource.HostPath == nil {
				t.Error("fuse-device should be a HostPath volume")
			} else {
				if volume.VolumeSource.HostPath.Path != "/dev/fuse" {
					t.Errorf("expected fuse-device path /dev/fuse, got %q", volume.VolumeSource.HostPath.Path)
				}
				if volume.VolumeSource.HostPath.Type == nil || *volume.VolumeSource.HostPath.Type != corev1.HostPathCharDev {
					t.Error("expected fuse-device type to be CharDevice")
				}
			}
		}
	}

	if !fuseDeviceFound {
		t.Error("fuse-device volume not found")
	}
}

func TestGenerateDefaultCSISidecarContainerConfig(t *testing.T) {
	csiSidecarImage := "csi-plugin:v1.35.1"
	csiAgentSidecarImage := "csi-agent:v1.35.2"
	regionID := "cn-hangzhou"

	config := generateDefaultCSISidecarContainerConfig(csiSidecarImage, csiAgentSidecarImage, regionID)

	if len(config.Sidecars) != 2 {
		t.Errorf("expected 2 sidecars, got %d", len(config.Sidecars))
	}

	if len(config.Sidecars) > 0 {
		if config.Sidecars[0].Name != "csi-sidecar" {
			t.Errorf("expected first sidecar name csi-sidecar, got %q", config.Sidecars[0].Name)
		}
		if config.Sidecars[0].Image != csiSidecarImage {
			t.Errorf("expected first sidecar image %q, got %q", csiSidecarImage, config.Sidecars[0].Image)
		}
	}

	if len(config.Sidecars) > 1 {
		if config.Sidecars[1].Name != "csi-agent-sidecar" {
			t.Errorf("expected second sidecar name csi-agent-sidecar, got %q", config.Sidecars[1].Name)
		}
		if config.Sidecars[1].Image != csiAgentSidecarImage {
			t.Errorf("expected second sidecar image %q, got %q", csiAgentSidecarImage, config.Sidecars[1].Image)
		}
	}

	if len(config.Volumes) == 0 {
		t.Error("expected volumes to be set")
	}

	if len(config.MainContainer.VolumeMounts) == 0 {
		t.Error("expected main container volume mounts to be set")
	}

	expectedVolumeMounts := []string{"mount-root", "nas-plugin-dir", "oss-plugin-dir"}
	for _, expectedMount := range expectedVolumeMounts {
		found := false
		for _, mount := range config.MainContainer.VolumeMounts {
			if mount.Name == expectedMount {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("expected volume mount %q not found", expectedMount)
		}
	}
}

func TestGenerateDefaultAgentRuntimeSidecarConfig(t *testing.T) {
	runtimeImage := "agent-runtime:v0.0.5"

	config := generateDefaultAgentRuntimeSidecarConfig(runtimeImage)

	if len(config.Sidecars) != 1 {
		t.Errorf("expected 1 sidecar, got %d", len(config.Sidecars))
	}

	if len(config.Sidecars) > 0 {
		if config.Sidecars[0].Name != "init" {
			t.Errorf("expected sidecar name init, got %q", config.Sidecars[0].Name)
		}
		if config.Sidecars[0].Image != runtimeImage {
			t.Errorf("expected sidecar image %q, got %q", runtimeImage, config.Sidecars[0].Image)
		}
	}

	if len(config.Volumes) == 0 {
		t.Error("expected volumes to be set")
	}

	if config.MainContainer.Lifecycle == nil {
		t.Error("expected lifecycle to be set")
	} else if config.MainContainer.Lifecycle.PostStart == nil {
		t.Error("expected PostStart to be set")
	} else if config.MainContainer.Lifecycle.PostStart.Exec == nil {
		t.Error("expected Exec to be set")
	} else if len(config.MainContainer.Lifecycle.PostStart.Exec.Command) == 0 {
		t.Error("expected PostStart command to be set")
	}

	if len(config.MainContainer.Env) == 0 {
		t.Error("expected env vars to be set")
	}

	expectedEnvs := []string{"ENVD_DIR", "GODEBUG", "POD_UID"}
	for _, expectedEnv := range expectedEnvs {
		found := false
		for _, env := range config.MainContainer.Env {
			if env.Name == expectedEnv {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("expected env %q not found", expectedEnv)
		}
	}

	if len(config.MainContainer.VolumeMounts) == 0 {
		t.Error("expected volume mounts to be set")
	}
}

func TestGenerateDefaultAgentRuntimeSidecar(t *testing.T) {
	runtimeImage := "agent-runtime:v0.0.5"

	container := generateDefaultAgentRuntimeSidecar(runtimeImage)

	if container.Name != "init" {
		t.Errorf("expected name init, got %q", container.Name)
	}

	if container.Image != runtimeImage {
		t.Errorf("expected image %q, got %q", runtimeImage, container.Image)
	}

	if container.ImagePullPolicy != corev1.PullIfNotPresent {
		t.Errorf("expected image pull policy %v, got %v", corev1.PullIfNotPresent, container.ImagePullPolicy)
	}

	if len(container.Command) == 0 {
		t.Error("expected command to be set")
	}

	if len(container.Env) == 0 {
		t.Error("expected env vars to be set")
	}

	expectedEnvs := []string{"ENVD_DIR", "__IGNORE_RESOURCE__"}
	for _, expectedEnv := range expectedEnvs {
		found := false
		for _, env := range container.Env {
			if env.Name == expectedEnv {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("expected env %q not found", expectedEnv)
		}
	}

	if container.RestartPolicy == nil {
		t.Error("expected restart policy to be set")
	} else if *container.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Errorf("expected restart policy Always, got %v", *container.RestartPolicy)
	}

	if len(container.VolumeMounts) == 0 {
		t.Error("expected volume mounts to be set")
	}
}

// 这是是一个工具，用来生成需要注入的configmap的模版配置
/*
apiVersion: v1
data:
  agent-runtime-config: ''
  csi-config: ''
kind: ConfigMap
metadata:
  name: sandbox-injection-config
  namespace: sandbox-system
*/
func TestGenerateDefaultConfigMap(t *testing.T) {

	// 实际情况修改
	regionID := "cn-hangzhou"

	t.Log("auto generate default configmap")

	keyRuntimeConfig := generateDefaultAgentRuntimeSidecarConfig(DefaultRuntimeImage)
	keyCSIConfig := generateDefaultCSISidecarContainerConfig(DefaultCSISidecarImage, DefaultCSIAgentSidecarImage, regionID)

	config := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      utils.DefaultSandboxDeployNamespace,
			Namespace: SandboxInjectionConfigName,
		},
		Data: map[string]string{
			KEY_RUNTIME_INJECTION_CONFIG: utils.DumpJson(keyRuntimeConfig),
			KEY_CSI_INJECTION_CONFIG:     utils.DumpJson(keyCSIConfig),
		},
	}
	t.Logf("%v", utils.DumpJson(config))
}
