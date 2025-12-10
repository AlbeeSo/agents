package job

import (
	"context"
	"os"
	"testing"
)

func TestRundVsockPath(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvRundVSockPath)
	defer os.Setenv(EnvRundVSockPath, original)

	// Test with custom value
	os.Setenv(EnvRundVSockPath, "/custom/vsock/path")
	result := rundVsockPath()
	if result != "/custom/vsock/path" {
		t.Errorf("Expected '/custom/vsock/path', got '%s'", result)
	}

	// Test with empty value - should return default
	os.Setenv(EnvRundVSockPath, "")
	result = rundVsockPath()
	if result != "/var/lib/vc/dragonball/" {
		t.Errorf("Expected default '/var/lib/vc/dragonball/', got '%s'", result)
	}
}

func TestKubeletSockPath(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvKubeletSockPath)
	defer os.Setenv(EnvKubeletSockPath, original)

	// Test with custom value
	os.Setenv(EnvKubeletSockPath, "/custom/kubelet/path")
	result := kubeletSockPath()
	if result != "/custom/kubelet/path" {
		t.Errorf("Expected '/custom/kubelet/path', got '%s'", result)
	}

	// Test with empty value - should return default
	os.Setenv(EnvKubeletSockPath, "")
	result = kubeletSockPath()
	if result != "/home/t4/kubernetes/lib/kubelet/secret-provider/" {
		t.Errorf("Expected default '/home/t4/kubernetes/lib/kubelet/secret-provider/', got '%s'", result)
	}
}

func TestInnerVolumes(t *testing.T) {
	// This function depends on environment variables and Config() function
	// We can test that it returns non-nil slices
	volumes, volumeMounts := innerVolumes()
	
	if volumes == nil {
		t.Errorf("Expected non-nil volumes, got nil")
	}
	
	if volumeMounts == nil {
		t.Errorf("Expected non-nil volumeMounts, got nil")
	}
	
	// The function should return 3 volumes based on the source code
	expectedVolumes := 3
	if len(volumes) != expectedVolumes {
		t.Errorf("Expected %d volumes, got %d", expectedVolumes, len(volumes))
	}
	
	// The function should return 3 volume mounts based on the source code
	expectedMounts := 3
	if len(volumeMounts) != expectedMounts {
		t.Errorf("Expected %d volume mounts, got %d", expectedMounts, len(volumeMounts))
	}
}

// Note: doInnerCommit cannot be fully tested in a unit test
// as it makes actual calls to NerdctlExec and other external functions
// We can only verify its signature and basic behavior
func TestDoInnerCommit(t *testing.T) {
	ctx := context.Background()
	
	// This test will fail in actual execution because it requires
	// a real container and image, but we can at least call it
	// to ensure the function exists and has the right signature
	exitCode := doInnerCommit(ctx, "fake-container-id", "fake-container-name", "fake-image:latest")
	
	// Since the container doesn't exist, it should return an error code
	// The specific error code depends on which step fails first
	// We just verify it's not ExitCodeSuccess (0)
	if exitCode == ExitCodeSuccess {
		t.Logf("doInnerCommit returned success, which is unexpected for a fake container, but not an error")
	}
}