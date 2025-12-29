package job

import (
	"os"
	"testing"
)

func TestEnvConfig_ContainerID(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvContainerID)
	defer os.Setenv(EnvContainerID, original)

	// Test with value
	os.Setenv(EnvContainerID, "test-container-id")
	config := &EnvConfig{}
	if config.ContainerID() != "test-container-id" {
		t.Errorf("Expected 'test-container-id', got '%s'", config.ContainerID())
	}

	// Test with empty value
	os.Setenv(EnvContainerID, "")
	if config.ContainerID() != "" {
		t.Errorf("Expected empty string, got '%s'", config.ContainerID())
	}
}

func TestEnvConfig_ContainerName(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvContainerName)
	defer os.Setenv(EnvContainerName, original)

	// Test with value
	os.Setenv(EnvContainerName, "test-container-name")
	config := &EnvConfig{}
	if config.ContainerName() != "test-container-name" {
		t.Errorf("Expected 'test-container-name', got '%s'", config.ContainerName())
	}

	// Test with empty value
	os.Setenv(EnvContainerName, "")
	if config.ContainerName() != "" {
		t.Errorf("Expected empty string, got '%s'", config.ContainerName())
	}
}

func TestEnvConfig_ContainerdSockPath(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvContainerdSockPath)
	defer os.Setenv(EnvContainerdSockPath, original)

	// Test with value
	os.Setenv(EnvContainerdSockPath, "/custom/path")
	config := &EnvConfig{}
	if config.ContainerdSockPath() != "/custom/path" {
		t.Errorf("Expected '/custom/path', got '%s'", config.ContainerdSockPath())
	}

	// Test with empty value - should return default
	os.Setenv(EnvContainerdSockPath, "")
	if config.ContainerdSockPath() != "/run/containerd/" {
		t.Errorf("Expected default '/run/containerd/', got '%s'", config.ContainerdSockPath())
	}
}

func TestEnvConfig_ContainerdSock(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvContainerdSock)
	defer os.Setenv(EnvContainerdSock, original)

	// Test with value
	os.Setenv(EnvContainerdSock, "/custom/sock")
	config := &EnvConfig{}
	if config.ContainerdSock() != "/custom/sock" {
		t.Errorf("Expected '/custom/sock', got '%s'", config.ContainerdSock())
	}

	// Test with empty value - should return default
	os.Setenv(EnvContainerdSock, "")
	if config.ContainerdSock() != "/run/containerd/containerd.sock" {
		t.Errorf("Expected default '/run/containerd/containerd.sock', got '%s'", config.ContainerdSock())
	}
}

func TestEnvConfig_CommitNamespace(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvCommitNamespace)
	defer os.Setenv(EnvCommitNamespace, original)

	// Test with value
	os.Setenv(EnvCommitNamespace, "test-namespace")
	config := &EnvConfig{}
	if config.CommitNamespace() != "test-namespace" {
		t.Errorf("Expected 'test-namespace', got '%s'", config.CommitNamespace())
	}

	// Test with empty value
	os.Setenv(EnvCommitNamespace, "")
	if config.CommitNamespace() != "" {
		t.Errorf("Expected empty string, got '%s'", config.CommitNamespace())
	}
	os.Setenv(EnvCommitPodName, "test-pod-name")
	if config.CommitPodName() != "test-pod-name" {
		t.Errorf("Expected 'test-pod-name', got '%s'", config.CommitPodName())
	}
	os.Setenv(EnvCommitPodNamespace, "test-pod-namespace")
	if config.CommitPodNamespace() != "test-pod-namespace" {
		t.Errorf("Expected 'test-pod-namespace', got '%s'", config.CommitPodNamespace())
	}
	os.Setenv(EnvCommitPodUID, "test-pod-uid")
	if config.CommitPodUID() != "test-pod-uid" {
		t.Errorf("Expected 'test-pod-uid', got '%s'", config.CommitPodUID())
	}
}

func TestEnvConfig_CommitName(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvCommitName)
	defer os.Setenv(EnvCommitName, original)

	// Test with value
	os.Setenv(EnvCommitName, "test-commit-name")
	config := &EnvConfig{}
	if config.CommitName() != "test-commit-name" {
		t.Errorf("Expected 'test-commit-name', got '%s'", config.CommitName())
	}

	// Test with empty value
	os.Setenv(EnvCommitName, "")
	if config.CommitName() != "" {
		t.Errorf("Expected empty string, got '%s'", config.CommitName())
	}
}

func TestEnvConfig_CommitImage(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvCommitImage)
	defer os.Setenv(EnvCommitImage, original)

	// Test with value
	os.Setenv(EnvCommitImage, "test-image:latest")
	config := &EnvConfig{}
	if config.CommitImage() != "test-image:latest" {
		t.Errorf("Expected 'test-image:latest', got '%s'", config.CommitImage())
	}

	// Test with empty value
	os.Setenv(EnvCommitImage, "")
	if config.CommitImage() != "" {
		t.Errorf("Expected empty string, got '%s'", config.CommitImage())
	}
}

func TestEnvConfig_JobMode(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvAgentJobMode)
	defer os.Setenv(EnvAgentJobMode, original)

	// Test with value
	os.Setenv(EnvAgentJobMode, "inner")
	config := &EnvConfig{}
	if config.JobMode() != "inner" {
		t.Errorf("Expected 'inner', got '%s'", config.JobMode())
	}

	// Test with empty value
	os.Setenv(EnvAgentJobMode, "")
	if config.JobMode() != "" {
		t.Errorf("Expected empty string, got '%s'", config.JobMode())
	}
}

func TestEnvConfig_AgentJobImage(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvAgentJobImage)
	defer os.Setenv(EnvAgentJobImage, original)

	// Test with value
	os.Setenv(EnvAgentJobImage, "agent-job:latest")
	config := &EnvConfig{}
	if config.AgentJobImage() != "agent-job:latest" {
		t.Errorf("Expected 'agent-job:latest', got '%s'", config.AgentJobImage())
	}

	// Test with empty value
	os.Setenv(EnvAgentJobImage, "")
	if config.AgentJobImage() != "" {
		t.Errorf("Expected empty string, got '%s'", config.AgentJobImage())
	}
}

func TestEnvConfig_AgentJobImagePullSecrets(t *testing.T) {
	// Save original value
	original := os.Getenv(EnvAgentJobImagePullSecrets)
	defer os.Setenv(EnvAgentJobImagePullSecrets, original)

	// Test with multiple secrets
	os.Setenv(EnvAgentJobImagePullSecrets, "secret1, secret2, secret3")
	config := &EnvConfig{}
	secrets := config.AgentJobImagePullSecrets()
	expectedLen := 3
	if len(secrets) != expectedLen {
		t.Errorf("Expected %d secrets, got %d", expectedLen, len(secrets))
	}

	if secrets[0].Name != "secret1" {
		t.Errorf("Expected first secret to be 'secret1', got '%s'", secrets[0].Name)
	}
	if secrets[1].Name != "secret2" {
		t.Errorf("Expected second secret to be 'secret2', got '%s'", secrets[1].Name)
	}
	if secrets[2].Name != "secret3" {
		t.Errorf("Expected third secret to be 'secret3', got '%s'", secrets[2].Name)
	}

	// Test with empty value
	os.Setenv(EnvAgentJobImagePullSecrets, "")
	secrets = config.AgentJobImagePullSecrets()
	if secrets != nil {
		t.Errorf("Expected nil for empty secrets, got %v", secrets)
	}

	// Test with single secret
	os.Setenv(EnvAgentJobImagePullSecrets, "single-secret")
	secrets = config.AgentJobImagePullSecrets()
	if len(secrets) != 1 || secrets[0].Name != "single-secret" {
		t.Errorf("Expected single secret 'single-secret', got %v", secrets)
	}
}

func TestConfig(t *testing.T) {
	config := Config()
	if config == nil {
		t.Errorf("Expected non-nil config, got nil")
	}
}
