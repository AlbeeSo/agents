package job

import (
	"context"
	"os"
	"testing"
)

func TestDoCommit(t *testing.T) {
	// Save original environment values
	originalContainerID := os.Getenv(EnvContainerID)
	originalContainerName := os.Getenv(EnvContainerName)
	originalCommitImage := os.Getenv(EnvCommitImage)
	originalJobMode := os.Getenv(EnvAgentJobMode)
	defer func() {
		os.Setenv(EnvContainerID, originalContainerID)
		os.Setenv(EnvContainerName, originalContainerName)
		os.Setenv(EnvCommitImage, originalCommitImage)
		os.Setenv(EnvAgentJobMode, originalJobMode)
	}()

	// Test with inner mode
	os.Setenv(EnvContainerID, "test-container-id")
	os.Setenv(EnvContainerName, "test-container-name")
	os.Setenv(EnvCommitImage, "test-image:latest")
	os.Setenv(EnvAgentJobMode, JobInnerMode)

	ctx := context.Background()
	exitCode := DoCommit(ctx)
	
	// Since the inner commit will fail due to non-existent container,
	// we expect a non-zero exit code
	if exitCode == -1 {
		t.Errorf("Expected non -1 exit code for inner mode, got -1 which indicates non-inner mode execution")
	}
	
	// Test with non-inner mode
	os.Setenv(EnvAgentJobMode, "common")
	exitCode = DoCommit(ctx)
	if exitCode != -1 {
		t.Errorf("Expected -1 exit code for non-inner mode, got %d", exitCode)
	}
}