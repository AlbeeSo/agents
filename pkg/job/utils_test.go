package job

import (
	"os"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMakeJobName(t *testing.T) {
	testCases := []struct {
		uid      string
		expected string
	}{
		{"abc123", "agent-job-abc123"},
		{"abc-123", "agent-job-abc123"},
		{"abc-123-def-456", "agent-job-abc123def456"},
		{"", "agent-job-"},
	}

	for _, tc := range testCases {
		result := MakeJobName(tc.uid)
		if result != tc.expected {
			t.Errorf("For UID '%s', expected '%s', got '%s'", tc.uid, tc.expected, result)
		}
	}
}

func TestIsJobCompleted(t *testing.T) {
	// Test completed job
	completedJob := &batchv1.Job{
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{
				{
					Type:   batchv1.JobComplete,
					Status: v1.ConditionTrue,
				},
			},
		},
	}
	
	completed, success := IsJobCompleted(completedJob)
	if !completed || !success {
		t.Errorf("Expected completed=true and success=true for completed job, got completed=%t, success=%t", completed, success)
	}

	// Test failed job
	failedJob := &batchv1.Job{
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{
				{
					Type:   batchv1.JobFailed,
					Status: v1.ConditionTrue,
				},
			},
		},
	}
	
	completed, success = IsJobCompleted(failedJob)
	if !completed || success {
		t.Errorf("Expected completed=true and success=false for failed job, got completed=%t, success=%t", completed, success)
	}

	// Test in-progress job
	inProgressJob := &batchv1.Job{
		Status: batchv1.JobStatus{
			Conditions: []batchv1.JobCondition{
				{
					Type:   batchv1.JobComplete,
					Status: v1.ConditionFalse,
				},
			},
		},
	}
	
	completed, success = IsJobCompleted(inProgressJob)
	if completed {
		t.Errorf("Expected completed=false for in-progress job, got completed=%t", completed)
	}
}

func TestCommonVolumes(t *testing.T) {
	// This function depends on environment variables and Config() function
	// We can test that it returns non-nil slices
	volumes, volumeMounts := commonVolumes()
	
	if volumes == nil {
		t.Errorf("Expected non-nil volumes, got nil")
	}
	
	if volumeMounts == nil {
		t.Errorf("Expected non-nil volumeMounts, got nil")
	}
	
	// The function should return 1 volume based on the source code
	expectedVolumes := 1
	if len(volumes) != expectedVolumes {
		t.Errorf("Expected %d volumes, got %d", expectedVolumes, len(volumes))
	}
	
	// The function should return 1 volume mount based on the source code
	expectedMounts := 1
	if len(volumeMounts) != expectedMounts {
		t.Errorf("Expected %d volume mounts, got %d", expectedMounts, len(volumeMounts))
	}
}

func TestVolumes(t *testing.T) {
	// Save original environment value
	originalJobMode := Config().JobMode()
	defer os.Setenv(EnvAgentJobMode, originalJobMode)

	// Test with empty job mode - should return common volumes
	os.Setenv(EnvAgentJobMode, "")
	volumes, volumeMounts := Volumes()
	if volumes == nil || volumeMounts == nil {
		t.Errorf("Expected non-nil volumes and volumeMounts for empty job mode, got volumes=%v, volumeMounts=%v", volumes, volumeMounts)
	}

	// Test with inner mode - should return inner volumes
	os.Setenv(EnvAgentJobMode, JobInnerMode)
	volumes, volumeMounts = Volumes()
	if volumes == nil || volumeMounts == nil {
		t.Errorf("Expected non-nil volumes and volumeMounts for inner mode, got volumes=%v, volumeMounts=%v", volumes, volumeMounts)
	}

	// Test with other mode - should return nil
	os.Setenv(EnvAgentJobMode, "other")
	volumes, volumeMounts = Volumes()
	if volumes != nil || volumeMounts != nil {
		t.Errorf("Expected nil volumes and volumeMounts for other mode, got volumes=%v, volumeMounts=%v", volumes, volumeMounts)
	}
}

func TestGetImageSizeInfo(t *testing.T) {
	// Create test image data
	imageInfo := `{"CreatedAt":"2023-01-01T00:00:00Z","CreatedSince":"now","Digest":"sha256:abc","ID":"123","Repository":"test","Tag":"latest","Name":"test:latest","Size":"1.5GB","BlobSize":"1.2GB","Platform":"linux/amd64"}
{"CreatedAt":"2023-01-01T00:00:00Z","CreatedSince":"now","Digest":"sha256:def","ID":"456","Repository":"other","Tag":"v1","Name":"other:v1","Size":"2.0GB","BlobSize":"1.8GB","Platform":"linux/amd64"}`

	image, err := GetImageSizeInfo("test:latest", imageInfo)
	if err != nil {
		t.Errorf("Unexpected error: %v", err)
		return
	}

	if image.Name != "test:latest" {
		t.Errorf("Expected image name 'test:latest', got '%s'", image.Name)
	}

	if image.Size != "1.5GB" {
		t.Errorf("Expected size '1.5GB', got '%s'", image.Size)
	}

	if image.BlobSize != "1.2GB" {
		t.Errorf("Expected blob size '1.2GB', got '%s'", image.BlobSize)
	}

	// Test with non-existent image
	_, err = GetImageSizeInfo("nonexistent:latest", imageInfo)
	if err == nil {
		t.Error("Expected error for non-existent image, got nil")
	}

	// Test with invalid JSON
	_, err = GetImageSizeInfo("test:latest", "invalid json")
	if err == nil {
		t.Error("Expected error for invalid JSON, got nil")
	}
}

func TestGetCommitCondition(t *testing.T) {
	// Test with terminated container
	pod := &v1.Pod{
		Status: v1.PodStatus{
			ContainerStatuses: []v1.ContainerStatus{
				{
					Name: "test-container",
					State: v1.ContainerState{
						Terminated: &v1.ContainerStateTerminated{
							ExitCode: 0, // Success
							Reason:   "Completed",
						},
					},
				},
			},
		},
	}

	condition := GetCommitCondition(pod)
	if condition == nil {
		t.Error("Expected non-nil condition for terminated container, got nil")
	} else {
		if condition.Status != metav1.ConditionTrue {
			t.Errorf("Expected condition status to be True for success exit code, got %s", condition.Status)
		}
	}

	// Test with failed container
	pod.Status.ContainerStatuses[0].State.Terminated.ExitCode = 1
	condition = GetCommitCondition(pod)
	if condition == nil {
		t.Error("Expected non-nil condition for terminated container, got nil")
	} else {
		if condition.Status != metav1.ConditionFalse {
			t.Errorf("Expected condition status to be False for failure exit code, got %s", condition.Status)
		}
	}

	// Test with running container (no termination)
	pod.Status.ContainerStatuses[0].State = v1.ContainerState{
		Running: &v1.ContainerStateRunning{
			StartedAt: metav1.Now(),
		},
	}
	condition = GetCommitCondition(pod)
	if condition != nil {
		t.Errorf("Expected nil condition for running container, got %v", condition)
	}
}