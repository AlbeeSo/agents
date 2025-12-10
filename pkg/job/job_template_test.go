package job

import (
	"os"
	"testing"

	"github.com/openkruise/agents/api/v1alpha1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestJobGenerator_commitContainerID(t *testing.T) {
	g := &JobGenerator{
		Pod: &v1.Pod{
			Status: v1.PodStatus{
				ContainerStatuses: []v1.ContainerStatus{
					{
						Name:        "test-container",
						ContainerID: "containerd://abc123",
					},
				},
			},
		},
		Commit: &v1alpha1.Commit{
			Spec: v1alpha1.CommitSpec{
				ContainerName: "test-container",
			},
		},
	}

	containerID := g.commitContainerID()
	expected := "abc123"
	if containerID != expected {
		t.Errorf("Expected '%s', got '%s'", expected, containerID)
	}

	// Test with non-matching container name
	g.Commit.Spec.ContainerName = "nonexistent-container"
	containerID = g.commitContainerID()
	if containerID != "" {
		t.Errorf("Expected empty string for non-matching container, got '%s'", containerID)
	}

	// Test with wrong prefix
	g.Pod.Status.ContainerStatuses[0].ContainerID = "dockerd://def456"
	containerID = g.commitContainerID()
	if containerID != "" {
		t.Errorf("Expected empty string for non-containerd container ID, got '%s'", containerID)
	}
}

func TestJobGenerator_commitLabels(t *testing.T) {
	g := &JobGenerator{
		Commit: &v1alpha1.Commit{
			ObjectMeta: metav1.ObjectMeta{
				Name: "test-commit",
				UID:  "test-uid",
			},
		},
	}

	labels := g.commitLabels()
	if labels[LabelCommitName] != "test-commit" {
		t.Errorf("Expected 'test-commit' for commit name label, got '%s'", labels[LabelCommitName])
	}

	if labels[LabelCommitUID] != "test-uid" {
		t.Errorf("Expected 'test-uid' for commit UID label, got '%s'", labels[LabelCommitUID])
	}
}

func TestJobGenerator_commitEnvs(t *testing.T) {
	// Save original environment values
	originalJobMode := Config().JobMode()
	defer os.Setenv(EnvAgentJobMode, originalJobMode)

	os.Setenv(EnvAgentJobMode, "test-mode")

	g := &JobGenerator{
		Commit: &v1alpha1.Commit{
			Spec: v1alpha1.CommitSpec{
				ContainerName: "test-container",
				Image:         "test-image:latest",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-commit",
				Namespace: "test-namespace",
			},
		},
		Pod: &v1.Pod{
			Status: v1.PodStatus{
				ContainerStatuses: []v1.ContainerStatus{
					{
						Name:        "test-container",
						ContainerID: "containerd://abc123",
					},
				},
			},
		},
	}

	envs := g.commitEnvs()

	// Check that all expected environment variables are present
	envMap := make(map[string]string)
	for _, env := range envs {
		envMap[env.Name] = env.Value
	}

	if envMap[EnvContainerID] != "abc123" {
		t.Errorf("Expected 'abc123' for container ID, got '%s'", envMap[EnvContainerID])
	}

	if envMap[EnvCommitNamespace] != "test-namespace" {
		t.Errorf("Expected 'test-namespace' for commit namespace, got '%s'", envMap[EnvCommitNamespace])
	}

	if envMap[EnvCommitName] != "test-commit" {
		t.Errorf("Expected 'test-commit' for commit name, got '%s'", envMap[EnvCommitName])
	}

	if envMap[EnvCommitImage] != "test-image:latest" {
		t.Errorf("Expected 'test-image:latest' for commit image, got '%s'", envMap[EnvCommitImage])
	}

	if envMap[EnvContainerName] != "test-container" {
		t.Errorf("Expected 'test-container' for container name, got '%s'", envMap[EnvContainerName])
	}

	if envMap[EnvAgentJobActionKey] != EnvAgentJobActionCommit {
		t.Errorf("Expected '%s' for action key, got '%s'", EnvAgentJobActionCommit, envMap[EnvAgentJobActionKey])
	}

	if envMap[EnvAgentJobMode] != "test-mode" {
		t.Errorf("Expected 'test-mode' for job mode, got '%s'", envMap[EnvAgentJobMode])
	}
}

func TestJobGenerator_affinity(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			NodeName: "test-node",
		},
	}

	g := &JobGenerator{}
	affinity := g.affinity(pod)

	if affinity == nil {
		t.Errorf("Expected non-nil affinity, got nil")
	}

	if affinity.NodeAffinity == nil {
		t.Errorf("Expected non-nil NodeAffinity, got nil")
	}

	terms := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		t.Errorf("Expected at least one NodeSelectorTerm")
	} else {
		requirements := terms[0].MatchFields
		if len(requirements) == 0 {
			t.Errorf("Expected at least one MatchField requirement")
		} else {
			req := requirements[0]
			if req.Key != "metadata.name" {
				t.Errorf("Expected 'metadata.name' as key, got '%s'", req.Key)
			}
			if req.Operator != v1.NodeSelectorOpIn {
				t.Errorf("Expected NodeSelectorOpIn operator, got '%s'", req.Operator)
			}
			if len(req.Values) == 0 || req.Values[0] != "test-node" {
				t.Errorf("Expected 'test-node' as value, got %v", req.Values)
			}
		}
	}
}

func TestJobGenerator_tolerations(t *testing.T) {
	g := &JobGenerator{}
	tolerations := g.tolerations()

	if len(tolerations) != 1 {
		t.Errorf("Expected 1 toleration, got %d", len(tolerations))
	} else {
		toleration := tolerations[0]
		if toleration.Operator != v1.TolerationOpExists {
			t.Errorf("Expected TolerationOpExists, got '%s'", toleration.Operator)
		}
	}
}

// Test for GenerateCommitJob - basic validation
func TestJobGenerator_GenerateCommitJob(t *testing.T) {
	// Test with nil commit
	g := &JobGenerator{Commit: nil, Pod: &v1.Pod{}}
	job, err := g.GenerateCommitJob()
	if err == nil {
		t.Errorf("Expected error for nil commit, got nil")
	}
	if job != nil {
		t.Errorf("Expected nil job for nil commit, got %v", job)
	}

	// Test with nil pod
	g = &JobGenerator{Commit: &v1alpha1.Commit{}, Pod: nil}
	job, err = g.GenerateCommitJob()
	if err == nil {
		t.Errorf("Expected error for nil pod, got nil")
	}
	if job != nil {
		t.Errorf("Expected nil job for nil pod, got %v", job)
	}

	// Test with empty node name
	g = &JobGenerator{
		Commit: &v1alpha1.Commit{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-commit",
				Namespace: "test-ns",
				UID:       "test-uid",
			},
		},
		Pod: &v1.Pod{
			Spec: v1.PodSpec{
				NodeName: "",
			},
			Status: v1.PodStatus{
				ContainerStatuses: []v1.ContainerStatus{
					{
						Name:        "test-container",
						ContainerID: "containerd://abc123",
					},
				},
			},
		},
	}
	job, err = g.GenerateCommitJob()
	if err == nil {
		t.Errorf("Expected error for empty node name, got nil")
	}
	if job != nil {
		t.Errorf("Expected nil job for empty node name, got %v", job)
	}
}
