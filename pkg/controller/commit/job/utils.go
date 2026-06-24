/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package job

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/docker/go-units"
)

const (
	LabelCommitName = "agents.kruise.io/commit-name"
	LabelCommitUID  = "agents.kruise.io/commit-uid"

	// IndexFieldCommitUID is the field index name for LabelCommitUID, used to speed
	// up List queries that filter by commit UID.
	IndexFieldCommitUID = "metadata.commit-uid"
)

// AgentJobContainerName is the name of the single container inside the commit
// Job pod. Both the Job spec generator and downstream container-status readers
// must reference this constant so that injected sidecars (e.g. service mesh
// proxies) cannot accidentally pollute exit-code lookups.
const AgentJobContainerName = "agent-job"

const (
	ExitCodeSuccess              = 0
	ExitCodeCommitFailed         = 1
	ExitCodeGetImageSizeFailed   = 2
	ExitCodeParseImageSizeFailed = 3
	ExitCodePushFailed           = 4
	ExitCodeGetSandboxIDFailed   = 5
)

func MakeJobName(commitName string) string {
	const maxPrefix = 50
	name := commitName
	if len(name) > maxPrefix {
		name = name[:maxPrefix]
	}
	return fmt.Sprintf("commit-%s-", name)
}

func IsJobCompleted(job *batchv1.Job) (bool, bool) {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
			return true, true
		}
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			return true, false
		}
	}
	return false, false
}

type commitConditionValue struct {
	conditionType   string
	conditionReason string
}

var commitJobExitCodeMap = map[int32]commitConditionValue{
	ExitCodeSuccess:              {"PushCommittedImage", "PushCommittedImageSuccess"},
	ExitCodeCommitFailed:         {"CommitContainer", "CommitContainerFailed"},
	ExitCodeGetImageSizeFailed:   {"CommitContainer", "GetImageSizeFailed"},
	ExitCodeParseImageSizeFailed: {"CommitContainer", "ParseImageSizeFailed"},
	ExitCodePushFailed:           {"PushCommittedImage", "PushCommittedImageFailed"},
	ExitCodeGetSandboxIDFailed:   {"CommitContainer", "GetSandboxIDFailed"},
}

func GetCommitCondition(ctx context.Context, pod *corev1.Pod) *metav1.Condition {
	log := log.FromContext(ctx)
	for _, cs := range pod.Status.ContainerStatuses {
		// Only consider the canonical commit-job container; ignore any sidecar or
		// init container that may have been injected by webhooks.
		if cs.Name != AgentJobContainerName {
			continue
		}
		if cs.State.Terminated != nil {
			conditionValue, ok := commitJobExitCodeMap[cs.State.Terminated.ExitCode]
			if !ok {
				log.Info("Unknown exit code, skipping condition", "containerID", cs.ContainerID, "exitCode", cs.State.Terminated.ExitCode)
				return nil
			}
			log.Info("Commit job container terminated",
				"containerID", cs.ContainerID,
				"exitCode", cs.State.Terminated.ExitCode,
				"type", conditionValue.conditionType,
				"reason", conditionValue.conditionReason)
			status := metav1.ConditionTrue
			if cs.State.Terminated.ExitCode != 0 {
				status = metav1.ConditionFalse
			}
			cond := &metav1.Condition{
				Type:               conditionValue.conditionType,
				Status:             status,
				Reason:             conditionValue.conditionReason,
				Message:            cs.State.Terminated.Message,
				LastTransitionTime: metav1.Now(),
			}
			return cond
		}
	}
	return nil
}

// ImageInfo represents the parsed output of nerdctl image inspect.
type ImageInfo struct {
	CreatedAt     string `json:"CreatedAt"`
	CreatedSince  string `json:"CreatedSince"`
	Digest        string `json:"Digest"`
	ID            string `json:"ID"`
	Repository    string `json:"Repository"`
	Tag           string `json:"Tag"`
	Name          string `json:"Name"`
	Size          string `json:"Size"`
	SizeInt64     int64
	BlobSize      string `json:"BlobSize"`
	BlobSizeInt64 int64
	Platform      string `json:"Platform"`
}

// GetImageSizeInfo parses nerdctl image list JSON output and returns the ImageInfo
// for the given imageRef.
func GetImageSizeInfo(imageRef string, imageInfo string) (*ImageInfo, error) {
	lines := strings.Split(strings.TrimSpace(imageInfo), "\n")
	for _, line := range lines {
		var img ImageInfo
		if err := json.Unmarshal([]byte(line), &img); err != nil {
			continue
		}
		if img.Name == imageRef {
			size, err := units.FromHumanSize(img.Size)
			if err != nil {
				return nil, err
			}
			blobSize, err := units.FromHumanSize(img.BlobSize)
			if err != nil {
				return nil, err
			}
			img.SizeInt64 = size
			img.BlobSizeInt64 = blobSize
			return &img, nil
		}
	}
	return nil, fmt.Errorf("image not found: %s", imageRef)
}
