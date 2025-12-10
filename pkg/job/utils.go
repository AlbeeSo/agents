/*
Copyright 2025.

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
	"encoding/json"
	"fmt"
	"strings"

	"github.com/docker/go-units"
	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

const (
	LabelCommitName = "agents.kruise.io/commit-name"
	LabelCommitUID  = "agents.kruise.io/commit-uid"
)

const (
	ExitCodeSuccess              = 0
	ExitCodeCommitFailed         = 1
	ExitCodeGetImageSizeFailed   = 2
	ExitCodeParseImageSizeFailed = 3
	ExitCodePushFailed           = 4
	ExitCodeGetSandboxIDFailed   = 5
)

func MakeJobName(uid string) string {
	return fmt.Sprintf("agent-job-%s", strings.ReplaceAll(uid, "-", ""))
}

func IsJobCompleted(job *batchv1.Job) (bool, success bool) {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == v1.ConditionTrue {
			return true, true
		}
		if cond.Type == batchv1.JobFailed && cond.Status == v1.ConditionTrue {
			return true, false
		}
	}
	return false, false
}

func commonVolumes() ([]v1.Volume, []v1.VolumeMount) {
	directoryOrCreate := v1.HostPathDirectoryOrCreate
	containerdPath := Config().ContainerdSockPath()
	volumes := []v1.Volume{
		{
			Name: "host-containerd-run",
			VolumeSource: v1.VolumeSource{
				HostPath: &v1.HostPathVolumeSource{
					Path: containerdPath,
					Type: &directoryOrCreate,
				},
			},
		},
	}
	volumeMounts := []v1.VolumeMount{
		{
			Name:      "host-containerd-run",
			MountPath: containerdPath,
		},
	}

	return volumes, volumeMounts
}
func Volumes() ([]v1.Volume, []v1.VolumeMount) {
	jobMode := Config().JobMode()
	if jobMode == "" {
		return commonVolumes()
	}
	if jobMode == JobInnerMode {
		return innerVolumes()
	}
	return nil, nil
}

type CommitConditionValue struct {
	conditionType   string
	conditionReason string
}

var (
	CommitJobExitCodeMap = map[int32]CommitConditionValue{
		ExitCodeSuccess:              {"PushCommittedImage", "PushCommittedImageSuccess"},
		ExitCodeCommitFailed:         {"CommitContainer", "CommitContainerFailed"},
		ExitCodeGetImageSizeFailed:   {"CommitContainer", "GetImageSizeFailed"},
		ExitCodeParseImageSizeFailed: {"CommitContainer", "ParseImageSizeFailed"},
		ExitCodePushFailed:           {"PushCommittedImage", "PushCommittedImageFailed"},
		ExitCodeGetSandboxIDFailed:   {"CommitContainer", "GetSandboxIDFailed"},
	}
)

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

func GetImageSizeInfo(imageRef string, imageInfo string) (*ImageInfo, error) {
	parts := strings.Split(imageRef, "/")
	imageID := parts[len(parts)-1]
	if strings.Contains(imageID, ":") {
		imageID = strings.Split(imageID, ":")[0]
	}

	lines := strings.Split(strings.TrimSpace(string(imageInfo)), "\n")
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

func GetCommitCondition(pod *v1.Pod) *metav1.Condition {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated != nil {
			conditionValue := CommitJobExitCodeMap[cs.State.Terminated.ExitCode]
			klog.InfoS("Commit Failed", "containerID", cs.ContainerID, "exitCode", cs.State.Terminated.ExitCode)
			status := metav1.ConditionTrue
			if cs.State.Terminated.ExitCode != 0 {
				status = metav1.ConditionFalse
			}
			cond := &metav1.Condition{
				Type:               conditionValue.conditionType,
				Status:             status,
				Reason:             conditionValue.conditionReason,
				LastTransitionTime: metav1.Now(),
			}
			return cond
		}
	}
	return nil
}
