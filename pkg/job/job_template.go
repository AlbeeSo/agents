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
	"flag"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openkruise/agents/api/v1alpha1"
)

var (
	backoffLimit = 1
)

func init() {
	flag.IntVar(&backoffLimit, "job-backoff-limit", backoffLimit, "BackoffLimit for agent job.")
}

// JobGenerator is use for Controller to generate job template
type JobGenerator struct {
	Commit *v1alpha1.Commit
	Pod    *v1.Pod
}

func (g *JobGenerator) commitContainerID() string {
	for _, status := range g.Pod.Status.ContainerStatuses {
		if status.Name == g.Commit.Spec.ContainerName {
			containerID := strings.TrimPrefix(status.ContainerID, "containerd://")
			if containerID == status.ContainerID {
				return ""
			}
			return containerID
		}
	}
	return ""
}

func (g *JobGenerator) commitLabels() map[string]string {
	return map[string]string{
		LabelCommitName: g.Commit.Name,
		LabelCommitUID:  string(g.Commit.UID),
	}
}

func (g *JobGenerator) commitEnvs() []v1.EnvVar {
	envs := []v1.EnvVar{
		{
			Name:  EnvContainerID,
			Value: g.commitContainerID(),
		},
		{
			Name:  EnvCommitNamespace,
			Value: g.Commit.Namespace,
		},
		{
			Name:  EnvCommitName,
			Value: g.Commit.Name,
		},
		{
			Name:  EnvCommitImage,
			Value: g.Commit.Spec.Image,
		},
		{
			Name:  EnvContainerName,
			Value: g.Commit.Spec.ContainerName,
		},
		{
			Name:  EnvAgentJobActionKey,
			Value: EnvAgentJobActionCommit,
		},
		{
			Name:  EnvAgentJobMode,
			Value: Config().JobMode(),
		},
		{
			Name:  EnvCommitPodName,
			Value: g.Commit.Spec.PodName,
		},
		{
			Name:  EnvCommitPodNamespace,
			Value: g.Pod.Namespace,
		},
		{
			Name:  EnvCommitPodUID,
			Value: string(g.Pod.UID),
		},
	}
	return envs
}

func (g *JobGenerator) volumes() ([]v1.Volume, []v1.VolumeMount) {
	return Volumes()
}

// for commit job generate
func (g *JobGenerator) GenerateCommitJob() (*batchv1.Job, error) {
	if g.Commit == nil {
		return nil, fmt.Errorf("commit is nil")
	}

	if g.Pod == nil {
		return nil, fmt.Errorf("pod is nil")
	}

	if g.commitContainerID() == "" {
		return nil, fmt.Errorf("not found containerd container in %+v", g.Pod.Status)
	}

	if g.Pod.Spec.NodeName == "" {
		return nil, fmt.Errorf("pod node name is empty(unschedule)")
	}

	jobImage := Config().AgentJobImage()
	if jobImage == "" {
		return nil, fmt.Errorf("env COMMIT_JOB_IMAGE is empty")
	}

	volumes, volumeMounts := g.volumes()
	rootUID := int64(0)
	trueVal := true
	backoff := int32(backoffLimit)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MakeJobName(string(g.Commit.UID)),
			Namespace: g.Pod.Namespace,
			Labels:    g.commitLabels(),
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion:         g.Commit.APIVersion,
					Kind:               g.Commit.Kind,
					Name:               g.Commit.Name,
					UID:                g.Commit.UID,
					BlockOwnerDeletion: &trueVal,
				},
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit: &backoff,
			Template: v1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: g.commitLabels(),
				},
				Spec: v1.PodSpec{
					Affinity:         g.affinity(g.Pod),
					RestartPolicy:    v1.RestartPolicyNever,
					HostNetwork:      true,
					ImagePullSecrets: Config().AgentJobImagePullSecrets(),
					Tolerations:      g.tolerations(),
					Volumes:          volumes,
					Containers: []v1.Container{
						{
							Name:            "agent-job",
							Image:           jobImage,
							VolumeMounts:    volumeMounts,
							ImagePullPolicy: v1.PullIfNotPresent,
							Env:             g.commitEnvs(),
							SecurityContext: &v1.SecurityContext{
								RunAsUser: &rootUID,
							},
						},
					},
				},
			},
		},
	}

	return job, nil
}

func (g *JobGenerator) affinity(pod *v1.Pod) *v1.Affinity {
	return &v1.Affinity{
		NodeAffinity: &v1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
				NodeSelectorTerms: []v1.NodeSelectorTerm{
					{
						MatchFields: []v1.NodeSelectorRequirement{
							{
								Key:      "metadata.name",
								Operator: v1.NodeSelectorOpIn,
								Values:   []string{pod.Spec.NodeName},
							},
						},
					},
				},
			},
		},
	}
}

func (g *JobGenerator) tolerations() []v1.Toleration {
	return []v1.Toleration{
		{
			Operator: v1.TolerationOpExists,
		},
	}
}
