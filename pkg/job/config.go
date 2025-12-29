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
	"os"
	"strings"

	v1 "k8s.io/api/core/v1"
)

const (
	// EnvAgentJobImage is the environment variable name for the agent job self image
	EnvAgentJobImage = "AGENT_JOB_IMAGE"
	// EnvAgentJobImagePullSecrets is the environment variable name for the agent job image pull secrets
	EnvAgentJobImagePullSecrets = "AGENT_JOB_IMAGE_PULL_SECRETS"

	// EnvContainerName is the environment variable name for the commit target container name
	EnvContainerName = "COMMIT_CONTAINER_NAME"
	// EnvContainerID is the environment variable name for the commit target container ID
	EnvContainerID = "COMMIT_CONTAINER_ID"
	// EnvCommitImage is the environment variable name for the commit target image
	EnvCommitImage = "COMMIT_IMAGE"
	// EnvContainerdSock is the environment variable name for the containerd socket path
	EnvContainerdSock = "COMMIT_CONTAINERD_SOCK"
	// EnvContainerdSockPath is the environment variable name for the containerd socket dir
	EnvContainerdSockPath = "COMMIT_CONTAINERD_SOCK_PATH"

	// EnvCommitNamespace is the environment variable name for the commit cr namespace
	EnvCommitNamespace = "COMMIT_NAMESPACE"
	// EnvCommitName is the environment variable name for the commit cr name
	EnvCommitName = "COMMIT_NAME"

	// EnvCommitPodName is the environment variable name for the commit pod name
	EnvCommitPodName = "COMMIT_POD_NAME"
	// EnvCommitPodNamespace is the environment variable name for the commit pod namespace
	EnvCommitPodNamespace = "COMMIT_POD_NAMESPACE"
	// EnvCommitPodUID is the environment variable name for the commit pod uid
	EnvCommitPodUID = "COMMIT_POD_UID"

	// EnvAgentJobActionKey is the environment variable name for the commit job action. such as COMMIT
	EnvAgentJobActionKey = "ACTION"
	// EnvAgentJobActionCommit is the environment variable value for the commit job action.
	EnvAgentJobActionCommit = "COMMIT"

	// EnvAgentJobMode is the environment variable name for the commit job mode. such as inner,common
	EnvAgentJobMode = "JOB_MODE"
)

type EnvConfig struct{}

func (rc *EnvConfig) ContainerID() string {
	return os.Getenv(EnvContainerID)
}
func (rc *EnvConfig) ContainerName() string {
	return os.Getenv(EnvContainerName)
}

func (rc *EnvConfig) ContainerdSockPath() string {
	sock := os.Getenv(EnvContainerdSockPath)
	if sock == "" {
		return "/run/containerd/"
	}
	return sock
}
func (rc *EnvConfig) ContainerdSock() string {
	sock := os.Getenv(EnvContainerdSock)
	if sock == "" {
		return "/run/containerd/containerd.sock"
	}
	return sock
}

func (rc *EnvConfig) CommitNamespace() string {
	return os.Getenv(EnvCommitNamespace)
}

func (rc *EnvConfig) CommitName() string {
	return os.Getenv(EnvCommitName)
}
func (rc *EnvConfig) CommitImage() string {
	return os.Getenv(EnvCommitImage)
}

func (rc *EnvConfig) JobMode() string {
	return os.Getenv(EnvAgentJobMode)
}

func (rc *EnvConfig) AgentJobImage() string {
	return os.Getenv(EnvAgentJobImage)
}

func (rc *EnvConfig) AgentJobImagePullSecrets() []v1.LocalObjectReference {
	var refs []v1.LocalObjectReference
	secrets := os.Getenv(EnvAgentJobImagePullSecrets)
	if secrets == "" {
		return nil
	}
	for _, s := range strings.Split(secrets, ",") {
		refs = append(refs, v1.LocalObjectReference{Name: strings.TrimSpace(s)})
	}
	return refs
}

// get pod name
func (rc *EnvConfig) CommitPodName() string {
	return os.Getenv(EnvCommitPodName)
}

// get pod namespace
func (rc *EnvConfig) CommitPodNamespace() string {
	return os.Getenv(EnvCommitPodNamespace)
}

// get pod uid
func (rc *EnvConfig) CommitPodUID() string {
	return os.Getenv(EnvCommitPodUID)
}
func Config() *EnvConfig {
	return &EnvConfig{}
}
