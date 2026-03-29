/*
Copyright 2025 The Kruise Authors.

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

package features

import (
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/component-base/featuregate"

	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

const (
	// CheckpointGate enable Checkpoint-controller to create a checkpoint pod.
	CheckpointGate featuregate.Feature = "Checkpoint"
	// CommitGate enable Commit-controller to Commit Container Image.
	CommitGate featuregate.Feature = "Commit"
	// BypassSandboxGate enable BypassSandbox-controller to create a bypass sandbox pod.
	BypassSandboxGate featuregate.Feature = "BypassSandbox"
	// FastResumingGate enable fast resuming mode.
	FastResumingGate featuregate.Feature = "FastResuming"
)

func init() {
	defaultFeatureGates[CheckpointGate] = featuregate.FeatureSpec{Default: true, PreRelease: featuregate.Alpha}
	defaultFeatureGates[CommitGate] = featuregate.FeatureSpec{Default: true, PreRelease: featuregate.Alpha}
	defaultFeatureGates[BypassSandboxGate] = featuregate.FeatureSpec{Default: true, PreRelease: featuregate.Alpha}
	// 新算力发布：默认将快速休眠唤醒设置为真
	defaultFeatureGates[FastResumingGate] = featuregate.FeatureSpec{Default: true, PreRelease: featuregate.Alpha}
}

func init() {
	runtime.Must(utilfeature.DefaultMutableFeatureGate.Add(defaultFeatureGates))
}
