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

package core

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentsapiv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
)

type EnsureFuncArgs struct {
	Pod       *corev1.Pod
	Commit    *agentsapiv1alpha1.Commit
	NewStatus *agentsapiv1alpha1.CommitStatus
}

type CommitControl interface {
	EnsureCommitRunning(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error)
	EnsureCommitUpdated(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error)
	EnsureCommitDeleted(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error)
}

func NewCommitControl(c client.Client, record record.EventRecorder) (map[string]CommitControl, error) {
	controls := map[string]CommitControl{}
	var err error
	// common control
	controls[CommonControlName], _ = newCommonControl(c, record)

	// acs control
	controls[AcsControlName], err = newAcsControl(c, record)
	if err != nil {
		return nil, err
	}

	return controls, nil
}
