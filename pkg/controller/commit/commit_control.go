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

package commit

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	agentsapiv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/commit/core"
	"github.com/openkruise/agents/pkg/utils"
)

func (r *CommitReconciler) getControl(ctx context.Context, commit *agentsapiv1alpha1.Commit, pod *corev1.Pod) (core.CommitControl, error) {
	if mode, ok := commit.Annotations[utils.CommitAnnotationModeKey]; ok && mode != "" {
		control, ok := r.controls[mode]
		if !ok {
			return nil, fmt.Errorf("commit mode(%s) control not found", mode)
		}
		return control, nil
	}
	if pod == nil {
		control, ok := r.controls[core.CommonControlName]
		if !ok {
			return nil, fmt.Errorf("commit mode(%s) control not found", core.CommonControlName)
		}
		return control, nil
	}
	// inner code for acs super cluster
	if utils.IsACSSuperPod(pod) {
		control, ok := r.controls[core.CommonControlName]
		if !ok {
			return nil, fmt.Errorf("commit mode(%s) control not found", core.CommonControlName)
		}
		return control, nil
	}
	// acs user cluster
	if value, ok := pod.Annotations[utils.PodAnnotationAcsInstanceId]; ok && value != "" {
		control, ok := r.controls[core.AcsControlName]
		if !ok {
			return nil, fmt.Errorf("commit mode(%s) control not found", core.AcsControlName)
		}
		return control, nil
	}
	// ack  user cluster
	control, ok := r.controls[core.CommonControlName]
	if !ok {
		return nil, fmt.Errorf("commit mode(%s) control not found", core.CommonControlName)
	}
	return control, nil
}
