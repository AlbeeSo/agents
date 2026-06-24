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
	"fmt"

	corev1 "k8s.io/api/core/v1"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/commit/core"
	"github.com/openkruise/agents/pkg/utils"
)

// getControl routes to the appropriate CommitControl implementation.
// Routing rules specific to internal environments (e.g. ACS) should be added here.
func (r *CommitReconciler) getControl(commit *agentsv1alpha1.Commit, pod *corev1.Pod) (core.CommitControl, error) {
	// 1. Explicit annotation mode takes highest priority
	if mode, ok := commit.Annotations[utils.CommitAnnotationModeKey]; ok && mode != "" {
		control, ok := r.controls[mode]
		if !ok {
			return nil, fmt.Errorf("commit mode(%s) control not found", mode)
		}
		return control, nil
	}
	// 2. ACS user cluster: route to acs control if pod has ACS instance annotation
	if pod != nil && !utils.IsACSSuperPod(pod) {
		if value, ok := pod.Annotations[utils.PodAnnotationAcsInstanceId]; ok && value != "" {
			if control, ok := r.controls[core.AcsControlName]; ok {
				return control, nil
			}
		}
	}
	// 3. Default fallback to common control
	control, ok := r.controls[core.CommonControlName]
	if !ok {
		return nil, fmt.Errorf("commit mode(%s) control not found", core.CommonControlName)
	}
	return control, nil
}
