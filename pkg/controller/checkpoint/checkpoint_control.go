package checkpoint

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	agentsapiv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/checkpoint/core"
	"github.com/openkruise/agents/pkg/utils"
)

func (r *CheckpointReconciler) getControl(ctx context.Context, checkpoint *agentsapiv1alpha1.Checkpoint, pod *corev1.Pod) (core.CheckpointControl, error) {
	// first check checkpoint annotations
	if mode, ok := checkpoint.Annotations[core.CheckpointAnnotationModeKey]; ok && mode != "" {
		control, ok := r.controls[mode]
		if !ok {
			return nil, fmt.Errorf("checkpoint mode(%s) control not found", mode)
		}
		return control, nil
	}
	// Use common control in extreme scenarios
	if pod == nil {
		control, ok := r.controls[core.CommonControlName]
		if !ok {
			return nil, fmt.Errorf("checkpoint mode(%s) control not found", core.CommonControlName)
		}
		return control, nil
	}

	// 如果包含 acsId 则是 acs pod
	if value, ok := pod.Annotations[utils.PodAnnotationAcsInstanceId]; ok && value != "" {
		control, ok := r.controls[core.AcsControlName]
		if !ok {
			return nil, fmt.Errorf("checkpoint mode(%s) control not found", core.AcsControlName)
		}
		return control, nil
	}
	control, ok := r.controls[core.CommonControlName]
	if !ok {
		return nil, fmt.Errorf("checkpoint mode(%s) control not found", core.CommonControlName)
	}
	return control, nil
}
