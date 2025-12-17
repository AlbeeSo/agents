package core

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
)

const (
	CheckpointAnnotationModeKey = "agents.kruise.io/checkpoint-mode"
)

type EnsureFuncArgs struct {
	Pod        *corev1.Pod
	Checkpoint *agentsv1alpha1.Checkpoint
	NewStatus  *agentsv1alpha1.CheckpointStatus
}

type CheckpointControl interface {
	// EnsureCheckpointPhasePending ensure Checkpoint status phase = Pending
	EnsureCheckpointPhasePending(ctx context.Context, args EnsureFuncArgs) (time.Duration, error)

	// EnsureCheckpointPhaseCreating ensure Checkpoint status phase = Creating
	EnsureCheckpointPhaseCreating(ctx context.Context, args EnsureFuncArgs) (time.Duration, error)

	// EnsureCheckpointPhaseTerminating ensure Checkpoint status phase = Terminating
	EnsureCheckpointPhaseTerminating(ctx context.Context, args EnsureFuncArgs) (time.Duration, error)

	// EnsureCheckpointPhaseCompleted ensure checkpoint status phase = Succeed, Failed
	EnsureCheckpointPhaseCompleted(ctx context.Context, args EnsureFuncArgs) (time.Duration, error)
}

func NewCheckpointControl(c client.Client, r record.EventRecorder) (map[string]CheckpointControl, error) {
	controls := map[string]CheckpointControl{}
	var err error
	// common control
	controls[CommonControlName], _ = newCommonControl(c, r)

	// acs control
	controls[AcsControlName], err = newAcsControl(c, r)
	if err != nil {
		return nil, err
	}

	return controls, nil
}
