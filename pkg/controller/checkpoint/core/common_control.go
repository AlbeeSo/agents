package core

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
)

const CommonControlName = "common"

type commonControl struct {
	client.Client
	recorder record.EventRecorder
}

func newCommonControl(c client.Client, r record.EventRecorder) (CheckpointControl, error) {
	return &commonControl{Client: c, recorder: r}, nil
}

func (r *commonControl) EnsureCheckpointPhasePending(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	pod, checkpoint, newStatus := args.Pod, args.Checkpoint, args.NewStatus
	var requeueAfter time.Duration
	now := metav1.Now()

	// if pod not found
	if pod == nil {
		newStatus.Phase = agentsv1alpha1.CheckpointFailed
		newStatus.CompletionTime = &now
		newStatus.Message = fmt.Sprintf("Pod(%s/%s) Not Found", checkpoint.Namespace, *checkpoint.Spec.PodName)
		return requeueAfter, nil
	} else if !pod.DeletionTimestamp.IsZero() {
		newStatus.Phase = agentsv1alpha1.CheckpointFailed
		newStatus.CompletionTime = &now
		newStatus.Message = "Can't checkpoint Pod which is currently being deleted."
		return requeueAfter, nil
	}

	newStatus.Phase = agentsv1alpha1.CheckpointFailed
	newStatus.CompletionTime = &now
	newStatus.Message = "Common Control not implemented"
	return requeueAfter, nil
}

func (r *commonControl) EnsureCheckpointPhaseCreating(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	return 0, fmt.Errorf("not implemented")
}

func (r *commonControl) EnsureCheckpointPhaseTerminating(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	_, checkpoint, _ := args.Pod, args.Checkpoint, args.NewStatus
	var requeueAfter time.Duration
	// finalizer 不存在直接返回
	if !controllerutil.ContainsFinalizer(checkpoint, agentsv1alpha1.CheckpointFinalizer) {
		return requeueAfter, nil
	}

	_, err := utils.PatchFinalizer(ctx, r.Client, checkpoint, utils.RemoveFinalizerOpType, agentsv1alpha1.CheckpointFinalizer)
	if err != nil {
		klog.ErrorS(err, "remove checkpoint finalizer failed", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, err
	}
	klog.InfoS("remove checkpoint finalizer success", "checkpoint", klog.KObj(checkpoint))
	return requeueAfter, nil
}

func (r *commonControl) EnsureCheckpointPhaseCompleted(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	return 0, fmt.Errorf("not implemented")
}
