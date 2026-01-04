package core

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	"github.com/openkruise/agents/pkg/utils/provider"
)

const AcsControlName = "acs"

type acsControl struct {
	client.Client
	recorder record.EventRecorder
	provider provider.Provider
}

func newAcsControl(c client.Client, r record.EventRecorder) (CheckpointControl, error) {
	provider, err := provider.NewProvider()
	if err != nil {
		return nil, err
	}
	return &acsControl{Client: c, provider: provider, recorder: r}, nil
}

func (r *acsControl) EnsureCheckpointPhasePending(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	pod, checkpoint, newStatus := args.Pod, args.Checkpoint, args.NewStatus
	var requeueAfter time.Duration

	// 如果 mode 不存在首先在 checkpoint patch 上
	if _, ok := checkpoint.Annotations[CheckpointAnnotationModeKey]; !ok {
		clone := checkpoint.DeepCopy()
		if clone.Annotations == nil {
			clone.Annotations = map[string]string{}
		}
		patch := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, CheckpointAnnotationModeKey, AcsControlName)
		rcvObject := &agentsv1alpha1.Checkpoint{ObjectMeta: metav1.ObjectMeta{Namespace: checkpoint.Namespace, Name: checkpoint.Name}}
		err := r.Patch(ctx, rcvObject, client.RawPatch(types.MergePatchType, []byte(patch)))
		if err != nil {
			klog.ErrorS(err, "patch annotations failed", "checkpoint", klog.KObj(checkpoint))
			return requeueAfter, err
		}
		klog.InfoS("patch checkpoint annotations[agents.kruise.io/checkpoint-mode]=acs success", "checkpoint", klog.KObj(checkpoint))
	}

	now := metav1.Now()
	if pod.Annotations[utils.PodAnnotationEnablePaused] != "true" {
		newStatus.Phase = agentsv1alpha1.CheckpointFailed
		newStatus.CompletionTime = &now
		newStatus.Message = fmt.Sprintf("pod(%s) annotations[%s] must be 'true'", pod.Name, utils.PodAnnotationEnablePaused)
		r.recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
		return requeueAfter, nil
	}

	// create checkpoint
	acsId := pod.Annotations[utils.PodAnnotationAcsInstanceId]
	checkpointId, resp, err := r.provider.CreateCheckpoint(ctx, checkpoint, acsId)
	if err != nil {
		klog.ErrorS(err, "CreateCheckpoint failed", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, err
	} else if resp != nil {
		r.recorder.Eventf(checkpoint, corev1.EventTypeWarning, resp.Reason, resp.Message)
		return requeueAfter, errors.New(resp.Message)
	} else if checkpointId == "" {
		err = fmt.Errorf("checkpointId can't be empty")
		klog.ErrorS(err, "CreateCheckpoint failed", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, err
	}

	newStatus.Phase = agentsv1alpha1.CheckpointCreating
	newStatus.CheckpointId = checkpointId
	return requeueAfter, nil
}

func (r *acsControl) EnsureCheckpointPhaseCreating(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	_, checkpoint, newStatus := args.Pod, args.Checkpoint, args.NewStatus
	var requeueAfter time.Duration

	now := metav1.Now()
	if newStatus.CheckpointId == "" {
		newStatus.Phase = agentsv1alpha1.CheckpointFailed
		newStatus.CompletionTime = &now
		newStatus.Message = "checkpoint.status.checkpointId can't be empty"
		r.recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
	}

	remoteCheckpoint, resp, err := r.provider.DescribeCheckpoint(ctx, checkpoint)
	if err != nil {
		klog.ErrorS(err, "DescribeCheckpoint failed", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, err
	} else if resp != nil {
		r.recorder.Eventf(checkpoint, corev1.EventTypeWarning, resp.Reason, resp.Message)
		return requeueAfter, errors.New(resp.Message)
	}

	newStatus.Phase = remoteCheckpoint.Status.Phase
	newStatus.Message = remoteCheckpoint.Status.Message
	newStatus.CompletionTime = remoteCheckpoint.Status.CompletionTime
	if newStatus.Phase == agentsv1alpha1.CheckpointCreating {
		// 1s 后重新reconcile
		requeueAfter = time.Second
		return requeueAfter, nil
	}
	return requeueAfter, nil
}

func (r *acsControl) EnsureCheckpointPhaseTerminating(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	_, checkpoint, _ := args.Pod, args.Checkpoint, args.NewStatus
	var requeueAfter time.Duration
	// checkpointId 不存在
	if checkpoint.Status.CheckpointId == "" {
		_, err := utils.PatchFinalizer(ctx, r.Client, checkpoint, utils.RemoveFinalizerOpType, agentsv1alpha1.CheckpointFinalizer)
		if err != nil {
			klog.ErrorS(err, "remove checkpoint finalizer failed", "checkpoint", klog.KObj(checkpoint))
			return requeueAfter, err
		}
		klog.InfoS("remove checkpoint finalizer success", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, nil
	}

	// Call provider to delete
	resp, err := r.provider.DeleteCheckpoint(ctx, checkpoint)
	if err != nil {
		klog.ErrorS(err, "DeleteCheckpoint failed", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, err
	} else if resp != nil {
		r.recorder.Eventf(checkpoint, corev1.EventTypeWarning, resp.Reason, resp.Message)
		return requeueAfter, errors.New(resp.Message)
	}

	klog.InfoS("DeleteCheckpoint success", "checkpoint", klog.KObj(checkpoint))
	_, err = utils.PatchFinalizer(ctx, r.Client, checkpoint, utils.RemoveFinalizerOpType, agentsv1alpha1.CheckpointFinalizer)
	if err != nil {
		klog.ErrorS(err, "remove checkpoint finalizer failed", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, err
	}
	klog.InfoS("remove checkpoint finalizer success", "checkpoint", klog.KObj(checkpoint))
	return requeueAfter, nil
}

func (r *acsControl) EnsureCheckpointPhaseCompleted(ctx context.Context, args EnsureFuncArgs) (time.Duration, error) {
	_, checkpoint, _ := args.Pod, args.Checkpoint, args.NewStatus
	var requeueAfter time.Duration

	if checkpoint.Spec.TtlAfterFinished == nil || checkpoint.Status.CompletionTime == nil {
		return requeueAfter, nil
	}
	ttl, err := utils.ParseDuration(*checkpoint.Spec.TtlAfterFinished)
	if err != nil {
		klog.ErrorS(err, "ParseDuration checkpoint ttlAfterFinished failed", checkpoint, klog.KObj(checkpoint))
		return requeueAfter, nil
	}

	completionTime := checkpoint.Status.CompletionTime.Time
	timeSinceCompletion := time.Since(completionTime)
	if timeSinceCompletion > ttl {
		klog.InfoS("TTL expired, deleting checkpoint", "checkpoint", klog.KObj(checkpoint), "completionTime", completionTime, "ttl", ttl, "timeSinceCompletion", timeSinceCompletion)
		if err := r.Delete(ctx, checkpoint); err != nil {
			klog.ErrorS(err, "Delete checkpoint failed", "checkpoint", klog.KObj(checkpoint))
			return requeueAfter, err
		}
		klog.InfoS("Delete checkpoint success", "checkpoint", klog.KObj(checkpoint))
		return requeueAfter, nil
	}
	// Requeue when TTL expires
	requeueAfter = ttl - timeSinceCompletion
	return requeueAfter, nil
}
