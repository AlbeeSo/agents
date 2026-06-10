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

package checkpoint

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/checkpoint/core"
	"github.com/openkruise/agents/pkg/discovery"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/utils"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

var (
	concurrentReconciles = 30
	controllerKind       = agentsv1alpha1.SchemeGroupVersion.WithKind("Checkpoint")
)

func init() {
	flag.IntVar(&concurrentReconciles, "checkpoint-workers", concurrentReconciles, "Max concurrent workers for Checkpoint controller.")
}

// CheckpointReconciler reconciles a Commit object
type CheckpointReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	controls map[string]core.CheckpointControl
}

func Add(mgr manager.Manager) error {
	if !utilfeature.DefaultFeatureGate.Enabled(features.CheckpointGate) || !discovery.DiscoverGVK(controllerKind) {
		return nil
	}
	reconciler := &CheckpointReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("checkpoint"),
	}
	controls, err := core.NewCheckpointControl(mgr.GetClient(), reconciler.Recorder)
	if err != nil {
		return err
	}
	reconciler.controls = controls
	err = reconciler.SetupWithManager(mgr)
	if err != nil {
		return err
	}
	klog.InfoS("start CheckpointReconciler success")
	return nil
}

// +kubebuilder:rbac:groups=agents.kruise.io,resources=checkpoints,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agents.kruise.io,resources=checkpoints/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.kruise.io,resources=checkpoints/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch;update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Commit object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *CheckpointReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	klog.InfoS("Reconcile", "name", req.Name, "namespace", req.Namespace)
	checkpoint := &agentsv1alpha1.Checkpoint{}
	if err := r.Get(ctx, req.NamespacedName, checkpoint); err != nil {
		if errors.IsNotFound(err) {
			klog.V(4).InfoS("Checkpoint not found", "name", req.Name, "namespace", req.Namespace)
			return ctrl.Result{}, nil
		}
		klog.ErrorS(err, "Get Checkpoint failed", "name", req.Name, "namespace", req.Namespace)
		return ctrl.Result{}, err
	}
	start := time.Now()
	defer func() {
		klog.V(4).InfoS("Reconcile finished", "namespace", req.Namespace, "name", req.Name, "elapsed", time.Since(start), "err", err)
	}()

	// add finalizer (skip for pod-info checkpoints which have no external resources to clean up)
	if checkpoint.Labels[agentsv1alpha1.CheckpointLabelType] != agentsv1alpha1.CheckpointTypePodInfo &&
		checkpoint.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(checkpoint, agentsv1alpha1.CheckpointFinalizer) {
		_, err = utils.PatchFinalizer(ctx, r.Client, checkpoint, utils.AddFinalizerOpType, agentsv1alpha1.CheckpointFinalizer)
		if err != nil {
			klog.ErrorS(err, "update checkpoint finalizer failed", "checkpoint", klog.KObj(checkpoint))
			return reconcile.Result{}, err
		}
		klog.InfoS("add checkpoint finalizer success", "checkpoint", klog.KObj(checkpoint))
	}

	newStatus := checkpoint.Status.DeepCopy()
	newStatus.ObservedGeneration = checkpoint.Generation

	// fetch pod
	podName := ""
	if checkpoint.Spec.PodName != nil {
		podName = *checkpoint.Spec.PodName
	} else if checkpoint.Spec.SandboxName != nil {
		podName = *checkpoint.Spec.SandboxName
	}
	pod := &corev1.Pod{}
	if podName == "" {
		pod = nil
	} else {
		err = r.Get(ctx, client.ObjectKey{Namespace: checkpoint.Namespace, Name: podName}, pod)
		if err != nil && !errors.IsNotFound(err) {
			klog.ErrorS(err, "get pod failed", "namespace", checkpoint.Namespace, "name", podName)
			return reconcile.Result{}, err
		} else if errors.IsNotFound(err) {
			pod = nil
		}
	}

	// get control
	control, err := r.getControl(ctx, checkpoint, pod)
	if err != nil {
		klog.ErrorS(err, "checkpoint get control failed", "checkpoint", klog.KObj(checkpoint))
		return reconcile.Result{}, err
	}
	args := core.EnsureFuncArgs{Pod: pod, Checkpoint: checkpoint, NewStatus: newStatus}

	// deleting checkpoint
	if !checkpoint.DeletionTimestamp.IsZero() && controllerutil.ContainsFinalizer(checkpoint, agentsv1alpha1.CheckpointFinalizer) {
		newStatus.Phase = agentsv1alpha1.CheckpointTerminating
		newStatus.Message = ""
		requeueAfter, err := control.EnsureCheckpointPhaseTerminating(ctx, args)
		if err != nil {
			klog.ErrorS(err, "checkpoint EnsureCheckpointPhaseTerminating failed", "checkpoint", klog.KObj(checkpoint))
			return reconcile.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)
	}

	if checkpoint.Status.Phase == agentsv1alpha1.CheckpointSucceeded || checkpoint.Status.Phase == agentsv1alpha1.CheckpointFailed {
		requeueAfter, err := control.EnsureCheckpointPhaseCompleted(ctx, args)
		if err != nil {
			klog.ErrorS(err, "checkpoint EnsureCheckpointPhaseCompleted failed", "checkpoint", klog.KObj(checkpoint))
			return reconcile.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)
	}

	if newStatus.Phase == "" {
		newStatus.Phase = agentsv1alpha1.CheckpointPending
	}
	switch newStatus.Phase {
	case agentsv1alpha1.CheckpointPending:
		now := metav1.Now()
		// if pod not found
		if pod == nil {
			newStatus.Phase = agentsv1alpha1.CheckpointFailed
			newStatus.CompletionTime = &now
			newStatus.Message = fmt.Sprintf("Pod(%s/%s) Not Found", checkpoint.Namespace, podName)
			r.Recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
			return ctrl.Result{}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)
		} else if !pod.DeletionTimestamp.IsZero() {
			newStatus.Phase = agentsv1alpha1.CheckpointFailed
			newStatus.CompletionTime = &now
			newStatus.Message = "Can't checkpoint Pod which is currently being deleted."
			r.Recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
			return ctrl.Result{}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)
		}
		// Pod-info checkpoints: build delta and succeed immediately
		if checkpoint.Labels[agentsv1alpha1.CheckpointLabelType] == agentsv1alpha1.CheckpointTypePodInfo {
			if err := r.ensurePodInfoCheckpoint(ctx, checkpoint, pod, newStatus); err != nil {
				klog.ErrorS(err, "ensurePodInfoCheckpoint failed", "checkpoint", klog.KObj(checkpoint))
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)
		}
		// create checkpoint
		requeueAfter, err := control.EnsureCheckpointPhasePending(ctx, args)
		if err != nil {
			klog.ErrorS(err, "EnsureCheckpointPhasePending failed", "checkpoint", klog.KObj(checkpoint))
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)

	case agentsv1alpha1.CheckpointCreating:
		requeueAfter, err := control.EnsureCheckpointPhaseCreating(ctx, args)
		if err != nil {
			klog.ErrorS(err, "EnsureCheckpointPhaseCreating failed", "checkpoint", klog.KObj(checkpoint))
			return ctrl.Result{}, err
		}
		if newStatus.Phase == agentsv1alpha1.CheckpointSucceeded {
			r.Recorder.Eventf(checkpoint, corev1.EventTypeNormal, "CheckpointSuccess", "Checkpoint Pod(%s) Success", podName)
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCheckpointStatus(ctx, *newStatus, checkpoint)

	}
	klog.InfoS("checkpoint status phase is invalid", "checkpoint", checkpoint, "phase", checkpoint.Status.Phase)
	return ctrl.Result{}, nil
}

func (r *CheckpointReconciler) updateCheckpointStatus(ctx context.Context, newStatus agentsv1alpha1.CheckpointStatus, checkpoint *agentsv1alpha1.Checkpoint) error {
	if !inconsistentStatus(checkpoint, newStatus) {
		return nil
	}

	by, _ := json.Marshal(newStatus)
	patchStatus := fmt.Sprintf(`{"status":%s}`, string(by))
	rcvObject := &agentsv1alpha1.Checkpoint{ObjectMeta: metav1.ObjectMeta{Namespace: checkpoint.Namespace, Name: checkpoint.Name}}
	err := r.Status().Patch(ctx, rcvObject, client.RawPatch(types.MergePatchType, []byte(patchStatus)))
	if err != nil {
		klog.ErrorS(err, "update checkpoint status failed", "checkpoint", klog.KObj(checkpoint))
		return err
	}
	klog.InfoS("update checkpoint status success", "checkpoint", klog.KObj(checkpoint), "status", utils.DumpJson(newStatus))
	return nil
}

func inconsistentStatus(checkpoint *agentsv1alpha1.Checkpoint, status agentsv1alpha1.CheckpointStatus) bool {
	return status.ObservedGeneration > checkpoint.Status.ObservedGeneration ||
		status.Phase != checkpoint.Status.Phase ||
		status.Message != checkpoint.Status.Message ||
		status.CheckpointId != checkpoint.Status.CheckpointId
}

// SetupWithManager sets up the controller with the Manager.
func (r *CheckpointReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrentReconciles}).
		For(&agentsv1alpha1.Checkpoint{}).
		Named("checkpoint").
		Watches(&agentsv1alpha1.Checkpoint{}, &handler.EnqueueRequestForObject{}).
		Complete(r)
}

// ensurePodInfoCheckpoint handles pod-info type checkpoints by building
// the pod template delta and marking the checkpoint as succeeded.
func (r *CheckpointReconciler) ensurePodInfoCheckpoint(ctx context.Context, checkpoint *agentsv1alpha1.Checkpoint, pod *corev1.Pod, newStatus *agentsv1alpha1.CheckpointStatus) error {
	now := metav1.Now()

	if checkpoint.Spec.SandboxName == nil {
		newStatus.Phase = agentsv1alpha1.CheckpointFailed
		newStatus.CompletionTime = &now
		newStatus.Message = "spec.sandboxName is required for pod-info checkpoints"
		r.Recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
		return nil
	}

	sandbox := &agentsv1alpha1.Sandbox{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: checkpoint.Namespace, Name: *checkpoint.Spec.SandboxName}, sandbox); err != nil {
		if errors.IsNotFound(err) {
			newStatus.Phase = agentsv1alpha1.CheckpointFailed
			newStatus.CompletionTime = &now
			newStatus.Message = fmt.Sprintf("Sandbox(%s/%s) Not Found", checkpoint.Namespace, *checkpoint.Spec.SandboxName)
			r.Recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
			return nil
		}
		return err
	}

	delta, err := BuildPodTemplateDelta(pod, sandbox)
	if err != nil {
		newStatus.Phase = agentsv1alpha1.CheckpointFailed
		newStatus.CompletionTime = &now
		newStatus.Message = fmt.Sprintf("Failed to build pod template delta: %v", err)
		r.Recorder.Eventf(checkpoint, corev1.EventTypeWarning, "CheckpointFailed", newStatus.Message)
		return nil
	}

	newStatus.Phase = agentsv1alpha1.CheckpointSucceeded
	newStatus.CompletionTime = &now
	newStatus.PodTemplateDelta = delta
	r.Recorder.Eventf(checkpoint, corev1.EventTypeNormal, "CheckpointSuccess", "Pod-info checkpoint completed for sandbox %s", *checkpoint.Spec.SandboxName)
	klog.InfoS("pod-info checkpoint succeeded", "checkpoint", klog.KObj(checkpoint), "sandbox", *checkpoint.Spec.SandboxName)
	return nil
}
