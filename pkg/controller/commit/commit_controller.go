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
	"encoding/json"
	"flag"
	"fmt"
	"reflect"
	"time"

	batchv1 "k8s.io/api/batch/v1"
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
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/controller/commit/core"
	"github.com/openkruise/agents/pkg/discovery"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/utils"
	commitutil "github.com/openkruise/agents/pkg/utils/commit"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

var (
	concurrentReconciles = 30
	controllerName       = "commit-controller"
	controllerKind       = agentsv1alpha1.SchemeGroupVersion.WithKind("Commit")
)

func init() {
	flag.IntVar(&concurrentReconciles, "commit-workers", concurrentReconciles, "Max concurrent workers for Commit controller.")
}

// CommitReconciler reconciles a Commit object
type CommitReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	controls map[string]core.CommitControl
}

func Add(mgr manager.Manager) error {
	if !utilfeature.DefaultFeatureGate.Enabled(features.CommitGate) || !discovery.DiscoverGVK(controllerKind) {
		return nil
	}
	commitController := &CommitReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}

	err := commitController.SetupWithManager(mgr)
	if err != nil {
		return err
	}
	controls, err := core.NewCommitControl(mgr.GetClient(), commitController.Recorder)
	if err != nil {
		return err
	}
	commitController.controls = controls
	klog.InfoS("start CommitReconciler success")
	return nil
}

// +kubebuilder:rbac:groups=agents.kruise.io,resources=commits,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agents.kruise.io,resources=commits/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.kruise.io,resources=commits/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=create;delete;get;watch;list

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Commit object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *CommitReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, err error) {
	klog.InfoS("Reconcile", "name", req.Name, "namespace", req.Namespace)
	commit := &agentsv1alpha1.Commit{}
	if err = r.Get(ctx, req.NamespacedName, commit); err != nil {
		if errors.IsNotFound(err) {
			klog.V(4).InfoS("Commit not found", "name", req.Name, "namespace", req.Namespace)
			return ctrl.Result{}, nil
		}
		klog.ErrorS(err, "Get Commit failed", "name", req.Name, "namespace", req.Namespace)
		return ctrl.Result{}, err
	}
	start := time.Now()
	defer func() {
		klog.V(4).InfoS("Reconcile finished", "name", req.Name, "namespace", req.Namespace, "uid", commit.UID, "elapsed", time.Since(start), "err", err)
	}()
	// fetch pod
	pod := &corev1.Pod{}
	err = r.Get(ctx, client.ObjectKey{Namespace: commit.Namespace, Name: commit.Spec.PodName}, pod)
	if err != nil && !errors.IsNotFound(err) {
		klog.ErrorS(err, "get pod failed", "namespace", commit.Namespace, "name", commit.Spec.PodName)
		return reconcile.Result{}, err
	} else if errors.IsNotFound(err) {
		pod = nil
	}
	newStatus := commit.Status.DeepCopy()
	// get control
	control, err := r.getControl(ctx, commit, pod)
	if err != nil {
		klog.ErrorS(err, "commit get control failed", "commit", klog.KObj(commit))
		return reconcile.Result{}, err
	}
	args := core.EnsureFuncArgs{Pod: pod, Commit: commit, NewStatus: newStatus}

	// handle delete
	if !commit.DeletionTimestamp.IsZero() {
		return r.handleCommitDelete(ctx, &args, control)
	}
	// add finalizer
	if commit.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(commit, agentsv1alpha1.CommitFinalizer) && (commit.Status.Phase != agentsv1alpha1.CommitPhaseSucceeded && commit.Status.Phase != agentsv1alpha1.CommitPhaseFailed) {
		_, err = utils.PatchFinalizer(ctx, r.Client, commit, utils.AddFinalizerOpType, agentsv1alpha1.CommitFinalizer)
		if err != nil {
			return reconcile.Result{}, err
		}
		klog.InfoS("add finalizer success", "commit", klog.KObj(commit))
	}

	switch newStatus.Phase {
	case "", agentsv1alpha1.CommitPhasePending:
		return r.handleCommitCreate(ctx, &args, control)
	case agentsv1alpha1.CommitPhaseRunning:
		return r.handleCommitRunning(ctx, &args, control)
	case agentsv1alpha1.CommitPhaseSucceeded, agentsv1alpha1.CommitPhaseFailed:
		return r.handleCommitTTL(ctx, &args, control)
	}
	return ctrl.Result{}, nil
}

// call openapi to create commit
func (r *CommitReconciler) handleCommitCreate(ctx context.Context, args *core.EnsureFuncArgs, control core.CommitControl) (ctrl.Result, error) {
	pod, commit, newStatus := args.Pod, args.Commit, args.NewStatus
	now := metav1.Now()
	klog.InfoS("handleCommitCreate", "name", commit.Name, "namespace", commit.Namespace, "uid", commit.UID)
	// if pod not found or delete
	if pod == nil || pod.DeletionTimestamp != nil {
		newStatus.Phase = agentsv1alpha1.CommitPhaseFailed
		newStatus.StartTime = &now
		newStatus.CompletionTime = &now
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Commit %s failed, pod %s not found or delete", commit.Name, commit.Spec.PodName)
		return ctrl.Result{}, r.updateCommitStatus(ctx, *newStatus, commit)
	}
	requeueAfter, err := control.EnsureCommitRunning(ctx, args)
	if err != nil {
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to create commit %s", err.Error())
		klog.ErrorS(err, "handleCommitCreate failed", "commit", klog.KObj(commit))
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCommitStatus(ctx, *newStatus, commit)
}

// handleDelete handles commit deletion
func (r *CommitReconciler) handleCommitDelete(ctx context.Context, args *core.EnsureFuncArgs, control core.CommitControl) (ctrl.Result, error) {
	commit := args.Commit
	klog.V(3).InfoS("handleCommitDelete", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID, "uid", commit.UID)
	if commit.Status.CommitID == "" {
		klog.InfoS("Commit has no commitID, just remove finalizer", "commit", klog.KObj(commit))
		_, err := utils.PatchFinalizer(ctx, r.Client, commit, utils.RemoveFinalizerOpType, agentsv1alpha1.CommitFinalizer)
		if err != nil {
			klog.ErrorS(err, "Failed to remove finalizer", "commit", klog.KObj(commit))
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
	requeueAfter, err := control.EnsureCommitDeleted(ctx, args)
	// Call provider to delete
	if err != nil {
		klog.ErrorS(err, "handleCommitDelete failed", "commit", klog.KObj(commit))
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to delete commit %s", err.Error())
		return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCommitStatus(ctx, *args.NewStatus, commit)
	}
	klog.V(3).InfoS("handleCommitDelete deleted success", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID)
	return ctrl.Result{}, nil
}

// handleTTL handles TTL expiration
func (r *CommitReconciler) handleCommitTTL(ctx context.Context, args *core.EnsureFuncArgs, control core.CommitControl) (ctrl.Result, error) {
	commit := args.Commit
	klog.InfoS("handleCommitTTL", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID, "uid", commit.UID)
	if commit.Spec.TtlAfterFinished == nil {
		return ctrl.Result{}, nil
	}
	if commit.Status.CompletionTime == nil {
		return ctrl.Result{}, nil
	}
	ttl := commit.Spec.TtlAfterFinished.Duration
	completionTime := commit.Status.CompletionTime.Time
	timeSinceCompletion := time.Since(completionTime)
	if timeSinceCompletion > ttl {
		klog.InfoS("TTL expired, deleting commit", "commit", klog.KObj(commit), "completionTime", completionTime, "ttl", ttl, "timeSinceCompletion", timeSinceCompletion)
		err := r.Delete(ctx, commit)
		return ctrl.Result{}, err
	}
	// Requeue when TTL expires
	requeueAfter := ttl - timeSinceCompletion
	klog.InfoS("handleCommitTTL requeuing for TTL check", "after", requeueAfter, "commit", klog.KObj(commit))
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *CommitReconciler) handleCommitRunning(ctx context.Context, args *core.EnsureFuncArgs, control core.CommitControl) (ctrl.Result, error) {
	commit := args.Commit
	klog.InfoS("handleCommitRunning", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID, "uid", commit.UID)
	requeueAfter, err := control.EnsureCommitUpdated(ctx, args)
	if err != nil {
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to describe commit %s", err.Error())
		return ctrl.Result{}, r.updateCommitStatus(ctx, *args.NewStatus, commit)
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, r.updateCommitStatus(ctx, *args.NewStatus, commit)
}
func (r *CommitReconciler) updateCommitStatus(ctx context.Context, newStatus agentsv1alpha1.CommitStatus, commit *agentsv1alpha1.Commit) (err error) {
	klog.InfoS("Updating commit status", "commit", klog.KObj(commit), "phase", newStatus.Phase)
	defer func() {
		if err != nil {
			klog.ErrorS(err, "Failed to update commit status", "commit", klog.KObj(commit))
		}
	}()
	if reflect.DeepEqual(commit.Status, newStatus) {
		klog.InfoS("commit status not changed", "commit", klog.KObj(commit))
		return nil
	}
	by, _ := json.Marshal(newStatus)
	patchStatus := fmt.Sprintf(`{"status":%s}`, string(by))
	rcvObject := &agentsv1alpha1.Commit{ObjectMeta: metav1.ObjectMeta{Namespace: commit.Namespace, Name: commit.Name}}
	err = r.Status().Patch(ctx, rcvObject, client.RawPatch(types.MergePatchType, []byte(patchStatus)))
	if err != nil {
		return err
	}
	return nil
}

func (r *CommitReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.Recorder = mgr.GetEventRecorderFor(controllerName)
	err := ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: concurrentReconciles,
		}).
		For(&agentsv1alpha1.Commit{}).
		Watches(&batchv1.Job{}, &enqueueRequestForJob{mgr.GetCache()}).
		Complete(r)
	return err
}
