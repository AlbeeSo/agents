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

	commitutil "github.com/openkruise/agents/pkg/utils/commit"
	"github.com/openkruise/agents/pkg/utils/provider"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
)

var (
	concurrentReconciles      = 30
	defaultCommitPollInterval = 20 * time.Second
	controllerName            = "commit-controller"
	NewProviderFunc           = provider.NewProvider
)

func init() {
	flag.IntVar(&concurrentReconciles, "commit-workers", concurrentReconciles, "Max concurrent workers for Commit controller.")
	flag.DurationVar(&defaultCommitPollInterval, "commit-poll-interval", defaultCommitPollInterval, "Default commit poll interval.")
}

// CommitReconciler reconciles a Commit object
type CommitReconciler struct {
	client.Client
	Scheme          *runtime.Scheme
	Recorder        record.EventRecorder
	Provider        provider.Provider
	pollingInterval time.Duration
}

func Add(mgr manager.Manager) error {
	provider, err := NewProviderFunc()
	if err != nil {
		return err
	}
	commitController := &CommitReconciler{
		Client:          mgr.GetClient(),
		Scheme:          mgr.GetScheme(),
		pollingInterval: defaultCommitPollInterval,
		Provider:        provider,
	}
	err = commitController.SetupWithManager(mgr)
	if err != nil {
		return err
	}
	klog.InfoS("start CommitReconciler success", "pollingInterval", commitController.pollingInterval)
	return nil
}

// +kubebuilder:rbac:groups=agents.kruise.io,resources=commits,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agents.kruise.io,resources=commits/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.kruise.io,resources=commits/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create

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
	if err := r.Get(ctx, req.NamespacedName, commit); err != nil {
		if errors.IsNotFound(err) {
			klog.V(4).InfoS("Commit not found", "name", req.Name, "namespace", req.Namespace)
			return ctrl.Result{}, nil
		}
		klog.V(4).ErrorS(err, "Get Commit failed", "name", req.Name, "namespace", req.Namespace)
		return ctrl.Result{}, err
	}
	start := time.Now()
	defer func() {
		klog.V(4).InfoS("Reconcile finished", "name", req.Name, "namespace", req.Namespace, "instanceID", commit.Annotations[utils.PodAnnotationAcsInstanceId], "elapsed", time.Since(start), "err", err)
	}()
	// handle delete
	if !commit.DeletionTimestamp.IsZero() {
		return r.handleCommitDelete(ctx, commit)
	}
	if commit.Status.Phase == "" {
		newStatus := commit.Status.DeepCopy()
		newStatus.Phase = agentsv1alpha1.CommitPending
		err = r.updateCommitStatus(ctx, *newStatus, commit)
		if err != nil {
			//  fast retry
			return ctrl.Result{}, err
		}
	}
	// add finalizer
	if commit.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(commit, agentsv1alpha1.CommitFinalizer) && (commit.Status.Phase != agentsv1alpha1.CommitSucceeded && commit.Status.Phase != agentsv1alpha1.CommitFailed) {
		err = utils.PatchFinalizer(r.Client, commit, utils.AddFinalizerOpType, agentsv1alpha1.CommitFinalizer)
		if err != nil {
			// fast retry
			return reconcile.Result{}, err
		}
	}
	switch commit.Status.Phase {
	case agentsv1alpha1.CommitSucceeded, agentsv1alpha1.CommitFailed:
		return r.handleCommitTTL(ctx, commit)
	case "", agentsv1alpha1.CommitPending:
		return r.handleCommitCreate(ctx, commit)
	case agentsv1alpha1.CommitRunning:
		return r.handleCommitRunning(ctx, commit)
	}
	return ctrl.Result{}, nil
}

// call openapi to create commit
func (r *CommitReconciler) handleCommitCreate(ctx context.Context, commit *agentsv1alpha1.Commit) (ctrl.Result, error) {
	klog.InfoS("handleCommitCreate", "name", commit.Name, "namespace", commit.Namespace, "phase", commit.Status.Phase, "instanceID", commit.Annotations[utils.PodAnnotationAcsInstanceId])
	if commit.Annotations[utils.PodAnnotationAcsInstanceId] == "" {
		// get pod
		pod := &corev1.Pod{}
		err := r.Get(ctx, types.NamespacedName{
			Name:      commit.Spec.PodName,
			Namespace: commit.Namespace,
		}, pod)
		if err != nil {
			return ctrl.Result{}, err
		}
		if commit.Annotations == nil {
			commit.Annotations = map[string]string{}
		}
		commit.Annotations[utils.PodAnnotationAcsInstanceId] = pod.Annotations[utils.PodAnnotationAcsInstanceId]
	}
	now := metav1.Now()
	newStatus := commit.Status.DeepCopy()
	newStatus.StartTime = &now
	commitID, err := r.Provider.CreateCommit(ctx, commit)
	if err != nil {
		// recored event
		retry, newErr := commitutil.ErrorNeedRetry(err)
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to create commit %s", newErr.Error())
		// requeue for retry
		if retry {
			return ctrl.Result{RequeueAfter: r.pollingInterval}, nil
		} else {
			// failed
			newStatus.Phase = agentsv1alpha1.CommitFailed
			newStatus.CompletionTime = &now
		}
	} else {
		newStatus.Phase = agentsv1alpha1.CommitRunning
		newStatus.CommitID = commitID
	}
	err = r.updateCommitStatus(ctx, *newStatus, commit)
	if err != nil {
		//  fast retry
		return ctrl.Result{}, err
	}
	// requeue for continue handler
	return ctrl.Result{RequeueAfter: r.pollingInterval}, nil
}

// handleDelete handles commit deletion
func (r *CommitReconciler) handleCommitDelete(ctx context.Context, commit *agentsv1alpha1.Commit) (ctrl.Result, error) {
	klog.V(4).InfoS("handleCommitDelete", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID, "instanceID", commit.Annotations[utils.PodAnnotationAcsInstanceId])
	if commit.Status.CommitID == "" {
		klog.InfoS("Commit has no commitID, just remove finalizer", "commit", klog.KObj(commit))
		err := utils.PatchFinalizer(r.Client, commit, utils.RemoveFinalizerOpType, agentsv1alpha1.CommitFinalizer)
		if err != nil {
			klog.ErrorS(err, "Failed to remove finalizer", "commit", klog.KObj(commit))
			return ctrl.Result{RequeueAfter: r.pollingInterval}, nil
		}
		return ctrl.Result{}, nil
	}
	// Call provider to delete
	if err := r.Provider.DeleteCommit(ctx, commit); err != nil {
		retry, newErr := commitutil.ErrorNeedRetry(err)
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to delete commit %s", newErr.Error())
		if retry {
			return ctrl.Result{RequeueAfter: r.pollingInterval}, nil
		}
	}
	err := utils.PatchFinalizer(r.Client, commit, utils.RemoveFinalizerOpType, agentsv1alpha1.CommitFinalizer)
	if err != nil {
		klog.ErrorS(err, "Failed to remove finalizer", "commit", klog.KObj(commit))
		return ctrl.Result{RequeueAfter: r.pollingInterval}, nil
	}
	klog.V(4).InfoS("Commit deleted success", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID)
	return ctrl.Result{}, nil
}

// handleTTL handles TTL expiration
func (r *CommitReconciler) handleCommitTTL(ctx context.Context, commit *agentsv1alpha1.Commit) (ctrl.Result, error) {
	klog.InfoS("handleCommitTTL", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID, "instanceID", commit.Annotations[utils.PodAnnotationAcsInstanceId])
	if commit.Spec.Ttl == nil {
		return ctrl.Result{}, nil
	}
	if commit.Status.CompletionTime == nil {
		return ctrl.Result{}, nil
	}
	ttl := commit.Spec.Ttl.Duration
	completionTime := commit.Status.CompletionTime.Time
	timeSinceCompletion := time.Since(completionTime)
	if timeSinceCompletion > ttl {
		klog.InfoS("TTL expired, deleting commit", "commit", klog.KObj(commit), "completionTime", completionTime, "ttl", ttl, "timeSinceCompletion", timeSinceCompletion)
		err := r.Delete(ctx, commit)
		return ctrl.Result{}, err
	}
	// Requeue when TTL expires
	requeueAfter := ttl - timeSinceCompletion
	klog.InfoS("Requeuing for TTL check", "after", requeueAfter, "commit", klog.KObj(commit))
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *CommitReconciler) handleCommitRunning(ctx context.Context, commit *agentsv1alpha1.Commit) (ctrl.Result, error) {
	klog.InfoS("handleCommitRunning", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID, "instanceID", commit.Annotations[utils.PodAnnotationAcsInstanceId])
	remoteCommit, err := r.Provider.DescribeCommit(ctx, commit)
	newStatus := commit.Status.DeepCopy()
	if err != nil {
		retry, newErr := commitutil.ErrorNeedRetry(err)
		r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to describe commit %s", newErr.Error())
		if retry {
			return ctrl.Result{RequeueAfter: r.pollingInterval}, err
		} else {
			// failed
			newStatus.Phase = agentsv1alpha1.CommitFailed
			now := metav1.Now()
			newStatus.CompletionTime = &now
		}
	} else {
		newStatus = &remoteCommit.Status
	}
	err = r.updateCommitStatus(ctx, *newStatus, commit)
	if err != nil {
		klog.ErrorS(err, "Failed to update commit status", "commit", klog.KObj(commit))
		return ctrl.Result{}, err
	}
	if newStatus.Phase == agentsv1alpha1.CommitRunning {
		klog.V(4).InfoS("Commit still running, requeuing", "after", r.pollingInterval)
		return ctrl.Result{RequeueAfter: r.pollingInterval}, nil
	}
	klog.InfoS("Commit completed,requeue for ttl", "commit", klog.KObj(commit), "phase", remoteCommit.Status.Phase)
	return ctrl.Result{RequeueAfter: r.pollingInterval}, nil

}
func (r *CommitReconciler) updateCommitStatus(ctx context.Context, newStatus agentsv1alpha1.CommitStatus, commit *agentsv1alpha1.Commit) error {
	if reflect.DeepEqual(commit.Status, newStatus) {
		klog.V(4).InfoS("commit status not changed", "commit", klog.KObj(commit))
		return nil
	}
	by, _ := json.Marshal(newStatus)
	patchStatus := fmt.Sprintf(`{"status":%s}`, string(by))
	rcvObject := &agentsv1alpha1.Commit{ObjectMeta: metav1.ObjectMeta{Namespace: commit.Namespace, Name: commit.Name}}
	err := r.Status().Patch(context.TODO(), rcvObject, client.RawPatch(types.MergePatchType, []byte(patchStatus)))
	if err != nil {
		return err
	}
	klog.InfoS("Updated commit status", "commit", klog.KObj(commit), "phase", newStatus.Phase)
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *CommitReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.Recorder = mgr.GetEventRecorderFor(controllerName)
	err := ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: concurrentReconciles,
		}).
		For(&agentsv1alpha1.Commit{}, builder.WithPredicates(CommitPredicate{})).
		Named(controllerName).
		Complete(r)
	if err != nil {
		return err
	}
	return nil
}
