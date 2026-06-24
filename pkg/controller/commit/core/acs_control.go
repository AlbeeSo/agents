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
	"flag"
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
	commitutil "github.com/openkruise/agents/pkg/utils/commit"
	"github.com/openkruise/agents/pkg/utils/provider"
)

const AcsControlName = "acs"

var (
	defaultCommitPollInterval = 20 * time.Second
)

func init() {
	flag.DurationVar(&defaultCommitPollInterval, "commit-poll-interval", defaultCommitPollInterval, "Default commit poll interval.")
	RegisterCommitControl(CommitControlFactory{
		Name:     AcsControlName,
		Required: false, // optional: depends on provider availability
		New:      newAcsControl,
	})
}

type acsControl struct {
	client.Client
	Recorder record.EventRecorder
	Provider provider.Provider
}

func newAcsControl(c client.Client, recorder record.EventRecorder) (CommitControl, error) {
	p, err := provider.NewProvider()
	if err != nil {
		return nil, err
	}
	return &acsControl{Client: c, Provider: p, Recorder: recorder}, nil
}

func (r *acsControl) EnsureCommitRunning(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error) {
	pod, commit := args.Pod, args.Commit
	var requeueAfter time.Duration
	if _, ok := commit.Annotations[utils.CommitAnnotationModeKey]; !ok {
		patch := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, utils.CommitAnnotationModeKey, AcsControlName)
		rcvObject := &agentsv1alpha1.Commit{ObjectMeta: metav1.ObjectMeta{Namespace: commit.Namespace, Name: commit.Name}}
		if err := r.Patch(ctx, rcvObject, client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
			klog.ErrorS(err, "patch annotations failed", "commit", klog.KObj(commit))
			return requeueAfter, err
		}
		klog.InfoS("patch commit annotations[agents.kruise.io/commit-mode]=acs success", "commit", klog.KObj(commit))
	}
	if commit.Annotations[utils.PodAnnotationAcsInstanceId] == "" {
		commit.Annotations[utils.PodAnnotationAcsInstanceId] = pod.Annotations[utils.PodAnnotationAcsInstanceId]
	}
	commitId, err := r.Provider.CreateCommit(ctx, commit)
	if err != nil {
		klog.ErrorS(err, "EnsureCommitRunning failed", "commit", klog.KObj(commit))
		retry, newErr := commitutil.ErrorNeedRetry(err)
		if !retry {
			r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to create commit %s", newErr.Error())
			now := metav1.Now()
			args.NewStatus.Phase = agentsv1alpha1.CommitPhaseFailed
			args.NewStatus.CompletionTime = &now
			return requeueAfter, nil
		}
		return requeueAfter, err
	}
	args.NewStatus.Phase = agentsv1alpha1.CommitPhaseRunning
	args.NewStatus.CommitID = commitId
	now := metav1.Now()
	args.NewStatus.StartTime = &now
	return requeueAfter, nil
}

func (r *acsControl) EnsureCommitUpdated(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error) {
	commit := args.Commit
	var requeueAfter time.Duration
	remoteCommit, err := r.Provider.DescribeCommit(ctx, commit)
	if err != nil {
		klog.ErrorS(err, "EnsureCommitUpdated failed", "commit", klog.KObj(commit))
		retry, newErr := commitutil.ErrorNeedRetry(err)
		if !retry {
			r.Recorder.Eventf(commit, corev1.EventTypeWarning, commitutil.EventCommitFailed, "Failed to get commit %s", newErr.Error())
			now := metav1.Now()
			args.NewStatus.Phase = agentsv1alpha1.CommitPhaseFailed
			args.NewStatus.CompletionTime = &now
			return requeueAfter, nil
		}
		return requeueAfter, err
	}
	args.NewStatus = &remoteCommit.Status
	if remoteCommit.Status.Phase == agentsv1alpha1.CommitPhaseRunning {
		return defaultCommitPollInterval, nil
	}
	return requeueAfter, nil
}

func (r *acsControl) EnsureCommitDeleted(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error) {
	commit := args.Commit
	var requeueAfter time.Duration

	// Call provider to delete
	if err := r.Provider.DeleteCommit(ctx, commit); err != nil {
		klog.ErrorS(err, "EnsureCommitDeleted failed", "commit", klog.KObj(commit))
		retry, newErr := commitutil.ErrorNeedRetry(err)
		if !retry {
			klog.ErrorS(newErr, "EnsureCommitDeleted failed", "commit", klog.KObj(commit))
			return requeueAfter, nil
		}
		return requeueAfter, newErr
	}
	klog.InfoS("EnsureCommitDeleted success", "commit", klog.KObj(commit))
	_, err := utils.PatchFinalizer(ctx, r.Client, commit, utils.RemoveFinalizerOpType, agentsv1alpha1.CommitFinalizer)
	if err != nil {
		klog.ErrorS(err, "remove commit finalizer failed", klog.KObj(commit))
		return requeueAfter, err
	}
	klog.InfoS("remove commit finalizer success", klog.KObj(commit))
	return requeueAfter, nil
}
