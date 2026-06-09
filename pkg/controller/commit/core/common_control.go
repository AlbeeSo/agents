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
	"fmt"
	"sort"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentsapiv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	jobutil "github.com/openkruise/agents/pkg/job"
	"github.com/openkruise/agents/pkg/utils"
)

const CommonControlName = "common"

type commonControl struct {
	client.Client
	Recorder record.EventRecorder
}

func newCommonControl(c client.Client, record record.EventRecorder) (CommitControl, error) {
	return &commonControl{Client: c, Recorder: record}, nil
}

func (r *commonControl) EnsureCommitRunning(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error) {
	pod, commit := args.Pod, args.Commit
	var requeueAfter time.Duration

	klog.InfoS("EnsureCommitRunning CreateCommit", "name", commit.Name, "namespace", commit.Namespace, "phase", commit.Status.Phase)

	if _, ok := commit.Annotations[utils.CommitAnnotationModeKey]; !ok {
		patch := fmt.Sprintf(`{"metadata":{"annotations":{"%s":"%s"}}}`, utils.CommitAnnotationModeKey, CommonControlName)
		rcvObject := &agentsapiv1alpha1.Commit{ObjectMeta: metav1.ObjectMeta{Namespace: commit.Namespace, Name: commit.Name}}
		err := r.Patch(ctx, rcvObject, client.RawPatch(types.MergePatchType, []byte(patch)))
		if err != nil {
			klog.ErrorS(err, "patch annotations failed", "commit", klog.KObj(commit))
			return requeueAfter, err
		}
		klog.InfoS("patch commit annotations[agents.kruise.io/commit-mode]=common success", "commit", klog.KObj(commit))
	}

	jobPods, err := r.listCRJobPods(ctx, commit)
	if err != nil {
		return requeueAfter, fmt.Errorf("failed to list commit job pods: %w", err)
	}
	if len(jobPods.Items) > 0 {
		klog.InfoS("commit job pod already exists, ignore", "commit", klog.KObj(commit))
		return requeueAfter, nil
	}
	err = r.applyCommitJob(ctx, commit, pod)
	if err != nil {
		klog.ErrorS(err, "EnsureCommitRunning failed", "commit", klog.KObj(commit))
		now := metav1.Now()
		args.NewStatus.StartTime = &now
		args.NewStatus.Phase = agentsapiv1alpha1.CommitPhaseFailed
		args.NewStatus.CompletionTime = &now
		return requeueAfter, err
	}
	commitId := commit.Name
	now := metav1.Now()
	args.NewStatus.StartTime = &now
	args.NewStatus.Phase = agentsapiv1alpha1.CommitPhaseRunning
	args.NewStatus.CommitID = commitId
	return requeueAfter, nil
}

func (r *commonControl) EnsureCommitUpdated(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error) {
	commit := args.Commit
	var requeueAfter time.Duration
	klog.InfoS("EnsureCommitUpdated", "commit", klog.KObj(commit), "commitID", commit.Status.CommitID)
	job := new(batchv1.Job)
	jobKey := client.ObjectKey{Namespace: commit.Namespace, Name: jobutil.MakeJobName(string(commit.UID))}
	err := r.Client.Get(ctx, jobKey, job)
	if err != nil {
		if errors.IsNotFound(err) {
			klog.InfoS("Job not found, deleting commit", "commit", klog.KObj(commit))
			now := metav1.Now()
			args.NewStatus.Phase = agentsapiv1alpha1.CommitPhaseFailed
			args.NewStatus.CompletionTime = &now
			return requeueAfter, err
		}
		return requeueAfter, fmt.Errorf("failed to get job: %w", err)
	}
	done, success := jobutil.IsJobCompleted(job)
	klog.InfoS("job status", "job", klog.KObj(job), "commit", klog.KObj(commit), "success", success)
	if done {
		phase := agentsapiv1alpha1.CommitPhaseSucceeded
		if !success {
			phase = agentsapiv1alpha1.CommitPhaseFailed
		}
		condition := r.getLatestJobPodExitCode(ctx, commit)
		if condition != nil {
			args.NewStatus.Conditions = append(args.NewStatus.Conditions, *condition)
		}
		args.NewStatus.Phase = phase
		now := metav1.NewTime(time.Now())
		args.NewStatus.CompletionTime = &now
	}
	return requeueAfter, nil
}

func (r *commonControl) EnsureCommitDeleted(ctx context.Context, args *EnsureFuncArgs) (time.Duration, error) {
	commit := args.Commit
	var requeueAfter time.Duration
	klog.InfoS("EnsureCommitDeleted success", "commit", klog.KObj(commit))
	_, err := utils.PatchFinalizer(ctx, r.Client, commit, utils.RemoveFinalizerOpType, agentsapiv1alpha1.CommitFinalizer)
	if err != nil {
		klog.ErrorS(err, "remove commit finalizer failed", ")", klog.KObj(commit))
		return requeueAfter, err
	}
	klog.InfoS("remove commit finalizer success", ")", klog.KObj(commit))
	return requeueAfter, nil
}

func (r *commonControl) applyCommitJob(ctx context.Context, commit *agentsapiv1alpha1.Commit, pod *corev1.Pod) error {
	job, err := (&jobutil.JobGenerator{Commit: commit, Pod: pod}).GenerateCommitJob()
	if err != nil {
		return fmt.Errorf("failed to generate CR job, err %v", err)
	}
	if err := r.Client.Create(ctx, job); err != nil {
		if errors.IsAlreadyExists(err) {
			klog.InfoS("Job already exists, ignore", "namespace", job.Namespace, "jobName", job.Name, "commitName", commit.Name)
			return nil
		}
		return fmt.Errorf("failed to create job: %w", err)
	}
	klog.InfoS("created Job", "job", klog.KObj(job), "commit", klog.KObj(commit))

	return nil
}
func (r *commonControl) listCRJobPods(
	ctx context.Context,
	commit *agentsapiv1alpha1.Commit) (jobPods *corev1.PodList, err error) {
	jobPods = new(corev1.PodList)
	matchingLabels := client.MatchingLabels{
		jobutil.LabelCommitUID: string(commit.UID),
	}
	if err = r.Client.List(ctx, jobPods, client.InNamespace(commit.Namespace), matchingLabels); err != nil {
		return nil, err
	}
	return jobPods, nil
}

func (r *commonControl) getLatestJobPodExitCode(
	ctx context.Context,
	commit *agentsapiv1alpha1.Commit) *metav1.Condition {

	jobPods, err := r.listCRJobPods(ctx, commit)
	if err != nil {
		klog.ErrorS(err, "list job pods failed", "commit", klog.KObj(commit))
		return nil
	}
	if jobPods == nil || len(jobPods.Items) == 0 {
		klog.InfoS("job pods not found", "commit", klog.KObj(commit))
		return nil
	}
	// sort by  CreationTimestamp
	sort.Slice(jobPods.Items, func(i, j int) bool {
		return jobPods.Items[i].CreationTimestamp.After(jobPods.Items[j].CreationTimestamp.Time)
	})
	latestPod := jobPods.Items[0]
	condition := jobutil.GetCommitCondition(&latestPod)
	return condition
}
