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

package validating

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/openkruise/agents/pkg/discovery"
	"github.com/openkruise/agents/pkg/features"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
	commitutil "github.com/openkruise/agents/pkg/utils/commit"
	"github.com/openkruise/agents/pkg/utils/fieldindex"
)

var (
	controllerKind = agentsv1alpha1.SchemeGroupVersion.WithKind("Commit")
)

type CommitValidatingHandler struct {
	Client  client.Client
	Decoder admission.Decoder
	MaxTtl  time.Duration
}

// +kubebuilder:webhook:path=/validate-commit,mutating=false,failurePolicy=fail,sideEffects=None,admissionReviewVersions=v1;v1beta1,groups=agents.kruise.io,resources=commits,verbs=create,versions=v1alpha1,name=v-cmt.kb.io

func (h *CommitValidatingHandler) Path() string {
	return "/validate-commit"
}

func (h *CommitValidatingHandler) Enabled() bool {
	if !utilfeature.DefaultFeatureGate.Enabled(features.CommitGate) || !discovery.DiscoverGVK(controllerKind) {
		return false
	}
	return true
}

func (h *CommitValidatingHandler) Handle(ctx context.Context, req admission.Request) admission.Response {
	obj := &agentsv1alpha1.Commit{}
	err := h.Decoder.Decode(req, obj)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	var errList field.ErrorList
	errList = append(errList, h.validatePod(ctx, obj, field.NewPath("spec"))...)
	errList = append(errList, h.validateCreate(ctx, obj, field.NewPath("spec"))...)
	if len(errList) > 0 {
		return admission.Errored(http.StatusUnprocessableEntity, errList.ToAggregate())
	}
	return admission.Allowed("")
}

func (h *CommitValidatingHandler) validateCreate(ctx context.Context, commit *agentsv1alpha1.Commit, fieldPath *field.Path) field.ErrorList {
	logger := log.FromContext(ctx)
	var errList field.ErrorList
	// 使用 FieldIndexer 查找同一个 Pod 的其他 Commit
	commitList := &agentsv1alpha1.CommitList{}
	err := h.Client.List(ctx, commitList,
		client.InNamespace(commit.Namespace),
		client.MatchingFields{fieldindex.IndexNameForPodName: commit.Spec.PodName},
	)
	if err != nil {
		logger.Error(err, "Failed to list commits for pod", "pod", commit.Spec.PodName)
		errList = append(errList, field.Invalid(fieldPath.Child("podName"), commit.Spec.PodName, "failed to list commits for pod"))
	}

	// 检查是否已经有其他 Commit
	for _, existingCommit := range commitList.Items {
		if existingCommit.Name == commit.Name {
			continue
		}
		// check same container is done
		if existingCommit.Status.Phase == agentsv1alpha1.CommitPhaseSucceeded || existingCommit.Status.Phase == agentsv1alpha1.CommitPhaseFailed {
			continue
		}
		errList = append(errList, field.Invalid(fieldPath.Child("containerName"), commit.Spec.ContainerName, fmt.Sprintf("container has commit %s in progress", existingCommit.Name)))
	}
	return errList
}

func (h *CommitValidatingHandler) validatePod(ctx context.Context, commit *agentsv1alpha1.Commit, fieldPath *field.Path) field.ErrorList {
	logger := log.FromContext(ctx)
	var errList field.ErrorList
	pod := &v1.Pod{}
	err := h.Client.Get(ctx, client.ObjectKey{Namespace: commit.Namespace, Name: commit.Spec.PodName}, pod)
	if err != nil {
		// not found or other error
		logger.Error(err, "Failed to list commits for pod", "pod", commit.Spec.PodName)
		errList = append(errList, field.Invalid(fieldPath.Child("podName"), commit.Spec.PodName, "failed to list commits for pod"))
	}
	// 是不是 instanceID
	if pod.Annotations[utils.PodAnnotationAcsInstanceId] == "" {
		errList = append(errList, field.Invalid(fieldPath.Child("podName"), commit.Spec.PodName, "pod is not acs instance"))
	}
	// delete
	if pod.DeletionTimestamp != nil {
		errList = append(errList, field.Invalid(fieldPath.Child("podName"), commit.Spec.PodName, "pod is being deleted"))
	}
	// valid image
	_, _, err = commitutil.ParseImageReferences(commit.Spec.Image)
	if err != nil {
		errList = append(errList, field.Invalid(fieldPath.Child("image"), commit.Spec.Image, "image is illegal"))
	}
	// valid pod phase
	if pod.Status.Phase != v1.PodRunning {
		errList = append(errList, field.Invalid(fieldPath.Child("podName"), commit.Spec.PodName, "pod is not running"))
	}
	// valid container
	found := false
	for _, container := range pod.Spec.Containers {
		if container.Name == commit.Spec.ContainerName {
			found = true
			break
		}
	}
	if !found {
		errList = append(errList, field.Invalid(fieldPath.Child("containerName"), commit.Spec.ContainerName, "container not found"))
	}

	// valid  ttl
	if commit.Spec.TtlAfterFinished != nil {
		ttlDuration := commit.Spec.TtlAfterFinished.Duration
		if ttlDuration > h.MaxTtl {
			errList = append(errList, field.Invalid(fieldPath.Child("ttl"), commit.Spec.TtlAfterFinished, fmt.Sprintf("ttl cannot be greater than %s", h.MaxTtl)))
		}
		if ttlDuration < 0 {
			errList = append(errList, field.Invalid(fieldPath.Child("ttl"), commit.Spec.TtlAfterFinished, "ttl cannot be negative"))
		}
	}
	return errList
}
