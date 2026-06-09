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

package mutating

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/openkruise/agents/pkg/discovery"
	"github.com/openkruise/agents/pkg/features"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils"
)

var (
	controllerKind = agentsv1alpha1.SchemeGroupVersion.WithKind("Commit")
)

type CommitDefaulter struct {
	Client     client.Client
	Decoder    admission.Decoder
	DefaultTTL time.Duration
}

// +kubebuilder:webhook:path=/default-commit,mutating=true,failurePolicy=fail,sideEffects=None,admissionReviewVersions=v1;v1beta1,groups=agents.kruise.io,resources=commits,verbs=create,versions=v1alpha1,name=md-cmt.kb.io

func (h *CommitDefaulter) Path() string {
	return "/default-commit"
}

func (h *CommitDefaulter) Enabled() bool {
	if !utilfeature.DefaultFeatureGate.Enabled(features.CommitGate) || !discovery.DiscoverGVK(controllerKind) {
		return false
	}
	return true
}

func (h *CommitDefaulter) Handle(ctx context.Context, req admission.Request) admission.Response {
	obj := &agentsv1alpha1.Commit{}
	err := h.Decoder.Decode(req, obj)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	pod := &v1.Pod{}
	err = h.Client.Get(ctx, client.ObjectKey{Namespace: obj.Namespace, Name: obj.Spec.PodName}, pod)
	if err != nil {
		// not found or other error
		klog.InfoS("Failed to get pod", "pod", obj.Spec.PodName)
		return admission.Errored(http.StatusBadRequest, err)
	}
	if obj.Spec.TtlAfterFinished == nil {
		obj.Spec.TtlAfterFinished = &metav1.Duration{Duration: h.DefaultTTL}
	}
	if obj.Annotations[utils.PodAnnotationAcsInstanceId] == "" {
		if obj.Annotations == nil {
			obj.Annotations = map[string]string{}
		}
		obj.Annotations[utils.PodAnnotationAcsInstanceId] = pod.Annotations[utils.PodAnnotationAcsInstanceId]
	}
	marshal, err := json.Marshal(obj)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(req.AdmissionRequest.Object.Raw, marshal)
}
