package validating

import (
	"context"
	"fmt"
	"net/http"
	"reflect"

	"github.com/openkruise/agents/pkg/discovery"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/utils"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	admissionv1 "k8s.io/api/admission/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/klog/v2"
	"k8s.io/kube-openapi/pkg/util/sets"
	"k8s.io/utils/pointer"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
)

var (
	controllerKind = agentsv1alpha1.SchemeGroupVersion.WithKind("Checkpoint")
)

type CheckpointValidatingHandler struct {
	Client  client.Client
	Decoder admission.Decoder
}

// +kubebuilder:webhook:path=/validate-checkpoint,mutating=false,failurePolicy=fail,sideEffects=None,admissionReviewVersions=v1;v1beta1,groups=agents.kruise.io,resources=checkpoints,verbs=create;update,versions=v1alpha1,name=v-checkpoint.kb.io

func (h *CheckpointValidatingHandler) Path() string {
	return "/validate-checkpoint"
}

func (h *CheckpointValidatingHandler) Enabled() bool {
	if !utilfeature.DefaultFeatureGate.Enabled(features.CheckpointGate) || !discovery.DiscoverGVK(controllerKind) {
		return false
	}
	return true
}

func (h *CheckpointValidatingHandler) Handle(ctx context.Context, req admission.Request) admission.Response {
	if req.Operation == admissionv1.Delete {
		return admission.Allowed("")
	}

	obj := &agentsv1alpha1.Checkpoint{}
	err := h.Decoder.Decode(req, obj)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}

	spec := field.NewPath("spec")
	var errList field.ErrorList
	switch req.Operation {
	case admissionv1.Update:
		oldObj := &agentsv1alpha1.Checkpoint{}
		if err = h.Decoder.Decode(
			admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{Object: req.AdmissionRequest.OldObject}},
			oldObj); err != nil {
			return admission.Errored(http.StatusBadRequest, err)
		}
		if !pointer.StringEqual(obj.Spec.PodName, oldObj.Spec.PodName) || !reflect.DeepEqual(obj.Spec.PersistentContents, oldObj.Spec.PersistentContents) ||
			!pointer.BoolEqual(obj.Spec.KeepRunning, oldObj.Spec.KeepRunning) {
			errList = append(errList, field.Forbidden(spec, "spec: Forbidden: checkpoint updates may not change fields other than `spec.ttl`"))
		}
		if obj.Spec.TtlAfterFinished != nil {
			if _, err = utils.ParseDuration(*obj.Spec.TtlAfterFinished); err != nil {
				errList = append(errList, field.Invalid(spec.Child("ttlAfterFinished"), *obj.Spec.TtlAfterFinished, "Valid format: 30s, 30m, 30d"))
			}
		}

		if len(errList) > 0 {
			return admission.Errored(http.StatusUnprocessableEntity, errList.ToAggregate())
		}
	case admissionv1.Create:
		if obj.Spec.PodName == nil || *obj.Spec.PodName == "" {
			errList = append(errList, field.Invalid(spec.Child("podName"), "", "podName can't be empty"))
			return admission.Errored(http.StatusUnprocessableEntity, errList.ToAggregate())
		}

		pod := &v1.Pod{}
		err = h.Client.Get(ctx, client.ObjectKey{Namespace: obj.Namespace, Name: *obj.Spec.PodName}, pod)
		if err != nil && !errors.IsNotFound(err) {
			klog.ErrorS(err, "get pod failed", "namespace", obj.Namespace, "name", obj.Spec.PodName)
			return admission.Errored(http.StatusBadRequest, err)
		} else if errors.IsNotFound(err) {
			errList = append(errList, field.NotFound(spec.Child("podName"), obj.Spec.PodName))
		} else if !utils.IsPodActive(pod) || !utils.IsPodReady(pod) {
			errList = append(errList, field.Forbidden(spec.Child("podName"), fmt.Sprintf("Pod(%s) must be ready", *obj.Spec.PodName)))
		}
		validContent := sets.NewString(agentsv1alpha1.CheckpointPersistentContentFilesystem, agentsv1alpha1.CheckpointPersistentContentMemory)
		for _, content := range obj.Spec.PersistentContents {
			if !validContent.Has(content) {
				errList = append(errList, field.Invalid(spec.Child("persistentContent"), content, fmt.Sprintf("supported values: %s, %s", agentsv1alpha1.CheckpointPersistentContentMemory, agentsv1alpha1.CheckpointPersistentContentFilesystem)))
			}
		}
		if len(obj.Spec.PersistentContents) == 1 && obj.Spec.PersistentContents[0] == agentsv1alpha1.CheckpointPersistentContentMemory {
			errList = append(errList, field.Invalid(spec.Child("persistentContent"), agentsv1alpha1.CheckpointPersistentContentMemory, fmt.Sprintf("Only %s is invalid", agentsv1alpha1.CheckpointPersistentContentMemory)))
		}
		if obj.Spec.TtlAfterFinished != nil {
			if _, err = utils.ParseDuration(*obj.Spec.TtlAfterFinished); err != nil {
				errList = append(errList, field.Invalid(spec.Child("ttlAfterFinished"), *obj.Spec.TtlAfterFinished, "Valid format: 30s, 30m, 30d"))
			}
		}

		if len(errList) > 0 {
			return admission.Errored(http.StatusUnprocessableEntity, errList.ToAggregate())
		}
	}
	return admission.Allowed("")
}
