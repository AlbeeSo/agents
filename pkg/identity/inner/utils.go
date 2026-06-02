package inner

import (
	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	trafficproxy "github.com/openkruise/agents/pkg/utils/sidecarutils/traffic-proxy"
)

// innerShouldInjectCABundles is the per-sandbox opt-in switch on ACS for the
// gateway CA bundle ensure/inject pipeline. When the sandbox template carries
// the annotation `network.alibabacloud.com/network-policy-mode=enhanced-traffic-policy`,
// the traffic-proxy sidecar will be injected and the gateway CA bundle must
// also be ensured in the sandbox namespace, even if the cluster-level
// SecurityIdentityProviderGate is disabled.

// TODO: TemplateRef mode is out of scope; revisit when sandbox.Spec.TemplateRef
// is allowed to opt into enhanced-traffic-policy.
func InnerShouldInjectCABundles(box *agentsv1alpha1.Sandbox) bool {
	if box == nil || box.Spec.Template == nil {
		return false
	}
	return box.Spec.Template.Annotations[trafficproxy.AnnotationTrafficProxy] == trafficproxy.ModeEnhancedTrafficPolicy
}
