package trafficproxy

import (
	corev1 "k8s.io/api/core/v1"
)

const (
	// AnnotationTrafficProxy is the pod annotation that indicates the network policy mode.
	// When its value equals modeEnhancedTrafficPolicy, the traffic proxy sidecar is
	// automatically injected even if not explicitly listed in sandbox.spec.runtimes.
	AnnotationTrafficProxy = "network.alibabacloud.com/network-policy-mode"
	// ModeEnhancedTrafficPolicy is the annotation value that triggers traffic proxy injection.
	ModeEnhancedTrafficPolicy = "enhanced-traffic-policy"
)

func ShouldInjectTrafficProxy(pod *corev1.Pod) bool {
	return pod.Annotations[AnnotationTrafficProxy] == ModeEnhancedTrafficPolicy
}
