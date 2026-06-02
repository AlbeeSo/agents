package inner

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
)

// TestInnerShouldInjectCABundles is a contract test pinning the literal
// annotation key/value (`network.alibabacloud.com/network-policy-mode`
// = `enhanced-traffic-policy`) that opts a sandbox into the gateway CA
// bundle ensure pipeline on ACS, regardless of the cluster-level kill switch.
// Using string literals here intentionally guards against silent drift in
// trafficproxy.AnnotationTrafficProxy / ModeEnhancedTrafficPolicy.
func TestInnerShouldInjectCABundles(t *testing.T) {
	const (
		annoKey     = "network.alibabacloud.com/network-policy-mode"
		modeEnabled = "enhanced-traffic-policy"
	)

	makeBox := func(annotations map[string]string) *agentsv1alpha1.Sandbox {
		return &agentsv1alpha1.Sandbox{
			Spec: agentsv1alpha1.SandboxSpec{
				EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
					Template: &corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Annotations: annotations},
					},
				},
			},
		}
	}

	tests := []struct {
		name     string
		box      *agentsv1alpha1.Sandbox
		expected bool
	}{
		{
			name:     "nil sandbox returns false",
			box:      nil,
			expected: false,
		},
		{
			name:     "nil template returns false",
			box:      &agentsv1alpha1.Sandbox{Spec: agentsv1alpha1.SandboxSpec{}},
			expected: false,
		},
		{
			name: "templateRef-only sandbox without inline template returns false",
			box: &agentsv1alpha1.Sandbox{
				Spec: agentsv1alpha1.SandboxSpec{
					EmbeddedSandboxTemplate: agentsv1alpha1.EmbeddedSandboxTemplate{
						TemplateRef: &agentsv1alpha1.SandboxTemplateRef{Name: "tpl-x"},
					},
				},
			},
			expected: false,
		},
		{
			name:     "nil annotations map returns false",
			box:      makeBox(nil),
			expected: false,
		},
		{
			name:     "empty annotations map returns false",
			box:      makeBox(map[string]string{}),
			expected: false,
		},
		{
			name:     "annotation key missing returns false",
			box:      makeBox(map[string]string{"foo": "bar"}),
			expected: false,
		},
		{
			name:     "annotation key present but empty value returns false",
			box:      makeBox(map[string]string{annoKey: ""}),
			expected: false,
		},
		{
			name:     "annotation matches enhanced-traffic-policy returns true",
			box:      makeBox(map[string]string{annoKey: modeEnabled}),
			expected: true,
		},
		{
			name: "annotation matches with other unrelated annotations returns true",
			box: makeBox(map[string]string{
				annoKey:                              modeEnabled,
				"ops.alibabacloud.com/pause-enabled": "true",
				"foo":                                "bar",
			}),
			expected: true,
		},
		{
			name:     "wrong mode value returns false",
			box:      makeBox(map[string]string{annoKey: "default"}),
			expected: false,
		},
		{
			name:     "case mismatch returns false (exact match expected)",
			box:      makeBox(map[string]string{annoKey: "Enhanced-Traffic-Policy"}),
			expected: false,
		},
		{
			name:     "trailing whitespace returns false (no trim)",
			box:      makeBox(map[string]string{annoKey: "enhanced-traffic-policy "}),
			expected: false,
		},
		{
			name:     "leading whitespace returns false (no trim)",
			box:      makeBox(map[string]string{annoKey: " enhanced-traffic-policy"}),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := InnerShouldInjectCABundles(tt.box)
			if got != tt.expected {
				t.Fatalf("innerShouldInjectCABundles() = %v, want %v", got, tt.expected)
			}
		})
	}
}
