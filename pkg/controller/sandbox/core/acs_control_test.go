package core

import (
	"testing"

	"github.com/openkruise/agents/pkg/utils"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestIsContainsPodPausedAnnotations(t *testing.T) {
	testCases := []struct {
		name     string
		pod      *corev1.Pod
		expected bool
	}{
		{
			name: "annotations nothing",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{},
				},
			},
			expected: false,
		},
		{
			name: "only annotation PodAnnotationSandboxPause",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationSandboxPause: utils.True,
					},
				},
			},
			expected: false,
		},
		{
			name: "only annotation PodAnnotationReserveInstance",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
					},
				},
			},
			expected: false,
		},
		{
			name: "all annotation PodAnnotationReserveInstance, PodAnnotationSandboxPause",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						utils.PodAnnotationReserveInstance: utils.True,
						utils.PodAnnotationSandboxPause:    utils.True,
					},
				},
			},
			expected: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			value := isContainPodPausedAnnotations(tc.pod)
			if tc.expected != value {
				t.Fatalf("expect(%v), but get(%v)", tc.expected, value)
			}
		})
	}
}
