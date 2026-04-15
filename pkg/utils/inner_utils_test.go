package utils

import (
	"testing"
	"time"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestParseDuration(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    time.Duration
		wantErr bool
	}{
		{
			name:    "valid duration - seconds",
			input:   "5s",
			want:    5 * time.Second,
			wantErr: false,
		},
		{
			name:    "valid duration - minutes",
			input:   "10m",
			want:    10 * time.Minute,
			wantErr: false,
		},
		{
			name:    "valid duration - hours",
			input:   "2h",
			want:    2 * time.Hour,
			wantErr: false,
		},
		{
			name:    "valid duration - days",
			input:   "2d",
			want:    2 * 24 * time.Hour,
			wantErr: false,
		},
		{
			name:    "invalid duration - milliseconds",
			input:   "500ms",
			want:    500 * time.Millisecond,
			wantErr: false,
		},
		{
			name:    "invalid duration - empty string",
			input:   "",
			want:    time.Duration(0),
			wantErr: true,
		},
		{
			name:    "invalid duration - invalid unit",
			input:   "5x",
			want:    time.Duration(0),
			wantErr: true,
		},
		{
			name:    "invalid duration - missing unit",
			input:   "10",
			want:    time.Duration(0),
			wantErr: true,
		},
		{
			name:    "valid duration - negative value",
			input:   "-5s",
			want:    -5 * time.Second,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseDuration(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseDuration() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("ParseDuration() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInjectResumedPod(t *testing.T) {
	tests := []struct {
		name     string
		box      *agentsv1alpha1.Sandbox
		pod      *corev1.Pod
		validate func(*testing.T, *corev1.Pod)
	}{
		{
			name: "pod with nil annotations and labels, should be initialized and injected",
			box: &agentsv1alpha1.Sandbox{
				Status: agentsv1alpha1.SandboxStatus{
					PodInfo: agentsv1alpha1.PodInfo{
						NodeName: "virtual-kubelet-cn-hongkong-c",
						PodUID:   types.UID("3c85db8a-d302-4b8b-a78c-851d2ad9d66f"),
						Annotations: map[string]string{
							PodAnnotationRecoverFromInstanceID: "acs-j6c00987hcyv45lqc402",
							PodAnnotationSourcePodUID:          "3c85db8a-d302-4b8b-a78c-851d2ad9d66f",
							PodAnnotationPodRecreating:         True,
							PodAnnotationAcsInstanceId:         "acs-j6c00987hcyv45lqc402",
							"topology.kubernetes.io/region":    "cn-hongkong",
							"topology.kubernetes.io/zone":      "cn-hongkong-c",
						},
						Labels: map[string]string{
							"alibabacloud.com/compute-class": "general-purpose",
							"alibabacloud.com/compute-qos":   "default",
						},
					},
				},
			},
			pod: &corev1.Pod{},
			validate: func(t *testing.T, pod *corev1.Pod) {
				// Annotations should be initialized and injected
				if pod.Annotations == nil {
					t.Fatal("Expected Annotations to be initialized")
				}
				if pod.Annotations[PodAnnotationRecoverFromInstanceID] != "acs-j6c00987hcyv45lqc402" {
					t.Errorf("Expected recover-from-instance-id to be set")
				}
				if pod.Annotations[PodAnnotationPodRecreating] != True {
					t.Errorf("Expected recreating annotation to be true")
				}
				if pod.Annotations["topology.kubernetes.io/region"] != "cn-hongkong" {
					t.Errorf("Expected region annotation to be cn-hongkong")
				}

				// Labels should be initialized and injected
				if pod.Labels == nil {
					t.Fatal("Expected Labels to be initialized")
				}
				if pod.Labels["alibabacloud.com/compute-class"] != "general-purpose" {
					t.Errorf("Expected compute-class label to be general-purpose")
				}
				if pod.Labels["alibabacloud.com/compute-qos"] != "default" {
					t.Errorf("Expected compute-qos label to be default")
				}

				// NodeName should be set from PodInfo
				if pod.Spec.NodeName != "virtual-kubelet-cn-hongkong-c" {
					t.Errorf("Expected NodeName to be virtual-kubelet-cn-hongkong-c, got %s", pod.Spec.NodeName)
				}

				// All 3 ACS tolerations should be injected
				tolerationsMap := map[string]bool{}
				for _, tol := range pod.Spec.Tolerations {
					tolerationsMap[tol.Key] = true
				}
				if !tolerationsMap[TolerationVirtualKubeletProviderKey] {
					t.Errorf("Expected virtual-kubelet toleration to be injected")
				}
				if !tolerationsMap[TolerationNodeNotReadyKey] {
					t.Errorf("Expected node-not-ready toleration to be injected")
				}
				if !tolerationsMap[TolerationNodeUnreachableKey] {
					t.Errorf("Expected node-unreachable toleration to be injected")
				}
			},
		},
		{
			name: "pod with existing annotations and labels, should merge without losing existing keys",
			box: &agentsv1alpha1.Sandbox{
				Status: agentsv1alpha1.SandboxStatus{
					PodInfo: agentsv1alpha1.PodInfo{
						NodeName: "virtual-kubelet-cn-hongkong-c",
						Annotations: map[string]string{
							PodAnnotationRecoverFromInstanceID: "acs-j6c00987hcyv45lqc402",
							PodAnnotationPodRecreating:         True,
						},
						Labels: map[string]string{
							"alibabacloud.com/compute-class": "general-purpose",
						},
					},
				},
			},
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{"existing-annotation": "existing-value"},
					Labels:      map[string]string{"existing-label": "existing-value"},
				},
			},
			validate: func(t *testing.T, pod *corev1.Pod) {
				// Existing annotations should be preserved
				if pod.Annotations["existing-annotation"] != "existing-value" {
					t.Errorf("Expected existing-annotation to be preserved")
				}
				// PodInfo annotations should be injected
				if pod.Annotations[PodAnnotationRecoverFromInstanceID] != "acs-j6c00987hcyv45lqc402" {
					t.Errorf("Expected recover-from-instance-id to be injected")
				}
				// Existing labels should be preserved
				if pod.Labels["existing-label"] != "existing-value" {
					t.Errorf("Expected existing-label to be preserved")
				}
				// PodInfo labels should be injected
				if pod.Labels["alibabacloud.com/compute-class"] != "general-purpose" {
					t.Errorf("Expected compute-class label to be injected")
				}
			},
		},
		{
			name: "pod with already injected tolerations, should not duplicate",
			box: &agentsv1alpha1.Sandbox{
				Status: agentsv1alpha1.SandboxStatus{
					PodInfo: agentsv1alpha1.PodInfo{NodeName: "virtual-kubelet-cn-hongkong-c"},
				},
			},
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Tolerations: []corev1.Toleration{
						{
							Key:      TolerationVirtualKubeletProviderKey,
							Operator: corev1.TolerationOpEqual,
							Value:    TolerationVirtualKubeletProviderValue,
							Effect:   corev1.TaintEffectNoSchedule,
						},
					},
				},
			},
			validate: func(t *testing.T, pod *corev1.Pod) {
				// virtual-kubelet toleration should not be duplicated
				count := 0
				for _, tol := range pod.Spec.Tolerations {
					if tol.Key == TolerationVirtualKubeletProviderKey {
						count++
					}
				}
				if count != 1 {
					t.Errorf("Expected virtual-kubelet toleration to appear exactly once, got %d", count)
				}
				// The other two tolerations should still be added
				tolerationsMap := map[string]bool{}
				for _, tol := range pod.Spec.Tolerations {
					tolerationsMap[tol.Key] = true
				}
				if !tolerationsMap[TolerationNodeNotReadyKey] {
					t.Errorf("Expected node-not-ready toleration to be injected")
				}
				if !tolerationsMap[TolerationNodeUnreachableKey] {
					t.Errorf("Expected node-unreachable toleration to be injected")
				}
			},
		},
		{
			name: "sandbox with empty podInfo, pod should have empty maps and only tolerations injected",
			box: &agentsv1alpha1.Sandbox{
				Status: agentsv1alpha1.SandboxStatus{PodInfo: agentsv1alpha1.PodInfo{}},
			},
			pod: &corev1.Pod{},
			validate: func(t *testing.T, pod *corev1.Pod) {
				if pod.Annotations == nil {
					t.Error("Expected Annotations map to be initialized")
				}
				if pod.Labels == nil {
					t.Error("Expected Labels map to be initialized")
				}
				if pod.Spec.NodeName != "" {
					t.Errorf("Expected NodeName to be empty, got %s", pod.Spec.NodeName)
				}
				if len(pod.Spec.Tolerations) != 3 {
					t.Errorf("Expected 3 tolerations to be injected, got %d", len(pod.Spec.Tolerations))
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			InjectResumedPod(tt.box, tt.pod)
			if tt.validate != nil {
				tt.validate(t, tt.pod)
			}
		})
	}
}
