package extravalidation

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestValidateACSPodTemplateSpec(t *testing.T) {
	testCases := []struct {
		name         string
		spec         corev1.PodSpec
		expectErrors int
		description  string
	}{
		{
			name: "valid pod spec without forbidden features",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "test-volume",
						VolumeSource: corev1.VolumeSource{
							EmptyDir: &corev1.EmptyDirVolumeSource{
								Medium: corev1.StorageMediumDefault,
							},
						},
					},
				},
			},
			expectErrors: 0,
			description:  "Valid pod spec should pass validation",
		},
		{
			name: "pod with liveness probe should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
						LivenessProbe: &corev1.Probe{
							InitialDelaySeconds: 30,
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with liveness probe should generate validation error",
		},
		{
			name: "pod with readiness probe should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
						ReadinessProbe: &corev1.Probe{
							InitialDelaySeconds: 30,
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with readiness probe should generate validation error",
		},
		{
			name: "pod with downwardAPI volume should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "downward-api-volume",
						VolumeSource: corev1.VolumeSource{
							DownwardAPI: &corev1.DownwardAPIVolumeSource{},
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with downwardAPI volume should generate validation error",
		},
		{
			name: "pod with configMap volume should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "configmap-volume",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: "test-configmap",
								},
							},
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with configMap volume should generate validation error",
		},
		{
			name: "pod with secret volume should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "secret-volume",
						VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{
								SecretName: "test-secret",
							},
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with secret volume should generate validation error",
		},
		{
			name: "pod with projected volume should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "projected-volume",
						VolumeSource: corev1.VolumeSource{
							Projected: &corev1.ProjectedVolumeSource{
								Sources: []corev1.VolumeProjection{},
							},
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with projected volume should generate validation error",
		},
		{
			name: "pod with memory emptyDir volume should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "memory-volume",
						VolumeSource: corev1.VolumeSource{
							EmptyDir: &corev1.EmptyDirVolumeSource{
								Medium: corev1.StorageMediumMemory,
							},
						},
					},
				},
			},
			expectErrors: 1,
			description:  "Pod with memory emptyDir volume should generate validation error",
		},
		{
			name: "pod with shareProcessNamespace should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				ShareProcessNamespace: func() *bool { b := true; return &b }(),
			},
			expectErrors: 1,
			description:  "Pod with shareProcessNamespace should generate validation error",
		},
		{
			name: "pod with hostPID should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				HostPID: true,
			},
			expectErrors: 1,
			description:  "Pod with hostPID should generate validation error",
		},
		{
			name: "pod with hostIPC should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				HostIPC: true,
			},
			expectErrors: 1,
			description:  "Pod with hostIPC should generate validation error",
		},
		{
			name: "pod with hostNetwork should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				HostNetwork: true,
			},
			expectErrors: 1,
			description:  "Pod with hostNetwork should generate validation error",
		},
		{
			name: "pod with automountServiceAccountToken should fail",
			spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "test-container",
						Image: "nginx:latest",
					},
				},
				AutomountServiceAccountToken: func() *bool { b := true; return &b }(),
			},
			expectErrors: 1,
			description:  "Pod with automountServiceAccountToken should generate validation error",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fldPath := field.NewPath("spec")
			result := validateACSPodTemplateSpec(tc.spec, fldPath)

			if len(result) != tc.expectErrors {
				t.Errorf("Expected %d errors, but got %d. Errors: %v", tc.expectErrors, len(result), result)
			}

			if tc.expectErrors > 0 && len(result) > 0 {
				for _, err := range result {
					if err.Type != field.ErrorTypeInvalid {
						t.Errorf("Expected error type to be Invalid, but got %v", err.Type)
					}
				}
			}
		})
	}
}

func TestValidateACSPodTemplateSpec_MultipleErrors(t *testing.T) {
	spec := corev1.PodSpec{
		Containers: []corev1.Container{
			{
				Name:  "test-container",
				Image: "nginx:latest",
				LivenessProbe: &corev1.Probe{
					InitialDelaySeconds: 30,
				},
				ReadinessProbe: &corev1.Probe{
					InitialDelaySeconds: 30,
				},
			},
		},
		Volumes: []corev1.Volume{
			{
				Name: "downward-api-volume",
				VolumeSource: corev1.VolumeSource{
					DownwardAPI: &corev1.DownwardAPIVolumeSource{},
				},
			},
			{
				Name: "configmap-volume",
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: "test-configmap",
						},
					},
				},
			},
		},
		HostNetwork: true,
		HostPID:     true,
	}

	fldPath := field.NewPath("spec")
	result := validateACSPodTemplateSpec(spec, fldPath)

	// at least 5 errors：livenessProbe, readinessProbe, downwardAPI volume, configMap volume, hostNetwork
	if len(result) < 5 {
		t.Errorf("Expected at least 5 errors for multiple violations, but got %d", len(result))
	}
}
