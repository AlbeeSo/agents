package sidecarutils

import (
	"fmt"
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	CSISidecarName      = "csi-sidecar"
	CSIAgentSidecarName = "csi-agent-sidecar"
)

var (
	DefaultRuntimeImage         = fmt.Sprintf("registry-%s-vpc.ack.aliyuncs.com/acs/agent-runtime:v0.0.5", os.Getenv("REGION"))
	DefaultCSISidecarImage      = fmt.Sprintf("registry-%s-vpc.ack.aliyuncs.com/acs/csi-plugin:v1.35.1-2592a4872", os.Getenv("REGION"))
	DefaultCSIAgentSidecarImage = fmt.Sprintf("registry-%s-vpc.ack.aliyuncs.com/acs/csi-agent:v1.35.3-cgroupv1-dport-forbidden", os.Getenv("REGION"))
)

/*
	为了方便配置，通过单侧的方式写一个函数生成默认的配置项
*/

func generateDefaultCSISidecar(csiSidecarImage, regionID string) corev1.Container {
	isPrivileged := true
	bidirection := corev1.MountPropagationBidirectional
	always := corev1.ContainerRestartPolicyAlways
	csiContainer := corev1.Container{
		Name:            CSISidecarName,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Resources: corev1.ResourceRequirements{
			Limits: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
			Requests: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("100m"),
				corev1.ResourceMemory: resource.MustParse("128Mi"),
			},
		},
		SecurityContext: &corev1.SecurityContext{
			Privileged: &isPrivileged,
		},
		Image:         csiSidecarImage,
		RestartPolicy: &always,
		Args: []string{
			"--endpoint=unix://var/run/csi/sockets/driverplugin.csi.alibabacloud.com-replace/csi.sock",
			"--driver=nas,oss",
			"--v=1",
			"--run-controller-service=false",
			"--run-node-service=true",
			"--feature-gates=AlinasMountProxy=true",
		},
		Env: []corev1.EnvVar{
			{
				Name:  "__IGNORE_RESOURCE__",
				Value: "true",
			},
			{
				Name:  "KUBELET_ROOT_DIR",
				Value: "/",
			},
			{
				Name:  "ALIBABA_CLOUD_NETWORK_TYPE",
				Value: "vpc",
			},
			{
				Name:  "REGION_ID",
				Value: regionID,
			},
			{
				Name:  "OSS_SKIP_GLOBAL_MOUNT",
				Value: "true",
			},
			{
				Name: "KUBE_NODE_NAME",
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						APIVersion: "v1",
						FieldPath:  "spec.nodeName",
					},
				},
			},
		},
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:             "mount-root",
				MountPath:        "/run/csi/mount-root",
				MountPropagation: &bidirection,
			},
			{
				Name:      "nas-plugin-dir",
				MountPath: "/var/run/csi/sockets/nasplugin.csi.alibabacloud.com",
			},
			{
				Name:      "oss-plugin-dir",
				MountPath: "/var/run/csi/sockets/ossplugin.csi.alibabacloud.com",
			},
			{
				Name:      "run-cnfs",
				MountPath: "/run/cnfs",
			},
			{
				Name:      "efc-metrics-dir",
				MountPath: "/host/var/run/efc",
			},
			{
				Name:      "ossfs-metrics-dir",
				MountPath: "/host/var/run/ossfs",
			},
			{
				Name:             "nas-subpath-dir",
				MountPath:        "/csi-plugins/nasplugin.csi.alibabacloud.com/",
				MountPropagation: &bidirection,
			},
		},
	}
	return csiContainer
}

func generateDefaultCSIAgentSidecar(csiAgentSidecarImage string) corev1.Container {
	isPrivileged := true
	always := corev1.ContainerRestartPolicyAlways
	bidirection := corev1.MountPropagationBidirectional
	csiAgentSidecar := corev1.Container{
		Name:            CSIAgentSidecarName,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Resources: corev1.ResourceRequirements{
			Limits: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
			Requests: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		},
		SecurityContext: &corev1.SecurityContext{
			Privileged: &isPrivileged,
		},
		RestartPolicy: &always,
		Env: []corev1.EnvVar{
			{
				Name:  "__IGNORE_RESOURCE__",
				Value: "true",
			},
		},
		Args: []string{
			"--socket=/run/cnfs/alinas-mounter.sock",
			"--v=4",
		},
		Image: csiAgentSidecarImage,
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:             "mount-root",
				MountPath:        "/run/csi/mount-root",
				MountPropagation: &bidirection,
			},
			{
				Name:      "cgroup-net-cls",
				MountPath: "/sys/fs/cgroup/net_cls/kubepods",
			},
			{
				Name:      "csi-agent-config",
				MountPath: "/etc/aliyun-defaults/cpfs",
			},
			{
				Name:      "csi-agent-config",
				MountPath: "/etc/aliyun-defaults/alinas",
			},
			{
				Name:      "run-cnfs",
				MountPath: "/run/cnfs",
			},
			{
				Name:             "nas-subpath-dir",
				MountPath:        "/csi-plugins/nasplugin.csi.alibabacloud.com/",
				MountPropagation: &bidirection,
			},
		},
	}
	return csiAgentSidecar
}

func generateDefaultVolumes() []corev1.Volume {
	hostPathCharDevice := corev1.HostPathCharDev
	hostDirectoryOrCreate := corev1.HostPathDirectoryOrCreate
	hostDirectory := corev1.HostPathDirectory
	return []corev1.Volume{
		{
			Name: "fuse-device",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/dev/fuse",
					Type: &hostPathCharDevice,
				},
			},
		},
		{
			Name: "cgroup-net-cls",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/sys/fs/cgroup/net_cls/kubepods",
					Type: &hostDirectory,
				},
			},
		},
		{
			Name: "mount-root",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/var/run/csi",
					Type: &hostDirectoryOrCreate,
				},
			},
		},
		{
			Name: "nas-plugin-dir",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: "oss-plugin-dir",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: "run-cnfs",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: "efc-metrics-dir",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: "ossfs-metrics-dir",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: "csi-agent-config",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		{
			Name: "nas-subpath-dir",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
	}
}

func generateDefaultCSISidecarContainerConfig(csiSidecarImage, csiAgentSidecarImage, regionID string) SidecarInjectConfig {
	csiInjectionConfig := SidecarInjectConfig{
		MainContainer: corev1.Container{},
		Sidecars:      make([]corev1.Container, 0, 2),
		Volumes:       make([]corev1.Volume, 0, 3),
	}
	// set main container volumeMounts
	hostMountPropagationHostToContainer := corev1.MountPropagationHostToContainer
	csiInjectionConfig.MainContainer = corev1.Container{
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:             "mount-root",
				MountPropagation: &hostMountPropagationHostToContainer,
				MountPath:        "/run/csi/mount-root",
			},
			{
				Name:      "nas-plugin-dir",
				MountPath: "/var/run/csi/sockets/nasplugin.csi.alibabacloud.com",
			},
			{
				Name:      "oss-plugin-dir",
				MountPath: "/var/run/csi/sockets/ossplugin.csi.alibabacloud.com",
			},
		},
	}

	// set csi sidecar config
	csiInjectionConfig.Sidecars = append(csiInjectionConfig.Sidecars, generateDefaultCSISidecar(csiSidecarImage, regionID))
	csiInjectionConfig.Sidecars = append(csiInjectionConfig.Sidecars, generateDefaultCSIAgentSidecar(csiAgentSidecarImage))

	// append default volumes
	csiInjectionConfig.Volumes = append(csiInjectionConfig.Volumes, generateDefaultVolumes()...)
	return csiInjectionConfig
}

func generateDefaultAgentRuntimeSidecarConfig(runtimeImage string) SidecarInjectConfig {
	csiInjectionConfig := SidecarInjectConfig{
		MainContainer: corev1.Container{},
		Sidecars:      make([]corev1.Container, 0, 2),
		Volumes:       make([]corev1.Volume, 0, 3),
	}
	// set main container config
	csiInjectionConfig.MainContainer = corev1.Container{
		Env: []corev1.EnvVar{
			{
				Name:  "ENVD_DIR",
				Value: "/mnt/envd",
			},
			{
				Name:  "GODEBUG",
				Value: "multipathtcp=0",
			},
			{
				Name: "POD_UID",
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: "metadata.uid",
					},
				},
			},
		},
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:      "envd-volume",
				MountPath: "/mnt/envd",
			},
		},
		Lifecycle: &corev1.Lifecycle{
			PostStart: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{
						"bash",
						"-c",
						"/mnt/envd/envd-run.sh",
					},
				},
			},
		},
	}

	// set agent runtime sidecar config
	csiInjectionConfig.Sidecars = append(csiInjectionConfig.Sidecars, generateDefaultAgentRuntimeSidecar(runtimeImage))

	// append default volumes
	csiInjectionConfig.Volumes = append(csiInjectionConfig.Volumes, corev1.Volume{
		Name: "envd-volume",
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		},
	})
	return csiInjectionConfig
}

func generateDefaultAgentRuntimeSidecar(runtimeImage string) corev1.Container {
	always := corev1.ContainerRestartPolicyAlways
	runtimeContainer := corev1.Container{
		Command: []string{
			"sh",
			"/workspace/entrypoint_inner.sh",
		},
		Env: []corev1.EnvVar{
			{
				Name:  "ENVD_DIR",
				Value: "/mnt/envd",
			},
			{
				Name:  "__IGNORE_RESOURCE__",
				Value: "true",
			},
		},
		Image:           runtimeImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Name:            "init",
		RestartPolicy:   &always,
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:      "envd-volume",
				MountPath: "/mnt/envd",
			},
		},
	}
	return runtimeContainer
}
