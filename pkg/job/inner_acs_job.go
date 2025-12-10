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

package job

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
)

var (
	EnvRundVSockPath   = "COMMIT_RUND_VSOCK"
	EnvKubeletSockPath = "COMMIT_KUBELET_SOCK"

	JobInnerMode = "inner"
)

func rundVsockPath() string {
	sock := os.Getenv(EnvRundVSockPath)
	if sock == "" {
		return "/var/lib/vc/dragonball/"
	}
	return sock
}

func kubeletSockPath() string {
	sock := os.Getenv(EnvKubeletSockPath)
	if sock == "" {
		return "/home/t4/kubernetes/lib/kubelet/secret-provider/"
	}
	return sock
}

// inner code for acs super
func doInnerCommit(ctx context.Context, containerID, containerName, image string) (exitCode int) {
	start := time.Now()
	klog.InfoS(fmt.Sprintf("Start to commit container %s/%s to image %s", containerName, containerID, image))
	// 1. commit
	if err := NerdctlExec(ctx, WithArgs("remote", "commit", containerID, image)); err != nil {
		klog.ErrorS(err, "Commit Failed", "containerID", containerID, "image", image)
		return ExitCodeCommitFailed
	}
	klog.InfoS("Commit Success", "elapse", time.Since(start))
	//  get sandbox,nerctl inspect $containerID
	sandboxID, err := GetSandboxID(containerID)
	if err != nil {
		klog.ErrorS(err, "get sandboxID failed")
		return ExitCodeGetSandboxIDFailed
	}
	klog.InfoS("Get SandboxID", "sandboxID", sandboxID)
	// get size
	stdoutBuf := &bytes.Buffer{}
	err = NerdctlExec(ctx, WithArgs("remote", "images", "-s", sandboxID, "--format", "json"), WithStdout(stdoutBuf))
	if err != nil {
		klog.ErrorS(err, "get image size failed")
		return ExitCodeGetImageSizeFailed
	}
	imageInfo, err := GetImageSizeInfo(image, stdoutBuf.String())
	if err != nil {
		klog.ErrorS(err, "parse image size failed")
		return ExitCodeParseImageSizeFailed
	}
	klog.InfoS("Commit Image Size", "commit image size", imageInfo.BlobSize, "commit image usage", imageInfo.Size)
	// 2. push
	klog.InfoS(fmt.Sprintf("Start to push image %s", image))
	start = time.Now()
	if err = NerdctlExec(ctx, WithArgs("remote", "push", "-s", sandboxID, image)); err != nil {
		klog.ErrorS(err, "Push Failed", "containerID", containerID, "image", image)
		return ExitCodePushFailed
	}
	klog.InfoS("Push Success", "elapse", time.Since(start))
	return ExitCodeSuccess
}

func innerVolumes() ([]corev1.Volume, []corev1.VolumeMount) {
	directoryOrCreate := corev1.HostPathDirectoryOrCreate
	containerdPath := Config().ContainerdSockPath()
	kubeletPath := kubeletSockPath()
	rundSockPath := rundVsockPath()
	volumes := []corev1.Volume{
		{
			Name: "host-containerd-run",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: containerdPath,
					Type: &directoryOrCreate,
				},
			},
		},
		{
			Name: "host-vsock",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: rundSockPath,
					Type: &directoryOrCreate,
				},
			},
		},
		{
			Name: "host-kubelet-sock",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: kubeletPath,
					Type: &directoryOrCreate,
				},
			},
		},
	}
	volumeMounts := []corev1.VolumeMount{
		{
			Name:      "host-containerd-run",
			MountPath: containerdPath,
		},
		{
			Name:      "host-vsock",
			MountPath: rundSockPath,
		},
		{
			Name:      "host-kubelet-sock",
			MountPath: kubeletPath,
		},
	}

	return volumes, volumeMounts
}
