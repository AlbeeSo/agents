package utils

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

const (
	PodAnnotationAcsInstanceId = "alibabacloud.com/instance-id"

	PodAnnotationSandboxPause = "ops.alibabacloud.com/sandbox-pause"

	PodAnnotationPodRecreating = "ops.alibabacloud.com/recreating"

	PodAnnotationEnablePaused = "ops.alibabacloud.com/pause-enabled"

	PodAnnotationReserveInstance = "ops.alibabacloud.com/reserve-instance"

	PodAnnotationPauseMode     = "ops.alibabacloud.com/pause-mode"
	PodAnnotationHibernateMode = "hibernate"

	PodAnnotationSourcePodUID             = "ops.alibabacloud.com/source-pod-uid"
	PodAnnotationDeleteOnPaused           = "ops.alibabacloud.com/auto-delete-on-paused"
	PodAnnotationRecoverFromInstanceID    = "ops.alibabacloud.com/recover-from-instance-id"
	PodAnnotationSandboxPersistentContent = "ops.alibabacloud.com/sandbox-persistent-contents"

	// PodAnnotationAcsResetRequest is the ACS-specific annotation key for requesting
	// a sandbox reset. The value is a JSON-encoded ResetRequest payload.
	PodAnnotationAcsResetRequest = "sandbox.alibabacloud.com/reset-request"

	PodConditionReasonPauseReleased = "PauseReleased"
	// PodResumedReasonResumeStageMismatch 表示 resume 唤醒浅休眠实例时，底层已经释放掉了，需要转为深休眠唤醒方式
	PodResumedReasonResumeStageMismatch = "ResumeStageMismatch"

	// SandboxAnnotationEnableVKDeleteInstance 用于标识是否需要 VK 来处理 sandbox deletion 事件
	SandboxAnnotationEnableVKDeleteInstance = "alibabacloud.com/enable-vk-delete-instance"
	// PodLabelEnableAutoCreateSandbox is used to select pods that will be processed by the bypass-sandbox webhook
	PodLabelEnableAutoCreateSandbox = "ops.alibabacloud.com/enable-auto-create-sandbox"
	// SandboxAnnotationDisablePodCreation 表示禁止 Sandbox 管理 Pod 的生命周期，即 Sandbox 不再会创建与删除 Pod，而只做相应的更新操作。
	SandboxAnnotationDisablePodCreation = "agents.kruise.io/disable-pod-creation"
	// SandboxAnnotationDisablePodDeletion 表示禁止 Sandbox 管理 Pod 的生命周期，即 Sandbox 不再会创建与删除 Pod，而只做相应的更新操作。
	SandboxAnnotationDisablePodDeletion = "agents.kruise.io/disable-pod-deletion"

	TolerationVirtualKubeletProviderKey   = "virtual-kubelet.io/provider"
	TolerationVirtualKubeletProviderValue = "alibabacloud"
	TolerationNodeNotReadyKey             = "node.kubernetes.io/not-ready"
	TolerationNodeUnreachableKey          = "node.kubernetes.io/unreachable"

	PodAnnotationResourceName      = "alibabacloud.com/user-resource-name"
	PodAnnotationResourceNamespace = "alibabacloud.com/user-resource-namespace"
	PodAnnotationResourceUID       = "alibabacloud.com/user-resource-uid"

	CommitAnnotationModeKey = "agents.kruise.io/commit-mode"

	// acs image cache
	PodAnnotationEnableAcsImageCacheNew = "image.alibabacloud.com/enable-image-cache"
	PodAnnotationEnableAcsImageCacheOld = "registry.alibabacloud.com/enable-image-cache"

	// PodAnnotationUpdateWithImageCache is used to enable image cache during sandbox update.
	// It is removed from the pod when the sandbox is created directly (not from SandboxSet pool),
	// i.e., after pool exhaustion, because image cache must be disabled on initial pod creation.
	PodAnnotationUpdateWithImageCache = "ops.alibabacloud.com/update-with-image-cache"

	SandboxSetAnnotationDisableCreateSandbox = "agents.kruise.io/disable-create-sandbox"

	PodAnnotationEnableAutoCreateSandbox = "alibabacloud.com/enable-auto-create-sandbox"
	PodAnnotationPauseTime               = "alibabacloud.com/pause-timestamp"
	PodAnnotationShutdownTime            = "alibabacloud.com/shutdown-timestamp"

	// PodAnnotationSyncEnvsEnabled enables the env-sync wrapper mechanism.
	// When set to "true", the controller wraps the main container's command
	// with the run_with_envs script that synchronizes environment variables
	// before launching the user's original entrypoint.
	PodAnnotationSyncEnvsEnabled = "sandbox.ops.alibabacloud.com/sync-envs-enabled"

	// AcsSyncEnvsScript is the built-in wrapper script that performs env
	// synchronization before exec-ing into the user's original command.
	AcsSyncEnvsScript = "/mnt/envd/run_with_envs.sh"

	// EnvAcsSyncEnvs is the environment variable injected into the main
	// container. Its value is a "|" separated list of all env var names.
	EnvAcsSyncEnvs = "ACS_SYNC_ENVS"
)

func InjectResumedPod(box *agentsv1alpha1.Sandbox, pod *corev1.Pod) {
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	if pod.Labels == nil {
		pod.Labels = make(map[string]string)
	}
	// 添加保存在 sandbox status 中的 annotations
	for k, v := range box.Status.PodInfo.Annotations {
		pod.Annotations[k] = v
	}
	for k, v := range box.Status.PodInfo.Labels {
		pod.Labels[k] = v
	}
	pod.Spec.NodeName = box.Status.PodInfo.NodeName
	// Inject tolerations
	injectAcsPodTolerations(pod)
}

func injectAcsPodTolerations(pod *corev1.Pod) {
	curTolerations := sets.NewString()
	for _, toleration := range pod.Spec.Tolerations {
		curTolerations.Insert(toleration.Key)
	}

	acsTolerations := []corev1.Toleration{
		{
			Key:      TolerationVirtualKubeletProviderKey,
			Operator: corev1.TolerationOpEqual,
			Value:    TolerationVirtualKubeletProviderValue,
			Effect:   corev1.TaintEffectNoSchedule,
		},
		{
			Key:      TolerationNodeNotReadyKey,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoExecute,
		},
		{
			Key:      TolerationNodeUnreachableKey,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoExecute,
		},
	}
	for i := range acsTolerations {
		obj := acsTolerations[i]
		if !curTolerations.Has(obj.Key) {
			pod.Spec.Tolerations = append(pod.Spec.Tolerations, obj)
		}
	}
}

// NeedsBypassSandbox 判断 pod 是否启用旁路 sandbox 能力，即需要控制器根据 pod 上的 pause 协议创建、修改相应的 Sandbox 资源
func NeedsBypassSandbox(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil {
		return false
	}
	// 使用旁路 Sandbox 必须要启用 pause 功能
	if pod.Annotations[PodAnnotationEnablePaused] != True {
		return false
	}
	// 使用旁路 Sandbox 必须要带有 webhook 过滤标签
	if pod.Labels[PodLabelEnableAutoCreateSandbox] != True {
		return false
	}
	pausedCond := GetPodCondition(&pod.Status, PodConditionContainersPaused)
	resumeCond := GetPodCondition(&pod.Status, PodConditionContainersResumed)
	if pausedCond != nil || resumeCond != nil {
		// pause / resume 流程中的 Pod 跳过状态判断
		return true
	} else {
		// 非 pause / resume 流程中的 Pod 需要判断状态
		return corev1.PodSucceeded != pod.Status.Phase && corev1.PodFailed != pod.Status.Phase
	}
}

func GetRegionFromEnv() string {
	return os.Getenv("REGION")
}

// ParseDuration Parse strings in d/h/m/s format into time.Duration Examples: “30d”, “24h”, ‘30m’, “10s”
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if len(s) == 0 {
		return 0, fmt.Errorf("empty duration string")
	}

	// check if it ends with 'd'
	if strings.HasSuffix(s, "d") {
		daysStr := strings.TrimSuffix(s, "d")
		days, err := strconv.ParseFloat(daysStr, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid days %q: %v", s, err)
		}
		return time.Duration(days * 24 * float64(time.Hour)), nil
	}

	// otherwise, it is handed over to the standard library for parsing (supporting h/m/s/ms/µs/ns).
	return time.ParseDuration(s)
}

func IsACSSuperPod(pod *corev1.Pod) bool {
	return pod.Annotations[PodAnnotationResourceName] != "" && pod.Annotations[PodAnnotationResourceNamespace] != "" && pod.Annotations[PodAnnotationResourceUID] != ""
}
