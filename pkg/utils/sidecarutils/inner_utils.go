package sidecarutils

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/sandbox-manager/consts"
	"github.com/openkruise/agents/pkg/sandbox-manager/infra"
	"github.com/openkruise/agents/pkg/utils"
)

func InjectPodTemplateCSIAndRuntimeUsingCache(ctx context.Context, sandbox *agentsv1alpha1.Sandbox, podSpec *corev1.PodSpec, cache infra.CacheProvider) error {
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(sandbox))
	if !enableInjectCsiMountConfig(sandbox) && !enableInjectAgentRuntimeConfig(sandbox) {
		return nil
	}

	// fetch the custom injection configuration from cache
	// sandbox manager uses the specified cache implementation
	config, err := cache.GetConfigmap(utils.DefaultSandboxDeployNamespace, SandboxInjectionConfigName)
	if err != nil {
		logger.Error(err, "failed to fetch injection configuration")
		return err
	}
	if config == nil {
		logger.V(consts.DebugLogLevel).Info("failed to fetch injection configuration from cache", "configmapKey",
			fmt.Sprintf("%s/%s", utils.DefaultSandboxDeployNamespace, SandboxInjectionConfigName))
		// too many log noise when the configmap is not found
		return nil
	}
	return doSidecarInjection(ctx, sandbox, podSpec, config.Data)
}
