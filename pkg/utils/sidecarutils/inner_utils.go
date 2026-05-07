package sidecarutils

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/sandbox-manager/consts"
	"github.com/openkruise/agents/pkg/utils"
)

func InjectPodTemplateCSIAndRuntimeUsingCache(ctx context.Context, sandbox *agentsv1alpha1.Sandbox, podSpec *corev1.PodSpec, client client.Client) error {
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(sandbox))
	if !enableInjectCsiMountConfig(sandbox) && !enableInjectAgentRuntimeConfig(sandbox) {
		return nil
	}

	// fetch the custom injection configuration using client.Get
	config := &corev1.ConfigMap{}
	err := client.Get(ctx, types.NamespacedName{
		Namespace: utils.DefaultSandboxDeployNamespace,
		Name:      SandboxInjectionConfigName,
	}, config)
	if err != nil {
		if errors.IsNotFound(err) {
			logger.V(consts.DebugLogLevel).Info("injection configuration configmap not found", "configmapKey",
				fmt.Sprintf("%s/%s", utils.DefaultSandboxDeployNamespace, SandboxInjectionConfigName))
			return nil
		}
		logger.Error(err, "failed to fetch injection configuration")
		return err
	}
	return doSidecarInjection(ctx, sandbox, podSpec, config.Data)
}
