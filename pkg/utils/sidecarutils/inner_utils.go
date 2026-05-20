/*
Copyright 2026.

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

// InjectPodTemplateCSIAndRuntimeUsingCache injects CSI mount and agent-runtime
// sidecars directly into the given PodSpec for the inner pod-creation path,
// where only the PodSpec (not a full Pod object) is available.
//
// It deliberately handles only the csi and agent-runtime runtimes, reusing the
// shared low-level helpers (parseInjectConfig / setCSIMountContainer /
// setAgentRuntimeContainer / isContainersExists). Other runtimes such as
// egress-control are intentionally ignored here and must be handled via the
// full-Pod entrypoint InjectSandboxRuntimes.
func InjectPodTemplateCSIAndRuntimeUsingCache(ctx context.Context, sandbox *agentsv1alpha1.Sandbox, podSpec *corev1.PodSpec, client client.Client) error {
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(sandbox))
	if !IsRuntimeEnabled(sandbox, agentsv1alpha1.RuntimeConfigForInjectCsiMount) &&
		!IsRuntimeEnabled(sandbox, agentsv1alpha1.RuntimeConfigForInjectAgentRuntime) {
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

	// Dispatch by runtime name. Only csi and agent-runtime are handled here
	// because they operate solely on PodSpec; other runtimes (e.g. egress-control)
	// need the full Pod object and are intentionally skipped in this entrypoint.
	for _, runtime := range sandbox.Spec.Runtimes {
		runtimeInjectConfig, err := parseInjectConfig(ctx, runtime.Name, config.Data)
		if err != nil {
			logger.Error(err, "failed to parse runtime injection configuration", "runtime", runtime.Name)
			return err
		}
		switch runtime.Name {
		case agentsv1alpha1.RuntimeConfigForInjectAgentRuntime:
			if !isContainersExists(podSpec.InitContainers, runtimeInjectConfig.Sidecars) &&
				!isContainersExists(podSpec.Containers, runtimeInjectConfig.Sidecars) {
				setAgentRuntimeContainer(ctx, podSpec, runtimeInjectConfig)
			}
		case agentsv1alpha1.RuntimeConfigForInjectCsiMount:
			if !isContainersExists(podSpec.InitContainers, runtimeInjectConfig.Sidecars) &&
				!isContainersExists(podSpec.Containers, runtimeInjectConfig.Sidecars) {
				setCSIMountContainer(ctx, podSpec, runtimeInjectConfig)
			}
		}
	}
	return nil
}
