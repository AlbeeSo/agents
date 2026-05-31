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
	trafficproxy "github.com/openkruise/agents/pkg/utils/sidecarutils/traffic-proxy"
)

// InjectSandboxRuntimesUsingCache is the inner pod-creation entrypoint for
// sidecar injection.
func InjectSandboxRuntimesUsingCache(ctx context.Context, sandbox *agentsv1alpha1.Sandbox, pod *corev1.Pod, client client.Client) error {
	logger := logf.FromContext(ctx).WithValues("sandbox", klog.KObj(sandbox))
	if !shouldInjectRuntimes(sandbox, pod) {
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

	// Reuse the community baseline doSidecarInjection by feeding it a *Sandbox.
	// When the traffic-proxy runtime needs to be injected on top of what the
	// user declared in Spec.Runtimes, DeepCopy the sandbox before mutating it
	// so the original object (owned by the caller / informer cache) is left
	// untouched. Append the runtime idempotently in case it is already present.
	sb := sandbox
	if trafficproxy.ShouldInjectTrafficProxy(pod) {
		sb = sandbox.DeepCopy()
		hasTrafficProxy := false
		for _, r := range sb.Spec.Runtimes {
			if r.Name == agentsv1alpha1.RuntimeConfigForInjectTrafficProxy {
				hasTrafficProxy = true
				break
			}
		}
		if !hasTrafficProxy {
			sb.Spec.Runtimes = append(sb.Spec.Runtimes, agentsv1alpha1.RuntimeConfig{
				Name: agentsv1alpha1.RuntimeConfigForInjectTrafficProxy,
			})
		}
	}

	return doSidecarInjection(ctx, sb, pod, config.Data)
}

func shouldInjectRuntimes(sandbox *agentsv1alpha1.Sandbox, pod *corev1.Pod) bool {
	return len(sandbox.Spec.Runtimes) > 0 || trafficproxy.ShouldInjectTrafficProxy(pod)
}
