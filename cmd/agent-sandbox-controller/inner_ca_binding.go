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

package main

import (
	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/identity"
	identityinner "github.com/openkruise/agents/pkg/identity/inner"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
	"github.com/openkruise/agents/pkg/utils/sidecarutils"
)

func init() {
	// Enterprise override: bind the gateway CA spec's EnabledFor predicate with
	// a broader condition than the community baseline.
	//
	// This binding runs after the community ca_binding.go init() and overwrites
	// whatever the community registered, because BindCAEnabledFor replaces the
	// existing predicate for the same Name.
	//
	// The caller side (acs_control.go) gates entry via shouldInjectCABundles()
	// which checks SecurityIdentityProviderGate. Once inside the pipeline, this
	// predicate decides per-sandbox enablement by OR-ing two conditions:
	//   - Standard runtime check: sandbox.spec.runtimes declares traffic-proxy.
	//   - ACS annotation opt-in: sandbox template carries the enhanced-traffic-
	//     policy annotation, enabling CA injection even without explicit runtime
	//     config.
	registerCABinding(func() {
		if utilfeature.DefaultFeatureGate.Enabled(features.SecurityIdentityProviderGate) {
			identity.BindCAEnabledFor(identity.GatewayCABundleName, func(sbx *agentsv1alpha1.Sandbox) bool {
				return sidecarutils.IsRuntimeEnabled(sbx, agentsv1alpha1.RuntimeConfigForInjectTrafficProxy) ||
					identityinner.InnerShouldInjectCABundles(sbx)
			})

			// Storage CA is enabled when the sandbox declares CSI mount runtime.
			identity.BindCAEnabledFor(identityinner.StorageCABundleName, func(sbx *agentsv1alpha1.Sandbox) bool {
				return sidecarutils.IsRuntimeEnabled(sbx, agentsv1alpha1.RuntimeConfigForInjectCsiMount)
			})
		}
	})
}
