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

package inner

import (
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/openkruise/agents/pkg/controller/securitytokenrefresh"
	"github.com/openkruise/agents/pkg/features"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

// init wires the enterprise CA bundle sync into the SecurityTokenRefresh
// controller through the SetupHook extension point published by the community
// baseline package. The hook is invoked by Add() after the reconciler has
// been registered with the manager but before Add returns, so:
//   - If the SecurityIdentityProvider feature gate is OFF, Add returns early
//     and the hook is never executed; no Runnable is added.
//   - If the gate is ON, mgr.Add wires the caBundleSync and fileCertSync
//     Runnables into the manager's runnable group, where controller-runtime
//     starts them (in their own goroutines) immediately after the informer
//     cache has synced.
//
// The hook also defensively re-checks SecurityIdentityProviderGate before
// registering the Runnables. This makes the inner package's intent explicit
// and protects against accidental registration if the caller's gate check is
// ever relaxed.
//
// Keeping the registration here — rather than in the community baseline —
// preserves the X-plan physical-isolation rule: the community
// pkg/controller/securitytokenrefresh package has no awareness of the
// enterprise CA bundle feature, and a community-only build does not link
// this subpackage at all (the agent-sandbox-controller binary blank-imports
// it via cmd/agent-sandbox-controller/inner.go in the enterprise build).
func init() {
	securitytokenrefresh.RegisterSetupHook(func(mgr manager.Manager) error {
		if !utilfeature.DefaultFeatureGate.Enabled(features.SecurityIdentityProviderGate) {
			return nil
		}
		if err := mgr.Add(&caBundleSync{client: mgr.GetClient()}); err != nil {
			return err
		}
		return mgr.Add(&fileCertSync{
			client:   mgr.GetClient(),
			filePath: StorageCAFilePath,
		})
	})
}
