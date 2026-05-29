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

// Package inner hosts the enterprise-only identity provider implementation.
//
// It is physically isolated from the community baseline package pkg/identity:
//   - The community baseline files in pkg/identity (interface.go, types.go,
//     common_provider.go, default_provider.go, security_token_propagator.go, etc.)
//     are NEVER modified by the enterprise build. This package only consumes their
//     exported API surface (IdentityProvider, TokenRequest/Response, RegisterProvider,
//     NewDefaultIdentityProvider).
//   - The package-level provider in the community baseline stays as the UUID baseline
//     in community builds, because cmd binaries in community do not blank-import this
//     subpackage.
//   - This subpackage maintains its OWN propagator registry; it does not touch the
//     community SecurityTokenPropagator slice. As a result, the community
//     security_token_propagator.go file remains a no-op extension point that is
//     simply unused by the enterprise build (and unused by community deployments).
//
// Why a lazy wrapper instead of a direct buildSecureProvider() call here:
//
//	SecurityIdentityProviderGate must control whether the enterprise provider is
//	actually constructed (no env reads, no HTTP client, no mTLS material when the
//	gate is off). However, all package init() functions run BEFORE main() invokes
//	pflag.Parse(), which is where --feature-gates=SecurityIdentityProvider=true is
//	applied to utilfeature.DefaultMutableFeatureGate. Evaluating the gate here in
//	init() would therefore always read the static default (false) and silently
//	ignore an operator-supplied flag — defeating the purpose of the feature gate.
//
//	Instead we register a lazySecureProvider whose first call (always after
//	pflag.Parse() because token issuance only happens during sandbox claim) inspects
//	the live gate value and only then decides whether to build the enterprise
//	secureIdentityProvider or to keep the community UUID baseline.
package inner

import (
	"github.com/openkruise/agents/pkg/identity"
)

// globalLazyProvider is the inner-owned singleton installed via
// identity.RegisterProvider. Enterprise extension points that need to invoke
// inner-only methods (e.g. the package-level GetProxyCABundle helper in
// proxy_ca_bundle.go) reference it directly so they can call enterprise-only
// methods without requiring the community baseline package pkg/identity to
// expose a getter — adding such a getter would violate the X-plan
// physical-isolation rule that "community baseline files are NEVER modified
// by the enterprise build". The variable is set exactly once during init()
// and read-only afterwards, so no synchronization is required.
var globalLazyProvider *lazySecureProvider

// init installs a lazy enterprise IdentityProvider as the package-level provider
// of pkg/identity. This file is exclusive to enterprise builds; community builds
// do not link this subpackage, so the package-level provider stays as the
// UUID-based no-op implementation in those environments.
func init() {
	globalLazyProvider = newLazySecureProvider()
	identity.RegisterProvider(globalLazyProvider)
}
