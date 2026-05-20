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

package identity

// init installs a lazy enterprise IdentityProvider as the package-level provider.
// This file is exclusive to enterprise builds; community builds do not link it,
// so the package-level provider stays as the UUID-based no-op implementation in
// those environments.
//
// Why a lazy wrapper instead of a direct initSecureProvider() call here:
//
//	SecurityIdentityProviderGate must control whether the enterprise provider is
//	actually constructed (no env reads, no HTTP client, no mTLS material when the
//	gate is off). However, all package init() functions run BEFORE main() invokes
//	pflag.Parse(), which is where --feature-gates=SecurityIdentityProvider=true is
//	applied to utilfeature.DefaultMutableFeatureGate. Evaluating the gate here in
//	init() would therefore always read the static default (false) and silently
//	ignore an operator-supplied flag — defeating the purpose of the feature gate.
//
//	The community baseline files (cmd/sandbox-manager/main.go, default_provider.go,
//	etc.) cannot be modified to add an explicit post-Parse hook. Instead we register
//	a lazySecureProvider whose first call (always after pflag.Parse() because token
//	issuance only happens during sandbox claim) inspects the live gate value and
//	only then decides whether to build the enterprise secureIdentityProvider or to
//	keep the community UUID baseline.
//
// SecurityTokenPropagator handlers (e.g. WriteSecurityTokenToRuntime in
// pkg/utils/identityutils/core/inner_security_token_propagator.go) register themselves into the global propagator registry
// from their own init(). Those packages import pkg/identity, so their inits run after
// this one and the propagator slice is fully populated by the time lazySecureProvider
// resolves. When the gate is off, those propagators remain dead state because the
// resolved provider is the UUID baseline whose PropagateSecurityToken never reads the
// slice.
func init() {
	RegisterProvider(newLazySecureProvider())
}
