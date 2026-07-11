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

package inner

import (
	"context"
	"sync"

	"k8s.io/klog/v2"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/features"
	"github.com/openkruise/agents/pkg/identity"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

// lazySecureProvider defers the secure-provider construction (and the
// SecurityIdentityProviderGate evaluation) to the first call site of the global
// IdentityProvider. It exists to bridge a startup-ordering issue specific to
// Kubernetes-style feature gates:
//
//	All package init() functions run BEFORE main() invokes pflag.Parse(), which
//	is where utilfeature.DefaultMutableFeatureGate.AddFlag() actually applies the
//	user's --feature-gates=SecurityIdentityProvider=true. As a result, evaluating
//	the gate in init() always reads its static default (false) and a deployment
//	that turns the gate on via flag would silently be ignored.
//
// To keep the community baseline (cmd/sandbox-manager/main.go, default_provider.go,
// etc.) untouched, config.go's init() unconditionally registers this lazy wrapper
// via identity.RegisterProvider. The first call to IssueToken or PropagateSecurityToken
// — which always happens after pflag.Parse() — triggers resolve(): it inspects the
// live gate value and, only when the gate is enabled, constructs the enterprise
// secureIdentityProvider (HTTP client, mTLS material, etc.). When the gate is
// disabled, resolve() returns the UUID baseline provider so that no environment
// variables are read, no HTTP client is built and no certificates are loaded —
// preserving the "do not initialize identity provider when the gate is off" contract.
//
// resolve() runs exactly once via sync.Once. From the second call onwards, every
// method is a single indirection over the resolved IdentityProvider, so the
// runtime overhead compared to a directly-registered provider is negligible.
type lazySecureProvider struct {
	once sync.Once
	real identity.IdentityProvider
}

// newLazySecureProvider returns a lazySecureProvider that has not yet been
// resolved. Resolution is performed on the first call to IssueToken or
// PropagateSecurityToken, by which point pflag.Parse() has applied the user's
// feature-gate configuration.
func newLazySecureProvider() *lazySecureProvider {
	return &lazySecureProvider{}
}

// resolve materializes the underlying IdentityProvider on first use. It
// guarantees a single resolution via sync.Once and never returns nil:
//   - SecurityIdentityProviderGate disabled → community UUID baseline (no env
//     reads, no HTTP client, no mTLS material).
//   - SecurityIdentityProviderGate enabled → buildSecureProvider, which returns
//     a failingProvider when misconfigured so that errors are surfaced rather
//     than silently degraded to a meaningless UUID token.
func (l *lazySecureProvider) resolve() identity.IdentityProvider {
	l.once.Do(func() {
		if !utilfeature.DefaultFeatureGate.Enabled(features.SecurityIdentityProviderGate) {
			klog.InfoS("identity provider feature gate disabled, keeping UUID baseline",
				"featureGate", features.SecurityIdentityProviderGate)
			l.real = identity.NewDefaultIdentityProvider()
			return
		}
		l.real = buildSecureProvider()
	})
	return l.real
}

// IssueToken delegates to the resolved provider, triggering lazy resolution on
// the first invocation.
func (l *lazySecureProvider) IssueToken(ctx context.Context, sbx *agentsv1alpha1.Sandbox, claim *agentsv1alpha1.SandboxClaim, req identity.TokenRequest) (*identity.TokenResponse, error) {
	return l.resolve().IssueToken(ctx, sbx, claim, req)
}

// PropagateSecurityToken delegates to the resolved provider, triggering lazy
// resolution on the first invocation.
func (l *lazySecureProvider) PropagateSecurityToken(ctx context.Context, sbx *agentsv1alpha1.Sandbox, tokenResp *identity.TokenResponse) error {
	return l.resolve().PropagateSecurityToken(ctx, sbx, tokenResp)
}

// GetProxyCABundle bridges the InnerIdentityProvider extension to the
// resolved provider. It is the entry point used by the package-level
// GetProxyCABundle helper in proxy_ca_bundle.go.
//
// Behaviour mirrors the lazy resolution contract:
//   - SecurityIdentityProviderGate disabled → resolve() returns the community
//     UUID baseline, which does NOT implement InnerIdentityProvider; this
//     method short-circuits to an empty response, the documented "no proxy CA
//     configured" community semantics.
//   - SecurityIdentityProviderGate enabled → resolve() returns either a
//     secureIdentityProvider (HTTPS call) or a failingProvider (surfaces the
//     original construction error). Both implement InnerIdentityProvider, so
//     the type assertion always succeeds and the call is delegated.
func (l *lazySecureProvider) GetProxyCABundle(ctx context.Context, req GetProxyCABundleRequest) (*GetProxyCABundleResponse, error) {
	provider, ok := l.resolve().(InnerIdentityProvider)
	if !ok {
		return &GetProxyCABundleResponse{}, nil
	}
	return provider.GetProxyCABundle(ctx, req)
}
