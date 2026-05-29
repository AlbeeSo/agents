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
	"context"

	"github.com/openkruise/agents/pkg/identity"
)

// GetProxyCABundleRequest is the request payload for fetching the proxy CA
// certificate bundle from the enterprise identity provider service.
type GetProxyCABundleRequest struct {
	// IncludeSystemCA controls whether the response also embeds the
	// system-level CA certificates in addition to the proxy CA. Most
	// downstream consumers (e.g. the agent-runtime sidecar TLS verifier)
	// want a complete trust bundle rather than chasing two separate stores,
	// so callers typically set this to true.
	IncludeSystemCA bool `json:"includeSystemCA"`
}

// GetProxyCABundleResponse is the response payload returned by the enterprise
// identity provider service for a GetProxyCABundle action.
type GetProxyCABundleResponse struct {
	// RequestID is the upstream-assigned correlation id for the call. It is
	// surfaced in logs to make multi-hop troubleshooting tractable.
	RequestID string `json:"requestId"`

	// CABundle is the PEM-encoded CA certificate bundle used by the proxy
	// stack for TLS verification. An empty value means "no proxy CA
	// configured" and is a valid response that callers must tolerate
	// without error.
	CABundle string `json:"caBundle"`
}

// InnerIdentityProvider extends the community identity.IdentityProvider with
// enterprise-only capabilities such as fetching the proxy CA bundle. The
// interface is declared in the inner subpackage to keep the community baseline
// unchanged while still allowing enterprise call sites to discover the extra
// methods through a type assertion.
//
// Provider behaviour by deployment mode:
//   - Community baseline (defaultIdentityProvider): does NOT implement
//     InnerIdentityProvider, so the package-level GetProxyCABundle helper
//     short-circuits to an empty response. This conveys "no proxy CA
//     configured" without ever contacting an external service.
//   - Enterprise deployment (secureIdentityProvider): implements the full
//     interface and routes the call to the identity provider service over
//     HTTPS, reusing the same client / mTLS / timeout configuration as
//     IssueToken.
//   - failingProvider (enterprise deployment with mis-configuration):
//     implements InnerIdentityProvider but every call surfaces the original
//     construction failure, ensuring operators see a configuration error
//     rather than a silently empty bundle that could later be mistaken for
//     "no proxy CA configured" and lead to unverified TLS connections.
type InnerIdentityProvider interface {
	identity.IdentityProvider

	// GetProxyCABundle fetches the proxy CA certificate bundle.
	GetProxyCABundle(ctx context.Context, req GetProxyCABundleRequest) (*GetProxyCABundleResponse, error)
}

// GetProxyCABundle returns the proxy CA certificate bundle through the
// inner-owned lazySecureProvider singleton installed by config.go's init.
// The lookup is intentionally NOT routed through identity.GetProvider() —
// the community baseline does not expose such a getter, and adding one
// would violate the "community baseline files are never modified by the
// enterprise build" physical-isolation rule.
//
// Behaviour by deployment mode:
//   - SecurityIdentityProviderGate disabled: lazySecureProvider.resolve()
//     materialises the community UUID baseline, which does NOT implement
//     InnerIdentityProvider; the helper returns an empty response with no
//     error — the documented "no proxy CA configured" community semantics.
//   - SecurityIdentityProviderGate enabled, secureIdentityProvider succeeds:
//     the call is routed to the identity provider service over HTTPS.
//   - SecurityIdentityProviderGate enabled, mis-configured: failingProvider
//     surfaces the original construction failure instead of an empty bundle.
//
// When the inner subpackage is not blank-imported (e.g. a community-only
// build), globalLazyProvider is nil and the helper short-circuits to an
// empty response so callers do not have to special-case that build mode.
func GetProxyCABundle(ctx context.Context, req GetProxyCABundleRequest) (*GetProxyCABundleResponse, error) {
	if globalLazyProvider == nil {
		return &GetProxyCABundleResponse{}, nil
	}
	return globalLazyProvider.GetProxyCABundle(ctx, req)
}
