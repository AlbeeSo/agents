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

package identity

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/features"
	utilfeature "github.com/openkruise/agents/pkg/utils/feature"
)

func TestNewLazySecureProvider(t *testing.T) {
	p := newLazySecureProvider()
	require.NotNil(t, p)
	assert.Nil(t, p.real, "real provider should be nil before resolution")
}

func TestLazySecureProvider_Resolve(t *testing.T) {
	tests := []struct {
		name           string
		gateEnabled    bool
		expectDefault  bool // true means should resolve to defaultTokenProvider (UUID baseline)
		expectFailing  bool // true means should resolve to failingProvider
	}{
		{
			name:          "feature gate disabled returns UUID baseline",
			gateEnabled:   false,
			expectDefault: true,
		},
		{
			name:          "feature gate enabled but endpoint not set returns failingProvider",
			gateEnabled:   true,
			expectFailing: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clear endpoint env to ensure buildSecureProvider sees no endpoint.
			t.Setenv(EnvIdentityProviderEndpoint, "")

			// Set feature gate.
			require.NoError(t, utilfeature.DefaultMutableFeatureGate.SetFromMap(
				map[string]bool{string(features.SecurityIdentityProviderGate): tt.gateEnabled}))
			defer func() {
				_ = utilfeature.DefaultMutableFeatureGate.SetFromMap(
					map[string]bool{string(features.SecurityIdentityProviderGate): false})
			}()

			p := newLazySecureProvider()
			resolved := p.resolve()

			require.NotNil(t, resolved)
			if tt.expectDefault {
				_, ok := resolved.(*defaultTokenProvider)
				assert.True(t, ok, "expected defaultTokenProvider (UUID baseline)")
			}
			if tt.expectFailing {
				fp, ok := resolved.(*failingProvider)
				assert.True(t, ok, "expected failingProvider when gate enabled but endpoint missing")
				assert.Contains(t, fp.reason, EnvIdentityProviderEndpoint)
			}
		})
	}
}

func TestLazySecureProvider_Resolve_OnlyOnce(t *testing.T) {
	t.Setenv(EnvIdentityProviderEndpoint, "")
	require.NoError(t, utilfeature.DefaultMutableFeatureGate.SetFromMap(
		map[string]bool{string(features.SecurityIdentityProviderGate): false}))
	defer func() {
		_ = utilfeature.DefaultMutableFeatureGate.SetFromMap(
			map[string]bool{string(features.SecurityIdentityProviderGate): false})
	}()

	p := newLazySecureProvider()

	// Resolve multiple times concurrently.
	var wg sync.WaitGroup
	results := make([]IdentityProvider, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = p.resolve()
		}(i)
	}
	wg.Wait()

	// All results should be the same instance.
	for i := 1; i < 10; i++ {
		assert.Same(t, results[0], results[i], "resolve() should return the same instance every time")
	}
}

func TestLazySecureProvider_IssueToken_DelegatesToResolved(t *testing.T) {
	t.Setenv(EnvIdentityProviderEndpoint, "")
	require.NoError(t, utilfeature.DefaultMutableFeatureGate.SetFromMap(
		map[string]bool{string(features.SecurityIdentityProviderGate): false}))
	defer func() {
		_ = utilfeature.DefaultMutableFeatureGate.SetFromMap(
			map[string]bool{string(features.SecurityIdentityProviderGate): false})
	}()

	p := newLazySecureProvider()
	resp, err := p.IssueToken(context.Background(), TokenRequest{TokenType: TokenTypeAgent})

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.NotEmpty(t, resp.AccessToken, "should produce a UUID token from baseline provider")
}

func TestLazySecureProvider_PropagateSecurityToken_DelegatesToResolved(t *testing.T) {
	t.Setenv(EnvIdentityProviderEndpoint, "")
	require.NoError(t, utilfeature.DefaultMutableFeatureGate.SetFromMap(
		map[string]bool{string(features.SecurityIdentityProviderGate): false}))
	defer func() {
		_ = utilfeature.DefaultMutableFeatureGate.SetFromMap(
			map[string]bool{string(features.SecurityIdentityProviderGate): false})
	}()

	p := newLazySecureProvider()
	sbx := &agentsv1alpha1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
	}
	err := p.PropagateSecurityToken(context.Background(), sbx, &TokenResponse{AccessToken: "tok"})
	assert.NoError(t, err, "UUID baseline PropagateSecurityToken is a no-op")
}

func TestInnerConfig_InitRegistersLazyProvider(t *testing.T) {
	// The init() in inner_config.go has already run by the time this test executes.
	// The global provider should be the lazySecureProvider directly (no fallback wrapper).
	require.NotNil(t, provider)
	_, ok := provider.(*lazySecureProvider)
	assert.True(t, ok, "global provider should be *lazySecureProvider after RegisterProvider")
}

func TestLazySecureProvider_ImplementsIdentityProvider(t *testing.T) {
	// Compile-time check that lazySecureProvider implements IdentityProvider.
	var _ IdentityProvider = (*lazySecureProvider)(nil)

	// Verify SecurityIdentityProviderGate is a known feature gate by checking
	// that Enabled() does not panic (unknown gates would panic).
	_ = utilfeature.DefaultFeatureGate.Enabled(features.SecurityIdentityProviderGate)
}
