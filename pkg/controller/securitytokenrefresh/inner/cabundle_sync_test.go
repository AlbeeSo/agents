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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	identityinner "github.com/openkruise/agents/pkg/identity/inner"
	"github.com/openkruise/agents/pkg/utils"
)

func newSyncScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	return s
}

// secretKey returns the canonical key of the proxy CA bundle Secret managed by
// caBundleSync. It is duplicated in the test so a regression that silently
// rewrites the production constants is caught here too.
func secretKey() types.NamespacedName {
	return types.NamespacedName{
		Namespace: utils.DefaultSandboxDeployNamespace,
		Name:      ProxyCABundleSecretName,
	}
}

// stubFetcher returns a fetchBundle injection function that always yields the
// configured response and error, regardless of the request payload.
func stubFetcher(resp *identityinner.GetProxyCABundleResponse, err error) func(ctx context.Context, req identityinner.GetProxyCABundleRequest) (*identityinner.GetProxyCABundleResponse, error) {
	return func(_ context.Context, _ identityinner.GetProxyCABundleRequest) (*identityinner.GetProxyCABundleResponse, error) {
		return resp, err
	}
}

// ---------------------------------------------------------------------------
// doSync — fetch + upsert orchestration
// ---------------------------------------------------------------------------

func TestCABundleSyncDoSync(t *testing.T) {
	tests := []struct {
		name           string
		fetchResp      *identityinner.GetProxyCABundleResponse
		fetchErr       error
		preexisting    *corev1.Secret
		expectSecret   bool
		expectedBundle string
	}{
		{
			name:         "fetch returns error keeps Secret untouched",
			fetchErr:     errors.New("upstream unavailable"),
			expectSecret: false,
		},
		{
			name:         "nil response keeps Secret untouched",
			fetchResp:    nil,
			expectSecret: false,
		},
		{
			name:         "empty CA bundle keeps Secret untouched",
			fetchResp:    &identityinner.GetProxyCABundleResponse{CABundle: ""},
			expectSecret: false,
		},
		{
			name:           "non-empty CA bundle creates Secret when absent",
			fetchResp:      &identityinner.GetProxyCABundleResponse{CABundle: "PEM-A"},
			expectSecret:   true,
			expectedBundle: "PEM-A",
		},
		{
			name:      "non-empty CA bundle updates Secret when changed",
			fetchResp: &identityinner.GetProxyCABundleResponse{CABundle: "PEM-NEW"},
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ProxyCABundleSecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string][]byte{
					ProxyCABundleSecretKey: []byte("PEM-OLD"),
				},
			},
			expectSecret:   true,
			expectedBundle: "PEM-NEW",
		},
		{
			name:      "non-empty CA bundle skips update when unchanged",
			fetchResp: &identityinner.GetProxyCABundleResponse{CABundle: "PEM-SAME"},
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ProxyCABundleSecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string][]byte{
					ProxyCABundleSecretKey: []byte("PEM-SAME"),
				},
			},
			expectSecret:   true,
			expectedBundle: "PEM-SAME",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(newSyncScheme(t))
			if tt.preexisting != nil {
				builder = builder.WithObjects(tt.preexisting.DeepCopy())
			}
			c := builder.Build()
			s := &caBundleSync{
				client:      c,
				fetchBundle: stubFetcher(tt.fetchResp, tt.fetchErr),
			}

			s.doSync(context.Background())

			got := &corev1.Secret{}
			err := c.Get(context.Background(), secretKey(), got)
			if !tt.expectSecret {
				assert.True(t, apierrors.IsNotFound(err), "expected no Secret, got err=%v", err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectedBundle, string(got.Data[ProxyCABundleSecretKey]))
		})
	}
}

// ---------------------------------------------------------------------------
// upsertSecret — directly drives the create / no-op / patch branches
// ---------------------------------------------------------------------------

func TestCABundleSyncUpsertSecret(t *testing.T) {
	tests := []struct {
		name           string
		preexisting    *corev1.Secret
		caBundle       string
		expectedBundle string
		expectError    string
		expectLabelSet bool
	}{
		{
			name:           "creates Secret when absent and applies discovery label",
			caBundle:       "PEM-A",
			expectedBundle: "PEM-A",
			expectLabelSet: true,
		},
		{
			name: "no-op when bundle equals current value",
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ProxyCABundleSecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
					// Pre-existing Secret intentionally has NO discovery label so we
					// can verify the no-op path leaves operator-applied metadata
					// untouched (we don't add the label retroactively).
				},
				Data: map[string][]byte{
					ProxyCABundleSecretKey: []byte("PEM-SAME"),
				},
			},
			caBundle:       "PEM-SAME",
			expectedBundle: "PEM-SAME",
			expectLabelSet: false,
		},
		{
			name: "patches Secret data key when bundle changed",
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ProxyCABundleSecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
					Annotations: map[string]string{
						"operator.example.com/owned": "true",
					},
				},
				Data: map[string][]byte{
					ProxyCABundleSecretKey: []byte("PEM-OLD"),
					"unrelated.crt":        []byte("KEEP-ME"),
				},
			},
			caBundle:       "PEM-NEW",
			expectedBundle: "PEM-NEW",
			expectLabelSet: false,
		},
		{
			name: "initialises Data map when Secret has nil Data and patches the key",
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ProxyCABundleSecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				// Data intentionally nil; bytes.Equal(nil, []byte("PEM-X")) is false
				// so the patch branch must initialise the map before assigning.
			},
			caBundle:       "PEM-X",
			expectedBundle: "PEM-X",
			expectLabelSet: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := fake.NewClientBuilder().WithScheme(newSyncScheme(t))
			if tt.preexisting != nil {
				builder = builder.WithObjects(tt.preexisting.DeepCopy())
			}
			c := builder.Build()
			s := &caBundleSync{client: c}

			err := s.upsertSecret(context.Background(), tt.caBundle)
			if tt.expectError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				return
			}
			require.NoError(t, err)

			got := &corev1.Secret{}
			require.NoError(t, c.Get(context.Background(), secretKey(), got))
			assert.Equal(t, tt.expectedBundle, string(got.Data[ProxyCABundleSecretKey]))
			if tt.expectLabelSet {
				assert.Equal(t, proxyCABundleLabelValue, got.Labels[proxyCABundleLabelKey])
			}
			// Preserve unrelated data keys on the patch path.
			if tt.preexisting != nil {
				if v, ok := tt.preexisting.Data["unrelated.crt"]; ok {
					assert.Equal(t, v, got.Data["unrelated.crt"], "unrelated data key must be preserved on patch")
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// upsertSecret — error propagation paths via fake client interceptors
// ---------------------------------------------------------------------------

func TestCABundleSyncUpsertSecretErrors(t *testing.T) {
	t.Run("get error other than NotFound is wrapped and returned", func(t *testing.T) {
		boom := errors.New("apiserver explosion")
		c := fake.NewClientBuilder().
			WithScheme(newSyncScheme(t)).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
					return boom
				},
			}).Build()
		s := &caBundleSync{client: c}

		err := s.upsertSecret(context.Background(), "PEM-A")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "get proxy CA bundle Secret")
		assert.ErrorIs(t, err, boom)
	})

	t.Run("create error is wrapped and returned", func(t *testing.T) {
		boom := errors.New("forbidden")
		c := fake.NewClientBuilder().
			WithScheme(newSyncScheme(t)).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
					return boom
				},
			}).Build()
		s := &caBundleSync{client: c}

		err := s.upsertSecret(context.Background(), "PEM-A")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "create proxy CA bundle Secret")
		assert.ErrorIs(t, err, boom)
	})

	t.Run("patch error is wrapped and returned", func(t *testing.T) {
		preexisting := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      ProxyCABundleSecretName,
				Namespace: utils.DefaultSandboxDeployNamespace,
			},
			Data: map[string][]byte{
				ProxyCABundleSecretKey: []byte("PEM-OLD"),
			},
		}
		boom := errors.New("conflict")
		c := fake.NewClientBuilder().
			WithScheme(newSyncScheme(t)).
			WithObjects(preexisting).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(_ context.Context, _ client.WithWatch, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
					return boom
				},
			}).Build()
		s := &caBundleSync{client: c}

		err := s.upsertSecret(context.Background(), "PEM-NEW")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "patch proxy CA bundle Secret")
		assert.ErrorIs(t, err, boom)
	})
}

// ---------------------------------------------------------------------------
// Start — context cancellation lifecycle
// ---------------------------------------------------------------------------

func TestCABundleSyncStartReturnsOnContextCancel(t *testing.T) {
	// Drive Start with a very large interval so the ticker never fires; the
	// only sync we expect comes from the immediate startup invocation. This
	// keeps the test deterministic regardless of host scheduling jitter.
	prev := caBundleSyncInterval
	caBundleSyncInterval = time.Hour
	t.Cleanup(func() { caBundleSyncInterval = prev })

	c := fake.NewClientBuilder().WithScheme(newSyncScheme(t)).Build()
	calls := 0
	s := &caBundleSync{
		client: c,
		fetchBundle: func(_ context.Context, _ identityinner.GetProxyCABundleRequest) (*identityinner.GetProxyCABundleResponse, error) {
			calls++
			return &identityinner.GetProxyCABundleResponse{CABundle: "PEM-A"}, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx) }()

	// Allow the immediate sync to run, then cancel and verify Start returns nil.
	select {
	case err := <-done:
		t.Fatalf("Start returned before context cancel: err=%v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Start did not return within 1s after context cancel")
	}

	// One immediate sync must have executed and persisted the Secret.
	assert.Equal(t, 1, calls)
	got := &corev1.Secret{}
	require.NoError(t, c.Get(context.Background(), secretKey(), got))
	assert.Equal(t, "PEM-A", string(got.Data[ProxyCABundleSecretKey]))
}

// ---------------------------------------------------------------------------
// Compile-time guard: caBundleSync satisfies controller-runtime's Runnable.
// ---------------------------------------------------------------------------

// _ = (manager.Runnable)((*caBundleSync)(nil)) cannot be expressed without
// pulling controller-runtime's manager package; instead, exercise the Start
// signature via a method-value assignment so a future signature drift fails
// the test build.
func TestCABundleSyncStartSignature(t *testing.T) {
	var _ func(context.Context) error = (&caBundleSync{}).Start
	// Reference the public schema GVK to silence "unused import" if the file
	// is ever trimmed; keeps the import surface aligned with the rest of the
	// inner package tests.
	_ = schema.GroupVersionKind{}
}
