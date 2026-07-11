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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
)

// generateSelfSignedPEM produces a self-signed certificate and its EC private key in
// PEM form. The certificate is a CA so it can double as both the RootCAs entry and the
// client certificate in mTLS byte-path tests.
func generateSelfSignedPEM(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "identity-provider-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})

	keyDER, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

// withFakeSecretClient overrides the package-level secretClientBuilder with a fake
// clientset seeded with objs, restoring the original builder on cleanup.
func withFakeSecretClient(t *testing.T, objs ...runtime.Object) {
	t.Helper()
	old := secretClientBuilder
	cs := kubernetesfake.NewSimpleClientset(objs...)
	secretClientBuilder = func() (kubernetes.Interface, error) { return cs, nil }
	t.Cleanup(func() { secretClientBuilder = old })
}

// ---------------------------------------------------------------------------
// buildTLSConfig: in-memory byte material (sandbox-manager credential source)
// ---------------------------------------------------------------------------

func TestBuildTLSConfig_FromBytes(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedPEM(t)

	tests := []struct {
		name        string
		opts        IdentityProviderOptions
		expectError string
		expectCert  bool // client certificate loaded
		expectCA    bool // custom RootCAs set
	}{
		{
			name:       "valid CAData sets RootCAs",
			opts:       IdentityProviderOptions{CAData: certPEM},
			expectCA:   true,
			expectCert: false,
		},
		{
			name:       "valid CertData and KeyData load client certificate",
			opts:       IdentityProviderOptions{CertData: certPEM, KeyData: keyPEM},
			expectCert: true,
		},
		{
			name:        "invalid CAData returns parse error",
			opts:        IdentityProviderOptions{CAData: []byte("not-a-pem")},
			expectError: "failed to parse CA certificate",
		},
		{
			name:        "invalid CertData and KeyData returns load error",
			opts:        IdentityProviderOptions{CertData: []byte("bad-cert"), KeyData: []byte("bad-key")},
			expectError: "failed to load client certificate (in-memory)",
		},
		{
			name:       "only CertData without KeyData skips mTLS without error",
			opts:       IdentityProviderOptions{CertData: certPEM},
			expectCert: false,
		},
		{
			name:       "CAData takes precedence over CAFile",
			opts:       IdentityProviderOptions{CAData: certPEM, CAFile: "/non-existent/ca.crt"},
			expectCA:   true,
			expectCert: false,
		},
		{
			name:       "CertData and KeyData take precedence over CertFile and KeyFile",
			opts:       IdentityProviderOptions{CertData: certPEM, KeyData: keyPEM, CertFile: "/non-existent/c.crt", KeyFile: "/non-existent/c.key"},
			expectCert: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tlsConfig, err := buildTLSConfig(tt.opts)
			if tt.expectError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, tlsConfig)
			if tt.expectCA {
				assert.NotNil(t, tlsConfig.RootCAs)
			} else {
				assert.Nil(t, tlsConfig.RootCAs)
			}
			if tt.expectCert {
				assert.Len(t, tlsConfig.Certificates, 1)
			} else {
				assert.Empty(t, tlsConfig.Certificates)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// identityProviderClient.Invoke: per-request token resolution via tokenFunc
// ---------------------------------------------------------------------------

func TestIdentityProviderClient_Invoke_TokenFunc(t *testing.T) {
	t.Run("token resolved per request from tokenFunc, ignoring static authToken", func(t *testing.T) {
		var gotAuth string
		var calls int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"ok": "1"})
		}))
		defer server.Close()

		client := &identityProviderClient{
			endpoint:   server.URL,
			authToken:  "static-should-be-ignored",
			httpClient: server.Client(),
			tokenFunc: func() (string, error) {
				calls++
				return fmt.Sprintf("dynamic-%d", calls), nil
			},
		}

		var out map[string]string
		require.NoError(t, client.Invoke(context.Background(), ActionIssueToken, map[string]string{}, &out))
		assert.Equal(t, "Bearer dynamic-1", gotAuth)

		require.NoError(t, client.Invoke(context.Background(), ActionIssueToken, map[string]string{}, &out))
		assert.Equal(t, "Bearer dynamic-2", gotAuth, "token should be re-read on every request")
	})

	t.Run("tokenFunc error surfaces without making the request", func(t *testing.T) {
		client := &identityProviderClient{
			endpoint:   "https://idp.example.com",
			httpClient: http.DefaultClient,
			tokenFunc:  func() (string, error) { return "", fmt.Errorf("token file missing") },
		}
		err := client.Invoke(context.Background(), ActionIssueToken, map[string]string{}, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to resolve identity provider auth token")
		assert.Contains(t, err.Error(), "token file missing")
	})
}

// ---------------------------------------------------------------------------
// InstallSecretBackedProviderFromEnv: enablement guard
// ---------------------------------------------------------------------------

func TestInstallSecretBackedProviderFromEnv_Guard(t *testing.T) {
	tests := []struct {
		name        string
		source      string
		endpoint    string
		expectError string
	}{
		{name: "empty source is a no-op", source: "", expectError: ""},
		{name: "file source is a no-op", source: "file", expectError: ""},
		{name: "file source is case-insensitive", source: "FILE", expectError: ""},
		{name: "unknown source returns error", source: "vault", expectError: "unknown IDENTITY_PROVIDER_CREDENTIAL_SOURCE"},
		{name: "secret source without endpoint returns error", source: "secret", endpoint: "", expectError: "IDENTITY_PROVIDER_ENDPOINT not set"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(EnvIdentityProviderCredentialSource, tt.source)
			t.Setenv(EnvIdentityProviderEndpoint, tt.endpoint)

			err := InstallSecretBackedProviderFromEnv()
			if tt.expectError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				return
			}
			require.NoError(t, err)
		})
	}
}

// ---------------------------------------------------------------------------
// fetchClientCertSecret / secretBackedOptionsFromEnv
// ---------------------------------------------------------------------------

func newCertSecret(name, namespace string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Data:       data,
	}
}

func TestFetchClientCertSecret(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedPEM(t)

	t.Run("reads material from default secret", func(t *testing.T) {
		withFakeSecretClient(t, newCertSecret(DefaultClientCertSecretName, DefaultClientCertSecretNamespace, map[string][]byte{
			SecretDataKeyCACert:     certPEM,
			SecretDataKeyClientCert: certPEM,
			SecretDataKeyClientKey:  keyPEM,
		}))

		ca, cert, key, err := fetchClientCertSecret()
		require.NoError(t, err)
		assert.Equal(t, certPEM, ca)
		assert.Equal(t, certPEM, cert)
		assert.Equal(t, keyPEM, key)
	})

	t.Run("honors secret name and namespace overrides", func(t *testing.T) {
		t.Setenv(EnvIdentityProviderClientCertSecret, "custom-cert")
		t.Setenv(EnvIdentityProviderClientCertNamespace, "custom-ns")
		withFakeSecretClient(t, newCertSecret("custom-cert", "custom-ns", map[string][]byte{
			SecretDataKeyClientCert: certPEM,
			SecretDataKeyClientKey:  keyPEM,
		}))

		ca, cert, key, err := fetchClientCertSecret()
		require.NoError(t, err)
		assert.Empty(t, ca, "ca.crt is optional")
		assert.Equal(t, certPEM, cert)
		assert.Equal(t, keyPEM, key)
	})

	t.Run("missing client cert data key returns error", func(t *testing.T) {
		withFakeSecretClient(t, newCertSecret(DefaultClientCertSecretName, DefaultClientCertSecretNamespace, map[string][]byte{
			SecretDataKeyClientKey: keyPEM,
		}))

		_, _, _, err := fetchClientCertSecret()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing")
	})

	t.Run("secret not found returns error", func(t *testing.T) {
		withFakeSecretClient(t) // no objects seeded
		_, _, _, err := fetchClientCertSecret()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to get identity provider client certificate secret")
	})
}

func TestSecretBackedOptionsFromEnv(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedPEM(t)
	withFakeSecretClient(t, newCertSecret(DefaultClientCertSecretName, DefaultClientCertSecretNamespace, map[string][]byte{
		SecretDataKeyCACert:     certPEM,
		SecretDataKeyClientCert: certPEM,
		SecretDataKeyClientKey:  keyPEM,
	}))

	tokenDir := t.TempDir()
	tokenFile := filepath.Join(tokenDir, "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("  projected-token\n"), 0600))
	t.Setenv(EnvIdentityProviderTokenFile, tokenFile)
	t.Setenv(EnvIdentityProviderTimeout, "7s")

	opts, err := secretBackedOptionsFromEnv("https://idp.example.com/token")
	require.NoError(t, err)

	assert.Equal(t, "https://idp.example.com/token", opts.Endpoint)
	assert.Equal(t, certPEM, opts.CAData)
	assert.Equal(t, certPEM, opts.CertData)
	assert.Equal(t, keyPEM, opts.KeyData)
	assert.Equal(t, 7*time.Second, opts.Timeout)
	require.NotNil(t, opts.TokenFunc)

	token, err := opts.TokenFunc()
	require.NoError(t, err)
	assert.Equal(t, "projected-token", token, "token should be trimmed and read fresh")
}

func TestSecretBackedOptionsFromEnv_TokenFileMissing(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedPEM(t)
	withFakeSecretClient(t, newCertSecret(DefaultClientCertSecretName, DefaultClientCertSecretNamespace, map[string][]byte{
		SecretDataKeyClientCert: certPEM,
		SecretDataKeyClientKey:  keyPEM,
	}))
	t.Setenv(EnvIdentityProviderTokenFile, filepath.Join(t.TempDir(), "does-not-exist"))

	opts, err := secretBackedOptionsFromEnv("https://idp.example.com/token")
	require.NoError(t, err)
	require.NotNil(t, opts.TokenFunc)

	_, err = opts.TokenFunc()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to read identity provider token file")
}

// ---------------------------------------------------------------------------
// envOrDefault
// ---------------------------------------------------------------------------

func TestEnvOrDefault(t *testing.T) {
	const key = "IDENTITY_PROVIDER_TEST_ENV_OR_DEFAULT"
	t.Run("returns default when unset", func(t *testing.T) {
		t.Setenv(key, "")
		assert.Equal(t, "fallback", envOrDefault(key, "fallback"))
	})
	t.Run("returns default when whitespace only", func(t *testing.T) {
		t.Setenv(key, "   ")
		assert.Equal(t, "fallback", envOrDefault(key, "fallback"))
	})
	t.Run("returns trimmed value when set", func(t *testing.T) {
		t.Setenv(key, "  value  ")
		assert.Equal(t, "value", envOrDefault(key, "fallback"))
	})
}
