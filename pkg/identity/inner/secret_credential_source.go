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
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"

	"github.com/openkruise/agents/pkg/identity"
)

// Environment variable keys and defaults for the Secret-backed credential source.
//
// The sandbox-manager is typically deployed away from the cluster that hosts the
// enterprise identity provider, so it cannot rely on the same volume-mounted
// certificate/token layout used by the in-cluster sandbox-controller. Instead it
// fetches its mTLS client certificate from a Kubernetes Secret via an in-cluster
// client and reads a projected ServiceAccount token from file on every request.
const (
	// EnvIdentityProviderCredentialSource selects where the enterprise identity
	// provider client obtains its transport credentials. Values are compared
	// case-insensitively.
	//   ""/"file" (default): controller behavior — volume-mounted files.
	//   "secret":            sandbox-manager behavior — Secret-backed mTLS client
	//                        certificate + per-request projected token file.
	EnvIdentityProviderCredentialSource = "IDENTITY_PROVIDER_CREDENTIAL_SOURCE"

	// EnvIdentityProviderClientCertSecret overrides the name of the Secret that
	// holds the sandbox-manager mTLS client certificate.
	EnvIdentityProviderClientCertSecret = "IDENTITY_PROVIDER_CLIENT_CERT_SECRET"

	// EnvIdentityProviderClientCertNamespace overrides the namespace of the Secret
	// that holds the sandbox-manager mTLS client certificate.
	EnvIdentityProviderClientCertNamespace = "IDENTITY_PROVIDER_CLIENT_CERT_NAMESPACE"

	// EnvIdentityProviderTokenFile overrides the path of the projected
	// ServiceAccount token read on every request.
	EnvIdentityProviderTokenFile = "IDENTITY_PROVIDER_TOKEN_FILE"
)

// Credential source selector values for EnvIdentityProviderCredentialSource.
const (
	CredentialSourceFile   = "file"
	CredentialSourceSecret = "secret"
)

// Defaults for the Secret-backed credential source.
const (
	// DefaultClientCertSecretName is the Secret that holds the sandbox-manager mTLS
	// client certificate. RBAC to read it is granted externally by the identity
	// provider side; the sandbox-manager itself adds no Secret RBAC.
	DefaultClientCertSecretName = "ack-agent-identity-sandbox-manager-client-cert"

	// DefaultClientCertSecretNamespace is the namespace of the client certificate
	// Secret.
	DefaultClientCertSecretNamespace = "ack-agent-identity"

	// DefaultProjectedTokenFile is the projected ServiceAccount token path read on
	// every request so short-lived, auto-rotated tokens are always current.
	DefaultProjectedTokenFile = "/var/run/secrets/ack-agent-identity/token"
)

// Secret data keys for the mTLS client certificate material. They match the
// conventional file names used by the controller's volume-mounted deployment
// (ca.crt/client.crt/client.key) so both deployments share one certificate layout.
const (
	SecretDataKeyCACert     = "ca.crt"
	SecretDataKeyClientCert = "client.crt"
	SecretDataKeyClientKey  = "client.key"
)

// secretClientBuilder builds a Kubernetes client used to fetch the client
// certificate Secret. It is a package variable so unit tests can inject a fake
// clientset without touching the in-cluster config machinery.
var secretClientBuilder = func() (kubernetes.Interface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build in-cluster config for identity provider client certificate: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create kubernetes client for identity provider client certificate: %w", err)
	}
	return clientset, nil
}

// InstallSecretBackedProviderFromEnv installs the Secret-backed enterprise identity
// provider when IDENTITY_PROVIDER_CREDENTIAL_SOURCE=secret. It is the single entry
// point invoked by the sandbox-manager binary (from an enterprise-only cmd file) to
// opt into the remote deployment credential model without touching any community
// baseline file or the controller-only feature gate.
//
// When the credential source is not "secret" it is a no-op and returns nil, leaving
// the default lazy provider registered by config.go's init in place. When it is
// "secret" it eagerly fetches the mTLS client certificate at startup and overrides
// the registered provider via identity.RegisterProvider; any failure is returned so
// the caller can fail fast, ensuring the manager never silently degrades to UUID
// tokens after secure mode was explicitly requested.
func InstallSecretBackedProviderFromEnv() error {
	source := strings.TrimSpace(os.Getenv(EnvIdentityProviderCredentialSource))
	if source == "" || strings.EqualFold(source, CredentialSourceFile) {
		return nil
	}
	if !strings.EqualFold(source, CredentialSourceSecret) {
		return fmt.Errorf("unknown %s value %q (expected %q or %q)",
			EnvIdentityProviderCredentialSource, source, CredentialSourceFile, CredentialSourceSecret)
	}
	return installSecretBackedProvider()
}

func installSecretBackedProvider() error {
	endpoint := os.Getenv(EnvIdentityProviderEndpoint)
	if endpoint == "" {
		return fmt.Errorf("%s not set while %s=%s", EnvIdentityProviderEndpoint,
			EnvIdentityProviderCredentialSource, CredentialSourceSecret)
	}

	opts, err := secretBackedOptionsFromEnv(endpoint)
	if err != nil {
		return err
	}

	tokenProvider, err := NewIdentityProviderTokenProvider(opts)
	if err != nil {
		return fmt.Errorf("failed to create secret-backed identity provider token provider: %w", err)
	}

	identity.RegisterProvider(newSecureIdentityProvider(tokenProvider))
	klog.InfoS("identity provider installed in secret-backed secure mode",
		"endpoint", endpoint,
		"clientCertSecret", envOrDefault(EnvIdentityProviderClientCertSecret, DefaultClientCertSecretName),
		"clientCertNamespace", envOrDefault(EnvIdentityProviderClientCertNamespace, DefaultClientCertSecretNamespace))
	return nil
}

// secretBackedOptionsFromEnv assembles IdentityProviderOptions for the sandbox-manager
// deployment. The mTLS material is fetched once at startup (fail-fast on error); the
// Bearer token is resolved per request from the projected ServiceAccount token file.
// The endpoint reuses the shared IDENTITY_PROVIDER_ENDPOINT so both deployments are
// configured with a single, consistent variable.
func secretBackedOptionsFromEnv(endpoint string) (IdentityProviderOptions, error) {
	opts := IdentityProviderOptions{Endpoint: endpoint}

	caPEM, certPEM, keyPEM, err := fetchClientCertSecret()
	if err != nil {
		return IdentityProviderOptions{}, err
	}
	opts.CAData = caPEM
	opts.CertData = certPEM
	opts.KeyData = keyPEM

	tokenFile := envOrDefault(EnvIdentityProviderTokenFile, DefaultProjectedTokenFile)
	opts.TokenFunc = func() (string, error) {
		data, readErr := os.ReadFile(tokenFile)
		if readErr != nil {
			return "", fmt.Errorf("failed to read identity provider token file %s: %w", tokenFile, readErr)
		}
		return strings.TrimSpace(string(data)), nil
	}

	// Optional knobs shared with the file-based path.
	if timeoutStr := os.Getenv(EnvIdentityProviderTimeout); timeoutStr != "" {
		if d, perr := time.ParseDuration(timeoutStr); perr == nil {
			opts.Timeout = d
		} else {
			klog.ErrorS(perr, "invalid identity provider timeout value, falling back to default",
				"envVar", EnvIdentityProviderTimeout, "value", timeoutStr)
		}
	}
	if skipVerifyStr := os.Getenv(EnvIdentityProviderInsecureSkipVerify); skipVerifyStr != "" {
		if v, perr := strconv.ParseBool(skipVerifyStr); perr == nil {
			opts.InsecureSkipVerify = v
		}
	}

	return opts, nil
}

// fetchClientCertSecret reads the mTLS client certificate material from the
// Kubernetes Secret via an in-cluster client. tls.crt and tls.key are required;
// ca.crt is optional (falls back to the system root CA pool when absent).
func fetchClientCertSecret() (caPEM, certPEM, keyPEM []byte, err error) {
	secretName := envOrDefault(EnvIdentityProviderClientCertSecret, DefaultClientCertSecretName)
	secretNamespace := envOrDefault(EnvIdentityProviderClientCertNamespace, DefaultClientCertSecretNamespace)

	clientset, err := secretClientBuilder()
	if err != nil {
		return nil, nil, nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	secret, err := clientset.CoreV1().Secrets(secretNamespace).Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to get identity provider client certificate secret %s/%s: %w",
			secretNamespace, secretName, err)
	}

	certPEM = secret.Data[SecretDataKeyClientCert]
	keyPEM = secret.Data[SecretDataKeyClientKey]
	caPEM = secret.Data[SecretDataKeyCACert]
	if len(certPEM) == 0 || len(keyPEM) == 0 {
		return nil, nil, nil, fmt.Errorf("identity provider client certificate secret %s/%s missing %q or %q data key",
			secretNamespace, secretName, SecretDataKeyClientCert, SecretDataKeyClientKey)
	}

	klog.InfoS("identity provider client certificate loaded from secret",
		"secret", secretNamespace+"/"+secretName,
		"caBytes", len(caPEM), "certBytes", len(certPEM), "keyBytes", len(keyPEM))
	return caPEM, certPEM, keyPEM, nil
}

// envOrDefault returns the trimmed value of the environment variable when set to a
// non-empty value, otherwise the provided default.
func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
