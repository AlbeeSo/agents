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

// Package inner hosts the enterprise-only extensions of the SecurityTokenRefresh
// controller. It is physically isolated from the community baseline package
// pkg/controller/securitytokenrefresh and is wired into the controller solely
// through the SetupHook extension point published by that package — the
// community baseline files are NEVER modified by the enterprise build.
package inner

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	identityinner "github.com/openkruise/agents/pkg/identity/inner"
	"github.com/openkruise/agents/pkg/utils"
)

const (
	// ProxyCABundleSecretName is the name of the Secret containing the gateway
	// CA certificate bundle written into the sandbox-system namespace. It
	// matches the Secret referenced by the sandbox-gateway component's volume
	// mount so that the bundle is immediately consumable without additional
	// configuration.
	ProxyCABundleSecretName = "sandbox-gateway-crt"

	// ProxyCABundleSecretKey is the data key inside the Secret that carries
	// the PEM-encoded CA certificate bundle. It matches the subPath used when
	// the Secret is mounted as a volume into sandbox containers, so consumers
	// can reference the file at a stable path.
	ProxyCABundleSecretKey = "sandbox-gateway-ca.crt"

	// proxyCABundleLabelKey labels the Secret so other controllers / webhooks
	// can discover it via a label selector without hard-coding the name.
	proxyCABundleLabelKey   = "agents.kruise.io/proxy-ca-bundle"
	proxyCABundleLabelValue = "true"

	// defaultCaBundleSyncInterval is the period between consecutive CA bundle
	// fetches from the identity provider. An hour is appropriate because CA
	// certificates are long-lived; operators can shorten it via the
	// --security-token-ca-bundle-sync-interval flag when their PKI rotates
	// on a shorter schedule.
	defaultCaBundleSyncInterval = time.Hour
)

// caBundleSyncInterval is mutable so flags and tests can override it. It is
// only ever written from init() (flag binding) and tests, so concurrent reads
// from Start do not require synchronization.
var caBundleSyncInterval = defaultCaBundleSyncInterval

func init() {
	flag.DurationVar(&caBundleSyncInterval, "security-token-ca-bundle-sync-interval", defaultCaBundleSyncInterval,
		"Period between CA bundle fetches from the identity provider; the bundle is written into "+
			"Secret "+ProxyCABundleSecretName+" in namespace "+utils.DefaultSandboxDeployNamespace+
			" (default 1h).")
}

// caBundleSync is a controller-runtime manager.Runnable that periodically
// fetches the proxy CA certificate bundle from the enterprise identity provider
// and stores it in a Kubernetes Secret so that other components (e.g. the
// agent-runtime sidecar, CA-injection webhooks) can consume it without holding
// a direct reference to the identity provider service.
//
// Lifecycle:
//   - Registration: cabundle_register.go's init() registers a SetupHook that
//     calls mgr.Add(&caBundleSync{...}) at the tail of the SecurityTokenRefresh
//     controller's Add(). Because Add itself is gated by
//     SecurityIdentityProviderGate, this Runnable only ever runs in enterprise
//     deployments where the gate is enabled.
//   - Startup: controller-runtime calls Start(ctx) in a dedicated goroutine
//     after the informer cache has synced. Start executes one immediate sync
//     and then repeats on every caBundleSyncInterval tick.
//   - Shutdown: Start returns nil when ctx is cancelled (manager shutdown).
//
// Idempotent sync rules:
//   - Empty CA bundle (community baseline or feature-gate disabled): skip.
//   - Secret absent: create it.
//   - Secret present, bundle unchanged: skip (no-op).
//   - Secret present, bundle changed: patch the data key.
type caBundleSync struct {
	client client.Client

	// fetchBundle is the dependency injection seam used by tests to replace
	// the default identityinner.GetProxyCABundle helper. Production code
	// leaves it nil, in which case Start falls back to the package-level
	// helper.
	fetchBundle func(ctx context.Context, req identityinner.GetProxyCABundleRequest) (*identityinner.GetProxyCABundleResponse, error)
}

// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;create;update;patch,namespace=sandbox-system

// Start implements manager.Runnable. It runs one immediate sync at startup
// then repeats on every caBundleSyncInterval tick until ctx is cancelled.
func (s *caBundleSync) Start(ctx context.Context) error {
	log := klog.FromContext(ctx).WithValues("component", "ca-bundle-sync",
		"secret", utils.DefaultSandboxDeployNamespace+"/"+ProxyCABundleSecretName)

	log.Info("CA bundle sync started", "interval", caBundleSyncInterval)

	// Perform the first sync immediately at startup so operators do not have
	// to wait up to one interval for the Secret to appear after a fresh deploy.
	s.doSync(ctx)

	ticker := time.NewTicker(caBundleSyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.doSync(ctx)
		case <-ctx.Done():
			log.Info("CA bundle sync stopped")
			return nil
		}
	}
}

// doSync executes a single fetch-and-upsert cycle. Errors are logged but not
// returned — the ticker will retry on the next interval, so a transient
// identity-provider or API-server hiccup does not require the caller to apply
// any special retry logic.
func (s *caBundleSync) doSync(ctx context.Context) {
	log := klog.FromContext(ctx).WithValues("component", "ca-bundle-sync")

	fetch := s.fetchBundle
	if fetch == nil {
		fetch = identityinner.GetProxyCABundle
	}

	resp, err := fetch(ctx, identityinner.GetProxyCABundleRequest{
		// Include the system CA so consumers get a complete trust bundle
		// (proxy CA + system CA) for TLS verification without needing to
		// manage separate certificate pools.
		IncludeSystemCA: true,
	})
	if err != nil {
		log.Error(err, "failed to fetch proxy CA bundle from identity provider")
		return
	}
	if resp == nil {
		log.V(5).Info("proxy CA bundle response is nil, skip Secret update")
		return
	}

	// An empty CABundle means either the community baseline is active (gate
	// off) or the enterprise provider has no proxy CA configured. Either way
	// there is nothing to persist; skip to avoid creating a confusing empty
	// Secret.
	if resp.CABundle == "" {
		log.V(5).Info("proxy CA bundle is empty, skip Secret update")
		return
	}

	if err := s.upsertSecret(ctx, resp.CABundle); err != nil {
		log.Error(err, "failed to upsert proxy CA bundle Secret")
	}
}

// upsertSecret creates the proxy-CA Secret when it does not exist, and patches
// it when the CA bundle has changed. When the bundle is identical to the
// currently stored value, the Secret is left untouched to avoid unnecessary
// API-server writes and audit entries.
func (s *caBundleSync) upsertSecret(ctx context.Context, caBundle string) error {
	log := klog.FromContext(ctx).WithValues("component", "ca-bundle-sync",
		"secret", utils.DefaultSandboxDeployNamespace+"/"+ProxyCABundleSecretName)

	secretKey := types.NamespacedName{
		Namespace: utils.DefaultSandboxDeployNamespace,
		Name:      ProxyCABundleSecretName,
	}

	existing := &corev1.Secret{}
	err := s.client.Get(ctx, secretKey, existing)
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("get proxy CA bundle Secret %s: %w", secretKey, err)
	}

	newData := []byte(caBundle)

	if errors.IsNotFound(err) {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      ProxyCABundleSecretName,
				Namespace: utils.DefaultSandboxDeployNamespace,
				Labels: map[string]string{
					proxyCABundleLabelKey: proxyCABundleLabelValue,
				},
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{
				ProxyCABundleSecretKey: newData,
			},
		}
		if createErr := s.client.Create(ctx, secret); createErr != nil {
			return fmt.Errorf("create proxy CA bundle Secret %s: %w", secretKey, createErr)
		}
		log.Info("created proxy CA bundle Secret")
		return nil
	}

	// Secret already exists. Skip if the CA bundle is unchanged to avoid
	// spurious writes that would rotate the Secret's resourceVersion and
	// trigger unnecessary downstream watch events.
	if bytes.Equal(existing.Data[ProxyCABundleSecretKey], newData) {
		log.V(5).Info("proxy CA bundle unchanged, skip update")
		return nil
	}

	// CA bundle has changed — patch only the data key so unrelated annotations
	// or labels applied by operators are preserved.
	updated := existing.DeepCopy()
	if updated.Data == nil {
		updated.Data = make(map[string][]byte, 1)
	}
	updated.Data[ProxyCABundleSecretKey] = newData
	if patchErr := s.client.Patch(ctx, updated, client.MergeFrom(existing)); patchErr != nil {
		return fmt.Errorf("patch proxy CA bundle Secret %s: %w", secretKey, patchErr)
	}
	log.Info("updated proxy CA bundle Secret (CA bundle changed)")
	return nil
}
