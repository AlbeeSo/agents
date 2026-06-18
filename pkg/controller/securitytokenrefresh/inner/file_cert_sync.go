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
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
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
	// StorageCAFilePath is the path on the sandbox-controller container where
	// the external storage CA certificate file is mounted via a volume. The
	// Secret backing this volume is not in the current K8s cluster; it is
	// provisioned externally and mounted into the controller Pod.
	StorageCAFilePath = "/etc/identity-provider/certs/ca.crt"

	// storageCABundleLabelKey labels the storage CA Secret so operators can
	// discover it via a label selector.
	storageCABundleLabelKey   = "agents.kruise.io/storage-ca-bundle"
	storageCABundleLabelValue = "true"

	// defaultFileCertSyncInterval is the default period between consecutive
	// file reads. An hour is appropriate because CA certificates are long-lived.
	defaultFileCertSyncInterval = time.Hour
)

// fileCertSyncInterval is mutable so flags and tests can override it.
var fileCertSyncInterval = defaultFileCertSyncInterval

func init() {
	flag.DurationVar(&fileCertSyncInterval, "storage-ca-file-sync-interval", defaultFileCertSyncInterval,
		"Period between storage CA file reads; the bundle is written into "+
			"Secret "+identityinner.StorageCASecretName+" in namespace "+utils.DefaultSandboxDeployNamespace+
			" (default 1h).")
}

// fileCertSync is a controller-runtime manager.Runnable that periodically reads
// a CA certificate file from the controller's local filesystem and stores it in
// a Kubernetes Secret so that the downstream CA injection pipeline can replicate
// and mount it into sandbox Pods.
//
// This is the file-based counterpart of caBundleSync: where caBundleSync fetches
// the CA from the identity provider API, fileCertSync reads it from a volume-mounted
// file. The upsert logic (create / skip-unchanged / patch) is identical.
//
// Lifecycle:
//   - Registration: cabundle_register.go's init() registers a SetupHook that
//     calls mgr.Add(&fileCertSync{...}).
//   - Startup: Start(ctx) executes one immediate sync, then repeats on every
//     fileCertSyncInterval tick.
//   - Shutdown: Start returns nil when ctx is cancelled.
//
// Idempotent sync rules:
//   - File missing or empty: log warning, skip.
//   - Secret absent: create it.
//   - Secret present, content unchanged: skip (no-op).
//   - Secret present, content changed: patch the data key.
type fileCertSync struct {
	client client.Client

	// filePath is the absolute path to the CA certificate file on the controller
	// filesystem. Production code uses StorageCAFilePath; tests override it.
	filePath string

	// readFile is the dependency injection seam for tests. Production code leaves
	// it nil, in which case doSync falls back to os.ReadFile.
	readFile func(path string) ([]byte, error)
}

// Start implements manager.Runnable.
func (s *fileCertSync) Start(ctx context.Context) error {
	log := klog.FromContext(ctx).WithValues("component", "file-cert-sync",
		"secret", utils.DefaultSandboxDeployNamespace+"/"+identityinner.StorageCASecretName,
		"file", s.filePath)

	log.Info("file cert sync started", "interval", fileCertSyncInterval)

	// Perform the first sync immediately at startup.
	s.doSync(ctx)

	ticker := time.NewTicker(fileCertSyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.doSync(ctx)
		case <-ctx.Done():
			log.Info("file cert sync stopped")
			return nil
		}
	}
}

// doSync reads the file and upserts the Secret. Errors are logged but not
// returned — the ticker will retry on the next interval.
func (s *fileCertSync) doSync(ctx context.Context) {
	log := klog.FromContext(ctx).WithValues("component", "file-cert-sync")

	read := s.readFile
	if read == nil {
		read = os.ReadFile
	}

	data, err := read(s.filePath)
	if err != nil {
		log.Error(err, "failed to read storage CA file", "path", s.filePath)
		return
	}

	// Trim any trailing whitespace/newline that some volume drivers append.
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		log.V(utils.DebugLogLevel).Info("storage CA file is empty, skip Secret update", "path", s.filePath)
		return
	}

	if err := s.upsertSecret(ctx, data); err != nil {
		log.Error(err, "failed to upsert storage CA Secret")
	}
}

// upsertSecret creates the storage-CA Secret when it does not exist, and patches
// it when the content has changed. Unchanged content is a no-op.
func (s *fileCertSync) upsertSecret(ctx context.Context, caData []byte) error {
	log := klog.FromContext(ctx).WithValues("component", "file-cert-sync",
		"secret", utils.DefaultSandboxDeployNamespace+"/"+identityinner.StorageCASecretName)

	secretKey := types.NamespacedName{
		Namespace: utils.DefaultSandboxDeployNamespace,
		Name:      identityinner.StorageCASecretName,
	}

	existing := &corev1.Secret{}
	err := s.client.Get(ctx, secretKey, existing)
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("get storage CA Secret %s: %w", secretKey, err)
	}

	dataKey := identityinner.StorageCASecretKey

	if errors.IsNotFound(err) {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      identityinner.StorageCASecretName,
				Namespace: utils.DefaultSandboxDeployNamespace,
				Labels: map[string]string{
					storageCABundleLabelKey: storageCABundleLabelValue,
				},
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{
				dataKey: caData,
			},
		}
		if createErr := s.client.Create(ctx, secret); createErr != nil {
			return fmt.Errorf("create storage CA Secret %s: %w", secretKey, createErr)
		}
		log.Info("created storage CA Secret")
		return nil
	}

	// Skip if unchanged.
	if bytes.Equal(existing.Data[dataKey], caData) {
		log.V(utils.DebugLogLevel).Info("storage CA unchanged, skip update")
		return nil
	}

	// Patch only the data key.
	updated := existing.DeepCopy()
	if updated.Data == nil {
		updated.Data = make(map[string][]byte, 1)
	}
	updated.Data[dataKey] = caData
	if patchErr := s.client.Patch(ctx, updated, client.MergeFrom(existing)); patchErr != nil {
		return fmt.Errorf("patch storage CA Secret %s: %w", secretKey, patchErr)
	}
	log.Info("updated storage CA Secret (content changed)")
	return nil
}
