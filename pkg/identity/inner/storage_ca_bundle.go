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
	corev1 "k8s.io/api/core/v1"

	"github.com/openkruise/agents/pkg/identity"
	"github.com/openkruise/agents/pkg/utils/sidecarutils"
)

// Enterprise storage CA bundle injection for the csi-agent-sidecar container.
//
// This file registers a CABundleSpec named StorageCABundleName that targets
// only the csi-agent-sidecar container. The Secret "sandbox-storage-crt" in
// sandbox-system is populated by the fileCertSync Runnable (reading from the
// controller's local file /etc/identity-provider/certs/ca.crt) and replicated
// to the target namespace by EnsureAllCACerts.
//
// Volume isolation:
//   - VolumeName "storage-cert-volume" is distinct from the gateway's
//     "gateway-cert-volume", so both can coexist on the same Pod without
//     conflicting.
//   - MountPath reuses innerCAMountDir (/etc/ssl/certs/agent-identity) for
//     consistency, but since InitContainerSelector targets a different container,
//     there is no overlap with the gateway CA mount on the main container.
//
// EnvVars are injected so the sidecar's TLS stack can automatically discover
// the CA file without per-application configuration.
const (
	// StorageCABundleName is the logical name of the storage CA bundle in the
	// CABundleSpec registry.
	StorageCABundleName = "storage"

	// StorageCASecretName is the Secret name in both sandbox-system and target
	// namespaces holding the storage CA certificate.
	StorageCASecretName = "sandbox-storage-crt"

	storageCAVolumeName = "storage-cert-volume"
	StorageCASecretKey  = "sandbox-storage-ca.crt"
	storageCAFilePath   = innerCAMountDir + "/" + StorageCASecretKey
)

func init() {
	identity.RegisterCABundleSpec(identity.CABundleSpec{
		Name:                  StorageCABundleName,
		SecretName:            StorageCASecretName,
		SecretDataKey:         StorageCASecretKey,
		VolumeName:            storageCAVolumeName,
		MountPath:             innerCAMountDir,
		SubPath:               "", // mount the whole Secret as a directory
		ReadOnly:              true,
		ContainerSelector:     func(_ *corev1.Container, _ int) bool { return false }, // csi-agent-sidecar is an InitContainer, not a regular Container
		InitContainerSelector: identity.ByContainerName(sidecarutils.ContainerNameCSIAgentSidecar),
		EnvVars: []corev1.EnvVar{
			{Name: "SSL_CERT_FILE", Value: storageCAFilePath},
			{Name: "NODE_EXTRA_CA_CERTS", Value: storageCAFilePath},
			{Name: "REQUESTS_CA_BUNDLE", Value: storageCAFilePath},
			{Name: "CURL_CA_BUNDLE", Value: storageCAFilePath},
		},
		EnabledFor: nil, // bound at controller startup via identity.BindCAEnabledFor
	})
}
