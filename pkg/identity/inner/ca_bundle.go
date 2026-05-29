/*
Copyright 2025 The Kruise Authors.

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
)

// Enterprise overrides for the gateway CA bundle injection.
//
// This file replaces the community baseline CABundleSpec named
// identity.GatewayCABundleName with the enterprise-flavored layout, in one
// shot, via identity.RegisterCABundleSpec from init(). Re-registering with
// the same Name causes the registry to swap the previous spec in place
// (community baseline → this spec) and emits an info-level log line so the
// override is observable in startup logs.
//
// Differences from the community baseline:
//
//   - VolumeName is renamed to "gateway-cert-volume" to match the enterprise
//     deployment manifests.
//   - The Secret is mounted as a directory at "/etc/ssl/certs/agent-identity"
//     (no SubPath), so every key inside the gateway CA Secret is exposed as
//     a file directly under that directory. This allows additional keys to
//     be shipped in the future without re-templating the pod spec.
//   - EnvVars are extended from the single SSL_CERT_FILE entry to also cover
//     Node.js (NODE_EXTRA_CA_CERTS), Python requests (REQUESTS_CA_BUNDLE)
//     and curl/libcurl (CURL_CA_BUNDLE), all pointing at the same CA file.
//
// The Secret key inside Secret.Data MUST be "sandbox-gateway-ca.crt" so that the
// directory-mount layout exposes the file at the path referenced by every
// EnvVar above. The enterprise deployment manifests are responsible for
// publishing the source Secret in sandbox-system with that key.
//
// Container scope is intentionally kept at OnlyMainContainer(): the gateway
// CA only needs to land in the agent workload container that issues outbound
// HTTPS calls. Sidecars (traffic-proxy, runtime sidecar, CSI helpers) reach
// the gateway via in-cluster networking that does not require this CA.
const (
	innerGatewayCAVolumeName = "gateway-cert-volume"
	innerGatewayCAMountDir   = "/etc/ssl/certs/agent-identity"
	innerGatewayCASecretKey  = "sandbox-gateway-ca.crt"
	innerGatewayCAFilePath   = innerGatewayCAMountDir + "/" + innerGatewayCASecretKey
)

func init() {
	identity.RegisterCABundleSpec(identity.CABundleSpec{
		Name:              identity.GatewayCABundleName,
		SecretName:        identity.GatewayCASecretName,
		SecretDataKey:     innerGatewayCASecretKey,
		VolumeName:        innerGatewayCAVolumeName,
		MountPath:         innerGatewayCAMountDir,
		SubPath:           "", // mount the whole Secret as a directory
		ReadOnly:          true,
		ContainerSelector: identity.OnlyMainContainer(),
		EnvVars: []corev1.EnvVar{
			{Name: "SSL_CERT_FILE", Value: innerGatewayCAFilePath},
			{Name: "NODE_EXTRA_CA_CERTS", Value: innerGatewayCAFilePath},
			{Name: "REQUESTS_CA_BUNDLE", Value: innerGatewayCAFilePath},
			{Name: "CURL_CA_BUNDLE", Value: innerGatewayCAFilePath},
		},
		EnabledFor: nil, // bound at controller startup via identity.BindCAEnabledFor
	})
}
