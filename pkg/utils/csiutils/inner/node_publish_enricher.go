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

// Package inner hosts the enterprise-only CSI mount enricher implementations.
//
// It is physically isolated from the community baseline package pkg/utils/csiutils:
//   - The community baseline files in pkg/utils/csiutils (storages_provider.go, etc.)
//     are NEVER modified by the enterprise build. This package only consumes their
//     exported hook variables (NodePublishVolumeEnricher, BuildStorageAuthAnnotation).
//   - In community builds, cmd binaries do not blank-import this subpackage, so the
//     hooks remain nil and no internal VolumeAttributes injection occurs.
//   - Enterprise binaries (sandbox-manager, agent-sandbox-controller) wire this
//     package via blank import in their respective inner.go files.
package inner

import (
	"context"

	"github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/utils/csiutils"
)

func init() {
	csiutils.NodePublishVolumeEnricher = enrichNodePublishVolumeAttributes
}

// enrichNodePublishVolumeAttributes injects the sandboxCredentialProviderName
// into PV VolumeAttributes so that the CSI binary can retrieve the RRSA
// credential provider name from the NodePublishVolume request.
func enrichNodePublishVolumeAttributes(_ context.Context, mountRequest v1alpha1.CSIMountConfig, volumeAttributes map[string]string) {
	if credentialProviderName := mountRequest.Attributes[attrCredentialProviderName]; credentialProviderName != "" {
		volumeAttributes[pvAttrSandboxCredProviderName] = credentialProviderName
	}
}
