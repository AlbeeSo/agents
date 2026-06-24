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
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/identity"
	"github.com/openkruise/agents/pkg/utils/csiutils"
)

// OSSDriverName is the CSI driver name for Alibaba Cloud OSS.
const OSSDriverName = "ossplugin.csi.alibabacloud.com"

// annotationStorageAuth is the sandbox annotation key that carries the RRSA-based
// storage authentication metadata. Its value is a JSON-encoded array of
// StorageAuthItem, consumed by the identity provider when issuing tokens.
const annotationStorageAuth = identity.SecurityMetadataPrefix + "storage-auth"

const (
	// attrCredentialProviderName is the CSIMountConfig.Attributes key that carries
	// the credential provider name required for RRSA-based storage authentication.
	attrCredentialProviderName = "credentialProviderName"
	// attrSubPath is the StorageAuthItem.Attributes key describing the mount sub-path.
	attrSubPath = "sub-path"
	// attrBucketName is the StorageAuthItem.Attributes key describing the OSS bucket name.
	attrBucketName = "bucket-name"
	// pvAttrBucket is the OSS PersistentVolume VolumeAttributes key holding the bucket name.
	pvAttrBucket = "bucket"
	// pvAttrSandboxCredProviderName is the PV VolumeAttributes key injected for the CSI
	// binary to retrieve the RRSA credential provider name from the NodePublishVolume request.
	pvAttrSandboxCredProviderName = "sandboxCredProviderName"
)

// StorageAuthItem represents a single credential provider configuration for
// RRSA-based storage authentication. Each item corresponds to one CSI mount
// that requires agent-identity authentication.
//
// The JSON tags MUST stay in sync with the format expected by the identity
// provider: [{"credentialProviderName":"...","attributes":{...}}].
type StorageAuthItem struct {
	// CredentialProviderName is the namespace-level credential provider name that
	// defines the access permissions for the storage mount.
	CredentialProviderName string `json:"credentialProviderName"`

	// Attributes contains additional key-value pairs describing the storage
	// access scope, such as bucket name and sub-path.
	Attributes map[string]string `json:"attributes,omitempty"`
}

func init() {
	csiutils.BuildStorageAuthAnnotation = buildStorageAuthAnnotation
}

// buildStorageAuthAnnotation constructs the storage-auth annotation from the
// given CSI mount configurations. It produces one StorageAuthItem per OSS mount
// whose Attributes contain a non-empty "credentialProviderName" key, enriching
// each item with generic (sub-path) and OSS-specific (bucket-name) attributes.
//
// Non-OSS mounts (e.g., NAS) are skipped because they use a different auth path.
// When no eligible mount is found, it returns empty strings so that the caller
// skips annotation injection.
func buildStorageAuthAnnotation(
	ctx context.Context,
	client ctrlclient.Client,
	mounts []v1alpha1.CSIMountConfig,
) (string, string, error) {
	var items []StorageAuthItem
	for _, m := range mounts {
		credentialProviderName := m.Attributes[attrCredentialProviderName]
		if credentialProviderName == "" {
			continue
		}

		pv := &corev1.PersistentVolume{}
		if err := client.Get(ctx, ctrlclient.ObjectKey{Name: m.PvName}, pv); err != nil {
			return "", "", fmt.Errorf("failed to get PV %s: %w", m.PvName, err)
		}
		// Only OSS mounts use the RRSA storage-auth path; NAS uses a different auth path.
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != OSSDriverName {
			continue
		}

		item := StorageAuthItem{
			CredentialProviderName: credentialProviderName,
		}
		attributes := make(map[string]string)
		if m.SubPath != "" {
			attributes[attrSubPath] = m.SubPath
		}
		if bucket := pv.Spec.CSI.VolumeAttributes[pvAttrBucket]; bucket != "" {
			attributes[attrBucketName] = bucket
		}
		if len(attributes) > 0 {
			item.Attributes = attributes
		}
		items = append(items, item)
	}

	if len(items) == 0 {
		return "", "", nil
	}

	raw, err := json.Marshal(items)
	if err != nil {
		return "", "", fmt.Errorf("failed to marshal storage auth items: %w", err)
	}
	return annotationStorageAuth, string(raw), nil
}
