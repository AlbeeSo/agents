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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/openkruise/agents/api/v1alpha1"
)

// ossPV builds an OSS CSI PersistentVolume with the given bucket volume attribute.
func ossPV(name, bucket string) *corev1.PersistentVolume {
	attrs := map[string]string{}
	if bucket != "" {
		attrs["bucket"] = bucket
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:           OSSDriverName,
					VolumeAttributes: attrs,
				},
			},
		},
	}
}

// nasPV builds a non-OSS (NAS) CSI PersistentVolume.
func nasPV(name string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver: "nasplugin.csi.alibabacloud.com",
				},
			},
		},
	}
}

func newFakeClient(t *testing.T, objs ...ctrlclient.Object) ctrlclient.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func TestBuildStorageAuthAnnotation(t *testing.T) {
	tests := []struct {
		name        string
		initObjs    []ctrlclient.Object
		mounts      []v1alpha1.CSIMountConfig
		expectKey   string
		expectItems []StorageAuthItem
		expectError string
	}{
		{
			name:      "OSS mount with bucket and credentialProviderName",
			initObjs:  []ctrlclient.Object{ossPV("pv-oss-1", "my-bucket")},
			mounts:    []v1alpha1.CSIMountConfig{{PvName: "pv-oss-1", Attributes: map[string]string{"credentialProviderName": "oss-readonly"}}},
			expectKey: annotationStorageAuth,
			expectItems: []StorageAuthItem{
				{CredentialProviderName: "oss-readonly", Attributes: map[string]string{"bucket-name": "my-bucket"}},
			},
		},
		{
			name:      "OSS mount with sub-path and bucket",
			initObjs:  []ctrlclient.Object{ossPV("pv-oss-2", "bucket-2")},
			mounts:    []v1alpha1.CSIMountConfig{{PvName: "pv-oss-2", SubPath: "data/xyz", Attributes: map[string]string{"credentialProviderName": "oss-rw"}}},
			expectKey: annotationStorageAuth,
			expectItems: []StorageAuthItem{
				{CredentialProviderName: "oss-rw", Attributes: map[string]string{"bucket-name": "bucket-2", "sub-path": "data/xyz"}},
			},
		},
		{
			name:      "OSS mount without bucket nor sub-path yields item with no attributes",
			initObjs:  []ctrlclient.Object{ossPV("pv-oss-3", "")},
			mounts:    []v1alpha1.CSIMountConfig{{PvName: "pv-oss-3", Attributes: map[string]string{"credentialProviderName": "oss-bare"}}},
			expectKey: annotationStorageAuth,
			expectItems: []StorageAuthItem{
				{CredentialProviderName: "oss-bare"},
			},
		},
		{
			name:        "NAS mount is skipped even with credentialProviderName",
			initObjs:    []ctrlclient.Object{nasPV("pv-nas-1")},
			mounts:      []v1alpha1.CSIMountConfig{{PvName: "pv-nas-1", Attributes: map[string]string{"credentialProviderName": "nas-cred"}}},
			expectKey:   "",
			expectItems: nil,
		},
		{
			name:        "mount without credentialProviderName is skipped without PV lookup",
			mounts:      []v1alpha1.CSIMountConfig{{PvName: "pv-missing", Attributes: map[string]string{}}},
			expectKey:   "",
			expectItems: nil,
		},
		{
			name:        "empty mounts yields empty annotation",
			mounts:      nil,
			expectKey:   "",
			expectItems: nil,
		},
		{
			name: "multi-mount keeps only OSS items in order",
			initObjs: []ctrlclient.Object{
				ossPV("pv-oss-a", "bucket-a"),
				nasPV("pv-nas-b"),
				ossPV("pv-oss-c", "bucket-c"),
			},
			mounts: []v1alpha1.CSIMountConfig{
				{PvName: "pv-oss-a", Attributes: map[string]string{"credentialProviderName": "cred-a"}},
				{PvName: "pv-nas-b", Attributes: map[string]string{"credentialProviderName": "cred-b"}},
				{PvName: "pv-no-cred", Attributes: map[string]string{}},
				{PvName: "pv-oss-c", SubPath: "sub-c", Attributes: map[string]string{"credentialProviderName": "cred-c"}},
			},
			expectKey: annotationStorageAuth,
			expectItems: []StorageAuthItem{
				{CredentialProviderName: "cred-a", Attributes: map[string]string{"bucket-name": "bucket-a"}},
				{CredentialProviderName: "cred-c", Attributes: map[string]string{"bucket-name": "bucket-c", "sub-path": "sub-c"}},
			},
		},
		{
			name:        "PV not found returns error",
			mounts:      []v1alpha1.CSIMountConfig{{PvName: "pv-absent", Attributes: map[string]string{"credentialProviderName": "cred"}}},
			expectError: "failed to get PV pv-absent",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newFakeClient(t, tt.initObjs...)

			key, value, err := buildStorageAuthAnnotation(context.Background(), client, tt.mounts)

			if tt.expectError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectError)
				assert.Empty(t, key)
				assert.Empty(t, value)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expectKey, key)

			if len(tt.expectItems) == 0 {
				assert.Empty(t, value)
				return
			}

			require.NotEmpty(t, value)
			var gotItems []StorageAuthItem
			require.NoError(t, json.Unmarshal([]byte(value), &gotItems))
			assert.Equal(t, tt.expectItems, gotItems)
		})
	}
}
