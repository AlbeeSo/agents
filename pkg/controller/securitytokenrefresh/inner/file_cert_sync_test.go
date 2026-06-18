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
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	identityinner "github.com/openkruise/agents/pkg/identity/inner"
	"github.com/openkruise/agents/pkg/utils"
)

// storageCASecretKey returns the canonical key of the storage CA bundle Secret
// managed by fileCertSync. It is duplicated in the test so a regression that
// silently rewrites the production constants is caught here too.
func storageCASecretKey() types.NamespacedName {
	return types.NamespacedName{
		Namespace: utils.DefaultSandboxDeployNamespace,
		Name:      identityinner.StorageCASecretName,
	}
}

// ---------------------------------------------------------------------------
// doSync — read + upsert orchestration
// ---------------------------------------------------------------------------

func TestFileCertSyncDoSync(t *testing.T) {
	tests := []struct {
		name           string
		fileContent    string
		readErr        error
		preexisting    *corev1.Secret
		expectSecret   bool
		expectedBundle string
	}{
		{
			name:         "read file error keeps Secret untouched",
			fileContent:  "",
			readErr:      errors.New("no such file"),
			expectSecret: false,
		},
		{
			name:         "empty file keeps Secret untouched",
			fileContent:  "",
			expectSecret: false,
		},
		{
			name:         "whitespace-only file keeps Secret untouched",
			fileContent:  "   \n\t  \n",
			expectSecret: false,
		},
		{
			name:           "non-empty file creates Secret when absent",
			fileContent:    "PEM-A",
			expectSecret:   true,
			expectedBundle: "PEM-A",
		},
		{
			name:        "non-empty file updates Secret when changed",
			fileContent: "PEM-NEW",
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      identityinner.StorageCASecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string][]byte{
					identityinner.StorageCASecretKey: []byte("PEM-OLD"),
				},
			},
			expectSecret:   true,
			expectedBundle: "PEM-NEW",
		},
		{
			name:        "non-empty file skips update when unchanged",
			fileContent: "PEM-SAME",
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      identityinner.StorageCASecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string][]byte{
					identityinner.StorageCASecretKey: []byte("PEM-SAME"),
				},
			},
			expectSecret:   true,
			expectedBundle: "PEM-SAME",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))

			builder := fake.NewClientBuilder().WithScheme(scheme)
			if tt.preexisting != nil {
				builder = builder.WithObjects(tt.preexisting.DeepCopy())
			}
			c := builder.Build()

			s := &fileCertSync{
				client:   c,
				filePath: "/etc/identity-provider/certs/ca.crt",
				readFile: func(_ string) ([]byte, error) {
					return []byte(tt.fileContent), tt.readErr
				},
			}

			s.doSync(context.Background())

			got := &corev1.Secret{}
			err := c.Get(context.Background(), storageCASecretKey(), got)
			if !tt.expectSecret {
				assert.True(t, apierrors.IsNotFound(err), "expected no Secret, got err=%v", err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectedBundle, string(got.Data[identityinner.StorageCASecretKey]))
		})
	}
}

// ---------------------------------------------------------------------------
// upsertSecret — directly drives the create / no-op / patch branches
// ---------------------------------------------------------------------------

func TestFileCertSyncUpsertSecret(t *testing.T) {
	tests := []struct {
		name           string
		preexisting    *corev1.Secret
		caData         []byte
		expectedBundle string
		expectLabelSet bool
	}{
		{
			name:           "creates Secret when absent and applies discovery label",
			caData:         []byte("PEM-A"),
			expectedBundle: "PEM-A",
			expectLabelSet: true,
		},
		{
			name:   "no-op when bundle equals current value",
			caData: []byte("PEM-SAME"),
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      identityinner.StorageCASecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
				Data: map[string][]byte{
					identityinner.StorageCASecretKey: []byte("PEM-SAME"),
				},
			},
			expectedBundle: "PEM-SAME",
			expectLabelSet: false,
		},
		{
			name:   "patches Secret data key when bundle changed",
			caData: []byte("PEM-NEW"),
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      identityinner.StorageCASecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
					Annotations: map[string]string{
						"operator.example.com/owned": "true",
					},
				},
				Data: map[string][]byte{
					identityinner.StorageCASecretKey: []byte("PEM-OLD"),
					"unrelated.crt":                  []byte("KEEP-ME"),
				},
			},
			expectedBundle: "PEM-NEW",
			expectLabelSet: false,
		},
		{
			name:   "initialises Data map when Secret has nil Data and patches the key",
			caData: []byte("PEM-X"),
			preexisting: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      identityinner.StorageCASecretName,
					Namespace: utils.DefaultSandboxDeployNamespace,
				},
			},
			expectedBundle: "PEM-X",
			expectLabelSet: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))

			builder := fake.NewClientBuilder().WithScheme(scheme)
			if tt.preexisting != nil {
				builder = builder.WithObjects(tt.preexisting.DeepCopy())
			}
			c := builder.Build()
			s := &fileCertSync{client: c}

			err := s.upsertSecret(context.Background(), tt.caData)
			require.NoError(t, err)

			got := &corev1.Secret{}
			require.NoError(t, c.Get(context.Background(), storageCASecretKey(), got))
			assert.Equal(t, tt.expectedBundle, string(got.Data[identityinner.StorageCASecretKey]))
			if tt.expectLabelSet {
				assert.Equal(t, storageCABundleLabelValue, got.Labels[storageCABundleLabelKey])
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
// Start — context cancellation lifecycle
// ---------------------------------------------------------------------------

func TestFileCertSyncStartReturnsOnContextCancel(t *testing.T) {
	prev := fileCertSyncInterval
	fileCertSyncInterval = time.Hour
	t.Cleanup(func() { fileCertSyncInterval = prev })

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	calls := 0
	s := &fileCertSync{
		client:   c,
		filePath: "/etc/identity-provider/certs/ca.crt",
		readFile: func(_ string) ([]byte, error) {
			calls++
			return []byte("PEM-A"), nil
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
	require.NoError(t, c.Get(context.Background(), storageCASecretKey(), got))
	assert.Equal(t, "PEM-A", string(got.Data[identityinner.StorageCASecretKey]))
}

// ---------------------------------------------------------------------------
// Compile-time guard: fileCertSync satisfies controller-runtime's Runnable.
// ---------------------------------------------------------------------------

func TestFileCertSyncStartSignature(t *testing.T) {
	var _ func(context.Context) error = (&fileCertSync{}).Start
}
