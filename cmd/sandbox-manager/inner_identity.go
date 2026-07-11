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

package main

import (
	"k8s.io/klog/v2"

	identityinner "github.com/openkruise/agents/pkg/identity/inner"
)

// init opts the sandbox-manager binary into the Secret-backed enterprise identity
// provider when IDENTITY_PROVIDER_CREDENTIAL_SOURCE=secret. It runs after the inner
// package's own init (imported transitively), so it overrides the default lazy
// provider registration for the remote deployment credential model.
//
// This lives in an enterprise-only cmd file so no community baseline file is
// modified. When the credential source is not "secret" the call is a no-op. On any
// configuration or certificate load failure the process aborts (fail-fast) rather
// than silently issuing meaningless UUID tokens after secure mode was requested.
func init() {
	if err := identityinner.InstallSecretBackedProviderFromEnv(); err != nil {
		klog.Fatalf("failed to install secret-backed identity provider: %v", err)
	}
}
