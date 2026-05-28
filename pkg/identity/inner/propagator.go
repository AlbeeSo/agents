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
	"crypto/md5" //nolint:gosec // md5 is used purely as a non-cryptographic, deterministic identifier hash for sandbox token files
	"encoding/json"
	"fmt"

	"k8s.io/klog/v2"

	agentsv1alpha1 "github.com/openkruise/agents/api/v1alpha1"
	"github.com/openkruise/agents/pkg/identity"
	"github.com/openkruise/agents/pkg/utils/runtime"
	"github.com/openkruise/agents/pkg/utils/sandboxutils"
)

// SecurityTokenPropagator is the enterprise-side propagator function signature.
//
// It mirrors identity.SecurityTokenPropagator on purpose, but lives in this inner
// subpackage because the enterprise propagator slice is maintained here — the
// community baseline registry in pkg/identity is intentionally left alone so the
// community baseline file pkg/identity/security_token_propagator.go is never
// modified by the enterprise build.
type SecurityTokenPropagator func(ctx context.Context, sbx *agentsv1alpha1.Sandbox, tokenResp *identity.TokenResponse) error

// propagators holds every enterprise-only SecurityTokenPropagator. It is mutated
// only during init() phase via RegisterPropagator and read live from
// secureIdentityProvider.PropagateSecurityToken — by the time PropagateSecurityToken
// runs, init() has long completed and the slice is therefore immutable in practice.
//
// Keeping the registry in this subpackage (rather than in pkg/identity) is the key
// design decision behind the inner-package isolation: it allows enterprise
// propagators to be added or removed without ever touching community baseline files.
var propagators []SecurityTokenPropagator

// RegisterPropagator appends a propagator to the enterprise registry. It is
// intended to be called from init() of enterprise-only files inside this subpackage.
// Concurrent calls are unsafe and not supported — registration must complete during
// the single-threaded init() phase.
func RegisterPropagator(p SecurityTokenPropagator) {
	propagators = append(propagators, p)
	klog.Infof("inner security token propagator registered, total: %d", len(propagators))
}

// DefaultSecurityTokenFilePath is the parent directory inside the sandbox runtime under
// which the agent security token file is materialized. Per-sandbox files are named after
// an MD5 digest of "<namespace>-<name>-<uid>" so collisions across sandboxes are
// effectively impossible.
const DefaultSecurityTokenFilePath = "/var/opt/sandbox/agent-token/"

// init registers WriteSecurityTokenToRuntime as the enterprise propagator that
// runs after every successful IssueToken call.
func init() {
	RegisterPropagator(WriteSecurityTokenToRuntime)
}

// WriteSecurityTokenToRuntime persists the issued security token onto the sandbox
// runtime as a JSON file at DefaultSecurityTokenFilePath/<hash>.token, where <hash> is
// the MD5 digest of "<namespace>-<name>-<uid>".
//
// It is wired as a propagator via init() and is invoked synchronously during the claim
// flow right after the enterprise identity provider issues a token. The file write goes
// through the standard runtime.WriteFileWithRuntime helper so that all sandbox-runtime
// HTTP plumbing (URL resolution, X-Access-Token header, multipart body, timeouts) lives
// in a single place.
//
// Behavior contract:
//   - tokenResp must be non-nil and carry a non-empty AccessToken; otherwise the call
//     fails fast with an error so the caller can decide whether to retry.
//   - When the sandbox does not yet have a runtime URL annotation (e.g. pod still being
//     scheduled), the call is a no-op and returns nil — propagation is best-effort and
//     must not block claim.
//   - All other failures (JSON marshal, runtime HTTP error) are surfaced as errors with
//     enough context to be actionable in operator logs.
func WriteSecurityTokenToRuntime(ctx context.Context, sbx *agentsv1alpha1.Sandbox, tokenResp *identity.TokenResponse) error {
	if sbx == nil {
		return fmt.Errorf("sandbox is nil, cannot write security token")
	}
	log := klog.FromContext(ctx).WithValues("sandbox", klog.KObj(sbx))

	if tokenResp == nil || tokenResp.AccessToken == "" {
		return fmt.Errorf("tokenResp is nil or AccessToken is empty, cannot write security token")
	}

	// Skip when the sandbox runtime URL is not yet exposed via annotation. The propagator
	// is invoked during claim and the runtime URL annotation is patched by the controller
	// asynchronously; treating "not yet ready" as a soft skip avoids spurious claim
	// failures.
	if sandboxutils.GetRuntimeURL(sbx) == "" {
		log.Info("runtime URL not present on sandbox, skipping security token write")
		return nil
	}

	identStr := fmt.Sprintf("%s-%s-%s", sbx.Namespace, sbx.Name, sbx.UID)
	hash := fmt.Sprintf("%x", md5.Sum([]byte(identStr))) //nolint:gosec // identifier-only, not a security boundary
	filePath := fmt.Sprintf("%s%s.token", DefaultSecurityTokenFilePath, hash)

	content, err := json.Marshal(tokenResp)
	if err != nil {
		return fmt.Errorf("failed to marshal tokenResp to json: %w", err)
	}

	if _, err := runtime.WriteFileWithRuntime(ctx, runtime.WriteFileArgs{
		Sbx:      sbx,
		FilePath: filePath,
		Content:  content,
	}); err != nil {
		return fmt.Errorf("failed to write security token to runtime: %w", err)
	}

	log.Info("security token written to runtime", "filePath", filePath)
	return nil
}
