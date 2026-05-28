package main

import (
	"github.com/openkruise/agents/pkg/utils/webhookutils"
	// import the package to trigger the init function and load the configuration file.
	_ "github.com/openkruise/agents/pkg/utils/configuration"
	// Blank import wires enterprise-only side effects into the inner identity registry.
	// In particular it installs the lazy secure IdentityProvider via identity.RegisterProvider
	// and registers the inner SecurityTokenPropagator that writes the issued security token
	// onto the sandbox runtime when SandboxClaim controller's claim flow
	// (pkg/sandbox-manager/infra/sandboxcr/claim.go) calls identity.PropagateSecurityToken.
	// SandboxClaim reconciliation runs inside the agent-sandbox-controller binary, so the
	// blank import must live here — registering it only in cmd/sandbox-manager would be a
	// no-op for the claim path because the two binaries are separate processes.
	_ "github.com/openkruise/agents/pkg/identity/inner"
)

var (
	version = "unknown"
)

func init() {
	webhookutils.SetVersion(version)
}
