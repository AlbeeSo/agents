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
	// Blank import registers the enterprise SecurityTokenRefresh SetupHook that
	// runs the caBundleSync Runnable. The hook is invoked from the controller's
	// Add() after the reconciler is wired with the manager and is gated by the
	// SecurityIdentityProvider feature gate, so a community deployment never
	// pays the cost of this extension.
	_ "github.com/openkruise/agents/pkg/controller/securitytokenrefresh/inner"
	// Blank import wires enterprise-only CSI mount enrichers (NodePublishVolumeEnricher,
	// BuildStorageAuthAnnotation) that inject RRSA credential provider names into
	// VolumeAttributes and build the storage-auth annotation with OSS bucket metadata.
	_ "github.com/openkruise/agents/pkg/utils/csiutils/inner"
)

var (
	version = "unknown"
)

func init() {
	webhookutils.SetVersion(version)
}
