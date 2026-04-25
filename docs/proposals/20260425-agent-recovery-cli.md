---
title: Agent Recovery CLI
authors:
  - "@jicheng"
creation-date: 2026-04-25
last-updated: 2026-04-25
status: implementable
---

# Agent Recovery CLI

## Table of Contents

- [Agent Recovery CLI](#agent-recovery-cli)
  - [Table of Contents](#table-of-contents)
  - [Glossary](#glossary)
  - [Summary](#summary)
  - [Motivation](#motivation)
    - [Goals](#goals)
    - [Non-Goals/Future Work](#non-goalsfuture-work)
  - [Proposal](#proposal)
    - [User Stories](#user-stories)
      - [Story 1 — Re-initialize Runtime After Sandbox Failure](#story-1--re-initialize-runtime-after-sandbox-failure)
      - [Story 2 — Re-mount CSI Volumes After Resume Failure](#story-2--re-mount-csi-volumes-after-resume-failure)
      - [Story 3 — Dry-Run Inspection Before Recovery](#story-3--dry-run-inspection-before-recovery)
    - [Architecture](#architecture)
      - [Deployment Model — Ephemeral Container](#deployment-model--ephemeral-container)
      - [Data Flow](#data-flow)
    - [Implementation Details](#implementation-details)
      - [CLI Flags](#cli-flags)
      - [Recovery Plan Construction](#recovery-plan-construction)
      - [InitRuntime Recovery](#initruntime-recovery)
      - [CSI Mount Recovery](#csi-mount-recovery)
      - [API Server Cache Provider](#api-server-cache-provider)
    - [Annotation Reference](#annotation-reference)
    - [Risks and Mitigations](#risks-and-mitigations)
  - [Alternatives](#alternatives)
  - [Usage Examples](#usage-examples)
  - [Implementation History](#implementation-history)

## Glossary

| Term | Description |
|------|-------------|
| **Sandbox** | A CRD-backed isolated environment (`agents.kruise.io/v1alpha1/Sandbox`) running as a Kubernetes Pod. |
| **InitRuntime** | An HTTP POST request sent to the sandbox runtime sidecar (`/init` endpoint) to configure environment variables, access tokens, and runtime state. |
| **CSI Mount** | A dynamic volume mount operation executed inside the sandbox via the `sandbox-runtime-storage` binary, driven by a CSI `NodePublishVolumeRequest`. |
| **Ephemeral Container** | A temporary container injected into an existing Pod (via `kubectl debug`) for debugging and operational purposes. |

## Summary

`agent-recovery-cli` is a lightweight operational recovery tool designed to be deployed as an ephemeral container attached to the `agent-sandbox-controller` Pod. It leverages the controller's existing in-cluster credentials (ServiceAccount, RBAC) to access the Kubernetes API and re-execute critical sandbox lifecycle operations — specifically **InitRuntime** and **CSI Mount** — based on data persisted in Sandbox annotations. These are emergency operational actions intended to provide operators with a temporary remedy when a sandbox is abnormally resumed and cannot re-execute init or CSI mount initialization operations.

This tool addresses scenarios where sandbox initialization or volume mounting fails during resume/claim, leaving the sandbox in a partially-initialized state that requires manual intervention.

## Motivation

When a sandbox is claimed or resumed, two critical post-initialization steps are performed:

1. **InitRuntime**: Configures the runtime sidecar with environment variables and access tokens.
2. **CSI Mount**: Mounts persistent volumes into the sandbox container at specified paths.

If either operation fails (e.g., due to transient network issues, CSI driver timeouts, or runtime unavailability), the sandbox may be left in a state where it appears "running" but lacks proper initialization or mounted volumes. Currently, the only recovery path is to delete and recreate the sandbox, which is disruptive.

The recovery CLI provides a non-destructive, targeted recovery mechanism that re-executes only the failed operations using the same parameters that were originally recorded in the Sandbox annotations.

### Goals

- Provide a CLI tool that can re-execute InitRuntime and CSI Mount operations for a given Sandbox.
- Reuse the controller's cluster access via ephemeral container attachment — no additional RBAC or credentials required.
- Support dry-run mode for safe inspection of recovery plans before execution.
- Support selective execution (skip InitRuntime or skip CSI Mount) for targeted recovery.
- Read all recovery parameters from existing Sandbox annotations — no additional user input required beyond the sandbox name. Note: if these data are initially missing, the operator must first patch them onto the relevant Sandbox objects to ensure the data read during recovery is consistent with the logic executed by the manager or controller.

### Non-Goals/Future Work

- Automated failure detection and self-healing (this tool is operator-initiated only).
- Batch recovery across multiple sandboxes (can be scripted externally).
- Recovery of other sandbox lifecycle operations (e.g., checkpoint, in-place update).
- Persistent deployment — this tool is designed for ephemeral, on-demand use only.

## Proposal

### User Stories

#### Story 1 — Re-initialize Runtime After Sandbox Failure

As a platform operator, I need to re-initialize a sandbox's runtime sidecar after a transient failure during resume, so that the sandbox's environment variables and access tokens are properly configured without recreating the sandbox.

#### Story 2 — Re-mount CSI Volumes After Resume Failure

As a platform operator, I need to re-mount CSI volumes into a sandbox after a mount failure during resume (e.g., due to CSI driver timeout), so that the sandbox has access to its persistent storage without full recreation.

#### Story 3 — Dry-Run Inspection Before Recovery

As a platform operator, I want to inspect the recovery plan (which operations would be executed and with what parameters) before actually executing recovery, to verify correctness and avoid unintended side effects.

### Architecture

#### Deployment Model — Ephemeral Container

The recovery CLI is injected into the running `agent-sandbox-controller` Pod as an ephemeral container. This approach provides:

- **Zero additional RBAC**: Inherits the controller's ServiceAccount with full sandbox management permissions.
- **Network locality**: Shares the Pod's network namespace, enabling direct access to sandbox runtime endpoints.
- **No persistent footprint**: The ephemeral container is automatically cleaned up when the Pod is recycled.

```
┌─────────────────────────────────────────────┐
│  agent-sandbox-controller Pod               │
│                                             │
│  ┌──────────────┐   ┌────────────────────┐  │
│  │   manager     │   │  ephemeral:        │  │
│  │  (controller) │   │  agent-recovery-cli│  │
│  │              │   │                    │  │
│  └──────┬───────┘   └────────┬───────────┘  │
│         │                    │              │
│         │  shared ServiceAccount / RBAC     │
│         └────────────┬───────┘              │
└──────────────────────┼──────────────────────┘
                       │
           ┌───────────▼───────────┐
           │   Kubernetes API      │
           │   Server              │
           └───────────┬───────────┘
                       │
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
   ┌─────────┐   ┌──────────┐   ┌─────────┐
   │ Sandbox  │   │    PV    │   │ Secret  │
   │   CR     │   │ Objects  │   │ Objects │
   └────┬─────┘   └──────────┘   └─────────┘
        │
        ▼
   ┌──────────────────┐
   │  Sandbox Pod      │
   │  (runtime sidecar)│
   │   :49983          │
   └──────────────────┘
```

#### Data Flow

```
1. CLI reads Sandbox CR from API Server
        │
        ▼
2. Parse annotations:
   ├── agents.kruise.io/init-runtime-request  → InitRuntimeOptions
   ├── e2b.agents.kruise.io/csi-volume-config → []CSIMountConfig
   └── agents.kruise.io/runtime-url           → Runtime URL
        │
        ▼
3. Build recovery plan & print for review
        │
        ▼
4. Execute (unless --dry-run):
   ├── POST {runtimeURL}/init  (InitRuntime)
   └── For each CSIMountConfig:
       ├── CSIMountHandler.CSIMountOptionsConfig()  → (driverName, config)
       └── Sandbox.CSIMount(driverName, config)     → runtime exec
```

### Implementation Details

#### CLI Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--sandbox` | string | *(required)* | Name of the Sandbox CR to recover. |
| `--namespace` | string | `sandbox-system` | Namespace of the Sandbox CR. |
| `--skip-init-runtime` | bool | `false` | Skip the InitRuntime recovery step. |
| `--skip-csi-mount` | bool | `false` | Skip the CSI Mount recovery step. |
| `--dry-run` | bool | `false` | Print the recovery plan without executing. |
| `--kube-client-qps` | float | `50` | Kubernetes client QPS. |
| `--kube-client-burst` | int | `100` | Kubernetes client burst. |

#### Recovery Plan Construction

The `buildRecoveryPlan` function extracts recovery parameters from the Sandbox's annotations:

1. **InitRuntime parameters**: Deserialized from `agents.kruise.io/init-runtime-request` annotation (JSON-encoded `InitRuntimeOptions` containing `envVars` and `accessToken`). The `ReInit` flag is always set to `true` to handle already-initialized sandboxes gracefully.

2. **CSI Mount configurations**: Deserialized from `e2b.agents.kruise.io/csi-volume-config` annotation (JSON-encoded `[]CSIMountConfig` containing `pvName`, `mountPath`, `subPath`, `readOnly`).

3. **Runtime URL resolution** (in priority order):
   - `agents.kruise.io/runtime-url` annotation
   - `e2b.agents.kruise.io/envd-url` annotation (legacy)
   - Computed from `status.podInfo.podIP` with default runtime port (`49983`)

#### InitRuntime Recovery

The `doInitRuntime` function mirrors the production `initRuntime` logic in `pkg/sandbox-manager/infra/sandboxcr/claim.go`:

- Sends an HTTP POST to `{runtimeURL}/init` with the JSON-encoded `InitRuntimeOptions`.
- Applies a 10-second timeout per request.
- In ReInit mode, treats HTTP 401 (Unauthorized) as success, since the sandbox may have already been initialized with a different access token.

#### CSI Mount Recovery

CSI Mount recovery reuses the existing production components:

- **`CSIMountHandler.CSIMountOptionsConfig()`** (`pkg/utils/csiutils/storages_provider.go`): Resolves PV objects, fetches CSI driver details and secrets, generates a protobuf-encoded `NodePublishVolumeRequest`.
- **`Sandbox.CSIMount()`** (`pkg/sandbox-manager/infra/sandboxcr/sandbox.go`): Executes the mount command inside the sandbox via the runtime's connectrpc `Process.Start` API, invoking `/mnt/envd/sandbox-runtime-storage mount --driver <driver> --config <base64-config>`.

Each mount configuration in the list is processed sequentially. If any mount fails, the operation is aborted and the error is reported.

#### API Server Cache Provider

Since the recovery CLI is a short-lived process, it does not require a full informer-based cache. Instead, `apiServerCacheProvider` implements the `infra.CacheProvider` interface by delegating directly to the Kubernetes API server:

- `GetPersistentVolume()` → `client.CoreV1().PersistentVolumes().Get()`
- `GetSecret()` → `client.CoreV1().Secrets().Get()`
- `GetConfigmap()` → `client.CoreV1().ConfigMaps().Get()`

Unsupported methods (e.g., `ListSandboxesInPool`, `GetClaimedSandbox`) return errors, as they are not needed for the recovery workflow.

### Annotation Reference

| Annotation Key | Source | Content |
|---------------|--------|---------|
| `agents.kruise.io/init-runtime-request` | Set during sandbox claim (`modifyPickedSandbox`) | JSON: `{"envVars":{"KEY":"VAL"},"accessToken":"..."}` |
| `e2b.agents.kruise.io/csi-volume-config` | Set during sandbox creation (`csiMountOptionsConfigRecord`) | JSON: `[{"pvName":"...","mountPath":"...","subPath":"...","readOnly":false}]` |
| `agents.kruise.io/runtime-url` | Set by controller when sandbox becomes ready | URL string, e.g., `http://10.0.0.1:49983` |
| `agents.kruise.io/runtime-access-token` | Set during sandbox claim | Access token string |

### Risks and Mitigations

| Risk | Impact | Mitigation |
|------|--------|------------|
| Re-init on a healthy sandbox may disrupt running processes | Medium | `ReInit=true` treats 401 as success; dry-run mode for pre-execution review. |
| CSI mount on already-mounted paths may cause conflicts | Low | CSI drivers are generally idempotent for duplicate mount requests. |
| Runtime sidecar is unreachable | High | Clear error messages with runtime URL for debugging; 10s timeout prevents indefinite hangs. |
| Stale annotation data after sandbox modification | Low | Annotations are persisted at claim/creation time and represent the intended state. |

## Alternatives

1. **Rebuild sandbox from scratch**: Delete and recreate the sandbox. This is the current approach but loses in-flight state, IP address, and requires a new claim cycle.

2. **Add recovery endpoint to sandbox-manager REST API**: Expose a `/recover` API on the sandbox-manager HTTP server. This would require authentication, RBAC changes, and increases the attack surface. The ephemeral container approach is more secure and operationally simpler.

3. **Automatic retry in the controller reconciliation loop**: Add retry logic to the controller for failed post-resume initialization. While valuable as a future enhancement, it does not cover all failure scenarios and adds complexity to the reconciliation logic.

## Usage Examples

```bash
# Attach ephemeral container and start a shell
kubectl debug -n <controller-pod-namespace> \
  <controller-pod-name> -it \
  --image=registry-cn-hangzhou.ack.aliyuncs.com/acs/agent-recovery-cli:latest \
  -- bash

# Recovery steps
# 1> Obtain the kubeconfig certificate from the cluster that the agent-sandbox-controller uses,
#    and copy it into the ephemeral container. Since the ephemeral container does not enable
#    shared namespaces or same-directory volume mounts, the simplest approach is to directly
#    copy the certificate into the ephemeral container, thereby avoiding privilege escalation risks.
# 2> Example: ./agent-recovery-cli --kubeconfig {kubeconfig for cluster} --namespace {sandbox namespace} --skip-init-runtime --sandbox {sandbox name}
```

## Implementation History

- 2026-04-25: Initial proposal and implementation in `cmd/agent-recovery-cli/main.go`.
