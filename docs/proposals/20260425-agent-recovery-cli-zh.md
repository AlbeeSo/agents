---
title: Agent 恢复 CLI
authors:
  - "@jicheng"
creation-date: 2026-04-25
last-updated: 2026-04-25
status: implementable
---

# Agent 恢复 CLI

## 目录

- [Agent 恢复 CLI](#agent-恢复-cli)
  - [目录](#目录)
  - [术语表](#术语表)
  - [概述](#概述)
  - [动机](#动机)
    - [目标](#目标)
    - [非目标/未来工作](#非目标未来工作)
  - [方案设计](#方案设计)
    - [用户故事](#用户故事)
      - [故事 1 — 沙箱故障后重新初始化运行时](#故事-1--沙箱故障后重新初始化运行时)
      - [故事 2 — 唤醒失败后重新挂载 CSI 卷](#故事-2--唤醒失败后重新挂载-csi-卷)
      - [故事 3 — 执行恢复前的干跑检查](#故事-3--执行恢复前的干跑检查)
    - [架构设计](#架构设计)
      - [部署模型 — 临时容器](#部署模型--临时容器)
      - [数据流](#数据流)
    - [实现细节](#实现细节)
      - [CLI 参数](#cli-参数)
      - [恢复计划构建](#恢复计划构建)
      - [InitRuntime 恢复](#initruntime-恢复)
      - [CSI 挂载恢复](#csi-挂载恢复)
      - [API Server 缓存提供者](#api-server-缓存提供者)
    - [Annotation 参考](#annotation-参考)
    - [风险与缓解措施](#风险与缓解措施)
  - [备选方案](#备选方案)
  - [使用示例](#使用示例)
  - [实现历史](#实现历史)

## 术语表

| 术语 | 说明 |
|------|------|
| **Sandbox（沙箱）** | 一种 CRD 支撑的隔离环境 (`agents.kruise.io/v1alpha1/Sandbox`)，以 Kubernetes Pod 形式运行。 |
| **InitRuntime（初始化运行时）** | 向沙箱运行时 Sidecar 发送的 HTTP POST 请求（`/init` 端点），用于配置环境变量、访问令牌和运行时状态。 |
| **CSI Mount（CSI 挂载）** | 在沙箱内部执行的动态卷挂载操作，通过 `sandbox-runtime-storage` 二进制文件执行，由 CSI `NodePublishVolumeRequest` 驱动。 |
| **Ephemeral Container（临时容器）** | 通过 `kubectl debug` 注入到现有 Pod 中的临时容器，用于调试和运维目的。 |

## 概述

`agent-recovery-cli` 是一个轻量级的运维恢复工具，设计为以临时容器方式挂载到 `agent-sandbox-controller` Pod 中运行。它利用控制器现有的集群内凭证（ServiceAccount、RBAC）访问 Kubernetes API，并根据 Sandbox Annotation 中持久化的数据重新执行关键的沙箱生命周期操作 — 具体包括 **InitRuntime** 和 **CSI Mount**。这些操作属于运维应急操作，当出现沙箱被异常恢复的时候，无法重新做init或csi mount的初始化操作而提供给运维同学临时补救使用。

该工具用于解决以下场景：沙箱在唤醒/认领期间初始化或卷挂载失败，导致沙箱处于部分初始化状态，需要人工干预。

## 动机

当沙箱被认领或唤醒时，会执行两个关键的后置初始化步骤：

1. **InitRuntime**：为运行时 Sidecar 配置环境变量和访问令牌。
2. **CSI Mount**：将持久化卷挂载到沙箱容器的指定路径。

如果任一操作失败（例如由于瞬态网络问题、CSI 驱动超时或运行时不可用），沙箱可能处于看似"运行中"但实际缺少正确初始化或已挂载卷的状态。目前，唯一的恢复路径是删除并重新创建沙箱，这会造成业务中断。

恢复 CLI 提供了一种非破坏性的、针对性的恢复机制，仅使用原始记录在 Sandbox Annotation 中的相同参数重新执行失败的操作。

### 目标

- 提供一个 CLI 工具，能够为指定的 Sandbox 重新执行 InitRuntime 和 CSI Mount 操作。
- 通过临时容器挂载复用控制器的集群访问权限 — 无需额外的 RBAC 或凭证。
- 支持dry-run模式，在实际执行前安全地检查恢复计划。
- 支持选择性执行（跳过 InitRuntime 或跳过 CSI Mount），实现针对性恢复。
- 从现有 Sandbox Annotation 中读取所有恢复参数 — 除沙箱名称外无需额外用户输入。说明：这些数据若一开始是缺失的，则需要人工运维先Patch到Sandbox某些对象上，确保在恢复的时候读取的数据是与manager或控制器执行的逻辑一致。

### 非目标/未来工作

- 自动故障检测和自愈（本工具仅供运维人员手动发起）。
- 批量恢复多个沙箱（可通过外部脚本实现）。
- 恢复其他沙箱生命周期操作（如检查点、原地更新）。
- 持久化部署 — 本工具设计为临时的、按需使用。

## 方案设计

### 用户故事

#### 故事 1 — 沙箱故障后重新初始化运行时

作为平台运维人员，我需要在唤醒期间发生瞬态故障后，重新初始化沙箱的运行时 Sidecar，使沙箱的环境变量和访问令牌能够正确配置，而无需重建沙箱。

#### 故事 2 — 唤醒失败后重新挂载 CSI 卷

作为平台运维人员，我需要在唤醒期间挂载失败后（如 CSI 驱动超时），重新将 CSI 卷挂载到沙箱中，使沙箱能够访问其持久化存储，而无需完全重建。

#### 故事 3 — 执行恢复前的dry-run检查

作为平台运维人员，我希望在实际执行恢复前检查恢复计划（将执行哪些操作、使用什么参数），以验证正确性并避免意外的副作用。

### 架构设计

#### 部署模型 — 临时容器

恢复 CLI 以临时容器方式注入到运行中的 `agent-sandbox-controller` Pod 中。此方案提供：

- **零额外 RBAC**：继承控制器的 ServiceAccount，拥有完整的沙箱管理权限。
- **网络就近性**：共享 Pod 的网络命名空间，可直接访问沙箱运行时端点。
- **无持久化痕迹**：临时容器在 Pod 回收时自动清理。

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
│         │  共享 ServiceAccount / RBAC       │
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
   │   CR     │   │   对象    │   │   对象   │
   └────┬─────┘   └──────────┘   └─────────┘
        │
        ▼
   ┌──────────────────┐
   │  Sandbox Pod      │
   │  (运行时 sidecar)  │
   │   :49983          │
   └──────────────────┘
```

#### 数据流

```
1. CLI 从 API Server 读取 Sandbox CR
        │
        ▼
2. 解析 Annotation：
   ├── agents.kruise.io/init-runtime-request  → InitRuntimeOptions
   ├── e2b.agents.kruise.io/csi-volume-config → []CSIMountConfig
   └── agents.kruise.io/runtime-url           → 运行时 URL
        │
        ▼
3. 构建恢复计划并打印供审查
        │
        ▼
4. 执行（除非指定 --dry-run）：
   ├── POST {runtimeURL}/init  （InitRuntime）
   └── 对每个 CSIMountConfig：
       ├── CSIMountHandler.CSIMountOptionsConfig()  → (驱动名称, 配置)
       └── Sandbox.CSIMount(驱动名称, 配置)          → 运行时执行
```

### 实现细节

#### CLI 参数

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `--sandbox` | string | *（必填）* | 需要恢复的 Sandbox CR 名称。 |
| `--namespace` | string | `sandbox-system` | Sandbox CR 所在的命名空间。 |
| `--skip-init-runtime` | bool | `false` | 跳过 InitRuntime 恢复步骤。 |
| `--skip-csi-mount` | bool | `false` | 跳过 CSI Mount 恢复步骤。 |
| `--dry-run` | bool | `false` | 仅打印恢复计划，不实际执行。 |
| `--kube-client-qps` | float | `50` | Kubernetes 客户端 QPS 限制。 |
| `--kube-client-burst` | int | `100` | Kubernetes 客户端突发请求上限。 |

#### 恢复计划构建

`buildRecoveryPlan` 函数从 Sandbox 的 Annotation 中提取恢复参数：

1. **InitRuntime 参数**：从 `agents.kruise.io/init-runtime-request` Annotation 反序列化（JSON 编码的 `InitRuntimeOptions`，包含 `envVars` 和 `accessToken`）。`ReInit` 标志始终设置为 `true`，以优雅地处理已初始化的沙箱。

2. **CSI Mount 配置**：从 `e2b.agents.kruise.io/csi-volume-config` Annotation 反序列化（JSON 编码的 `[]CSIMountConfig`，包含 `pvName`、`mountPath`、`subPath`、`readOnly`）。

3. **运行时 URL 解析**（按优先级排序）：
   - `agents.kruise.io/runtime-url` Annotation
   - `e2b.agents.kruise.io/envd-url` Annotation（兼容旧版）
   - 根据 `status.podInfo.podIP` 和默认运行时端口（`49983`）计算

#### InitRuntime 恢复

`doInitRuntime` 函数镜像了 `pkg/sandbox-manager/infra/sandboxcr/claim.go` 中的生产环境 `initRuntime` 逻辑：

- 向 `{runtimeURL}/init` 发送 HTTP POST 请求，携带 JSON 编码的 `InitRuntimeOptions`。
- 每次请求应用 10 秒超时。
- 在 ReInit 模式下，将 HTTP 401（未授权）视为成功，因为沙箱可能已使用不同的访问令牌完成初始化。

#### CSI 挂载恢复

CSI 挂载恢复复用现有的生产环境组件：

- **`CSIMountHandler.CSIMountOptionsConfig()`**（`pkg/utils/csiutils/storages_provider.go`）：解析 PV 对象，获取 CSI 驱动详情和密钥，生成 protobuf 编码的 `NodePublishVolumeRequest`。
- **`Sandbox.CSIMount()`**（`pkg/sandbox-manager/infra/sandboxcr/sandbox.go`）：通过运行时的 connectrpc `Process.Start` API 在沙箱内执行挂载命令，调用 `/mnt/envd/sandbox-runtime-storage mount --driver <驱动名> --config <base64配置>`。

列表中的每个挂载配置按顺序处理。如果任何挂载失败，操作将中止并报告错误。

#### API Server 缓存提供者

由于恢复 CLI 是一个短生命周期进程，不需要完整的基于 Informer 的缓存。因此，`apiServerCacheProvider` 通过直接委托给 Kubernetes API Server 来实现 `infra.CacheProvider` 接口：

- `GetPersistentVolume()` → `client.CoreV1().PersistentVolumes().Get()`
- `GetSecret()` → `client.CoreV1().Secrets().Get()`
- `GetConfigmap()` → `client.CoreV1().ConfigMaps().Get()`

不支持的方法（如 `ListSandboxesInPool`、`GetClaimedSandbox`）返回错误，因为恢复工作流不需要它们。

### Annotation 参考

| Annotation 键 | 来源 | 内容 |
|---------------|------|------|
| `agents.kruise.io/init-runtime-request` | 沙箱认领时设置（`modifyPickedSandbox`） | JSON: `{"envVars":{"KEY":"VAL"},"accessToken":"..."}` |
| `e2b.agents.kruise.io/csi-volume-config` | 沙箱创建时设置（`csiMountOptionsConfigRecord`） | JSON: `[{"pvName":"...","mountPath":"...","subPath":"...","readOnly":false}]` |
| `agents.kruise.io/runtime-url` | 沙箱就绪时由控制器设置 | URL 字符串，例如 `http://10.0.0.1:49983` |
| `agents.kruise.io/runtime-access-token` | 沙箱认领时设置 | 访问令牌字符串 |

### 风险与缓解措施

| 风险 | 影响 | 缓解措施 |
|------|------|----------|
| 对健康沙箱执行重新初始化可能中断运行中的进程 | 中等 | `ReInit=true` 将 401 视为成功；干跑模式可在执行前预览。 |
| 对已挂载路径执行 CSI 挂载可能导致冲突 | 低 | CSI 驱动对重复挂载请求通常是幂等的。 |
| 运行时 Sidecar 不可达 | 高 | 提供清晰的错误信息和运行时 URL 以便调试；10 秒超时防止无限挂起。 |
| 沙箱修改后 Annotation 数据过期 | 低 | Annotation 在认领/创建时持久化，代表期望状态。 |

## 备选方案

1. **从头重建沙箱**：删除并重新创建沙箱。这是当前的做法，但会丢失运行中的状态、IP 地址，并需要新的认领周期。

2. **在 sandbox-manager REST API 中添加恢复端点**：在 sandbox-manager HTTP 服务器上暴露 `/recover` API。这需要身份认证、RBAC 变更，并增加了攻击面。临时容器方案更安全且运维更简单。

3. **在控制器调谐循环中自动重试**：为控制器的唤醒后置初始化失败添加重试逻辑。虽然作为未来增强功能很有价值，但无法覆盖所有失败场景，且增加了调谐逻辑的复杂度。

## 使用示例

```bash
# 挂载临时容器并执行恢复
kubectl debug -n <controller-pod命名空间> \
  <controller-pod名称> -it \
  --image=registry-cn-hangzhou.ack.aliyuncs.com/acs/agent-recovery-cli:latest \
  -- bash
  
# 恢复步骤
1> 获得kubeconfig的证书，从集群中获得agent-sandbox-controller挂载所使用的kubeconfig证书，并复制到临时容器内，因为临时容器没有开启共享命名空间，没有做同目录挂载，因此最简便的方式是直接复制证书到临时容器内，继而避免出现越权等风险。
2> example: ./agent-recovery-cli --kubeconfig {kubeconfig for cluster} --namespace {sandbox namespace} --skip-init-runtime --sandbox {sandbox name}
```

## 实现历史

- 2026-04-25：初始提案及实现，代码位于 `cmd/agent-recovery-cli/main.go`。
