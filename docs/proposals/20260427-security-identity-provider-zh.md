# Sandbox 网关身份信息提供者（Gateway Identity Provider）

| 元数据 | 详情 |
|--------|------|
| **作者** | jicheng.sk <jicheng.sk@alibaba-inc.com> |
| **状态** | 可实施（Implementable） |
| **创建日期** | 2026-04-27 |
| **更新日期** | 2026-04-27 |
| **特性开关** | `SecurityIdentityProvider`（Alpha 阶段，默认关闭） |

## 目录

- [摘要](#摘要)
- [动机](#动机)
  - [目标](#目标)
- [方案](#方案)
  - [用户场景](#用户场景)
  - [架构概览](#架构概览)
  - [API 设计](#api-设计)
    - [核心接口](#1-核心接口)
    - [数据结构](#2-数据结构)
    - [特性开关](#3-特性开关)
  - [实现细节](#实现细节)
    - [与 Sandbox Claim 流程的集成](#1-与-sandbox-claim-流程的集成)
    - [Token 刷新控制器设计](#2-token-刷新控制器设计)
      - [适用场景](#21-适用场景)
      - [控制器职责](#22-控制器职责)
      - [刷新触发时机](#23-刷新触发时机)
      - [不同场景的刷新策略](#24-不同场景的刷新策略)
      - [刷新流程](#25-刷新流程)

## 摘要

本提案为 OpenKruise Agents 引入可插拔的**网关身份信息提供者（Gateway Identity Provider）**框架，为 Sandbox 通过网关访问时提供基于身份感知的访问令牌颁发和凭据替换能力。该框架是通用的网关身份管理方案，可应用于入网关和出网关场景，**当前优先解决出网关（Egress）的身份认证需求**：当 Sandbox 需要访问外部服务时，系统会从外部身份服务获取与 Sandbox/Agent 绑定的安全令牌，并在网关层进行凭据替换，实现基于身份的访问控制和审计追踪。该设计同时支持社区默认模式（基于 UUID 的简单隔离）和企业安全模式（支持 HTTPS 令牌颁发、mTLS 认证以及自动凭据传播）。

## 动机

OpenKruise Agents 在 Kubernetes 上管理 AI Agent Sandbox 工作负载，提供隔离的执行环境。当 Sandbox 需要通过网关访问服务时（包括入网关和出网关），当前使用随机 UUID 作为访问令牌，虽然提供了基础的隔离能力，但存在以下不足：

1. **缺乏身份感知能力**：网关的访问令牌无法与特定的 Agent、Sandbox 或主体（Principal）绑定，UUID 的默认实现无任何实体语义，无法实现基于身份的访问控制。
2. **缺少凭据生命周期管理**：不支持令牌过期、刷新或吊销，一旦 Sandbox 生成后，令牌的生命周期无法管理，无法实现审计追踪和细粒度的访问控制。
3. **缺少凭据传播机制**：无法将颁发的身份令牌安全地传播到网关层，无法实现网关层的凭据替换。
4. **缺少令牌自动刷新机制**：令牌过期后需要手动介入更新，无法实现无缝的令牌续期，影响长时间运行的 Sandbox 的服务访问。
5. **可扩展性不足**：随机编码的 UUID 生成方式无法适应企业级安全需求，需要支持外部身份服务提供者，实现基于身份的服务访问。

**当前优先级**：本提案首先解决**出网关（Egress）**场景的身份认证需求，即 Sandbox 访问外部服务时的身份颁发和凭据替换。框架设计为通用方案，未来可扩展至入网关（Ingress）场景。

### 目标

- 提供可插拔的身份提供者接口，为 Sandbox 网关访问提供基于身份的令牌颁发（支持 UUID 默认模式和 HTTPS 企业安全模式）
- 支持令牌颁发后的安全传播，将身份凭据写入 Sandbox 运行时并同步到网关层
- 支持与外部身份提供者进行 mTLS 认证的安全通信
- 实现自动降级机制：当外部身份提供者不可用时，自动回退到 UUID 令牌，并等待令牌超时后由刷新机制重新分配，不阻塞 Sandbox 的资源交付链路
- 引入特性开关 `SecurityIdentityProvider` 控制功能启用，确保功能按需加载
- 实现凭据自动刷新控制器，按需续期 AccessToken，避免长时间运行的 Sandbox 因令牌过期而无法通过网关访问服务
- 保持向后兼容性：社区部署无需任何配置变更即可继续使用 UUID 简单令牌模式
- 提供统一的接口定义规范，外部身份提供者服务可以基于接口定义实现具体逻辑


## 方案

### 用户场景

本节通过以下典型用户案例说明网关身份信息提供者功能的实际应用价值。当前优先支持出网关（Egress）场景：

| 场景 | 角色 | 需求描述 | 核心收益 |
|------|------|----------|----------|
| **企业安全合规** | 平台运维人员 | Sandbox 通过网关访问服务时，由集中化身份服务颁发与 Agent/Sandbox 绑定的身份令牌 | 实现网关访问的审计追踪和细粒度访问控制 |
| **自动凭据替换** | Sandbox 用户 | 身份令牌自动写入 Sandbox 运行时并同步到网关层，Agent 应用无需手动配置即可通过网关访问服务 | 基于身份鉴权后实现凭据自动替换，简化使用流程 |
| **优雅降级** | 平台运维人员 | 外部身份提供者故障时，系统自动降级到 UUID 令牌 | Sandbox 创建流程不被阻塞，保障沙盒资源交付可用性 |

### 架构概览

网关身份信息提供者框架由以下组件构成：

```mermaid
flowchart TD
    Start([Sandbox Claim 流程启动]) --> A[identityprovider.DefaultProvider 初始化]
    
    A --> B[加载 IdentityProvider 接口]
    B --> B1[IssueToken 方法]
    B --> B2[PropagateSecurityToken 方法]
    
    A --> C{特性开关检查}
    C -->|SecurityIdentityProvider=false| D[UUID 模式]
    C -->|SecurityIdentityProvider=true| E[安全模式]
    
    D --> D1[生成随机 UUID]
    D1 --> D2[跳过传播操作]
    D2 --> D3[跳过刷新操作]
    D3 --> F[返回 Sandbox 实例]
    
    E --> E1[发起 HTTPS 调用]
    E1 --> E2[mTLS 认证]
    E2 --> E3{外部身份提供者可用}
    
    E3 -->|是| E4[调用外部身份服务]
    E4 --> E5[获取 AccessToken]
    E5 --> E6[执行传播器]
    E6 --> E7[注册传播器到 Sandbox 运行时]
    E7 --> E8[启动刷新控制器]
    E8 --> F
    
    E3 -->|否| E9[自动降级到 UUID 模式]
    E9 --> E10[等待刷新机制重新分配]
    E10 --> E11[不阻塞资源交付]
    E11 --> F
    
    E8 --> G[Token Refresh 控制器]
    G --> G1[监听 Sandbox 令牌过期时间]
    G1 --> G2[按需触发刷新]
    G2 --> G3[调用 IssueToken 重新颁发]
    G3 --> G4{刷新结果}
    
    G4 -->|成功| G5[传播新令牌到 Sandbox 和网关]
    G5 --> G1
    
    G4 -->|失败| G6[记录告警日志]
    G6 --> G7[保留旧令牌直至过期]
    G7 --> G1
    
    F --> End([Sandbox 就绪])
    
    style Start fill:#e1f5e1
    style End fill:#f5e1e1
    style C fill:#fff3cd
    style E3 fill:#fff3cd
    style G4 fill:#fff3cd
```

### API 设计

#### 1. 核心接口

**IdentityProvider**（统一接口）：

```go
type IdentityProvider interface {
    // IssueToken 为给定的令牌请求生成\刷新访问令牌（用于网关身份认证）
    IssueToken(ctx context.Context, req TokenRequest) (*TokenResponse, error)
	
    // PropagateSecurityToken 在令牌颁发后执行后处理操作（传播到 Sandbox 运行时和网关）
    PropagateSecurityToken(ctx context.Context, sbx *agentsv1alpha1.Sandbox, tokenResp *TokenResponse) error
}
```

**TokenProvider**（底层令牌颁发、刷新接口）：

令牌刷新操作等价于令牌重新颁发操作，因此两者接口保持一致。

```go
type TokenProvider interface {
    IssueToken(ctx context.Context, req TokenRequest) (*TokenResponse, error)
}
```

**SecurityTokenPropagator**（令牌后处理传播器）：

```go
type SecurityTokenPropagator func(ctx context.Context, sbx *agentsv1alpha1.Sandbox, tokenResp *TokenResponse) error
```

#### 2. 数据结构

**TokenRequest**（令牌请求）：

```go
type TokenRequest struct {
    TokenType TokenType            `json:"tokenType"`           // "Principle" 或 "Agent"
    Principal *PrincipalInfo       `json:"principal,omitempty"` // 当 TokenType 为 "Principle" 时必填
    Sandbox   *SandboxInfo         `json:"sandbox,omitempty"`   // Sandbox 工作负载元数据
    Metadata  map[string]string    `json:"metadata,omitempty"`  // 额外的键值对
}
```

**TokenResponse**（令牌响应）：

```go
type TokenResponse struct {
    RequestID              string `json:"requestId"`
    AccessToken            string `json:"accessToken"`
    SandboxClientID        string `json:"sandboxClientId,omitempty"`
    AccessTokenExpiration  string `json:"accessTokenExpiration,omitempty"`
}
```

**TokenRefreshTokenStatus**（令牌刷新状态）：

用于记录在 Sandbox 的 Annotation 中，追踪令牌刷新的执行状态和结果。

```go
type TokenRefreshTokenStatus struct {
    // AccessTokenExpiration 是刷新后的访问令牌过期时间（RFC3339 格式）
    AccessTokenExpiration string `json:"accessTokenExpiration,omitempty"`
}
```

**Annotation Key 定义**：

```go
// AnnotationKeyTokenRefreshStatus 是 Sandbox Annotation 的 Key，
// 用于存储 TokenRefreshTokenStatus 的 JSON 序列化结果
const AnnotationKeyTokenRefreshStatus = "agents.kruise.io/token-status"
```

Annotation 值示例：
```json
{
  "accessTokenExpiration": "2026-05-09T12:00:00Z"
}
```

**说明**：该 Annotation 仅记录令牌的过期时间。若到达 `accessTokenExpiration` 标注的时间后该字段仍未更新，则表示令牌刷新失败；正常情况下，该字段应持续保持在未来的有效时间内，由刷新控制器不断更新。

#### 3. 特性开关

```go
// SecurityIdentityProviderGate 启用通过外部身份提供者服务颁发 Sandbox 访问令牌，
// 替代随机 UUID 生成方式
SecurityIdentityProviderGate featuregate.Feature = "SecurityIdentityProvider"
```

默认值：`false`（Alpha 阶段）


### 实现细节

#### 1. 与 Sandbox Claim 流程的集成

安全令牌流程集成在 `TryClaimSandbox()` 中：

```
步骤 1：选择一个可用的 Sandbox
   │
   ▼
步骤 1.5：颁发安全令牌（如果特性开关启用且令牌类型为 UUID）
   │  - 调用 identityprovider.DefaultProvider.IssueToken()
   │  - 成功：将访问令牌升级为 identity_provider 类型
   │  - 失败：保持原始 UUID 令牌（降级），等待刷新机制重新分配，不阻塞 Sandbox 的资源交付链路。
   │
   ▼
步骤 2：修改并锁定 Sandbox
   │
   ▼
步骤 3：等待 Sandbox 就绪
   │
   ▼
步骤 4：初始化运行时（使用升级后的访问令牌）
   │
   ▼
步骤 5：传播安全令牌（如果成功颁发，可选）
   │  - 调用 identityprovider.DefaultProvider.PropagateSecurityToken()
   │  - 执行所有已注册的传播器（例如：注册凭证文件）
   │
   ▼
返回已声明的 Sandbox
```

#### 2. Token 刷新控制器设计

**2.1 适用场景**

Token 刷新机制不仅适用于 Sandbox Claim 链路，还需要覆盖以下所有涉及令牌生命周期管理的场景：

| 场景 | 说明 | Token 刷新需求                                       |
|------|------|--------------------------------------------------|
| **Claim 链路** | 用户声明 Sandbox 后的正常运行阶段 | 按需刷新 AccessToken，避免长时间运行的 Sandbox 因令牌过期而网关链路服务中断 |
| **休眠唤醒 (Resume)** | Sandbox 从休眠状态恢复运行 | 唤醒后检查令牌有效性，如已过期或即将过期则立即刷新                        |
| **Checkpoint 后的 Clone** | 从 Checkpoint 克隆创建新的 Sandbox | 新克隆的 Sandbox 需要独立的安全令牌，需重新颁发或刷新令牌                |
| **容器重启恢复** | 容器因 CrashLoopBackOff 等原因重启后恢复 | 重启后检查令牌有效性，如已过期或即将过期则立即刷新，确保容器恢复后能正常访问           |

**2.2 控制器职责**

Token 刷新控制器运行在 sandbox-controller 中，负责管理已颁发令牌的生命周期，主要职责包括：

- **监听令牌过期时间**：监控 Sandbox 对象的 `AccessTokenExpiration` 字段
- **按需触发刷新**：在 AccessToken 过期前自动触发刷新操作（默认提前一定时间分钟），令牌有效期默认为 24 小时
- **调用刷新 API**：使用 IssueToken 接口调用外部身份提供者的令牌颁发接口，实现令牌重新分配（刷新与颁发使用同一接口）
- **传播新令牌**：刷新成功后，将新的 TokenResponse 传播到 Sandbox 运行时或其他需要消费令牌的组件。
- **错误处理与重试**：刷新失败时进行重试，保留旧令牌直至过期
- **告警通知**：刷新失败或即将过期时记录告警日志
- **场景适配**：针对不同场景（Claim/Resume/Clone）采用相应的刷新策略

**2.3 刷新触发时机**

控制器基于以下策略触发刷新：

1. **扫描机制**：每隔固定周期或基于按需加载扫描所有需要刷新的 Sandbox
2. **过期前刷新**：在 `AccessTokenExpiration` 前触发刷新（默认提前一定时间，令牌有效期默认为 24 小时）
3. **刷新窗口**：在 `AccessTokenExpiration` 之前执行刷新；过期后若 Sandbox 实例仍存在，则持续尝试刷新，直至 Sandbox 资源被释放

**2.4 不同场景的刷新策略**

| 场景 | 触发时机                                 | 刷新策略                                                 |
|------|--------------------------------------|------------------------------------------------------|
| **Claim 链路** | 按需扫描 + 过期前刷新                         | 按标准刷新流程，提前一定时间刷新                                     |
| **休眠唤醒 (Resume)** | Sandbox 状态从 Pause 转为 Running         | 立即检查令牌有效性，如剩余有效期 < 50% 则立即刷新                         |
| **Checkpoint Clone** | 新 Sandbox 创建完成后                      | 为新 Sandbox 重新颁发令牌                                    |
| **容器重启恢复** | 容器状态从 CrashLoopBackOff/Error 转为 Running | 重启后立即检查令牌有效性，如剩余有效期 < 50% 或已过期则立即刷新，确保容器恢复后能正常访问外部服务 |

**2.5 刷新流程**：

```mermaid
flowchart TD
    Start([开始]) --> A[Token Refresh Controller 启动]
    A --> B[按需扫描 Sandbox 列表]
    B --> C[遍历 Sandbox 实例]
    C --> D{检查 AccessToken 状态}
    
    D -->|未到期| C
    D -->|即将过期| E[构建 TokenRequest]
    D -->|已过期| F{Sandbox 是否存在}
    
    F -->|否| G[释放资源]
    G --> End1([结束本轮扫描])
    F -->|是| E
    
    E --> E1[设置 SandboxID]
    E1 --> E2[设置 Metadata]
    E2 --> H[调用 IdentityProvider.IssueToken]
    H --> I{调用结果}
    
    I -->|成功| J[构建 TokenRefreshTokenStatus]
    J --> J1[AccessTokenExpiration: 新过期时间]
    J1 --> K[写入 Annotation: agents.kruise.io/token-status]
    K --> K1[PropagateSecurityToken]
    K1 --> K2[将新令牌注册至 Sandbox 运行时]
    K2 --> C
    
    I -->|失败| L{重试次数 < n}
    
    L -->|否| O[记录错误事件]
    O --> P[发送告警通知]
    P --> Q[保留旧令牌直至过期]
    Q --> C
    
    L -->|是| M[等待重试间隔]
    M --> N[重试计数 +1]
    N --> H
    
    C -->|遍历完成| End2([本轮扫描结束])
    
    style Start fill:#e1f5e1
    style End1 fill:#f5e1e1
    style End2 fill:#f5e1e1
    style D fill:#fff3cd
    style F fill:#fff3cd
    style I fill:#fff3cd
    style L fill:#fff3cd
    style K fill:#d4edda
    style P fill:#f8d7da
```