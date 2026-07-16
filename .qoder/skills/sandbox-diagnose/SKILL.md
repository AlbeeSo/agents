Sandbox 生命周期诊断。分析指定集群中单个 sandbox 的完整生命周期时间线，检测异常。

参数: $ARGUMENTS (格式: <cluster-id> <sandbox-name> [duration]，例如: cbd6647c1e6d54ac997b03e164b689e85 qingyan-claw-v4-vlv5l 24h)

- cluster-id: 必选
- sandbox-name: 必选
- duration: 可选，默认 24h（支持 1h/6h/24h/7d 等格式）

## 前置依赖：ali CLI 工具

诊断脚本依赖 [Ali Workspace CLI](https://ali-cli.io.alibaba-inc.com/)（阿里内部系统统一命令行工具）查询 SLS 日志和审计日志。

### 安装

```bash
go install gitlab.alibaba-inc.com/ali-workspace/cli/cmd/ali@latest
```

默认安装到 `~/go/bin/ali`，确保该目录在 PATH 中。

### 认证机制

ali CLI 采用浏览器 Cookie 认证。首次运行需要鉴权的命令时，会自动打开浏览器完成 BUC 登录（浏览器窗口可能一闪而过）。Cookie 以 AES-256-GCM 加密存储在 `~/Library/Application Support/ali-workspace/sls/` 目录。

Cookie 会过期，过期后再次运行命令会自动触发浏览器重新登录。

### SLS 认证与集群类型

脚本查询 3 个数据源，不同集群类型的认证路径不同：

| 数据源 | ACK 集群 | ACS 集群 |
|--------|---------|---------|
| 审计日志 | `ali cs <id> audit` (自动认证) | `ali cs <id> audit` (自动认证) |
| Controller 日志 | `ali cs <id> sls` (自动认证) | `ali sls meta-k8s-log-cn-<region>` (需独立认证) |

**ACS 集群的 Controller 日志认证**：ACS 集群的控制器运行在元集群中，日志存储在 `meta-k8s-log-cn-<region>` SLS 项目（而非 `acs-meta-k8s-log-cn-<region>`）。脚本会自动通过元集群 ID 刷新认证：

```bash
# 脚本自动执行，无需手动操作：
ali cs <meta-cluster-id> sls agent-sandbox-controller --since 1h --page-size 1 '*'
```

如果自动刷新失败，脚本会输出 `[WARN]` 提示并以审计日志降级模式继续运行。此时 Header 中会显示 `[!] Degraded` 标记。

### 常用命令参考

```bash
# 查看集群信息（含集群类型、元集群ID）
ali cs <cluster-id>

# 查询审计日志
ali cs <cluster-id> audit --since 24h --page-size 50 '<查询语句>'

# 查询 Controller SLS 日志（ACK 集群）
ali cs <cluster-id> sls agent-sandbox-controller --since 24h --page-size 50 '<查询语句>'

# 直接查询 SLS 项目（需已认证）
ali sls <project> <logstore> --since 24h --page-size 50 '<查询语句>'

# 访问用户集群
ali cs <cluster-id> shell "kubectl get pods -n <ns>"
```

## 生命周期参考

分析基于同目录的 [`acs-sandbox-lifecycle.md`](./acs-sandbox-lifecycle.md)，其中包含：
- Phase 状态机与 Condition 转换
- 各链路关键日志序列（创建/休眠/唤醒/删除/认领/原地更新/重建升级）
- 异常判断标准（时间阈值）
- VK 与 eci-agent 的 Pod PATCH 职责分工（审计日志视角，含 Condition/字段管理权限矩阵）

## 执行步骤

### 1. 运行诊断脚本（分段输出避免超出 bash 输出限制）

脚本支持 `--round` 参数按段输出。必须按以下顺序分段调用：

```bash
# 第一步：输出报告头（含 Round 总数）
python3 .qoder/skills/sandbox-diagnose/sandbox-diagnose.py <cluster-id> <sandbox-name> --since <duration> --verbose --round header

# 第二步：逐 Round 输出（每次最多 3 个 Round）
python3 .qoder/skills/sandbox-diagnose/sandbox-diagnose.py <cluster-id> <sandbox-name> --since <duration> --verbose --round 1-3
python3 .qoder/skills/sandbox-diagnose/sandbox-diagnose.py <cluster-id> <sandbox-name> --since <duration> --verbose --round 4-6
# ... 按 Round 总数继续

# 最后：输出 Summary
python3 .qoder/skills/sandbox-diagnose/sandbox-diagnose.py <cluster-id> <sandbox-name> --since <duration> --verbose --round summary
```

脚本会并行查询 3 个数据源（每次调用都会查询，结果一致）：
- **Controller 日志** (SLS): sandbox controller 的生命周期事件日志
- **Pod 审计日志** (audit): Pod 的 create/delete/update/patch 操作
- **Sandbox CR 审计日志** (audit): Sandbox 的 spec/status 变更

### 2. 展示输出（固定格式，必须严格遵守）

**必须完整展示以下所有段的脚本原始输出，不省略、不改写、不用自己的话替代：**

1. **Header**: `--round header` 的输出（报告头）
2. **所有 Rounds**: `--round 1-3`, `--round 4-6`, ... 的输出（每一轮的事件时间线表格，一个都不能省略）
3. **Summary**: `--round summary` 的输出（汇总表格，含每轮时间、类型、耗时、状态）

**禁止的行为：**
- 不要省略任何 Round 的详情表格
- 不要用自己手写的表格替代脚本输出
- 不要在脚本输出之外额外添加总结段落
- 不要只展示 Summary 而跳过 Rounds

## 异常判断标准

脚本默认使用按类型阈值（可通过 `--threshold <seconds>` 统一覆盖）：

| 链路 | 正常耗时 | 异常阈值 | 起止事件 |
|------|---------|---------|---------|
| 创建 | ~17s | >30s | `"Sandbox phase started" phase=Pending` → status (phase=Running, Ready.Status=True) |
| 休眠 | ~4s | >10s | `"Sandbox phase started" phase=Paused` → status (phase=Paused, SandboxPaused.Status=True) |
| 唤醒 | ~15s | >30s | `"Sandbox phase started" phase=Resuming` → status (phase=Running, Ready.Status=True, SandboxResumed.Status=True) |
| 删除 | ~17s | >30s | `"Sandbox Delete started"` → `"remove sandbox finalizer success"`（含 VK 异步删除 Pod） |
| Claim（无 InplaceUpdate） | <100ms | >5s | `"sandbox picked"` → `"Successfully claimed sandbox"` |
| Claim（有 InplaceUpdate） | ~5-10s | >60s | `"sandbox picked"` → `"Successfully claimed sandbox"`（含 WaitReady，取决于镜像拉取速度） |
| InplaceUpdate | ~5-10s | >30s | `InplaceUpdate=False/InplaceUpdating` → `InplaceUpdate=True/Succeeded` 或 `Failed` |
| Upgrade | ~60s | >120s | `"Sandbox phase started" phase=Upgrading` 或 `"applying patch to sandbox"` → status (phase=Running, Ready=True, Upgrading=True/Succeeded) |

注意：`resume_stage_mismatch` 是正常的唤醒分支路径，不计入异常。

`incomplete` 状态: 诊断脚本将没有正常结束事件的轮次标记为 `incomplete`，表示该链路未完成。常见于 VK 侧异常导致控制器无限等待的场景（如 `ContainersResumed=False(UnknownError/IncorrectStatus)` 始终不变，控制器无超时机制）。详见 [acs-sandbox-lifecycle.md](./acs-sandbox-lifecycle.md) "唤醒失败/超时" 小节。

### 审计日志验证要求

**禁止猜测根因。** 在分析问题根因时，必须通过审计日志（audit log）获取客观证据，不能基于日志片段或推测得出结论。

常见场景：
- **判断谁触发了 pause/resume**：必须查询 Sandbox CR 审计日志，查看 `requestObject` 中的 `spec.paused` 字段变更记录，以及 `userAgent` 和 `user` 字段确定操作来源。不能仅凭 SLS 日志推测是 "控制器自动触发" 还是 "外部 API 调用"。
- **判断 condition 异常的原因**：如 `lastTransitionTime=null` 导致 status 更新失败（422），必须通过审计日志确认实际的 PATCH/UPDATE 请求内容，不能猜测是 VK 还是 eci-agent 的问题。
- **`omitempty` 字段注意事项**：`Spec.Paused` 字段带 `omitempty`，设为 `false`（resume）时 JSON 中会省略该字段。不能仅通过搜索 `"paused"` 关键字来检索 resume 操作，需要结合时间线对照分析。

审计日志查询命令：
```bash
# 查询 Sandbox CR 的 spec 变更（非 status）
ali cs <cluster-id> audit --since 6h --page-size 200 '<sandbox-name> and sandboxes' | grep -v '/status'

# 查询特定字段变更
ali cs <cluster-id> audit --since 6h --page-size 200 '<sandbox-name> and "paused"'
```

## 版本要求

脚本自动从 SLS 日志的 `_image_name_` 字段检测 controller 版本并在 Header 中显示。

- **>= v0.5.16**：完整支持所有诊断特性（`Sandbox phase started/finished`、`Sandbox Delete started/finished` 日志）
- **< v0.5.16**：Header 中会显示 `[!] Controller version < v0.5.16, diagnosis may be inaccurate` 警告。脚本会降级使用旧事件标志（`create pod success`、`patch pod paused annotations success` 等）作为 round 起点，但精度较低。
