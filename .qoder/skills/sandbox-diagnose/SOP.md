# Sandbox 生命周期诊断 — 使用指南

## 工具简介

`sandbox-diagnose` 是一个 AI 助手 skill，用于分析指定集群中单个 Sandbox 的完整生命周期时间线，自动检测创建、休眠、唤醒、删除、认领、升级各环节的耗时异常。

## 使用方式

在 AI 助手中输入：

```
/sandbox-diagnose <cluster-id> <sandbox-name> [duration]
```

| 参数 | 必选 | 说明 |
|------|------|------|
| cluster-id | 是 | 集群 ID |
| sandbox-name | 是 | Sandbox 名称 |
| duration | 否 | 查询时间范围，默认 `24h`（支持 `1h` / `6h` / `24h` / `7d`） |

示例：
```
/sandbox-diagnose cdf93d612b1e5474db5fe6c97b0698c46 opencode-sandbox-test-frj47
/sandbox-diagnose cdf93d612b1e5474db5fe6c97b0698c46 opencode-sandbox-test-frj47 7d
```

## 输出结构

输出由三部分组成：**Header → Round 详情 → Summary**。

---

### 1. Header（报告头）

```
================================================================================
  Sandbox Lifecycle Diagnosis
  Cluster:    cdf93d612b1e5474db5fe6c97b0698c46 (Acs)
  Sandbox:    opencode-sandbox-test-frj47
  Duration:   24h
  Threshold:  Create:30s Pause:10s Resume:30s Delete:30s Claim:60s InplaceUpdate:30s Upgrade:120s
  Events:     261 total (ctrl=170, pod_audit=58, sbx_audit=33)
  Controller: v0.5.16
  Mode:       verbose (all events in table format)
  Rounds:     8
================================================================================
```

| 字段 | 含义 |
|------|------|
| Cluster | 集群 ID 和类型（Acs / Default） |
| Sandbox | Sandbox 名称 |
| Duration | 查询时间窗口 |
| Threshold | 各链路的异常阈值（超过则标记异常） |
| Events | 采集到的事件总数（ctrl=控制器日志，pod_audit=Pod审计，sbx_audit=Sandbox审计） |
| Controller | 控制器版本（从镜像名提取） |
| Rounds | 检测到的生命周期轮次总数 |

> 如果出现 `[!] Degraded` 或 `[!] Controller version < v0.5.16` 表示数据不完整，诊断精度有限。

---

### 2. Round 详情

每个 Round 代表一次完整的生命周期操作（创建/休眠/唤醒/删除/认领）。

#### 标题格式

```
## Round 5: Resume — 6s OK
```

- `Round 5` — 第 5 轮
- `Resume` — 类型（Create / Pause / Resume / Delete / Claim / Upgrade）
- `6s` — 耗时（完成的 round 为实际耗时，未完成的为已经过时间）
- `OK` / `SLOW` / `incomplete` — 状态（详见下方 Status 说明）

#### 事件表格

```
| Time     |  +T | Event                                                                           |
| -------- | --: | ------------------------------------------------------------------------------- |
| 17:31:20 | +0s | Sandbox phase started — phase=Resuming                                          |
| 17:31:20 | +0s | remove pod paused annotations success                                           |
| 17:31:25 | +5s | CSI mount success — driver=nasplugin.csi.alibabacloud.com, cost=4.850906616s    |
| 17:31:26 | +5s | >>> sandbox-ctrl: Running, Ready=True(PodReady), SandboxResumed=True(ResumePod) |
```

| 列 | 含义 |
|----|------|
| Time | 事件发生时间（HH:MM:SS） |
| +T | 相对于 Round 起点的偏移时间 |
| Event | 事件描述 |

#### 事件前缀标记

| 标记 | 含义 |
|------|------|
| `>>>` | Round 结束标志事件（表示该环节完成） |
| `!!!` | 错误事件（如 CSI mount failed、create pod failed） |
| _(无)_ | 普通中间事件 |

#### 事件来源前缀

| 前缀 | 来源 |
|------|------|
| `sandbox-ctrl:` | 控制器 status update（Sandbox CR 的 phase/condition 变更） |
| `vk:` | VK（Pod 审计日志中 VK 上报的状态变更） |
| `kube-scheduler:` | 调度器事件 |
| `sandbox-mgr:` | sandbox-manager 操作（如删除 Sandbox） |
| _(无前缀)_ | 控制器业务日志（如 `create pod success`、`patch pod paused annotations success`） |

---

### 3. Summary（汇总）

```
================================================================================
## Summary
  Rounds: 8
    Create: 1
    Pause: 3
    Resume: 3
    Delete: 1

| # | Time     | Type   | Duration | Status     |
| : | -------- | ------ | -------: | ---------- |
| 1 | 17:01:46 | Create |      33s | SLOW       |
| 2 | 17:06:01 | Pause  |       3s | OK         |
| 3 | 17:27:23 | Resume |      42s | incomplete |
| 5 | 17:31:20 | Resume |       6s | OK         |
| 8 | 20:22:30 | Delete |      11s | OK         |

  Anomalies: 3
    Round 1 (Create): 33s (threshold: 30s)
    Round 3 (Resume): 22.6h (incomplete) (threshold: 30s)
      Root cause: VK took 34s to report ContainersResumed=True
    Round 7 (Resume): 19.7h (incomplete) (threshold: 30s)
      Root cause: VK delayed reporting ContainersResumed=True
================================================================================
```

#### Summary 表格 Status 列含义

| Status | 含义 | 说明 |
|--------|------|------|
| `OK` | 正常完成 | 耗时在阈值内 |
| `SLOW` | 完成但超时 | 耗时超过该类型阈值 |
| `incomplete` | 未完成 | Round 被后续操作打断（如唤醒中被触发休眠），或因错误未能完成 |

#### Anomalies 段落

列出所有异常 round，包括：
- 超时的 round：显示实际耗时和阈值
- 未完成的 round：显示已经过时间
- Root cause：脚本自动分析的异常根因（如 VK 延迟上报状态）

---

## 真实案例解读

以下是 `opencode-sandbox-test-frj47` 的诊断结果解读：

### Round 1: Create — 33s SLOW

创建耗时 33s，超过 30s 阈值。从时间线看：
- 17:01:46 控制器发起创建
- 17:01:54 VK 收到 Pod（+7s 调度延迟）
- 17:02:00~17:02:04 init 容器逐个启动
- 17:02:18 Pod Running（VK 侧从收到到 Running 用了 24s）
- 17:02:19 控制器确认 Ready=True

**瓶颈**：VK 处理 Pod 到 Running 耗时较长（24s），主要是 init 容器启动时间。

### Round 3: Resume — 42s incomplete

唤醒未成功完成：
- 17:27:23 开始唤醒（深休眠路径，重建 Pod）
- 17:27:58 VK 上报 ContainersResumed=True（Pod 已就绪）
- 17:28:03 CSI mount 失败（3 次）
- 17:28:04 控制器设置 `SandboxResumed=False(CreatePod), RuntimeInitialized=False/Failed`
- 17:28:05 被新的 Pause 操作打断

**根因**：CSI 挂载失败导致 post-resume 初始化未完成，控制器未将 SandboxResumed 设为 True。

### Round 5: Resume — 6s OK

正常的浅休眠唤醒：
- 17:31:20 移除 pause annotation
- 17:31:20 VK 立即上报 ContainersResumed=True
- 17:31:25 CSI 挂载完成（~5s）
- 17:31:26 控制器确认 SandboxResumed=True

### Round 8: Delete — 11s OK

正常删除，controller 多次 reconcile：
- 20:22:30 开始删除 → 删除 Pod
- 20:22:41 VK 确认 Pod 删除 → 移除 Finalizer

---

## 异常判断标准

| 链路 | 正常耗时 | 异常阈值 | 起止事件 |
|------|---------|---------|---------|
| 创建 | ~17s | >30s | `"Sandbox phase started" phase=Pending` → `Ready=True` |
| 休眠 | ~4s | >10s | `"Sandbox phase started" phase=Paused` → `SandboxPaused=True` |
| 唤醒 | ~15s | >30s | `"Sandbox phase started" phase=Resuming` → `SandboxResumed=True` |
| 删除 | ~17s | >30s | `"Sandbox Delete started"` → `remove sandbox finalizer success` |
| Claim（无 InplaceUpdate） | <100ms | >5s | `"sandbox picked"` → `"Successfully claimed sandbox"` |
| Claim（有 InplaceUpdate） | ~5-10s | >60s | `"sandbox picked"` → `"Successfully claimed sandbox"`（含 WaitReady） |
| InplaceUpdate | ~5-10s | >30s | `InplaceUpdate=False/InplaceUpdating` → `InplaceUpdate=True/Succeeded` 或 `Failed` |
| Upgrade | ~60s | >120s | `"Sandbox phase started" phase=Upgrading` 或 `"applying patch to sandbox"` → status (phase=Running, Ready=True, Upgrading=True/Succeeded) |

---

## 版本要求

脚本从 SLS 日志中自动检测 controller 版本（`_image_name_` 字段）。

| 版本 | 支持程度 |
|------|---------|
| >= v0.5.16 | 完整支持（有 `Sandbox phase started/finished`、`Sandbox Delete started/finished` 日志） |
| < v0.5.16 | 降级模式，使用旧事件标志作为 round 起点，精度较低 |

低版本时 Header 会显示警告：
```
[!] Controller version < v0.5.16, diagnosis may be inaccurate (missing phase started/finished logs)
```

---

## 常见问题

### Q: 提示 SLS auth expired 怎么办？

ACS 集群的控制器日志需要独立认证。脚本会自动尝试刷新，如果失败会降级为 audit-only 模式。手动修复：

```bash
ali cs <meta-cluster-id> sls agent-sandbox-controller --since 1h --page-size 1 '*'
```

执行后浏览器会弹出登录页面，登录成功后重新运行即可。

### Q: Header 显示 `[!] Degraded` 是什么意思？

表示未能获取控制器日志，仅使用审计日志分析。此时：
- Round 检测仍有效（基于审计日志的 Pod/Sandbox 操作）
- 但缺少控制器内部事件（如 CSI mount、runtime init 等），Root cause 分析不完整

### Q: Round 显示 `incomplete` 但看起来后续操作正常？

`incomplete` 表示该 Round 没有等到预期的完成事件就被下一个操作打断了。例如：
- 唤醒过程中被触发了新的休眠（Round 3 的场景）
- 唤醒过程中 Sandbox 被删除（Round 7 的场景）

这不一定代表系统异常，可能是业务层面的正常操作。关键是看 Duration 列的实际耗时和后续 Round 是否正常。

### Q: 为什么有些 Pause round 显示 "sandbox is pausing (x5, ...)"？

脚本会自动合并相同事件。`(x5, 17:06:01~17:06:02)` 表示这条日志在 17:06:01 到 17:06:02 之间出现了 5 次。这是控制器在等待 VK 上报 `ContainersPaused=True` 期间的轮询日志，属于正常行为。
