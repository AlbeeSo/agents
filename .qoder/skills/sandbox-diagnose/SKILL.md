---
name: sandbox-diagnose
description: Sandbox 生命周期诊断。分析指定集群中单个 sandbox 的完整生命周期时间线，检测异常。
---

# Sandbox 生命周期诊断

分析指定集群中单个 sandbox 的完整生命周期时间线，检测异常。

## 参数

格式: `<cluster-id> <sandbox-name> [duration]`

- cluster-id: 必选
- sandbox-name: 必选
- duration: 可选，默认 24h（支持 1h/6h/24h/7d 等格式）

示例: `cbd6647c1e6d54ac997b03e164b689e85 qingyan-claw-v4-vlv5l 24h`

## 执行步骤

### 1. 运行诊断脚本（分段输出避免超出 bash 输出限制）

脚本路径: 本 skill 目录下的 `sandbox-diagnose.py`

脚本支持 `--round` 参数按段输出。必须按以下顺序分段调用：

```bash
# 第一步：输出报告头（含 Round 总数）
python3 <script-path> <cluster-id> <sandbox-name> --since <duration> --threshold 60 --verbose --round header

# 第二步：逐 Round 输出（每次最多 3 个 Round）
python3 <script-path> <cluster-id> <sandbox-name> --since <duration> --threshold 60 --verbose --round 1-3
python3 <script-path> <cluster-id> <sandbox-name> --since <duration> --threshold 60 --verbose --round 4-6
# ... 按 Round 总数继续

# 最后：输出 Summary
python3 <script-path> <cluster-id> <sandbox-name> --since <duration> --threshold 60 --verbose --round summary
```

脚本会并行查询 3 个数据源（每次调用都会查询，结果一致）：
- **Controller 日志** (SLS): sandbox controller 的生命周期事件日志
- **Pod 审计日志** (audit): Pod 的 create/delete/update/patch 操作
- **Sandbox CR 审计日志** (audit): Sandbox 的 spec/status 变更

### 2. 展示输出

直接展示脚本输出，不需要额外分析。输出包含：
- **Round N: Type — Duration OK/!!!**: 每个生命周期轮次的事件时间线和耗时（每 Round 约 10 行）
- **Root cause**: 异常根因分析（如 VK 延迟上报 ContainersPaused）
- **Summary**: 总轮次数、各类型统计、异常列表

### 3. 末尾追加 Summary 表格

在脚本原始输出之后，按类型（Create/Pause/Resume）分别列表汇总：

- Create 表: Round、时间、耗时、备注
- Pause 表: Round、时间、耗时、备注（如 VK Ready 抖动）
- Resume 表: Round、时间、耗时、模式（冷唤醒/热唤醒）、备注（如 resume_stage_mismatch 正常分支）

最后给出结论。

## 异常判断标准

| 链路 | 正常耗时 | 异常阈值 | 起止事件 |
|------|---------|---------|---------|
| 创建 | ~17s | >60s | `"create pod success"` → status (phase=Running, Ready=True) |
| 休眠 | <1min | >60s | `"patch pod paused annotations success"` → status (SandboxPaused=True) |
| 唤醒 | ~15s | >60s | `"create pod success"` / `"remove pod paused annotations success"` → status (phase=Running, Ready=True) |
| 删除 | <30s | >60s | `"delete pod success"` → `"remove sandbox finalizer success"` |
| stuck ResumeStageMismatch | — | 任意 | Pod 卡在 ContainersResumed=False(ResumeStageMismatch)，controller 未重建 Pod |

注意：controller 日志中的 `resume_stage_mismatch` 后跟 Pod 重建是正常的唤醒分支路径，不计入异常。
仅当 Pod 持续停留在 ResumeStageMismatch 状态且 controller 未恢复时，才标记为异常。

## 前置依赖

- `ali` CLI 工具（路径: `~/workspace/go/bin/ali`）用于查询 SLS 和审计日志
- Python 3.6+
