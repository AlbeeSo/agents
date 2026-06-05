---
name: acs-sandbox-lifecycle
description: Sandbox Pod 完整生命周期状态机、日志清单与异常判断标准（ACS 链路）；
---

# Sandbox Pod 生命周期与日志参考（ACS 链路）

> 源文件: `docs/analysis/acs-sandbox-lifecycle.md`
> 基于 `pkg/controller/sandbox/` 源码整理，仅覆盖 ACS 控制器链路（`acsControl`）。

## 一、Phase 状态机

```
Pending ──► Running ──► Paused ──► Resuming ──► Running
                │         │
                ├──► Upgrading ──► Running
                ├──► Failed
                └──► Succeeded
任意阶段 + DeletionTimestamp ──► Terminating ──► (deleted)
```

Phase 转换由 `calculateStatus()` 在 `sandbox_controller.go` 中完成，不在 `acsControl` 中。

## 二、创建流程 (Pending → Running)

入口: `Reconcile` → phase=Pending → `EnsureSandboxRunning`

关键日志序列:
```
"create pod success"           sandbox="ns/name"   ← Pod 创建成功
"update sandbox status success" sandbox="ns/name"  ← phase=Running, Ready=True（创建完成）
```

创建完成标志: `phase=Running` 且 `Ready=True`（syncSandboxStatusFromPod 从 Pod Ready 同步）

## 三、休眠流程 (Running → Paused)

触发方式:
1. PauseTime 到期: 日志 `"sandbox pause time reached"`
2. 客户主动设置 `spec.Paused=true`: 无 controller 侧日志

Paused Condition Reason 状态机:
```
SetPause(False) ──► PauseSucceed(True) ──► DeletePod(True)
                        │
                        └──► (pod released during SetPause) ──► DeletePod(True)
```

关键判断:
- **SandboxPaused=True** 在 `PauseSucceed` 时就已设置（Pod `ContainersPaused=True`），早于 pod released / pod 删除
- 底层释放判断: Pod condition `ContainersPaused` 的 `Reason=PauseReleased`，或 Pod phase=Failed 且 Reason 为空

关键日志序列（正常）:
```
"sandbox pause time reached"                        ← PauseTime 到期触发
"patch pod paused annotations success"              ← 休眠起点
"update sandbox status success"                     ← phase=Paused, SandboxPaused=False/SetPause
"sandbox is pausing"                                ← 等待 ContainersPaused（可能多次或没有）
"update sandbox status success"                     ← SandboxPaused=True/PauseSucceed（浅休眠成功）
"pod is released, and delete it"                    ← 底层实例释放，Reason→DeletePod
"Delete pod and reserve instance success"           ← 删除 Pod 保留实例
"update sandbox status success"                     ← phase=Paused, SandboxPaused=True/DeletePod
```

虚拟化快捷路径: 底层在 SetPause 阶段直接上报 PauseReleased，跳过 PauseSucceed:
```
"patch pod paused annotations success"
"update sandbox status success"                     ← SandboxPaused=False/SetPause
"sandbox is pausing"                                ← 可能有或没有
"pod is released during SetPause, skip PauseSucceed and delete it directly"
"Delete pod and reserve instance success"
"update sandbox status success"                     ← SandboxPaused=True/DeletePod
```

## 四、唤醒流程 (Paused → Resuming → Running)

前置: `calculateStatus()` 检测 `SandboxPaused condition Status=True && !box.Spec.Paused` → phase=Resuming

路径判断（按代码顺序）:
1. Pod 正在删除中 → 等待
2. `pod == nil` → 深休眠路径 A
3. Pod 带 `recreating` annotation → 深休眠后续步骤（resumeAcsPod）
4. Pod 带 pause annotation → 浅休眠路径 B
5. Pod 无上述 annotations → 等待 Ready + Resumed + post-resume 初始化

### 路径 A: 深休眠唤醒
ACS 机制: 创建 Pod 带 `recreating` annotation（VK 跳过）→ patch `ContainersPaused=True` + 移除 recreating → VK 调用 PLM resume

```
"create pod success"                                ← 重新创建 Pod
"resume and patch pod success with hibernate"       ← 触发 VK resume
"update sandbox status success"                     ← phase=Running, Ready=True, SandboxResumed=True, RuntimeInitialized=True
```

### 路径 B: 浅休眠唤醒
```
"remove pod paused annotations success"             ← 移除 pause annotation
"update sandbox status success"                     ← phase=Running, Ready=True, SandboxResumed=True, RuntimeInitialized=True
```

### Resume stage mismatch（正常分支，非异常）
```
"sandbox resume stage mismatch, and delete pod to resume again"
"Delete pod and reserve instance success"
"create pod success"                                ← 重新走深休眠唤醒流程
```

## 五、删除流程 (Terminating)

```
"delete pod success"                                ← 删除 Pod
"remove sandbox finalizer success"                  ← 移除 Finalizer，Sandbox 删除完成
```

## 六、异常判断标准

核心原则: 以时间为判断标准，超过阈值即异常。

| 链路 | 正常耗时 | 阈值 | 起止事件 |
|------|---------|------|---------|
| 创建 | ~17s | >60s | `"create pod success"` → status (phase=Running, Ready=True) |
| 休眠 | <1min | >60s | `"patch pod paused annotations success"` → status (SandboxPaused=True) |
| 唤醒 | ~15s | >60s | `"create pod success"`/`"remove pod paused annotations success"` → status (phase=Running, Ready=True) |
| 删除 | <30s | >60s | `"delete pod success"` → `"remove sandbox finalizer success"` |

常见卡点:
- 创建: Pod 未进入 Running、create pod failed、CA 证书失败
- 休眠: 持续 `"sandbox is pausing"`（底层未上报 ContainersPaused）
- 唤醒: Pod 未 Ready、post-resume initialization failed
- 删除: VK 未处理底层实例删除、Finalizer 更新失败
