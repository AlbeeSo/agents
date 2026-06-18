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
"Sandbox phase started"        phase="Pending"     ← 创建起点（sandbox_controller.go:274）
"create pod success"           sandbox="ns/name"   ← Pod 创建成功
"update sandbox status success" sandbox="ns/name"  ← phase=Running, Ready.Status=True（创建完成）
```

创建完成标志: `phase=Running` 且 `Ready.Status=True`（syncSandboxStatusFromPod 从 Pod Ready 同步）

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
"Sandbox phase started"        phase="Paused"       ← 休眠起点（sandbox_controller.go:274）
"sandbox pause time reached"                        ← PauseTime 到期触发（可能没有）
"patch pod paused annotations success"              ← 请求底层休眠
"update sandbox status success"                     ← phase=Paused, SandboxPaused=False/SetPause
"sandbox is pausing"                                ← 等待 ContainersPaused（可能多次或没有）
"update sandbox status success"                     ← SandboxPaused.Status=True（浅休眠成功）
"pod is released, and delete it"                    ← 底层实例释放，Reason→DeletePod
"Delete pod and reserve instance success"           ← 删除 Pod 保留实例
"update sandbox status success"                     ← phase=Paused, SandboxPaused=True/DeletePod
```

休眠完成标志: `phase=Paused` 且 `SandboxPaused.Status=True`（Reason 不作为判断依据）

虚拟化快捷路径: 底层在 SetPause 阶段直接上报 PauseReleased，跳过 PauseSucceed:
```
"Sandbox phase started"        phase="Paused"       ← 休眠起点
"patch pod paused annotations success"
"update sandbox status success"                     ← SandboxPaused=False/SetPause
"sandbox is pausing"                                ← 可能有或没有
"pod is released during SetPause, skip PauseSucceed and delete it directly"
"Delete pod and reserve instance success"
"update sandbox status success"                     ← SandboxPaused.Status=True
```

## 四、唤醒流程 (Paused → Resuming → Running)

前置: `calculateStatus()` 检测 `SandboxPaused.Status=True && !box.Spec.Paused` → phase=Resuming

路径判断（按代码顺序）:
1. Pod 正在删除中 → 等待
2. `pod == nil` → 深休眠路径 A
3. Pod 带 `recreating` annotation → 深休眠后续步骤（resumeAcsPod）
4. Pod 带 pause annotation → 浅休眠路径 B
5. Pod 无上述 annotations → 等待 Ready + Resumed + post-resume 初始化

### 路径 A: 深休眠唤醒
ACS 机制: 创建 Pod 带 `recreating` annotation（VK 跳过）→ patch `ContainersPaused=True` + 移除 recreating → VK 调用 PLM resume

```
"Sandbox phase started"        phase="Resuming"     ← 唤醒起点（sandbox_controller.go:274）
"create pod success"                                ← 重新创建 Pod
"resume and patch pod success with hibernate"       ← 触发 VK resume
... post-resume 初始化（见下方）...
"update sandbox status success"                     ← phase=Running, Ready.Status=True, SandboxResumed.Status=True
```

### 路径 B: 浅休眠唤醒
```
"Sandbox phase started"        phase="Resuming"     ← 唤醒起点（sandbox_controller.go:274）
"remove pod paused annotations success"             ← 移除 pause annotation
... post-resume 初始化（见下方）...
"update sandbox status success"                     ← phase=Running, Ready.Status=True, SandboxResumed.Status=True
```

唤醒完成标志: `phase=Running` 且 `Ready.Status=True` 且 `SandboxResumed.Status=True`（Reason 不作为判断依据）

### Post-resume 初始化
唤醒后 Pod Ready 之后，在 phase 切回 Running 之前，会依次执行 runtime 重新初始化和 CSI 动态挂载:

```
"start to decode init runtime request..."           ← 解码初始化请求
"will re-init runtime after resume"                 ← 决定重新初始化 runtime
"sending request to runtime"                        ← HTTP POST http://<podIP>:49983/init (skipRefresh:true)
"re-init completed after resume"                    ← runtime 初始化完成
"will re-mount csi storage after resume or upgrade" ← 决定重新挂载 CSI，count=挂载点数量
"generate csi mount options config for sandbox"     ← 生成挂载配置（每个挂载点一次）
"execute csi mount command"                         ← 执行挂载（每个挂载点一次，~40-100ms）
"CSI mount completed successfully"                  ← 单个挂载完成
"ReCSIMount completed after resume or upgrade"      ← 全部 CSI 挂载完成，输出总 costTime
"Sandbox phase finished" phase="Resuming"           ← 唤醒阶段结束（sandbox_controller.go:300）
"Post-resume initialization completed successfully" ← event: PostResumeInitSucceeded
```

CSI 挂载使用 `nasplugin.csi.alibabacloud.com` 驱动，每个挂载点独立执行。挂载点数量取决于 Sandbox 的 CSI volume 配置。

### Resume stage mismatch（正常分支，非异常）
```
"sandbox resume stage mismatch, and delete pod to resume again"
"Delete pod and reserve instance success"
"create pod success"                                ← 重新走深休眠唤醒流程
```

## 五、删除流程 (Terminating)

```
"Sandbox Delete started"                            ← 删除起点（sandbox_controller.go:215）
"delete pod success"                                ← 删除 Pod
"remove sandbox finalizer success"                  ← 移除 Finalizer
"Sandbox Delete finished"                           ← 删除完成（sandbox_controller.go:219）
```

## 六、异常判断标准

核心原则: 以时间为判断标准，超过阈值即异常。

| 链路 | 正常耗时 | 阈值 | 起止事件 |
|------|---------|------|---------|
| 创建 | ~17s | >30s | `"Sandbox phase started" phase=Pending` → status (phase=Running, Ready.Status=True) |
| 休眠 | ~4s | >10s | `"Sandbox phase started" phase=Paused` → status (phase=Paused, SandboxPaused.Status=True) |
| 唤醒 | ~15s | >30s | `"Sandbox phase started" phase=Resuming` → status (phase=Running, Ready.Status=True, SandboxResumed.Status=True) |
| 删除 | <10s | >30s | `"Sandbox Delete started"` → `"Sandbox Delete finished"` |

常见卡点:
- 创建: Pod 未进入 Running、create pod failed、CA 证书失败
- 休眠: 持续 `"sandbox is pausing"`（底层未上报 ContainersPaused）
- 唤醒: Pod 未 Ready、post-resume initialization failed
- 删除: VK 未处理底层实例删除、Finalizer 更新失败
