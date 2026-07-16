---
name: acs-sandbox-lifecycle
description: Sandbox Pod 完整生命周期状态机、日志清单与异常判断标准（ACS 链路），含 Claim 认领和 InplaceUpdate 原地更新流程；
---

# Sandbox Pod 生命周期与日志参考（ACS 链路）

> 基于 `pkg/controller/sandbox/` 源码整理，仅覆盖 ACS 控制器链路（`acsControl`）。

## 一、Phase 状态机

```
Pending ──► Running ──► Paused ──► Resuming ──► Running
                │         │
                ├──► Claimed (Running + InplaceUpdate)
                ├──► Upgrading ──► Running
                ├──► Failed
                └──► Succeeded
任意阶段 + DeletionTimestamp ──► Terminating ──► (deleted)
```

Claim 不改变 Phase（保持 Running），但通过 InplaceUpdate condition 跟踪原地更新状态。
Upgrading 仅在 `UpgradePolicy=Recreate` 时触发；Claim 和 SandboxUpdateOps 走 InplaceUpdate 路径，不进入 Upgrading phase。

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

真实日志示例（集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox code-interpreter-inject-test-48sjn，由 SandboxSet 创建）:
```
--- 控制器日志 ---
12:17:45  INFO  Began to process Sandbox for reconcile
12:17:45  INFO  patch sandbox hash annotations and finalizer success
12:17:45  INFO  Sandbox phase started         phase=Pending  previousPhase=""
12:17:45  INFO  Create pod success            pod=default/code-interpreter-inject-test-48sjn
12:17:45  INFO  update sandbox status success  phase=Pending  podInfo={}  updateRevision=w9wb472b4
... (等待 Pod Ready，~38s)
12:18:23  INFO  update sandbox status success  phase=Running  Ready=True/PodReady
12:18:23  INFO  update sandbox status success  phase=Running  Ready=True/PodReady  InplaceUpdate=True/Succeeded

--- 审计日志 ---
12:17:45  PATCH   sandboxes/code-interpreter-inject-test-48sjn          by system:sandbox-controller-manager  ← SandboxSet controller 创建
12:17:45  PATCH   sandboxes/.../status                                    by system:sandbox-controller-manager  ← phase=Pending
12:17:46  PATCH   pods/.../status                                          by kubernetes-admin (virtual-kubelet)   ← Pod 调度
12:18:04  UPDATE  pods/.../status                                          by kubernetes-admin (virtual-kubelet)   ← Pod binding
12:18:04  CREATE  pods/.../binding                                         by kubernetes-admin (virtual-kubelet)
12:18:04  PATCH   pods/.../status                                          by kubernetes-admin (virtual-kubelet)   ← Pod Running
12:18:05  GET     pods/...                                                  by eci-agent                            ← ECI agent 获取 Pod
12:18:05  PATCH   pods/.../status                                          by eci-agent                            ← Pod Ready
12:18:23  PATCH   sandboxes/.../status                                    by system:sandbox-controller-manager  ← phase=Running, Ready=True
12:18:23  PATCH   sandboxes/.../status                                    by system:sandbox-controller-manager  ← InplaceUpdate=True/Succeeded

--- Pod 信息 ---
instance-id: acs-bp10098816repyyk0s5u  podUID: 41fbfb14-68d4-44b0-b769-67fc07f967b4  podIP: 10.0.12.7
node: virtual-kubelet-cn-hangzhou-h  spec: 1-1Gi (1 CPU, 1Gi Memory)
```

注意:
- 创建总耗时 ~38s（12:17:45→12:18:23），其中 Pod 调度+启动 ~38s
- Pod 操作的审计日志 `user=kubernetes-admin`（virtual-kubelet），`userAgent=virtual-kubelet/v2.18.0-rc.0`
- Pod Ready 后由 `eci-agent` 上报状态（`userAgent=eci-agent`），controller 检测到后更新 Sandbox phase=Running
- 创建后立即设置 `InplaceUpdate=True/Succeeded`（无实际更新，仅初始化 condition）

## 三、休眠流程 (Running → Paused)

触发方式:
1. PauseTime 到期: 日志 `"sandbox pause time reached"`
2. 客户主动设置 `spec.Paused=true`: 审计日志可见 `patch sandboxes/...` by 用户/kubectl
3. ShutdownTime 到期: 日志 `"sandbox shutdown time reached"`（直接删除，不走 pause）

> 注: 方式 2 的审计日志特征——`verb=patch`，`user.username` 为实际操作者（如 kubectl 用户），`requestURI` 不含 `/status` 子资源。若 `spec.paused` 字段名写错（如写成 `spec.pause`），APIServer 返回 422 Invalid。

Paused Condition Reason 状态机（开启 `SandboxPauseCheckpointGate` 特性门控时）:
```
                        ┌──► CheckpointCreating(False) ──► CheckpointSucceeded(False) ──┐
                        │       (创建 Checkpoint CR)           (checkpoint 完成)          │
Pausing(False) ─────────┤                                                                  ▼
                        │                                                              SetPause(False)
                        └──► (gate 关闭，跳过 checkpoint) ─────────────────────────────────►
                                                                         │
                                                                         ▼
                                                      PauseSucceed(True) ──► DeletePod(True)
                                                              │
                                                              └──► (pod released during SetPause) ──► DeletePod(True)
```

> 特性门控 `SandboxPauseCheckpointGate` 关闭时，跳过 CheckpointCreating/CheckpointSucceeded 阶段，直接进入 SetPause。

关键判断:
- **SandboxPaused=True** 在 `PauseSucceed` 时就已设置（Pod `ContainersPaused=True`），早于 pod released / pod 删除
- 底层释放判断: Pod condition `ContainersPaused` 的 `Reason=PauseReleased`，或 Pod phase=Failed 且 Reason 为空
- **Checkpoint 阶段**: 开启特性门控时，pause 会先创建 Checkpoint CR（pod-info 快照），等待 CheckpointSucceeded 后才进入 SetPause。Checkpoint 失败会阻塞 pause 流程（Reason=CheckpointFailed）

关键日志序列（正常，含 Checkpoint）:
```
"Sandbox phase started"        phase="Paused"       ← 休眠起点（sandbox_controller.go:274）
"sandbox pause time reached"                        ← PauseTime 到期触发（可能没有）
"Created checkpoint CR"                              ← 创建 Checkpoint CR（checkpoint.go:199）
"pod-info checkpoint succeeded"                       ← Checkpoint controller 处理完成
"Waiting for checkpoint to complete"                  ← 等待 Checkpoint 完成（可能多次）
"update sandbox status success"                       ← SandboxPaused=False/CheckpointCreating
"patch pod paused annotations success"  at="SetPause" ← 请求底层休眠
"update sandbox status success"                       ← SandboxPaused=False/SetPause
"sandbox is pausing"                                  ← 等待 ContainersPaused（可能多次或没有）
"update sandbox status success"                       ← SandboxPaused.Status=True/PauseSucceed（浅休眠成功）
"pod is released, and delete it"                      ← 底层实例释放，Reason→DeletePod
"patch pod reserved annotations success"              ← 保留实例信息
"Delete pod and reserve instance success"             ← 删除 Pod 保留实例
"update sandbox status success"                       ← phase=Paused, SandboxPaused=True/DeletePod
```

关键日志序列（正常，特性门控关闭，无 Checkpoint）:
```
"Sandbox phase started"        phase="Paused"       ← 休眠起点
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

真实日志示例（集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox code-interpreter-inject-test-48sjn，含 Checkpoint 的完整深休眠流程）:
```
--- 审计日志（触发休眠） ---
14:49:22  PATCH  sandboxes/code-interpreter-inject-test-48sjn  by 1410427316774708-1777390814 (kubectl)  ← 失败: unknown field "spec.pause" (422)
14:49:46  PATCH  sandboxes/code-interpreter-inject-test-48sjn  by 1410427316774708-1777390814 (kubectl)  ← 成功: spec.paused=true

--- 控制器日志 ---
14:49:46  INFO  Sandbox phase started            phase=Paused  previousPhase=Running
14:49:46  INFO  Created checkpoint CR            checkpoint=code-interpreter-inject-test-48sjn-5z7qtkbc
14:49:46  INFO  pod-info checkpoint succeeded    checkpoint=code-interpreter-inject-test-48sjn-5z7qtkbc
14:49:46  INFO  update sandbox status success    SandboxPaused=False/CheckpointCreating
14:49:46  INFO  Waiting for checkpoint to complete  checkpoint=...-5z7qtkbc  phase=""
14:49:46  INFO  update sandbox status success    SandboxPaused=False/CheckpointCreating (waiting)
14:49:46  INFO  patch pod paused annotations success  at=SetPause
14:49:46  INFO  update sandbox status success    SandboxPaused=False/SetPause
14:49:46  INFO  sandbox is pausing               ← 等待 ContainersPaused（4 次 reconcile）
14:49:49  INFO  update sandbox status success    SandboxPaused=True/PauseSucceed  ← 浅休眠成功（~3s）
... (72s 等待底层释放实例)
14:52:02  INFO  pod is released, and delete it
14:52:02  INFO  update sandbox status success    SandboxPaused=True/DeletePod
14:52:02  INFO  patch pod reserved annotations success
14:52:02  INFO  Delete pod and reserve instance success  ← 深休眠完成

--- 审计日志（休眠期间 Sandbox CR 操作） ---
14:49:46  CREATE  checkpoints/code-interpreter-inject-test-48sjn-5z7qtkbc  by system:sandbox-controller-manager
14:49:46  CREATE  sandboxes/.../status  by system:sandbox-controller-manager  ← status 更新 (CheckpointCreating)
14:49:46  PATCH   sandboxes/.../status  by system:sandbox-controller-manager  ← status 更新 (SetPause)
14:49:49  PATCH   sandboxes/.../status  by system:sandbox-controller-manager  ← status 更新 (PauseSucceed)
14:52:02  PATCH   sandboxes/.../status  by system:sandbox-controller-manager  ← status 更新 (DeletePod)
```

注意:
- Checkpoint 创建和完成非常快（同一秒内），实际等待时间取决于底层快照速度
- 浅休眠（PauseSucceed）耗时 ~3s（14:49:46→14:49:49），深休眠（DeletePod）总耗时 ~2m16s（14:49:46→14:52:02），其中 ~72s 为等待底层释放实例
- kubectl 触发 pause 需要使用 `spec.paused` 字段（非 `spec.pause`），否则 422
- 审计日志中 Checkpoint CR 的 `verb=create`，`user=system:sandbox-controller-manager`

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
"create pod success"                                ← 重新创建 Pod（带 recreating annotation）
"resume and patch pod success with hibernate"       ← 触发 VK resume
"update sandbox status success"                     ← phase=Resuming, SandboxResumed=False/CreatePod
"pod not resumed yet, waiting"                      ← 等待 ContainersResumed=True（可能多次）
"Deleted checkpoint after successful resume"         ← 清理 Checkpoint CR（checkpoint.go:164）
"Sandbox phase finished" phase="Resuming"           ← 唤醒阶段结束（sandbox_controller.go:300）
"update sandbox status success"                     ← phase=Running, Ready=True, SandboxResumed=True/ResumePod
... post-resume 初始化（见下方）...
"update sandbox status success"                     ← RuntimeInitialized=True/Succeeded
```

> 注: 深休眠唤醒会创建新 Pod，Pod IP 和 UID 会变化。Checkpont CR 在 Pod Running 后被清理。

### 路径 B: 浅休眠唤醒
```
"Sandbox phase started"        phase="Resuming"     ← 唤醒起点（sandbox_controller.go:274）
"remove pod paused annotations success"             ← 移除 pause annotation
... post-resume 初始化（见下方）...
"update sandbox status success"                     ← phase=Running, Ready.Status=True, SandboxResumed.Status=True
```

唤醒完成标志: `phase=Running` 且 `Ready.Status=True` 且 `SandboxResumed.Status=True`（Reason 不作为判断依据）

### Post-resume 初始化
唤醒后 Pod Ready 之后，phase 先切回 Running（RuntimeInitialized=False/Pending），然后依次执行 runtime 重新初始化和 CSI 动态挂载:

```
"Sandbox phase finished" phase="Resuming"           ← 唤醒阶段结束，phase 切回 Running（sandbox_controller.go:300）
"update sandbox status success"                     ← phase=Running, Ready=True, SandboxResumed=True, RuntimeInitialized=False/Pending
"start to decode init runtime request..."           ← 解码初始化请求
"will re-init runtime after resume"                 ← 决定重新初始化 runtime
"sending request to runtime"                        ← HTTP POST http://<podIP>:49983/init (skipRefresh:true)
"re-init completed after resume"                    ← runtime 初始化完成
"will re-mount csi storage after resume or upgrade" ← 决定重新挂载 CSI，count=挂载点数量
"generate csi mount options config for sandbox"     ← 生成挂载配置（每个挂载点一次）
"execute csi mount command"                         ← 执行挂载（每个挂载点一次，~1-4s，NAS 冷挂载更慢）
"CSI mount completed successfully"                  ← 单个挂载完成
"ReCSIMount completed after resume or upgrade"      ← 全部 CSI 挂载完成，输出总 costTime
"Initialization completed successfully"             ← event: RuntimeInitialized
"update sandbox status success"                     ← RuntimeInitialized=True/Succeeded
```

> 注: "Sandbox phase finished" 发生在 post-resume 初始化之前，phase 先切回 Running（RuntimeInitialized=False/Pending），然后执行 runtime re-init + CSI mount，最后更新 RuntimeInitialized=True/Succeeded。

CSI 挂载使用 `nasplugin.csi.alibabacloud.com` 驱动，每个挂载点独立执行。挂载点数量取决于 Sandbox 的 CSI volume 配置。

### Resume stage mismatch（正常分支，非异常）
```
"sandbox resume stage mismatch, and delete pod to resume again"
"Delete pod and reserve instance success"
"create pod success"                                ← 重新走深休眠唤醒流程
```

### 唤醒失败/超时（VK 无法 resume 容器）

当 VK 调用 PLM resume 接口失败时，Pod condition `ContainersResumed` 会保持 `False` 并携带错误 Reason（`UnknownError`/`IncorrectStatus`），控制器在 [acs_control.go:408-413](../../../pkg/controller/sandbox/core/acs_control.go#L408-L413) 检测到 `ContainersResumed=False` 后仅记录日志并返回 nil，**没有超时或重试机制**，会无限等待直到 Pod 状态变化。

关键特征:
- `ContainersResumed=False(UnknownError)` — VK 调用 PLM resume 接口遇到未知错误
- `ContainersResumed=False(IncorrectStatus)` — 底层实例状态与 VK 预期的 resume 前置状态不匹配
- 控制器日志反复出现 `"pod not resumed yet, waiting"`
- 诊断脚本将此类轮次标记为 `incomplete`（无 `"Sandbox phase finished"` 事件）
- Pod 可能回退到 Pending（底层实例异常重启）或进入 Succeeded/Failed（容器退出）

> 注: `UnknownError` 和 `IncorrectStatus` 是 VK 上报到 Pod condition 的 Reason，不是控制器侧定义的。控制器仅检查 `ContainersResumed.Status==True` 与否。

真实日志示例（集群 cf10dd003f35a4193ab0010a02b903e89，sandbox code-interpreter-zzxqh，深休眠唤醒失败 — VK 无法 resume 容器，Round 17）:
```
--- 诊断脚本输出（sandbox-diagnose Round 17，10m44s incomplete） ---
14:36:14  +0s    Sandbox phase started — phase=Resuming
14:36:14  +0s    sandbox-ctrl: Pod created (Pending)                           ← 深休眠，重建 Pod
14:36:15  +0s    create pod success
14:36:15  +0s    resume and patch pod success with hibernate                   ← 触发 VK resume
14:36:16  +1s    vk: Pending, ContainersResumed=False(UnknownError)            ← VK 立即报错
14:36:17  +2s    vk: Pending, ContainersResumed=False(IncorrectStatus)         ← 错误原因变更
14:36:30  +15s   vk: Pending, init:Waiting(PodInitializing), agent:Waiting(PodInitializing)
14:36:34  +19s   vk: Running, Ready=True, ContainersResumed=False(IncorrectStatus)  ← Pod Ready 但 resume 未确认
14:36:34  +19s   pod not resumed yet, waiting — ContainersResumed=False(IncorrectStatus)
14:38:00  +105s  vk: Running, ContainersResumed=False(UnknownError), Ready=True     ← 错误原因变回 UnknownError
14:38:00  +105s  pod not resumed yet, waiting
14:42:17  +362s  vk: Pending, ContainersResumed=False(UnknownError)                 ← Pod 回退到 Pending（异常重启）
14:42:20  +365s  vk: Running, ContainersResumed=False(UnknownError), Ready=True
14:46:58  +643s  vk: Succeeded, ContainersResumed=False(UnknownError)               ← Pod 退出（PodCompleted），异常终态
```

注意:
- VK 在 resume 触发后 1s 即报错 `ContainersResumed=False(UnknownError)`，说明底层实例状态异常
- `ContainersResumed` 条件始终为 `False`，从未变为 `True`，控制器无限等待
- Pod 在 +19s 达到 Running + Ready=True，但 VK 未确认容器恢复（`ContainersResumed` 仍为 False）
- +362s（6min）Pod 回退到 Pending，说明底层实例异常重启
- +643s（10m44s）Pod 进入 Succeeded 阶段（容器退出），对于沙箱是异常终态
- 该 sandbox 全天 17 轮生命周期中，3 轮 incomplete 唤醒（Round 6/10/17）+ 4 轮 SLOW 唤醒，VK 状态持续不稳定
- Round 6/10 的 incomplete 是因为 Pod 被 kubectl 外部创建导致控制器延迟响应，后续轮次快速恢复；Round 17 是真正的 VK resume 失败，不可恢复

真实日志示例（集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox code-interpreter-inject-test-48sjn，深休眠唤醒 + Post-resume 初始化）:
```
--- 控制器日志 ---
14:53:22  INFO  Sandbox phase started            phase=Resuming  previousPhase=Paused
14:53:22  INFO  Create pod success               pod=default/code-interpreter-inject-test-48sjn  ← 重建 Pod（带 recreating annotation）
14:53:22  INFO  resume and patch pod success with hibernate
14:53:22  INFO  update sandbox status success    phase=Resuming  SandboxResumed=False/CreatePod
                                             podInfo: podIP=10.0.12.7  podUID=41fbfb14-68d4-44b0-b769-67fc07f967b4  ← 旧 Pod 信息
                                             annotations: ops.alibabacloud.com/recreating=true
                                                          ops.alibabacloud.com/source-pod-uid=41fbfb14-68d4-44b0-b769-67fc07f967b4
... (等待 VK 处理 Pod resume，~22s，多次 reconcile)
14:53:44  INFO  pod not resumed yet, waiting     ContainersResumed=False(Resuming)
14:53:44  INFO  Deleted checkpoint after successful resume  checkpoint=code-interpreter-inject-test-48sjn-5z7qtkbc
14:53:44  INFO  Sandbox phase finished           phase=Resuming  nextPhase=Running
14:53:44  INFO  update sandbox status success    phase=Running  Ready=True/PodReady  SandboxResumed=True/ResumePod
                                             RuntimeInitialized=False/Pending
                                             podInfo: podIP=10.0.12.14  podUID=b085a4a6-9621-4b21-82fb-6d08f5d8febb  ← 新 Pod（IP/UID 已变更）

--- Post-resume 初始化 ---
14:53:44  INFO  start to decode init runtime request...
14:53:44  INFO  will re-init runtime after resume
14:53:44  INFO  sending request to runtime       url=http://10.0.12.14:49983/init  skipRefresh:true  retries=0
14:53:44  INFO  re-init completed after resume                                           ← ~13ms
14:53:44  INFO  will re-mount csi storage after resume or upgrade  count=1
14:53:44  INFO  generate csi mount options config for sandbox  mountCost=53.187µs
14:53:48  INFO  execute csi mount command        driverName=nasplugin.csi.alibabacloud.com  mountCost=3.356s
14:53:48  INFO  CSI mount completed successfully  duration=3.356s
14:53:48  INFO  ReCSIMount completed after resume or upgrade  costTime=3.356s
14:53:48  EVENT Initialization completed successfully  reason=RuntimeInitialized
14:53:48  INFO  update sandbox status success    RuntimeInitialized=True/Succeeded
```

注意:
- 唤醒总耗时 ~26s（14:53:22→14:53:48），其中 VK resume 等待 ~22s，post-resume 初始化 ~4s
- 深休眠唤醒创建新 Pod，Pod IP 从 10.0.12.7 变为 10.0.12.14，UID 从 41fbfb14... 变为 b085a4a6...
- 旧 Pod 的 annotations 中 `ops.alibabacloud.com/recreating=true` 和 `ops.alibabacloud.com/source-pod-uid` 标识了重建关系
- Checkpoint CR 在 Pod resume 成功后清理（14:53:44，与 phase finished 同一秒）
- Post-resume 初始化分为两步: runtime re-init（~13ms，可忽略）+ CSI mount（~3.4s，耗时主体）
- CSI mount 使用 `nasplugin.csi.alibabacloud.com` 驱动，与 claim 阶段的 CSI 挂载相同的 NAS 挂载点
- RuntimeInitialized 在 phase=Running 之后才完成，Sandbox 先进入 Running 再完成 post-resume 初始化
- 对比 claim 阶段的 CSI 挂载（1.33s）: resume 阶段 CSI 挂载更慢（3.36s），可能因 NAS 冷挂载

## 五、删除流程 (Terminating)

```
"Sandbox Delete started"                            ← 删除起点（sandbox_controller.go:215）
"delete pod success"                                ← 删除 Pod
"remove sandbox finalizer success"                  ← 移除 Finalizer
"Sandbox Delete finished"                           ← 删除完成（sandbox_controller.go:219）
```

真实日志示例（集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox code-interpreter-inject-test-48sjn）:
```
--- 控制器日志 ---
14:54:03  INFO  Sandbox Delete started       previousPhase=Running
14:54:03  INFO  delete pod success           sandbox=default/code-interpreter-inject-test-48sjn
14:54:03  INFO  Sandbox Delete finished      sandbox=default/code-interpreter-inject-test-48sjn

--- 审计日志 ---
14:54:03  DELETE  sandboxes/code-interpreter-inject-test-48sjn  by 1410427316774708-1777390814 (kubectl)  ← 用户 kubectl delete
14:54:03  DELETE  pods/code-interpreter-inject-test-48sjn       by system:sandbox-controller-manager       ← controller 删除 Pod
```

注意:
- Controller 侧删除处理 <30ms（14:54:03.942→14:54:03.971），但总删除耗时 ~17s（sandbox-diagnose 测量）
- 17s 包含 VK 异步处理 Pod 删除的时间: controller 调用 delete pod → VK 释放底层实例 → Pod phase=Failed → Pod 被删除 → controller 检测到 Pod 消失 → remove sandbox finalizer
- Controller 在 Delete finished 后会多次 reconcile，每次检测 Pod 是否已消失，Pod 消失后才移除 Finalizer
- 审计日志中 Sandbox CR 的 `verb=delete`，`user` 为实际操作者（kubectl 用户）
- Controller 响应删除事件后，先删除 Pod 再移除 Finalizer

## 六、认领流程 (Claim)

认领有两条入口路径，最终都通过乐观锁 Update 写入 Sandbox CR 完成认领:

| 触发方式 | 入口 | 组件 | 日志来源 |
|---------|------|------|---------|
| **方式一: SandboxClaim CR** | K8s API 创建 SandboxClaim CR | agent-sandbox-controller | `agent-sandbox-controller` 日志 |
| **方式二: E2B Create API** | `POST /sandboxes`（templateID 匹配 SandboxSet） | sandbox-manager | `sandbox-manager` 日志 |

方式一流程: SandboxClaim CR 创建 → claim controller reconcile → 从 SandboxSet 池中选取空闲 Sandbox。

方式二流程: E2B `POST /sandboxes` 请求 → `CreateSandbox` handler → `HasTemplate` 判断 templateID 对应 SandboxSet → `createSandboxWithClaim` → `manager.ClaimSandbox` → `infra.ClaimSandbox` → 从池中选取空闲 Sandbox。

> 注: E2B Create API 还支持 Clone 路径——当 templateID 匹配 Checkpoint 时走 `createSandboxWithClone`，从快照创建新 Sandbox，不属于认领流程。

### 可观测性差异

两条路径共享同一底层 `TryClaimSandbox`（`pkg/sandbox-manager/infra/sandboxcr/claim.go`），但调用方不同导致日志归属不同组件:

| 日志阶段 | 方式一 (SandboxClaim CR) | 方式二 (E2B Create API) |
|---------|------------------------|----------------------|
| Claim 过程（picked/locking/locked） | agent-sandbox-controller 日志 | sandbox-manager 日志（**用户侧，平台不可见**） |
| Controller 反应（metadata-only/InplaceUpdate） | agent-sandbox-controller 日志 | agent-sandbox-controller 日志 |

方式二的 claim 过程日志（`sandbox picked`、`locking existing sandbox via update`、`sandbox locked`、`Successfully claimed sandbox`）在 sandbox-manager 中，sandbox-manager 部署在用户侧，平台侧无法获取。

方式二平台侧可观测的内容:
1. **K8s 审计日志**: Sandbox CR 被 sandbox-manager service account Update（labels 变更、ownerReference 移除）
2. **agent-sandbox-controller 日志**: Sandbox CR 变更触发 reconcile，可见 `metadata-only change detected` 或 InplaceUpdate 流程日志，以及 `update sandbox status success`
3. **Sandbox CR 状态**: `labels[sandbox-claimed]=true`、`ownerReferences` 为空、`annotations[claim-timestamp]` 已设置

### 通过审计日志确定认领入口

两条路径都通过 K8s API Update Sandbox CR 完成认领，审计日志一致记录了操作者。通过以下方式确定唯一入口:

| 判断依据 | 方式一 (SandboxClaim CR) | 方式二 (E2B Create API) |
|---------|------------------------|----------------------|
| SandboxClaim CR 是否存在 | 存在 | 不存在 |
| `labels[agents.kruise.io/claim-name]` | 有值（= claim.Name） | 无此 label |
| `annotations[agents.kruise.io/owner]` | claim.UID | API key user ID |
| 审计日志 `user.username` | agent-sandbox-controller SA | sandbox-manager SA |

排查步骤:
1. 查看被认领 Sandbox 的 `labels[agents.kruise.io/claim-name]`，有值则为方式一
2. 无 `claim-name` label 时，查看审计日志中 Sandbox Update 操作的 `user.username`，确认是哪个组件
3. 确认集群中是否存在对应的 SandboxClaim CR

预热池 Sandbox 标签特征:
| Label | 值 | 说明 |
|-------|-----|------|
| `agents.kruise.io/sandbox-claimed` | `"false"` | 空闲未认领（认领后改为 `"true"`） |
| `agents.kruise.io/sandbox-pool` | `<sandboxset-name>` | 所属 SandboxSet 名称 |
| `agents.kruise.io/sandbox-template` | `<sandboxset-name>` | 使用的模板名称（同 SandboxSet 名称） |

Claim 不改变 Sandbox Phase（保持 Running），通过乐观锁 Update 写入 Sandbox CR 完成认领。认领后 controller 根据 spec 变更内容决定后续行为:

| 变更内容 | controller 行为 | 是否需要等待 |
|---------|----------------|-------------|
| 仅 labels/annotations | `isMetadataOnlyChange` 快速路径，直接 patch Pod metadata | 否 |
| image 和/或 resources | 完整 InplaceUpdate 流程（见第七章） | 是 |
| 无变更 | pod revision 已匹配，直接返回 | 否 |

### 场景 A: 无 InplaceUpdate（仅 labels/annotations）

方式一完整日志序列（agent-sandbox-controller）:
```
"sandbox picked"                                    ← 选中 sandbox（sandboxcr/claim.go）
"locking existing sandbox via update"               ← 通过 Update 锁定（lockType=update）
"sandbox locked"                                    ← 锁定成功，输出 cost
[可选] "starting to init runtime"                    ← 有 agent-runtime 时执行 InitRuntime
[可选] "sending request to runtime"  action=initRuntime  ← HTTP 调用 sandbox 内 /init 接口
[可选] "runtime inited"                              ← InitRuntime 完成，输出 cost
[可选] "starting to perform csi mount"               ← 有 DynamicVolumesMount 时执行 CSI 挂载
[可选] "execute csi mount command"                   ← 调用 sandbox-storage cli 执行挂载
[可选] "CSI mount completed successfully"            ← 单个挂载点完成
[可选] "csi mount completed"                         ← 所有挂载点完成，输出 cost
"Successfully claimed sandbox"                      ← Claim 完成（claimSandboxes 内）
"metadata-only change detected, patching pod metadata directly"  ← sandbox controller reconcile，直接 patch Pod metadata
"update sandbox status success"                     ← sandbox controller 更新 status
```

方式二平台侧可见日志序列（agent-sandbox-controller，claim 过程日志缺失）:
```
"metadata-only change detected, patching pod metadata directly"  ← sandbox controller 检测到 Sandbox CR 变更
"update sandbox status success"                     ← sandbox controller 更新 status
```

Claim 完成标志: Sandbox `labels[agents.kruise.io/sandbox-claimed]=true`

真实日志示例（方式一: SandboxClaim CR，集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox centos-bhhxt，无 InplaceUpdate/无动态挂载）:
```
13:19:27  INFO  Began to process SandboxClaim for reconcile     claim="default/centos-claim"
13:19:27  INFO  Initializing new SandboxClaim, starting claim process  generation=1 desiredReplicas=1
13:19:27  INFO  sandbox picked      sandbox=centos-bhhxt  lockType=update
13:19:27  INFO  locking existing sandbox via update   action=performLockSandbox  sandbox=centos-bhhxt
13:19:27  INFO  sandbox locked      sandbox=centos-bhhxt  cost=15.401356ms  type=update
13:19:27  INFO  Successfully claimed sandbox    sandbox=centos-bhhxt  totalCost=15.401356ms  pickAndLock=15.401356ms  initRuntime=0s
13:19:27  INFO  Claimed sandboxes successfully  count=1  attempted=1
13:19:27  EVENT Claimed 1 sandbox(es), total: 1/1  reason=SandboxClaimed
13:19:27  INFO  update sandboxclaim status success  phase=Claiming → Completed
```
ClaimMetrics: `{Retries: 0, Total: 15.401356ms, Wait: 565ns, PickAndLock: 15.401356ms, LockType: update, WaitReady: 0s, InitRuntime: 0s, CSIMount: 0s, SecurityToken: 0s}`

注意: 当 SandboxSet 未配置 agent-runtime 时，`SkipInitRuntime is false but no agent-runtime found` 为 ERROR 级日志，但不影响 claim 流程。

真实日志示例（方式一: SandboxClaim CR，集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox code-interpreter-inject-test-48sjn，无 InplaceUpdate/有 InitRuntime/有 CSI 动态挂载）:
```
14:44:47  INFO  sandbox picked                    sandbox=code-interpreter-inject-test-48sjn  lockType=update
14:44:47  INFO  locking existing sandbox via update   action=performLockSandbox
14:44:47  INFO  sandbox locked                    cost=9.35412ms  type=update
14:44:47  INFO  starting to init runtime          opts={accessToken:4a3fe5bc-...}
14:44:47  INFO  sending request to runtime        url=http://10.0.12.7:49983/init  action=initRuntime  retries=0
14:44:47  INFO  runtime inited                    cost=21.526001ms
14:44:47  INFO  starting to perform csi mount
14:44:48  INFO  execute csi mount command         driverName=nasplugin.csi.alibabacloud.com  mountCost=1.325577083s
14:44:48  INFO  CSI mount completed successfully   mountOptionConfig={driver, requestRaw(base64)}  duration=1.325606017s
14:44:48  INFO  csi mount completed               cost=1.325655549s
14:44:48  INFO  try claim sandbox result          ClaimMetrics{Total:1.35653567s, PickAndLock:9.35412ms, InitRuntime:21.526001ms, CSIMount:1.325655549s}
14:44:48  INFO  Successfully claimed sandbox      totalCost=1.35653567s  pickAndLock=9.35412ms  initRuntime=21.526001ms
```
ClaimMetrics: `{Retries: 0, Total: 1.35653567s, Wait: 903ns, PickAndLock: 9.35412ms, LockType: update, WaitReady: 0s, InitRuntime: 21.526001ms, CSIMount: 1.325655549s, SecurityToken: 0s}`

注意:
- Claim 流程完整经历 pick → lock → initRuntime → csiMount 四个阶段
- CSI 挂载（NAS）是耗时主体: 1.33s 占 totalCost 的 97.8%
- InitRuntime 通过 HTTP 调用 sandbox 内 agent-runtime 的 `/init` 接口，耗时 21.5ms
- 无 InplaceUpdate → 无 WaitReady 等待
- CSI driver 为 `nasplugin.csi.alibabacloud.com`，挂载点 `/data-nas`，使用 nolock,tcp,noresvport,vers=3 参数
- 对比场景 A 第一例（centos-bhhxt，无 CSI 挂载）: totalCost 15.4ms vs 1.36s，差异完全来自 CSI 挂载

审计日志视角（同一 claim 操作在 K8s APIServer 的记录）:
```
14:44:47  UPDATE  sandboxes/code-interpreter-inject-test-48sjn  rv=80177767  by system:sandbox-controller-manager  ← performLockSandbox
    level: Request
    requestURI: /apis/agents.kruise.io/v1alpha1/namespaces/default/sandboxes/code-interpreter-inject-test-48sjn
    userAgent: manager/v0.0.0 (linux/amd64) kubernetes/$Format
    objectRef.uid: 30a83307-3fab-43de-9642-f8c42477f800
14:44:47  GET     sandboxes/code-interpreter-inject-test-48sjn             by system:sandbox-controller-manager  ← reconcile 重新读取
```
- Claim 操作在审计日志中为 `verb=update`（非 patch），因为 `performLockSandbox` 使用 `client.Update`
- `user.username=system:sandbox-controller-manager` 确认方式一（SandboxClaim CR）路径
- `level=Request` 表示请求体可用（可查看修改的具体内容）
- Update 后紧跟一个 GET，是 sandbox controller reconcile 重新读取 Sandbox CR

### 场景 B: 有 InplaceUpdate（image/resources 变更）

方式一完整日志序列（agent-sandbox-controller）:
```
"sandbox picked"                                    ← 选中 sandbox
"locking existing sandbox via update"               ← 通过 Update 锁定
"sandbox locked"                                    ← 锁定成功
"should wait for sandbox ready"  inplaceUpdate=true ← 进入等待，直到 InplaceUpdate 完成
... InplaceUpdate 流程（见第七章）...
"sandbox is ready"                                  ← 等待完成
"Successfully claimed sandbox"                      ← Claim 完成
```

方式二平台侧可见日志序列（agent-sandbox-controller，claim 过程日志缺失）:
```
... InplaceUpdate 流程（见第七章，controller reconcile 触发）...
"update sandbox status success"                     ← sandbox controller 更新 status
```

Claim 侧等待逻辑: `checkSandboxReady` 检查 `InplaceUpdate.Reason != InplaceUpdating && state == Running && ip != ""`。若 InplaceUpdate 仍在进行中（Reason=InplaceUpdating），持续等待。

真实日志示例（方式一: SandboxClaim CR，集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox centos-9s6df，有 InplaceUpdate/image 变更/无 resize）:
```
14:35:56  INFO  sandbox picked                    sandbox=centos-9s6df  lockType=update
14:35:56  INFO  locking existing sandbox via update   action=performLockSandbox  sandbox=centos-9s6df
14:35:57  INFO  sandbox locked                    sandbox=centos-9s6df  cost=12.243548ms  type=update
14:35:57  INFO  should wait for sandbox ready     inplaceUpdate=true         ← 进入等待
14:35:57  INFO  inplace update pod success        revision=xcfx8cxf9         ← image-only 更新（hasResizeBody=false）
                                               patchBody: image→mirrors-ssl.aliyuncs.com/centos:8
                                                            pod-template-hash→xcfx8cxf9
                                                            inplace-update-state→{revision,oldImageID,updateImages:true}
14:35:57  INFO  update sandbox status success     InplaceUpdate=False/InplaceUpdating  Ready=False/InplaceUpdating
14:35:57  INFO  pod container image inplace update is not completed yet   ← 等待镜像拉取
14:36:07  INFO  sandbox is ready                  cost=10.092272579s        ← InplaceUpdate 完成
14:36:07  INFO  try claim sandbox result          ClaimMetrics{WaitReady: 10.092272579s}
14:36:07  INFO  Successfully claimed sandbox      totalCost=10.104516127s  pickAndLock=12.243548ms
14:36:07  INFO  update sandbox status success     InplaceUpdate=True/Succeeded  Ready=True/PodReady
```
ClaimMetrics: `{Retries: 0, Total: 10.104516127s, Wait: 569ns, PickAndLock: 12.243548ms, LockType: update, WaitReady: 10.092272579s, InitRuntime: 0s, CSIMount: 0s, SecurityToken: 0s}`

注意:
- 本次为 **image-only** 更新（`hasResizeBody: false`），未触发 resize 流程，仅 patch metadata + image
- WaitReady（~10s）占 totalCost 的 99.9%，pickAndLock 仅 12ms；WaitReady 耗时取决于镜像拉取速度
- `inplace-update-state` annotation 记录了旧 imageID，用于 controller 判断镜像是否拉取完成
- 对比场景 A（centos-bhhxt，无 InplaceUpdate）：totalCost=15.4ms vs 本次 10.1s，差异完全来自 WaitReady

真实日志示例（方式一: SandboxClaim CR，集群 c8b0d4de003f14e8cb4bda44ef637477f，sandbox centos-wq8fv，有 InplaceUpdate/labels+image 变更/无 resize，含审计日志视角）:
```
--- 控制器日志 ---
15:12:49  INFO  sandbox picked                    sandbox=centos-wq8fv  lockType=update  tryClaimId=8a1e2940
15:12:49  INFO  locking existing sandbox via update   action=performLockSandbox
15:12:49  INFO  sandbox locked                    cost=11.458404ms  type=update
15:12:49  INFO  should wait for sandbox ready     inplaceUpdate=true         ← 进入等待
15:12:49  INFO  inplace update pod success        revision=44vdc8fzv  hasResizeBody=false
                                              patchBody:
                                                labels: liheng=test, pod-template-hash=44vdc8fzv
                                                annotations: inplace-update-state={revision:44vdc8fzv, oldImageID:cc4c81e9..., updateImages:true}
                                                             image.alibabacloud.com/enable-image-cache=true
                                                             registry.alibabacloud.com/enable-image-cache=true
                                                spec.containers[0].image: mirrors-ssl.aliyuncs.com/centos:8  ← centos:7 → centos:8
15:12:49  INFO  update sandbox status success     InplaceUpdate=False/InplaceUpdating  Ready=False/InplaceUpdating
15:12:49  INFO  pod container image inplace update is not completed yet   ← 等待镜像拉取+容器重启
15:12:54  INFO  sandbox is ready                  cost=5.330474864s        ← InplaceUpdate 完成
15:12:54  INFO  try claim sandbox result          ClaimMetrics{Total:5.341s, PickAndLock:11.458ms, WaitReady:5.330s, InitRuntime:0s, CSIMount:0s}
15:12:54  INFO  Successfully claimed sandbox      totalCost=5.341933268s  pickAndLock=11.458404ms
15:12:54  INFO  update sandbox status success     InplaceUpdate=True/Succeeded  Ready=True/PodReady

--- 审计日志 ---
15:12:49  UPDATE  sandboxes/centos-wq8fv          by system:sandbox-controller-manager  ← performLockSandbox（client.Update）
             requestObject 关键字段:
               labels: agents.kruise.io/claim-name=centos, agents.kruise.io/sandbox-claimed=true, liheng=test
               annotations: agents.kruise.io/lock=1c3e9a29..., agents.kruise.io/owner=21837acf...（claim.UID）
                            agents.kruise.io/claim-timestamp=2026-07-08T15:12:49+08:00
                            agents.kruise.io/updated-metadata-in-claim={"labels":["liheng"]}
               spec.template.labels: liheng=test  ← 用户 labels 写入 pod template
               spec.template.spec.containers[0].image: centos:8  ← InplaceUpdate image
               ownerReferences: []  ← 移除 SandboxSet owner
15:12:49  PATCH   pods/centos-wq8fv               by system:sandbox-controller-manager  ← inplace update pod（StrategicMergePatch）
             requestObject:
               metadata.labels: liheng=test, pod-template-hash=44vdc8fzv
               metadata.annotations: inplace-update-state, enable-image-cache
               spec.containers[0].image: centos:8
15:12:49  PATCH   sandboxes/.../status            by system:sandbox-controller-manager  ← InplaceUpdate=False/InplaceUpdating
15:12:53  GET     sandboxes/centos-wq8fv          by 1410427316774708-1777390814 (kubectl)  ← 用户查看状态
15:12:54  GET     pods/centos-wq8fv               by eci-agent  ← 检查容器状态
15:12:54  PATCH   pods/.../status                 by eci-agent  ← 容器重启完成
             containerStatuses[0]:
               restartCount: 0 → 1
               lastState.terminated: exitCode=0, reason=Completed, startedAt=06:36:13, finishedAt=07:12:50  ← 旧容器优雅退出
               state.running: startedAt=07:12:54  ← 新容器启动
               imageID: cc4c81e9... → ccbcee5053...  ← 镜像 ID 已变更
15:12:54  PATCH   sandboxes/.../status            by system:sandbox-controller-manager  ← InplaceUpdate=True/Succeeded, Ready=True/PodReady

--- Pod 信息 ---
image: centos:7 → centos:8          ← 镜像升级
imageID: cc4c81e9... → ccbcee5053...  ← 实际拉取的镜像 ID
pod-template-hash: 4fvfx8vf6 → 44vdc8fzv  ← revision 变更
labels: +liheng=test                 ← 用户新增 label
restartCount: 0 → 1                  ← 容器重启（VK 侧重建容器）
containerID: 57f4ddde... → a329e3af...  ← 容器 ID 变更
```

注意:
- 本次为 **labels + image** 变更（`hasResizeBody: false`），labels 和 image 在同一次 patch 中写入
- `performLockSandbox` 在审计日志中为 `verb=update`（非 patch），因为使用 `client.Update` 原子写入 Sandbox CR
- 审计日志 `requestObject` 完整记录了 claim 对 Sandbox CR 的修改: labels（claim-name, sandbox-claimed, liheng）、annotations（lock, owner, claim-timestamp, updated-metadata-in-claim）、spec.template（image, labels）、ownerReferences（移除）
- `updated-metadata-in-claim={"labels":["liheng"]}` 记录了用户修改的 metadata keys，用于后续 metadata 回滚
- VK 通过容器重启完成镜像更新: 旧容器 `exitCode=0` 优雅退出 → 新容器用新镜像启动，`restartCount` 从 0 变为 1
- WaitReady（5.33s）短于 centos-9s6df（10.09s），可能因为 `centos:8` 镜像已在节点缓存中（`enable-image-cache=true`）
- 对比 centos-9s6df: 本次增加了 labels 变更（liheng=test），但流程完全一致，labels 随 image 在同一次 patch 中写入

### Claim 对 Sandbox CR 的修改（三层）

两条路径对 Sandbox CR 的修改分为三层，均在 `TryClaimSandbox` 内完成，最终通过 `performLockSandbox`（Update API）一次性原子写入:

#### Layer 1: opts.Modifier — 各路径特有

调用方传入的闭包函数，在 `modifyPickedSandbox` 开头执行。两条路径的 Modifier 内容不同:

| 修改项 | 方式一 (SandboxClaim CR) | 方式二 (E2B Create API) |
|-------|------------------------|----------------------|
| `spec.shutdownTime` | `claim.Spec.ShutdownTime`（如有） | `now + request.Timeout`（autoPause=false）或 `now + maxTimeout`（autoPause=true） |
| `spec.pauseTime` | 不设置 | `now + request.Timeout`（仅 autoPause=true 时） |
| 超时不设置条件 | `claim.Spec.ShutdownTime == nil` | `request.Extensions.NeverTimeout == true` |
| 用户 annotations | `claim.Spec.Annotations` → sandbox annotations | `request.Metadata` → sandbox annotations |
| `labels[agents.kruise.io/claim-name]` | **= claim.Name**（独有） | 不设置 |
| 用户 labels → sandbox metadata | `claim.Spec.Labels` | `request.Extensions.Labels` |
| 用户 labels → pod template | `claim.Spec.Labels` → `SetPodLabels` | `request.Extensions.Labels` → `MergePodLabels` |
| `annotations[e2b.agents.kruise.io/return-sandbox-ip]` | 不设置 | **= "true"**（仅 `ReturnPodIP=true` 时） |
| `annotations[e2b.agents.kruise.io/csi-volume-config]` | 不设置（由 Layer 2 设置） | **= CSI mount config JSON**（由 `csiMountOptionsConfigRecord` 设置） |

> 注: 方式一的 `SetPodLabels` 和方式二的 `MergePodLabels` 效果相同，都是将用户 labels 写入 `spec.template.labels`，使 pod-template-hash 包含 labels。

#### Layer 2: modifyPickedSandbox — 两路径共用

`modifyPickedSandbox`（`pkg/sandbox-manager/infra/sandboxcr/claim.go:677`）在 Modifier 之后执行通用修改:

| 序号 | 修改项 | 字段路径 | 条件 |
|------|-------|---------|------|
| 1 | InplaceUpdate image | `spec.template.spec.containers[0].image` | `opts.InplaceUpdate.Image != ""` |
| 2 | InplaceUpdate resources | `spec.template.spec.containers[0].resources` | `opts.InplaceUpdate.Resources != nil` |
| 3 | 移除 OwnerReferences | `ownerReferences = []` | 无条件（使 SandboxSet 可 scale up 补充池） |
| 4 | 标记已认领 | `labels[agents.kruise.io/sandbox-claimed] = "true"` | 无条件 |
| 5 | 认领时间戳 | `annotations[agents.kruise.io/claim-timestamp] = RFC3339` | 无条件 |
| 6 | InitRuntime 请求 | `annotations[agents.kruise.io/init-runtime-request] = JSON` | `opts.InitRuntime != nil` |
| 7 | Runtime AccessToken | `annotations[agents.kruise.io/runtime-access-token]` | `opts.InitRuntime.AccessToken != ""` |
| 8 | CSI 挂载配置 | `annotations[e2b.agents.kruise.io/csi-volume-config]` | `opts.CSIMount.MountOptionListRaw != ""`（方式一设置此字段；方式二由 Layer 1 已设置） |
| 9 | 用户 metadata keys 记录 | `annotations[agents.kruise.io/updated-metadata-in-claim] = JSON` | `opts.UserMetadataKeys` 有 labels 或 annotations |

> 注: 序号 8 的 CSI 挂载配置，方式一由 `modifyPickedSandbox` 写入（`MountOptionListRaw` 在 `buildClaimOptions` 中序列化 `claim.Spec.DynamicVolumesMount`）；方式二由 Layer 1 的 `csiMountOptionsConfigRecord` 写入（序列化 `request.Extensions.CSIMount.MountConfigs`）。两路径写入同一 annotation key，但来源不同。

#### Layer 3: performLockSandbox — 锁定写入

`performLockSandbox`（`claim.go:796`）调用 `LockSandbox` 设置锁标记后通过 K8s API 原子写入:

| 修改项 | 字段路径 | 值 |
|-------|---------|-----|
| 锁标识 | `annotations[agents.kruise.io/lock]` | UUID（`opts.LockString`） |
| 持有者 | `annotations[agents.kruise.io/owner]` | 方式一: `claim.UID`；方式二: API key user ID |

写入方式: `lockType=update` 时用 `client.Update`，`lockType=create` 时用 `client.Create`（池中无空闲 Sandbox 且 `CreateOnNoStock=true` 时走 create 路径）。

#### 修改后的 Sandbox CR 关键特征

认领完成后，Sandbox CR 具有以下特征（可用于诊断）:

```
labels:
  agents.kruise.io/sandbox-claimed: "true"
  agents.kruise.io/sandbox-pool: "<sandboxset-name>"     # 原有
  agents.kruise.io/sandbox-template: "<sandboxset-name>" # 原有
  agents.kruise.io/claim-name: "<claim-name>"            # 仅方式一
  <用户自定义 labels>                                      # 两路径均可

annotations:
  agents.kruise.io/claim-timestamp: "<RFC3339>"
  agents.kruise.io/lock: "<UUID>"
  agents.kruise.io/owner: "<claim.UID | API-key-user-ID>"
  agents.kruise.io/init-runtime-request: "<JSON>"        # 如有
  agents.kruise.io/runtime-access-token: "<token>"        # 如有
  agents.kruise.io/updated-metadata-in-claim: "<JSON>"   # 如有用户 metadata
  e2b.agents.kruise.io/csi-volume-config: "<JSON>"        # 如有 CSI 挂载
  e2b.agents.kruise.io/return-sandbox-ip: "true"          # 仅方式二且请求指定

ownerReferences: []  # 已移除 SandboxSet owner
spec:
  shutdownTime: "<time>"   # 如有超时设置
  pauseTime: "<time>"       # 仅方式二 autoPause=true
  template:
    labels: <原有 + 用户 labels>
    spec:
      containers[0]:
        image: "<image>"    # 如有 InplaceUpdate
        resources: <...>    # 如有 InplaceUpdate
```

上述均为对 Sandbox CR 的修改，通过 `performLockSandbox` 一次性原子写入。Pod 的实际修改由 controller reconcile 触发。

## 七、原地更新流程 (InplaceUpdate)

触发方式:
1. SandboxClaim 认领时指定了 `spec.InplaceUpdate`（image/resources）
2. SandboxUpdateOps CR 通过 label selector 批量更新

入口: `Reconcile` → phase=Running → `EnsureSandboxUpdated` → `handleInPlaceUpdateCommon`

### 执行原则

**Resize first, then patch**: 先调整 resources（resize），成功后再 patch metadata（labels/annotations + pod-template-hash）。

原因: `pod-template-hash` label 是判断升级完成的权威信号。如果先 patch labels 再 resize，一旦 resize 失败，hash 已表示"已升级"但 resources 仍是旧值，造成难以检测和恢复的不一致状态。

**推论**: 当 resize 失败时，labels 也不会被 patch 到 Pod 上。

### Pre-check 阶段

`handleInPlaceUpdateCommon`（common_inplace_update_handler.go）按顺序执行以下检查:

1. **Pod 兼容性**: pod 无 `pod-template-hash` label → 旧 Pod 不支持，跳过
2. **Immutable part**: `hash-immutable-part` 变更 → 拒绝（InplaceUpdate 只允许 image/resources/metadata 变更）
   - 日志: `"sandbox hash-immutable-part changed, and does not permit in-place upgrades"`
   - Event: `Warning InplaceUpdateForbidden "InplaceUpdate only support image, resources, metadata"`
3. **多次更新**: pod 已有 `InPlaceUpdateState` annotation → 拒绝（当前不支持连续多次）
   - 日志: `"currently, multiple in-place updates are not supported"`
4. **Metadata-only**: `isMetadataOnlyChange` 为 true → 快速路径，直接 patch，不设置 InplaceUpdate condition
   - 日志: `"metadata-only change detected, patching pod metadata directly"`
5. **QoS 兼容性**: resize 会改变 QoS class → 拒绝（终态失败）
   - 日志: `"resource resize would change QoS class from {origQoS} to {newQoS}, resize rejected"`

### InplaceUpdate Condition 状态机

```
(无) ──► InplaceUpdate=False(InplaceUpdating) ──► InplaceUpdate=True(Succeeded)
                                                    │
                                                    └──► InplaceUpdate=False(Failed)

同时: Ready=True ──► Ready=False(InplaceUpdating) ──► Ready=True(PodReady)
```

终态判定（`isInplaceUpdateTerminal`）: Reason 为 `Failed` 或 `Succeeded` 时为终态，controller 不再重新评估。

### 关键日志序列（正常成功）

**场景 1: image-only 更新**（无 resize，真实日志见场景 B centos-9s6df 示例）:
```
"update sandbox status success"                     ← InplaceUpdate=False/InplaceUpdating, Ready=False/InplaceUpdating
"inplace update pod success"                        ← patch metadata + image（hasResizeBody=false）
"pod container image inplace update is not completed yet"  ← 等待镜像拉取（可能多次）
"update sandbox status success"                     ← InplaceUpdate=True/Succeeded, Ready=True/PodReady
```

**场景 2: image + resources 更新**（有 resize，基于代码整理）:
```
"update sandbox status success"                     ← InplaceUpdate=False/InplaceUpdating, Ready=False/InplaceUpdating
"inplace update pod resize succeeded via resize subresource (K8s >= 1.33)"  ← Step 1: resize 成功
"inplace update pod success"                        ← Step 2: patch metadata + image（hasResizeBody=true）
"pod container image inplace update is not completed yet"  ← 等待镜像拉取（可能多次，与 resize 并行）
"pod resize resources are not applied yet"          ← 等待 kubelet 应用 resize（可能多次）
"update sandbox status success"                     ← InplaceUpdate=True/Succeeded, Ready=True/PodReady
```

> 注: 场景 2 中 resize 和 image 拉取可能并行进行，两条 "not completed" 日志的顺序和次数不固定。`inplace update pod success` 日志输出 `hasResizeBody=true` 区分有无 resize。

InplaceUpdate 完成标志: `InplaceUpdate.Status=True` 且 `Ready.Status=True`

### Resize 执行（control.Update）

`InPlaceUpdateControl.Update()`（`pkg/utils/inplaceupdate/inplace_update.go:428`）按 **resize first, then patch** 原则两步执行:

**Step 1 — Resize resources**（仅当 resources 变更时）:

1. `generateResizeSubresourceBody()` 生成 resize body（仅包含 container name + resources）
2. `resizePod()` 执行 resize:
   - **K8s ≥ 1.33**: 使用 `pods/resize` subresource
     - 成功日志: `"inplace update pod resize succeeded via resize subresource (K8s >= 1.33)"`
     - 404（subresource 不存在）: 日志 `"resize subresource not found, switching to direct resource patch (K8s < 1.33)"`，缓存 `useDirectResourcePatch=true`，转入 fallback
     - 其他错误: 日志 `"inplace update pod resize failed via resize subresource"`，返回错误
   - **K8s < 1.33（fallback）**: 使用 StrategicMergePatch 直接 patch `spec.containers[].resources`
     - 成功日志: `"inplace update pod resize succeeded via direct resource patch (K8s < 1.33)"`
     - Conflict: 日志 `"direct resource patch conflicted"`，返回错误（RetryOnConflict 自动重试）
     - 其他错误: 日志 `"direct resource patch failed, in-place resize not supported"`，返回 `ResizeNotSupportedError`（终态）
3. 冲突自动重试（`RetryOnConflict`），重试时重新 Get 最新 Pod 获取新 ResourceVersion

> **支持的 resize 资源**: 仅 `corev1.ResourceCPU`（`supportedResizeResources`，claim.go:830）。Memory 等其他资源不参与 resize。且仅在容器原有 resources 已设置时才允许修改（`setContainerResources` 跳过未设置的 resource）。

**Step 2 — Patch metadata + image**:

- `generatePatchBody()` 生成 StrategicMergePatch，一次性更新:
  - `labels[pod-template-hash]` = 新 revision
  - sandbox template labels（用户自定义 labels）
  - `spec.containers[].image`（仅 image 变更的 container）
  - `annotations[agents.kruise.io/inplace-update-state]` = JSON（记录 revision、旧 ImageID、`updateImages`/`updateResources` 标记）
- 日志: `"inplace update pod success"`，输出 `revision`、`patchBody`、`hasResizeBody`

> `inplace-update-state` annotation 的 `updateResources: true` 标记用于完成检查阶段判断是否需要等待 kubelet 应用 resize。

### 完成检查（IsInplaceUpdateCompleted）

下次 reconcile 时，pod revision 已匹配（`pod-template-hash` == `updateRevision`），进入完成检查（`inplace_update.go:541`）:

1. **终态检查**: `isInplaceUpdateTerminal` 检查 InplaceUpdate condition 的 Reason 是否为 `Failed` 或 `Succeeded`，是则跳过
2. **Image 更新检查**（`state.UpdateImages == true`）:
   - 对比 `pod.Status.ContainerStatuses[].ImageID` 与 `inplace-update-state` 中记录的旧 ImageID
   - ImageID 未变化 → 未完成，日志: `"pod container image inplace update is not completed yet"`
3. **Resources 更新检查**（`state.UpdateResources == true`）:
   - 对比 `pod.Spec.Containers[].Resources` vs `pod.Status.ContainerStatuses[].Resources`
   - 不匹配 → 未完成，日志: `"pod resize resources are not applied yet"`
   - 终态失败检查（`checkPodResizeInfeasible`）:
     - K8s ≥ 1.33: `PodResizePending` condition reason=`Infeasible` → `"pod resize is infeasible: {message}"`
     - K8s ≥ 1.33: `PodResizePending` condition reason=`Deferred` → `"pod resize is deferred: {message}"`
     - K8s ≥ 1.33: `PodResizeInProgress` condition reason=`Error` → `"pod resize error: {message}"`
     - K8s 1.27-1.32: `pod.Status.Resize` == `Infeasible`/`Deferred` → `"pod resize is infeasible (status.resize)"` / `"pod resize is deferred (status.resize)"`

> `Deferred` 在 sandbox 场景下被视为终态失败（不做无限等待），便于快速告警/重新调度。

### 失败场景

#### QoS class 不兼容（终态失败，Pre-check 拦截）
```
"resource resize would change QoS class from Guaranteed to Burstable, resize rejected"
"update sandbox status success"                     ← InplaceUpdate=False/Failed
```
例: Pod 原始 CPU requests=limits=4（Guaranteed），claim 改为 requests=1/limits=3（Burstable）。
失败发生在 `handleInPlaceUpdateCommon` 的 pre-check 阶段，`control.Update()` 未被调用，labels 不会 patch 到 Pod。

#### VK 不支持 resize（终态失败）
```
"update sandbox status success"                     ← InplaceUpdate=False/InplaceUpdating, Ready=False/InplaceUpdating
"direct resource patch failed, in-place resize not supported"
"update sandbox status success"                     ← InplaceUpdate=False/Failed
```
例: VK 节点未开启 InPlacePodVerticalScaling，resize subresource 404 且 direct patch 也失败。
`ResizeNotSupportedError` 被视为终态，不会重试。

#### ACS 拒绝 resource 变更（非终态，持续重试）
```
"update sandbox status success"                     ← InplaceUpdate=False/InplaceUpdating
... 多次重试，指数退避 ...
"update sandbox status success"                     ← InplaceUpdate=False/Failed
```
例: ACS 底层拒绝 `resource requests cannot be removed, only cpu and memory resources are mutable`。
非 `ResizeNotSupportedError` 类型，controller 会持续重试直到超时。

#### Resize 后资源未生效（等待 kubelet）
```
"pod resize resources are not applied yet"          ← 等待 kubelet 应用（可能多次）
"pod resize is infeasible: {message}"               ← 终态失败（kubelet 判定无法执行）
```

## 八、异常判断标准

核心原则: 以时间为判断标准，超过阈值即异常。

| 链路 | 正常耗时 | 阈值 | 起止事件 |
|------|----------|------|----------|
| 创建 | ~17s | >30s | `"Sandbox phase started" phase=Pending` → status (phase=Running, Ready.Status=True) |
| 休眠 | ~4s | >10s | `"Sandbox phase started" phase=Paused` → status (phase=Paused, SandboxPaused.Status=True) |
| 唤醒 | ~15s | >30s | `"Sandbox phase started" phase=Resuming` → status (phase=Running, Ready.Status=True, SandboxResumed.Status=True) |
| 删除 | ~17s | >30s | `"Sandbox Delete started"` → `"remove sandbox finalizer success"`（含 VK 异步删除 Pod） |
| Claim（无 InplaceUpdate/无 CSI 挂载） | <100ms | >5s | `"sandbox picked"` → `"Successfully claimed sandbox"` |
| Claim（无 InplaceUpdate/有 CSI 挂载） | ~1.3s | >10s | `"sandbox picked"` → `"Successfully claimed sandbox"`（含 csi mount） |
| Claim（有 InplaceUpdate） | ~10s | >60s | `"sandbox picked"` → `"Successfully claimed sandbox"`（含 WaitReady） |
| InplaceUpdate | ~10s | >30s | `InplaceUpdate=False/InplaceUpdating` → `InplaceUpdate=True/Succeeded` 或 `Failed` |

`incomplete` 状态说明: 诊断脚本将没有正常结束事件（如 `"Sandbox phase finished"`）的轮次标记为 `incomplete`，表示该链路未完成。常见于 VK 侧异常导致控制器无限等待的场景（如 `ContainersResumed=False` 始终不变）。

常见卡点:
- 创建: Pod 未进入 Running、create pod failed、CA 证书失败
- 休眠: 持续 `"sandbox is pausing"`（底层未上报 ContainersPaused）
- 唤醒: Pod 未 Ready、post-resume initialization failed、**VK 无法 resume 容器**（`ContainersResumed=False(UnknownError/IncorrectStatus)`，控制器无超时机制，诊断标记为 `incomplete`）
- 删除: VK 未处理底层实例删除、Finalizer 更新失败
- Claim: 乐观锁冲突重试、等待 InplaceUpdate 完成超时、CSI 挂载超时（NAS/CSI driver 不可用）
- InplaceUpdate: QoS class 不兼容、VK 不支持 resize、kubelet resize infeasible/deferred、ACS 拒绝 resource 变更

## 九、VK 与 eci-agent 的 Pod PATCH 职责分工

> 基于审计日志（audit log）实际数据分析，集群 `cc9e9bf5a623f41639b2d56ac3693a101`，sandbox `testzhengji6`。

ACS 链路中，Pod status 由两个独立组件分别 PATCH：**VK (Virtual Kubelet)** 和 **eci-agent**。两者职责不同、认证方式不同、操作的字段也不同。

#### 直连链路 vs 非直连链路

| | 直连链路 (eci-agent) | 非直连链路 (VK) |
|--|----------------------|------------------|
| **链路类型** | ECI 实例内部 → APIServer（直连） | 元集群（管控面）→ APIServer（非直连） |
| **核心职责** | **容器状态上报**：Ready、ContainersReady、PodReadyToStartContainers、Initialized、ContainerHasSufficientDisk、containerStatuses、phase、hostIP/podIP/startTime | **ECI 实例生命周期管理**：ContainerInstanceCreated、PodScheduled、ContainersPaused、ContainersResumed、binding、metadata annotations |
| **一致性** | 职责在创建/唤醒/容器退出中**一致**——始终负责上报容器运行状态（Ready=True, ContainersReady=True, phase=Running, containerStatuses 等） | 职责随操作类型变化（创建=实例创建+binding，休眠=ContainersPaused 生命周期，唤醒=ContainersResumed 创建+实例恢复） |
| **唤醒时行为** | 与创建时相同：一次性上报所有容器状态（Ready=True, ContainersReady=True, PodReadyToStartContainers, containerStatuses, phase=Running），只是多了一个 ContainersResumed=True 的更新 | 负责创建 ContainersResumed condition、删除 ContainersPaused、设置 metadata（instance-id, recover-from-instance-id 等） |

> **关键认知**: eci-agent（直连链路）在创建和唤醒中负责**相同**的字段集合——Ready、ContainersReady、PodReadyToStartContainers、containerStatuses、phase=Running。区别仅在于唤醒时额外更新 `ContainersResumed=True`。VK（非直连链路）负责的是 ECI 实例层面的 lifecycle condition，与容器内部状态无关。

### 认证与调用方式

| 属性 | VK (Virtual Kubelet) | eci-agent |
|------|---------------------|----------|
| userAgent | `virtual-kubelet/v2.18.0-...` | `eci-agent` |
| 认证身份 | `kubernetes-admin`（集群管理员凭证） | `system:pod:<namespace>:<pod-name>`（Pod ServiceAccount） |
| 操作方式 | 按 Pod **名称**操作（URI 不含 UID） | 按 Pod **名称**操作（URI 不含 UID） |
| PATCH 范围 | metadata + status + binding + delete | **仅 status** subresource |
| 运行位置 | 元集群（管控面） | ECI 实例内部（数据面） |

> **关键差异**: eci-agent 运行在 ECI 实例内部，通过 Pod ServiceAccount 认证，按 Pod 名称 PATCH status。当 Pod 被重建（如深休眠唤醒、重建升级）时，新 Pod 名称相同但 UID 不同，eci-agent 的 watch 会收到新 Pod 的 ADD 事件，从而继续 PATCH 新 Pod 的 status。

### 各操作的 PATCH 字段分工

#### 1. 创建流程 (Pending → Running)

**VK PATCH 序列**（6 次操作）:

| 序号 | 操作 | 类型 | 关键字段 |
|------|------|------|---------|
| 1 | patch metadata | META | `alibabacloud.com/client-token` annotation |
| 2 | patch metadata (JSON Patch) | META | `alibabacloud.com/compute-class`、`alibabacloud.com/compute-qos` labels；`alibabacloud.com/pod-ephemeral-storage`、`alibabacloud.com/pod-use-spec` annotations |
| 3 | patch status | STATUS | `ContainerInstanceCreated=False(Creating, "The container instance is creating.")` — 新增 condition |
| 4 | patch metadata | META | `ProviderCreate=done`、`alibabacloud.com/instance-id`、`alibabacloud.com/applied-pod-hash`、`alibabacloud.com/request-id`、`kubernetes.io/pod-stream-port`、`network.alibabacloud.com/*`、`spec.tolerations` |
| 5 | update status (full Pod) + create binding | STATUS + META | phase=Pending→（binding 到 `virtual-kubelet-cn-*` 节点）；`ContainerInstanceCreated=True` |
| 6 | patch status + patch metadata | STATUS + META | `PodScheduled=True`；`alibabacloud.com/cpu-vendors`、`alibabacloud.com/platform-version`、`alibabacloud.com/schedule-result=finished`、`alibabacloud.com/user-id`、`network.alibabacloud.com/allocated-eni-id`、`topology.kubernetes.io/region`、`topology.kubernetes.io/zone` |

**eci-agent PATCH 序列**（2 次操作）:

| 序号 | 操作 | 关键字段 |
|------|------|---------|
| 1 | patch status（容器创建中） | `PodReadyToStartContainers=False`、`Initialized=True`、`Ready=False(ContainersNotReady)`、`ContainersReady=False(ContainersNotReady)`、`ContainerHasSufficientDisk=True`；`containerStatuses`: state.waiting(ContainerCreating)；`hostIP`、`podIP`、`startTime` |
| 2 | patch status（容器运行中） | `PodReadyToStartContainers=True`、`Ready=True`、`ContainersReady=True`；`containerStatuses`: state.running(startedAt)、imageID、containerID、allocatedResources；`phase=Running` |

#### 2. 休眠流程 (Running → Paused)

**控制器先 PATCH metadata**: `ops.alibabacloud.com/sandbox-pause=true`、`ops.alibabacloud.com/pause-mode=hibernate`

| 序号 | 操作者 | 操作 | 关键字段 |
|------|--------|------|---------|
| 1 | VK | patch status | `ContainersPaused=False(Pausing, "Pausing")` — 新增 condition |
| 2 | eci-agent | patch status | `Ready=False(ContainersPaused, "All containers in pod have been paused")` |
| 3 | VK | patch status | `ContainersPaused` — 清除 message/reason（隐式 True） |
| 4 | VK | patch status | `ContainersPaused=True(PauseReleased)` — pause 释放 |

> 注:
> - VK（非直连链路）独占管理 `ContainersPaused` condition 的完整生命周期。
> - eci-agent（直连链路）仅将 `Ready` 设为 False 以反映容器已暂停。`ContainersReady` 等其他容器 condition 在 pause 期间保持不变（容器仍存在，只是冻结）。
> - 对比唤醒流程：eci-agent 在唤醒时一次性恢复所有容器 condition（Ready=True, ContainersReady=True, PodReadyToStartContainers=True, phase=Running），与其在创建流程中的职责完全一致。

#### 3. 唤醒流程 (Paused → Resuming → Running)

深休眠唤醒会创建新 Pod（新 UID），通过 `ops.alibabacloud.com/recover-from-instance-id` 和 `ops.alibabacloud.com/source-pod-uid` 关联旧实例。

| 序号 | 操作者 | 操作 | 关键字段 |
|------|--------|------|---------|
| 1 | VK | patch status | `ContainersResumed=False(Resuming, "Resuming")` — 新增 condition；`$patch: delete ContainersPaused` — 删除旧 pause condition |
| 2 | VK | patch metadata | `ProviderCreate=done`、`alibabacloud.com/instance-id`、`alibabacloud.com/recover-from-instance-id`、`ops.alibabacloud.com/source-pod-uid`、`topology.kubernetes.io/*` |
| 3 | VK | patch status | `ContainersResumed` — 清除 message/reason（隐式 True） |
| 4 | eci-agent | patch status（容器已恢复） | `PodReadyToStartContainers=False`、`Initialized=True`、`Ready=True`、`ContainersReady=True`、`ContainersResumed=True(ContainersResumed)`（**lastTransitionTime=null**）、`PodScheduled=True`、`ContainerHasSufficientDisk=True`；`containerStatuses`: state.running；`phase=Running`、`podIP`、`podIPs` |
| 5 | eci-agent | patch status（lastTransitionTime 补全） | `PodReadyToStartContainers`、`Initialized`、`Ready`、`ContainersReady` 的 lastTransitionTime；`startTime` |
| 6 | eci-agent | patch status（Ready 完整） | `PodReadyToStartContainers=True`；`hostIP`、`hostIPs` |

> 注:
> - VK 创建 `ContainersResumed` condition 并设置初始状态（False/Resuming），eci-agent 后续更新其 status/reason 为 True/ContainersResumed。
> - eci-agent 在 resume 时设置的 `ContainersResumed` 的 `lastTransitionTime=null`，这是一个已知特征（非 bug），后续 eci-agent 会通过 PATCH 补全 lastTransitionTime。
> - 唤醒后 eci-agent 一次性设置所有容器相关 conditions（Ready=True, ContainersReady=True），与创建流程不同（创建时分两步：先 ContainerCreating 再 Running）。

#### 4. 删除流程 (Terminating)

| 序号 | 操作者 | 操作 | 关键字段 |
|------|--------|------|---------|
| 1 | manager (controller) | patch metadata | `ops.alibabacloud.com/reserve-instance=true` — 保留实例信息 |
| 2 | manager (controller) | delete pod | `DeleteOptions` |
| 3 | VK | delete pod | `DeleteOptions` with `gracePeriodSeconds=0` |

> 注: eci-agent 不参与删除操作。VK 收到 Pod delete 后释放底层 ECI 实例。

#### 5. 容器退出 (PodCompleted)

当容器自然退出时（非主动删除），eci-agent 上报终态:

| 序号 | 操作者 | 操作 | 关键字段 |
|------|--------|------|---------|
| 1 | eci-agent | patch status | `PodReadyToStartContainers=False`、`Initialized=True(PodCompleted)`、`Ready=False(PodCompleted)`、`ContainersReady=False(PodCompleted)`；`containerStatuses`: state.terminated(exitCode=0, reason=Completed, startedAt, finishedAt)；`phase=Succeeded` |

### Condition 管理权限矩阵

| Condition | VK 创建 | VK 更新 | eci-agent 创建 | eci-agent 更新 |
|-----------|---------|---------|---------------|---------------|
| `ContainerInstanceCreated` | ✅ | ✅ | ❌ | ❌ |
| `PodScheduled` | ✅ | ✅ | ❌ | ✅（lastTransitionTime） |
| `ContainersPaused` | ✅ | ✅ | ❌ | ❌ |
| `ContainersResumed` | ✅ | ✅ | ❌ | ✅（status/reason/lastTransitionTime） |
| `PodReadyToStartContainers` | ❌ | ❌ | ✅ | ✅ |
| `Initialized` | ❌ | ❌ | ✅ | ✅ |
| `Ready` | ❌ | ❌ | ✅ | ✅ |
| `ContainersReady` | ❌ | ❌ | ✅ | ✅ |
| `ContainerHasSufficientDisk` | ❌ | ❌ | ✅ | ✅ |

### Status 字段管理权限矩阵

| 字段 | VK | eci-agent | controller (manager) |
|------|-----|-----------|---------------------|
| `phase` | ❌（通过 binding UPDATE 间接设置） | ✅（Running/Succeeded） | ❌ |
| `containerStatuses` | ❌ | ✅（state/imageID/containerID/restartCount） | ❌ |
| `hostIP`/`hostIPs` | ❌ | ✅ | ❌ |
| `podIP`/`podIPs` | ❌ | ✅ | ❌ |
| `startTime` | ❌ | ✅ | ❌ |
| `conditions` | ✅（ECI 实例相关） | ✅（容器相关） | ❌ |
| `qosClass` | ✅（通过 binding UPDATE） | ❌ | ❌ |

### 诊断意义

1. **判断 Pod status 异常来源**: 通过审计日志 `userAgent` 区分是直连链路（eci-agent）还是非直连链路（VK）设置的 condition。例如 `Ready=False(PodCompleted)` 一定是 eci-agent（直连）设置的（容器退出），而 `ContainersResumed=False(Resuming)` 是 VK（非直连）设置的（等待 PLM resume）。
2. **直连链路一致性检查**: eci-agent 在创建和唤醒中负责**相同**的字段集合（Ready、ContainersReady、PodReadyToStartContainers、containerStatuses、phase=Running）。如果唤醒后 eci-agent 缺少这些字段的上报（例如只有 ContainersResumed=True 但缺少 Ready=True/phase=Running），说明直连链路异常——可能是 ECI 实例内部 eci-agent 未正常启动或容器恢复失败。
3. **eci-agent 按 Pod 名称操作**: 深休眠唤醒和重建升级会创建新 Pod（同名不同 UID），eci-agent 的 watch 会接收新 Pod 事件并 PATCH 新 Pod 的 status。如果旧 ECI 实例的 eci-agent 仍然运行，它可能错误地 PATCH 新 Pod 的 status（因为按名称操作）。
4. **`lastTransitionTime=null`**: eci-agent 在 resume 时设置的 `ContainersResumed` condition 的 `lastTransitionTime` 为 null，这是因为 eci-agent 从 VK 创建的 condition 继承了空的 lastTransitionTime。后续 eci-agent 会通过 PATCH 补全此字段。如果 lastTransitionTime 始终为 null，可能导致控制器 status 更新失败（422 错误）。
5. **VK 不设置 `phase`**: Pod 的 `phase` 字段由 eci-agent 设置（Running/Succeeded），VK 仅通过 binding UPDATE 间接影响 phase。如果 eci-agent 未运行（ECI 实例异常），Pod phase 可能停留在 Pending。
