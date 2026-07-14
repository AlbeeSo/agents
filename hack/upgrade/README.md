# Sandbox 升级操作手册 (SOP)

## 一、适用场景

对已 claim 的 sandbox 执行快照重建升级：创建快照 → kill 原实例 → 从快照克隆同名新实例。

- **单个升级**：手动对 1 个 sandbox 执行升级
- **批量升级**：自动筛选集群中所有 claimed sandbox，并发执行升级

## 二、前置准备

### 2.1 环境

- Python 3.8+，已安装 `e2b` 和 `e2b_code_interpreter` SDK
- kubectl 可访问目标集群
- sandbox-manager 已部署，域名可 DNS 解析

### 2.2 需要准备的信息

| 参数 | 说明 | 示例 |
|------|------|------|
| kubeconfig | 集群认证文件路径 | `/path/to/kubeconfig` |
| E2B_DOMAIN | sandbox-manager 域名 | `e2b-staging.example.com` |
| E2B_API_KEY | E2B API Key | `sk-staging-abc123def456` |
| Python 路径 | 安装了 e2b SDK 的 Python 解释器 | `/opt/venv/bin/python3` |
| 脚本目录 | upgrade.py 和 batch_upgrade.py 所在目录 | `/path/to/sbx/` |

### 2.3 获取目标 sandbox 名称（单个升级用）

```bash
kubectl --kubeconfig /path/to/kubeconfig get sbx -n default \
  -l agents.kruise.io/sandbox-claimed=true
```

---

## 三、单个升级

### 3.1 命令格式

```bash
E2B_DOMAIN=<域名> E2B_API_KEY=<密钥> python3 upgrade.py --name <sandbox名称> [-n <命名空间>]
```

| 参数 | 位置 | 必传 | 默认值 | 说明 |
|------|------|------|--------|------|
| E2B_DOMAIN | 环境变量 | 是 | - | sandbox-manager 域名 |
| E2B_API_KEY | 环境变量 | 是 | - | E2B API Key |
| `--name` | 命令行 | 是 | - | Sandbox 的 metadata.name |
| `-n`, `--namespace` | 命令行 | 否 | `default` | Sandbox 所在命名空间 |

### 3.2 执行示例

```bash
cd /path/to/sbx/

# 示例 1：default 命名空间
E2B_DOMAIN=e2b-staging.example.com \
E2B_API_KEY=sk-staging-abc123def456 \
/opt/venv/bin/python3 upgrade.py --name code-interpreter-prod-x7k2m

# 示例 2：指定命名空间
E2B_DOMAIN=e2b-dev.example.com \
E2B_API_KEY=sk-dev-xyz789uvw012 \
/opt/venv/bin/python3 upgrade.py --name code-interpreter-dev-q3r8w -n sandbox-ns
```

### 3.3 预期输出

```
[1] Connecting to sandbox: default--code-interpreter-prod-x7k2m
    Connected. sandbox id: default--code-interpreter-prod-x7k2m
[2] Creating snapshot...
    Snapshot created: cp-a1b2c3d4
[3] Killing original sandbox: default--code-interpreter-prod-x7k2m
    Kill request sent, waiting for sandbox to be fully removed...
    Sandbox fully removed.
[4] Creating new sandbox from snapshot 'cp-a1b2c3d4' with name 'code-interpreter-prod-x7k2m'...
    New sandbox created: default--code-interpreter-prod-x7k2m
    Done!
```

### 3.4 失败处理

脚本中途失败不会自动回滚，sandbox 保持当前状态。根据输出中 `[N]` 步骤号定位失败原因：

| 失败步骤 | 可能原因 | 处理方式 |
|----------|----------|----------|
| [1] Connect | sandbox 不存在或域名不可达 | 确认 sandbox 名称和 E2B_DOMAIN |
| [2] Snapshot | checkpoint 超时或服务端异常 | 重试，或检查 sandbox-manager 日志 |
| [3] Kill | sandbox 删除超时 | 手动 `kubectl delete sbx <name> -n <ns>` 后重试 |
| [4] Recreate | 409（旧 CR 未清理完）或 504（ALB 超时） | 脚本已内置重试；若仍失败，等待 1 分钟后重跑 |

---

## 四、批量升级

### 4.1 命令格式

```bash
python3 batch_upgrade.py \
  --kubeconfig <kubeconfig路径> \
  --e2b-domain <域名> \
  --e2b-api-key <密钥> \
  [可选参数...]
```

### 4.2 参数说明

| 参数 | 必传 | 默认值 | 说明 |
|------|------|--------|------|
| `--kubeconfig` | 是 | - | 集群认证文件路径 |
| `--e2b-domain` | 是 | - | sandbox-manager 域名 |
| `--e2b-api-key` | 是 | - | E2B API Key |
| `--namespace` | 否 | 所有命名空间 | 目标命名空间 |
| `--upgrade-script` | 否 | `./upgrade.py` | upgrade.py 路径 |
| `--python` | 否 | `python3` | 执行 upgrade.py 的 Python 解释器 |
| `--concurrency` | 否 | `5` | 并发 worker 数量 |
| `--resume-timeout` | 否 | `300` | 等待 resume 超时（秒） |
| `--pause-timeout` | 否 | `300` | 等待 re-pause 超时（秒） |
| `--poll-interval` | 否 | `5` | 状态轮询间隔（秒） |
| `--dry-run` | 否 | - | 仅预览不执行 |
| `--output-dir` | 否 | `./batch_upgrade_results` | 结果输出目录 |
| `--extra-labels` | 否 | - | 额外 label 选择器 |

### 4.3 执行步骤

#### Step 1：预览（dry-run）

先确认会匹配到哪些 sandbox，不执行任何操作：

```bash
cd /path/to/sbx/

python3 batch_upgrade.py \
  --kubeconfig /path/to/kubeconfig \
  --namespace default \
  --e2b-domain e2b-staging.example.com \
  --e2b-api-key sk-staging-abc123def456 \
  --upgrade-script ./upgrade.py \
  --python /opt/venv/bin/python3 \
  --extra-labels agents.kruise.io/sandbox-template=code-interpreter-v2 \
  --dry-run
```

> `--extra-labels` 可选，用于额外筛选 sandbox（始终强制叠加 `agents.kruise.io/sandbox-claimed=true`）。多个 label 用逗号分隔，如 `key1=val1,key2=val2`。

预览输出会显示：
- 匹配到的 sandbox 总数
- 各状态分类：Running+Ready（直接升级）、Paused（需先唤醒）、其他（跳过）

#### Step 2：正式执行

确认预览结果无误后，去掉 `--dry-run`，加上并发参数正式执行：

```bash
python3 batch_upgrade.py \
  --kubeconfig /path/to/kubeconfig \
  --namespace default \
  --e2b-domain e2b-staging.example.com \
  --e2b-api-key sk-staging-abc123def456 \
  --upgrade-script ./upgrade.py \
  --python /opt/venv/bin/python3 \
  --extra-labels agents.kruise.io/sandbox-template=code-interpreter-v2 \
  --concurrency 50 \
  --output-dir ./batch_upgrade_results
```

#### Step 3：查看结果

执行结束后自动生成 4 个 CSV 文件到 `--output-dir` 指定目录：

```
batch_upgrade_results/
  success_20260709_120000.csv   ← 成功列表
  failure_20260709_120000.csv   ← 失败列表（含失败原因）
  skipped_20260709_120000.csv   ← 跳过列表（含跳过原因）
  all_20260709_120000.csv       ← 汇总列表（带 status 列，可 Excel 筛选）
```

终端也会打印汇总：

```
============================================================
BATCH UPGRADE SUMMARY
============================================================
  Total processed:  101
  Success:          101
  Failure:          0
  Skipped:          0
============================================================
```

### 4.4 CSV 字段说明

| 字段 | 说明 |
|------|------|
| `status` | success / failure / skipped（仅 all 文件） |
| `full_name` | namespace/name |
| `namespace` | 命名空间 |
| `name` | sandbox 名称 |
| `action` | direct_upgrade / resume_upgrade_pause / skip |
| `failed_step` | 失败步骤（resume_patch / resume_wait / upgrade / repause_patch / repause_wait） |
| `state` | 升级前的 sandbox 状态 |
| `detail` | 结果描述 |
| `upgrade_output` | upgrade.py 输出摘要（最后 500 字符） |

### 4.5 失败排查

1. 打开 `all_*.csv`，按 `status` 列筛选 `failure`
2. 查看 `failed_step` 列定位失败步骤
3. 查看 `detail` 列查看具体错误信息

| failed_step | 含义 | 排查方向 |
|-------------|------|----------|
| `resume_patch` | 唤醒 patch 失败 | kubectl 权限或 sandbox 已被删除 |
| `resume_wait` | 唤醒等待超时 | 检查 Pod 是否正常启动 |
| `upgrade` | upgrade.py 执行失败 | 查看 `upgrade_output` 列定位具体步骤 |
| `repause_patch` | 重新暂停 patch 失败 | kubectl 权限 |
| `repause_wait` | 重新暂停等待超时 | 检查 sandbox 状态 |

---

## 五、注意事项

1. **sandbox 升级后标签会变**：快照重建后 `sandbox-template` 标签会带 hash 后缀，`sandbox-pool` 标签可能丢失。如需再次批量升级，先用 `--dry-run` 确认匹配数量。

2. **E2B SDK 依赖**：`--python` 指定的解释器必须已安装 `e2b` 和 `e2b_code_interpreter` 包，建议使用虚拟环境路径。

3. **并发数选择**：建议 50 并发。过高可能导致 sandbox-manager 压力过大。

4. **失败不回滚**：任何步骤失败后该 sandbox 保持当前状态，不会自动恢复。需根据 CSV 中 `failed_step` 手动处理后重跑。

5. **Paused sandbox 处理**：批量脚本会自动唤醒 Paused 的 sandbox，升级完成后再重新暂停，每个 sandbox 独立处理，不会批量唤醒。

---

## 六、脚本源码

以下两个脚本位于本目录下，按上文说明执行即可。

### 6.1 upgrade.py（单个升级）

见同目录下 [upgrade.py](./upgrade.py)。

### 6.2 batch_upgrade.py（批量升级）

见同目录下 [batch_upgrade.py](./batch_upgrade.py)。
