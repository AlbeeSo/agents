#!/usr/bin/env bash
# Copyright 2026.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# sync-master-to-develop.sh
#
# Sync upstream (GitHub) master commits into the internal develop branch
# via cherry-pick, using a temporary branch and MR for safety.
#
# Usage:
#   hack/sync-master-to-develop.sh [--dry-run]
#
# Prerequisites:
#   - remote "upstream" points to git@github.com:openkruise/agents.git
#   - remote "origin"   points to git@gitlab.alibaba-inc.com:serverlessinfra/agents.git
#   - a1 CLI installed (~/.local/bin/a1) for creating MR

set -euo pipefail

DRY_RUN=false
if [[ "${1:-}" == "--dry-run" ]]; then
    DRY_RUN=true
    echo "[DRY-RUN] 仅展示待同步的 commits，不做任何修改"
fi

SYNC_DATE=$(date +%Y%m%d)
SYNC_BRANCH="develop-sync-${SYNC_DATE}"
UPSTREAM_REMOTE="upstream"
ORIGIN_REMOTE="origin"
MASTER_BRANCH="master"
DEVELOP_BRANCH="develop"

REPO_ROOT="$(git rev-parse --show-toplevel)"
LAST_SYNC_FILE="${REPO_ROOT}/hack/.last-sync-master"
ORIGINAL_BRANCH=$(git symbolic-ref --short HEAD 2>/dev/null || git rev-parse --short HEAD)

# Read last sync hash from origin/develop (not local file, which varies by branch)
LAST_SYNC_REF="${ORIGIN_REMOTE}/${DEVELOP_BRANCH}:hack/.last-sync-master"
if ! LAST_SYNC=$(git show "${LAST_SYNC_REF}" 2>/dev/null | tr -d '[:space:]'); then
    echo "    ❌ 无法从 ${LAST_SYNC_REF} 读取上次同步点，请确认 origin/develop 上存在 hack/.last-sync-master 文件。"
    exit 1
fi

cleanup() {
    echo ""
    echo "==> 切回原分支: ${ORIGINAL_BRANCH}"
    git checkout "${ORIGINAL_BRANCH}" 2>/dev/null || true
}
trap cleanup EXIT

# ----------------------------------------------------------------
# Step 1: Sync master with upstream
# ----------------------------------------------------------------
echo "==> Step 1: 同步 master 与 upstream"
git fetch "${UPSTREAM_REMOTE}"
git fetch "${ORIGIN_REMOTE}"
git checkout "${MASTER_BRANCH}"
git rebase "${UPSTREAM_REMOTE}/${MASTER_BRANCH}"
if git push "${ORIGIN_REMOTE}" "${MASTER_BRANCH}" 2>/dev/null; then
    echo "    master 已同步到 origin"
else
    echo "    ⚠️  origin/master 为保护分支，跳过推送（不影响后续 cherry-pick）"
fi

# ----------------------------------------------------------------
# Step 2: Find new commits on master since last sync
# ----------------------------------------------------------------
echo ""
echo "==> Step 2: 查找 master 上自上次同步以来的新 commits"
if ! git cat-file -e "${LAST_SYNC}" 2>/dev/null; then
    echo "    ❌ ${LAST_SYNC_FILE} 中的 commit hash (${LAST_SYNC}) 无效。"
    exit 1
fi
echo "    上次同步点: $(git log --oneline -1 "${LAST_SYNC}")"

COMMITS=$(git log "${LAST_SYNC}..${MASTER_BRANCH}" --oneline --reverse --no-merges)

if [[ -z "${COMMITS}" ]]; then
    echo "    没有需要同步的新 commits，已是最新状态。"
    trap - EXIT
    git checkout "${ORIGINAL_BRANCH}"
    exit 0
fi

COMMIT_COUNT=$(echo "${COMMITS}" | wc -l | tr -d ' ')
echo "    发现 ${COMMIT_COUNT} 个新 commits:"
echo ""
echo "${COMMITS}" | while IFS= read -r line; do
    echo "      ${line}"
done

if [[ "${DRY_RUN}" == true ]]; then
    echo ""
    echo "[DRY-RUN] 以上是待同步的 commits，退出。"
    trap - EXIT
    git checkout "${ORIGINAL_BRANCH}"
    exit 0
fi

# ----------------------------------------------------------------
# Step 3: Create sync branch from develop and cherry-pick
# ----------------------------------------------------------------
echo ""
echo "==> Step 3: 创建同步分支 ${SYNC_BRANCH} 并 cherry-pick"

if git show-ref --verify --quiet "refs/heads/${SYNC_BRANCH}"; then
    echo "    分支 ${SYNC_BRANCH} 已存在，删除后重建"
    git branch -D "${SYNC_BRANCH}"
fi

git checkout -b "${SYNC_BRANCH}" "${ORIGIN_REMOTE}/${DEVELOP_BRANCH}"

COMMIT_HASHES=$(git log "${LAST_SYNC}..${MASTER_BRANCH}" --reverse --no-merges --format="%H")
CURRENT=0

echo "${COMMIT_HASHES}" | while IFS= read -r hash; do
    CURRENT=$((CURRENT + 1))
    SHORT=$(git log --oneline -1 "${hash}")
    echo "    [${CURRENT}/${COMMIT_COUNT}] cherry-pick: ${SHORT}"

    if ! git cherry-pick "${hash}"; then
        echo ""
        echo "    ❌ 冲突！请手动解决冲突后执行："
        echo "       git cherry-pick --continue"
        echo "       # 或跳过此 commit:"
        echo "       git cherry-pick --skip"
        echo ""
        echo "    解决完所有冲突后，手动执行："
        echo "       git push -u ${ORIGIN_REMOTE} ${SYNC_BRANCH}"
        echo "       a1 repo mr create --source ${SYNC_BRANCH} --target ${DEVELOP_BRANCH} --title \"同步 master 到 develop (${SYNC_DATE})\""
        trap - EXIT
        exit 1
    fi
done

# ----------------------------------------------------------------
# Step 4: Update .last-sync-master, commit it on sync branch, then push
# ----------------------------------------------------------------
echo ""
echo "==> Step 4: 更新 ${LAST_SYNC_FILE} 并提交到 ${SYNC_BRANCH}"
MASTER_HEAD=$(git rev-parse "${MASTER_BRANCH}")
echo "${MASTER_HEAD}" > "${LAST_SYNC_FILE}"
git add "${LAST_SYNC_FILE}"
if ! git diff --cached --quiet -- "${LAST_SYNC_FILE}"; then
    git commit -s -m "chore: 更新 .last-sync-master 到当前 master HEAD"
    echo "    已提交 ${LAST_SYNC_FILE} -> ${MASTER_HEAD}"
else
    echo "    ${LAST_SYNC_FILE} 已是最新，无需提交"
fi

echo ""
echo "==> Step 5: 推送 ${SYNC_BRANCH}"
if ! git push -u "${ORIGIN_REMOTE}" "${SYNC_BRANCH}"; then
    echo "    ⚠️  push 失败（可能远程已存在同名分支且历史不一致）"
    echo "    如确认需要覆盖，请手动执行："
    echo "       git push --force-with-lease ${ORIGIN_REMOTE} ${SYNC_BRANCH}"
    exit 1
fi

if command -v a1 &>/dev/null; then
    echo ""
    echo "==> Step 6: 创建 MR"
    a1 repo mr create \
        --source "${SYNC_BRANCH}" \
        --target "${DEVELOP_BRANCH}" \
        --title "同步 master 到 develop (${SYNC_DATE})" \
        --description "$(cat <<EOF
## 同步内容

将 upstream/master 新增的 ${COMMIT_COUNT} 个 commits cherry-pick 到 develop 分支。

### Commits

${COMMITS}
EOF
)"
    echo "    MR 已创建，请前往 GitLab 评审合入。"
else
    echo ""
    echo "    a1 CLI 未找到，请手动创建 MR："
    echo "    a1 repo mr create --source ${SYNC_BRANCH} --target ${DEVELOP_BRANCH} --title \"同步 master 到 develop (${SYNC_DATE})\""
fi

echo ""
echo "==> 完成！"