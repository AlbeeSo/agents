---
name: sync-master-to-develop
description: Sync upstream (GitHub) master commits into the internal GitLab develop branch via cherry-pick and MR. Safely avoids force push by creating a develop-sync-YYYYMMDD branch, cherry-picking new commits, and submitting an MR for review. Use when the user wants to sync master to develop, pull upstream changes into develop, or says "同步 master", "同步上游代码", "sync master".
---

# Sync Master to Develop

Sync upstream (GitHub) master commits into the internal GitLab develop branch using cherry-pick + MR review, avoiding dangerous force pushes.

## When to Use

Trigger when the user wants to:

- Sync upstream master changes into the internal develop branch
- Pull new GitHub commits into GitLab develop
- 同步 master / 同步上游代码 / sync master to develop

## Prerequisites

Before proceeding, verify:

1. **Remotes are configured:**
   ```bash
   git remote get-url upstream  # → github.com:openkruise/agents.git
   git remote get-url origin    # → gitlab.alibaba-inc.com:serverlessinfra/agents.git
   ```

2. **a1 CLI is available** (for creating MR):
   ```bash
   command -v a1
   ```

## Workflow

### Step 1: Preview (Dry Run)

Always start with a dry run to show the user what will be synced:

```bash
bash hack/sync-master-to-develop.sh --dry-run
```

This will:
- Fetch upstream and origin
- Sync local master with upstream/master
- List commits on master that are not yet in develop

If no new commits are found, inform the user and stop.

### Step 2: Confirm with User

Show the list of commits to be cherry-picked. Ask the user to confirm before proceeding.

### Step 3: Execute Sync

Run the full sync:

```bash
bash hack/sync-master-to-develop.sh
```

The script will:
1. Sync master ← upstream/master
2. Create `develop-sync-YYYYMMDD` branch from origin/develop
3. Cherry-pick each new commit (excluding merge commits) in order
4. Push the sync branch to origin
5. Create an MR targeting develop via `a1 repo mr create`

### Step 4: Handle Conflicts

If cherry-pick hits a conflict, the script will stop and print instructions. Help the user:

1. Identify the conflicted files:
   ```bash
   git status
   ```

2. Show the conflict markers and suggest resolutions by reading the conflicted files

3. After the user resolves conflicts:
   ```bash
   git add <resolved-files>
   git cherry-pick --continue
   ```

4. If a commit should be skipped entirely:
   ```bash
   git cherry-pick --skip
   ```

5. Once all remaining commits are cherry-picked, manually push and create MR:
   ```bash
   git push -u origin develop-sync-YYYYMMDD
   a1 repo mr create --source develop-sync-YYYYMMDD --target develop --title "同步 master 到 develop (YYYYMMDD)"
   ```

### Step 5: Report Result

After completion, report:
- The MR URL
- Number of commits synced
- Remind the user to review and merge the MR on GitLab

## Error Handling

| Scenario | Action |
|----------|--------|
| No new commits to sync | Inform user, stop |
| Cherry-pick conflict | Pause, help resolve, continue |
| `a1` CLI not found | Show manual MR creation command |
| Sync branch already exists | Script will delete and recreate it |
| Network error during push | Retry the push command |

## Notes

- The script excludes merge commits (`--no-merges`) to keep history clean
- Each sync creates a separate MR for traceability
- The original branch is restored after the script completes (via trap)
- Use `--dry-run` liberally — it's safe and fast
