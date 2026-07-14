#!/usr/bin/env python3
"""
Batch upgrade script for claimed sandboxes using kubectl.

Only targets sandboxes with label agents.kruise.io/sandbox-claimed=true.

Logic:
  1. Running + Ready          -> directly call upgrade.py
  2. Paused + PauseSucceed    -> resume, wait Running+Ready, call upgrade.py, re-pause
  3. Other states             -> skip

Usage:
  python3 batch_upgrade.py --kubeconfig /path/to/kubeconfig [options]

Options:
  --kubeconfig PATH        Path to kubeconfig file (required)
  --namespace NS           Namespace to search (default: all namespaces)
  --upgrade-script PATH    Path to upgrade.py (default: ./upgrade.py)
  --python PATH            Python interpreter for upgrade.py (default: python3)
  --concurrency N          Number of parallel workers (default: 5)
  --resume-timeout SEC     Timeout for waiting resume (default: 300)
  --pause-timeout SEC      Timeout for waiting re-pause (default: 300)
  --poll-interval SEC      Polling interval (default: 5)
  --dry-run                List matching sandboxes without executing upgrades
  --output-dir PATH        Directory for result files (default: ./batch_upgrade_results)
  --label LABEL            Label selector (default: agents.kruise.io/sandbox-claimed=true)
"""

import argparse
import csv
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime


# ---------------------------------------------------------------------------
# kubectl helpers
# ---------------------------------------------------------------------------

def kubectl(args, kubeconfig, timeout=30):
    """Run a kubectl command and return (returncode, stdout, stderr)."""
    cmd = ["kubectl", "--kubeconfig", kubeconfig] + args
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout.strip(), r.stderr.strip()
    except subprocess.TimeoutExpired:
        return 124, "", f"kubectl timed out after {timeout}s"
    except Exception as e:
        return 1, "", str(e)


def get_claimed_sandboxes(kubeconfig, namespace, label_selector):
    """Fetch all sandboxes matching the label selector. Returns list of dicts."""
    args = ["get", "sbx", "-o", "json"]
    if namespace:
        args += ["-n", namespace]
    else:
        args += ["--all-namespaces"]
    args += ["-l", label_selector]

    rc, out, err = kubectl(args, kubeconfig, timeout=120)
    if rc != 0:
        print(f"[ERROR] Failed to list sandboxes: {err}")
        sys.exit(1)

    data = json.loads(out)
    return data.get("items", [])


def get_sandbox(kubeconfig, namespace, name):
    """Get a single sandbox as JSON dict. Returns None if not found."""
    args = ["get", "sbx", name, "-o", "json", "-n", namespace]
    rc, out, err = kubectl(args, kubeconfig, timeout=30)
    if rc != 0:
        return None
    return json.loads(out)


def patch_sandbox(kubeconfig, namespace, name, patch):
    """Patch a sandbox with merge patch. Returns (success, message)."""
    args = [
        "patch", "sbx", name, "-n", namespace,
        "--type=merge", "-p", json.dumps(patch),
    ]
    rc, out, err = kubectl(args, kubeconfig, timeout=30)
    if rc != 0:
        return False, err
    return True, out


# ---------------------------------------------------------------------------
# status helpers
# ---------------------------------------------------------------------------

def get_condition(status, cond_type):
    """Return the condition dict for the given type, or None."""
    for c in status.get("conditions", []):
        if c.get("type") == cond_type:
            return c
    return None


def is_running_and_ready(sbx):
    """Check if sandbox is Running with Ready=True, reason=PodReady."""
    status = sbx.get("status", {})
    if status.get("phase") != "Running":
        return False
    cond = get_condition(status, "Ready")
    if cond is None:
        return False
    return cond.get("status") == "True" and cond.get("reason") == "PodReady"


def is_paused(sbx):
    """Check if sandbox is Paused with SandboxPaused=True (any reason)."""
    status = sbx.get("status", {})
    if status.get("phase") != "Paused":
        return False
    cond = get_condition(status, "SandboxPaused")
    if cond is None:
        return False
    return cond.get("status") == "True"


def describe_state(sbx):
    """Human-readable description of sandbox state for logging."""
    status = sbx.get("status", {})
    phase = status.get("phase", "Unknown")
    ready_cond = get_condition(status, "Ready")
    paused_cond = get_condition(status, "SandboxPaused")
    parts = [f"phase={phase}"]
    if ready_cond:
        parts.append(f"Ready={ready_cond.get('status')}/{ready_cond.get('reason')}")
    if paused_cond:
        parts.append(f"SandboxPaused={paused_cond.get('status')}/{paused_cond.get('reason')}")
    return ", ".join(parts)


# ---------------------------------------------------------------------------
# wait helpers
# ---------------------------------------------------------------------------

def wait_for_running_ready(kubeconfig, namespace, name, timeout, interval):
    """Poll until sandbox is Running+Ready. Returns (success, message)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        sbx = get_sandbox(kubeconfig, namespace, name)
        if sbx is None:
            return False, "sandbox disappeared while waiting for resume"
        if is_running_and_ready(sbx):
            return True, "Running+Ready"
        time.sleep(interval)
    return False, f"timeout after {timeout}s waiting for Running+Ready"


def wait_for_paused(kubeconfig, namespace, name, timeout, interval):
    """Poll until sandbox is Paused with SandboxPaused=True. Returns (success, message)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        sbx = get_sandbox(kubeconfig, namespace, name)
        if sbx is None:
            return False, "sandbox disappeared while waiting for re-pause"
        if is_paused(sbx):
            return True, "Paused+SandboxPaused=True"
        time.sleep(interval)
    return False, f"timeout after {timeout}s waiting for Paused+SandboxPaused=True"


# ---------------------------------------------------------------------------
# upgrade logic
# ---------------------------------------------------------------------------

def call_upgrade(python_bin, upgrade_script, sandbox_name, sandbox_namespace, e2b_domain, e2b_api_key):
    """Call upgrade.py for a single sandbox. Returns (success, output)."""
    try:
        env = os.environ.copy()
        env["E2B_DOMAIN"] = e2b_domain
        env["E2B_API_KEY"] = e2b_api_key
        r = subprocess.run(
            [python_bin, upgrade_script, "--name", sandbox_name, "-n", sandbox_namespace],
            capture_output=True, text=True, timeout=1800,  # 30 min max
            env=env,
        )
        output = r.stdout + r.stderr
        if r.returncode == 0:
            return True, output
        return False, output
    except subprocess.TimeoutExpired:
        return False, "upgrade.py timed out after 1800s"
    except Exception as e:
        return False, str(e)


def process_sandbox(sbx, opts):
    """
    Process a single sandbox according to the upgrade logic.
    Returns a result dict with keys: name, namespace, action, success, detail.
    """
    meta = sbx["metadata"]
    name = meta["name"]
    namespace = meta["namespace"]
    full_name = f"{namespace}/{name}"

    result = {
        "name": name,
        "namespace": namespace,
        "full_name": full_name,
        "action": "skip",
        "success": None,
        "failed_step": "",
        "detail": "",
        "upgrade_output": "",
        "state": describe_state(sbx),
    }

    # Case 1: Running + Ready -> direct upgrade
    if is_running_and_ready(sbx):
        result["action"] = "direct_upgrade"
        if opts.dry_run:
            result["success"] = True
            result["detail"] = "dry-run: would call upgrade.py"
            return result
        print(f"  [{full_name}] Running+Ready -> calling upgrade.py")
        ok, out = call_upgrade(opts.python, opts.upgrade_script, name, namespace,
                               opts.e2b_domain, opts.e2b_api_key)
        result["success"] = ok
        if not ok:
            result["failed_step"] = "upgrade"
            result["detail"] = f"upgrade failed: {out[-500:]}"
        else:
            result["upgrade_output"] = out[-500:]
            result["detail"] = "upgrade succeeded"
        return result

    # Case 2: Paused + SandboxPaused=True -> resume, upgrade, re-pause
    if is_paused(sbx):
        result["action"] = "resume_upgrade_pause"
        if opts.dry_run:
            result["success"] = True
            result["detail"] = "dry-run: would resume, upgrade, re-pause"
            return result

        print(f"  [{full_name}] Paused+SandboxPaused=True -> resuming...")
        ok, msg = patch_sandbox(kubeconfig=opts.kubeconfig, namespace=namespace,
                                name=name, patch={"spec": {"paused": False}})
        if not ok:
            result["success"] = False
            result["failed_step"] = "resume_patch"
            result["detail"] = f"resume patch failed: {msg}"
            return result

        # Wait for Running+Ready
        ok, msg = wait_for_running_ready(
            opts.kubeconfig, namespace, name,
            opts.resume_timeout, opts.poll_interval,
        )
        if not ok:
            result["success"] = False
            result["failed_step"] = "resume_wait"
            result["detail"] = f"resume wait failed: {msg}"
            return result

        print(f"  [{full_name}] Resumed -> calling upgrade.py")
        ok, out = call_upgrade(opts.python, opts.upgrade_script, name, namespace,
                               opts.e2b_domain, opts.e2b_api_key)
        if not ok:
            result["success"] = False
            result["failed_step"] = "upgrade"
            result["detail"] = f"upgrade failed: {out[-500:]}"
            return result

        # Re-pause after successful upgrade
        print(f"  [{full_name}] Upgrade done -> re-pausing...")
        ok2, msg2 = patch_sandbox(opts.kubeconfig, namespace=namespace,
                                  name=name, patch={"spec": {"paused": True}})
        if not ok2:
            result["success"] = False
            result["failed_step"] = "repause_patch"
            result["detail"] = f"upgrade succeeded but re-pause patch failed: {msg2}"
            return result

        # Wait for pause to complete
        ok2, msg2 = wait_for_paused(
            opts.kubeconfig, namespace, name,
            opts.pause_timeout, opts.poll_interval,
        )
        if not ok2:
            result["success"] = False
            result["failed_step"] = "repause_wait"
            result["detail"] = f"upgrade succeeded but re-pause wait failed: {msg2}"
            return result

        result["success"] = True
        result["upgrade_output"] = out[-500:]
        result["detail"] = "resume + upgrade + re-pause all succeeded"
        return result

    # Case 3: Other states -> skip
    result["action"] = "skip"
    result["success"] = None
    result["detail"] = f"skipped: {describe_state(sbx)}"
    return result


# ---------------------------------------------------------------------------
# result reporting
# ---------------------------------------------------------------------------

def write_results(results, output_dir):
    """Write results to CSV files and print summary."""
    os.makedirs(output_dir, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    success_list = [r for r in results if r["success"] is True]
    failure_list = [r for r in results if r["success"] is False]
    skip_list = [r for r in results if r["success"] is None]

    fieldnames = ["full_name", "namespace", "name", "action", "failed_step", "state", "detail", "upgrade_output"]

    # Always write all three category files (even if empty, for audit completeness)
    for label, items in [("success", success_list), ("failure", failure_list), ("skipped", skip_list)]:
        path = os.path.join(output_dir, f"{label}_{ts}.csv")
        with open(path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for r in items:
                writer.writerow({
                    "full_name": r["full_name"],
                    "namespace": r["namespace"],
                    "name": r["name"],
                    "action": r["action"],
                    "failed_step": r.get("failed_step", ""),
                    "state": r["state"],
                    "detail": r["detail"],
                    "upgrade_output": r.get("upgrade_output", ""),
                })
        print(f"  {label}: {len(items)} entries -> {path}")

    # Write combined file with status column for easy filtering/sorting
    combined_path = os.path.join(output_dir, f"all_{ts}.csv")
    with open(combined_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["status"] + fieldnames)
        writer.writeheader()
        for r in sorted(results, key=lambda x: x["full_name"]):
            status = "success" if r["success"] is True else ("failure" if r["success"] is False else "skipped")
            writer.writerow({
                "status": status,
                "full_name": r["full_name"],
                "namespace": r["namespace"],
                "name": r["name"],
                "action": r["action"],
                "failed_step": r.get("failed_step", ""),
                "state": r["state"],
                "detail": r["detail"],
                "upgrade_output": r.get("upgrade_output", ""),
            })
    print(f"  all: {len(results)} entries -> {combined_path}")

    # Print summary
    print("\n" + "=" * 60)
    print("BATCH UPGRADE SUMMARY")
    print("=" * 60)
    print(f"  Total processed:  {len(results)}")
    print(f"  Success:          {len(success_list)}")
    print(f"  Failure:          {len(failure_list)}")
    print(f"  Skipped:          {len(skip_list)}")
    print("=" * 60)

    if failure_list:
        # Group failures by failed_step
        print("\nFailure breakdown (by failed step):")
        seen = {}
        for r in failure_list:
            key = r.get("failed_step", "unknown") or "unknown"
            seen[key] = seen.get(key, 0) + 1
        for step, count in sorted(seen.items(), key=lambda x: -x[1]):
            print(f"  [{count:>4}] {step}")
        # Then list each failure with sandbox name
        print("\nFailure details:")
        for r in failure_list:
            print(f"  {r['full_name']}  step={r.get('failed_step', '')}  detail={r['detail'][:100]}")

    if skip_list:
        # Group skips by state
        print("\nSkip breakdown:")
        seen = {}
        for r in skip_list:
            key = r["state"]
            seen[key] = seen.get(key, 0) + 1
        for state, count in sorted(seen.items(), key=lambda x: -x[1]):
            print(f"  [{count:>4}] {state}")


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Batch upgrade claimed sandboxes")
    parser.add_argument("--kubeconfig", required=True, help="Path to kubeconfig")
    parser.add_argument("--namespace", default="", help="Namespace (default: all)")
    parser.add_argument("--upgrade-script", default="./upgrade.py", help="Path to upgrade.py")
    parser.add_argument("--python", default="python3", help="Python interpreter for upgrade.py")
    parser.add_argument("--concurrency", type=int, default=5, help="Parallel workers")
    parser.add_argument("--resume-timeout", type=int, default=300, help="Resume wait timeout (sec)")
    parser.add_argument("--pause-timeout", type=int, default=300, help="Re-pause wait timeout (sec)")
    parser.add_argument("--poll-interval", type=int, default=5, help="Polling interval (sec)")
    parser.add_argument("--dry-run", action="store_true", help="List without executing")
    parser.add_argument("--output-dir", default="./batch_upgrade_results", help="Output directory")
    parser.add_argument("--extra-labels", default="", help="Additional label selectors (e.g. 'key1=val1,key2=val2'). 'agents.kruise.io/sandbox-claimed=true' is always enforced.")
    parser.add_argument("--e2b-domain", required=True, help="E2B sandbox-manager domain")
    parser.add_argument("--e2b-api-key", required=True, help="E2B API key")
    opts = parser.parse_args()

    # Build full label selector: mandatory claimed label + optional extra labels
    mandatory_label = "agents.kruise.io/sandbox-claimed=true"
    if opts.extra_labels:
        opts.label_selector = f"{mandatory_label},{opts.extra_labels}"
    else:
        opts.label_selector = mandatory_label

    # Resolve upgrade script path
    opts.upgrade_script = os.path.abspath(opts.upgrade_script)
    if not os.path.isfile(opts.upgrade_script):
        print(f"[ERROR] upgrade.py not found: {opts.upgrade_script}")
        sys.exit(1)

    print(f"[1] Fetching sandboxes with label: {opts.label_selector}")
    if opts.namespace:
        print(f"    Namespace: {opts.namespace}")
    else:
        print(f"    Namespace: all")

    sandboxes = get_claimed_sandboxes(opts.kubeconfig, opts.namespace, opts.label_selector)
    print(f"    Found {len(sandboxes)} claimed sandboxes")

    if not sandboxes:
        print("[1] No sandboxes to process. Exiting.")
        return

    # Categorize for preview
    direct = [s for s in sandboxes if is_running_and_ready(s)]
    paused = [s for s in sandboxes if is_paused(s)]
    skipped = [s for s in sandboxes if not is_running_and_ready(s) and not is_paused(s)]
    print(f"    Running+Ready (direct upgrade): {len(direct)}")
    print(f"    Paused+SandboxPaused=True (resume first): {len(paused)}")
    print(f"    Other (skip): {len(skipped)}")

    if opts.dry_run:
        print("\n[DRY-RUN] No upgrades will be performed.")
        results = []
        for sbx in sandboxes:
            meta = sbx["metadata"]
            results.append({
                "name": meta["name"],
                "namespace": meta["namespace"],
                "full_name": f"{meta['namespace']}/{meta['name']}",
                "action": "direct_upgrade" if is_running_and_ready(sbx) else
                          ("resume_upgrade_pause" if is_paused(sbx) else "skip"),
                "success": True,
                "failed_step": "",
                "detail": "dry-run",
                "upgrade_output": "",
                "state": describe_state(sbx),
            })
        write_results(results, opts.output_dir)
        return

    print(f"\n[2] Processing with concurrency={opts.concurrency}")
    print(f"    Upgrade script: {opts.upgrade_script}")
    print(f"    Python: {opts.python}")
    print()

    results = []
    completed = 0
    total = len(sandboxes)

    with ThreadPoolExecutor(max_workers=opts.concurrency) as executor:
        future_map = {
            executor.submit(process_sandbox, sbx, opts): sbx
            for sbx in sandboxes
        }
        for future in as_completed(future_map):
            sbx = future_map[future]
            try:
                result = future.result()
            except Exception as e:
                meta = sbx["metadata"]
                result = {
                    "name": meta["name"],
                    "namespace": meta["namespace"],
                    "full_name": f"{meta['namespace']}/{meta['name']}",
                    "action": "error",
                    "success": False,
                    "failed_step": "exception",
                    "detail": f"exception: {e}",
                    "upgrade_output": "",
                    "state": describe_state(sbx),
                }
            results.append(result)
            completed += 1
            status_icon = "OK" if result["success"] is True else ("FAIL" if result["success"] is False else "SKIP")
            print(f"  [{completed}/{total}] {status_icon} {result['full_name']} ({result['action']})")

    print(f"\n[3] Writing results to {opts.output_dir}")
    write_results(results, opts.output_dir)


if __name__ == "__main__":
    main()
