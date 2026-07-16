#!/usr/bin/env python3
"""Sandbox lifecycle diagnosis tool.

Queries audit logs and controller logs for a single sandbox,
builds a unified timeline grouped by lifecycle rounds,
and detects anomalies based on time thresholds.

Reference: acs-sandbox-lifecycle.md (same directory)
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import unicodedata
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

ALI_BIN = os.environ.get("ALI_BIN", shutil.which("ali") or os.path.expanduser("~/go/bin/ali"))
PAGE_SIZE = 100

# ── Cluster info cache ──────────────────────────────────────────────────

_cluster_info_cache = {}


def get_cluster_info(cluster_id):
    """Detect cluster type (ACK/ACS) and region.

    ACS clusters store SLS data in 'meta-k8s-log-cn-<region>' project,
    while ACK clusters use 'acs-meta-k8s-log-cn-<region>' (via ali cs).
    """
    if cluster_id in _cluster_info_cache:
        return _cluster_info_cache[cluster_id]

    info = {"type": "ACK", "region": None, "scene": None}
    try:
        result = subprocess.run(
            [ALI_BIN, "cs", cluster_id],
            capture_output=True, text=True, timeout=30,
        )
        for line in result.stdout.split("\n"):
            if "集群场景:" in line or "集群场景:\t" in line:
                scene = line.split("\t")[-1].strip()
                info["scene"] = scene
                if scene.lower() == "acs":
                    info["type"] = "ACS"
            if "地域:" in line or "地域:\t" in line:
                info["region"] = line.split("\t")[-1].strip()
            if "元集群ID:" in line or "元集群ID:\t" in line:
                info["meta_cluster_id"] = line.split("\t")[-1].strip()
    except Exception:
        pass

    _cluster_info_cache[cluster_id] = info
    return info


def is_acs_cluster(cluster_id):
    return get_cluster_info(cluster_id)["type"] == "ACS"


def get_sls_project(cluster_id):
    """Return the SLS project name for the cluster's region."""
    info = get_cluster_info(cluster_id)
    region = info.get("region", "cn-hangzhou")
    if info["type"] == "ACS":
        return f"meta-k8s-log-{region}"
    return f"acs-meta-k8s-log-{region}"

# ── Event types ──────────────────────────────────────────────────────────

# Controller log events
CREATE = "CREATE"
PAUSE_TRIGGERED = "PAUSE_TRIGGERED"
PATCH_PAUSE = "PATCH_PAUSE"
PAUSE_SUCCESS = "PAUSE_SUCCESS"
PAUSING = "PAUSING"
RESUME_PATCH = "RESUME_PATCH"
REMOVE_PAUSE = "REMOVE_PAUSE"
AVAILABLE = "AVAILABLE"
DELETE_RESERVE = "DELETE_RESERVE"
RELEASE_DELETE = "RELEASE_DELETE"
DELETE = "DELETE"
REMOVE_FINALIZER = "REMOVE_FINALIZER"
RESUME_MISMATCH = "RESUME_MISMATCH"
STATUS_UPDATE = "STATUS_UPDATE"
PHASE_STARTED = "PHASE_STARTED"
PHASE_FINISHED = "PHASE_FINISHED"
DELETE_STARTED = "DELETE_STARTED"
DELETE_FINISHED = "DELETE_FINISHED"
RESUME_COMPLETE = "RESUME_COMPLETE"
POST_INIT_FAIL = "POST_INIT_FAIL"
ERROR = "ERROR"
CSI_MOUNT_FAIL = "CSI_MOUNT_FAIL"
CSI_MOUNT_SUCCESS = "CSI_MOUNT_SUCCESS"
CREATE_FAILED = "CREATE_FAILED"
RECONCILE_START = "RECONCILE_START"
CTRL_INIT = "CTRL_INIT"
POD_NOT_RESUMED = "POD_NOT_RESUMED"
INPLACE_UPDATE_STARTED = "INPLACE_UPDATE_STARTED"
INPLACE_UPDATE_SUCCEEDED = "INPLACE_UPDATE_SUCCEEDED"
INPLACE_UPDATE_FAILED = "INPLACE_UPDATE_FAILED"
INPLACE_UPDATE_NOT_COMPLETED = "INPLACE_UPDATE_NOT_COMPLETED"
IMAGE_MISMATCH = "IMAGE_MISMATCH"
RECONCILE_END = "RECONCILE_END"
# Upgrade lifecycle events (triggered by SandboxUpdateOps)
UPGRADE_APPLY_PATCH = "UPGRADE_APPLY_PATCH"
UPGRADE_PRE_RESULT = "UPGRADE_PRE_RESULT"
UPGRADE_PRE_DONE = "UPGRADE_PRE_DONE"
UPGRADE_POD_PROGRESS = "UPGRADE_POD_PROGRESS"
UPGRADE_POD_DONE = "UPGRADE_POD_DONE"
UPGRADE_POD_FAILED = "UPGRADE_POD_FAILED"
UPGRADE_POST_RESULT = "UPGRADE_POST_RESULT"
UPGRADE_POST_DONE = "UPGRADE_POST_DONE"
UPGRADE_POST_FAILED = "UPGRADE_POST_FAILED"
CTRL_OTHER = "CTRL_OTHER"

# Claim lifecycle events
CLAIM_PICKED = "CLAIM_PICKED"
CLAIM_LOCKING = "CLAIM_LOCKING"
CLAIM_LOCKED = "CLAIM_LOCKED"
CLAIM_WAIT_READY = "CLAIM_WAIT_READY"
CLAIM_READY = "CLAIM_READY"
CLAIM_SUCCESS = "CLAIM_SUCCESS"
CLAIM_RESULT = "CLAIM_RESULT"

# Audit log events
AUDIT_POD_CREATE = "AUDIT_POD_CREATE"
AUDIT_POD_DELETE = "AUDIT_POD_DELETE"
AUDIT_POD_PATCH = "AUDIT_POD_PATCH"
AUDIT_POD_UPDATE = "AUDIT_POD_UPDATE"
AUDIT_SBX_CREATE = "AUDIT_SBX_CREATE"
AUDIT_SBX_DELETE = "AUDIT_SBX_DELETE"
AUDIT_SBX_UPDATE_SPEC = "AUDIT_SBX_UPDATE_SPEC"
AUDIT_SBX_UPDATE_STATUS = "AUDIT_SBX_UPDATE_STATUS"
AUDIT_SBX_PATCH = "AUDIT_SBX_PATCH"
AUDIT_OTHER = "AUDIT_OTHER"

EVENT_LABELS = {
    CREATE: "create pod success",
    PAUSE_TRIGGERED: "sandbox pause time reached",
    PATCH_PAUSE: "patch pod paused annotations success",
    PAUSE_SUCCESS: "SandboxPaused=True",
    PAUSING: "sandbox is pausing",
    RESUME_PATCH: "resume and patch pod success with hibernate",
    REMOVE_PAUSE: "remove pod paused annotations success",
    AVAILABLE: "phase=Running, Ready=True",
    DELETE_RESERVE: "Delete pod and reserve instance success",
    RELEASE_DELETE: "pod is released, and delete it",
    DELETE: "delete pod success",
    REMOVE_FINALIZER: "remove sandbox finalizer success",
    RESUME_MISMATCH: "resume stage mismatch",
    STATUS_UPDATE: "update sandbox status",
    PHASE_STARTED: "Sandbox phase started",
    PHASE_FINISHED: "Sandbox phase finished",
    DELETE_STARTED: "Sandbox Delete started",
    DELETE_FINISHED: "Sandbox Delete finished",
    RESUME_COMPLETE: "phase=Running, Ready=True, SandboxResumed=True",
    POST_INIT_FAIL: "post-resume initialization failed",
    ERROR: "ERROR",
    CSI_MOUNT_FAIL: "CSI mount failed",
    CSI_MOUNT_SUCCESS: "CSI mount success",
    CREATE_FAILED: "create pod failed",
    RECONCILE_START: "reconcile started",
    CTRL_INIT: "patch hash/finalizer success",
    POD_NOT_RESUMED: "pod not resumed yet, waiting",
    AUDIT_POD_CREATE: "Pod created",
    AUDIT_POD_DELETE: "Pod deleted",
    AUDIT_POD_PATCH: "Pod patched",
    AUDIT_POD_UPDATE: "Pod updated",
    AUDIT_SBX_CREATE: "Sandbox created",
    AUDIT_SBX_DELETE: "Sandbox deleted",
    AUDIT_SBX_UPDATE_SPEC: "Sandbox spec updated",
    AUDIT_SBX_UPDATE_STATUS: "Sandbox status updated",
    AUDIT_SBX_PATCH: "Sandbox patched",
    INPLACE_UPDATE_STARTED: "InplaceUpdate started",
    INPLACE_UPDATE_SUCCEEDED: "InplaceUpdate succeeded",
    INPLACE_UPDATE_FAILED: "InplaceUpdate failed",
    INPLACE_UPDATE_NOT_COMPLETED: "inplace update not completed yet",
    IMAGE_MISMATCH: "init container image mismatch",
    RECONCILE_END: "reconcile finished",
    UPGRADE_APPLY_PATCH: "Applying patch to sandbox",
    UPGRADE_PRE_RESULT: "preUpgrade result",
    UPGRADE_PRE_DONE: "preUpgrade completed",
    UPGRADE_POD_PROGRESS: "UpgradePod step in progress",
    UPGRADE_POD_DONE: "UpgradePod step completed",
    UPGRADE_POD_FAILED: "UpgradePod step failed",
    UPGRADE_POST_RESULT: "postUpgrade result",
    UPGRADE_POST_DONE: "postUpgrade completed",
    UPGRADE_POST_FAILED: "postUpgrade failed",
    CLAIM_PICKED: "sandbox picked",
    CLAIM_LOCKING: "locking sandbox via update",
    CLAIM_LOCKED: "sandbox locked",
    CLAIM_WAIT_READY: "should wait for sandbox ready",
    CLAIM_READY: "sandbox is ready (claim)",
    CLAIM_SUCCESS: "Successfully claimed sandbox",
    CLAIM_RESULT: "try claim sandbox result",
}

# Lifecycle round types
ROUND_CREATE = "Create"
ROUND_PAUSE = "Pause"
ROUND_RESUME = "Resume"
ROUND_DELETE = "Delete"
ROUND_UPGRADE = "Upgrade"
ROUND_INPLACE_UPDATE = "InplaceUpdate"
ROUND_CLAIM = "Claim"

DEFAULT_THRESHOLDS = {
    ROUND_CREATE: 30,
    ROUND_PAUSE: 10,
    ROUND_RESUME: 30,
    ROUND_DELETE: 30,
    ROUND_CLAIM: 60,
    ROUND_INPLACE_UPDATE: 30,
    ROUND_UPGRADE: 120,
}


# ── Utilities ──────────────────────────────────────────────────────────

def parse_duration_to_seconds(duration_str):
    """Convert duration like '15m', '1h', '24h', '7d' to seconds."""
    m = re.match(r'^(\d+)([smhd])$', duration_str)
    if not m:
        return 86400  # default 24h
    val, unit = int(m.group(1)), m.group(2)
    if unit == "s":
        return val
    if unit == "m":
        return val * 60
    if unit == "h":
        return val * 3600
    return val * 86400


def normalize_duration(duration_str):
    """Normalize duration to hours format for CLI compatibility.

    ali cs sls/audit --since only accepts Go duration format (e.g. 168h),
    not shorthand like 7d.
    """
    m = re.match(r'^(\d+)([smhd])$', duration_str)
    if not m:
        return duration_str
    val, unit = int(m.group(1)), m.group(2)
    if unit == "d":
        return f"{val * 24}h"
    return duration_str


def _display_width(s):
    """Display width accounting for CJK double-width characters."""
    w = 0
    for c in str(s):
        if unicodedata.east_asian_width(c) in ('W', 'F'):
            w += 2
        else:
            w += 1
    return w


def fmt_table(headers, rows, alignments=None):
    """Format a markdown-style table with auto column widths."""
    if not rows:
        return ""
    cols = len(headers)
    if not alignments:
        alignments = ["l"] * cols
    widths = [_display_width(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], _display_width(cell))

    def pad(s, width, align):
        s = str(s)
        diff = width - _display_width(s)
        if align == "r":
            return " " * max(0, diff) + s
        return s + " " * max(0, diff)

    def fmt_row(cells):
        parts = [pad(cell, widths[i], alignments[i]) for i, cell in enumerate(cells)]
        return "| " + " | ".join(parts) + " |"

    def sep_row():
        parts = []
        for i in range(cols):
            if alignments[i] == "r":
                parts.append("-" * (widths[i] - 1) + ":")
            else:
                parts.append("-" * widths[i])
        return "| " + " | ".join(parts) + " |"

    lines = [fmt_row(headers), sep_row()]
    for row in rows:
        lines.append(fmt_row(row))
    return "\n".join(lines)


# ── Query helpers ────────────────────────────────────────────────────────

def run_audit_query(cluster_id, duration, query):
    """Run audit query and return raw output as a single string.

    Uses 'ali cs audit' for all cluster types (ACK and ACS), since ali cs
    correctly maps ACS clusters to the acs-meta-k8s-log SLS project.
    """
    all_output = []
    page = 0
    while True:
        page += 1
        cmd = [
            ALI_BIN, "cs", cluster_id, "audit",
            "--page-size", str(PAGE_SIZE),
            "--page", str(page),
            "--since", duration,
            query,
        ]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
            output = result.stdout
        except subprocess.TimeoutExpired:
            print(f"[WARN] Audit query timed out (page {page})", file=sys.stderr)
            break

        all_output.append(output)

        # Check if we got a full page (rough heuristic: count record separators)
        record_count = output.count("\nverb: ")
        if record_count < PAGE_SIZE:
            break

    return "\n".join(all_output)


def parse_audit_records(raw_output):
    """Parse multi-line KV output from ali cs audit into list of dicts.

    Format: records separated by empty lines, each record has:
    - First line: <RFC3339 timestamp> <source IP>
    - Subsequent lines: key: value
    - Footer: Progress: Complete, ...
    - Header: ali sls ...
    """
    records = []
    # Split into blocks by empty lines
    blocks = re.split(r'\n\s*\n', raw_output)

    for block in blocks:
        block = block.strip()
        if not block:
            continue
        # Skip header and footer lines
        if block.startswith("ali sls ") or block.startswith("Progress:"):
            continue

        lines = block.split("\n")
        record = {}
        for line in lines:
            # Skip the header timestamp line (e.g., "2026-06-04T13:27:53+08:00 7.0.0.112")
            if re.match(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}\s+\S+$', line):
                continue
            # Skip __tag__ metadata lines
            if line.startswith("__tag__:") or line.startswith("__topic__"):
                continue
            # Skip Progress footer
            if line.startswith("Progress:"):
                continue
            # Skip ali sls header
            if line.startswith("ali sls "):
                continue
            # Parse key: value
            m = re.match(r'^([a-zA-Z_][a-zA-Z0-9_]*)\s*:\s*(.*)', line)
            if m:
                key = m.group(1)
                value = m.group(2).strip()
                # Try JSON parsing for known JSON fields
                if key in ("objectRef", "user", "responseStatus"):
                    try:
                        record[key] = json.loads(value)
                    except (json.JSONDecodeError, TypeError):
                        record[key] = value
                elif key in ("requestObject", "responseObject"):
                    # Store raw string, parse on demand (can be very large)
                    record[key] = value
                else:
                    record[key] = value

        if record.get("verb") and record.get("requestReceivedTimestamp"):
            records.append(record)

    return records


def _refresh_sls_auth(cluster_id):
    """Refresh SLS auth for ACS clusters via meta cluster."""
    info = get_cluster_info(cluster_id)
    meta_id = info.get("meta_cluster_id")
    if not meta_id:
        return False
    try:
        result = subprocess.run(
            [ALI_BIN, "cs", meta_id, "sls", "agent-sandbox-controller",
             "--page-size", "1", "--since", "1h", "*"],
            capture_output=True, text=True, timeout=30,
        )
        return "sls login success" in result.stderr or "sls login success" in result.stdout
    except Exception:
        return False


def run_sls_query(cluster_id, duration, query):
    """Run controller SLS query with pagination.

    Uses 'ali cs sls' for all cluster types (ACK and ACS), since ali cs
    correctly maps ACS clusters to the acs-meta-k8s-log SLS project and
    meta-container-stdout logstore.
    Auto-refreshes auth via meta cluster on first auth failure (ACS only).

    Returns list of (sls_time, content) tuples where sls_time is the
    _time_ field from SLS metadata (ISO 8601) and content is the log line.
    Also extracts _image_name_ from the first page to determine controller version.
    """
    all_lines = []
    auth_retried = False
    page = 0
    _sls_image_name = None
    while True:
        page += 1
        cmd = [
            ALI_BIN, "cs", cluster_id, "sls", "agent-sandbox-controller",
            "--page-size", str(PAGE_SIZE),
            "--page", str(page),
            "--since", duration,
            query,
        ]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
            output = result.stdout
            combined = output + result.stderr
        except subprocess.TimeoutExpired:
            print(f"[WARN] SLS query timed out (page {page})", file=sys.stderr)
            break

        if "fedaration failed" in combined or "please login" in combined:
            if not auth_retried and is_acs_cluster(cluster_id):
                auth_retried = True
                print("[INFO] SLS auth expired, refreshing via meta cluster...",
                      file=sys.stderr)
                if _refresh_sls_auth(cluster_id):
                    print("[INFO] SLS auth refreshed, retrying query.",
                          file=sys.stderr)
                    page -= 1
                    continue
                else:
                    print(
                        f"[WARN] Auto-refresh failed. To authenticate manually, run:\n"
                        f"    ali cs {get_cluster_info(cluster_id).get('meta_cluster_id', '<meta-cluster-id>')} "
                        f"sls agent-sandbox-controller --since 1h --page-size 1 '*'\n"
                        f"  Continuing with audit-only data (no controller logs).\n",
                        file=sys.stderr,
                    )
            elif not auth_retried:
                print(
                    f"[WARN] SLS auth expired. Run:\n"
                    f"    ali cs {cluster_id} sls agent-sandbox-controller "
                    f"--since 1h --page-size 1 '*'\n"
                    f"  Continuing with audit-only data.\n",
                    file=sys.stderr,
                )
            return all_lines

        page_lines = []
        current_time = None
        for line in output.split("\n"):
            if line.startswith("_time_: "):
                current_time = line[8:].strip()
            elif line.startswith("content: "):
                page_lines.append((current_time, line[9:]))
                current_time = None
            elif line.startswith("_image_name_: ") and _sls_image_name is None:
                _sls_image_name = line[14:].strip()
        all_lines.extend(page_lines)
        if len(page_lines) < PAGE_SIZE:
            break

    return all_lines, _sls_image_name


def query_sandbox_phase(cluster_id, sandbox_name):
    """Query sandbox CR's current phase via kubectl through ali cs shell.

    Returns (phase, None) where phase is e.g. 'Resuming'.
    Returns (None, None) if the query fails.
    """
    try:
        result = subprocess.run(
            [ALI_BIN, "cs", cluster_id, "shell",
             f"kubectl get sandbox {sandbox_name} -n default -o jsonpath='{{.status.phase}}'"],
            capture_output=True, text=True, timeout=30,
        )
        # ali cs shell appends "exit" to the output; search for known phase values
        combined = result.stdout + result.stderr
        for known in ("Resuming", "Creating", "Upgrading", "Running", "Available",
                      "Paused", "Deleting", "Terminating", "Pending", "Failed"):
            if known in combined:
                return known, None
    except Exception:
        pass
    return None, None


# ── Controller log parsing ───────────────────────────────────────────────

def classify_message(msg):
    """Classify a controller log message."""
    m = msg.lower()
    if "sandbox phase started" in m:
        return PHASE_STARTED
    if "sandbox phase finished" in m:
        return PHASE_FINISHED
    if "sandbox delete started" in m:
        return DELETE_STARTED
    if "sandbox delete finished" in m:
        return DELETE_FINISHED
    if "create pod failed" in m:
        return CREATE_FAILED
    if "create pod success" in m or "create pod succe" in m:
        return CREATE
    if "sandbox pause time reached" in m:
        return PAUSE_TRIGGERED
    if "resume and patch pod success with hibernate" in m:
        return RESUME_PATCH
    if "delete pod and reserve instance" in m:
        return DELETE_RESERVE
    if "pod is released, and delete it" in m:
        return RELEASE_DELETE
    if "pod is released during setpause" in m:
        return RELEASE_DELETE
    if "delete pod success" in m:
        return DELETE
    if "remove sandbox finalizer success" in m:
        return REMOVE_FINALIZER
    if "resume stage mismatch" in m or "delete pod to resume again" in m:
        return RESUME_MISMATCH
    if "patch pod paused annotations success" in m:
        return PATCH_PAUSE
    if "remove pod paused annotations success" in m:
        return REMOVE_PAUSE
    if "sandbox is pausing" in m:
        return PAUSING
    if "pod not resumed yet" in m:
        return POD_NOT_RESUMED
    if "post-resume initialization failed" in m or "post-upgrade initialization failed" in m:
        return POST_INIT_FAIL
    if "failed to run command" in m or "command failed" in m:
        return ERROR
    if "execute csi mount command" in m:
        return CSI_MOUNT_SUCCESS
    if "recsimount completed" in m:
        return CSI_MOUNT_SUCCESS
    if "will re-mount csi storage" in m:
        return CSI_MOUNT_SUCCESS
    if "update sandbox status success" in m:
        return STATUS_UPDATE
    if "reconcile started" in m or "began to process sandbox for reconcile" in m:
        return RECONCILE_START
    if "patch sandbox hash annotations and finalizer success" in m:
        return CTRL_INIT
    # Claim lifecycle events
    if "sandbox picked" in m:
        return CLAIM_PICKED
    if "locking existing sandbox" in m:
        return CLAIM_LOCKING
    if "sandbox locked" in m:
        return CLAIM_LOCKED
    if "should wait for sandbox ready" in m:
        return CLAIM_WAIT_READY
    if "successfully claimed sandbox" in m:
        return CLAIM_SUCCESS
    if "try claim sandbox result" in m:
        return CLAIM_RESULT
    if "inplace update pod success" in m:
        return INPLACE_UPDATE_STARTED
    if "inplace update pod failed" in m:
        return INPLACE_UPDATE_FAILED
    if "pod container image inplace update is not completed yet" in m:
        return INPLACE_UPDATE_NOT_COMPLETED
    if "pod resize resources are not applied yet" in m:
        return INPLACE_UPDATE_NOT_COMPLETED
    if "sandbox is ready" in m and "cost=" in m:
        return CLAIM_READY
    # Stuck reconcile patterns (controller waiting for external condition)
    if "init container image mismatch" in m:
        return IMAGE_MISMATCH
    if "reconcile finished" in m:
        return RECONCILE_END
    # Upgrade lifecycle events (triggered by SandboxUpdateOps)
    if "applying patch to sandbox" in m:
        return UPGRADE_APPLY_PATCH
    if "preupgrade result" in m:
        return UPGRADE_PRE_RESULT
    if "preupgrade completed" in m:
        return UPGRADE_PRE_DONE
    if "upgradepod step in progress" in m:
        return UPGRADE_POD_PROGRESS
    if "upgradepod step completed" in m:
        return UPGRADE_POD_DONE
    if "upgradepod step failed" in m:
        return UPGRADE_POD_FAILED
    if "postupgrade result" in m:
        return UPGRADE_POST_RESULT
    if "postupgrade completed" in m:
        return UPGRADE_POST_DONE
    if "postupgrade failed" in m:
        return UPGRADE_POST_FAILED
    return CTRL_OTHER


def _parse_status_json(line):
    """Extract and parse the status JSON from a controller status update log.

    Handles multiple klog formats:
      1. status="{\"phase\":\"Running\",...}"  (klog key=value)
      2. "status": "{\"phase\":\"Running\",...}"  (JSON-like)
      3. "status", "{\"phase\":\"Running\",...}"  (klog structured field)
    """
    # Pattern 1: status="{...}" (klog key=value format, most common)
    m = re.search(r'status="(\{.*?\})"', line)
    if m:
        raw = m.group(1).replace('\\"', '"')
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            pass

    # Pattern 2: "status": "{...}" (JSON-like)
    m = re.search(r'"status":\s*"(\{.*?\})"', line)
    if m:
        raw = m.group(1).replace('\\"', '"')
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            pass

    # Pattern 3: "status", "{...}" (klog structured field)
    m = re.search(r'"status",\s*"(\{.*?\})"', line)
    if m:
        raw = m.group(1).replace('\\"', '"')
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            pass

    return None


def _find_condition(status_dict, cond_type):
    """Find a condition by type in parsed status dict."""
    if not status_dict:
        return None
    for c in status_dict.get("conditions", []):
        if c.get("type") == cond_type:
            return c
    return None


def _is_available(line):
    """Check for phase=Running AND Ready=True condition."""
    status = _parse_status_json(line)
    if status:
        if status.get("phase") != "Running":
            return False
        ready = _find_condition(status, "Ready")
        return ready is not None and ready.get("status") == "True"
    # Fallback: regex (handles escaped quotes from klog format)
    return (
        bool(re.search(r'\\?"phase\\?"\s*:\\?\s*\\?"Running\\?"', line))
        and bool(re.search(r'\\?"type\\?"\s*:\\?\s*\\?"Ready\\?"[^}]*\\?"status\\?"\s*:\\?\s*\\?"True\\?"', line))
    )


def _is_pause_success(line):
    """Check for SandboxPaused condition Status=True."""
    status = _parse_status_json(line)
    if status:
        paused = _find_condition(status, "SandboxPaused")
        return paused is not None and paused.get("status") == "True"
    # Fallback: regex (handles escaped quotes from klog format)
    return bool(re.search(
        r'\\?"type\\?"\s*:\\?\s*\\?"SandboxPaused\\?"[^}]*\\?"status\\?"\s*:\\?\s*\\?"True\\?"', line
    ))


def _is_resume_complete(line):
    """Check for phase=Running AND Ready=True AND SandboxResumed=True."""
    status = _parse_status_json(line)
    if status:
        if status.get("phase") != "Running":
            return False
        ready = _find_condition(status, "Ready")
        resumed = _find_condition(status, "SandboxResumed")
        return (ready is not None and ready.get("status") == "True" and
                resumed is not None and resumed.get("status") == "True")
    # Fallback: regex
    return (
        bool(re.search(r'\\?"phase\\?"\s*:\\?\s*\\?"Running\\?"', line))
        and bool(re.search(r'\\?"type\\?"\s*:\\?\s*\\?"Ready\\?"[^}]*\\?"status\\?"\s*:\\?\s*\\?"True\\?"', line))
        and bool(re.search(r'\\?"type\\?"\s*:\\?\s*\\?"SandboxResumed\\?"[^}]*\\?"status\\?"\s*:\\?\s*\\?"True\\?"', line))
    )


def _extract_status_detail(line):
    """Extract key status fields from status update log."""
    status = _parse_status_json(line)
    if status:
        details = []
        phase = status.get("phase")
        if phase:
            details.append(f"phase={phase}")

        for cond_type in ("Ready", "SandboxPaused", "SandboxResumed", "RuntimeInitialized", "InplaceUpdate", "Upgrading"):
            cond = _find_condition(status, cond_type)
            if cond:
                s = cond.get("status", "?")
                reason = cond.get("reason", "")
                label = f"{cond_type}={s}"
                if reason:
                    label += f"/{reason}"
                msg = cond.get("message", "")
                if msg and cond_type in ("InplaceUpdate", "Upgrading"):
                    truncated = msg[:200] + "..." if len(msg) > 200 else msg
                    label += f": {truncated}"
                details.append(label)

        return ", ".join(details) if details else None

    # Fallback: regex-based extraction (handles escaped quotes from klog)
    details = []
    for phase in ("Running", "Paused", "Resuming", "Upgrading", "Pending"):
        if re.search(rf'\\?"phase\\?"\s*:\\?\s*\\?"{phase}\\?"', line):
            details.append(f"phase={phase}")
            break

    for cond in ("Ready", "SandboxPaused", "SandboxResumed", "InplaceUpdate", "Upgrading"):
        cm = re.search(
            rf'\\?"type\\?"\s*:\\?\s*\\?"{cond}\\?"[^}}]*\\?"status\\?"\s*:\\?\s*\\?"(\w+)\\?"', line
        )
        if cm:
            details.append(f"{cond}={cm.group(1)}")

    return ", ".join(details) if details else None


def _extract_pod_condition_from_ctrl(line):
    """Extract Pod condition info (ContainersResumed/ContainersPaused) from controller log.

    Controller logs use Go struct format:
      resumedCondition="&PodCondition{Type:ContainersResumed,Status:False,...,Reason:Resuming,...}"
    """
    parts = []
    for cond_key in ("resumedCondition", "pausedCondition"):
        m = re.search(rf'{cond_key}="([^"]*)"', line)
        if not m:
            continue
        raw = m.group(1)
        ctype = ""
        cstatus = ""
        reason = ""
        tm = re.search(r'Type:(\w+)', raw)
        if tm:
            ctype = tm.group(1)
        sm = re.search(r'Status:(\w+)', raw)
        if sm:
            cstatus = sm.group(1)
        rm = re.search(r'Reason:(\w+)', raw)
        if rm:
            reason = rm.group(1)
        if ctype:
            label = f"{ctype}={cstatus}"
            if reason:
                label += f"({reason})"
            parts.append(label)
    return ", ".join(parts) if parts else None


def _extract_error_detail(line):
    """Extract error message from a controller error log line."""
    # Handle escaped quotes inside the error string
    m = re.search(r'"error"[,:]\s*"((?:[^"\\]|\\.)*)"', line)
    if m:
        err = m.group(1).replace('\\"', '"').replace('\\n', ' ')
        if len(err) > 120:
            err = err[:120] + "..."
        return err
    return None


def parse_ctrl_line(line, sls_time=None):
    """Parse a controller log line.

    Args:
        line: The content of the controller log line.
        sls_time: Optional ISO 8601 timestamp from SLS _time_ field,
                  used as primary timestamp source.
    """
    parts = line.split("\t")
    ts = None
    message = line

    # Primary: use SLS _time_ metadata (always has full date+time)
    if sls_time:
        try:
            ts = datetime.fromisoformat(sls_time)
        except (ValueError, TypeError):
            pass

    if len(parts) >= 3:
        # Fallback: try inline ISO timestamp from controller-runtime format
        if ts is None:
            ts_str = parts[0].strip()
            try:
                ts = datetime.fromisoformat(ts_str)
            except (ValueError, TypeError):
                pass

        if len(parts) >= 5 and " " not in parts[2].strip():
            message = parts[3].strip()
        else:
            message = parts[2].strip()
    else:
        m = re.match(r'^[EIWD]\d{4}\s+(\d{2}:\d{2}:\d{2})\.\d+', line)
        if m:
            message = line

    event_type = classify_message(message)
    detail = None

    if event_type == STATUS_UPDATE:
        detail = _extract_status_detail(line)
        if _is_resume_complete(line):
            event_type = RESUME_COMPLETE
        elif _is_available(line):
            event_type = AVAILABLE
        elif _is_pause_success(line):
            event_type = PAUSE_SUCCESS

    if event_type == PHASE_STARTED:
        pm = re.search(r'phase[=:]\s*"?(\w+)"?', line, re.IGNORECASE)
        if pm:
            detail = f"phase={pm.group(1)}"

    if event_type == ERROR:
        action_m = re.search(r'"action":\s*"([^"]+)"', line)
        if action_m and action_m.group(1) == "csiMount":
            event_type = CSI_MOUNT_FAIL
            err_m = re.search(r'"error":\s*"([^"]*)"', line)
            detail = err_m.group(1) if err_m else "CSI mount error"

    if event_type == CSI_MOUNT_SUCCESS:
        driver_m = re.search(r'"driverName":\s*"([^"]*)"', line)
        cost_m = re.search(r'"mountCost":\s*"([^"]*)"', line)
        count_m = re.search(r'"count":\s*(\d+)', line)
        cost_total_m = re.search(r'"costTime":\s*"([^"]*)"', line)
        parts = []
        if driver_m:
            parts.append(f"driver={driver_m.group(1)}")
        if cost_m:
            parts.append(f"cost={cost_m.group(1)}")
        if count_m:
            parts.append(f"count={count_m.group(1)}")
        if cost_total_m:
            parts.append(f"totalCost={cost_total_m.group(1)}")
        detail = ", ".join(parts) if parts else "CSI mount"

    if event_type == POD_NOT_RESUMED:
        detail = _extract_pod_condition_from_ctrl(line)

    if event_type == CREATE_FAILED:
        detail = _extract_error_detail(line)

    # Claim event detail extraction
    if event_type == CLAIM_PICKED:
        parts = []
        sandbox_m = re.search(r'sandbox="([^"]+)"', line)
        locktype_m = re.search(r'lockType="(\w+)"', line)
        if sandbox_m:
            parts.append(f"sandbox={sandbox_m.group(1)}")
        if locktype_m:
            parts.append(f"lockType={locktype_m.group(1)}")
        detail = ", ".join(parts) if parts else None

    if event_type == CLAIM_LOCKED:
        cost_m = re.search(r'cost="([\d.]+\w*)"', line)
        type_m = re.search(r'type="(\w+)"', line)
        parts = []
        if cost_m:
            parts.append(f"cost={cost_m.group(1)}")
        if type_m:
            parts.append(f"type={type_m.group(1)}")
        detail = ", ".join(parts) if parts else None

    if event_type == INPLACE_UPDATE_STARTED:
        revision_m = re.search(r'revision="(\w+)"', line)
        resize_m = re.search(r'hasResizeBody="(\w+)"', line)
        parts = []
        if revision_m:
            parts.append(f"revision={revision_m.group(1)}")
        if resize_m:
            parts.append(f"hasResizeBody={resize_m.group(1)}")
        detail = ", ".join(parts) if parts else None

    # Upgrade event detail extraction
    if event_type in (UPGRADE_PRE_RESULT, UPGRADE_POST_RESULT):
        result_m = re.search(r'result="([^"]*)"', line)
        detail = result_m.group(1) if result_m else None
    if event_type == UPGRADE_POD_PROGRESS:
        step_m = re.search(r'step="([^"]*)"', line)
        detail = step_m.group(1) if step_m else None
    if event_type in (UPGRADE_POD_FAILED, UPGRADE_POST_FAILED):
        detail = _extract_error_detail(line)

    if event_type == CLAIM_READY:
        cost_m = re.search(r'cost="([\d.]+\w*)"', line)
        detail = f"cost={cost_m.group(1)}" if cost_m else None

    if event_type == CLAIM_SUCCESS:
        cost_m = re.search(r'totalCost="([\d.]+\w*)"', line)
        lock_m = re.search(r'pickAndLock="([\d.]+\w*)"', line)
        parts = []
        if cost_m:
            parts.append(f"totalCost={cost_m.group(1)}")
        if lock_m:
            parts.append(f"pickAndLock={lock_m.group(1)}")
        detail = ", ".join(parts) if parts else None

    if event_type == CLAIM_RESULT:
        metrics_m = re.search(r'ClaimMetrics\{([^}]+)\}', line)
        if metrics_m:
            metrics_raw = metrics_m.group(1)
            parts = []
            for field in ("Total", "PickAndLock", "WaitReady", "InitRuntime", "CSIMount"):
                fm = re.search(rf'{field}:\s*([\d.]+\w*)', metrics_raw)
                if fm:
                    parts.append(f"{field}={fm.group(1)}")
            detail = ", ".join(parts) if parts else metrics_raw
        else:
            detail = None

    if event_type == IMAGE_MISMATCH:
        container_m = re.search(r'container="([^"]+)"', line)
        spec_m = re.search(r'specImage="([^"]+)"', line)
        status_m = re.search(r'statusImage="([^"]+)"', line)
        parts = []
        if container_m:
            parts.append(f"container={container_m.group(1)}")
        if spec_m:
            short_spec = spec_m.group(1).split("/")[-1]
            parts.append(f"spec={short_spec}")
        if status_m:
            short_status = status_m.group(1).split("/")[-1]
            parts.append(f"status={short_status}")
        detail = ", ".join(parts) if parts else None

    if event_type == RECONCILE_END:
        dur_m = re.search(r'durationMs=(\d+)', line)
        detail = f"duration={dur_m.group(1)}ms" if dur_m else None

    return {
        "timestamp": ts,
        "source": "ctrl",
        "event_type": event_type,
        "label": EVENT_LABELS.get(event_type, message[:60]),
        "detail": detail,
        "raw": line,
    }


# ── Audit log parsing ───────────────────────────────────────────────────

def _extract_pod_conditions(record):
    """Extract conditions and status details from Pod audit record.

    Tries responseObject first (has full status), then requestObject (has patch).
    Returns detail string with ContainersPaused/ContainersResumed, phase, Ready, podIP,
    and container waiting reasons (ImagePullBackOff, ErrImagePull, CrashLoopBackOff, etc).
    """
    conditions = []

    for field in ("responseObject", "requestObject"):
        raw = record.get(field)
        if not raw:
            continue
        if isinstance(raw, str):
            try:
                obj = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
        else:
            obj = raw

        if not isinstance(obj, dict):
            continue

        status = obj.get("status", {})
        if not isinstance(status, dict):
            continue

        # Pod phase
        phase = status.get("phase")
        if phase:
            conditions.append(f"phase={phase}")

        # Pod IPs
        pod_ip = status.get("podIP")
        if pod_ip:
            conditions.append(f"podIP={pod_ip}")

        # Conditions
        conds = status.get("conditions", [])
        for c in conds:
            if not isinstance(c, dict):
                continue
            ctype = c.get("type", "")
            if ctype in ("ContainersPaused", "ContainersResumed", "Ready", "PodScheduled",
                         "ContainersReady", "PodReadyToStartContainers", "ContainerInstanceCreated"):
                cstatus = c.get("status", "?")
                reason = c.get("reason", "")
                label = f"{ctype}={cstatus}"
                if reason:
                    label += f"({reason})"
                conditions.append(label)

        # Container waiting reasons (ImagePullBackOff, ErrImagePull, CrashLoopBackOff, etc.)
        for cs_field in ("initContainerStatuses", "containerStatuses"):
            for cs in status.get(cs_field, []):
                if not isinstance(cs, dict):
                    continue
                state = cs.get("state", {})
                if not isinstance(state, dict):
                    continue
                waiting = state.get("waiting", {})
                if not isinstance(waiting, dict) or not waiting:
                    continue
                reason = waiting.get("reason", "")
                if not reason:
                    continue
                name = cs.get("name", "")
                image = cs.get("image", "")
                if reason in ("ErrImagePull", "ImagePullBackOff") and image:
                    short_img = image.split("/")[-1] if "/" in image else image
                    conditions.append(f"{name}:Waiting({reason}:{short_img})")
                else:
                    conditions.append(f"{name}:Waiting({reason})")

        if conditions:
            break

    return ", ".join(conditions) if conditions else None


def _extract_pause_mode(record):
    """Extract ops.alibabacloud.com/pause-mode from Pod audit record annotations."""
    for field in ("responseObject", "requestObject"):
        raw = record.get(field)
        if not raw:
            continue
        if isinstance(raw, str):
            try:
                obj = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
        else:
            obj = raw
        if not isinstance(obj, dict):
            continue
        annotations = obj.get("metadata", {})
        if isinstance(annotations, dict):
            annotations = annotations.get("annotations", {})
        if isinstance(annotations, dict):
            mode = annotations.get("ops.alibabacloud.com/pause-mode", "")
            if mode:
                return mode
    return None


def _extract_sbx_status(record):
    """Extract phase and conditions from Sandbox audit record."""
    details = []
    for field in ("requestObject", "responseObject"):
        raw = record.get(field)
        if not raw:
            continue
        if isinstance(raw, str):
            try:
                obj = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
        else:
            obj = raw

        if not isinstance(obj, dict):
            continue

        # Check for status.phase
        status = obj.get("status", {})
        if not isinstance(status, dict):
            continue
        phase = status.get("phase")
        if phase:
            details.append(f"phase={phase}")

        for c in status.get("conditions", []):
            ctype = c.get("type", "")
            if ctype in ("Ready", "SandboxPaused", "SandboxResumed", "InplaceUpdate", "Upgrading"):
                cstatus = c.get("status", "?")
                reason = c.get("reason", "")
                label = f"{ctype}={cstatus}"
                if reason:
                    label += f"({reason})"
                msg = c.get("message", "")
                if msg and ctype in ("InplaceUpdate", "Upgrading"):
                    truncated = msg[:200] + "..." if len(msg) > 200 else msg
                    label += f": {truncated}"
                details.append(label)

        if details:
            break

    return ", ".join(details) if details else None


def parse_audit_record(record, resource_type):
    """Parse a single audit record dict into a timeline event."""
    ts_str = record.get("requestReceivedTimestamp", "")
    try:
        ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        ts = None

    verb = record.get("verb", "")
    user_agent = record.get("userAgent", "")

    user_info = record.get("user", {})
    if isinstance(user_info, str):
        try:
            user_info = json.loads(user_info)
        except (json.JSONDecodeError, TypeError):
            user_info = {}
    username = user_info.get("username", "") if isinstance(user_info, dict) else ""

    obj_ref = record.get("objectRef", {})
    if isinstance(obj_ref, str):
        try:
            obj_ref = json.loads(obj_ref)
        except (json.JSONDecodeError, TypeError):
            obj_ref = {}
    subresource = obj_ref.get("subresource", "")

    # Classify event
    if resource_type == "pods":
        event_type = _classify_audit_pod(verb, subresource)
    else:
        request_uri = record.get("requestURI", "")
        event_type = _classify_audit_sandbox(verb, subresource, request_uri)

    label = EVENT_LABELS.get(event_type, f"{verb} {resource_type}")
    detail_parts = [f"user={_short_agent(user_agent, username)}"]
    if subresource:
        detail_parts.append(f"sub={subresource}")

    # Extract condition details
    pause_mode = None
    if resource_type == "pods":
        cond_detail = _extract_pod_conditions(record)
        if cond_detail:
            detail_parts.append(cond_detail)
        pause_mode = _extract_pause_mode(record)
    else:
        sbx_detail = _extract_sbx_status(record)
        if sbx_detail:
            detail_parts.append(sbx_detail)
            if event_type == AUDIT_SBX_UPDATE_STATUS:
                if "phase=Running" in sbx_detail and "Ready=True" in sbx_detail:
                    event_type = AVAILABLE
                elif "SandboxPaused=True" in sbx_detail:
                    event_type = PAUSE_SUCCESS

    result = {
        "timestamp": ts,
        "source": "audit",
        "event_type": event_type,
        "label": label,
        "detail": ", ".join(detail_parts),
        "raw": f"{verb} {resource_type}/{subresource} at {ts_str}",
    }
    if pause_mode:
        result["pause_mode"] = pause_mode
    return result


def _classify_audit_pod(verb, subresource=""):
    if verb == "create":
        return AUDIT_POD_CREATE
    if verb == "delete":
        return AUDIT_POD_DELETE
    if verb == "patch":
        return AUDIT_POD_PATCH
    if verb == "update":
        return AUDIT_POD_UPDATE
    return AUDIT_OTHER


def _classify_audit_sandbox(verb, subresource, request_uri):
    if verb == "create":
        return AUDIT_SBX_CREATE
    if verb == "delete":
        return AUDIT_SBX_DELETE
    if verb == "patch":
        if subresource == "status" or "/status" in request_uri:
            return AUDIT_SBX_UPDATE_STATUS
        return AUDIT_SBX_PATCH
    if verb in ("update", "put"):
        if subresource == "status" or "/status" in request_uri:
            return AUDIT_SBX_UPDATE_STATUS
        return AUDIT_SBX_UPDATE_SPEC
    return AUDIT_OTHER


def _short_agent(ua, username=""):
    """Shorten userAgent string, using username as fallback for identification."""
    combined = f"{ua} {username}"
    if not ua and not username:
        return "unknown"
    if "agent-sandbox-controller" in combined or "sandbox-controller" in combined:
        return "sandbox-ctrl"
    if "sandbox-manager" in combined:
        return "sandbox-mgr"
    if "kubectl" in combined:
        return "kubectl"
    if "eci-agent" in combined:
        return "eci-agent"
    if "virtual-kubelet" in combined:
        return "vk"
    if ua:
        parts = ua.split("/")
        return parts[0][:20] if parts else ua[:20]
    return username.split(":")[-1][:20]


# ── Timeline & round detection ───────────────────────────────────────────

def build_timeline(ctrl_events, pod_audit_events, sbx_audit_events):
    """Merge all events into a single sorted timeline."""
    all_events = ctrl_events + pod_audit_events + sbx_audit_events
    all_events = [e for e in all_events if e["timestamp"] is not None]
    all_events.sort(key=lambda e: e["timestamp"])
    return all_events


def detect_rounds(timeline):
    """Detect lifecycle rounds from the timeline.

    Uses PHASE_STARTED as the primary round starter (with phase-based type
    detection), falling back to legacy event types for older controllers.
    """
    rounds = []
    current = None
    seen_first_available = False

    def _new_round(rtype, evt):
        return {"type": rtype, "start": evt, "end": None, "events": [evt]}

    def _round_type_from_phase(detail):
        if "Pending" in detail:
            return ROUND_CREATE
        if "Paused" in detail:
            return ROUND_PAUSE
        if "Resuming" in detail:
            return ROUND_RESUME
        if "Upgrading" in detail:
            return ROUND_UPGRADE
        return None

    for evt in timeline:
        et = evt["event_type"]

        _AUDIT_ROUND_STARTERS = (
            AUDIT_POD_CREATE, AUDIT_SBX_CREATE, AUDIT_SBX_DELETE,
        )
        _AUDIT_ROUND_ENDERS = (AVAILABLE, RESUME_COMPLETE, PAUSE_SUCCESS)
        if evt["source"] == "audit" and et not in _AUDIT_ROUND_STARTERS and et not in _AUDIT_ROUND_ENDERS:
            if current is not None:
                current["events"].append(evt)
            continue

        # ── PHASE_STARTED: primary round starter ──
        if et == PHASE_STARTED and current is None:
            rtype = _round_type_from_phase(evt.get("detail", ""))
            if rtype:
                current = _new_round(rtype, evt)
            continue

        # ── DELETE_STARTED: delete round starter ──
        if et == DELETE_STARTED and current is None:
            current = _new_round(ROUND_DELETE, evt)
            continue

        # ── Fallback starters (for controllers without PHASE_STARTED) ──
        if et in (CREATE, CREATE_FAILED, AUDIT_POD_CREATE, AUDIT_SBX_CREATE) and current is None:
            if not seen_first_available:
                current = _new_round(ROUND_CREATE, evt)
            else:
                current = _new_round(ROUND_RESUME, evt)
            continue

        if et in (PAUSE_TRIGGERED, PATCH_PAUSE) and current is None:
            current = {
                "type": ROUND_PAUSE,
                "start": evt if et == PATCH_PAUSE else None,
                "end": None,
                "events": [evt],
            }
            continue

        if et == REMOVE_PAUSE and current is None:
            current = _new_round(ROUND_RESUME, evt)
            continue

        if et == RESUME_PATCH and current is None:
            current = _new_round(ROUND_RESUME, evt)
            continue

        if et in (DELETE, AUDIT_SBX_DELETE) and current is None:
            current = _new_round(ROUND_DELETE, evt)
            continue

        # ── CLAIM_PICKED: claim round starter ──
        if et == CLAIM_PICKED and current is None:
            current = _new_round(ROUND_CLAIM, evt)
            continue

        # ── UPGRADE_APPLY_PATCH: upgrade round starter (fallback) ──
        if et == UPGRADE_APPLY_PATCH and current is None:
            current = _new_round(ROUND_UPGRADE, evt)
            continue

        # ── Accumulate into current round ──
        if current is not None:
            current["events"].append(evt)

            if et == PATCH_PAUSE and current["type"] == ROUND_PAUSE and current["start"] is None:
                current["start"] = evt
            if et in (CREATE, RESUME_PATCH) and current["type"] == ROUND_RESUME and current["start"] is None:
                current["start"] = evt

            # ── Round completion ──
            if et == RESUME_COMPLETE and current["type"] == ROUND_RESUME:
                current["end"] = evt
                rounds.append(current)
                seen_first_available = True
                current = None
            elif et == AVAILABLE and current["type"] == ROUND_CREATE:
                current["end"] = evt
                rounds.append(current)
                seen_first_available = True
                current = None
            elif et == AVAILABLE and current["type"] == ROUND_RESUME:
                detail = evt.get("detail", "") or ""
                if "SandboxResumed=False" not in detail:
                    current["end"] = evt
                    rounds.append(current)
                    seen_first_available = True
                    current = None
            elif et == PAUSE_SUCCESS and current["type"] == ROUND_PAUSE:
                current["end"] = evt
                rounds.append(current)
                current = None
            elif et == DELETE_FINISHED and current["type"] == ROUND_DELETE:
                pass  # don't close; wait for REMOVE_FINALIZER
            elif et == DELETE_STARTED and current["type"] == ROUND_DELETE:
                pass  # same delete, controller reconciling again
            elif et == REMOVE_FINALIZER and current["type"] == ROUND_DELETE:
                current["end"] = evt
                rounds.append(current)
                current = None
            elif et == REMOVE_FINALIZER and current["type"] in (ROUND_CREATE, ROUND_RESUME):
                current["end"] = evt
                rounds.append(current)
                current = None
            elif et == CLAIM_SUCCESS and current["type"] == ROUND_CLAIM:
                current["end"] = evt
                rounds.append(current)
                current = None
            elif et == AVAILABLE and current["type"] == ROUND_UPGRADE:
                current["end"] = evt
                rounds.append(current)
                current = None
            # ── New round preempts current ──
            elif et == PHASE_STARTED:
                rounds.append(current)
                rtype = _round_type_from_phase(evt.get("detail", ""))
                current = _new_round(rtype, evt) if rtype else None
            elif et == DELETE_STARTED:
                rounds.append(current)
                current = _new_round(ROUND_DELETE, evt)
            elif et == CLAIM_PICKED:
                rounds.append(current)
                current = _new_round(ROUND_CLAIM, evt)
            elif et == UPGRADE_APPLY_PATCH:
                rounds.append(current)
                current = _new_round(ROUND_UPGRADE, evt)
            elif et == PATCH_PAUSE and current["type"] not in (ROUND_PAUSE,):
                rounds.append(current)
                current = _new_round(ROUND_PAUSE, evt)
            elif et == CREATE and current["type"] == ROUND_RESUME:
                if current["start"] is None or current["start"]["event_type"] != PHASE_STARTED:
                    current["start"] = evt

    if current is not None:
        rounds.append(current)

    return rounds


HIBERNATE_DEEP_PAUSE_THRESHOLD = 900  # 15 minutes


def _annotate_hibernate_rounds(rounds, timeline):
    """Annotate Pause rounds with hibernate deep-pause status.

    Hibernate pause has two stages:
    1. Shallow pause: containers frozen, SandboxPaused=True(PauseSucceed) — round ends here
    2. Deep pause: ~15min later VK reports PauseReleased, controller deletes Pod

    This function checks if deep pause completed for each hibernate Pause round.
    """
    # Only controller-driven deletions count as deep pause evidence.
    # RELEASE_DELETE = "pod is released, and delete it" (VK reported PauseReleased)
    # Bare AUDIT_POD_DELETE / DELETE can be resume_stage_mismatch (resume path).
    _DEEP_PAUSE_CTRL_EVENTS = (RELEASE_DELETE,)
    # SandboxPaused transitioning to DeletePod reason in sandbox audit
    _DEEP_PAUSE_SBX_MARKER = "SandboxPaused=True(DeletePod)"

    for i, rnd in enumerate(rounds):
        if rnd["type"] != ROUND_PAUSE:
            continue

        is_hibernate = any(evt.get("pause_mode") == "hibernate" for evt in rnd["events"])
        rnd["is_hibernate"] = is_hibernate

        if not is_hibernate:
            continue

        rnd_end_ts = rnd["end"]["timestamp"] if rnd["end"] and rnd["end"].get("timestamp") else None
        if not rnd_end_ts:
            continue

        next_rnd_start_ts = None
        for j in range(i + 1, len(rounds)):
            nxt = rounds[j]
            if nxt["start"] and nxt["start"].get("timestamp"):
                next_rnd_start_ts = nxt["start"]["timestamp"]
                break

        deep_pause_ts = None
        for evt in timeline:
            if not evt["timestamp"] or evt["timestamp"] <= rnd_end_ts:
                continue
            if next_rnd_start_ts and evt["timestamp"] >= next_rnd_start_ts:
                break
            if evt["event_type"] in _DEEP_PAUSE_CTRL_EVENTS:
                deep_pause_ts = evt["timestamp"]
                break
            if evt["event_type"] == PAUSE_SUCCESS and evt.get("detail") and _DEEP_PAUSE_SBX_MARKER in evt["detail"]:
                deep_pause_ts = evt["timestamp"]
                break

        rnd["deep_pause_ts"] = deep_pause_ts
        if deep_pause_ts:
            rnd["deep_pause_delay"] = (deep_pause_ts - rnd_end_ts).total_seconds()
        elif next_rnd_start_ts:
            gap = (next_rnd_start_ts - rnd_end_ts).total_seconds()
            if gap < HIBERNATE_DEEP_PAUSE_THRESHOLD:
                rnd["deep_pause_preempted"] = True
            else:
                rnd["deep_pause_elapsed"] = gap
        else:
            now = datetime.now().astimezone()
            rnd["deep_pause_elapsed"] = (now - rnd_end_ts).total_seconds()


def compute_round_duration(rnd):
    """Compute duration for a round, return (seconds, is_complete)."""
    if rnd["start"] and rnd["end"]:
        start_ts = rnd["start"]["timestamp"]
        end_ts = rnd["end"]["timestamp"]
        if start_ts and end_ts:
            return (end_ts - start_ts).total_seconds(), True
    return None, False


def compute_round_elapsed(rnd):
    """Compute elapsed time for incomplete round (start → last event with timestamp)."""
    if not rnd["start"] or not rnd["start"]["timestamp"]:
        return None
    start_ts = rnd["start"]["timestamp"]
    last_ts = None
    for evt in reversed(rnd["events"]):
        if evt["timestamp"]:
            last_ts = evt["timestamp"]
            break
    if last_ts and last_ts > start_ts:
        return (last_ts - start_ts).total_seconds()
    return None


# ── Main analysis ────────────────────────────────────────────────────────

def analyze(cluster_id, sandbox_name, duration, threshold_sec):
    """Run queries, build timeline, detect rounds and anomalies."""
    duration = normalize_duration(duration)
    queries = {}

    # Controller logs (SLS)
    queries["ctrl"] = ("sls", f'"{sandbox_name}"')

    # Pod audit logs
    queries["pod_audit"] = (
        "audit",
        f'{sandbox_name} and objectRef.resource: pods and '
        f'(verb: create or verb: delete or verb: update or verb: patch)',
    )

    # Sandbox CR audit logs
    queries["sbx_audit"] = (
        "audit",
        f'{sandbox_name} and objectRef.resource: sandboxes and '
        f'(verb: create or verb: delete or verb: update or verb: patch)',
    )

    raw = {}
    controller_image = None
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {}
        for name, (qtype, query) in queries.items():
            if qtype == "sls":
                futures[pool.submit(run_sls_query, cluster_id, duration, query)] = (name, qtype)
            else:
                futures[pool.submit(run_audit_query, cluster_id, duration, query)] = (name, qtype)

        for fut in as_completed(futures):
            name, qtype = futures[fut]
            if qtype == "sls":
                lines, image_name = fut.result()
                raw[name] = (qtype, lines)
                if image_name:
                    controller_image = image_name
            else:
                raw[name] = (qtype, fut.result())

    # Parse controller log events
    ctrl_events = []
    seen_ctrl = set()
    qtype, ctrl_lines = raw.get("ctrl", ("sls", []))
    for item in ctrl_lines:
        # Each item is (sls_time, content) tuple
        if isinstance(item, tuple):
            sls_time, line = item
        else:
            sls_time, line = None, item
        if line in seen_ctrl:
            continue
        seen_ctrl.add(line)
        evt = parse_ctrl_line(line, sls_time=sls_time)
        if evt["event_type"] != CTRL_OTHER and evt["timestamp"]:
            ctrl_events.append(evt)

    # Parse audit log events
    pod_audit_events = []
    qtype, pod_raw = raw.get("pod_audit", ("audit", ""))
    if isinstance(pod_raw, str) and pod_raw.strip():
        pod_records = parse_audit_records(pod_raw)
        seen_audit = set()
        for rec in pod_records:
            key = (rec.get("requestReceivedTimestamp"), rec.get("verb"),
                   rec.get("objectRef", {}).get("subresource", "") if isinstance(rec.get("objectRef"), dict) else "")
            if key in seen_audit:
                continue
            seen_audit.add(key)
            evt = parse_audit_record(rec, "pods")
            if evt["event_type"] != AUDIT_OTHER and evt["timestamp"]:
                pod_audit_events.append(evt)

    sbx_audit_events = []
    qtype, sbx_raw = raw.get("sbx_audit", ("audit", ""))
    if isinstance(sbx_raw, str) and sbx_raw.strip():
        sbx_records = parse_audit_records(sbx_raw)
        seen_audit2 = set()
        for rec in sbx_records:
            key = (rec.get("requestReceivedTimestamp"), rec.get("verb"),
                   rec.get("objectRef", {}).get("subresource", "") if isinstance(rec.get("objectRef"), dict) else "")
            if key in seen_audit2:
                continue
            seen_audit2.add(key)
            evt = parse_audit_record(rec, "sandboxes")
            if evt["event_type"] != AUDIT_OTHER and evt["timestamp"]:
                sbx_audit_events.append(evt)

    # Query ACS instance ID from pod annotations (via audit logs or kubectl)
    acs_instance_id = None
    for rec_str in [pod_raw] if isinstance(pod_raw, str) else []:
        for m in re.finditer(r'"alibabacloud\.com/instance-id"\s*:\s*"([^"]+)"', rec_str):
            acs_instance_id = m.group(1)
    if not acs_instance_id:
        try:
            result = subprocess.run(
                [ALI_BIN, "cs", cluster_id, "shell",
                 f"kubectl get pod {sandbox_name} -n default -o jsonpath='{{.metadata.annotations.alibabacloud\\.com/instance-id}}'"],
                capture_output=True, text=True, timeout=30,
            )
            val = result.stdout.strip().rstrip("\n").split("\n")[-1].strip().strip("'")
            if val and val != "" and not val.startswith("error") and not val.startswith("Error"):
                acs_instance_id = val
        except Exception:
            pass

    # Query sandbox CR current phase (for low-version fallback diagnosis)
    sandbox_phase, sandbox_ready = query_sandbox_phase(cluster_id, sandbox_name)

    # Build timeline
    timeline = build_timeline(ctrl_events, pod_audit_events, sbx_audit_events)

    # Detect rounds
    rounds = detect_rounds(timeline)

    # Annotate hibernate Pause rounds with deep-pause status
    _annotate_hibernate_rounds(rounds, timeline)

    # Detect anomalies (per-type thresholds)
    anomalies = []
    for i, rnd in enumerate(rounds):
        effective_threshold = (threshold_sec if threshold_sec is not None
                               else DEFAULT_THRESHOLDS.get(rnd["type"], 60))
        dur, complete = compute_round_duration(rnd)
        if dur is not None and dur > effective_threshold:
            anomalies.append({
                "round_index": i,
                "round_type": rnd["type"],
                "duration": dur,
                "threshold": effective_threshold,
            })
        elif not complete and rnd["start"] and rnd["start"]["timestamp"]:
            now = datetime.now().astimezone()
            elapsed = (now - rnd["start"]["timestamp"]).total_seconds()
            if elapsed > effective_threshold:
                anomalies.append({
                    "round_index": i,
                    "round_type": rnd["type"],
                    "duration": elapsed,
                    "threshold": effective_threshold,
                    "incomplete": True,
                })

        if rnd["type"] == ROUND_RESUME:
            has_recreate_after_mismatch = False
            saw_mismatch = False
            for evt in rnd["events"]:
                if evt["event_type"] == RESUME_MISMATCH:
                    saw_mismatch = True
                if evt.get("detail") and "ContainersResumed=False(ResumeStageMismatch)" in evt["detail"]:
                    saw_mismatch = True
                if saw_mismatch and evt["event_type"] in (CREATE, AUDIT_POD_CREATE):
                    has_recreate_after_mismatch = True
            if saw_mismatch and not has_recreate_after_mismatch:
                already_flagged = any(a["round_index"] == i for a in anomalies)
                if not already_flagged:
                    anomalies.append({
                        "round_index": i,
                        "round_type": rnd["type"],
                        "duration": dur if dur else None,
                        "threshold": effective_threshold,
                        "stuck_resume_mismatch": True,
                    })

        if rnd["type"] == ROUND_PAUSE and rnd.get("is_hibernate"):
            if not rnd.get("deep_pause_ts") and not rnd.get("deep_pause_preempted"):
                elapsed = rnd.get("deep_pause_elapsed", 0)
                if elapsed > HIBERNATE_DEEP_PAUSE_THRESHOLD:
                    already_flagged = any(a["round_index"] == i for a in anomalies)
                    if not already_flagged:
                        anomalies.append({
                            "round_index": i,
                            "round_type": rnd["type"],
                            "duration": dur if dur else None,
                            "threshold": effective_threshold,
                            "hibernate_incomplete": True,
                            "hibernate_elapsed": elapsed,
                        })

        if rnd["type"] == ROUND_UPGRADE:
            has_upgrade_failure = any(
                e["event_type"] in (UPGRADE_POD_FAILED, UPGRADE_POST_FAILED)
                for e in rnd["events"]
            )
            if has_upgrade_failure:
                already_flagged = any(a["round_index"] == i for a in anomalies)
                if not already_flagged:
                    anomalies.append({
                        "round_index": i,
                        "round_type": rnd["type"],
                        "duration": dur if dur else None,
                        "threshold": effective_threshold,
                        "upgrade_failed": True,
                    })

    return {
        "cluster_id": cluster_id,
        "sandbox_name": sandbox_name,
        "duration": duration,
        "threshold_seconds": threshold_sec,
        "controller_image": controller_image,
        "acs_instance_id": acs_instance_id,
        "sandbox_phase": sandbox_phase,
        "sandbox_ready": sandbox_ready,
        "timeline_count": len(timeline),
        "timeline": timeline,
        "rounds": rounds,
        "anomalies": anomalies,
        "stats": {
            "ctrl_events": len(ctrl_events),
            "pod_audit_events": len(pod_audit_events),
            "sbx_audit_events": len(sbx_audit_events),
        },
    }


# ── Output formatting ───────────────────────────────────────────────────

def short_ts(ts):
    """Format timestamp as HH:MM:SS in local timezone."""
    if ts is None:
        return "---"
    if isinstance(ts, datetime):
        if ts.tzinfo is not None:
            ts = ts.astimezone()
        return ts.strftime("%H:%M:%S")
    m = re.search(r'(\d{2}:\d{2}:\d{2})', str(ts))
    return m.group(1) if m else str(ts)


def fmt_duration(seconds):
    """Format duration in human-readable form."""
    if seconds is None:
        return "---"
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        m = int(seconds // 60)
        s = int(seconds % 60)
        return f"{m}m{s}s" if s else f"{m}m"
    return f"{seconds / 3600:.1f}h"


def _collapse_pausing_events(events):
    """Collapse consecutive PAUSING events into a summary.

    Returns a new event list with PAUSING runs replaced by a single summary event.
    """
    result = []
    pausing_run = []

    def flush_pausing():
        if not pausing_run:
            return
        if len(pausing_run) == 1:
            result.append(pausing_run[0])
        else:
            first_ts = pausing_run[0]["timestamp"]
            last_ts = pausing_run[-1]["timestamp"]
            result.append({
                "timestamp": first_ts,
                "source": "ctrl",
                "event_type": PAUSING,
                "label": f"sandbox is pausing (x{len(pausing_run)}, {short_ts(first_ts)}~{short_ts(last_ts)})",
                "detail": None,
                "raw": "",
            })

    for evt in events:
        if evt["event_type"] == PAUSING:
            pausing_run.append(evt)
        else:
            flush_pausing()
            pausing_run = []
            result.append(evt)

    flush_pausing()
    return result


def _extract_condition_timeline(events):
    """Extract Pod Condition changes from audit events in a round.

    Returns list of (timestamp, detail_string) for ContainersPaused/ContainersResumed changes.
    """
    timeline = []
    for evt in events:
        if evt["source"] != "audit":
            continue
        detail = evt.get("detail", "")
        if not detail:
            continue
        # Look for ContainersPaused or ContainersResumed in detail
        cond_parts = []
        for m in re.finditer(r'(Containers(?:Paused|Resumed)=\w+(?:\([^)]*\))?)', detail):
            cond_parts.append(m.group(1))
        if cond_parts:
            user_m = re.search(r'user=([^,\s]+)', detail)
            user = user_m.group(1) if user_m else ""
            timeline.append((evt["timestamp"], ", ".join(cond_parts), user))

    return timeline


def _extract_create_errors(events):
    """Extract create pod error messages from controller events in a round.

    Returns list of (error_message, count) tuples, sorted by count desc.
    """
    error_counts = defaultdict(int)
    for evt in events:
        if evt["event_type"] != CREATE_FAILED:
            continue
        detail = evt.get("detail") or ""
        if detail:
            error_counts[detail] += 1
        else:
            error_counts["unknown error"] += 1
    results = [(msg, cnt) for msg, cnt in error_counts.items()]
    results.sort(key=lambda x: x[1], reverse=True)
    return results


_NORMAL_WAITING_REASONS = {"PodInitializing", "ContainerCreating"}


def _extract_waiting_reasons(events):
    """Extract container waiting reasons from pod audit events in a round.

    Filters out normal waiting reasons (PodInitializing, ContainerCreating).
    Returns list of (reason, image, count, container) tuples, sorted by count desc.
    E.g. [("ImagePullBackOff", "openclaw:2026.4.14", 25, "gateway")]
    """
    reason_counts = defaultdict(lambda: [0, ""])
    for evt in events:
        if evt["source"] != "audit":
            continue
        detail = evt.get("detail", "")
        if not detail:
            continue
        for m in re.finditer(r'(\w+):Waiting\(([^)]+)\)', detail):
            container = m.group(1)
            inner = m.group(2)
            parts = inner.split(":", 1)
            reason = parts[0]
            if reason in _NORMAL_WAITING_REASONS:
                continue
            image = parts[1] if len(parts) > 1 else ""
            key = (reason, image)
            reason_counts[key][0] += 1
            if not reason_counts[key][1]:
                reason_counts[key][1] = container

    results = []
    for (reason, image), (count, container) in reason_counts.items():
        results.append((reason, image, count, container))
    results.sort(key=lambda x: x[2], reverse=True)
    return results


def _milestone_events(events):
    """Extract only milestone events for compact display.

    Keeps: ctrl start/end events, Pod create/delete, key condition transitions.
    Collapses: PAUSING, RECONCILE_START, redundant audit updates,
    and repeated pod condition cycles (e.g. ErrImagePull/ImagePullBackOff loops).
    """
    _KEY_CONDS = ("ContainersPaused", "ContainersResumed", "Ready",
                  "SandboxPaused", "SandboxResumed",
                  "ImagePullBackOff", "ErrImagePull", "CrashLoopBackOff",
                  "Waiting")

    # Collapse all PAUSING into one
    pausing = [e for e in events if e["event_type"] == PAUSING]
    if len(pausing) > 1:
        first_ts, last_ts = pausing[0]["timestamp"], pausing[-1]["timestamp"]
        pausing_summary = {
            "timestamp": first_ts, "source": "ctrl", "event_type": PAUSING,
            "label": f"sandbox is pausing (x{len(pausing)}, {short_ts(first_ts)}~{short_ts(last_ts)})",
            "detail": None, "raw": "",
        }
    elif len(pausing) == 1:
        pausing_summary = pausing[0]
    else:
        pausing_summary = None

    # First pass: dedup consecutive identical states
    deduped = []
    pausing_inserted = False
    last_pod_key_conds = None
    last_ctrl_pod_cond = None

    for evt in events:
        et = evt["event_type"]

        # Collapse PAUSING
        if et == PAUSING:
            if not pausing_inserted and pausing_summary:
                deduped.append(pausing_summary)
                pausing_inserted = True
            continue

        # Keep all ctrl milestone events (skip STATUS_UPDATE and RECONCILE_START)
        if evt["source"] == "ctrl":
            if et in (STATUS_UPDATE, RECONCILE_START):
                continue
            # Dedup POD_NOT_RESUMED by condition detail
            if et == POD_NOT_RESUMED:
                cur_detail = evt.get("detail", "")
                if cur_detail == last_ctrl_pod_cond:
                    continue
                last_ctrl_pod_cond = cur_detail
            deduped.append(evt)
            continue

        # Audit: keep create/delete
        if et in (AUDIT_POD_CREATE, AUDIT_POD_DELETE, AUDIT_SBX_CREATE, AUDIT_SBX_DELETE):
            deduped.append(evt)
            continue

        # Audit: keep round-ending events (AVAILABLE / PAUSE_SUCCESS)
        if et in (AVAILABLE, PAUSE_SUCCESS):
            deduped.append(evt)
            continue

        # Audit pod update/patch: only keep when a KEY condition changed
        if et in (AUDIT_POD_PATCH, AUDIT_POD_UPDATE):
            _, phase, conds = _split_detail(evt.get("detail", "") or "")
            key_parts = []
            for c in (conds.split(", ") if conds else []):
                if any(k in c for k in _KEY_CONDS):
                    key_parts.append(c)
            if not key_parts and not phase:
                continue
            cur_key = (phase, tuple(sorted(key_parts)))
            if cur_key == last_pod_key_conds:
                continue
            last_pod_key_conds = cur_key
            deduped.append(evt)
            continue

        # Skip other audit events (sandbox status updates are redundant with ctrl)

    # Second pass: collapse repeated events.
    # For pod status updates: keep first occurrence of each unique state.
    # For CREATE_FAILED / AUDIT_POD_CREATE: keep first, collapse subsequent.
    # Insert summary lines for suppressed runs.
    _COLLAPSIBLE = (AUDIT_POD_PATCH, AUDIT_POD_UPDATE, CREATE_FAILED, AUDIT_POD_CREATE)
    seen_states = set()
    result = []
    suppressed = []

    def _event_state_key(ev):
        et = ev["event_type"]
        if et in (AUDIT_POD_PATCH, AUDIT_POD_UPDATE):
            _, phase, conds = _split_detail(ev.get("detail", "") or "")
            return (et, phase, _compact_conds(conds))
        return (et,)

    def _flush_suppressed():
        if not suppressed:
            return
        if len(suppressed) == 1:
            result.append(suppressed[0])
            return
        first_ts = suppressed[0]["timestamp"]
        last_ts = suppressed[-1]["timestamp"]
        result.append({
            "timestamp": first_ts, "source": "summary",
            "event_type": AUDIT_OTHER,
            "label": f"... repeated (x{len(suppressed)}, "
                     f"{short_ts(first_ts)}~{short_ts(last_ts)})",
            "detail": None, "raw": "",
        })

    for evt in deduped:
        et = evt["event_type"]

        if et in _COLLAPSIBLE:
            key = _event_state_key(evt)
            if key in seen_states:
                suppressed.append(evt)
                continue
            else:
                _flush_suppressed()
                suppressed = []
                seen_states.add(key)
                result.append(evt)
        else:
            _flush_suppressed()
            suppressed = []
            result.append(evt)

    _flush_suppressed()
    return result


def _compact_conds(conds_str):
    """Remove noise conditions like PodScheduled=True."""
    if not conds_str:
        return ""
    parts = [p.strip() for p in conds_str.split(", ")
             if not p.strip().startswith("PodScheduled=")]
    return ", ".join(parts)


def _compact_event_text(evt):
    """Format an event as a single compact string for the Event column."""
    marker = _evt_marker(evt)
    prefix = f"{marker} " if marker else ""

    if evt["source"] == "ctrl":
        if evt.get("detail"):
            return f"{prefix}{evt['label']} — {evt['detail']}"
        return f"{prefix}{evt['label']}"

    # Audit events: show who + key info
    who, phase, conds = _split_detail(evt.get("detail", "") or "")
    conds = _compact_conds(conds)
    src = who if who else "audit"
    et = evt["event_type"]

    if et in (AUDIT_POD_CREATE, AUDIT_POD_DELETE):
        label = "Pod created" if et == AUDIT_POD_CREATE else "Pod deleted"
        phase_str = f" ({phase})" if phase else ""
        return f"{prefix}{src}: {label}{phase_str}"

    if et in (AUDIT_SBX_CREATE, AUDIT_SBX_DELETE):
        label = "Sandbox created" if et == AUDIT_SBX_CREATE else "Sandbox deleted"
        return f"{prefix}{src}: {label}"

    parts = []
    if phase:
        parts.append(phase)
    if conds:
        parts.append(conds)
    detail_str = ", ".join(parts)
    return f"{prefix}{src}: {detail_str}" if detail_str else f"{prefix}{src}: {evt['label']}"


def _evt_marker(evt):
    """Return a visual marker for an event based on its type."""
    if evt["event_type"] in (AVAILABLE, PAUSE_SUCCESS, CLAIM_SUCCESS):
        return ">>>"
    if evt["event_type"] in (ERROR, POST_INIT_FAIL, RESUME_MISMATCH, CREATE_FAILED, CSI_MOUNT_FAIL,
                             INPLACE_UPDATE_FAILED, IMAGE_MISMATCH, UPGRADE_POD_FAILED, UPGRADE_POST_FAILED):
        return "!!!"
    return ""


def _split_detail(detail):
    """Split detail string into (who, phase, conditions) for multi-column display.

    Input like: 'user=vk, sub=status, phase=Running, podIP=10.0.0.1, ContainersPaused=False(Pausing), Ready=True'
    Returns:    ('vk', 'Running', 'ContainersPaused=False(Pausing), Ready=True')

    For controller detail like: 'phase=Paused, Ready=False/PodReady, SandboxPaused=True/PauseSucceed'
    Returns:    ('', 'Paused', 'Ready=False/PodReady, SandboxPaused=True/PauseSucceed')
    """
    if not detail:
        return "", "", ""

    who = ""
    phase = ""
    conditions = []

    for part in detail.split(", "):
        part = part.strip()
        if part.startswith("user="):
            who = part[5:]
        elif part.startswith("phase="):
            phase = part[6:]
        elif part.startswith("sub=") or part.startswith("podIP="):
            continue
        else:
            conditions.append(part)

    return who, phase, ", ".join(conditions)


def print_report(report, verbose=False):
    """Print formatted diagnosis report."""
    _print_header(report, verbose)

    rounds = report["rounds"]
    anomaly_indices = {a["round_index"] for a in report["anomalies"]}

    if not rounds:
        print("\nNo lifecycle rounds detected.")

        # Stuck-reconcile diagnostic: detect repeated blocking conditions
        # when no lifecycle rounds are found (e.g., image mismatch, pod not resumed)
        image_mismatch_events = [e for e in report["timeline"] if e["event_type"] == IMAGE_MISMATCH]
        if image_mismatch_events:
            first = image_mismatch_events[0]
            last = image_mismatch_events[-1]
            count = len(image_mismatch_events)
            detail = first.get("detail", "")
            print(f"\n  [!] Stuck Reconcile Detected ({count} occurrences)")
            print(f"      First: {short_ts(first['timestamp'])}")
            print(f"      Last:  {short_ts(last['timestamp'])}")
            if detail:
                print(f"      Detail: {detail}")
            # Use sandbox CR phase to give accurate diagnosis
            sbx_phase = report.get('sandbox_phase')
            if sbx_phase == 'Resuming':
                print(f"      Root cause: init container image mismatch — resume operation is in")
                print(f"      progress but stuck at the final consistency check.")
                print(f"      The Pod is Running but cannot transition from Resuming → Running.")
            elif sbx_phase == 'Creating':
                print(f"      Root cause: init container image mismatch — create operation is in")
                print(f"      progress but stuck at the image consistency check.")
            elif sbx_phase == 'Upgrading':
                print(f"      Root cause: init container image mismatch — upgrade operation is in")
                print(f"      progress but stuck at the image consistency check.")
            elif sbx_phase in ('Running', 'Available'):
                print(f"      Root cause: init container image mismatch — sandbox is {sbx_phase}")
                print(f"      but Pod init container image differs from spec (may need pod recreate).")
            elif sbx_phase:
                print(f"      Root cause: init container image mismatch — sandbox phase is")
                print(f"      '{sbx_phase}', controller is waiting for image to converge.")
            else:
                print(f"      Root cause: init container image mismatch — controller is waiting")
                print(f"      for image update but it never completes.")
                print(f"      This may block a lifecycle operation in progress (e.g., resume).")
                print(f"      Tip: check 'kubectl get sandbox {report['sandbox_name']} -o yaml'")
                print(f"      for the current phase to confirm which operation is stuck.")

        if report["timeline"]:
            if verbose:
                print("\n## Raw Timeline\n")
                headers = ["Time", "Src", "Who", "Event", "Phase", "Conditions"]
                rows = []
                for evt in report["timeline"]:
                    marker = _evt_marker(evt)
                    event_label = f"{marker} {evt['label']}" if marker else evt["label"]
                    who, phase, conds = _split_detail(evt.get("detail", "") or "")
                    rows.append([
                        short_ts(evt["timestamp"]),
                        evt["source"],
                        who,
                        event_label,
                        phase,
                        conds,
                    ])
                print(fmt_table(headers, rows))
            else:
                print("\n## Raw Timeline\n")
                for evt in report["timeline"]:
                    ts = short_ts(evt["timestamp"])
                    src = evt["source"]
                    label = evt["label"]
                    detail = f"  ({evt['detail']})" if evt.get("detail") else ""
                    print(f"  {ts}  [{src:5s}]  {label}{detail}")
        print("\n" + "=" * 80)
        return

    for i, rnd in enumerate(rounds):
        _print_round(rnd, i, anomaly_indices, verbose, report["anomalies"])

    _print_summary(report)


def _print_round(rnd, index, anomaly_indices, verbose, anomalies=None):
    """Print a single round's output."""
    dur, complete = compute_round_duration(rnd)
    anomaly_entry = next((a for a in (anomalies or []) if a["round_index"] == index), None)
    is_anomaly = index in anomaly_indices
    is_hibernate_only = is_anomaly and anomaly_entry and anomaly_entry.get("hibernate_incomplete") and not any(
        a["round_index"] == index and not a.get("hibernate_incomplete") for a in (anomalies or []))

    round_type_label = rnd["type"]
    if rnd.get("is_hibernate"):
        round_type_label = f"{rnd['type']} (hibernate)"

    status = ""
    if dur is not None:
        if is_anomaly and not is_hibernate_only:
            status = f" — {fmt_duration(dur)} SLOW"
        else:
            status = f" — {fmt_duration(dur)} OK"
    elif not complete:
        elapsed = compute_round_elapsed(rnd)
        elapsed_str = fmt_duration(elapsed) if elapsed is not None else "?"
        if is_anomaly:
            status = f" — {elapsed_str} incomplete"
        else:
            status = f" — {elapsed_str} in progress"

    # Append hibernate deep-pause status
    if rnd.get("is_hibernate"):
        deep_ts = rnd.get("deep_pause_ts")
        if deep_ts:
            delay = rnd.get("deep_pause_delay", 0)
            status += f" | deep pause +{fmt_duration(delay)}"
        elif rnd.get("deep_pause_preempted"):
            pass  # resumed before deep pause window, normal
        else:
            elapsed_deep = rnd.get("deep_pause_elapsed", 0)
            if elapsed_deep > HIBERNATE_DEEP_PAUSE_THRESHOLD:
                status += f" | ⚠ NO DEEP PAUSE ({fmt_duration(elapsed_deep)} elapsed)"
            elif elapsed_deep > 0:
                status += f" | deep pause pending ({fmt_duration(elapsed_deep)} elapsed)"

    print(f"\n## Round {index + 1}: {round_type_label}{status}\n")

    if verbose:
        display_events = _milestone_events(rnd["events"])
        round_start = rnd["start"]["timestamp"] if rnd["start"] and rnd["start"]["timestamp"] else None
        headers = ["Time", "+T", "Event"]
        rows = []
        for evt in display_events:
            elapsed = ""
            if round_start and evt["timestamp"]:
                secs = (evt["timestamp"] - round_start).total_seconds()
                elapsed = f"+{int(secs)}s"
            rows.append([
                short_ts(evt["timestamp"]),
                elapsed,
                _compact_event_text(evt),
            ])
        if rows:
            print(fmt_table(headers, rows, ["l", "r", "l"]))
    else:
        display_events = _collapse_pausing_events(rnd["events"])
        if not is_anomaly:
            display_events = [e for e in display_events if e["source"] != "audit"]

        for evt in display_events:
            ts = short_ts(evt["timestamp"])
            src = evt["source"]
            label = evt["label"]
            detail = ""
            if evt.get("detail"):
                detail = f"  ({evt['detail']})"

            marker = " "
            if evt["event_type"] in (AVAILABLE, PAUSE_SUCCESS):
                marker = ">"
            elif evt["event_type"] in (ERROR, POST_INIT_FAIL, RESUME_MISMATCH, CREATE_FAILED,
                                       UPGRADE_POD_FAILED, UPGRADE_POST_FAILED):
                marker = "!"

            print(f"  {marker} {ts}  [{src:5s}]  {label}{detail}")

    if is_anomaly and not verbose and rnd["type"] in (ROUND_PAUSE, ROUND_RESUME, ROUND_UPGRADE):
        cond_timeline = _extract_condition_timeline(rnd["events"])
        if cond_timeline:
            print(f"\n  Pod Condition Timeline:")
            for ts, conds, user in cond_timeline:
                user_str = f"  ({user})" if user else ""
                print(f"    {short_ts(ts)}  {conds}{user_str}")

    if is_anomaly and not verbose and rnd["type"] == ROUND_CREATE:
        waiting_reasons = _extract_waiting_reasons(rnd["events"])
        if waiting_reasons:
            print(f"\n  Container Waiting Reasons:")
            for reason, image, count, container in waiting_reasons:
                img_str = f" — {image}" if image else ""
                print(f"    {reason}{img_str} (x{count}, container={container})")


def _print_header(report, verbose):
    """Print the report header."""
    print("=" * 80)
    print("  Sandbox Lifecycle Diagnosis")
    cluster_info = get_cluster_info(report['cluster_id'])
    cluster_type = cluster_info.get('scene') or cluster_info['type']
    print(f"  Cluster:   {report['cluster_id']} ({cluster_type})")
    print(f"  Sandbox:   {report['sandbox_name']}")
    acs_id = report.get('acs_instance_id')
    if acs_id:
        print(f"  ACS ID:    {acs_id}")
    sbx_phase = report.get('sandbox_phase')
    if sbx_phase:
        print(f"  Phase:     {sbx_phase}")
    print(f"  Duration:  {report['duration']}")
    ts = report['threshold_seconds']
    if ts is not None:
        print(f"  Threshold: {ts}s (override)")
    else:
        parts = " ".join(f"{k}:{v}s" for k, v in DEFAULT_THRESHOLDS.items())
        print(f"  Threshold: {parts}")
    print(f"  Events:    {report['timeline_count']} total "
          f"(ctrl={report['stats']['ctrl_events']}, "
          f"pod_audit={report['stats']['pod_audit_events']}, "
          f"sbx_audit={report['stats']['sbx_audit_events']})")
    if report['stats']['ctrl_events'] == 0:
        cluster_info = get_cluster_info(report['cluster_id'])
        scene = (cluster_info.get('scene') or '').lower()
        if scene == 'acs':
            print(f"  [!] Degraded: no controller logs (SLS auth expired, audit-only)")
        else:
            print(f"  [!] Warning: no controller log events found")
    ctrl_image = report.get('controller_image')
    if ctrl_image:
        version_match = re.search(r':v?(\d+\.\d+\.\d+)', ctrl_image)
        if version_match:
            version_str = version_match.group(1)
            print(f"  Controller: v{version_str}")
            parts = version_str.split(".")
            version_tuple = tuple(int(p) for p in parts)
            if version_tuple < (0, 5, 16):
                print(f"  [!] Controller version < v0.5.16, diagnosis may be inaccurate "
                      f"(missing phase started/finished logs)")
        else:
            tag = ctrl_image.rsplit(":", 1)[-1] if ":" in ctrl_image else "unknown"
            print(f"  Controller: {tag}")
    if verbose:
        print(f"  Mode:      verbose (all events in table format)")
    print(f"  Rounds:    {len(report['rounds'])}")
    print("=" * 80)


def _print_summary(report):
    """Print the summary section."""
    rounds = report["rounds"]
    anomalies = report["anomalies"]

    print(f"\n{'=' * 80}")
    print(f"## Summary")
    acs_id = report.get('acs_instance_id')
    if acs_id:
        print(f"  ACS ID: {acs_id}")
    sbx_phase = report.get('sandbox_phase')
    if sbx_phase:
        print(f"  Phase:  {sbx_phase}")
    print(f"  Rounds: {len(rounds)}")

    round_types = defaultdict(int)
    for rnd in rounds:
        round_types[rnd["type"]] += 1
    for rt, cnt in round_types.items():
        print(f"    {rt}: {cnt}")

    # Per-round table with time
    if rounds:
        headers = ["#", "Time", "Type", "Duration", "Status"]
        rows = []
        for i, rnd in enumerate(rounds):
            start_ts = rnd["start"]["timestamp"] if rnd["start"] and rnd["start"]["timestamp"] else None
            time_str = short_ts(start_ts) if start_ts else "?"
            dur, complete = compute_round_duration(rnd)
            if dur is not None:
                dur_str = fmt_duration(dur)
            else:
                elapsed = compute_round_elapsed(rnd)
                dur_str = fmt_duration(elapsed) if elapsed is not None else "?"
            is_anomaly = any(a["round_index"] == i for a in anomalies)
            anomaly_entry = next((a for a in anomalies if a["round_index"] == i), None)
            if anomaly_entry and anomaly_entry.get("hibernate_incomplete"):
                status = "NO DEEP PAUSE"
            elif complete:
                status = "SLOW" if is_anomaly else "OK"
            else:
                status = "incomplete" if is_anomaly else "in progress"
            type_label = rnd["type"]
            if rnd.get("is_hibernate"):
                type_label = f"{rnd['type']} (hibernate)"
            rows.append((str(i + 1), time_str, type_label, dur_str, status))
        print()
        print(fmt_table(headers, rows, ["r", "l", "l", "r", "l"]))

    if anomalies:
        print(f"\n  Anomalies: {len(anomalies)}")
        for a in anomalies:
            rnd = rounds[a["round_index"]]
            if a.get("stuck_resume_mismatch"):
                print(f"    Round {a['round_index'] + 1} ({a['round_type']}): "
                      f"stuck ResumeStageMismatch (controller did not recover)")
            elif a.get("hibernate_incomplete"):
                elapsed = a.get("hibernate_elapsed", 0)
                print(f"    Round {a['round_index'] + 1} ({a['round_type']}): "
                      f"hibernate deep pause not started after {fmt_duration(elapsed)}")
                print(f"      Root cause: VK did not report ContainersPaused.Reason=PauseReleased, "
                      f"Pod not deleted (expected ~15min after shallow pause)")
            else:
                incomplete = " (incomplete)" if a.get("incomplete") else ""
                print(f"    Round {a['round_index'] + 1} ({a['round_type']}): "
                      f"{fmt_duration(a['duration'])}{incomplete} "
                      f"(threshold: {a['threshold']}s)")

            if a["round_type"] == ROUND_PAUSE and not a.get("hibernate_incomplete"):
                cond_tl = _extract_condition_timeline(rnd["events"])
                paused_false = [c for c in cond_tl if "ContainersPaused=False" in c[1]]
                paused_true = [c for c in cond_tl if "ContainersPaused=True" in c[1]]
                if paused_false and paused_true:
                    gap = (paused_true[0][0] - paused_false[0][0]).total_seconds()
                    print(f"      Root cause: VK took {fmt_duration(gap)} to report ContainersPaused=True")
                elif paused_false and not paused_true:
                    pause_end = rnd["end"]
                    if pause_end and pause_end["timestamp"] and paused_false[0][0]:
                        gap = (pause_end["timestamp"] - paused_false[0][0]).total_seconds()
                        print(f"      Root cause: VK took {fmt_duration(gap)} to complete ContainersPaused (audit→ctrl)")
                    else:
                        print(f"      Root cause: VK delayed reporting ContainersPaused=True")

            if a["round_type"] == ROUND_RESUME:
                if a.get("stuck_resume_mismatch"):
                    print(f"      Root cause: Pod stuck in ContainersResumed=False(ResumeStageMismatch), "
                          f"controller did not recover (no pod recreate)")
                else:
                    cond_tl = _extract_condition_timeline(rnd["events"])
                    resumed_false = [c for c in cond_tl if "ContainersResumed=False" in c[1]]
                    resumed_true = [c for c in cond_tl if "ContainersResumed=True" in c[1]]
                    if resumed_false and resumed_true:
                        gap = (resumed_true[0][0] - resumed_false[0][0]).total_seconds()
                        print(f"      Root cause: VK took {fmt_duration(gap)} to report ContainersResumed=True")
                    elif resumed_false and not resumed_true:
                        resume_end = rnd["end"]
                        if resume_end and resume_end["timestamp"] and resumed_false[0][0]:
                            gap = (resume_end["timestamp"] - resumed_false[0][0]).total_seconds()
                            print(f"      Root cause: VK took {fmt_duration(gap)} to complete ContainersResumed (audit→ctrl)")
                        else:
                            print(f"      Root cause: VK delayed reporting ContainersResumed=True")

            if a["round_type"] == ROUND_CREATE:
                # Check for create pod failures (quota, admission, etc.)
                create_errors = _extract_create_errors(rnd["events"])
                if create_errors:
                    for err_msg, count in create_errors:
                        print(f"      Root cause: create pod failed (x{count}) — {err_msg}")

                # Check for container waiting reasons (ImagePullBackOff, etc.)
                waiting_reasons = _extract_waiting_reasons(rnd["events"])
                if waiting_reasons:
                    for reason, image, count, container in waiting_reasons:
                        img_str = f" — {image}" if image else ""
                        print(f"      Root cause: {reason}{img_str} (x{count}, container={container})")

            if a["round_type"] == ROUND_CLAIM:
                has_wait_ready = any(e["event_type"] == CLAIM_WAIT_READY for e in rnd["events"])
                has_success = rnd.get("end") is not None
                if has_wait_ready and not has_success:
                    print(f"      Root cause: claim stuck in WaitReady (InplaceUpdate not completed)")
                elif has_wait_ready:
                    print(f"      Root cause: InplaceUpdate WaitReady exceeded threshold")
                else:
                    print(f"      Root cause: claim did not complete in time")

            if a["round_type"] == ROUND_UPGRADE:
                if a.get("upgrade_failed"):
                    for e in rnd["events"]:
                        if e["event_type"] == UPGRADE_POD_FAILED:
                            err = e.get("detail", "unknown error")
                            print(f"      Root cause: UpgradePod step failed — {err}")
                            break
                        if e["event_type"] == UPGRADE_POST_FAILED:
                            err = e.get("detail", "unknown error")
                            print(f"      Root cause: postUpgrade step failed — {err}")
                            break
                else:
                    has_pre = any(e["event_type"] == UPGRADE_PRE_RESULT for e in rnd["events"])
                    has_pod_done = any(e["event_type"] == UPGRADE_POD_DONE for e in rnd["events"])
                    has_post = any(e["event_type"] == UPGRADE_POST_RESULT for e in rnd["events"])
                    if not has_pre:
                        print(f"      Root cause: upgrade stuck at PreUpgrade phase")
                    elif not has_pod_done:
                        print(f"      Root cause: upgrade stuck at UpgradePod phase (Pod rebuild)")
                    elif not has_post:
                        print(f"      Root cause: upgrade stuck at PostUpgrade phase")
                    else:
                        print(f"      Root cause: upgrade exceeded time threshold")
    else:
        print(f"\n  Anomalies: 0")

    print("=" * 80)


def print_report_section(report, section, verbose=False):
    """Print only a specific section of the report.

    section: 'header', 'summary', a round number like '1', or a range like '1-3'.
    """
    rounds = report["rounds"]
    anomaly_indices = {a["round_index"] for a in report["anomalies"]}

    if section == "header":
        _print_header(report, verbose)
        return

    if section == "summary":
        _print_summary(report)
        return

    # Parse round number or range
    m = re.match(r'^(\d+)(?:-(\d+))?$', section)
    if not m:
        print(f"Unknown section: {section}", file=sys.stderr)
        return

    start = int(m.group(1))
    end = int(m.group(2)) if m.group(2) else start

    for i in range(start - 1, min(end, len(rounds))):
        _print_round(rounds[i], i, anomaly_indices, verbose, report["anomalies"])


def main():
    parser = argparse.ArgumentParser(
        description="Diagnose a single sandbox's lifecycle"
    )
    parser.add_argument("cluster_id", help="Cluster ID")
    parser.add_argument("sandbox_name", help="Sandbox name")
    parser.add_argument(
        "--since", default="24h",
        help="Duration to query (default: 24h)"
    )
    parser.add_argument(
        "--threshold", type=int, default=None,
        help="Override anomaly threshold for all round types "
             "(default: per-type — Create:30s Pause:10s Resume:30s Delete:30s Claim:60s InplaceUpdate:30s Upgrade:120s)"
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Show all events (including audit) for every round in table format"
    )
    parser.add_argument(
        "--round", type=str, default=None,
        help="Output only a specific section: 'header', 'summary', or round number (1-based). "
             "Can also be a range like '1-3'. Omit to output everything."
    )
    parser.add_argument(
        "--json", action="store_true",
        help="Output raw JSON"
    )
    args = parser.parse_args()

    report = analyze(args.cluster_id, args.sandbox_name, args.since, args.threshold)

    if args.json:
        json_report = {
            k: v for k, v in report.items()
            if k != "timeline"
        }
        json_report["rounds"] = [
            {
                "type": r["type"],
                "start_time": r["start"]["timestamp"].isoformat() if r["start"] and r["start"]["timestamp"] else None,
                "end_time": r["end"]["timestamp"].isoformat() if r["end"] and r["end"]["timestamp"] else None,
                "duration": compute_round_duration(r)[0],
                "complete": compute_round_duration(r)[1],
                "event_count": len(r["events"]),
            }
            for r in report["rounds"]
        ]
        print(json.dumps(json_report, indent=2, ensure_ascii=False, default=str))
    elif args.round:
        print_report_section(report, args.round, verbose=args.verbose)
    else:
        print_report(report, verbose=args.verbose)


if __name__ == "__main__":
    main()
