#!/usr/bin/env python3
"""Sandbox lifecycle diagnosis tool.

Queries audit logs and controller logs for a single sandbox,
builds a unified timeline grouped by lifecycle rounds,
and detects anomalies based on time thresholds.

Reference: docs/analysis/acs-sandbox-lifecycle.md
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
    """Return the SLS project name for the cluster's region.

    For ACS clusters, both audit and controller logs are in acs-meta-k8s-log-<region>.
    For ACK clusters, use ali cs <id> sls/audit commands directly.
    """
    info = get_cluster_info(cluster_id)
    region = info.get("region", "cn-hangzhou")
    return f"acs-meta-k8s-log-{region}"


def get_ctrl_logstore(cluster_id):
    """Return the controller logstore name for the cluster type."""
    if is_acs_cluster(cluster_id):
        return "meta-container-stdout"
    return "agent-sandbox-controller"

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
CTRL_OTHER = "CTRL_OTHER"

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
    AUDIT_POD_CREATE: "Pod created",
    AUDIT_POD_DELETE: "Pod deleted",
    AUDIT_POD_PATCH: "Pod patched",
    AUDIT_POD_UPDATE: "Pod updated",
    AUDIT_SBX_CREATE: "Sandbox created",
    AUDIT_SBX_DELETE: "Sandbox deleted",
    AUDIT_SBX_UPDATE_SPEC: "Sandbox spec updated",
    AUDIT_SBX_UPDATE_STATUS: "Sandbox status updated",
    AUDIT_SBX_PATCH: "Sandbox patched",
}

# Lifecycle round types
ROUND_CREATE = "Create"
ROUND_PAUSE = "Pause"
ROUND_RESUME = "Resume"
ROUND_DELETE = "Delete"
ROUND_UPGRADE = "Upgrade"

DEFAULT_THRESHOLDS = {
    ROUND_CREATE: 30,
    ROUND_PAUSE: 10,
    ROUND_RESUME: 30,
    ROUND_DELETE: 30,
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

    Audit logs are stored in the cluster's own SLS project.
    For ACS clusters: acs-meta-k8s-log-cn-<region>
    For ACK clusters: use ali cs <id> audit command.
    """
    all_output = []
    page = 0
    while True:
        page += 1
        if is_acs_cluster(cluster_id):
            info = get_cluster_info(cluster_id)
            region = info.get("region", "cn-hangzhou")
            project = f"acs-meta-k8s-log-{region}"
            full_query = f"__topic__: {cluster_id} and {query}"
            cmd = [
                ALI_BIN, "sls", project, "audit-k8s-log",
                "--page-size", str(PAGE_SIZE),
                "--page", str(page),
                "--since", duration,
                full_query,
            ]
        else:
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
    logstore = get_ctrl_logstore(cluster_id)
    try:
        result = subprocess.run(
            [ALI_BIN, "cs", meta_id, "sls", logstore,
             "--page-size", "1", "--since", "1h", "*"],
            capture_output=True, text=True, timeout=30,
        )
        return "sls login success" in result.stderr or "sls login success" in result.stdout
    except Exception:
        return False


def run_sls_query(cluster_id, duration, query):
    """Run controller SLS query with pagination.

    For ACS clusters, queries acs-meta-k8s-log SLS project with meta-container-stdout logstore.
    Auto-refreshes auth via meta cluster on first auth failure.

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
        if is_acs_cluster(cluster_id):
            project = get_sls_project(cluster_id)
            logstore = get_ctrl_logstore(cluster_id)
            full_query = f"_namespace_: {cluster_id} and {query}"
            cmd = [
                ALI_BIN, "sls", project, logstore,
                "--page-size", str(PAGE_SIZE),
                "--page", str(page),
                "--since", duration,
                full_query,
            ]
        else:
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
            return all_lines, _sls_image_name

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

        for cond_type in ("Ready", "SandboxPaused", "SandboxResumed", "RuntimeInitialized"):
            cond = _find_condition(status, cond_type)
            if cond:
                s = cond.get("status", "?")
                reason = cond.get("reason", "")
                label = f"{cond_type}={s}"
                if reason:
                    label += f"/{reason}"
                details.append(label)

        return ", ".join(details) if details else None

    # Fallback: regex-based extraction (handles escaped quotes from klog)
    details = []
    for phase in ("Running", "Paused", "Resuming", "Pending"):
        if re.search(rf'\\?"phase\\?"\s*:\\?\s*\\?"{phase}\\?"', line):
            details.append(f"phase={phase}")
            break

    for cond in ("Ready", "SandboxPaused", "SandboxResumed"):
        cm = re.search(
            rf'\\?"type\\?"\s*:\\?\s*\\?"{cond}\\?"[^}}]*\\?"status\\?"\s*:\\?\s*\\?"(\w+)\\?"', line
        )
        if cm:
            details.append(f"{cond}={cm.group(1)}")

    return ", ".join(details) if details else None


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

    if event_type == CREATE_FAILED:
        detail = _extract_error_detail(line)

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
            if ctype in ("ContainersPaused", "ContainersResumed", "Ready", "PodScheduled"):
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
            if ctype in ("Ready", "SandboxPaused", "SandboxResumed"):
                cstatus = c.get("status", "?")
                reason = c.get("reason", "")
                label = f"{ctype}={cstatus}"
                if reason:
                    label += f"({reason})"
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
    if resource_type == "pods":
        cond_detail = _extract_pod_conditions(record)
        if cond_detail:
            detail_parts.append(cond_detail)
    else:
        sbx_detail = _extract_sbx_status(record)
        if sbx_detail:
            detail_parts.append(sbx_detail)
            if event_type == AUDIT_SBX_UPDATE_STATUS:
                if "phase=Running" in sbx_detail and "Ready=True" in sbx_detail:
                    event_type = AVAILABLE
                elif "SandboxPaused=True" in sbx_detail:
                    event_type = PAUSE_SUCCESS

    return {
        "timestamp": ts,
        "source": "audit",
        "event_type": event_type,
        "label": label,
        "detail": ", ".join(detail_parts),
        "raw": f"{verb} {resource_type}/{subresource} at {ts_str}",
    }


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
    if "eci-agent" in combined or "virtual-kubelet" in combined:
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
            # ── New round preempts current ──
            elif et == PHASE_STARTED:
                rounds.append(current)
                rtype = _round_type_from_phase(evt.get("detail", ""))
                current = _new_round(rtype, evt) if rtype else None
            elif et == DELETE_STARTED:
                rounds.append(current)
                current = _new_round(ROUND_DELETE, evt)
            elif et == PATCH_PAUSE and current["type"] not in (ROUND_PAUSE,):
                rounds.append(current)
                current = _new_round(ROUND_PAUSE, evt)
            elif et == CREATE and current["type"] == ROUND_RESUME:
                if current["start"] is None or current["start"]["event_type"] != PHASE_STARTED:
                    current["start"] = evt

    if current is not None:
        rounds.append(current)

    return rounds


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

    # Build timeline
    timeline = build_timeline(ctrl_events, pod_audit_events, sbx_audit_events)

    # Detect rounds
    rounds = detect_rounds(timeline)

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

    return {
        "cluster_id": cluster_id,
        "sandbox_name": sandbox_name,
        "duration": duration,
        "threshold_seconds": threshold_sec,
        "controller_image": controller_image,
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
    if evt["event_type"] in (AVAILABLE, PAUSE_SUCCESS):
        return ">>>"
    if evt["event_type"] in (ERROR, POST_INIT_FAIL, RESUME_MISMATCH, CREATE_FAILED, CSI_MOUNT_FAIL):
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
        _print_round(rnd, i, anomaly_indices, verbose)

    _print_summary(report)


def _print_round(rnd, index, anomaly_indices, verbose):
    """Print a single round's output."""
    dur, complete = compute_round_duration(rnd)
    is_anomaly = index in anomaly_indices

    status = ""
    if dur is not None:
        if is_anomaly:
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

    print(f"\n## Round {index + 1}: {rnd['type']}{status}\n")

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
            elif evt["event_type"] in (ERROR, POST_INIT_FAIL, RESUME_MISMATCH, CREATE_FAILED):
                marker = "!"

            print(f"  {marker} {ts}  [{src:5s}]  {label}{detail}")

    if is_anomaly and not verbose and rnd["type"] in (ROUND_PAUSE, ROUND_RESUME):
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
            if complete:
                status = "SLOW" if is_anomaly else "OK"
            else:
                status = "incomplete" if is_anomaly else "in progress"
            rows.append((str(i + 1), time_str, rnd["type"], dur_str, status))
        print()
        print(fmt_table(headers, rows, ["r", "l", "l", "r", "l"]))

    if anomalies:
        print(f"\n  Anomalies: {len(anomalies)}")
        for a in anomalies:
            rnd = rounds[a["round_index"]]
            if a.get("stuck_resume_mismatch"):
                print(f"    Round {a['round_index'] + 1} ({a['round_type']}): "
                      f"stuck ResumeStageMismatch (controller did not recover)")
            else:
                incomplete = " (incomplete)" if a.get("incomplete") else ""
                print(f"    Round {a['round_index'] + 1} ({a['round_type']}): "
                      f"{fmt_duration(a['duration'])}{incomplete} "
                      f"(threshold: {a['threshold']}s)")

            if a["round_type"] == ROUND_PAUSE:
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
        _print_round(rounds[i], i, anomaly_indices, verbose)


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
             "(default: per-type — Create:30s Pause:10s Resume:30s Delete:30s)"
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
