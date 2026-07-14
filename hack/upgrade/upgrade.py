import argparse
import os
import sys
import time

from e2b import SandboxException, SandboxNotFoundException
from e2b_code_interpreter import Sandbox

# E2B domain and API key: must be provided via environment variables
E2B_DOMAIN = os.environ.get("E2B_DOMAIN")
E2B_API_KEY = os.environ.get("E2B_API_KEY")
if not E2B_DOMAIN or not E2B_API_KEY:
    print("Error: E2B_DOMAIN and E2B_API_KEY environment variables are required")
    sys.exit(1)

# Parse command-line arguments
parser = argparse.ArgumentParser(description="Upgrade a single sandbox via snapshot rebuild")
parser.add_argument("--name", required=True, help="Sandbox name (metadata.name)")
parser.add_argument("-n", "--namespace", default="default", help="Sandbox namespace (default: default)")
args = parser.parse_args()
SANDBOX_NAME = args.name
SANDBOX_NAMESPACE = args.namespace

# Snapshot wait timeout in seconds (server-side sync wait for checkpoint completion)
SNAPSHOT_WAIT_SUCCESS_SECONDS = 120

# Polling config for waiting sandbox deletion
KILL_WAIT_TIMEOUT = 120
KILL_POLL_INTERVAL = 3

# Clone config: server-side timeout and wait-ready timeout (seconds)
# These control how long the server waits for Pod creation and readiness
CLONE_TIMEOUT_SECONDS = 600
WAIT_READY_TIMEOUT_SECONDS = 600

# Retry config for clone (handles ALB 504, 409 conflict)
RETRY_TIMEOUT = 600
RETRY_INTERVAL = 5


# ---------------------------------------------------------------------------
# Clone helper
# ---------------------------------------------------------------------------

def clone_from_snapshot(snapshot_id, sandbox_id, metadata):
    """
    Create a new sandbox from a snapshot, handling 409 (old CR deleting)
    and 504 (ALB timeout) with retries. Returns the new Sandbox instance.
    Domain and API key are read from E2B_DOMAIN/E2B_API_KEY env vars by the SDK.
    """
    try:
        new_sbx = Sandbox.create(
            template=snapshot_id,
            timeout=0,
            metadata=metadata,
        )
        print(f"    New sandbox created: {new_sbx.sandbox_id}")
        return new_sbx
    except SandboxException as e:
        err_str = str(e)
        if "409" in err_str:
            print(f"    Got 409 (old CR still deleting), retrying create...")
            create_deadline = time.time() + RETRY_TIMEOUT
            while time.time() < create_deadline:
                time.sleep(RETRY_INTERVAL)
                try:
                    new_sbx = Sandbox.create(
                        template=snapshot_id,
                        timeout=0,
                        metadata=metadata,
                    )
                    print(f"    New sandbox created: {new_sbx.sandbox_id}")
                    return new_sbx
                except SandboxException as retry_err:
                    if "409" in str(retry_err):
                        continue
                    raise
            raise TimeoutError(f"Sandbox {sandbox_id} still conflicting after {RETRY_TIMEOUT}s")
        elif "504" not in err_str:
            raise
        print(f"    Got ALB 504, sandbox may still be creating on server. Polling...")
        deadline = time.time() + RETRY_TIMEOUT
        while time.time() < deadline:
            time.sleep(RETRY_INTERVAL)
            try:
                new_sbx = Sandbox.connect(
                    sandbox_id=sandbox_id,
                    timeout=300,
                )
                print(f"    Sandbox is up! id: {new_sbx.sandbox_id}")
                return new_sbx
            except SandboxNotFoundException:
                continue
        raise TimeoutError(f"Sandbox {sandbox_id} not ready after {RETRY_TIMEOUT}s")

# ── Step 1: Connect to the existing sandbox ──

sandbox_id = f"{SANDBOX_NAMESPACE}--{SANDBOX_NAME}"
print(f"[1] Connecting to sandbox: {sandbox_id}")

try:
    sbx = Sandbox.connect(
        sandbox_id=sandbox_id,
        domain=E2B_DOMAIN,
        api_key=E2B_API_KEY,
        timeout=300,
    )
except Exception as e:
    print(f"[1] Failed to connect: {e}")
    raise
print(f"    Connected. sandbox id: {sbx.sandbox_id}")

# ── Step 2: Create a snapshot ──

print(f"[2] Creating snapshot...")
try:
    snapshot_info = sbx.create_snapshot(
        headers={
            "x-e2b-kruise-snapshot-keep-running": "false",
            "x-e2b-kruise-snapshot-wait-success-seconds": str(SNAPSHOT_WAIT_SUCCESS_SECONDS),
        },
    )
except Exception as e:
    print(f"[2] Failed to create snapshot: {e}")
    raise
snapshot_id = snapshot_info.snapshot_id
print(f"    Snapshot created: {snapshot_id}")

# ── Step 3: Kill the original sandbox and wait for it to be fully gone ──

print(f"[3] Killing original sandbox: {sandbox_id}")
sbx.kill()
print(f"    Kill request sent, waiting for sandbox to be fully removed...")

deadline = time.time() + KILL_WAIT_TIMEOUT
while time.time() < deadline:
    try:
        Sandbox.get_info(
            sandbox_id=sandbox_id,
            domain=E2B_DOMAIN,
            api_key=E2B_API_KEY,
        )
        time.sleep(KILL_POLL_INTERVAL)
    except SandboxNotFoundException:
        break
    except Exception:
        # sandbox may be in 'dead' state which SDK can't parse, treat as gone
        break
else:
    raise TimeoutError(f"Sandbox {sandbox_id} still exists after {KILL_WAIT_TIMEOUT}s")

print(f"    Sandbox fully removed.")

# ── Step 4: Recreate sandbox from snapshot with the same name ──

print(f"[4] Creating new sandbox from snapshot '{snapshot_id}' with name '{SANDBOX_NAME}'...")

metadata = {
    "e2b.agents.kruise.io/sandbox-name": SANDBOX_NAME,
    "e2b.agents.kruise.io/never-timeout": "true",
    "e2b.agents.kruise.io/reserve-failed-sandbox-for": "forever",
}

clone_from_snapshot(snapshot_id, sandbox_id, metadata)
print(f"    Done!")
