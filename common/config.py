"""
Every value that can differ between machines is read from an environment
variable (prefix FARM_) with a sane default, so:

  - local run:   defaults just work (same ports as phase 1)
  - docker run:  docker-compose.yml sets the FARM_* env vars
  - mechanisms:  each one sits behind a flag, default OFF, so the happy
                 path from phase 1 never breaks while they are developed

Import style everywhere in the codebase:
    from common import config
    port = config.MANAGER_PORT
"""

import os
import socket


# ---- tiny env helpers (do not touch) ----------------------------------------
def _str(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "1" if default else "0").strip().lower()
    return raw in ("1", "true", "yes", "on")


def _list(name: str, default: str) -> list:
    return [x.strip() for x in os.environ.get(name, default).split(",") if x.strip()]



MANAGER_PORT = _int("FARM_MANAGER_PORT", 50051)
MANAGER_ADDRESS = _str("FARM_MANAGER_ADDRESS", f"localhost:{MANAGER_PORT}")
WORKER_PORT = _int("FARM_WORKER_PORT", 50052)

WORKER_CONCURRENCY = _int("FARM_WORKER_CONCURRENCY", 4)
STATUS_PORT = _int("FARM_STATUS_PORT", 8080)
MANAGER_STATUS_PORT = _int("FARM_MANAGER_STATUS_PORT", 8082)  # M4: manager HTTP /api/status (0 = disabled)
MANAGER_STATUS_HOST = _str("FARM_MANAGER_STATUS_HOST", "")    # M4: bind host ("" -> FARM_STATUS_HOST or 127.0.0.1)

# Who am I? Docker gives each container a unique hostname automatically.
# Local run with 2 workers on one PC: start them with FARM_WORKER_ID=worker-1 / worker-2.
WORKER_ID = _str("FARM_WORKER_ID", socket.gethostname())

# M2's worker registry (comma-separated). Phase-1 default = the one worker.
WORKER_ADDRESSES = _list("FARM_WORKERS", f"localhost:{WORKER_PORT}")

# ---- gRPC message limits (shared by every channel and server) -----------------
MAX_MSG = _int("FARM_MAX_MSG", 64 * 1024 * 1024)
CHANNEL_OPTIONS = [
    ("grpc.max_send_message_length", MAX_MSG),
    ("grpc.max_receive_message_length", MAX_MSG),
]

# ---- timeouts (seconds) -------------------------------------------------------
CLIENT_RPC_TIMEOUT = _float("FARM_CLIENT_TIMEOUT", 60.0)      # client waits for UploadVideo; must exceed JOB_RESULT_TIMEOUT
WORKER_ACK_TIMEOUT = _float("FARM_WORKER_ACK_TIMEOUT", 5.0)   # manager waits for SubmitJob ack
JOB_RESULT_TIMEOUT = _float("FARM_JOB_RESULT_TIMEOUT", 30.0)  # manager waits for ReportResult
GRACE_SECONDS = _float("FARM_GRACE", 2.0)                     # server.stop(grace=...) on Ctrl+C

# ---- processing ---------------------------------------------------------------
TASK_TYPES = ("transcode", "thumbnail", "subtitles", "moderation")
DEFAULT_TASK = _str("FARM_DEFAULT_TASK", "transcode")
PROCESS_SECONDS = _float("FARM_PROCESS_SECONDS", 2.0)         # dummy processing duration
RESULTS_DIR = _str("FARM_RESULTS_DIR", "results")

# ---- mechanism flags (default OFF = phase-1 behaviour) ------------------------
ENABLE_CLOCKS = _bool("FARM_ENABLE_CLOCKS", False)            # M1: lamport stamps on jobs/logs
ENABLE_SKEW_WATCH = _bool("FARM_ENABLE_SKEW_WATCH", False)    # M1: warn when the wall clock was shifted
SKEW_MAX_DRIFT = _float("FARM_SKEW_MAX_DRIFT", 2.0)           # M1: allowed drift in seconds before warning
CLOCK_CONTROL_FILE = _str("FARM_CLOCK_CONTROL_FILE", "/tmp/farm_clock_offset")  # M1: file the skew demo writes; "" = off
ENABLE_HEARTBEATS = _bool("FARM_ENABLE_HEARTBEATS", False)    # M3: worker pings
HEARTBEAT_INTERVAL = _float("FARM_HEARTBEAT_INTERVAL", 5.0)  # M3: ping every N s
HEARTBEAT_TARGETS = _list("FARM_HEARTBEAT_TARGETS", MANAGER_ADDRESS) or [MANAGER_ADDRESS]  # M3: every manager that gets this worker's pings
DEAD_AFTER_SILENCE = _float("FARM_DEAD_AFTER_SILENCE", 15.0)  # M3: ALIVE -> DEAD after N s quiet
ENABLE_LEASES = _bool("FARM_ENABLE_LEASES", False)            # M4: jobs expire and get requeued
LEASE_SECONDS = _float("FARM_LEASE_SECONDS", 15.0)            # M4: lease duration
MAX_ATTEMPTS = _int("FARM_MAX_ATTEMPTS", 3)                   # M3: stop requeueing after N tries, mark job failed
ENABLE_DEDUP = _bool("FARM_ENABLE_DEDUP", False)              # M4: same job_id processed once
PUBLISHER_URL = _str("FARM_PUBLISHER_URL", "")                # M4: mock publisher base URL ("" = disabled)
ENABLE_SCHEDULES = _bool("FARM_ENABLE_SCHEDULES", False)      # M1: leader-only timer for scheduled jobs
SCHEDULE_TICK = _float("FARM_SCHEDULE_TICK", 0.5)             # M1: how often the timer wakes (seconds)
DEMO_SCHEDULE_IN = _float("FARM_DEMO_SCHEDULE_IN", 0.0)       # M1: demo hook - leader arms one schedule N s after taking over (0 = off)

# ---- v3: Raft leader election + replicated log (M2 consumes these) -------------
# NOTE: RAFT heartbeat (leader->followers, sub-second) is NOT the worker
# heartbeat above (worker->manager, seconds). Two different things.
NODE_ID = _str("FARM_NODE_ID", socket.gethostname())            # who am I as a manager peer
PEER_ADDRESSES = _list("FARM_PEERS", "localhost:50051")         # ALL manager addresses, incl. self
ENABLE_ELECTION = _bool("FARM_ENABLE_ELECTION", False)          # OFF = single manager, phase-1 behaviour
ELECTION_TIMEOUT_MIN = _float("FARM_ELECTION_TIMEOUT_MIN", 1.5) # randomized per node between min..max
ELECTION_TIMEOUT_MAX = _float("FARM_ELECTION_TIMEOUT_MAX", 3.0)
RAFT_HEARTBEAT_INTERVAL = _float("FARM_RAFT_HEARTBEAT", 0.5)    # leader -> followers AppendEntries



#-----------moderation and subs ------- (new additions start here)
SUBTITLE_MODEL = _str("FARM_SUBTITLE_MODEL", "base")
SUBTITLE_LANGUAGE = _str("FARM_SUBTITLE_LANGUAGE", "")

MODERATION_MODEL = _str(
    "FARM_MODERATION_MODEL",
    "Falconsai/nsfw_image_detection",
)

MODERATION_THRESHOLD = _float("FARM_MODERATION_THRESHOLD", 0.80)
MODERATION_INTERVAL = _float("FARM_MODERATION_INTERVAL", 2.0)
MODERATION_MAX_SECONDS = _float("FARM_MODERATION_MAX_SECONDS", 120.0)

#-----------moderation and subs ------- (new additions end here)

def summary(component: str) -> str:
    """One dump for startup logs, e.g. print(config.summary('manager'))."""
    return (
        f"[{component}] config:\n"
        f"  manager={MANAGER_ADDRESS}  workers={WORKER_ADDRESSES}\n"
        f"  worker_id={WORKER_ID}  max_msg={MAX_MSG // (1024 * 1024)}MB\n"
        f"  timeouts: client={CLIENT_RPC_TIMEOUT}s ack={WORKER_ACK_TIMEOUT}s "
        f"result={JOB_RESULT_TIMEOUT}s grace={GRACE_SECONDS}s\n"
        f"  tasks={list(TASK_TYPES)}  process={PROCESS_SECONDS}s  results_dir={RESULTS_DIR}\n"
        f"  node_id={NODE_ID}  peers={PEER_ADDRESSES}  election={ENABLE_ELECTION} "
        f"(timeout {ELECTION_TIMEOUT_MIN}-{ELECTION_TIMEOUT_MAX}s, "
        f"raft_hb={RAFT_HEARTBEAT_INTERVAL}s)\n"
        f"  flags: clocks={ENABLE_CLOCKS} heartbeats={ENABLE_HEARTBEATS} "
        f"leases={ENABLE_LEASES} dedup={ENABLE_DEDUP} "
        f"max_attempts={MAX_ATTEMPTS} skew_watch={ENABLE_SKEW_WATCH}"
    )
