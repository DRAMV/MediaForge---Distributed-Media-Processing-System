import argparse
import re
import sys
import time

try:
    from scripts.measure_faults import append_rows, parse_time
except ImportError:                      # run as `python3 scripts/measure_worker_failure.py`
    from measure_faults import append_rows, parse_time

FAULT_ID = "worker_kill"

DEAD_LINE = re.compile(r"worker (\S+) DEAD \(silent")
REQUEUE_LINE = re.compile(r"requeued job=(\S+) attempt=(\d+)")
REQUEUE_LOG_LINE = re.compile(r"(\S+) requeued, attempt (\d+) committed in log")
DELIVERED_LINE = re.compile(r"\[H9\] delivered job=(\S+)")


def measure(lines, killed_at, killed_worker):
    """Return a dict of metric -> value, with None for what the logs do not show."""
    detected_at = None
    requeued = {}          # job_id -> time of its first requeue after the kill
    delivered = {}         # job_id -> time it was delivered

    for line in lines:
        moment = parse_time(line)
        if moment is None or moment < killed_at:
            continue

        found = DEAD_LINE.search(line)
        if found and found.group(1) == killed_worker and detected_at is None:
            detected_at = moment

        found = REQUEUE_LINE.search(line) or REQUEUE_LOG_LINE.search(line)
        if found:
            requeued.setdefault(found.group(1), moment)

        found = DELIVERED_LINE.search(line)
        if found:
            delivered.setdefault(found.group(1), moment)

    recovered = {job: delivered[job] for job in requeued
                 if job in delivered and delivered[job] >= requeued[job]}

    return {
        "detection_seconds": None if detected_at is None else detected_at - killed_at,
        "reassign_seconds": (min(requeued.values()) - killed_at) if requeued else None,
        "recovery_seconds": (max(recovered.values()) - killed_at)
                            if requeued and len(recovered) == len(requeued) else None,
        "tasks_reassigned": len(requeued),
        "work_lost": len(requeued) - len(recovered),
    }


def main(argv=None, stdin=None):
    parser = argparse.ArgumentParser(description="Measure recovery after a worker kill")
    parser.add_argument("--killed", required=True, help="worker id that was killed")
    parser.add_argument("--killed-at", required=True, help="Docker FinishedAt timestamp")
    parser.add_argument("--csv", default="metrics/results.csv")
    parser.add_argument("--run-id", default=f"worker-kill-{int(time.time())}")
    args = parser.parse_args(argv)

    killed_at = parse_time(args.killed_at)
    if killed_at is None:
        print("Invalid failure timestamp", file=sys.stderr)
        return 2

    lines = (stdin if stdin is not None else sys.stdin.read()).splitlines()
    result = measure(lines, killed_at, args.killed)

    if result["detection_seconds"] is None:
        print(f"No 'worker {args.killed} DEAD' line after the kill. Are heartbeats on "
              f"(FARM_ENABLE_HEARTBEATS=1) and was the worker id spelled right?",
              file=sys.stderr)
        return 1

    rows = [("detection_seconds", f"{result['detection_seconds']:.2f}", "s")]
    for name in ("reassign_seconds", "recovery_seconds"):
        if result[name] is not None:
            rows.append((name, f"{result[name]:.2f}", "s"))
    rows.append(("tasks_reassigned", result["tasks_reassigned"], "jobs"))
    rows.append(("work_lost", result["work_lost"], "jobs"))
    append_rows(args.csv, FAULT_ID, rows, args.run_id)

    print(f"Worker {args.killed}: detected after {result['detection_seconds']:.2f} s")
    if result["tasks_reassigned"] == 0:
        print("Nothing was reassigned: the job it was running was not requeued.",
              file=sys.stderr)
        return 1
    print(f"Reassigned {result['tasks_reassigned']} job(s) after "
          f"{result['reassign_seconds']:.2f} s; lost {result['work_lost']}")
    if result["recovery_seconds"] is not None:
        print(f"All reassigned work delivered {result['recovery_seconds']:.2f} s after the kill")
    return 0 if result["work_lost"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())