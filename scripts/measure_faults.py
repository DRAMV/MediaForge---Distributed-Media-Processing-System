import argparse
import csv
import re
import sys
import time

from pathlib import Path
from datetime import datetime, timezone


CSV_HEADER = [
    "fault_id", "metric", "value",
    "unit", "run_id", "timestamp"
]

TIME = re.compile(
    r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z"
)

LEADER_LINE = re.compile(
    r"\[(manager-\d+)\] term=(\d+) became LEADER"
)

COPY_LINE = re.compile(
    r"log: copied (\d+) entries, now (\d+) in log, (\d+) committed"
)


def parse_time(text):
    """Convert a Docker timestamp into seconds."""

    found = TIME.search(text)

    if not found:
        return None

    whole = found.group(1)
    fraction = found.group(2) or "0"

    moment = datetime.strptime(
        whole, "%Y-%m-%dT%H:%M:%S"
    ).replace(tzinfo=timezone.utc)

    return (
        moment.timestamp()
        + int(fraction[:6].ljust(6, "0")) / 1_000_000
    )


def election_seconds(lines, killed_at, killed_name):
    """Find the earliest new leader elected after the failure."""

    candidates = []

    for line in lines:
        leader = LEADER_LINE.search(line)
        moment = parse_time(line)

        if not leader or moment is None:
            continue

        name = leader.group(1)
        term = int(leader.group(2))

        if name != killed_name and moment >= killed_at:
            candidates.append((moment, name, term))

    if not candidates:
        return None

    moment, name, term = min(
        candidates,
        key=lambda event: event[0]
    )

    return moment - killed_at, name, term


def catchup(lines):
    """Measure replayed entries and time to local commit completion."""

    start = None
    replayed = 0

    for line in lines:
        moment = parse_time(line)

        if moment is None:
            continue

        if start is None:
            start = moment

        copied = COPY_LINE.search(line)

        if not copied:
            continue

        replayed += int(copied.group(1))

        in_log = int(copied.group(2))
        committed = int(copied.group(3))

        if replayed > 0 and committed >= in_log:
            return replayed, moment - start

    return None


def append_rows(csv_path, fault_id, metrics, run_id):
    """Append measurement results, creating the CSV if necessary."""

    path = Path(csv_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    is_new = not path.exists() or path.stat().st_size == 0

    stamp = datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    with path.open("a", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")

        if is_new:
            writer.writerow(CSV_HEADER)

        for metric, value, unit in metrics:
            writer.writerow([
                fault_id,
                metric,
                value,
                unit,
                run_id,
                stamp
            ])


def main(argv=None, stdin=None):
    parser = argparse.ArgumentParser(
        description="Measure manager fault recovery"
    )

    sub = parser.add_subparsers(dest="what", required=True)

    for name in ("election", "catchup"):
        part = sub.add_parser(name)

        part.add_argument(
            "--csv",
            default="metrics/results.csv"
        )

        part.add_argument(
            "--run-id",
            default=f"run-{int(time.time())}"
        )

        if name == "election":
            part.add_argument("--killed", required=True)
            part.add_argument("--killed-at", required=True)

    args = parser.parse_args(argv)

    lines = (
        stdin if stdin is not None else sys.stdin.read()
    ).splitlines()

    if args.what == "election":
        killed_at = parse_time(args.killed_at)

        if killed_at is None:
            print("Invalid failure timestamp", file=sys.stderr)
            return 2

        found = election_seconds(
            lines,
            killed_at,
            args.killed
        )

        if found is None:
            print("No new leader found", file=sys.stderr)
            return 1

        seconds, leader, term = found

        print(
            f"New leader {leader} "
            f"(term {term}) after {seconds:.2f} s"
        )

        append_rows(
            args.csv,
            1,
            [("election_seconds", f"{seconds:.2f}", "s")],
            args.run_id
        )

        return 0

    found = catchup(lines)

    if found is None:
        print("Catch-up not detected", file=sys.stderr)
        return 1

    replayed, seconds = found

    print(
        f"Caught up: {replayed} entries replayed "
        f"in {seconds:.2f} s"
    )

    append_rows(
        args.csv,
        4,
        [
            ("entries_replayed", replayed, "entries"),
            ("catchup_seconds", f"{seconds:.2f}", "s")
        ],
        args.run_id
    )

    return 0


if __name__ == "__main__":
    sys.exit(main())