import argparse
import re
import sys
import time

try:
    from scripts.measure_faults import append_rows, parse_time
except ImportError:                      # run as `python3 scripts/measure_partition.py`
    from measure_faults import append_rows, parse_time

FAULT_ID = 2

REFUSED_LINE = re.compile(r"rejected upload: not the leader|FAILED: could not copy the job to a majority")
COMMITTED_LINE = re.compile(r"job=(\S+) committed in log")
COPIED_LINE = re.compile(r"log: copied (\d+) entries, now (\d+) in log, (\d+) committed")
MANAGER_IN_PREFIX = re.compile(r"(manager-\d+)")


def manager_of(line):
    """The manager a log line came from, read from Docker's `<container> | ` prefix."""
    prefix, bar, _ = line.partition("|")
    if not bar:
        return None
    found = MANAGER_IN_PREFIX.search(prefix)
    return found.group(1) if found else None


def read_events(text):
    """Return (partitioned_at, healed_at, managers) for the LAST partition, or None if it was never healed."""
    current = None                       # [partitioned_at, managers, healed_at]
    for raw in text.splitlines():
        parts = raw.split()
        if len(parts) < 2:
            continue
        try:
            moment = float(parts[0])
        except ValueError:
            continue
        if parts[1] == "PARTITION":
            current = [moment, parts[2].split(",") if len(parts) > 2 else [], None]
        elif parts[1] == "HEAL" and current is not None and current[2] is None and moment >= current[0]:
            current[2] = moment
    if current is None or current[2] is None:
        return None
    return current[0], current[2], current[1]


def measure(lines, partitioned_at, healed_at, cut_off):
    """Return a dict of metrics. catchup_seconds is None when the logs do not show a full catch-up."""
    refused = 0
    majority_commits = 0
    replayed = {name: 0 for name in cut_off}
    caught_up = {}                       # manager -> moment it had everything and had committed it
    unattributed = 0

    for line in lines:
        moment = parse_time(line)
        if moment is None:
            continue
        name = manager_of(line)
        if name is None:
            unattributed += 1
            continue

        if partitioned_at <= moment <= healed_at:
            if name in cut_off and REFUSED_LINE.search(line):
                refused += 1
            found = COMMITTED_LINE.search(line)
            if found and name not in cut_off:
                majority_commits += 1

        if name in cut_off and moment >= healed_at and name not in caught_up:
            found = COPIED_LINE.search(line)
            if found:
                replayed[name] += int(found.group(1))
                in_log, committed = int(found.group(2)), int(found.group(3))
                if replayed[name] > 0 and committed >= in_log:
                    caught_up[name] = moment

    everyone = len(caught_up) == len(cut_off) and bool(cut_off)
    return {
        "writes_refused": refused,
        "majority_commits": majority_commits,
        "catchup_seconds": (max(caught_up.values()) - healed_at) if everyone else None,
        "entries_replayed": sum(replayed.values()),
        "not_caught_up": sorted(set(cut_off) - set(caught_up)),
        "unattributed_lines": unattributed,
    }


def main(argv=None, stdin=None):
    parser = argparse.ArgumentParser(description="Measure fault 2: partition and heal")
    parser.add_argument("--events", default="results/fault_events.log",
                        help="file written by partition_network.sh and heal_network.sh")
    parser.add_argument("--partitioned", help="comma list of cut-off managers (default: from the events file)")
    parser.add_argument("--partitioned-at", type=float, help="epoch seconds (default: from the events file)")
    parser.add_argument("--healed-at", type=float, help="epoch seconds (default: from the events file)")
    parser.add_argument("--csv", default="metrics/results.csv")
    parser.add_argument("--run-id", default=f"partition-{int(time.time())}")
    args = parser.parse_args(argv)

    cut_off = args.partitioned.split(",") if args.partitioned else None
    start, end = args.partitioned_at, args.healed_at
    if start is None or end is None or cut_off is None:
        try:
            with open(args.events) as handle:
                found = read_events(handle.read())
        except OSError:
            found = None
        if found is None:
            print(f"No PARTITION followed by HEAL in {args.events}. Run partition_network.sh, then "
                  f"heal_network.sh, or pass --partitioned, --partitioned-at and --healed-at.", file=sys.stderr)
            return 2
        start = found[0] if start is None else start
        end = found[1] if end is None else end
        cut_off = found[2] if cut_off is None else cut_off

    if end < start or not cut_off:
        print("The heal must come after the partition, and at least one manager must be cut off.", file=sys.stderr)
        return 2

    text = stdin if stdin is not None else sys.stdin.read()
    got = measure(text.splitlines(), start, end, cut_off)

    if got["unattributed_lines"] and not any(manager_of(line) for line in text.splitlines()):
        print("No log line has Docker's `<container> |` prefix, so lines cannot be tied to a manager. "
              "Do not use --no-log-prefix.", file=sys.stderr)
        return 2

    print(f"Partition of {', '.join(cut_off)} lasted {end - start:.0f} s")
    print(f"  writes refused by the cut-off managers: {got['writes_refused']}")
    print(f"  jobs committed by the connected managers meanwhile: {got['majority_commits']}")
    if got["writes_refused"] == 0:
        print("  note: no refused write was logged, so this run did not show the minority refusing writes")
    if got["majority_commits"] == 0:
        print("  note: no job was committed during the partition, so this run did not show the majority serving")

    if got["catchup_seconds"] is None:
        print(f"Catch-up NOT measured: {', '.join(got['not_caught_up'])} never logged a full catch-up after the heal "
              f"(write something during the partition so there is something to replay). Nothing was recorded.",
              file=sys.stderr)
        return 1

    print(f"  caught up {got['entries_replayed']} entries {got['catchup_seconds']:.2f} s after the heal")
    append_rows(
        args.csv, FAULT_ID,
        [("writes_refused", got["writes_refused"], "writes"),
         ("majority_commits", got["majority_commits"], "writes"),
         ("catchup_seconds", f"{got['catchup_seconds']:.2f}", "s"),
         ("entries_replayed", got["entries_replayed"], "entries")],
        args.run_id,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
