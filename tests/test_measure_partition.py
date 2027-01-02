import csv
import tempfile
from pathlib import Path

from scripts import measure_partition as mp

P = 1798800000.0          # the partition, in epoch seconds
H = P + 30                # the heal
CUT = ["manager-4", "manager-5"]


def stamp(epoch):
    import datetime
    moment = datetime.datetime.fromtimestamp(epoch, datetime.timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond:06d}000Z"


def line(manager, offset_from_partition, text):
    t = P + offset_from_partition
    return f"mediaforge-{manager}-1  | {stamp(t)} 10:00:00.000 [manager] {text}"


LOGS = [
    line("manager-4", -5, "rejected upload: not the leader (leader=manager-1)"),          # before the cut
    line("manager-4", 5, "rejected upload: not the leader (leader=unknown)"),
    line("manager-5", 9, "job=J-9 FAILED: could not copy the job to a majority of managers"),
    line("manager-1", 6, "rejected upload: not the leader (leader=manager-2)"),           # connected side: not counted
    line("manager-1", 10, "job=J-1 committed in log (index 6)"),
    line("manager-2", 12, "job=J-2 committed in log (index 7)"),
    line("manager-4", 15, "job=J-3 committed in log (index 8)"),                         # cut-off side: not counted
    line("manager-4", 31, "log: copied 2 entries, now 7 in log, 5 committed"),           # after the heal, not done yet
    line("manager-4", 32.5, "log: copied 0 entries, now 7 in log, 7 committed"),
    line("manager-5", 33.5, "log: copied 2 entries, now 7 in log, 7 committed"),
    line("manager-1", 40, "job=J-4 committed in log (index 8)"),                          # after the heal: not counted
]


def test_reads_the_whole_partition():
    got = mp.measure(LOGS, P, H, CUT)
    assert got["writes_refused"] == 2
    assert got["majority_commits"] == 2
    assert round(got["catchup_seconds"], 2) == 3.5           # manager-5 is last, 3.5 s after the heal
    assert got["entries_replayed"] == 4
    assert got["not_caught_up"] == []


def test_a_manager_that_never_catches_up_is_reported():
    got = mp.measure(LOGS[:-3], P, H, CUT)
    assert got["catchup_seconds"] is None and got["not_caught_up"] == ["manager-4", "manager-5"]


def test_catch_up_lines_from_before_the_heal_do_not_count():
    early = [line("manager-4", 20, "log: copied 3 entries, now 7 in log, 7 committed")]
    got = mp.measure(early, P, H, ["manager-4"])
    assert got["catchup_seconds"] is None


def test_the_connected_managers_catching_up_is_not_measured():
    lines = [line("manager-1", 31, "log: copied 2 entries, now 7 in log, 7 committed")]
    assert mp.measure(lines, P, H, CUT)["entries_replayed"] == 0


def test_manager_is_read_from_the_container_prefix():
    assert mp.manager_of("mediaforge---distributed-media-processing-system-manager-4-1  | x") == "manager-4"
    assert mp.manager_of("manager-5  | x") == "manager-5"
    assert mp.manager_of("ha-worker-1  | x") is None
    assert mp.manager_of("no prefix at all") is None


def test_events_file_uses_the_last_partition_and_its_heal():
    text = f"{P} PARTITION manager-4,manager-5\n{P + 30} HEAL manager-4,manager-5\n" \
           f"{P + 100} PARTITION manager-2\n{P + 160} HEAL manager-2\n"
    assert mp.read_events(text) == (P + 100, P + 160, ["manager-2"])


def test_events_file_without_a_heal_is_not_used():
    assert mp.read_events(f"{P} PARTITION manager-4\n") is None
    assert mp.read_events(f"{P} PARTITION manager-1\n{P + 5} HEAL manager-1\n{P + 9} PARTITION manager-2\n") is None
    assert mp.read_events("") is None


def run(logs, events_text=None, extra=()):
    folder = tempfile.mkdtemp()
    events = Path(folder) / "events.log"
    if events_text is not None:
        events.write_text(events_text)
    csv_path = Path(folder) / "results.csv"
    code = mp.main(["--events", str(events), "--csv", str(csv_path), "--run-id", "t", *extra],
                   stdin="\n".join(logs))
    rows = list(csv.DictReader(open(csv_path))) if csv_path.exists() else []
    return code, {r["metric"]: r["value"] for r in rows}, rows


EVENTS = f"{P:.0f} PARTITION manager-4,manager-5\n{H:.0f} HEAL manager-4,manager-5\n"


def test_main_records_fault_2_rows():
    code, metrics, rows = run(LOGS, EVENTS)
    assert code == 0
    assert metrics == {"writes_refused": "2", "majority_commits": "2", "catchup_seconds": "3.50", "entries_replayed": "4"}
    assert {r["fault_id"] for r in rows} == {"2"}


def test_main_records_nothing_when_the_catch_up_is_missing():
    code, _, rows = run(LOGS[:-3], EVENTS)
    assert code == 1 and rows == []


def test_main_needs_the_docker_prefix():
    bare = [l.split("|", 1)[1].strip() for l in LOGS]
    code, _, rows = run(bare, EVENTS)
    assert code == 2 and rows == []


def test_main_without_events_and_without_flags_fails_clearly():
    code, _, rows = run(LOGS, None)
    assert code == 2 and rows == []


def test_flags_can_replace_the_events_file():
    code, metrics, _ = run(LOGS, None, ["--partitioned", "manager-4,manager-5",
                                        "--partitioned-at", str(P), "--healed-at", str(H)])
    assert code == 0 and metrics["catchup_seconds"] == "3.50"


def test_a_heal_before_the_partition_is_rejected():
    code, _, rows = run(LOGS, None, ["--partitioned", "manager-4", "--partitioned-at", str(H), "--healed-at", str(P)])
    assert code == 2 and rows == []
