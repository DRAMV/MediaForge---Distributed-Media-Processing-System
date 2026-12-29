import csv
import tempfile
from pathlib import Path

from scripts import measure_worker_failure as mw

KILL = "2026-12-28T10:00:00.000000000Z"


def line(second, text):
    return f"manager-1  | 2026-12-28T10:00:{second:06.3f}000Z 10:00:{second:06.3f} [manager-1] {text}"


GOOD = [
    line(0.5, "[H5] worker=ha-worker-1 got job=J-1 task=transcode"),   # before the kill: ignored
    line(4.0, "worker ha-worker-2 DEAD (silent 15.0s)"),               # wrong worker: ignored
    line(15.2, "worker ha-worker-1 DEAD (silent 15.2s)"),
    line(15.3, "[H10] requeued job=J-1 attempt=2 (worker ha-worker-1 lost)"),
    line(19.0, "[H9] delivered job=J-1 - happy path complete"),
]


def run(lines, csv_path=None):
    folder = tempfile.mkdtemp()
    csv_path = csv_path or str(Path(folder) / "results.csv")
    code = mw.main(["--killed", "ha-worker-1", "--killed-at", KILL, "--csv", csv_path,
                    "--run-id", "t"], stdin="\n".join(lines))
    rows = []
    if Path(csv_path).exists():
        with open(csv_path) as handle:
            rows = list(csv.DictReader(handle))
    return code, {r["metric"]: r["value"] for r in rows}, rows


def test_measure_reads_the_whole_recovery():
    got = mw.measure(GOOD, mw.parse_time(KILL), "ha-worker-1")
    assert round(got["detection_seconds"], 1) == 15.2
    assert round(got["reassign_seconds"], 1) == 15.3
    assert round(got["recovery_seconds"], 1) == 19.0
    assert got["tasks_reassigned"] == 1 and got["work_lost"] == 0


def test_success_writes_rows_and_exits_zero():
    code, metrics, rows = run(GOOD)
    assert code == 0
    assert metrics == {"detection_seconds": "15.20", "reassign_seconds": "15.30",
                       "recovery_seconds": "19.00", "tasks_reassigned": "1", "work_lost": "0"}
    assert {r["fault_id"] for r in rows} == {"worker_kill"}


def test_existing_manager_log_line_also_counts_as_a_requeue():
    lines = [GOOD[2], line(15.4, "J-1 requeued, attempt 2 committed in log"), GOOD[4]]
    code, metrics, _ = run(lines)
    assert code == 0 and metrics["tasks_reassigned"] == "1"


def test_no_dead_line_writes_nothing_and_fails():
    code, metrics, rows = run([GOOD[0], GOOD[3]])
    assert code == 1 and rows == []


def test_job_not_requeued_is_recorded_honestly_and_fails():
    code, metrics, _ = run([GOOD[2]])
    assert code == 1
    assert metrics["tasks_reassigned"] == "0" and "reassign_seconds" not in metrics


def test_requeued_but_never_delivered_counts_as_lost_work():
    code, metrics, _ = run(GOOD[:4])
    assert code == 1
    assert metrics["work_lost"] == "1" and "recovery_seconds" not in metrics


def test_bad_timestamp_is_rejected():
    assert mw.main(["--killed", "w", "--killed-at", "garbage"], stdin="") == 2