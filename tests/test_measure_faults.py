import csv
import tempfile

from pathlib import Path
from scripts import measure_faults as mf


KILL = "2026-12-17T05:10:10.000000000Z"

ELECTION_LOG = """\
2026-12-17T05:09:00.500000000Z [manager-1] term=2 became LEADER
2026-12-17T05:10:11.250000000Z [manager-3] term=3 became LEADER
2026-12-17T05:10:12.000000000Z [manager-4] term=4 became LEADER
"""

CATCHUP_LOG = """\
2026-12-17T05:20:00Z manager listening on port 50051
2026-12-17T05:20:01.500Z log: copied 3 entries, now 3 in log, 0 committed
2026-12-17T05:20:02Z log: copied 2 entries, now 5 in log, 5 committed
2026-12-17T05:20:09Z log: copied 1 entries, now 6 in log, 6 committed
"""


def test_parse_time():
    a = mf.parse_time("2026-12-17T05:10:11.250000000Z")
    b = mf.parse_time(KILL)

    assert abs(a - b - 1.25) < 1e-6
    assert mf.parse_time("invalid") is None


def test_election_time():
    result = mf.election_seconds(
        ELECTION_LOG.splitlines(),
        mf.parse_time(KILL),
        "manager-1"
    )

    assert result == (1.25, "manager-3", 3)


def test_out_of_order_election_logs():
    lines = ELECTION_LOG.splitlines()[::-1]

    result = mf.election_seconds(
        lines,
        mf.parse_time(KILL),
        "manager-1"
    )

    assert result == (1.25, "manager-3", 3)


def test_no_new_leader():
    assert mf.election_seconds(
        [],
        mf.parse_time(KILL),
        "manager-1"
    ) is None


def test_catchup_time():
    assert mf.catchup(
        CATCHUP_LOG.splitlines()
    ) == (5, 2.0)


def test_incomplete_catchup():
    lines = CATCHUP_LOG.splitlines()[:2]

    assert mf.catchup(lines) is None
    assert mf.catchup([]) is None


def test_commit_only_heartbeat_finishes_catchup():
    lines = [
        "2026-12-17T05:20:00Z manager listening",
        "2026-12-17T05:20:01Z log: copied 3 entries, now 3 in log, 0 committed",
        "2026-12-17T05:20:02Z log: copied 0 entries, now 3 in log, 3 committed"
    ]

    assert mf.catchup(lines) == (3, 2.0)


def test_csv_header_written_once():
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "metrics" / "results.csv"

        mf.append_rows(
            path,
            1,
            [("election_seconds", "1.25", "s")],
            "run-1"
        )

        mf.append_rows(
            path,
            4,
            [("entries_replayed", 5, "entries")],
            "run-2"
        )

        with path.open() as handle:
            rows = list(csv.reader(handle))

        assert rows[0] == mf.CSV_HEADER
        assert len(rows) == 3
        assert rows[1][:5] == [
            "1", "election_seconds", "1.25", "s", "run-1"
        ]


def test_command_line():
    with tempfile.TemporaryDirectory() as folder:
        path = str(Path(folder) / "results.csv")

        result = mf.main(
            [
                "election",
                "--killed", "manager-1",
                "--killed-at", KILL,
                "--csv", path
            ],
            stdin=ELECTION_LOG
        )

        assert result == 0
        assert "election_seconds" in Path(path).read_text()

        assert mf.main(
            ["catchup", "--csv", path],
            stdin=CATCHUP_LOG
        ) == 0

        assert "catchup_seconds" in Path(path).read_text()


if __name__ == "__main__":
    test_parse_time()
    test_election_time()
    test_out_of_order_election_logs()
    test_no_new_leader()
    test_catchup_time()
    test_incomplete_catchup()
    test_commit_only_heartbeat_finishes_catchup()
    test_csv_header_written_once()
    test_command_line()