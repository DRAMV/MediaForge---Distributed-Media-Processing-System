import io
import tempfile
from contextlib import redirect_stdout
from pathlib import Path

from scripts import make_graphs


def _write_csv(path: Path, rows: list[str], header: str | None = None) -> None:
    lines = []
    if header is not None:
        lines.append(header)
    else:
        lines.append(",".join(make_graphs.REQUIRED_COLUMNS))
    lines.extend(rows)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_normalize_fault_id_numeric_and_worker_kill_alias():
    for raw, expected in (
        ("1", "1"),
        ("02", "2"),
        ("fault_3", "3"),
        ("Fault 4", "4"),
        ("F5", "5"),
        ("worker_kill", "3"),
        ("worker-kill", "3"),
        ("WORKER_KILL", "3"),
        ("  worker kill  ", "3"),
        ("", ""),
    ):
        assert make_graphs.normalize_fault_id(raw) == expected, (raw, expected)
    print("PASS normalize_fault_id handles 1-5 and worker_kill alias")


def test_load_measurements_parsing_validation_and_immutability():
    with tempfile.TemporaryDirectory(prefix="mediaforge-graphs-") as tmp:
        csv_path = Path(tmp) / "results.csv"
        _write_csv(
            csv_path,
            [
                "1,election_seconds,2.15,s,run-a,2026-12-26T10:00:00Z",
                "worker_kill,detection_seconds,15.40,s,run-a,2026-12-26T10:01:00Z",
                "worker_kill,work_lost,0,jobs,run-a,2026-12-26T10:01:01Z",
                "4,entries_replayed,6,entries,run-b,2026-12-26T10:02:00Z",
                "4,catchup_seconds,0.42,s,run-b,2026-12-26T10:02:01Z",
                "2,minority_rejected,nan,ops,run-b,2026-12-26T10:03:00Z",
                "5,skew_seconds,not-a-number,s,run-b,2026-12-26T10:04:00Z",
                "1,election_seconds,,s,run-b,2026-12-26T10:05:00Z",
                "3,tasks_reassigned,2,,,2026-12-26T10:06:00Z",
            ],
        )
        before = csv_path.read_text(encoding="utf-8")
        loaded = make_graphs.load_measurements(csv_path)
        after = csv_path.read_text(encoding="utf-8")

        assert before == after
        assert loaded.csv_exists is True
        assert loaded.csv_empty is False
        assert loaded.total_rows == 9
        assert loaded.skipped_rows == 3
        assert len(loaded.measurements) == 6
        assert any(
            m.fault_id == "3" and m.metric == "detection_seconds" and m.value == 15.4
            for m in loaded.measurements
        )
        missing_unit_row = [
            m for m in loaded.measurements if m.metric == "tasks_reassigned"
        ][0]
        assert missing_unit_row.unit == "unitless"
        assert missing_unit_row.run_id == "(unspecified)"
    print("PASS CSV parsing handles valid rows, worker_kill, and skips invalid rows")


def test_missing_csv_and_missing_columns_never_invent_data():
    with tempfile.TemporaryDirectory(prefix="mediaforge-graphs-") as tmp:
        missing_csv = Path(tmp) / "does_not_exist.csv"
        out_dir = Path(tmp) / "graphs"

        summary = make_graphs.generate_graphs(
            csv_path=missing_csv,
            out_dir=out_dir,
            fmt="svg",
        )
        assert summary["load_result"].csv_exists is False
        assert all(count == 0 for count in summary["fault_counts"].values())
        assert set(summary["fault_counts"].keys()) == {"1", "2", "3", "4", "5"}

        for fid in ("1", "2", "3", "4", "5"):
            svg_text = (out_dir / f"fault_{fid}.svg").read_text(encoding="utf-8")
            assert "No Recorded Measurements Available" in svg_text

        bad_csv = Path(tmp) / "bad.csv"
        _write_csv(bad_csv, ["1,2"], header="fault_id,other")
        bad_loaded = make_graphs.load_measurements(bad_csv)
        assert "metric" in bad_loaded.missing_columns
        assert bad_loaded.measurements == []
    print("PASS missing CSV and missing columns produce empty notices without invented data")


def test_run_selection_latest_and_filtering():
    with tempfile.TemporaryDirectory(prefix="mediaforge-graphs-") as tmp:
        csv_path = Path(tmp) / "results.csv"
        _write_csv(
            csv_path,
            [
                "1,election_seconds,2.5,s,run-old,2026-12-26T09:00:00Z",
                "1,election_seconds,1.8,s,run-new,2026-12-26T11:00:00Z",
                "worker_kill,detection_seconds,15.1,s,run-new,2026-12-26T11:05:00Z",
            ],
        )
        loaded = make_graphs.load_measurements(csv_path)
        runs = make_graphs.discover_runs(loaded.measurements)
        assert [r["run_id"] for r in runs] == ["run-old", "run-new"]
        assert runs[1]["faults"] == ["1", "3"]

        resolved, note = make_graphs.resolve_run_id("latest", loaded.measurements)
        assert resolved == "run-new"
        assert note is not None and "run-new" in note

        exact, exact_note = make_graphs.resolve_run_id("run-old", loaded.measurements)
        assert exact == "run-old" and exact_note is None

        unknown, unknown_note = make_graphs.resolve_run_id("run-nope", loaded.measurements)
        assert unknown == "run-nope"
        assert unknown_note is not None and "No recorded rows matched" in unknown_note

        filtered = make_graphs.filter_measurements(loaded.measurements, "run-new")
        assert len(filtered) == 2
        assert {m.fault_id for m in filtered} == {"1", "3"}
    print("PASS run discovery, latest resolution, and filtering work")


def test_graph_generation_svg_png_skip_empty_and_cli():
    with tempfile.TemporaryDirectory(prefix="mediaforge-graphs-") as tmp:
        csv_path = Path(tmp) / "results.csv"
        out_dir = Path(tmp) / "graphs"
        _write_csv(
            csv_path,
            [
                "1,election_seconds,2.10,s,run-1,2026-12-26T12:00:00Z",
                "1,election_seconds,1.95,s,run-2,2026-12-26T12:10:00Z",
                "worker_kill,detection_seconds,15.20,s,run-2,2026-12-26T12:11:00Z",
                "worker_kill,reassign_seconds,15.80,s,run-2,2026-12-26T12:11:01Z",
                "4,entries_replayed,8,entries,run-2,2026-12-26T12:12:00Z",
            ],
        )

        # Subset by alias (--fault worker_kill) + --skip-empty + --flat
        summary = make_graphs.generate_graphs(
            csv_path=csv_path,
            out_dir=out_dir,
            run_id="latest",
            fault_ids=["worker_kill", "2"],
            fmt="both",
            skip_empty=True,
            flat=True,
        )
        assert summary["resolved_run_id"] == "run-2"
        assert summary["output_dir"] == out_dir
        assert summary["fault_counts"] == {"3": 2, "2": 0}
        assert (out_dir / "fault_3.svg").is_file()
        assert not (out_dir / "fault_2.svg").exists()
        assert (out_dir / "overview.svg").is_file()
        f3_svg = (out_dir / "fault_3.svg").read_text(encoding="utf-8")
        assert "Fault 3 - Worker Crash" in f3_svg
        assert "detection_seconds" in f3_svg

        if make_graphs.HAS_PIL:
            assert (out_dir / "fault_3.png").is_file()
            assert (out_dir / "fault_3.png").read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
            assert (out_dir / "overview.png").is_file()

        # Non-flat run directory
        run_out = Path(tmp) / "by_run"
        run_summary = make_graphs.generate_graphs(
            csv_path=csv_path,
            out_dir=run_out,
            run_id="run-1",
            fmt="svg",
            flat=False,
        )
        assert run_summary["output_dir"] == run_out / "run-1"
        assert (run_out / "run-1" / "fault_1.svg").is_file()

        # CLI --list-runs does not write files
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = make_graphs.main(["--csv", str(csv_path), "--list-runs"])
        assert code == 0
        out_text = buf.getvalue()
        assert "run-1" in out_text and "run-2" in out_text
    print("PASS graph generation (SVG/PNG, skip-empty, run subdirs, CLI) works")


if __name__ == "__main__":
    test_normalize_fault_id_numeric_and_worker_kill_alias()
    test_load_measurements_parsing_validation_and_immutability()
    test_missing_csv_and_missing_columns_never_invent_data()
    test_run_selection_latest_and_filtering()
    test_graph_generation_svg_png_skip_empty_and_cli()
    print("PASS all make_graphs tests")
