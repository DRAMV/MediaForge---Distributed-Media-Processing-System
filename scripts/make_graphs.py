"""Generate fault-recovery and consistency metric graphs for MediaForge.

Reads recorded measurements from ``metrics/results.csv`` (schema:
``fault_id,metric,value,unit,run_id,timestamp``) and generates per-fault and
overview graphs under ``metrics/graphs/``.

Uses only the Python standard library for SVG output, and optionally uses
Pillow (already in project dependencies) for PNG output. Never modifies the
input CSV and never invents measurements for missing faults or runs.
"""

from __future__ import annotations

import argparse
import csv
import math
import re
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

try:
    from PIL import Image, ImageDraw, ImageFont

    HAS_PIL = True
except ImportError:
    Image = None
    ImageDraw = None
    ImageFont = None
    HAS_PIL = False


REQUIRED_COLUMNS = (
    "fault_id",
    "metric",
    "value",
    "unit",
    "run_id",
    "timestamp",
)

ALL_FAULT_IDS = ("1", "2", "3", "4", "5")

# Confirmed fault metadata from RUNBOOK.md and scripts/measure_faults.py.
# Faults 2, 3, and 5 do not yet have recorded measurement scripts in this repo,
# so their labels stay neutral until teammates record their metrics.
FAULT_METADATA = {
    "1": {
        "title": "Fault 1 - Leader Election Time",
        "short_title": "Fault 1: Leader Election",
        "expected_metrics": "election_seconds (s)",
        "collector_hint": "scripts/measure_faults.py election (M2)",
    },
    "2": {
        "title": "Fault 2",
        "short_title": "Fault 2",
        "expected_metrics": "",
        "collector_hint": "No automated CSV collector recorded yet",
    },
    "3": {
        "title": "Fault 3 - Worker Crash & Reassignment",
        "short_title": "Fault 3: Worker Failure",
        "expected_metrics": (
            "detection_seconds (s), reassign_seconds (s), recovery_seconds (s), "
            "tasks_reassigned (jobs), work_lost (jobs)"
        ),
        "collector_hint": "scripts/measure_worker_failure.py (M3, fault_id=3 or worker_kill)",
    },
    "4": {
        "title": "Fault 4 - Follower Log Catch-Up",
        "short_title": "Fault 4: Follower Catch-Up",
        "expected_metrics": "entries_replayed (entries), catchup_seconds (s)",
        "collector_hint": "scripts/measure_faults.py catchup (M2)",
    },
    "5": {
        "title": "Fault 5",
        "short_title": "Fault 5",
        "expected_metrics": "",
        "collector_hint": "No automated CSV collector recorded yet",
    },
}

PALETTE = (
    "#2563EB",  # blue
    "#D97706",  # amber
    "#059669",  # emerald
    "#DC2626",  # red
    "#7C3AED",  # violet
    "#0891B2",  # cyan
    "#DB2777",  # magenta
    "#4B5563",  # slate
)

BG_COLOR = "#FFFFFF"
PANEL_BG = "#F8FAFC"
EMPTY_BG = "#F9FAFB"
BORDER_COLOR = "#CBD5E1"
GRID_COLOR = "#E2E8F0"
AXIS_COLOR = "#475569"
TEXT_PRIMARY = "#0F172A"
TEXT_SECONDARY = "#475569"
TEXT_MUTED = "#64748B"
MEAN_LINE_COLOR = "#0F172A"
STATUS_OK_BG = "#DCFCE7"
STATUS_OK_FG = "#166534"
STATUS_MISS_BG = "#FEF3C7"
STATUS_MISS_FG = "#92400E"

FAULT_ID_RE = re.compile(r"^(?:fault[\s_-]*|f)?(\d+)$", re.IGNORECASE)
FAULT_ID_ALIASES = {
    "worker_kill": "3",
    "worker-kill": "3",
    "worker kill": "3",
}
SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


@dataclass(frozen=True)
class Measurement:
    fault_id: str
    metric: str
    value: float
    unit: str
    run_id: str
    timestamp_raw: str
    timestamp_epoch: float | None
    row_index: int


@dataclass
class LoadResult:
    measurements: list[Measurement] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    csv_exists: bool = False
    csv_empty: bool = False
    total_rows: int = 0
    skipped_rows: int = 0
    missing_columns: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class MetricSummary:
    metric: str
    unit: str
    count: int
    minimum: float
    mean: float
    median: float
    maximum: float
    run_ids: tuple[str, ...]


def normalize_fault_id(raw: str) -> str:
    """Normalize fault IDs such as '1', 'fault1', 'F4', or 'worker_kill' -> '3'."""
    text = str(raw or "").strip()
    if not text:
        return ""
    alias = FAULT_ID_ALIASES.get(text.lower())
    if alias is not None:
        return alias
    match = FAULT_ID_RE.match(text)
    if match:
        return str(int(match.group(1)))
    return text


def parse_timestamp(raw: str) -> float | None:
    """Parse an ISO-8601 UTC timestamp into Unix epoch seconds, or None."""
    text = str(raw or "").strip()
    if not text:
        return None
    normalized = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def format_metric_label(metric: str) -> str:
    """Convert snake_case metric names into readable titles."""
    cleaned = metric.replace("_", " ").replace("-", " ").strip()
    if not cleaned:
        return "Unnamed Metric"
    return " ".join(word.capitalize() for word in cleaned.split())


def format_number(value: float, step: float | None = None) -> str:
    """Format numeric values cleanly without floating-point artifacts."""
    if not math.isfinite(value):
        return str(value)
    if value == 0:
        return "0"
    abs_val = abs(value)
    if abs_val >= 1_000_000 or (0 < abs_val < 0.001):
        return f"{value:.2e}"
    if step is not None and step > 0:
        if step >= 1 and abs(value - round(value)) < 1e-9:
            return f"{int(round(value))}"
        decimals = max(0, min(4, int(math.ceil(-math.log10(step))) + 1))
        text = f"{value:.{decimals}f}"
    else:
        if abs(value - round(value)) < 1e-9:
            return f"{int(round(value))}"
        text = f"{value:.2f}" if abs_val >= 1 else f"{value:.3f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def format_metric_with_unit(metric: str, unit: str, max_chars: int = 58) -> str:
    """Format '<Readable> (<metric>) [<unit>]', preserving the unit if truncated."""
    unit_suffix = f" [{unit}]"
    base = f"{format_metric_label(metric)} ({metric})"
    if len(base) + len(unit_suffix) <= max_chars:
        return base + unit_suffix
    budget = max(8, max_chars - len(unit_suffix))
    return truncate_text(base, budget) + unit_suffix


def truncate_text(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    if max_chars <= 3:
        return text[:max_chars]
    return text[: max_chars - 3] + "..."


def safe_path_segment(name: str) -> str:
    cleaned = SAFE_SEGMENT_RE.sub("_", name.strip()).strip("._")
    return cleaned or "run"


def fault_title(fault_id: str) -> str:
    meta = FAULT_METADATA.get(fault_id)
    if meta:
        return meta["title"]
    return f"Fault {fault_id}"


def fault_short_title(fault_id: str) -> str:
    meta = FAULT_METADATA.get(fault_id)
    if meta:
        return meta["short_title"]
    return f"Fault {fault_id}"


def load_measurements(csv_path: Path) -> LoadResult:
    """Read and validate measurements from the CSV without modifying it."""
    result = LoadResult()
    if not csv_path.exists():
        result.warnings.append(f"CSV file not found: {csv_path}")
        return result

    result.csv_exists = True
    try:
        raw_text = csv_path.read_text(encoding="utf-8-sig")
    except OSError as exc:
        result.warnings.append(f"Could not read {csv_path}: {exc}")
        return result

    if not raw_text.strip():
        result.csv_empty = True
        result.warnings.append(f"CSV file is empty: {csv_path}")
        return result

    reader = csv.DictReader(raw_text.splitlines())
    if not reader.fieldnames:
        result.csv_empty = True
        result.warnings.append(f"CSV file has no header row: {csv_path}")
        return result

    header_map = {
        (name or "").strip(): name
        for name in reader.fieldnames
        if name is not None
    }
    missing = [col for col in REQUIRED_COLUMNS if col not in header_map]
    if missing:
        result.missing_columns = missing
        result.warnings.append(
            f"CSV header is missing required column(s): {', '.join(missing)}"
        )
        # Continue only if the core plotting columns exist.
        if any(col in missing for col in ("fault_id", "metric", "value")):
            return result

    for line_no, raw_row in enumerate(reader, start=2):
        # Ignore completely blank lines.
        if not raw_row or all(
            (v is None or str(v).strip() == "")
            for k, v in raw_row.items()
            if k is not None
        ):
            continue

        result.total_rows += 1

        if None in raw_row and any(str(x).strip() for x in raw_row[None]):
            result.warnings.append(
                f"Line {line_no}: extra trailing CSV columns ignored"
            )

        def cell(col: str) -> str:
            orig = header_map.get(col)
            if orig is None:
                return ""
            val = raw_row.get(orig)
            return "" if val is None else str(val).strip()

        fault_id = normalize_fault_id(cell("fault_id"))
        metric = cell("metric")
        value_raw = cell("value")
        unit = cell("unit")
        run_id = cell("run_id")
        timestamp_raw = cell("timestamp")

        if not fault_id or not metric or not value_raw:
            result.skipped_rows += 1
            result.warnings.append(
                f"Line {line_no}: skipped incomplete row "
                f"(fault_id={fault_id!r}, metric={metric!r}, value={value_raw!r})"
            )
            continue

        try:
            value = float(value_raw)
        except ValueError:
            result.skipped_rows += 1
            result.warnings.append(
                f"Line {line_no}: skipped non-numeric value {value_raw!r} "
                f"for fault {fault_id} metric {metric!r}"
            )
            continue

        if not math.isfinite(value):
            result.skipped_rows += 1
            result.warnings.append(
                f"Line {line_no}: skipped non-finite value {value_raw!r} "
                f"for fault {fault_id} metric {metric!r}"
            )
            continue

        if not unit:
            unit = "unitless"
            result.warnings.append(
                f"Line {line_no}: missing unit for fault {fault_id} "
                f"metric {metric!r}; labeled as 'unitless'"
            )

        if not run_id:
            run_id = "(unspecified)"
            result.warnings.append(
                f"Line {line_no}: missing run_id for fault {fault_id} "
                f"metric {metric!r}; labeled as '(unspecified)'"
            )

        ts_epoch = parse_timestamp(timestamp_raw)
        if timestamp_raw and ts_epoch is None:
            result.warnings.append(
                f"Line {line_no}: unparseable timestamp {timestamp_raw!r}; "
                "using CSV row order"
            )

        result.measurements.append(
            Measurement(
                fault_id=fault_id,
                metric=metric,
                value=value,
                unit=unit,
                run_id=run_id,
                timestamp_raw=timestamp_raw,
                timestamp_epoch=ts_epoch,
                row_index=line_no,
            )
        )

    if result.total_rows == 0:
        result.csv_empty = True

    return result


def discover_runs(measurements: list[Measurement]) -> list[dict]:
    """Return metadata for all recorded run_ids ordered by appearance."""
    grouped: dict[str, list[Measurement]] = defaultdict(list)
    for item in measurements:
        grouped[item.run_id].append(item)

    runs = []
    for run_id, items in grouped.items():
        epochs = [m.timestamp_epoch for m in items if m.timestamp_epoch is not None]
        raw_ts = [m.timestamp_raw for m in items if m.timestamp_raw]
        faults = sorted(
            {m.fault_id for m in items},
            key=lambda x: (0, int(x)) if x.isdigit() else (1, x),
        )
        runs.append(
            {
                "run_id": run_id,
                "count": len(items),
                "faults": faults,
                "latest_epoch": max(epochs) if epochs else None,
                "last_row": max(m.row_index for m in items),
                "first_timestamp": min(raw_ts) if raw_ts else "",
                "last_timestamp": max(raw_ts) if raw_ts else "",
            }
        )
    return runs


def resolve_run_id(
    requested: str | None, measurements: list[Measurement]
) -> tuple[str | None, str | None]:
    """Resolve --run-id, supporting exact match and the 'latest' alias.

    Returns ``(resolved_run_id, note)``.
    """
    if requested is None:
        return None, None
    cleaned = requested.strip()
    if not cleaned:
        return None, None

    available = discover_runs(measurements)
    exact_ids = {entry["run_id"] for entry in available}
    if cleaned in exact_ids:
        return cleaned, None

    if cleaned.lower() == "latest":
        if not available:
            return "latest", "No recorded runs available for --run-id latest"
        best = max(
            available,
            key=lambda entry: (
                entry["latest_epoch"] is not None,
                entry["latest_epoch"] if entry["latest_epoch"] is not None else -1.0,
                entry["last_row"],
            ),
        )
        return best["run_id"], f"Resolved --run-id latest -> {best['run_id']}"

    return cleaned, (
        f"No recorded rows matched run_id={cleaned!r}"
        + (
            f" (available: {', '.join(entry['run_id'] for entry in available)})"
            if available
            else ""
        )
    )


def filter_measurements(
    measurements: list[Measurement], run_id: str | None
) -> list[Measurement]:
    if run_id is None:
        return list(measurements)
    return [m for m in measurements if m.run_id == run_id]


def sort_series(items: list[Measurement]) -> list[Measurement]:
    """Order measurements chronologically when timestamps exist, else by row."""
    return sorted(
        items,
        key=lambda m: (
            0 if m.timestamp_epoch is not None else 1,
            m.timestamp_epoch if m.timestamp_epoch is not None else 0.0,
            m.row_index,
        ),
    )


def summarize_series(metric: str, unit: str, items: list[Measurement]) -> MetricSummary:
    values = [m.value for m in items]
    run_ids = tuple(dict.fromkeys(m.run_id for m in items))
    return MetricSummary(
        metric=metric,
        unit=unit,
        count=len(values),
        minimum=min(values),
        mean=statistics.fmean(values),
        median=statistics.median(values),
        maximum=max(values),
        run_ids=run_ids,
    )


def nice_step(rough_step: float) -> float:
    if rough_step <= 0 or not math.isfinite(rough_step):
        return 1.0
    exponent = math.floor(math.log10(rough_step))
    fraction = rough_step / (10**exponent)
    if fraction <= 1.0:
        nice = 1.0
    elif fraction <= 2.0:
        nice = 2.0
    elif fraction <= 2.5:
        nice = 2.5
    elif fraction <= 5.0:
        nice = 5.0
    else:
        nice = 10.0
    return nice * (10**exponent)


def compute_axis_ticks(
    values: list[float], include_zero: bool = True, target_ticks: int = 5
) -> tuple[float, float, list[float], float]:
    """Compute clean (y_min, y_max, ticks, step) for a numeric series."""
    low = min(values)
    high = max(values)
    if include_zero:
        low = min(0.0, low)
        high = max(0.0, high)

    if math.isclose(low, high, abs_tol=1e-12):
        if low == 0.0:
            low, high = 0.0, 1.0
        elif low > 0.0:
            low = 0.0 if include_zero else low * 0.85
            high = high * 1.2
        else:
            high = 0.0 if include_zero else high * 0.85
            low = low * 1.2
    else:
        span = high - low
        if high > 0:
            high += span * 0.12
        if low < 0:
            low -= span * 0.12

    step = nice_step((high - low) / max(1, target_ticks))
    axis_min = math.floor(low / step) * step
    axis_max = math.ceil(high / step) * step
    if math.isclose(axis_min, axis_max, abs_tol=1e-12):
        axis_max = axis_min + step

    ticks = []
    cur = axis_min
    limit = 0
    while cur <= axis_max + step * 1e-6 and limit < 20:
        tick_val = 0.0 if abs(cur) < step * 1e-9 else cur
        ticks.append(tick_val)
        cur += step
        limit += 1

    return axis_min, axis_max, ticks, step


def assign_run_colors(measurements: list[Measurement]) -> dict[str, str]:
    run_ids = list(dict.fromkeys(m.run_id for m in measurements))
    return {
        run_id: PALETTE[idx % len(PALETTE)]
        for idx, run_id in enumerate(run_ids)
    }


def short_sample_label(item: Measurement, index: int) -> str:
    if item.timestamp_raw and "T" in item.timestamp_raw:
        time_part = item.timestamp_raw.split("T", 1)[1].rstrip("Zz")
        hms = time_part.split(".", 1)[0]
        if len(hms) == 8:
            return f"#{index} ({hms})"
    return f"#{index}"


# ---------------------------------------------------------------------------
# Pure-stdlib SVG rendering
# ---------------------------------------------------------------------------


def _svg_open(width: int, height: int) -> list[str]:
    return [
        '<?xml version="1.0" encoding="UTF-8"?>',
        (
            f'<svg xmlns="http://www.w3.org/2000/svg" '
            f'width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}" role="img">'
        ),
        "<style>",
        "  text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', "
        "Roboto, Helvetica, Arial, sans-serif; }",
        "</style>",
        f'<rect x="0" y="0" width="{width}" height="{height}" fill="{BG_COLOR}"/>',
    ]


def _svg_text(
    x: float,
    y: float,
    text: str,
    size: int = 12,
    fill: str = TEXT_PRIMARY,
    weight: str = "normal",
    anchor: str = "start",
    rotate: float | None = None,
) -> str:
    transform = f' transform="rotate({rotate} {x:.1f} {y:.1f})"' if rotate is not None else ""
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" '
        f'font-weight="{weight}" fill="{fill}" text-anchor="{anchor}"{transform}>'
        f"{xml_escape(text)}</text>"
    )


def render_fault_svg(
    fault_id: str,
    measurements: list[Measurement],
    run_colors: dict[str, str],
    selected_run_id: str | None,
    csv_path: Path,
    load_result: LoadResult,
) -> str:
    width = 960
    header_h = 84
    footer_h = 34
    margin_x = 28

    grouped: dict[tuple[str, str], list[Measurement]] = defaultdict(list)
    for item in measurements:
        grouped[(item.metric, item.unit)].append(item)

    series_keys = sorted(grouped.keys(), key=lambda pair: (pair[0], pair[1]))

    if not series_keys:
        height = 320
        parts = _svg_open(width, height)
        parts.extend(
            _svg_header(
                width,
                fault_title(fault_id),
                _fault_subtitle(measurements, selected_run_id, csv_path, load_result),
            )
        )
        box_y = header_h + 12
        box_h = height - box_y - footer_h - 12
        parts.append(
            f'<rect x="{margin_x}" y="{box_y}" width="{width - 2 * margin_x}" '
            f'height="{box_h}" rx="10" fill="{EMPTY_BG}" '
            f'stroke="{BORDER_COLOR}" stroke-dasharray="6 4" stroke-width="1.5"/>'
        )
        reason = _empty_fault_reason(fault_id, selected_run_id, csv_path, load_result)
        cx = width / 2
        cy = box_y + box_h / 2
        parts.append(
            _svg_text(
                cx,
                cy - 22,
                "No Recorded Measurements Available",
                size=18,
                fill=TEXT_PRIMARY,
                weight="bold",
                anchor="middle",
            )
        )
        parts.append(
            _svg_text(
                cx,
                cy + 4,
                reason,
                size=13,
                fill=TEXT_SECONDARY,
                anchor="middle",
            )
        )
        meta = FAULT_METADATA.get(fault_id, {})
        hint = meta.get("expected_metrics")
        detail_line = (
            f"Expected metric(s): {hint} | Collector: {meta.get('collector_hint', '')}"
            if hint
            else "No measurements are invented. Record real runs into metrics/results.csv and re-run."
        )
        parts.append(
            _svg_text(
                cx,
                cy + 28,
                detail_line,
                size=11,
                fill=TEXT_MUTED,
                anchor="middle",
            )
        )
        parts.append(_svg_footer(width, height, load_result))
        parts.append("</svg>")
        return "\n".join(parts) + "\n"

    panel_h = 330
    panel_gap = 20
    legend_run_ids = list(dict.fromkeys(m.run_id for m in measurements))
    show_legend = len(legend_run_ids) > 1
    legend_h = 34 if show_legend else 0
    height = (
        header_h
        + legend_h
        + len(series_keys) * panel_h
        + max(0, len(series_keys) - 1) * panel_gap
        + footer_h
        + 16
    )

    parts = _svg_open(width, height)
    parts.extend(
        _svg_header(
            width,
            fault_title(fault_id),
            _fault_subtitle(measurements, selected_run_id, csv_path, load_result),
        )
    )

    y_cursor = header_h + 6
    if show_legend:
        parts.extend(_svg_legend(margin_x, y_cursor, width - 2 * margin_x, legend_run_ids, run_colors))
        y_cursor += legend_h

    for metric, unit in series_keys:
        series = sort_series(grouped[(metric, unit)])
        parts.extend(
            _svg_metric_panel(
                x=margin_x,
                y=y_cursor,
                width=width - 2 * margin_x,
                height=panel_h,
                metric=metric,
                unit=unit,
                series=series,
                run_colors=run_colors,
            )
        )
        y_cursor += panel_h + panel_gap

    parts.append(_svg_footer(width, height, load_result))
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def _svg_header(width: int, title: str, subtitle: str) -> list[str]:
    return [
        f'<rect x="0" y="0" width="{width}" height="74" fill="#F1F5F9"/>',
        f'<line x1="0" y1="74" x2="{width}" y2="74" stroke="{BORDER_COLOR}" stroke-width="1"/>',
        _svg_text(28, 34, title, size=20, fill=TEXT_PRIMARY, weight="bold"),
        _svg_text(28, 56, truncate_text(subtitle, 125), size=12, fill=TEXT_SECONDARY),
    ]


def _svg_footer(width: int, height: int, load_result: LoadResult) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    skipped_note = (
        f" | Skipped incomplete/invalid rows: {load_result.skipped_rows}"
        if load_result.skipped_rows
        else ""
    )
    return _svg_text(
        width - 28,
        height - 12,
        f"Generated {stamp}{skipped_note} | MediaForge Metrics",
        size=10,
        fill=TEXT_MUTED,
        anchor="end",
    )


def _svg_legend(
    x: float,
    y: float,
    width: float,
    run_ids: list[str],
    run_colors: dict[str, str],
) -> list[str]:
    parts = [
        _svg_text(x, y + 16, "Runs:", size=11, fill=TEXT_SECONDARY, weight="bold")
    ]
    cx = x + 46
    max_x = x + width - 10
    for idx, run_id in enumerate(run_ids):
        label = truncate_text(run_id, 22)
        item_w = 20 + len(label) * 6.5 + 14
        if cx + item_w > max_x:
            remaining = len(run_ids) - idx
            parts.append(
                _svg_text(cx, y + 16, f"+{remaining} more", size=11, fill=TEXT_MUTED)
            )
            break
        color = run_colors.get(run_id, PALETTE[0])
        parts.append(
            f'<rect x="{cx:.1f}" y="{y + 6:.1f}" width="12" height="12" '
            f'rx="2" fill="{color}"/>'
        )
        parts.append(_svg_text(cx + 17, y + 16, label, size=11, fill=TEXT_PRIMARY))
        cx += item_w
    return parts


def _svg_metric_panel(
    x: float,
    y: float,
    width: float,
    height: float,
    metric: str,
    unit: str,
    series: list[Measurement],
    run_colors: dict[str, str],
) -> list[str]:
    summary = summarize_series(metric, unit, series)
    parts = [
        f'<rect x="{x}" y="{y}" width="{width}" height="{height}" rx="8" '
        f'fill="{PANEL_BG}" stroke="{BORDER_COLOR}" stroke-width="1"/>'
    ]

    panel_title = format_metric_with_unit(metric, unit, max_chars=78)
    parts.append(
        _svg_text(x + 16, y + 26, panel_title, size=14, fill=TEXT_PRIMARY, weight="bold")
    )

    if summary.count == 1:
        stats_text = (
            f"n=1 | value={format_number(summary.mean)} {unit}"
        )
    else:
        stats_text = (
            f"n={summary.count} | min={format_number(summary.minimum)} | "
            f"mean={format_number(summary.mean)} | median={format_number(summary.median)} | "
            f"max={format_number(summary.maximum)} {unit}"
        )
    parts.append(
        _svg_text(x + width - 16, y + 26, stats_text, size=11, fill=TEXT_SECONDARY, anchor="end")
    )

    plot_left = x + 78
    plot_right = x + width - 26
    plot_top = y + 48
    plot_bottom = y + height - 56
    plot_w = plot_right - plot_left
    plot_h = plot_bottom - plot_top

    parts.append(
        f'<rect x="{plot_left:.1f}" y="{plot_top:.1f}" width="{plot_w:.1f}" '
        f'height="{plot_h:.1f}" fill="{BG_COLOR}" stroke="{GRID_COLOR}" stroke-width="1"/>'
    )

    use_bars = len(series) <= 20
    values = [m.value for m in series]
    axis_min, axis_max, ticks, step = compute_axis_ticks(
        values, include_zero=use_bars, target_ticks=5
    )
    span = axis_max - axis_min

    def y_for(val: float) -> float:
        ratio = (val - axis_min) / span if span else 0.0
        return plot_bottom - ratio * plot_h

    # Horizontal gridlines and Y ticks
    for tick in ticks:
        ty = y_for(tick)
        if ty < plot_top - 1 or ty > plot_bottom + 1:
            continue
        stroke = AXIS_COLOR if tick == 0 else GRID_COLOR
        stroke_w = "1.2" if tick == 0 else "1"
        parts.append(
            f'<line x1="{plot_left:.1f}" y1="{ty:.1f}" x2="{plot_right:.1f}" '
            f'y2="{ty:.1f}" stroke="{stroke}" stroke-width="{stroke_w}"/>'
        )
        parts.append(
            _svg_text(
                plot_left - 8,
                ty + 4,
                format_number(tick, step),
                size=11,
                fill=TEXT_SECONDARY,
                anchor="end",
            )
        )

    # Axes
    parts.append(
        f'<line x1="{plot_left:.1f}" y1="{plot_top:.1f}" x2="{plot_left:.1f}" '
        f'y2="{plot_bottom:.1f}" stroke="{AXIS_COLOR}" stroke-width="1.4"/>'
    )
    parts.append(
        f'<line x1="{plot_left:.1f}" y1="{plot_bottom:.1f}" x2="{plot_right:.1f}" '
        f'y2="{plot_bottom:.1f}" stroke="{AXIS_COLOR}" stroke-width="1.4"/>'
    )

    # Y-axis label with unit
    parts.append(
        _svg_text(
            x + 22,
            plot_top + plot_h / 2,
            f"{metric} ({unit})",
            size=11,
            fill=TEXT_SECONDARY,
            weight="bold",
            anchor="middle",
            rotate=-90,
        )
    )

    # X-axis label
    parts.append(
        _svg_text(
            plot_left + plot_w / 2,
            y + height - 12,
            "Sample # (chronological order)",
            size=11,
            fill=TEXT_SECONDARY,
            weight="bold",
            anchor="middle",
        )
    )

    count = len(series)
    if use_bars:
        slot_w = plot_w / max(1, count)
        bar_w = min(56.0, max(12.0, slot_w * 0.58))
        zero_y = y_for(0.0)
        label_every = 1 if count <= 10 else 2

        for idx, item in enumerate(series, start=1):
            cx = plot_left + (idx - 0.5) * slot_w
            bx = cx - bar_w / 2
            vy = y_for(item.value)
            rect_y = min(vy, zero_y)
            rect_h = max(1.5, abs(zero_y - vy))
            color = run_colors.get(item.run_id, PALETTE[0])

            ts_text = item.timestamp_raw or "n/a"
            tooltip = (
                f"#{idx} {item.metric}={format_number(item.value)} {item.unit} "
                f"(run={item.run_id}, ts={ts_text})"
            )
            parts.append(
                f'<rect x="{bx:.1f}" y="{rect_y:.1f}" width="{bar_w:.1f}" '
                f'height="{rect_h:.1f}" rx="3" fill="{color}" fill-opacity="0.88">'
                f"<title>{xml_escape(tooltip)}</title>"
                "</rect>"
            )

            val_text = format_number(item.value)
            val_y = rect_y - 6 if item.value >= 0 else rect_y + rect_h + 13
            val_y = max(plot_top + 12, min(plot_bottom - 4, val_y))
            parts.append(
                _svg_text(
                    cx,
                    val_y,
                    val_text,
                    size=10,
                    fill=TEXT_PRIMARY,
                    weight="bold",
                    anchor="middle",
                )
            )

            if idx == 1 or idx == count or idx % label_every == 0:
                tick_lbl = (
                    short_sample_label(item, idx) if count <= 6 else f"#{idx}"
                )
                parts.append(
                    _svg_text(
                        cx,
                        plot_bottom + 17,
                        truncate_text(tick_lbl, 16),
                        size=10,
                        fill=TEXT_SECONDARY,
                        anchor="middle",
                    )
                )
    else:
        points = []
        for idx, item in enumerate(series):
            px = (
                plot_left + (idx / max(1, count - 1)) * plot_w
                if count > 1
                else plot_left + plot_w / 2
            )
            py = y_for(item.value)
            points.append((px, py, item))

        poly = " ".join(f"{px:.1f},{py:.1f}" for px, py, _ in points)
        parts.append(
            f'<polyline fill="none" stroke="#94A3B8" stroke-width="1.6" points="{poly}"/>'
        )
        for idx, (px, py, item) in enumerate(points, start=1):
            color = run_colors.get(item.run_id, PALETTE[0])
            parts.append(
                f'<circle cx="{px:.1f}" cy="{py:.1f}" r="3.6" fill="{color}" '
                f'stroke="{BG_COLOR}" stroke-width="1">'
                f"<title>{xml_escape(f'#{idx} {item.metric}={format_number(item.value)} {item.unit} (run={item.run_id})')}</title>"
                "</circle>"
            )

        tick_step = max(1, count // 8)
        for idx in range(1, count + 1):
            is_end = idx == 1 or idx == count
            is_step = idx % tick_step == 0 and (count - idx) >= max(1, tick_step // 2)
            if is_end or is_step:
                px = plot_left + ((idx - 1) / max(1, count - 1)) * plot_w
                parts.append(
                    _svg_text(
                        px,
                        plot_bottom + 17,
                        f"#{idx}",
                        size=10,
                        fill=TEXT_SECONDARY,
                        anchor="middle",
                    )
                )

    # Dashed mean reference line for n >= 2
    if summary.count >= 2:
        mean_y = y_for(summary.mean)
        parts.append(
            f'<line x1="{plot_left:.1f}" y1="{mean_y:.1f}" x2="{plot_right:.1f}" '
            f'y2="{mean_y:.1f}" stroke="{MEAN_LINE_COLOR}" '
            f'stroke-dasharray="5 4" stroke-width="1.3" stroke-opacity="0.75"/>'
        )
        mean_lbl = f"mean = {format_number(summary.mean)} {unit}"
        pill_w = len(mean_lbl) * 6.0 + 12
        pill_h = 16
        pill_y = mean_y - pill_h - 4 if mean_y > plot_top + pill_h + 8 else mean_y + 4
        pill_x = plot_right - pill_w - 6
        parts.append(
            f'<rect x="{pill_x:.1f}" y="{pill_y:.1f}" width="{pill_w:.1f}" '
            f'height="{pill_h}" rx="3" fill="{BG_COLOR}" fill-opacity="0.92" '
            f'stroke="{BORDER_COLOR}" stroke-width="0.8"/>'
        )
        parts.append(
            _svg_text(
                pill_x + pill_w - 6,
                pill_y + 12,
                mean_lbl,
                size=10,
                fill=MEAN_LINE_COLOR,
                weight="bold",
                anchor="end",
            )
        )

    return parts


def render_overview_svg(
    fault_ids: list[str],
    by_fault: dict[str, list[Measurement]],
    selected_run_id: str | None,
    csv_path: Path,
    load_result: LoadResult,
) -> str:
    width = 960
    header_h = 84
    footer_h = 34
    margin_x = 28
    card_gap = 12

    card_specs = []
    for fid in fault_ids:
        items = by_fault.get(fid, [])
        grouped: dict[tuple[str, str], list[Measurement]] = defaultdict(list)
        for m in items:
            grouped[(m.metric, m.unit)].append(m)
        summaries = [
            summarize_series(metric, unit, grouped[(metric, unit)])
            for metric, unit in sorted(grouped.keys())
        ]
        card_h = 68 if not summaries else 54 + len(summaries) * 34
        card_specs.append((fid, items, summaries, card_h))

    height = (
        header_h
        + 16
        + sum(spec[3] for spec in card_specs)
        + max(0, len(card_specs) - 1) * card_gap
        + footer_h
        + 16
    )

    recorded_faults = sum(1 for _, items, _, _ in card_specs if items)
    total_samples = sum(len(items) for _, items, _, _ in card_specs)
    run_label = selected_run_id if selected_run_id is not None else "All runs"
    subtitle = (
        f"Run filter: {run_label} | Faults with data: {recorded_faults}/{len(fault_ids)} | "
        f"Valid samples: {total_samples} | Source: {csv_path}"
    )

    parts = _svg_open(width, height)
    parts.extend(_svg_header(width, "MediaForge Fault Metrics Overview", subtitle))

    y = header_h + 14
    card_w = width - 2 * margin_x
    for fid, items, summaries, card_h in card_specs:
        has_data = bool(summaries)
        bg = PANEL_BG if has_data else EMPTY_BG
        dash = "" if has_data else ' stroke-dasharray="5 4"'
        parts.append(
            f'<rect x="{margin_x}" y="{y}" width="{card_w}" height="{card_h}" '
            f'rx="8" fill="{bg}" stroke="{BORDER_COLOR}" stroke-width="1"{dash}/>'
        )
        parts.append(
            _svg_text(
                margin_x + 16,
                y + 26,
                fault_title(fid),
                size=14,
                fill=TEXT_PRIMARY,
                weight="bold",
            )
        )

        badge_text = f"RECORDED ({len(items)})" if has_data else "NO DATA"
        badge_bg = STATUS_OK_BG if has_data else STATUS_MISS_BG
        badge_fg = STATUS_OK_FG if has_data else STATUS_MISS_FG
        badge_w = max(84, len(badge_text) * 7 + 20)
        bx = margin_x + card_w - badge_w - 14
        parts.append(
            f'<rect x="{bx}" y="{y + 10}" width="{badge_w}" height="22" '
            f'rx="11" fill="{badge_bg}"/>'
        )
        parts.append(
            _svg_text(
                bx + badge_w / 2,
                y + 25,
                badge_text,
                size=10,
                fill=badge_fg,
                weight="bold",
                anchor="middle",
            )
        )

        if not has_data:
            reason = _empty_fault_reason(fid, selected_run_id, csv_path, load_result)
            parts.append(
                _svg_text(
                    margin_x + 16,
                    y + 50,
                    truncate_text(reason, 118),
                    size=11,
                    fill=TEXT_MUTED,
                )
            )
        else:
            row_y = y + 48
            for idx, summary in enumerate(summaries):
                color = PALETTE[idx % len(PALETTE)]
                parts.append(
                    f'<rect x="{margin_x + 16}" y="{row_y - 10}" width="10" '
                    f'height="10" rx="2" fill="{color}"/>'
                )
                metric_lbl = format_metric_with_unit(summary.metric, summary.unit, max_chars=58)
                parts.append(
                    _svg_text(
                        margin_x + 34,
                        row_y,
                        metric_lbl,
                        size=12,
                        fill=TEXT_PRIMARY,
                        weight="bold",
                    )
                )
                if summary.count == 1:
                    stat_str = (
                        f"n=1 | value={format_number(summary.mean)} {summary.unit} | "
                        f"runs={len(summary.run_ids)}"
                    )
                else:
                    stat_str = (
                        f"n={summary.count} | min={format_number(summary.minimum)} | "
                        f"mean={format_number(summary.mean)} | median={format_number(summary.median)} | "
                        f"max={format_number(summary.maximum)} {summary.unit} | "
                        f"runs={len(summary.run_ids)}"
                    )
                parts.append(
                    _svg_text(
                        margin_x + card_w - 16,
                        row_y,
                        stat_str,
                        size=11,
                        fill=TEXT_SECONDARY,
                        anchor="end",
                    )
                )
                row_y += 34

        y += card_h + card_gap

    parts.append(_svg_footer(width, height, load_result))
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


# ---------------------------------------------------------------------------
# Optional Pillow PNG rendering (uses existing project dependency)
# ---------------------------------------------------------------------------


def _pil_font(size: int):
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def _pil_text_size(draw, text: str, font) -> tuple[int, int]:
    bbox = draw.textbbox((0, 0), text, font=font)
    return bbox[2] - bbox[0], bbox[3] - bbox[1]


def _pil_draw_text(
    draw,
    x: float,
    y: float,
    text: str,
    font,
    fill: str,
    anchor: str = "start",
):
    pil_anchor = {"start": "ls", "middle": "ms", "end": "rs"}.get(anchor, "ls")
    try:
        draw.text((x, y), text, fill=fill, font=font, anchor=pil_anchor)
    except ValueError:
        tw, th = _pil_text_size(draw, text, font)
        if anchor == "middle":
            dx = x - tw / 2
        elif anchor == "end":
            dx = x - tw
        else:
            dx = x
        draw.text((dx, y - th), text, fill=fill, font=font)


def _pil_dashed_line(
    draw, x1: float, y1: float, x2: float, y2: float, fill: str, width: int = 1, dash: int = 6, gap: int = 4
):
    total = math.hypot(x2 - x1, y2 - y1)
    if total <= 0:
        return
    ux = (x2 - x1) / total
    uy = (y2 - y1) / total
    pos = 0.0
    while pos < total:
        end = min(total, pos + dash)
        draw.line(
            [
                (x1 + ux * pos, y1 + uy * pos),
                (x1 + ux * end, y1 + uy * end),
            ],
            fill=fill,
            width=width,
        )
        pos += dash + gap


def _pil_dashed_rect(
    draw, x: float, y: float, w: float, h: float, fill: str, outline: str
):
    draw.rectangle([x, y, x + w, y + h], fill=fill)
    _pil_dashed_line(draw, x, y, x + w, y, outline, width=2)
    _pil_dashed_line(draw, x + w, y, x + w, y + h, outline, width=2)
    _pil_dashed_line(draw, x + w, y + h, x, y + h, outline, width=2)
    _pil_dashed_line(draw, x, y + h, x, y, outline, width=2)


def _pil_draw_rotated_text(
    image, cx: float, cy: float, text: str, font, fill: str
):
    probe = ImageDraw.Draw(image)
    tw, th = _pil_text_size(probe, text, font)
    pad = 8
    txt_img = Image.new("RGBA", (tw + pad * 2, th + pad * 2), (255, 255, 255, 0))
    txt_draw = ImageDraw.Draw(txt_img)
    txt_draw.text((pad, pad), text, fill=fill, font=font)
    rotated = txt_img.rotate(90, expand=True)
    paste_x = int(round(cx - rotated.width / 2))
    paste_y = int(round(cy - rotated.height / 2))
    image.paste(rotated, (paste_x, paste_y), rotated)


def render_fault_png(
    output_path: Path,
    fault_id: str,
    measurements: list[Measurement],
    run_colors: dict[str, str],
    selected_run_id: str | None,
    csv_path: Path,
    load_result: LoadResult,
) -> None:
    if not HAS_PIL:
        raise RuntimeError("Pillow (PIL) is required for PNG output")

    width = 960
    header_h = 84
    footer_h = 34
    margin_x = 28

    grouped: dict[tuple[str, str], list[Measurement]] = defaultdict(list)
    for item in measurements:
        grouped[(item.metric, item.unit)].append(item)
    series_keys = sorted(grouped.keys(), key=lambda pair: (pair[0], pair[1]))

    font_title = _pil_font(20)
    font_panel = _pil_font(14)
    font_sub = _pil_font(12)
    font_small = _pil_font(11)
    font_tiny = _pil_font(10)

    if not series_keys:
        height = 320
        img = Image.new("RGB", (width, height), BG_COLOR)
        draw = ImageDraw.Draw(img)
        draw.rectangle([0, 0, width, 74], fill="#F1F5F9")
        draw.line([(0, 74), (width, 74)], fill=BORDER_COLOR, width=1)
        _pil_draw_text(draw, 28, 36, fault_title(fault_id), font_title, TEXT_PRIMARY)
        _pil_draw_text(
            draw,
            28,
            58,
            truncate_text(_fault_subtitle(measurements, selected_run_id, csv_path, load_result), 125),
            font_sub,
            TEXT_SECONDARY,
        )
        box_y = header_h + 12
        box_h = height - box_y - footer_h - 12
        _pil_dashed_rect(draw, margin_x, box_y, width - 2 * margin_x, box_h, EMPTY_BG, BORDER_COLOR)
        cx = width / 2
        cy = box_y + box_h / 2
        _pil_draw_text(
            draw, cx, cy - 18, "No Recorded Measurements Available", _pil_font(18), TEXT_PRIMARY, "middle"
        )
        _pil_draw_text(
            draw,
            cx,
            cy + 8,
            _empty_fault_reason(fault_id, selected_run_id, csv_path, load_result),
            font_sub,
            TEXT_SECONDARY,
            "middle",
        )
        meta = FAULT_METADATA.get(fault_id, {})
        hint = meta.get("expected_metrics")
        detail_line = (
            f"Expected metric(s): {hint} | Collector: {meta.get('collector_hint', '')}"
            if hint
            else "No measurements are invented. Record real runs into metrics/results.csv and re-run."
        )
        _pil_draw_text(draw, cx, cy + 32, detail_line, font_small, TEXT_MUTED, "middle")
        _pil_footer(draw, width, height, font_tiny, load_result)
        img.save(output_path, format="PNG")
        return

    panel_h = 330
    panel_gap = 20
    legend_run_ids = list(dict.fromkeys(m.run_id for m in measurements))
    show_legend = len(legend_run_ids) > 1
    legend_h = 34 if show_legend else 0
    height = (
        header_h
        + legend_h
        + len(series_keys) * panel_h
        + max(0, len(series_keys) - 1) * panel_gap
        + footer_h
        + 16
    )

    img = Image.new("RGB", (width, height), BG_COLOR)
    draw = ImageDraw.Draw(img)
    draw.rectangle([0, 0, width, 74], fill="#F1F5F9")
    draw.line([(0, 74), (width, 74)], fill=BORDER_COLOR, width=1)
    _pil_draw_text(draw, 28, 36, fault_title(fault_id), font_title, TEXT_PRIMARY)
    _pil_draw_text(
        draw,
        28,
        58,
        truncate_text(_fault_subtitle(measurements, selected_run_id, csv_path, load_result), 125),
        font_sub,
        TEXT_SECONDARY,
    )

    y_cursor = header_h + 6
    if show_legend:
        _pil_draw_text(draw, margin_x, y_cursor + 18, "Runs:", font_small, TEXT_SECONDARY)
        cx = margin_x + 46
        max_x = width - margin_x - 10
        for idx, run_id in enumerate(legend_run_ids):
            label = truncate_text(run_id, 22)
            tw, _ = _pil_text_size(draw, label, font_small)
            item_w = 20 + tw + 14
            if cx + item_w > max_x:
                remaining = len(legend_run_ids) - idx
                _pil_draw_text(draw, cx, y_cursor + 18, f"+{remaining} more", font_small, TEXT_MUTED)
                break
            color = run_colors.get(run_id, PALETTE[0])
            draw.rectangle([cx, y_cursor + 6, cx + 12, y_cursor + 18], fill=color)
            _pil_draw_text(draw, cx + 17, y_cursor + 18, label, font_small, TEXT_PRIMARY)
            cx += item_w
        y_cursor += legend_h

    for metric, unit in series_keys:
        series = sort_series(grouped[(metric, unit)])
        summary = summarize_series(metric, unit, series)
        x = margin_x
        pw = width - 2 * margin_x
        draw.rounded_rectangle(
            [x, y_cursor, x + pw, y_cursor + panel_h],
            radius=8,
            fill=PANEL_BG,
            outline=BORDER_COLOR,
            width=1,
        )
        _pil_draw_text(
            draw,
            x + 16,
            y_cursor + 28,
            format_metric_with_unit(metric, unit, max_chars=78),
            font_panel,
            TEXT_PRIMARY,
        )
        if summary.count == 1:
            stats_text = f"n=1 | value={format_number(summary.mean)} {unit}"
        else:
            stats_text = (
                f"n={summary.count} | min={format_number(summary.minimum)} | "
                f"mean={format_number(summary.mean)} | median={format_number(summary.median)} | "
                f"max={format_number(summary.maximum)} {unit}"
            )
        _pil_draw_text(draw, x + pw - 16, y_cursor + 28, stats_text, font_small, TEXT_SECONDARY, "end")

        plot_left = x + 78
        plot_right = x + pw - 26
        plot_top = y_cursor + 48
        plot_bottom = y_cursor + panel_h - 56
        plot_w = plot_right - plot_left
        plot_h = plot_bottom - plot_top

        draw.rectangle([plot_left, plot_top, plot_right, plot_bottom], fill=BG_COLOR, outline=GRID_COLOR, width=1)

        use_bars = len(series) <= 20
        values = [m.value for m in series]
        axis_min, axis_max, ticks, step = compute_axis_ticks(
            values, include_zero=use_bars, target_ticks=5
        )
        span = axis_max - axis_min

        def y_for(val: float) -> float:
            ratio = (val - axis_min) / span if span else 0.0
            return plot_bottom - ratio * plot_h

        for tick in ticks:
            ty = y_for(tick)
            if ty < plot_top - 1 or ty > plot_bottom + 1:
                continue
            stroke = AXIS_COLOR if tick == 0 else GRID_COLOR
            draw.line([(plot_left, ty), (plot_right, ty)], fill=stroke, width=1)
            _pil_draw_text(
                draw, plot_left - 8, ty + 5, format_number(tick, step), font_small, TEXT_SECONDARY, "end"
            )

        draw.line([(plot_left, plot_top), (plot_left, plot_bottom)], fill=AXIS_COLOR, width=2)
        draw.line([(plot_left, plot_bottom), (plot_right, plot_bottom)], fill=AXIS_COLOR, width=2)

        _pil_draw_rotated_text(img, x + 22, plot_top + plot_h / 2, f"{metric} ({unit})", font_small, TEXT_SECONDARY)
        _pil_draw_text(
            draw,
            plot_left + plot_w / 2,
            y_cursor + panel_h - 10,
            "Sample # (chronological order)",
            font_small,
            TEXT_SECONDARY,
            "middle",
        )

        count = len(series)
        if use_bars:
            slot_w = plot_w / max(1, count)
            bar_w = min(56.0, max(12.0, slot_w * 0.58))
            zero_y = y_for(0.0)
            label_every = 1 if count <= 10 else 2
            for idx, item in enumerate(series, start=1):
                cx = plot_left + (idx - 0.5) * slot_w
                bx = cx - bar_w / 2
                vy = y_for(item.value)
                rect_y = min(vy, zero_y)
                rect_h = max(2.0, abs(zero_y - vy))
                color = run_colors.get(item.run_id, PALETTE[0])
                draw.rounded_rectangle(
                    [bx, rect_y, bx + bar_w, rect_y + rect_h],
                    radius=3,
                    fill=color,
                )
                val_y = rect_y - 4 if item.value >= 0 else rect_y + rect_h + 14
                val_y = max(plot_top + 14, min(plot_bottom - 2, val_y))
                _pil_draw_text(draw, cx, val_y, format_number(item.value), font_tiny, TEXT_PRIMARY, "middle")
                if idx == 1 or idx == count or idx % label_every == 0:
                    tick_lbl = short_sample_label(item, idx) if count <= 6 else f"#{idx}"
                    _pil_draw_text(
                        draw, cx, plot_bottom + 18, truncate_text(tick_lbl, 16), font_tiny, TEXT_SECONDARY, "middle"
                    )
        else:
            points = []
            for idx, item in enumerate(series):
                px = (
                    plot_left + (idx / max(1, count - 1)) * plot_w
                    if count > 1
                    else plot_left + plot_w / 2
                )
                py = y_for(item.value)
                points.append((px, py, item))
            if len(points) >= 2:
                draw.line([(px, py) for px, py, _ in points], fill="#94A3B8", width=2)
            for px, py, item in points:
                color = run_colors.get(item.run_id, PALETTE[0])
                draw.ellipse([px - 4, py - 4, px + 4, py + 4], fill=color, outline=BG_COLOR, width=1)
            tick_step = max(1, count // 8)
            for idx in range(1, count + 1):
                is_end = idx == 1 or idx == count
                is_step = idx % tick_step == 0 and (count - idx) >= max(1, tick_step // 2)
                if is_end or is_step:
                    px = plot_left + ((idx - 1) / max(1, count - 1)) * plot_w
                    _pil_draw_text(draw, px, plot_bottom + 18, f"#{idx}", font_tiny, TEXT_SECONDARY, "middle")

        if summary.count >= 2:
            mean_y = y_for(summary.mean)
            _pil_dashed_line(draw, plot_left, mean_y, plot_right, mean_y, MEAN_LINE_COLOR, width=1)
            mean_lbl = f"mean = {format_number(summary.mean)} {unit}"
            tw, _ = _pil_text_size(draw, mean_lbl, font_tiny)
            pill_w = tw + 12
            pill_h = 16
            pill_y = mean_y - pill_h - 4 if mean_y > plot_top + pill_h + 8 else mean_y + 4
            pill_x = plot_right - pill_w - 6
            draw.rounded_rectangle(
                [pill_x, pill_y, pill_x + pill_w, pill_y + pill_h],
                radius=3,
                fill=BG_COLOR,
                outline=BORDER_COLOR,
                width=1,
            )
            _pil_draw_text(
                draw,
                pill_x + pill_w - 6,
                pill_y + 12,
                mean_lbl,
                font_tiny,
                MEAN_LINE_COLOR,
                "end",
            )

        y_cursor += panel_h + panel_gap

    _pil_footer(draw, width, height, font_tiny, load_result)
    img.save(output_path, format="PNG")


def render_overview_png(
    output_path: Path,
    fault_ids: list[str],
    by_fault: dict[str, list[Measurement]],
    selected_run_id: str | None,
    csv_path: Path,
    load_result: LoadResult,
) -> None:
    if not HAS_PIL:
        raise RuntimeError("Pillow (PIL) is required for PNG output")

    width = 960
    header_h = 84
    footer_h = 34
    margin_x = 28
    card_gap = 12

    card_specs = []
    for fid in fault_ids:
        items = by_fault.get(fid, [])
        grouped: dict[tuple[str, str], list[Measurement]] = defaultdict(list)
        for m in items:
            grouped[(m.metric, m.unit)].append(m)
        summaries = [
            summarize_series(metric, unit, grouped[(metric, unit)])
            for metric, unit in sorted(grouped.keys())
        ]
        card_h = 68 if not summaries else 54 + len(summaries) * 34
        card_specs.append((fid, items, summaries, card_h))

    height = (
        header_h
        + 16
        + sum(spec[3] for spec in card_specs)
        + max(0, len(card_specs) - 1) * card_gap
        + footer_h
        + 16
    )

    recorded_faults = sum(1 for _, items, _, _ in card_specs if items)
    total_samples = sum(len(items) for _, items, _, _ in card_specs)
    run_label = selected_run_id if selected_run_id is not None else "All runs"
    subtitle = (
        f"Run filter: {run_label} | Faults with data: {recorded_faults}/{len(fault_ids)} | "
        f"Valid samples: {total_samples} | Source: {csv_path}"
    )

    font_title = _pil_font(20)
    font_panel = _pil_font(14)
    font_sub = _pil_font(12)
    font_small = _pil_font(11)
    font_tiny = _pil_font(10)

    img = Image.new("RGB", (width, height), BG_COLOR)
    draw = ImageDraw.Draw(img)
    draw.rectangle([0, 0, width, 74], fill="#F1F5F9")
    draw.line([(0, 74), (width, 74)], fill=BORDER_COLOR, width=1)
    _pil_draw_text(draw, 28, 36, "MediaForge Fault Metrics Overview", font_title, TEXT_PRIMARY)
    _pil_draw_text(draw, 28, 58, truncate_text(subtitle, 125), font_sub, TEXT_SECONDARY)

    y = header_h + 14
    card_w = width - 2 * margin_x
    for fid, items, summaries, card_h in card_specs:
        has_data = bool(summaries)
        if has_data:
            draw.rounded_rectangle(
                [margin_x, y, margin_x + card_w, y + card_h],
                radius=8,
                fill=PANEL_BG,
                outline=BORDER_COLOR,
                width=1,
            )
        else:
            _pil_dashed_rect(draw, margin_x, y, card_w, card_h, EMPTY_BG, BORDER_COLOR)

        _pil_draw_text(draw, margin_x + 16, y + 28, fault_title(fid), font_panel, TEXT_PRIMARY)

        badge_text = f"RECORDED ({len(items)})" if has_data else "NO DATA"
        badge_bg = STATUS_OK_BG if has_data else STATUS_MISS_BG
        badge_fg = STATUS_OK_FG if has_data else STATUS_MISS_FG
        bw, _ = _pil_text_size(draw, badge_text, font_tiny)
        badge_w = max(84, bw + 20)
        bx = margin_x + card_w - badge_w - 14
        draw.rounded_rectangle([bx, y + 10, bx + badge_w, y + 32], radius=11, fill=badge_bg)
        _pil_draw_text(draw, bx + badge_w / 2, y + 26, badge_text, font_tiny, badge_fg, "middle")

        if not has_data:
            reason = _empty_fault_reason(fid, selected_run_id, csv_path, load_result)
            _pil_draw_text(draw, margin_x + 16, y + 52, truncate_text(reason, 118), font_small, TEXT_MUTED)
        else:
            row_y = y + 50
            for idx, summary in enumerate(summaries):
                color = PALETTE[idx % len(PALETTE)]
                draw.rectangle([margin_x + 16, row_y - 10, margin_x + 26, row_y], fill=color)
                metric_lbl = format_metric_with_unit(summary.metric, summary.unit, max_chars=58)
                _pil_draw_text(draw, margin_x + 34, row_y, metric_lbl, font_sub, TEXT_PRIMARY)
                if summary.count == 1:
                    stat_str = (
                        f"n=1 | value={format_number(summary.mean)} {summary.unit} | "
                        f"runs={len(summary.run_ids)}"
                    )
                else:
                    stat_str = (
                        f"n={summary.count} | min={format_number(summary.minimum)} | "
                        f"mean={format_number(summary.mean)} | median={format_number(summary.median)} | "
                        f"max={format_number(summary.maximum)} {summary.unit} | "
                        f"runs={len(summary.run_ids)}"
                    )
                _pil_draw_text(draw, margin_x + card_w - 16, row_y, stat_str, font_small, TEXT_SECONDARY, "end")
                row_y += 34

        y += card_h + card_gap

    _pil_footer(draw, width, height, font_tiny, load_result)
    img.save(output_path, format="PNG")


def _pil_footer(draw, width: int, height: int, font, load_result: LoadResult) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    skipped_note = (
        f" | Skipped incomplete/invalid rows: {load_result.skipped_rows}"
        if load_result.skipped_rows
        else ""
    )
    _pil_draw_text(
        draw,
        width - 28,
        height - 10,
        f"Generated {stamp}{skipped_note} | MediaForge Metrics",
        font,
        TEXT_MUTED,
        "end",
    )


def _fault_subtitle(
    measurements: list[Measurement],
    selected_run_id: str | None,
    csv_path: Path,
    load_result: LoadResult,
) -> str:
    if selected_run_id is not None:
        run_part = f"Run: {selected_run_id}"
    else:
        run_count = len({m.run_id for m in measurements})
        run_part = f"Runs: all ({run_count} recorded)" if run_count else "Runs: all"
    status = ""
    if not load_result.csv_exists:
        status = " | CSV not found"
    elif load_result.csv_empty:
        status = " | CSV empty"
    return f"{run_part} | Samples: {len(measurements)} | Source: {csv_path}{status}"


def _empty_fault_reason(
    fault_id: str,
    selected_run_id: str | None,
    csv_path: Path,
    load_result: LoadResult,
) -> str:
    if not load_result.csv_exists:
        return f"Source file {csv_path} does not exist yet."
    if load_result.missing_columns and any(
        col in load_result.missing_columns for col in ("fault_id", "metric", "value")
    ):
        return (
            f"Source file {csv_path} is missing required columns: "
            + ", ".join(load_result.missing_columns)
        )
    if load_result.csv_empty:
        return f"Source file {csv_path} contains no measurement rows."
    if selected_run_id is not None:
        return f"No valid rows found for Fault {fault_id} with run_id='{selected_run_id}'."
    return f"No valid rows recorded for Fault {fault_id} in {csv_path}."


# ---------------------------------------------------------------------------
# CLI and orchestration
# ---------------------------------------------------------------------------


def generate_graphs(
    csv_path: Path,
    out_dir: Path,
    run_id: str | None = None,
    fault_ids: list[str] | None = None,
    fmt: str = "both",
    skip_empty: bool = False,
    flat: bool = False,
) -> dict:
    load_result = load_measurements(csv_path)
    resolved_run_id, run_note = resolve_run_id(run_id, load_result.measurements)
    if run_note:
        load_result.warnings.append(run_note)

    filtered = filter_measurements(load_result.measurements, resolved_run_id)

    selected_faults: list[str] = []
    if fault_ids:
        for raw_fid in fault_ids:
            norm = normalize_fault_id(raw_fid)
            if norm and norm not in selected_faults:
                selected_faults.append(norm)
    else:
        selected_faults = list(ALL_FAULT_IDS)
        for item in filtered:
            if item.fault_id not in selected_faults:
                selected_faults.append(item.fault_id)

    by_fault: dict[str, list[Measurement]] = defaultdict(list)
    for item in filtered:
        by_fault[item.fault_id].append(item)

    run_colors = assign_run_colors(filtered)

    formats: list[str] = []
    if fmt == "svg":
        formats = ["svg"]
    elif fmt == "png":
        if not HAS_PIL:
            raise RuntimeError(
                "PNG format requested, but Pillow (PIL) is not installed. "
                "Use --format svg for standard-library output."
            )
        formats = ["png"]
    elif fmt == "both":
        formats = ["svg", "png"] if HAS_PIL else ["svg"]
        if not HAS_PIL:
            load_result.warnings.append(
                "Pillow (PIL) not installed; falling back to SVG-only output."
            )
    else:
        raise ValueError(f"Unsupported format: {fmt}")

    target_dir = (
        out_dir / safe_path_segment(resolved_run_id)
        if resolved_run_id is not None and not flat
        else out_dir
    )
    target_dir.mkdir(parents=True, exist_ok=True)

    written_files: list[Path] = []
    fault_counts: dict[str, int] = {}

    for fid in selected_faults:
        items = by_fault.get(fid, [])
        fault_counts[fid] = len(items)
        if skip_empty and not items:
            continue

        stem = f"fault_{safe_path_segment(fid)}"
        if "svg" in formats:
            svg_path = target_dir / f"{stem}.svg"
            svg_text = render_fault_svg(
                fid, items, run_colors, resolved_run_id, csv_path, load_result
            )
            svg_path.write_text(svg_text, encoding="utf-8")
            written_files.append(svg_path)
        if "png" in formats:
            png_path = target_dir / f"{stem}.png"
            render_fault_png(
                png_path, fid, items, run_colors, resolved_run_id, csv_path, load_result
            )
            written_files.append(png_path)

    if "svg" in formats:
        ov_svg = target_dir / "overview.svg"
        ov_svg.write_text(
            render_overview_svg(
                selected_faults, by_fault, resolved_run_id, csv_path, load_result
            ),
            encoding="utf-8",
        )
        written_files.append(ov_svg)
    if "png" in formats:
        ov_png = target_dir / "overview.png"
        render_overview_png(
            ov_png, selected_faults, by_fault, resolved_run_id, csv_path, load_result
        )
        written_files.append(ov_png)

    return {
        "csv_path": csv_path,
        "output_dir": target_dir,
        "resolved_run_id": resolved_run_id,
        "formats": formats,
        "written_files": written_files,
        "fault_counts": fault_counts,
        "load_result": load_result,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Generate MediaForge fault metric graphs from recorded CSV measurements "
            "(supports all five fault IDs and run_id selection)."
        )
    )
    parser.add_argument(
        "--csv",
        default="metrics/results.csv",
        help="Path to recorded metrics CSV (default: metrics/results.csv)",
    )
    parser.add_argument(
        "--out-dir",
        default="metrics/graphs",
        help="Output directory for generated graphs (default: metrics/graphs)",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Filter graphs to a specific run_id (or 'latest' for the most recent run)",
    )
    parser.add_argument(
        "--fault",
        nargs="+",
        default=None,
        help="Optional subset of fault IDs to graph (default: all five: 1 2 3 4 5)",
    )
    parser.add_argument(
        "--format",
        choices=("svg", "png", "both"),
        default="both",
        help=(
            "Output graph format: svg (pure stdlib), png (requires Pillow), "
            "or both (default: both, falls back to svg if Pillow is absent)"
        ),
    )
    parser.add_argument(
        "--skip-empty",
        action="store_true",
        help="Skip writing per-fault graph files for faults that have no recorded data",
    )
    parser.add_argument(
        "--flat",
        action="store_true",
        help="Write directly into --out-dir even when --run-id is specified",
    )
    parser.add_argument(
        "--list-runs",
        action="store_true",
        help="List all recorded run_ids in the CSV and exit without writing graphs",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    csv_path = Path(args.csv)

    if args.list_runs:
        loaded = load_measurements(csv_path)
        for warning in loaded.warnings:
            print(f"Warning: {warning}", file=sys.stderr)
        runs = discover_runs(loaded.measurements)
        if not runs:
            print("No recorded runs found.")
            return 0
        print(f"Recorded runs in {csv_path}:")
        for entry in runs:
            fault_str = ", ".join(entry["faults"])
            ts_range = entry["first_timestamp"]
            if entry["last_timestamp"] and entry["last_timestamp"] != ts_range:
                ts_range = f"{ts_range} .. {entry['last_timestamp']}"
            print(
                f"  {entry['run_id']}  rows={entry['count']}  "
                f"faults=[{fault_str}]  timestamps={ts_range or 'n/a'}"
            )
        return 0

    try:
        summary = generate_graphs(
            csv_path=csv_path,
            out_dir=Path(args.out_dir),
            run_id=args.run_id,
            fault_ids=args.fault,
            fmt=args.format,
            skip_empty=args.skip_empty,
            flat=args.flat,
        )
    except RuntimeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    loaded = summary["load_result"]
    for warning in loaded.warnings:
        print(f"Warning: {warning}", file=sys.stderr)

    run_label = summary["resolved_run_id"] or "all runs"
    print(f"Generated {len(summary['written_files'])} graph file(s) in {summary['output_dir']} (run_id={run_label}):")
    for path in summary["written_files"]:
        print(f"  - {path}")

    missing_faults = [
        fid for fid, count in summary["fault_counts"].items() if count == 0
    ]
    recorded_faults = [
        f"{fid} ({count})" for fid, count in summary["fault_counts"].items() if count > 0
    ]
    print(
        "Fault coverage: "
        + (", ".join(recorded_faults) if recorded_faults else "none")
        + (
            f" | Missing data for fault(s): {', '.join(missing_faults)}"
            if missing_faults
            else " | All requested faults have data"
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
