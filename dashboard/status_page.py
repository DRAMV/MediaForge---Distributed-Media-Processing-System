import argparse
import json
import os
import threading
import time

from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen

from common import config


def _optional_text(value):
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def _optional_attempt(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 1 else None


def _consistency_metadata():
    return {
        "model": "eventually_consistent",
        "label": "Eventually Consistent",
        "note": (
            "Dashboard data is polled asynchronously from workers, publisher, "
            "and manager status endpoints and may briefly lag behind committed log state."
        ),
        "snapshot_epoch": time.time(),
    }


def _normalize_task(item):
    if not isinstance(item, dict):
        return None
    task_id = _optional_text(item.get("task_id"))
    job_id = _optional_text(item.get("job_id"))
    if task_id is None and job_id is None:
        return None
    return {
        "task_id": task_id,
        "job_id": job_id,
        "kind": _optional_text(item.get("kind") or item.get("task")),
        "state": _optional_text(item.get("state")),
        "attempt": _optional_attempt(item.get("attempt")),
        "worker_id": _optional_text(item.get("worker_id")),
        "depends_on": list(item.get("depends_on") or []),
        "detail": _optional_text(item.get("detail") or item.get("reason")) or "",
    }


def _normalize_quorum(data, source):
    raw = data.get("quorum") if isinstance(data.get("quorum"), dict) else data
    if not isinstance(raw, dict):
        return {
            "available": False,
            "source": source,
            "reason": "Manager status response did not contain quorum metadata",
        }

    partition_side = _optional_text(
        raw.get("partition_side") or raw.get("quorum_state")
    )
    has_majority = raw.get("has_majority")
    if not isinstance(has_majority, bool):
        has_majority = None

    reachable = raw.get("reachable_managers")
    total = raw.get("total_managers")
    quorum_size = raw.get("quorum_size")
    if quorum_size is None and isinstance(total, int) and total > 0:
        quorum_size = (total // 2) + 1

    if has_majority is None and isinstance(reachable, int) and isinstance(quorum_size, int):
        has_majority = reachable >= quorum_size

    if partition_side is None and has_majority is not None:
        partition_side = "majority" if has_majority else "minority"
    elif partition_side is not None:
        partition_side = partition_side.lower()
        if has_majority is None and partition_side in ("majority", "minority"):
            has_majority = partition_side == "majority"

    role = _optional_text(raw.get("role") or raw.get("state"))
    leader_id = _optional_text(raw.get("leader_id"))
    term = raw.get("term") if isinstance(raw.get("term"), int) and not isinstance(raw.get("term"), bool) else None

    if partition_side is None and has_majority is None and reachable is None and total is None:
        return {
            "available": False,
            "source": source,
            "reason": "Manager status endpoint did not provide majority/minority quorum data",
        }

    return {
        "available": True,
        "source": source,
        "partition_side": partition_side,
        "has_majority": has_majority,
        "reachable_managers": reachable if isinstance(reachable, int) else None,
        "total_managers": total if isinstance(total, int) else None,
        "quorum_size": quorum_size if isinstance(quorum_size, int) else None,
        "role": role,
        "leader_id": leader_id,
        "term": term,
    }


def _fetch_json(url, timeout):
    with urlopen(url, timeout=timeout) as response:
        return json.load(response)


class WorkerStatus:
    def __init__(self, worker_id, port, concurrency):
        self.worker = {
            "worker_id": worker_id,
            "address": f"localhost:{port}",
            "concurrency": concurrency,
        }

        self.jobs = OrderedDict()
        self.lock = threading.Lock()

    def update(self, job, state, detail="", task_id=None, attempt=None):
        resolved_task_id = _optional_text(
            task_id if task_id is not None else getattr(job, "task_id", None)
        )
        resolved_attempt = _optional_attempt(
            attempt if attempt is not None else getattr(job, "attempt", None)
        )
        key = resolved_task_id or job.job_id

        with self.lock:
            self.jobs[key] = {
                "job_id": job.job_id,
                "task_id": resolved_task_id,
                "worker_id": self.worker["worker_id"],
                "filename": job.filename,
                "task": job.task_type or config.DEFAULT_TASK,
                "state": state,
                "attempt": resolved_attempt,
                "detail": detail,
                "updated": time.time(),
            }

            finished = [
                k
                for k, value in self.jobs.items()
                if value["state"] in ("DONE", "FAILED", "SUPERSEDED")
            ]

            for k in finished[:-100]:
                del self.jobs[k]

    def snapshot(self):
        with self.lock:
            jobs = [entry.copy() for entry in self.jobs.values()]

        worker_tasks = [
            _normalize_task(entry)
            for entry in jobs
            if entry.get("task_id") is not None
        ]
        worker_tasks = [t for t in worker_tasks if t is not None]

        if worker_tasks:
            tasks_block = {
                "available": True,
                "source": "worker",
                "reason": "",
                "items": worker_tasks,
            }
        else:
            tasks_block = {
                "available": False,
                "source": None,
                "reason": "Worker view only receives job-level RPCs; connect --manager-status for split tasks",
                "items": [],
            }

        return {
            "consistency": _consistency_metadata(),
            "workers": [self.worker.copy()],
            "jobs": jobs,
            "tasks": tasks_block,
            "publish_counts": {
                "available": False,
                "source": None,
                "reason": "Publish counts are unavailable on a single worker view (run cluster dashboard with --publisher)",
            },
            "quorum": {
                "available": False,
                "source": None,
                "reason": "Majority/minority quorum status is unavailable on a single worker view (connect --manager-status)",
            },
        }


class ClusterStatus:
    def __init__(self, urls, publisher_url=None, manager_url=None, timeout=1.0):
        self.urls = list(urls)
        self.publisher_url = _optional_text(publisher_url)
        self.manager_url = _optional_text(manager_url)
        self.timeout = timeout

    def _poll_publisher(self):
        if not self.publisher_url:
            return {
                "available": False,
                "source": None,
                "reason": "Publisher endpoint not configured (pass --publisher or set FARM_PUBLISHER_URL)",
            }
        base = self.publisher_url.rstrip("/")
        endpoint = base if base.endswith("/counts") else f"{base}/counts"
        try:
            data = _fetch_json(endpoint, timeout=self.timeout)
            if not isinstance(data, dict) or "publishes_by_video" not in data:
                return {
                    "available": False,
                    "source": endpoint,
                    "reason": "Publisher returned unexpected payload format",
                }
            return {
                "available": True,
                "source": endpoint,
                "distinct_idempotency_keys": data.get("distinct_idempotency_keys"),
                "distinct_videos": data.get("distinct_videos"),
                "publishes_by_video": dict(data.get("publishes_by_video") or {}),
                "publications": list(data.get("publications") or []),
            }
        except Exception as exc:
            return {
                "available": False,
                "source": endpoint,
                "reason": f"Publisher unreachable at {endpoint} ({type(exc).__name__})",
            }

    def _poll_manager(self, worker_tasks):
        if not self.manager_url:
            if worker_tasks:
                tasks_block = {
                    "available": True,
                    "source": "workers",
                    "reason": "Showing worker-reported tasks; manager status endpoint not configured",
                    "items": worker_tasks,
                }
            else:
                tasks_block = {
                    "available": False,
                    "source": None,
                    "reason": "Manager status endpoint not configured (pass --manager-status or set FARM_MANAGER_STATUS_URL)",
                    "items": [],
                }
            quorum_block = {
                "available": False,
                "source": None,
                "reason": "Manager status endpoint not configured (pass --manager-status or set FARM_MANAGER_STATUS_URL)",
            }
            return tasks_block, quorum_block

        base = self.manager_url.rstrip("/")
        endpoint = (
            base
            if base.endswith("/api/status") or base.endswith("/status")
            else f"{base}/api/status"
        )
        try:
            data = _fetch_json(endpoint, timeout=self.timeout)
            if not isinstance(data, dict):
                raise ValueError("expected JSON object from manager status endpoint")

            raw_tasks = data.get("tasks")
            if isinstance(raw_tasks, list):
                normalized = [
                    t for t in (_normalize_task(item) for item in raw_tasks) if t is not None
                ]
                tasks_block = {
                    "available": True,
                    "source": endpoint,
                    "reason": "",
                    "items": normalized,
                }
            elif worker_tasks:
                tasks_block = {
                    "available": True,
                    "source": "workers",
                    "reason": "Manager status did not include a tasks list; showing worker-reported tasks",
                    "items": worker_tasks,
                }
            else:
                tasks_block = {
                    "available": False,
                    "source": endpoint,
                    "reason": "Manager status endpoint did not include a tasks list",
                    "items": [],
                }

            quorum_block = _normalize_quorum(data, endpoint)
            return tasks_block, quorum_block

        except Exception as exc:
            reason = f"Manager status unreachable at {endpoint} ({type(exc).__name__})"
            if worker_tasks:
                tasks_block = {
                    "available": True,
                    "source": "workers",
                    "reason": f"{reason}; falling back to worker-reported tasks",
                    "items": worker_tasks,
                }
            else:
                tasks_block = {
                    "available": False,
                    "source": endpoint,
                    "reason": reason,
                    "items": [],
                }
            quorum_block = {
                "available": False,
                "source": endpoint,
                "reason": reason,
            }
            return tasks_block, quorum_block

    def snapshot(self):
        workers = []
        jobs = []
        for url in self.urls:
            try:
                endpoint = url.rstrip("/") + "/api/status"
                data = _fetch_json(endpoint, timeout=self.timeout)
                for worker in data.get("workers", []):
                    workers.append({
                        **worker,
                        "state": "REACHABLE",
                    })
                jobs.extend(data.get("jobs", []))
            except Exception:
                workers.append({
                    "worker_id": url,
                    "address": url,
                    "state": "UNREACHABLE",
                    "concurrency": 0,
                })

        worker_tasks = []
        for job in jobs:
            if isinstance(job, dict) and _optional_text(job.get("task_id")) is not None:
                norm = _normalize_task(job)
                if norm is not None:
                    worker_tasks.append(norm)

        tasks_block, quorum_block = self._poll_manager(worker_tasks)
        publish_block = self._poll_publisher()

        return {
            "consistency": _consistency_metadata(),
            "workers": workers,
            "jobs": sorted(jobs, key=lambda job: job.get("updated", 0)),
            "tasks": tasks_block,
            "publish_counts": publish_block,
            "quorum": quorum_block,
        }


PAGE = """
<!doctype html>
<html>
<head>
    <meta charset="utf-8">
    <title>MediaForge Status</title>
    <style>
        body {
            font: 15px system-ui, sans-serif;
            margin: 32px;
            background: #f5f7fb;
            color: #182435;
        }

        h1 {
            margin-bottom: 6px;
        }

        h2 {
            margin-top: 28px;
            margin-bottom: 10px;
            font-size: 18px;
        }

        .banner {
            display: inline-block;
            padding: 6px 12px;
            border-radius: 6px;
            background: #fff4d6;
            border: 1px solid #e0b84c;
            color: #6b4e00;
            font-weight: 600;
            margin-bottom: 8px;
        }

        .muted {
            color: #5a677a;
            font-size: 13px;
        }

        .grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
            gap: 16px;
            margin: 18px 0;
        }

        .card {
            background: white;
            border: 1px solid #dde3ec;
            border-radius: 8px;
            padding: 14px 16px;
        }

        .card h3 {
            margin: 0 0 8px 0;
            font-size: 15px;
        }

        .pill {
            display: inline-block;
            padding: 2px 8px;
            border-radius: 999px;
            font-size: 12px;
            font-weight: 600;
        }

        .pill-ok { background: #e3f7e8; color: #166534; }
        .pill-warn { background: #fde8e8; color: #991b1b; }
        .pill-na { background: #e8edf5; color: #475569; }

        table {
            border-collapse: collapse;
            width: 100%;
            background: white;
            border: 1px solid #dde3ec;
        }

        th, td {
            padding: 10px 12px;
            text-align: left;
            border-bottom: 1px solid #e6ebf2;
        }

        th {
            background: #f8fafd;
        }

        #message { color: #a21; font-weight: 600; }
    </style>
</head>
<body>
    <h1>MediaForge Status</h1>
    <div id="consistency-badge" class="banner">Eventually Consistent View</div>
    <p id="consistency-note" class="muted"></p>
    <p id="workers"></p>
    <p id="message"></p>

    <div class="grid">
        <div class="card">
            <h3>Cluster Quorum (Majority / Minority)</h3>
            <div id="quorum-status"></div>
            <p id="quorum-detail" class="muted"></p>
        </div>
        <div class="card">
            <h3>Publish Counts (Idempotent Mock Publisher)</h3>
            <div id="publish-summary"></div>
            <p id="publish-detail" class="muted"></p>
        </div>
    </div>

    <h2>Tasks</h2>
    <p id="tasks-note" class="muted"></p>
    <table>
        <thead>
            <tr>
                <th>Task ID</th>
                <th>Job ID</th>
                <th>Kind</th>
                <th>State</th>
                <th>Attempt</th>
                <th>Worker</th>
                <th>Detail</th>
            </tr>
        </thead>
        <tbody id="tasks"></tbody>
    </table>

    <h2>Worker Jobs</h2>
    <table>
        <thead>
            <tr>
                <th>Job</th>
                <th>Task ID</th>
                <th>Worker</th>
                <th>File</th>
                <th>Task</th>
                <th>State</th>
                <th>Attempt</th>
                <th>Detail</th>
            </tr>
        </thead>
        <tbody id="jobs"></tbody>
    </table>

    <script>
        function textOrUnavailable(value) {
            if (value === null || value === undefined || value === "") {
                return "Unavailable";
            }
            return String(value);
        }

        function setBadge(container, label, cls) {
            container.replaceChildren();
            const pill = document.createElement("span");
            pill.className = "pill " + cls;
            pill.textContent = label;
            container.appendChild(pill);
        }

        function renderQuorum(quorum) {
            const statusEl = document.getElementById("quorum-status");
            const detailEl = document.getElementById("quorum-detail");
            if (!quorum || !quorum.available) {
                setBadge(statusEl, "Unavailable", "pill-na");
                detailEl.textContent = (quorum && quorum.reason)
                    ? quorum.reason
                    : "Manager does not expose quorum information";
                return;
            }
            const side = (quorum.partition_side || (quorum.has_majority ? "majority" : "minority")).toUpperCase();
            setBadge(statusEl, side, quorum.has_majority === false ? "pill-warn" : "pill-ok");
            const parts = [];
            if (quorum.role) parts.push(`role=${quorum.role}`);
            if (quorum.leader_id) parts.push(`leader=${quorum.leader_id}`);
            if (quorum.term !== null && quorum.term !== undefined) parts.push(`term=${quorum.term}`);
            if (quorum.reachable_managers !== null && quorum.total_managers !== null) {
                parts.push(`managers=${quorum.reachable_managers}/${quorum.total_managers}`);
            }
            if (quorum.quorum_size !== null && quorum.quorum_size !== undefined) {
                parts.push(`quorum=${quorum.quorum_size}`);
            }
            detailEl.textContent = parts.join(" | ") || `source=${quorum.source || "manager"}`;
        }

        function renderPublishCounts(pub) {
            const summaryEl = document.getElementById("publish-summary");
            const detailEl = document.getElementById("publish-detail");
            if (!pub || !pub.available) {
                setBadge(summaryEl, "Unavailable", "pill-na");
                detailEl.textContent = (pub && pub.reason)
                    ? pub.reason
                    : "Publisher counts unavailable";
                return;
            }
            setBadge(
                summaryEl,
                `${textOrUnavailable(pub.distinct_idempotency_keys)} publishes / ${textOrUnavailable(pub.distinct_videos)} videos`,
                "pill-ok"
            );
            const entries = Object.entries(pub.publishes_by_video || {});
            detailEl.textContent = entries.length
                ? entries.map(([video, count]) => `${video}: ${count}`).join(" | ")
                : "No publications recorded yet";
        }

        function renderTasks(tasksBlock) {
            const noteEl = document.getElementById("tasks-note");
            const body = document.getElementById("tasks");
            body.replaceChildren();

            if (!tasksBlock || !tasksBlock.available) {
                noteEl.textContent = "Unavailable: " + ((tasksBlock && tasksBlock.reason) || "No task data available");
                const row = document.createElement("tr");
                const cell = document.createElement("td");
                cell.colSpan = 7;
                cell.className = "muted";
                cell.textContent = "Task data unavailable";
                row.appendChild(cell);
                body.appendChild(row);
                return;
            }

            noteEl.textContent = tasksBlock.reason
                ? `Source: ${tasksBlock.source} (${tasksBlock.reason})`
                : `Source: ${tasksBlock.source || "manager"}`;

            const items = tasksBlock.items || [];
            if (!items.length) {
                const row = document.createElement("tr");
                const cell = document.createElement("td");
                cell.colSpan = 7;
                cell.className = "muted";
                cell.textContent = "No tasks reported yet";
                row.appendChild(cell);
                body.appendChild(row);
                return;
            }

            for (const task of items) {
                const row = document.createElement("tr");
                for (const value of [
                    textOrUnavailable(task.task_id),
                    textOrUnavailable(task.job_id),
                    textOrUnavailable(task.kind),
                    textOrUnavailable(task.state),
                    textOrUnavailable(task.attempt),
                    textOrUnavailable(task.worker_id),
                    task.detail || ""
                ]) {
                    const cell = document.createElement("td");
                    cell.textContent = value;
                    row.appendChild(cell);
                }
                body.appendChild(row);
            }
        }

        async function refresh() {
            try {
                const response = await fetch(
                    "/api/status",
                    {cache: "no-store"}
                );

                if (!response.ok) {
                    throw new Error("Status unavailable");
                }

                const data = await response.json();

                const consistency = data.consistency || {};
                document.getElementById("consistency-badge").textContent =
                    (consistency.label || "Eventually Consistent") + " View";
                const updatedAt = consistency.snapshot_epoch
                    ? new Date(consistency.snapshot_epoch * 1000).toLocaleTimeString()
                    : "";
                document.getElementById("consistency-note").textContent =
                    (consistency.note || "Polled snapshot; may lag behind committed log state.") +
                    (updatedAt ? ` (last snapshot: ${updatedAt})` : "");

                document.getElementById("workers").textContent =
                    data.workers.map(worker =>
                        `${worker.worker_id} | ` +
                        `${worker.address} | ` +
                        `${worker.state || "CONNECTED"} | ` +
                        `${worker.concurrency} processing slots`
                    ).join(" / ");

                document.getElementById("message").textContent = "";

                renderQuorum(data.quorum);
                renderPublishCounts(data.publish_counts);
                renderTasks(data.tasks);

                const body = document.getElementById("jobs");
                body.replaceChildren();

                for (const job of data.jobs.slice().reverse()) {
                    const row = document.createElement("tr");

                    for (const value of [
                        textOrUnavailable(job.job_id),
                        textOrUnavailable(job.task_id),
                        textOrUnavailable(job.worker_id),
                        textOrUnavailable(job.filename),
                        textOrUnavailable(job.task),
                        textOrUnavailable(job.state),
                        textOrUnavailable(job.attempt),
                        job.detail || ""
                    ]) {
                        const cell = document.createElement("td");
                        cell.textContent = value;
                        row.appendChild(cell);
                    }

                    body.appendChild(row);
                }
            } catch (error) {
                document.getElementById("message").textContent =
                    "Status unavailable: connection lost";
            } finally {
                setTimeout(refresh, 1000);
            }
        }

        refresh();
    </script>
</body>
</html>
"""


DEFAULT_STATUS_HOST = "127.0.0.1"


def resolve_status_host(host=None):
    """Resolve bind host: explicit arg > FARM_STATUS_HOST > 127.0.0.1."""
    if host is not None:
        resolved = _optional_text(host)
        if resolved is not None:
            return resolved
    return _optional_text(os.environ.get("FARM_STATUS_HOST")) or DEFAULT_STATUS_HOST


def start_status_server(status, port, host=None):
    bind_host = resolve_status_host(host)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/api/status":
                content = json.dumps(status.snapshot()).encode()
                content_type = "application/json"
            elif self.path == "/":
                content = PAGE.encode()
                content_type = "text/html; charset=utf-8"
            else:
                self.send_error(404)
                return

            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer((bind_host, port), Handler)

    threading.Thread(
        target=server.serve_forever,
        daemon=True,
    ).start()

    return server


def main():
    parser = argparse.ArgumentParser(
        description="MediaForge eventually consistent status dashboard"
    )
    parser.add_argument("--port", type=int, default=8081)
    parser.add_argument(
        "--host",
        default=None,
        help="bind host (default: FARM_STATUS_HOST or 127.0.0.1)",
    )
    parser.add_argument(
        "--workers",
        nargs="+",
        default=["http://localhost:8080"],
    )
    parser.add_argument(
        "--publisher",
        default=os.environ.get("FARM_PUBLISHER_URL", ""),
        help="mock publisher base URL for /counts (e.g. http://localhost:8090)",
    )
    parser.add_argument(
        "--manager-status",
        default=os.environ.get("FARM_MANAGER_STATUS_URL", ""),
        help="manager HTTP status URL for tasks and majority/minority quorum info",
    )

    args = parser.parse_args()
    bind_host = resolve_status_host(args.host)
    server = start_status_server(
        ClusterStatus(
            args.workers,
            publisher_url=args.publisher,
            manager_url=args.manager_status,
        ),
        args.port,
        host=bind_host,
    )

    display_host = "localhost" if bind_host in ("127.0.0.1", "0.0.0.0") else bind_host
    print(f"Dashboard (eventually consistent): http://{display_host}:{args.port}")

    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
