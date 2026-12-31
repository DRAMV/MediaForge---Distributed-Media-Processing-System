import json
import os
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

from dashboard import status_page


def _start_json_server(routes):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path in routes:
                code, payload = routes[self.path]
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            self.send_error(404)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{port}"


def test_resolve_status_host_default_env_and_explicit():
    old = os.environ.get("FARM_STATUS_HOST")
    try:
        os.environ.pop("FARM_STATUS_HOST", None)
        assert status_page.resolve_status_host() == "127.0.0.1"
        os.environ["FARM_STATUS_HOST"] = "0.0.0.0"
        assert status_page.resolve_status_host() == "0.0.0.0"
        assert status_page.resolve_status_host("127.0.0.1") == "127.0.0.1"
        os.environ["FARM_STATUS_HOST"] = "   "
        assert status_page.resolve_status_host() == "127.0.0.1"
    finally:
        if old is None:
            os.environ.pop("FARM_STATUS_HOST", None)
        else:
            os.environ["FARM_STATUS_HOST"] = old
    print("PASS resolve_status_host defaults to 127.0.0.1 and honors FARM_STATUS_HOST")


def test_worker_status_tracks_attempt_task_and_unavailable_blocks():
    ws = status_page.WorkerStatus("worker-1", 50052, 4)
    job = SimpleNamespace(
        job_id="J-1",
        filename="sample.mp4",
        task_type="transcode",
        attempt=2,
    )
    ws.update(job, "RUNNING", detail="working")
    snap = ws.snapshot()
    assert snap["consistency"]["model"] == "eventually_consistent"
    assert len(snap["jobs"]) == 1
    assert snap["jobs"][0]["attempt"] == 2
    assert snap["jobs"][0]["task_id"] is None
    assert snap["tasks"]["available"] is False
    assert snap["publish_counts"]["available"] is False
    assert snap["quorum"]["available"] is False

    # Task-level update makes worker tasks block available
    ws.update(job, "DONE", detail="ok", task_id="J-1.seg1", attempt=2)
    snap2 = ws.snapshot()
    assert snap2["tasks"]["available"] is True
    assert snap2["tasks"]["items"][0]["task_id"] == "J-1.seg1"
    assert snap2["tasks"]["items"][0]["attempt"] == 2
    print("PASS WorkerStatus tracks attempts, tasks, and unavailable metadata")


def test_normalize_quorum_majority_minority_and_unavailable():
    maj = status_page._normalize_quorum(
        {
            "quorum": {
                "reachable_managers": 3,
                "total_managers": 5,
                "role": "LEADER",
                "leader_id": "manager-1",
                "term": 4,
            }
        },
        "http://manager-1/api/status",
    )
    assert maj["available"] is True
    assert maj["has_majority"] is True
    assert maj["partition_side"] == "majority"
    assert maj["quorum_size"] == 3
    assert maj["term"] == 4

    mino = status_page._normalize_quorum(
        {"quorum": {"reachable_managers": 2, "total_managers": 5, "role": "FOLLOWER"}},
        "http://manager-4/api/status",
    )
    assert mino["available"] is True
    assert mino["has_majority"] is False
    assert mino["partition_side"] == "minority"

    unavail = status_page._normalize_quorum({"workers": []}, "http://manager-1/api/status")
    assert unavail["available"] is False
    print("PASS _normalize_quorum handles majority, minority, and missing data")


def test_cluster_status_polls_worker_publisher_and_manager():
    worker_srv, worker_url = _start_json_server({
        "/api/status": (
            200,
            {
                "workers": [{"worker_id": "w1", "address": "w1:50052", "concurrency": 2}],
                "jobs": [
                    {
                        "job_id": "J-9",
                        "task_id": None,
                        "worker_id": "w1",
                        "filename": "clip.mp4",
                        "task": "transcode",
                        "state": "RUNNING",
                        "attempt": 2,
                        "detail": "",
                        "updated": 100.0,
                    }
                ],
            },
        )
    })
    pub_srv, pub_url = _start_json_server({
        "/counts": (
            200,
            {
                "distinct_idempotency_keys": 1,
                "distinct_videos": 1,
                "publishes_by_video": {"clip.mp4": 1},
                "publications": [{"idempotency_key": "publish:clip.mp4:v1"}],
            },
        )
    })
    mgr_srv, mgr_url = _start_json_server({
        "/api/status": (
            200,
            {
                "tasks": [
                    {
                        "task_id": "J-9.publish",
                        "job_id": "J-9",
                        "kind": "publish",
                        "state": "READY",
                        "attempt": 2,
                        "worker_id": "w1",
                        "depends_on": ["J-9.merge"],
                    }
                ],
                "quorum": {
                    "partition_side": "majority",
                    "has_majority": True,
                    "reachable_managers": 4,
                    "total_managers": 5,
                    "role": "LEADER",
                    "leader_id": "manager-2",
                    "term": 3,
                },
            },
        )
    })

    try:
        cluster = status_page.ClusterStatus(
            [worker_url],
            publisher_url=pub_url,
            manager_url=mgr_url,
            timeout=2.0,
        )
        snap = cluster.snapshot()
        assert snap["workers"][0]["state"] == "REACHABLE"
        assert snap["publish_counts"]["available"] is True
        assert snap["publish_counts"]["publishes_by_video"] == {"clip.mp4": 1}
        assert snap["tasks"]["available"] is True
        assert snap["tasks"]["items"][0]["task_id"] == "J-9.publish"
        assert snap["tasks"]["items"][0]["attempt"] == 2
        assert snap["quorum"]["available"] is True
        assert snap["quorum"]["partition_side"] == "majority"
    finally:
        for srv in (worker_srv, pub_srv, mgr_srv):
            srv.shutdown()
            srv.server_close()
    print("PASS ClusterStatus aggregates worker, publisher, and manager status")


def test_cluster_status_unavailable_fallbacks_and_http_server():
    cluster = status_page.ClusterStatus(
        ["http://127.0.0.1:1"],
        publisher_url="",
        manager_url="",
        timeout=0.2,
    )
    snap = cluster.snapshot()
    assert snap["workers"][0]["state"] == "UNREACHABLE"
    assert snap["tasks"]["available"] is False
    assert snap["quorum"]["available"] is False
    assert snap["publish_counts"]["available"] is False

    # Serve via start_status_server on an ephemeral loopback port
    ws = status_page.WorkerStatus("w-local", 50052, 2)
    server = status_page.start_status_server(ws, 0, host="127.0.0.1")
    port = server.server_address[1]
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/status", timeout=2.0) as resp:
            assert resp.status == 200
            data = json.loads(resp.read().decode("utf-8"))
            assert data["consistency"]["label"] == "Eventually Consistent"
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2.0) as resp:
            assert resp.status == 200
            html = resp.read().decode("utf-8")
            assert "Eventually Consistent View" in html
            assert "Cluster Quorum" in html
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/unknown", timeout=2.0)
            raise AssertionError("expected 404")
        except urllib.error.HTTPError as exc:
            assert exc.code == 404
    finally:
        server.shutdown()
        server.server_close()
    print("PASS unavailable fallbacks and HTTP status server endpoints work")


if __name__ == "__main__":
    test_resolve_status_host_default_env_and_explicit()
    test_worker_status_tracks_attempt_task_and_unavailable_blocks()
    test_normalize_quorum_majority_minority_and_unavailable()
    test_cluster_status_polls_worker_publisher_and_manager()
    test_cluster_status_unavailable_fallbacks_and_http_server()
    print("PASS all status_page tests")
