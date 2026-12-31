import contextlib
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from common import config
from scheduler.node import Manager
from scheduler.replicated_log import ReplicatedLog
from tests.test_apply_log import FakeElection


class _MockPublisherState:
    """In-memory stand-in matching publisher/mock_youtube.py idempotency rules."""

    def __init__(self):
        self.lock = threading.Lock()
        self.published = {}
        self.requests = []
        self.down = False

    def handle_post(self, path, payload, headers):
        with self.lock:
            self.requests.append((path, dict(payload), dict(headers)))
            if self.down:
                return 503, {"detail": "publisher temporarily unavailable"}
            key = headers.get("Idempotency-Key") or headers.get("idempotency-key")
            if not key or not key.strip():
                return 400, {"detail": "Idempotency-Key header is required"}
            key = key.strip()
            record = {
                "idempotency_key": key,
                "video_id": payload["video_id"],
                "version": payload["version"],
                "title": payload.get("title", ""),
            }
            previous = self.published.get(key)
            if previous is not None:
                if previous != record:
                    return 409, {"detail": "Idempotency-Key conflict"}
                return 200, {
                    "published": False,
                    "duplicate": True,
                    "publication": previous,
                }
            self.published[key] = record
            return 200, {
                "published": True,
                "duplicate": False,
                "publication": record,
            }

    def counts(self):
        with self.lock:
            items = list(self.published.values())
        by_video = {}
        for item in items:
            vid = item["video_id"]
            by_video[vid] = by_video.get(vid, 0) + 1
        return {
            "distinct_idempotency_keys": len(items),
            "distinct_videos": len(by_video),
            "publishes_by_video": by_video,
            "publications": items,
        }


@contextlib.contextmanager
def _mock_publisher_server():
    state = _MockPublisherState()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length else "{}"
            payload = json.loads(raw)
            code, body = state.handle_post(self.path, payload, self.headers)
            encoded = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self):
            if self.path == "/counts":
                encoded = json.dumps(state.counts()).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)
                return
            self.send_error(404)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    old_url = config.PUBLISHER_URL
    config.PUBLISHER_URL = f"http://127.0.0.1:{port}"
    try:
        yield state, config.PUBLISHER_URL
    finally:
        config.PUBLISHER_URL = old_url
        server.shutdown()
        server.server_close()


def _pipeline_tasks(job_id, video_id, version="v1", title="Demo"):
    return [
        {
            "task_id": f"{job_id}.merge",
            "kind": "merge",
            "depends_on": [],
            "params": {},
        },
        {
            "task_id": f"{job_id}.publish",
            "kind": "publish",
            "depends_on": [f"{job_id}.merge"],
            "params": {
                "video_id": video_id,
                "version": version,
                "title": title,
            },
        },
    ]


def test_committed_publish_task_publishes_via_config_url():
    with _mock_publisher_server() as (state, _url):
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(FakeElection(), log)

        assert manager.publisher is not None
        assert manager._replicate("J-1", "demo.mp4", "transcode")
        assert manager.record_split("J-1", _pipeline_tasks("J-1", "vid-1", "v1"))

        # Non-publish task completes first -> must not trigger publishing.
        assert manager.record_task_done("J-1", "J-1.merge", 1)
        assert len(state.requests) == 0

        # Committed publish task triggers publishing once.
        assert manager.record_task_done("J-1", "J-1.publish", 1)
        assert len(state.requests) == 1
        assert state.requests[0][2]["Idempotency-Key"] == "publish:vid-1:v1"
        assert state.counts()["distinct_idempotency_keys"] == 1
        assert state.counts()["publishes_by_video"] == {"vid-1": 1}

    print("PASS committed publish task publishes once via FARM_PUBLISHER_URL")


def test_failed_publish_task_and_non_publish_tasks_do_not_publish():
    with _mock_publisher_server() as (state, _url):
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(FakeElection(), log)

        assert manager._replicate("J-2", "clip.mp4", "transcode")
        assert manager.record_split(
            "J-2",
            [
                {"task_id": "J-2.transcode", "kind": "transcode", "depends_on": []},
                {
                    "task_id": "J-2.publish",
                    "kind": "publish",
                    "depends_on": ["J-2.transcode"],
                    "params": {"video_id": "vid-2", "version": "v1"},
                },
            ],
        )

        # Non-publish task DONE does not publish.
        assert manager.record_task_done("J-2", "J-2.transcode", 1)
        assert len(state.requests) == 0

        # Failed publish task does not publish.
        assert manager.record_task_failed(
            "J-2", "J-2.publish", 1, reason="upload failed"
        )
        assert len(state.requests) == 0
        assert state.counts()["distinct_idempotency_keys"] == 0

    print("PASS failed and non-publish tasks do not publish")


def test_follower_does_not_publish_on_log_replay():
    with _mock_publisher_server() as (state, _url):
        log = ReplicatedLog("m1", total_nodes=1)
        follower = Manager(FakeElection(state="FOLLOWER"), log)

        log.append(
            1,
            {
                "op": "ENQUEUE_JOB",
                "job_id": "J-3",
                "filename": "f.mp4",
                "task_type": "transcode",
            },
        )
        log.append(
            1,
            {
                "op": "SPLIT_JOB",
                "job_id": "J-3",
                "tasks": _pipeline_tasks("J-3", "vid-3", "v1"),
            },
        )
        log.append(
            1,
            {"op": "TASK_DONE", "job_id": "J-3", "task_id": "J-3.merge", "attempt": 1},
        )
        log.append(
            1,
            {
                "op": "TASK_DONE",
                "job_id": "J-3",
                "task_id": "J-3.publish",
                "attempt": 1,
            },
        )

        follower.apply_committed()

        assert follower.store.task_state("J-3.publish") == "DONE"
        assert len(state.requests) == 0
        assert follower.retry_publish("J-3.publish") is None
        assert len(state.requests) == 0

    print("PASS followers do not send publish requests")


def test_repeated_completion_and_leader_failover_do_not_duplicate_publish():
    with _mock_publisher_server() as (state, _url):
        log = ReplicatedLog("m1", total_nodes=1)
        leader1 = Manager(FakeElection(), log)

        assert leader1._replicate("J-4", "failover.mp4", "transcode")
        assert leader1.record_split(
            "J-4", _pipeline_tasks("J-4", "vid-failover", "v2", title="v2 cut")
        )
        assert leader1.record_task_done("J-4", "J-4.merge", 1)
        assert leader1.record_task_done("J-4", "J-4.publish", 1)

        # Duplicate TASK_DONE entry and explicit retry must not double-count.
        log.append(
            1,
            {
                "op": "TASK_DONE",
                "job_id": "J-4",
                "task_id": "J-4.publish",
                "attempt": 1,
            },
        )
        leader1.apply_committed()
        retry_resp = leader1.retry_publish("J-4.publish")
        assert retry_resp is not None and retry_resp["duplicate"] is True

        # Leader failover: new leader replays the committed log.
        leader2 = Manager(FakeElection(), log)
        leader2.apply_committed()

        keys_sent = [req[2]["Idempotency-Key"] for req in state.requests]
        assert all(k == "publish:vid-failover:v2" for k in keys_sent)
        assert len(keys_sent) >= 2
        assert state.counts()["distinct_idempotency_keys"] == 1
        assert state.counts()["publishes_by_video"] == {"vid-failover": 1}

    print("PASS repeated completion and leader failover reuse idempotency key without duplicates")


def test_publisher_downtime_does_not_crash_and_retry_succeeds():
    with _mock_publisher_server() as (state, _url):
        state.down = True
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(FakeElection(), log)

        assert manager._replicate("J-5", "down.mp4", "transcode")
        assert manager.record_split("J-5", _pipeline_tasks("J-5", "vid-5", "v1"))
        assert manager.record_task_done("J-5", "J-5.merge", 1)

        # Publisher is down: applying TASK_DONE must not crash log replay.
        assert manager.record_task_done("J-5", "J-5.publish", 1)
        assert manager.store.task_state("J-5.publish") == "DONE"
        assert "J-5.publish" in manager._failed_publishes

        # Subsequent log entries continue to apply normally.
        assert manager._replicate("J-6", "after.mp4", "transcode")
        assert manager.store.state("J-6") == "QUEUED"

        # Publisher recovers -> retry_publish succeeds with the same idempotency key.
        state.down = False
        resp = manager.retry_publish("J-5.publish")
        assert resp is not None and resp["published"] is True
        assert "J-5.publish" not in manager._failed_publishes
        assert state.counts()["distinct_idempotency_keys"] == 1
        assert state.counts()["publishes_by_video"] == {"vid-5": 1}

    print("PASS publisher downtime does not crash manager and retry succeeds after recovery")


def test_disabled_publisher_preserves_normal_behavior():
    old_url = config.PUBLISHER_URL
    config.PUBLISHER_URL = ""
    try:
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(FakeElection(), log)
        assert manager.publisher is None

        assert manager._replicate("J-7", "nopub.mp4", "transcode")
        assert manager.record_split("J-7", _pipeline_tasks("J-7", "vid-7", "v1"))
        assert manager.record_task_done("J-7", "J-7.merge", 1)
        assert manager.record_task_done("J-7", "J-7.publish", 1)
        assert manager.store.task_state("J-7.publish") == "DONE"
    finally:
        config.PUBLISHER_URL = old_url

    print("PASS disabled publisher (empty FARM_PUBLISHER_URL) preserves normal behavior")


def test_failed_publish_retries_automatically_after_job_removed_from_store():
    import time

    with _mock_publisher_server() as (state, _url):
        state.down = True
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(FakeElection(), log)

        assert manager._replicate("J-8", "removed.mp4", "transcode")
        assert manager.record_split(
            "J-8", _pipeline_tasks("J-8", "vid-8", "v1", title="After Removal")
        )
        assert manager.record_task_done("J-8", "J-8.merge", 1)
        assert manager.record_task_done("J-8", "J-8.publish", 1)
        assert "J-8.publish" in manager._failed_publishes

        # Remove the job and its tasks from JobStore via JOB_DONE.
        log.append(1, {"op": "JOB_DONE", "job_id": "J-8"})
        manager.apply_committed()
        assert manager.store.task("J-8.publish") is None

        manager.start_publish_retries(interval=0.05)
        try:
            # Bring publisher back up; leader retry loop recovers automatically.
            state.down = False
            deadline = time.monotonic() + 3.0
            while "J-8.publish" in manager._failed_publishes and time.monotonic() < deadline:
                time.sleep(0.05)
        finally:
            manager.stop_publish_retries()

        assert "J-8.publish" not in manager._failed_publishes
        assert state.counts()["distinct_idempotency_keys"] == 1
        assert state.counts()["publishes_by_video"] == {"vid-8": 1}
        keys = [req[2]["Idempotency-Key"] for req in state.requests]
        assert all(k == "publish:vid-8:v1" for k in keys)

    print("PASS failed publish retries automatically even after JOB_DONE removes job")


def test_publish_retries_stop_when_manager_loses_leadership():
    import time

    with _mock_publisher_server() as (state, _url):
        state.down = True
        election = FakeElection(state="LEADER")
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(election, log)

        assert manager._replicate("J-9", "stepdown.mp4", "transcode")
        assert manager.record_split("J-9", _pipeline_tasks("J-9", "vid-9", "v1"))
        assert manager.record_task_done("J-9", "J-9.merge", 1)
        assert manager.record_task_done("J-9", "J-9.publish", 1)
        assert "J-9.publish" in manager._failed_publishes

        reqs_before_stepdown = len(state.requests)

        # Manager loses leadership; retries must stop even after publisher recovers.
        election.state = "FOLLOWER"
        state.down = False
        manager.start_publish_retries(interval=0.03)
        try:
            time.sleep(0.15)
            assert manager.retry_pending_publishes() == 0
            assert manager.retry_publish("J-9.publish") is None
            assert len(state.requests) == reqs_before_stepdown
            assert "J-9.publish" in manager._failed_publishes
        finally:
            manager.stop_publish_retries()

        # Once leadership resumes, retry succeeds cleanly without duplicates.
        election.state = "LEADER"
        assert manager.retry_pending_publishes() == 1
        assert "J-9.publish" not in manager._failed_publishes
        assert state.counts()["distinct_idempotency_keys"] == 1
        assert state.counts()["publishes_by_video"] == {"vid-9": 1}

    print("PASS publish retries stop when manager is no longer leader")


if __name__ == "__main__":
    test_committed_publish_task_publishes_via_config_url()
    test_failed_publish_task_and_non_publish_tasks_do_not_publish()
    test_follower_does_not_publish_on_log_replay()
    test_repeated_completion_and_leader_failover_do_not_duplicate_publish()
    test_publisher_downtime_does_not_crash_and_retry_succeeds()
    test_disabled_publisher_preserves_normal_behavior()
    test_failed_publish_retries_automatically_after_job_removed_from_store()
    test_publish_retries_stop_when_manager_loses_leadership()
    print("PASS all manager publisher tests")
