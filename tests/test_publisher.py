import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from publisher.client import (
    PublisherClient,
    PublisherError,
    TaskPublisher,
    make_idempotency_key,
)
from scheduler.state_store import DONE, JobStore, READY, WAITING


def _start_stdlib_mock_server():
    """Minimal loopback HTTP server implementing publisher/mock_youtube.py's API."""
    published = {}
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, payload):
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/health":
                self._send(200, {"status": "ok"})
                return
            if self.path == "/counts":
                with lock:
                    items = list(published.values())
                by_video = {}
                for item in items:
                    vid = item["video_id"]
                    by_video[vid] = by_video.get(vid, 0) + 1
                self._send(200, {
                    "distinct_idempotency_keys": len(items),
                    "distinct_videos": len(by_video),
                    "publishes_by_video": by_video,
                    "publications": items,
                })
                return
            self._send(404, {"detail": "not found"})

        def do_POST(self):
            if self.path != "/publish":
                self._send(404, {"detail": "not found"})
                return
            key = (self.headers.get("Idempotency-Key") or "").strip()
            if not key:
                self._send(400, {"detail": "Idempotency-Key header is required"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            record = {
                "idempotency_key": key,
                "video_id": body["video_id"],
                "version": body["version"],
                "title": body.get("title", ""),
            }
            with lock:
                prev = published.get(key)
                if prev is not None:
                    if prev != record:
                        self._send(
                            409,
                            {"detail": "Idempotency-Key was already used with a different payload"},
                        )
                        return
                    self._send(200, {"published": False, "duplicate": True, "publication": prev})
                    return
                published[key] = record
                self._send(200, {"published": True, "duplicate": False, "publication": record})

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}"


def _pipeline(job_id="J-1", video_id="sample.mp4", version="v1"):
    return {
        "op": "SPLIT_JOB",
        "job_id": job_id,
        "tasks": [
            {"task_id": f"{job_id}.seg1", "kind": "transcode", "depends_on": []},
            {"task_id": f"{job_id}.seg2", "kind": "transcode", "depends_on": []},
            {
                "task_id": f"{job_id}.merge",
                "kind": "merge",
                "depends_on": [f"{job_id}.seg1", f"{job_id}.seg2"],
            },
            {
                "task_id": f"{job_id}.publish",
                "kind": "publish",
                "depends_on": [f"{job_id}.merge"],
                "params": {
                    "video_id": video_id,
                    "version": version,
                    "title": f"{video_id} ({version})",
                },
            },
        ],
    }


def test_idempotency_key_format():
    assert make_idempotency_key("video-42", "v1") == "publish:video-42:v1"
    assert make_idempotency_key(" sample.mp4 ", " v2 ") == "publish:sample.mp4:v2"
    for bad in (("", "v1"), ("v", ""), ("   ", "v1")):
        try:
            make_idempotency_key(*bad)
            raise AssertionError("expected ValueError")
        except ValueError:
            pass
    print("PASS idempotency key format is publish:<video>:<version>")


def test_http_client_retry_counts_once_and_conflict_raises():
    server, url = _start_stdlib_mock_server()
    try:
        client = PublisherClient(base_url=url)
        assert client.health() == {"status": "ok"}

        first = client.publish("sample.mp4", "v1", title="Demo")
        assert first["published"] is True
        assert first["duplicate"] is False
        assert first["publication"]["idempotency_key"] == "publish:sample.mp4:v1"

        # Retrying the same publish returns duplicate=True and still counts once.
        retry = client.publish("sample.mp4", "v1", title="Demo")
        assert retry["published"] is False
        assert retry["duplicate"] is True

        counts = client.counts()
        assert counts["distinct_idempotency_keys"] == 1
        assert counts["distinct_videos"] == 1
        assert counts["publishes_by_video"] == {"sample.mp4": 1}

        # Different version gets a distinct idempotency key.
        v2 = client.publish("sample.mp4", "v2", title="Demo v2")
        assert v2["published"] is True
        assert v2["publication"]["idempotency_key"] == "publish:sample.mp4:v2"
        assert client.counts()["publishes_by_video"] == {"sample.mp4": 2}

        # Conflicting payload with the same (video, version) raises 409.
        try:
            client.publish("sample.mp4", "v1", title="Different Title")
            raise AssertionError("expected PublisherError 409")
        except PublisherError as exc:
            assert exc.status_code == 409
    finally:
        server.shutdown()
        server.server_close()
    print("PASS HTTP client retries count once and payload mismatch raises 409")


def test_pipeline_triggers_publish_only_after_merge_and_retries_count_once():
    server, url = _start_stdlib_mock_server()
    try:
        client = PublisherClient(base_url=url)
        publisher = TaskPublisher(client=client)
        store = JobStore(on_task_done=publisher.on_task_done)

        store.create("J-1", "sample.mp4", "transcode")
        store.apply_split(_pipeline("J-1", video_id="sample.mp4", version="v1"))

        # Segments and merge completing must NOT publish yet.
        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.seg1", "attempt": 1}) is True
        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.seg2", "attempt": 1}) is True
        assert store.task_state("J-1.publish") == WAITING
        assert client.counts()["distinct_idempotency_keys"] == 0

        # Cannot force publish while merge is not done.
        try:
            publisher.publish_task(store, "J-1.publish")
            raise AssertionError("expected ValueError while publish task is WAITING")
        except ValueError:
            pass

        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.merge", "attempt": 1}) is True
        assert store.task_state("J-1.publish") == READY
        assert client.counts()["distinct_idempotency_keys"] == 0

        # Simulate attempt 1 executing publish_task, then crashing before TASK_DONE.
        first_call = publisher.publish_task(store, "J-1.publish")
        assert first_call["published"] is True
        assert client.counts()["distinct_idempotency_keys"] == 1

        # Publish task is requeued as attempt 2; stale attempt 1 TASK_DONE is rejected.
        assert store.apply_requeue({"op": "REQUEUE_JOB", "job_id": "J-1", "task_id": "J-1.publish", "attempt": 2}) is True
        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.publish", "attempt": 1}) is False

        # Attempt 2 retries publish_task and commits TASK_DONE -> still counts once!
        retry_call = publisher.publish_task(store, "J-1.publish")
        assert retry_call["published"] is False
        assert retry_call["duplicate"] is True

        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.publish", "attempt": 2}) is True
        assert store.task_state("J-1.publish") == DONE
        assert publisher.last_result("J-1.publish")["duplicate"] is True

        counts = client.counts()
        assert counts["distinct_idempotency_keys"] == 1
        assert counts["publishes_by_video"] == {"sample.mp4": 1}
    finally:
        server.shutdown()
        server.server_close()
    print("PASS pipeline publishes only after merge and retries count once")


def test_follower_does_not_fire_external_publish():
    calls = []

    def fake_transport(method, path, payload, headers):
        calls.append((method, path, payload, headers))
        return 200, {"published": True, "duplicate": False, "publication": payload}

    client = PublisherClient(transport=fake_transport)
    follower_pub = TaskPublisher(client=client, is_leader=lambda: False)
    store = JobStore(on_task_done=follower_pub.on_task_done)
    store.apply_split(_pipeline("J-2", video_id="clip.mp4", version="v3"))
    for tid in ("J-2.seg1", "J-2.seg2", "J-2.merge", "J-2.publish"):
        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-2", "task_id": tid, "attempt": 1}) is True

    assert calls == []
    print("PASS follower replay does not trigger external publish")


def test_direct_mock_youtube_app_when_fastapi_installed():
    if importlib.util.find_spec("fastapi") is None:
        print("SKIP direct FastAPI mock_youtube test (fastapi not installed in host Python)")
        return

    from fastapi import HTTPException
    from publisher import mock_youtube

    mock_youtube._published.clear()

    def direct_transport(method, path, payload, headers):
        if method == "GET" and path == "/health":
            return 200, mock_youtube.health()
        if method == "GET" and path == "/counts":
            return 200, mock_youtube.counts()
        if method == "POST" and path == "/publish":
            try:
                req = mock_youtube.PublishRequest(**payload)
                return 200, mock_youtube.publish(req, idempotency_key=headers.get("Idempotency-Key"))
            except HTTPException as exc:
                return exc.status_code, {"detail": exc.detail}
        return 404, {"detail": "not found"}

    client = PublisherClient(transport=direct_transport)
    pub = TaskPublisher(client=client)
    store = JobStore(on_task_done=pub.on_task_done)
    store.apply_split(_pipeline("J-9", video_id="yt.mp4", version="v1"))
    for tid in ("J-9.seg1", "J-9.seg2", "J-9.merge", "J-9.publish"):
        assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-9", "task_id": tid, "attempt": 1}) is True

    # Retry directly against the real mock_youtube app: still counts once!
    second = client.publish("yt.mp4", "v1", title="yt.mp4 (v1)")
    assert second["duplicate"] is True
    assert mock_youtube.counts()["distinct_idempotency_keys"] == 1
    assert mock_youtube.counts()["publishes_by_video"] == {"yt.mp4": 1}
    print("PASS direct integration against publisher/mock_youtube.py")


if __name__ == "__main__":
    test_idempotency_key_format()
    test_http_client_retry_counts_once_and_conflict_raises()
    test_pipeline_triggers_publish_only_after_merge_and_retries_count_once()
    test_follower_does_not_fire_external_publish()
    test_direct_mock_youtube_app_when_fastapi_installed()
    print("PASS all publisher tests")
