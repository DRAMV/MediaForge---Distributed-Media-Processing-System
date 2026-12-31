"""Client and task-completion integration for MediaForge's mock publisher.

Uses `publish:<video>:<version>` as the stable idempotency key so retries,
requeues, and leader failover replay never double-count a publication.
"""

import json
import os
import threading
import urllib.error
import urllib.request

from scheduler.state_store import DONE, FAILED, SUPERSEDED, WAITING

DEFAULT_PUBLISHER_URL = "http://publisher:8090"


class PublisherError(RuntimeError):
    """Raised when the mock publisher rejects or fails a request."""

    def __init__(self, message, status_code=None, detail=""):
        super().__init__(message)
        self.status_code = status_code
        self.detail = detail


def make_idempotency_key(video_id, version):
    """Build the stable M4 idempotency key: publish:<video>:<version>."""
    if not isinstance(video_id, str) or not video_id.strip():
        raise ValueError("video_id must be a non-empty string")
    if not isinstance(version, str) or not version.strip():
        raise ValueError("version must be a non-empty string")
    return f"publish:{video_id.strip()}:{version.strip()}"


def extract_publish_metadata(task, job=None):
    """Extract (video_id, version, title) from a task snapshot and optional job."""
    params = task.get("params") or {}
    job = job or {}

    video_id = (
        params.get("video_id")
        or params.get("video")
        or job.get("filename")
        or task.get("job_id")
    )
    version = params.get("version") or "v1"
    title = params.get("title") or job.get("filename") or video_id

    return str(video_id).strip(), str(version).strip(), str(title)


class PublisherClient:
    """HTTP client for publisher/mock_youtube.py using stdlib urllib."""

    def __init__(self, base_url=None, timeout=5.0, transport=None):
        raw_url = (
            os.environ.get("FARM_PUBLISHER_URL", DEFAULT_PUBLISHER_URL)
            if base_url is None
            else base_url
        )
        self.base_url = raw_url.rstrip("/")
        self.timeout = timeout
        self._transport = transport

    def _request(self, method, path, payload=None, headers=None):
        req_headers = dict(headers or {})
        if self._transport is not None:
            status, body = self._transport(method, path, payload, req_headers)
            if status >= 400:
                detail = body.get("detail", "") if isinstance(body, dict) else str(body)
                raise PublisherError(
                    f"publisher {method} {path} failed ({status}): {detail}",
                    status_code=status,
                    detail=detail,
                )
            return body

        url = f"{self.base_url}{path}"
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/json")

        request = urllib.request.Request(
            url, data=data, headers=req_headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            detail = raw
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict) and "detail" in parsed:
                    detail = str(parsed["detail"])
            except json.JSONDecodeError:
                pass
            raise PublisherError(
                f"publisher {method} {path} failed ({exc.code}): {detail}",
                status_code=exc.code,
                detail=detail,
            ) from exc
        except urllib.error.URLError as exc:
            raise PublisherError(
                f"publisher {method} {path} unreachable: {exc.reason}"
            ) from exc

    def health(self):
        return self._request("GET", "/health")

    def publish(self, video_id, version, title=""):
        """Publish a video using the stable publish:<video>:<version> key."""
        key = make_idempotency_key(video_id, version)
        payload = {
            "video_id": video_id.strip(),
            "version": version.strip(),
            "title": title,
        }
        return self._request(
            "POST",
            "/publish",
            payload=payload,
            headers={"Idempotency-Key": key},
        )

    def counts(self):
        return self._request("GET", "/counts")


class TaskPublisher:
    """Connects completed pipeline tasks to the idempotent mock publisher.

    Attach to JobStore via:
        store = JobStore(on_task_done=task_publisher.on_task_done)
    or:
        store.set_on_task_done(task_publisher.on_task_done)

    By default, triggers when a task with kind == "publish" commits as DONE
    (meaning all dependencies, including merge, have already completed).
    Because the idempotency key is `publish:<video>:<version>`, retrying the
    same publish task or replaying a committed completion still counts once.
    """

    def __init__(self, client=None, trigger_kind="publish", is_leader=None):
        self.client = client if client is not None else PublisherClient()
        self.trigger_kind = trigger_kind
        self._is_leader = is_leader
        self._lock = threading.Lock()
        self._results = {}

    def on_task_done(self, task, job=None):
        """JobStore callback invoked after a non-stale task reaches DONE."""
        if not isinstance(task, dict):
            return None
        if task.get("state") != DONE:
            return None
        if task.get("kind") != self.trigger_kind:
            return None
        if self._is_leader is not None and not self._is_leader():
            return None

        video_id, version, title = extract_publish_metadata(task, job=job)
        response = self.client.publish(video_id, version, title=title)
        with self._lock:
            self._results[task["task_id"]] = response
        return response

    def publish_task(self, store, task_id, video_id=None, version=None, title=None):
        """Explicitly execute a publish for a store task whose deps are DONE."""
        task = store.task(task_id)
        if task is None:
            raise ValueError(f"unknown task_id: {task_id}")
        if task["kind"] != self.trigger_kind:
            raise ValueError(
                f"task {task_id} has kind {task['kind']!r}, expected {self.trigger_kind!r}"
            )
        if task["state"] in (WAITING, FAILED, SUPERSEDED):
            raise ValueError(
                f"task {task_id} cannot publish in state {task['state']}"
            )

        extracted_video, extracted_version, extracted_title = extract_publish_metadata(task)
        response = self.client.publish(
            video_id or extracted_video,
            version or extracted_version,
            title=extracted_title if title is None else title,
        )
        with self._lock:
            self._results[task_id] = response
        return response

    def last_result(self, task_id):
        with self._lock:
            result = self._results.get(task_id)
            return dict(result) if result is not None else None
