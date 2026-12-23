import threading
import time
from dataclasses import dataclass, replace

from common import config

IN_PROGRESS = "IN_PROGRESS"
DONE = "DONE"


def _is_valid_attempt(attempt):
    return (
        isinstance(attempt, int)
        and not isinstance(attempt, bool)
        and attempt >= 1
    )


def _validate_attempt(attempt):
    if not _is_valid_attempt(attempt):
        raise ValueError("attempt must be an integer >= 1")


@dataclass
class Entry:
    status: str = IN_PROGRESS
    worker_id: str = ""
    detail: str = ""
    size: int = 0
    completed_at: float | None = None
    job_id: str = ""
    attempt: int = 1


class Dedup:
    """Attempt-aware deduplication table for job claims.

    Follows M3's attempt convention:
      - first execution is attempt 1
      - first retry (requeue) is attempt 2
      - max_attempts=3 means three executions total (attempts 1, 2, 3)

    Claims stay IN_PROGRESS across retries via rearm(key, job_id, attempt) and
    are only released on terminal failure via fail() / fail_job().
    """

    def __init__(self, enabled=None, key_lookup=None, max_attempts=None):
        self._entries = {}
        self._job_to_key = {}
        self._key_lookup = key_lookup
        self._lock = threading.Lock()
        self.enabled = config.ENABLE_DEDUP if enabled is None else enabled
        limit = config.MAX_ATTEMPTS if max_attempts is None else max_attempts
        if not _is_valid_attempt(limit):
            raise ValueError("max_attempts must be an integer >= 1")
        self.max_attempts = limit

    def key_for_job(self, job_id):
        """Resolve a job_id to its dedup key using local state or PR #86's lookup."""
        if not job_id:
            return None
        with self._lock:
            key = self._job_to_key.get(job_id)
        if key is not None:
            return key
        if self._key_lookup is not None:
            return self._key_lookup(job_id)
        return None

    def bind_job(self, key, job_id):
        """Attach job_id to an existing IN_PROGRESS claim if not bound to another job."""
        if not self.enabled or not key or not job_id:
            return False
        with self._lock:
            entry = self._entries.get(key)
            if entry is None or entry.status != IN_PROGRESS:
                return False
            if entry.job_id and entry.job_id != job_id:
                return False
            entry.job_id = job_id
            self._job_to_key[job_id] = key
            return True

    def sync_unfinished_claims(self, claims, attempt_lookup=None):
        """Restore IN_PROGRESS claims from Manager.unfinished_claims() (PR #86).

        `claims` is an iterable of (job_id, dedup_key) pairs.
        """
        if not self.enabled:
            return
        for job_id, key in claims:
            if not job_id or not key:
                continue
            attempt = attempt_lookup(job_id) if attempt_lookup is not None else 1
            if not _is_valid_attempt(attempt):
                attempt = 1
            attempt = min(attempt, self.max_attempts)
            with self._lock:
                existing = self._entries.get(key)
                if existing is None:
                    self._entries[key] = Entry(
                        status=IN_PROGRESS,
                        job_id=job_id,
                        attempt=attempt,
                    )
                    self._job_to_key[job_id] = key
                elif existing.status == IN_PROGRESS:
                    if not existing.job_id:
                        existing.job_id = job_id
                    if existing.job_id == job_id:
                        existing.attempt = max(existing.attempt, attempt)
                        self._job_to_key[job_id] = key

    def claim(self, key, job_id="", attempt=1):
        _validate_attempt(attempt)
        if not self.enabled:
            return (True, None)

        with self._lock:
            existing = self._entries.get(key)
            if existing is not None:
                return (False, replace(existing))

            self._entries[key] = Entry(
                status=IN_PROGRESS,
                job_id=job_id,
                attempt=attempt,
            )
            if job_id:
                self._job_to_key[job_id] = key
            return (True, None)

    def rearm(self, key, job_id, attempt):
        """Keep the claim IN_PROGRESS across retries and advance its attempt.

        Call only after REQUEUE_JOB has committed. Preserves job_id across
        retries, rejects attempts beyond max_attempts or older than the current
        attempt, and never deletes the claim.
        """
        _validate_attempt(attempt)
        if not self.enabled or not job_id:
            return False
        if attempt > self.max_attempts:
            return False

        resolved_key = key if key is not None else self.key_for_job(job_id)
        if not resolved_key:
            return False

        with self._lock:
            entry = self._entries.get(resolved_key)
            if entry is None:
                # Failover recovery: rebuild IN_PROGRESS claim from committed
                # ENQUEUE_JOB / REQUEUE_JOB metadata.
                self._entries[resolved_key] = Entry(
                    status=IN_PROGRESS,
                    job_id=job_id,
                    attempt=attempt,
                )
                self._job_to_key[job_id] = resolved_key
                return True

            if entry.status == DONE:
                return False
            if entry.job_id and entry.job_id != job_id:
                return False
            if attempt < entry.attempt:
                return False

            entry.status = IN_PROGRESS
            entry.job_id = job_id
            entry.attempt = attempt
            self._job_to_key[job_id] = resolved_key
            return True

    def rearm_job(self, job_id, attempt):
        """Resolve key from job_id and rearm the claim for the next attempt."""
        key = self.key_for_job(job_id)
        return self.rearm(key, job_id, attempt)

    def complete(self, key, worker_id, detail, size, job_id=None, attempt=None):
        """Mark a claim DONE only if job_id and attempt match the active claim."""
        if not self.enabled:
            return False
        if attempt is not None and not _is_valid_attempt(attempt):
            return False

        resolved_key = key if key is not None else self.key_for_job(job_id)
        if not resolved_key:
            return False

        with self._lock:
            entry = self._entries.get(resolved_key)
            if entry is None or entry.status == DONE:
                return False

            if entry.job_id:
                if job_id is not None and entry.job_id != job_id:
                    return False
                if job_id is None and entry.attempt > 1:
                    return False
            elif job_id is not None:
                mapped = self._job_to_key.get(job_id)
                if mapped is not None and mapped != resolved_key:
                    return False

            if attempt is not None:
                if attempt != entry.attempt:
                    return False
            elif entry.attempt > 1:
                return False

            entry.status = DONE
            entry.worker_id = worker_id
            entry.detail = detail
            entry.size = size
            entry.completed_at = time.time()
            if job_id and not entry.job_id:
                entry.job_id = job_id
                self._job_to_key[job_id] = resolved_key
            return True

    def complete_job(self, job_id, worker_id, detail, size, attempt=None):
        """Complete a claim identified by job_id."""
        key = self.key_for_job(job_id)
        return self.complete(
            key, worker_id, detail, size, job_id=job_id, attempt=attempt
        )

    def lookup(self, key):
        with self._lock:
            entry = self._entries.get(key)
            return replace(entry) if entry is not None else None

    def lookup_job(self, job_id):
        key = self.key_for_job(job_id)
        return self.lookup(key) if key is not None else None

    def fail(self, key, job_id=None):
        """Release an IN_PROGRESS claim on terminal failure only."""
        if not self.enabled:
            return False

        resolved_key = key if key is not None else self.key_for_job(job_id)
        if not resolved_key:
            return False

        with self._lock:
            entry = self._entries.get(resolved_key)
            if entry is None or entry.status == DONE:
                return False
            if job_id is not None and entry.job_id and entry.job_id != job_id:
                return False

            self._entries.pop(resolved_key, None)
            if entry.job_id and self._job_to_key.get(entry.job_id) == resolved_key:
                self._job_to_key.pop(entry.job_id, None)
            return True

    def fail_job(self, job_id):
        """Release a claim on terminal failure using job_id lookup."""
        key = self.key_for_job(job_id)
        return self.fail(key, job_id=job_id)
