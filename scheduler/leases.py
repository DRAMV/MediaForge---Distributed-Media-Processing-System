import logging
import threading
import time
from dataclasses import dataclass

from common import config

log = logging.getLogger(__name__)


@dataclass
class Lease:
    worker_id: str
    attempt: int
    expires: float


class LeaseTable:
    # on_expire(job_id, worker_id)       a lease ended without a result (expiry or worker declared dead) - informational
    # on_requeue(job_id, next_attempt)   job should go back to READY; attempts remain
    # on_give_up(job_id, attempts)       attempts cap reached; mark the job FAILED
    # is_leader()                        if given and False, expired leases are dropped silently (only the leader may requeue)

    def __init__(self, lease_time=None, clock=None, on_expire=None, check_interval=1.0,
                 on_requeue=None, on_give_up=None, max_attempts=None, is_leader=None):
        self._lock = threading.Lock()
        self._leases: dict[str, Lease] = {}   # active leases only
        self._attempts: dict[str, int] = {}   # job id -> highest number of attempts granted
        self.lease_time = config.LEASE_SECONDS if lease_time is None else lease_time
        self.max_attempts = config.MAX_ATTEMPTS if max_attempts is None else max_attempts
        self._clock = time.monotonic if clock is None else clock
        self._on_expire = on_expire
        self._on_requeue = on_requeue
        self._on_give_up = on_give_up
        self._is_leader = is_leader
        self._check_interval = check_interval
        self._stop = threading.Event()
        self._thread = None

    def grant(self, job_id, worker_id): #returns attempt identifier
        with self._lock:
            attempt = self._attempts.get(job_id, 0) + 1
            self._attempts[job_id] = attempt
            self._leases[job_id] = Lease(worker_id, attempt, self._clock() + self.lease_time)
            return attempt

    def complete(self, job_id, worker_id, attempt=None): #True only if worker has a valid lease
        with self._lock:
            lease = self._leases.get(job_id)
            if lease is None or lease.worker_id != worker_id:
                return False
            if attempt is not None and lease.attempt != attempt:
                return False
            del self._leases[job_id]
            return True

    def fail(self, job_id, worker_id, attempt=None):
        """The holder says this attempt failed: end the lease now, then retry or give up.
        True only if worker_id still holds the live lease (and attempt matches)."""
        with self._lock:
            lease = self._leases.get(job_id)
            if lease is None or lease.worker_id != worker_id:
                return False
            if attempt is not None and lease.attempt != attempt:
                return False
            del self._leases[job_id]
        self._handle_ended([(job_id, worker_id)])   # hooks run outside the lock, as in check()
        return True

    def forget(self, job_id):
        with self._lock:
            self._leases.pop(job_id, None)
            self._attempts.pop(job_id, None)

    def seed_attempts(self, job_id, attempt):
        with self._lock:
            if attempt > self._attempts.get(job_id, 0):
                self._attempts[job_id] = attempt

    def check(self): #Expire and return overdue leases.
        expired = []
        with self._lock:
            now = self._clock()
            for job_id, lease in list(self._leases.items()):
                if now > lease.expires:
                    del self._leases[job_id]
                    expired.append((job_id, lease.worker_id))
        self._handle_ended(expired)
        return expired

    def release_worker(self, worker_id):
        released = []
        with self._lock:
            for job_id, lease in list(self._leases.items()):
                if worker_id == lease.worker_id:
                    del self._leases[job_id]
                    released.append((job_id, worker_id))
        self._handle_ended(released)
        return [job_id for job_id, _ in released]

    def _handle_ended(self, pairs):
        if not pairs:
            return
        if self._is_leader is not None and not self._is_leader():
            return  # old leader / follower: stay silent
        for job_id, worker_id in pairs:
            self._call(self._on_expire, job_id, worker_id)
            used = self.attempts(job_id)
            if used < self.max_attempts:
                self._call(self._on_requeue, job_id, used + 1)
            else:
                log.warning("job=%s gave up after %d attempts", job_id, used)
                self._call(self._on_give_up, job_id, used)

    @staticmethod
    def _call(hook, *args):
        if hook is None:
            return
        try:
            hook(*args)
        except Exception:
            log.exception("lease hook %s failed", getattr(hook, "__name__", hook))

    def get_holder(self, job_id):
        with self._lock:
            lease = self._leases.get(job_id)
            return lease.worker_id if lease is not None else None

    def get_attempt(self, job_id):  #returns the attempt number of the live lease, or None.
        with self._lock:
            lease = self._leases.get(job_id)
            return lease.attempt if lease is not None else None

    def attempts(self, job_id):
        with self._lock:
            return self._attempts.get(job_id, 0)

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None

    def _loop(self):
        while not self._stop.wait(self._check_interval):
            try:
                self.check()
            except Exception:
                log.exception("lease check failed")  # keep the reaper alive