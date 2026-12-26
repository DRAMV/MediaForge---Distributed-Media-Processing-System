"""Crash injector for fault demos (M3).

FARM_FAIL_RATE   probability (0..1) that a job makes this worker hard-crash mid-task. Default 0 = off.
FARM_FAIL_SEED   optional int; makes the crash decisions repeatable per worker.
FARM_FAIL_DELAY  optional seconds into the task at which the crash happens.
                 Default: a random point 20-80% through config.PROCESS_SECONDS.

The crash is os._exit(137): no cleanup, no result report, no 'FAILED' message - the
manager only finds out through missed heartbeats / the lease running out.
"""
import logging
import os
import random
import threading

log = logging.getLogger("worker")


class CrashInjector:
    def __init__(self, rate=0.0, seed=None, delay=None, expected_seconds=2.0, exit_fn=None):
        if not 0.0 <= rate <= 1.0:
            raise ValueError("FARM_FAIL_RATE must be between 0 and 1")
        self.rate = rate
        self.delay = delay
        self.expected_seconds = expected_seconds
        self._exit = os._exit if exit_fn is None else exit_fn
        self._rng = random.Random(seed)
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls, expected_seconds=2.0):
        seed = os.environ.get("FARM_FAIL_SEED")
        delay = os.environ.get("FARM_FAIL_DELAY")
        return cls(
            rate=float(os.environ.get("FARM_FAIL_RATE", "0")),
            seed=int(seed) if seed not in (None, "") else None,
            delay=float(delay) if delay not in (None, "") else None,
            expected_seconds=expected_seconds,
        )

    def arm(self, job_id):
        """Call just before processing. Returns a Timer to pass to disarm(), or None."""
        if self.rate <= 0.0:
            return None
        with self._lock:
            if self._rng.random() >= self.rate:
                return None
            delay = (self.delay if self.delay is not None
                     else self._rng.uniform(0.2, 0.8) * self.expected_seconds)
        timer = threading.Timer(delay, self._crash, args=(job_id,))
        timer.daemon = True
        timer.start()
        return timer

    @staticmethod
    def disarm(timer):
        """Call when processing ended normally. Cancels a pending crash."""
        if timer is not None:
            timer.cancel()

    def _crash(self, job_id):
        log.error("FAULT INJECTION: crashing worker mid-task job=%s", job_id)
        print(f"[worker] FAULT INJECTION: crashing mid-task job={job_id}", flush=True)
        self._exit(137)