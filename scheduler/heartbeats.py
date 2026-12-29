import logging
import threading
import time

from common import config

log = logging.getLogger(__name__)

ALIVE = "ALIVE"
DEAD = "DEAD"


class HeartbeatMonitor:
    # on_dead(worker_id) - a worker went silent for longer than dead_after
    # on_revive(worker_id) - a worker that was DEAD sent a heartbeat again
    # event_log - logger for the DEAD / REVIVED lines (pass the manager's logger)
    def __init__(self, dead_after=None, check_interval=1.0, clock=None,
                 on_dead=None, on_revive=None, event_log=None):
        self._lock = threading.Lock()
        self._last_seen = {}
        self._state = {}
        self.dead_after = config.DEAD_AFTER_SILENCE if dead_after is None else dead_after
        self._clock = time.monotonic if clock is None else clock
        self._on_dead = on_dead
        self._on_revive = on_revive
        self._log = log if event_log is None else event_log
        self._check_interval = check_interval
        self._stop = threading.Event()
        self._thread = None

    def record_heartbeat(self, worker_id):
        # True if this beat revived a worker that was DEAD.
        with self._lock:
            previous = self._state.get(worker_id)
            self._last_seen[worker_id] = self._clock()
            self._state[worker_id] = ALIVE
        # lock released: logging and callbacks may take other locks
        was_dead = previous == DEAD
        if previous is None:
            self._log.info(f"worker {worker_id} ALIVE (first heartbeat)")
        elif was_dead:
            self._log.info(f"worker {worker_id} REVIVED")
            self._call(self._on_revive, worker_id)
        return was_dead

    def check(self):
        # One scan. Returns worker_ids newly declared DEAD in this scan.
        newly_dead = []
        silence = {}
        with self._lock:
            now = self._clock()
            for worker_id, last in self._last_seen.items():
                if self._state[worker_id] == ALIVE and now - last > self.dead_after:
                    self._state[worker_id] = DEAD
                    newly_dead.append(worker_id)
                    silence[worker_id] = now - last
        # lock released: callbacks may take other locks (leases) safely
        for worker_id in newly_dead:
            self._log.warning(f"worker {worker_id} DEAD (silent {silence[worker_id]:.1f}s)")
            self._call(self._on_dead, worker_id)
        return newly_dead

    @staticmethod
    def _call(hook, worker_id):
        # one failing hook must not stop the hooks for the other workers
        if hook is None:
            return
        try:
            hook(worker_id)
        except Exception:
            log.exception("heartbeat hook %s failed", getattr(hook, "__name__", hook))

    def alive_workers(self):
        with self._lock:
            return [worker_id for worker_id, state in self._state.items() if state == ALIVE]


    def snapshot(self):
        # (worker_id, state, last_seen_unix_seconds)
        with self._lock:
            now = self._clock()
            wall = time.time()
            return [(worker_id, self._state[worker_id], wall - (now - last))
                    for worker_id, last in self._last_seen.items()]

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
                log.exception("heartbeat check failed")  # keep the reaper alive