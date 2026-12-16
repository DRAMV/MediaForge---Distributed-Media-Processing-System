"""
scheduler/scheduled_jobs.py - M1 (Time & Ordering), phase 6.1.

Leader-only timer thread for scheduled jobs.

THE IDEA
--------
Each manager has its own wall clock, and those clocks disagree (the skew
demo shifts them on purpose). If EVERY manager ran its own timer, one
schedule would fire at different moments on different machines - some
nodes would run the job, some would not, some might run it twice.

So the rule is: ONLY the leader's timer decides "this schedule is due
now". That one decision is written into the replicated log as a
FIRE_SCHEDULE op, and every manager applies it. Follower timers sleep -
they never fire anything from their own clocks.

TWO LOG OPS (commands appended to the same ReplicatedLog as ENQUEUE_JOB)
----------------------------------------------------------------------
  {"op": "SCHEDULE",       "schedule_id": "S-...", "fire_at": <epoch>,
   "filename": ..., "task_type": ..., "version": 1, "client_id": ...}
      Written when a client asks for a delayed upload. When a node
      APPLIES this op it arms the schedule locally - followers too, so
      that a follower that later becomes leader still knows what is
      pending. No timers involved in this op.

  {"op": "FIRE_SCHEDULE", "schedule_id": "S-...", "job_id": "J-...",
   "filename": ..., "task_type": ...}
      Written ONLY by the leader's timer when a schedule is due.
      Applying this op is the ONLY thing that creates the job, on every
      node, guarded by a per-node fired set: a FIRE_SCHEDULE op whose
      schedule_id was already applied is ignored. That per-node guard is
      what makes firing EXACTLY ONCE, even if two leaders briefly both
      think they are the leader and both record a fire.

WIRING (for the node.py owner - 4 small pieces, like versions.py)
-----------------------------------------------------------------
  1) from scheduler.scheduled_jobs import ScheduleTable
  2) In Manager.__init__ (after self.versions = ...):
         self.schedules = (ScheduleTable(event_log=self.event_log)
                           if config.ENABLE_SCHEDULES else None)
         if self.schedules is not None:
             self.schedules.record_op = self._record_schedule_op
             self.schedules.enqueue = self.store.create
             self.schedules.is_leader = (
                 lambda: self.election is None
                 or self.election.state == LEADER)
  3) In apply_committed(), add one branch to the if/elif chain:
         elif command.get("op") in ("SCHEDULE", "FIRE_SCHEDULE"):
             if self.schedules is not None:
                 self.schedules.apply_op(command)
  4) On Manager, a tiny mirror of record_requeue():
         def _record_schedule_op(self, command):
             if self.log is None:
                 return True                      # single manager, no log
             if self.election is not None and self.election.state != LEADER:
                 return False                     # only the leader writes
             index = self.log.append(self.election.term, command)
             return self._wait_for_commit(index)

     In serve(): start/stop the timer next to the lease table:
         if config.ENABLE_SCHEDULES and manager.schedules is not None:
             manager.schedules.start()
         ...
             if manager.schedules is not None:
                 manager.schedules.stop()

     When the ScheduleVideo RPC lands in farm.proto, its handler on the
     leader simply calls manager.schedules.schedule(...).

     Demo hook: set FARM_DEMO_SCHEDULE_IN=15 and the leader arms ONE
     transcode of assets/sample.mp4 due 15s after taking over - the
     6.1 exactly-once demo works in the live farm with no RPC.

The actual push-to-worker flow stays in node.py exactly as it is for
normal uploads (future M2/M4 follow-up); this file only owns WHEN a job
comes into existence, and guarantees it happens once.
"""

import logging
import threading
import time
import uuid

from common import config

# A schedule this many seconds past its fire_at when it finally fires gets
# a warning line - that gap is the demo evidence that per-node wall time
# is untrustworthy (the skew shaper can widen it on purpose).
LATE_WARN_SECONDS = 10.0


class ScheduleTable:
    """Armed schedules + the leader-only timer that fires them.

    Everything that CHANGES this table goes through apply_op(), which is
    driven only by the replicated log (or, in single-manager mode with no
    log, by direct calls). The timer thread only READS the table to spot
    what is due, then records a FIRE_SCHEDULE op - it never creates a job
    by itself when the log is on.
    """

    def __init__(self, event_log=None, tick=None):
        self.event_log = event_log or logging.getLogger("schedules")
        self.tick_interval = config.SCHEDULE_TICK if tick is None else tick

        # --- wiring set by node.py (see module docstring) ---------------
        # record_op(command) -> bool: append command to the log and wait
        #   for a majority; True = committed. None = single-manager mode.
        # enqueue(job_id, filename, task_type): put the fired job into
        #   this node's store (node.py passes self.store.create).
        # is_leader() -> bool: may the timer fire right now? Leave it
        #   UNWIRED only in single-manager mode (no election): the timer
        #   then always fires. In replicated mode ALWAYS wire it, or every
        #   node would think it may fire (the log still keeps it exactly
        #   once, but firing should be leader-only by design).
        self.record_op = None
        self.enqueue = None
        self.is_leader = None

        self._schedules = {}     # schedule_id -> armed record (pending)
        self._fired = {}         # schedule_id -> fired record (job done deal)
        self._lock = threading.RLock()
        self._timer = None
        self._stop = threading.Event()
        self._demo_done = False

    # ------------------------------------------------------------------
    # apply side (runs on EVERY node, driven by the replicated log)
    # ------------------------------------------------------------------
    def apply_op(self, command):
        """Apply a SCHEDULE or FIRE_SCHEDULE command from the log.

        Returns a short string saying what happened, for apply_committed()
        to log. Safe to call twice for the same op.
        """
        op = command.get("op")
        if op == "SCHEDULE":
            return self._arm(command)
        if op == "FIRE_SCHEDULE":
            return self._fire_from_op(command)
        return f"[sched] unknown op {op!r} - ignored"

    def _arm(self, command):
        """SCHEDULE: remember a pending schedule. Idempotent per id."""
        sid = str(command.get("schedule_id", "")).strip()
        if not sid:
            return "[sched] SCHEDULE without schedule_id - ignored"
        record = {
            "schedule_id": sid,
            "fire_at": float(command.get("fire_at", 0)),
            "filename": command.get("filename", ""),
            "task_type": command.get("task_type", ""),
            "version": int(command.get("version", 1) or 1),
            "client_id": command.get("client_id", ""),
            "term": command.get("term", 0),
        }
        with self._lock:
            existing = self._schedules.get(sid)
            if existing is not None:
                if existing == record:
                    return f"schedule={sid} already armed"
                self.event_log.warning(
                    f"[sched] SCHEDULE conflict for {sid} - keeping the "
                    f"first one (fires once per schedule_id)")
                return f"schedule={sid} conflict - kept first"
            self._schedules[sid] = record
        return f"armed schedule={sid} fire_at={record['fire_at']:.3f} " \
               f"file={record['filename']} task={record['task_type']}"

    def _fire_from_op(self, command):
        """FIRE_SCHEDULE: create the job EXACTLY ONCE per schedule_id.

        Self-sufficient: carries its own job_id / filename / task_type,
        so it works even if the SCHEDULE op is unknown here.
        """
        sid = str(command.get("schedule_id", "")).strip()
        jid = command.get("job_id", "")
        if not sid or not jid:
            return "[sched] FIRE_SCHEDULE missing schedule_id/job_id - ignored"
        record = {
            "job_id": jid,
            "filename": command.get("filename", ""),
            "task_type": command.get("task_type", ""),
        }
        with self._lock:
            if sid in self._fired:
                previous = self._fired[sid]["job_id"]
                return (f"ignored duplicate FIRE_SCHEDULE for {sid} "
                        f"(already fired as job={previous})")
            self._fired[sid] = record
            self._schedules.pop(sid, None)          # no longer pending
        if self.enqueue is not None:
            self.enqueue(jid, record["filename"], record["task_type"])
        return f"fired schedule={sid} as job={jid}"

    # ------------------------------------------------------------------
    # leader-side entry point (the future ScheduleVideo RPC calls this)
    # ------------------------------------------------------------------
    def schedule(self, schedule_id, fire_at, filename, task_type,
                 version=1, client_id=""):
        """Record a new schedule. Leader-only; returns (ok, detail).

        fire_at is an absolute wall-clock stamp (unix epoch seconds).
        A fire_at in the past is allowed: it fires on the next tick,
        as soon as possible.
        """
        sid = str(schedule_id or "").strip()
        if not sid:
            return False, "schedule_id must not be empty"
        try:
            fire_at = float(fire_at)
        except (TypeError, ValueError):
            return False, f"fire_at must be a number (got {fire_at!r})"
        if fire_at <= 0:
            return False, f"fire_at must be a positive epoch stamp (got {fire_at})"
        if not str(filename or "").strip():
            return False, "filename must not be empty"
        if task_type not in config.TASK_TYPES:
            return False, f"unknown task type: {task_type}"

        command = {
            "op": "SCHEDULE",
            "schedule_id": sid,
            "fire_at": fire_at,
            "filename": filename,
            "task_type": task_type,
            "version": int(version or 1),
            "client_id": client_id or "",
        }
        if self.record_op is None:                    # single manager, no log
            detail = self._arm(command)
            return True, f"armed (single manager, no log): {detail}"
        if self.record_op(command):
            return True, "schedule committed in the log"
        return False, "could not copy the schedule to a majority of managers"

    # ------------------------------------------------------------------
    # the timer thread itself
    # ------------------------------------------------------------------
    def start(self):
        """Start the timer thread. Harmless if already running."""
        if self._timer is not None:
            return
        self._stop.clear()
        self._timer = threading.Thread(
            target=self._run, name="scheduled-jobs-timer", daemon=True)
        self._timer.start()
        mode = "leader-only (log on)" if self.record_op is not None \
            else "single manager (no log)"
        self.event_log.info(
            f"[sched] timer on, tick {self.tick_interval}s, {mode}")

    def stop(self):
        """Stop the timer thread and wait for it to finish."""
        self._stop.set()
        if self._timer is not None:
            self._timer.join(timeout=2.0)
            self._timer = None

    def _run(self):
        while not self._stop.wait(self.tick_interval):
            try:
                self._tick()
            except Exception:                     # never let the thread die
                self.event_log.exception("[sched] timer tick failed")

    def _tick(self):
        """One wake-up of the timer.

        Followers return immediately - followers NEVER run timers. That
        is the whole point: one clock (the leader's) decides, the log
        spreads the decision, every node applies it identically.

        is_leader left unwired means "no election here" (single-manager
        mode): the timer acts as the only leader and fires.
        """
        if self.is_leader is not None and not self.is_leader():
            return
        now = time.time()
        self._maybe_demo(now)
        with self._lock:
            due = [dict(s) for s in self._schedules.values()
                   if s["fire_at"] <= now]
        for armed in due:
            self._fire(armed, now)

    def _maybe_demo(self, now):
        """Demo hook (no RPC needed): FARM_DEMO_SCHEDULE_IN=N makes the
        leader arm ONE transcode schedule due N seconds after it takes
        over, so the exactly-once firing story can be shown in the live
        farm before the ScheduleVideo RPC exists. 0 = off."""
        if self._demo_done or config.DEMO_SCHEDULE_IN <= 0:
            return
        self._demo_done = True
        sid = f"S-demo-{int(now + config.DEMO_SCHEDULE_IN)}"
        ok, detail = self.schedule(
            sid, now + config.DEMO_SCHEDULE_IN,
            "assets/sample.mp4", "transcode", client_id="demo")
        if ok:
            self.event_log.info(
                f"[sched] demo schedule={sid} armed, fires in "
                f"{config.DEMO_SCHEDULE_IN:.0f}s (demo hook)")
        else:
            self.event_log.warning(f"[sched] demo schedule failed: {detail}")

    def _fire(self, armed, now):
        """One due schedule: record FIRE_SCHEDULE in the log (leader)."""
        sid = armed["schedule_id"]
        jid = "J-" + uuid.uuid4().hex[:8]
        late = now - armed["fire_at"]
        self.event_log.info(
            f"[sched] schedule={sid} due: fire_at={armed['fire_at']:.3f}, "
            f"leader wall clock={now:.3f} ({late:+.2f}s late)")
        if late > LATE_WARN_SECONDS:
            self.event_log.warning(
                f"[sched] schedule={sid} fired {late:.1f}s late - proof that "
                f"per-node wall time is untrustworthy; the log, not the "
                f"clock, makes this fire exactly-once")
        command = {
            "op": "FIRE_SCHEDULE",
            "schedule_id": sid,
            "job_id": jid,
            "filename": armed["filename"],
            "task_type": armed["task_type"],
        }
        if self.record_op is not None:
            if self.record_op(command):
                self.event_log.info(
                    f"[sched] FIRE_SCHEDULE schedule={sid} committed "
                    f"(job={jid}) - every manager will apply it once")
                return
            self.event_log.info(
                f"[sched] FIRE_SCHEDULE schedule={sid} NOT committed "
                f"(no majority or lost leadership) - will retry next tick")
            return  # unmarked: apply_op is the only thing that marks it
        # single-manager mode: no log, apply locally right away
        self.event_log.info(
            f"[sched] {self._fire_from_op(command)} (single manager, no log)")

    # ------------------------------------------------------------------
    # read-only snapshots (dashboard / tests)
    # ------------------------------------------------------------------
    def pending(self):
        """Armed schedules still waiting for their fire_at."""
        with self._lock:
            return sorted((dict(s) for s in self._schedules.values()),
                          key=lambda s: s["fire_at"])

    def fired(self):
        """schedule_id -> what it fired as. Exactly-once evidence."""
        with self._lock:
            return {sid: dict(rec) for sid, rec in self._fired.items()}

    def is_armed(self, schedule_id):
        with self._lock:
            return schedule_id in self._schedules

    def was_fired(self, schedule_id):
        with self._lock:
            return schedule_id in self._fired