import threading

QUEUED = "QUEUED"
WAITING = "WAITING"
READY = "READY"
ASSIGNED = "ASSIGNED"
RUNNING = "RUNNING"
DONE = "DONE"
FAILED = "FAILED"
SUPERSEDED = "SUPERSEDED"

TASK_STATES = (WAITING, READY, ASSIGNED, RUNNING, DONE, FAILED, SUPERSEDED)
TERMINAL_STATES = (DONE, FAILED, SUPERSEDED)


def _is_valid_attempt(attempt):
    return (
        isinstance(attempt, int)
        and not isinstance(attempt, bool)
        and attempt >= 1
    )


def _is_nonempty_text(value):
    return isinstance(value, str) and value.strip() != ""


def _has_cycle(tasks):
    waiting = {
        t["task_id"]: set(t.get("depends_on", []))
        for t in tasks
    }
    while waiting:
        free = [task_id for task_id, deps in waiting.items() if not deps]
        if not free:
            return True
        for task_id in free:
            del waiting[task_id]
        for deps in waiting.values():
            deps.difference_update(free)
    return False


def _validate_split(command):
    """Validate a SPLIT_JOB payload defensively (matches scheduler/log_ops.py)."""
    if not isinstance(command, dict):
        return False
    if not _is_nonempty_text(command.get("job_id")):
        return False
    tasks = command.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        return False

    seen_ids = set()
    for task in tasks:
        if not isinstance(task, dict):
            return False
        task_id = task.get("task_id")
        if not _is_nonempty_text(task_id) or task_id in seen_ids:
            return False
        seen_ids.add(task_id)
        if not _is_nonempty_text(task.get("kind")):
            return False
        deps = task.get("depends_on", [])
        if not isinstance(deps, list) or not all(_is_nonempty_text(d) for d in deps):
            return False
        if not isinstance(task.get("params", {}), dict):
            return False

    for task in tasks:
        for dep in task.get("depends_on", []):
            if dep == task["task_id"] or dep not in seen_ids:
                return False

    return not _has_cycle(tasks)


def _snapshot_task(task):
    return {
        "task_id": task["task_id"],
        "job_id": task["job_id"],
        "kind": task["kind"],
        "depends_on": list(task["depends_on"]),
        "params": dict(task["params"]),
        "state": task["state"],
        "attempt": task["attempt"],
        "worker_id": task["worker_id"],
        "result": task["result"],
        "reason": task["reason"],
        "attempt_states": dict(task["attempt_states"]),
    }


def _snapshot_job(job_id, job):
    if job is None:
        return None
    return {
        "job_id": job_id,
        "state": job["state"],
        "filename": job["filename"],
        "task_type": job["task_type"],
        "worker_id": job["worker_id"],
        "attempt": job["attempt"],
        "dedup_key": job["dedup_key"],
        "reason": job["reason"],
        "attempt_states": dict(job["attempt_states"]),
    }


class JobStore:
    """The order board: tracks jobs and split tasks, safe for many threads.

    Supports both single-job lifecycle and split task-graph execution:
      - States: WAITING, READY, ASSIGNED, RUNNING, DONE, FAILED, SUPERSEDED
        (plus legacy QUEUED for single jobs created via create()).
      - Attempt fencing: stale results from older/superseded attempts are
        rejected for both jobs and tasks.
      - Committed log hooks matching PR #88: apply_split, apply_task_done,
        apply_task_failed, plus apply_requeue and apply_committed_op.
    """

    def __init__(self, on_task_done=None):
        self._jobs = {}
        self._tasks = {}        # task_id -> task record
        self._job_tasks = {}    # job_id -> ordered list of task_ids
        self._on_task_done = on_task_done
        self._lock = threading.Lock()

    def set_on_task_done(self, callback):
        """Register callback(task_snapshot, job_snapshot) invoked when a task finishes."""
        with self._lock:
            self._on_task_done = callback

    # ---- single-job API (backwards compatible) ------------------------------

    def create(self, job_id, filename, task_type, dedup_key=None):
        with self._lock:
            self._jobs[job_id] = {
                "state": QUEUED,
                "filename": filename,
                "task_type": task_type,
                "worker_id": None,
                "result": None,
                "reason": "",
                "attempt": 1,
                "dedup_key": dedup_key,
                "attempt_states": {1: QUEUED},
                "done": threading.Event(),
            }

    def assign(self, job_id, worker_id, attempt=None):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job["state"] in TERMINAL_STATES:
                return False
            if attempt is not None:
                if not _is_valid_attempt(attempt) or attempt != job["attempt"]:
                    return False
            job["state"] = ASSIGNED
            job["worker_id"] = worker_id
            job["attempt_states"][job["attempt"]] = ASSIGNED
            return True

    def start(self, job_id, worker_id=None, attempt=None):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job["state"] in TERMINAL_STATES:
                return False
            if worker_id is not None and job["worker_id"] != worker_id:
                return False
            if attempt is not None:
                if not _is_valid_attempt(attempt) or attempt != job["attempt"]:
                    return False
            job["state"] = RUNNING
            job["attempt_states"][job["attempt"]] = RUNNING
            return True

    def requeue(self, job_id, attempt=None):
        """Return a job to READY after REQUEUE_JOB commits, superseding the old attempt."""
        if attempt is not None and not _is_valid_attempt(attempt):
            raise ValueError("attempt must be an integer >= 1")
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job["state"] in TERMINAL_STATES:
                return False
            current = job["attempt"]
            next_attempt = current + 1 if attempt is None else attempt
            if next_attempt < current:
                return False
            if next_attempt > current:
                job["attempt_states"][current] = SUPERSEDED
                job["attempt"] = next_attempt
            job["worker_id"] = None
            job["state"] = READY
            job["attempt_states"][job["attempt"]] = READY
            return True

    def complete(self, job_id, result, attempt=None):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job["state"] in TERMINAL_STATES:
                return False
            if attempt is not None:
                if not _is_valid_attempt(attempt) or attempt != job["attempt"]:
                    return False
            elif job["attempt"] > 1:
                return False
            job["state"] = DONE
            job["result"] = result
            job["attempt_states"][job["attempt"]] = DONE
            job["done"].set()
            return True

    def fail(self, job_id, attempt=None, reason=""):
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or job["state"] in TERMINAL_STATES:
                return False
            if attempt is not None:
                if not _is_valid_attempt(attempt) or attempt != job["attempt"]:
                    return False
            job["state"] = FAILED
            job["reason"] = reason
            job["attempt_states"][job["attempt"]] = FAILED
            job["done"].set()
            return True

    def supersede(self, job_id):
        """Mark an unfinished job and its unfinished tasks SUPERSEDED."""
        with self._lock:
            changed = False
            job = self._jobs.get(job_id)
            if job is not None and job["state"] not in TERMINAL_STATES:
                job["state"] = SUPERSEDED
                job["attempt_states"][job["attempt"]] = SUPERSEDED
                job["done"].set()
                changed = True
            for task_id in self._job_tasks.get(job_id, ()):
                task = self._tasks.get(task_id)
                if task is not None and task["state"] not in TERMINAL_STATES:
                    task["state"] = SUPERSEDED
                    task["attempt_states"][task["attempt"]] = SUPERSEDED
                    changed = True
            return changed

    def state(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            return job["state"] if job else None

    def attempt(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            return job["attempt"] if job else None

    def attempt_state(self, job_id, attempt):
        with self._lock:
            job = self._jobs.get(job_id)
            return job["attempt_states"].get(attempt) if job else None

    def dedup_key(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            return job["dedup_key"] if job else None

    def result(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            return job["result"] if job else None

    def wait_done(self, job_id, timeout):
        with self._lock:
            job = self._jobs.get(job_id)
        if job is None:
            return False
        return job["done"].wait(timeout)

    def remove(self, job_id):
        with self._lock:
            self._jobs.pop(job_id, None)
            for task_id in self._job_tasks.pop(job_id, ()):
                self._tasks.pop(task_id, None)

    # ---- task-graph state machine & committed log hooks ---------------------

    def apply_split(self, command):
        """Apply a committed SPLIT_JOB command. First split for a job wins."""
        if not _validate_split(command):
            return False

        job_id = command["job_id"]
        tasks = command["tasks"]

        with self._lock:
            if job_id in self._job_tasks:
                return False
            if any(t["task_id"] in self._tasks for t in tasks):
                return False

            order = []
            for spec in tasks:
                task_id = spec["task_id"]
                deps = list(spec.get("depends_on", []))
                initial = READY if not deps else WAITING
                self._tasks[task_id] = {
                    "task_id": task_id,
                    "job_id": job_id,
                    "kind": spec["kind"],
                    "depends_on": deps,
                    "params": dict(spec.get("params", {})),
                    "state": initial,
                    "attempt": 1,
                    "worker_id": None,
                    "result": None,
                    "reason": "",
                    "attempt_states": {1: initial},
                }
                order.append(task_id)

            self._job_tasks[job_id] = order
            return True

    def _dependencies_done_locked(self, task):
        return all(
            dep_id in self._tasks and self._tasks[dep_id]["state"] == DONE
            for dep_id in task["depends_on"]
        )

    def _unlock_dependents_locked(self, job_id):
        for task_id in self._job_tasks.get(job_id, ()):
            task = self._tasks.get(task_id)
            if task is None or task["state"] != WAITING:
                continue
            if self._dependencies_done_locked(task):
                task["state"] = READY
                task["attempt_states"][task["attempt"]] = READY

    def assign_task(self, task_id, worker_id, attempt=None):
        """Transition a READY task to ASSIGNED for the active attempt."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task["state"] != READY:
                return False
            if attempt is not None:
                if not _is_valid_attempt(attempt) or attempt != task["attempt"]:
                    return False
            task["state"] = ASSIGNED
            task["worker_id"] = worker_id
            task["attempt_states"][task["attempt"]] = ASSIGNED
            return True

    def start_task(self, task_id, worker_id=None, attempt=None):
        """Transition an ASSIGNED task to RUNNING."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task["state"] != ASSIGNED:
                return False
            if worker_id is not None and task["worker_id"] != worker_id:
                return False
            if attempt is not None:
                if not _is_valid_attempt(attempt) or attempt != task["attempt"]:
                    return False
            task["state"] = RUNNING
            task["attempt_states"][task["attempt"]] = RUNNING
            return True

    def requeue_task(self, task_id, attempt, job_id=None):
        """Advance a task to a new attempt after REQUEUE_JOB commits.

        Marks the prior attempt SUPERSEDED and moves the task back to READY
        (or WAITING if dependencies are not all DONE).
        """
        if not _is_valid_attempt(attempt):
            raise ValueError("attempt must be an integer >= 1")
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task["state"] in TERMINAL_STATES:
                return False
            if job_id is not None and task["job_id"] != job_id:
                return False
            current = task["attempt"]
            if attempt < current:
                return False
            if attempt > current:
                task["attempt_states"][current] = SUPERSEDED
                task["attempt"] = attempt
                task["worker_id"] = None
                next_state = READY if self._dependencies_done_locked(task) else WAITING
                task["state"] = next_state
                task["attempt_states"][attempt] = next_state
            return True

    def complete_task(self, task_id, attempt, result=None, job_id=None):
        """Mark a task DONE for its current attempt and unlock ready dependents."""
        if not _is_valid_attempt(attempt):
            return False

        callback = None
        task_snap = None
        job_snap = None

        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return False
            if job_id is not None and task["job_id"] != job_id:
                return False
            if task["state"] in TERMINAL_STATES or task["state"] == WAITING:
                return False
            if attempt != task["attempt"]:
                return False

            task["state"] = DONE
            task["result"] = result
            task["attempt_states"][attempt] = DONE
            self._unlock_dependents_locked(task["job_id"])

            callback = self._on_task_done
            if callback is not None:
                task_snap = _snapshot_task(task)
                job_snap = _snapshot_job(
                    task["job_id"], self._jobs.get(task["job_id"])
                )

        if callback is not None:
            callback(task_snap, job_snap)

        return True

    def fail_task(self, task_id, attempt, reason="", job_id=None):
        """Mark a task FAILED for its current attempt. Dependents stay WAITING."""
        if not _is_valid_attempt(attempt):
            return False
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None:
                return False
            if job_id is not None and task["job_id"] != job_id:
                return False
            if task["state"] in TERMINAL_STATES:
                return False
            if attempt != task["attempt"]:
                return False

            task["state"] = FAILED
            task["reason"] = reason
            task["attempt_states"][attempt] = FAILED
            return True

    def supersede_task(self, task_id):
        """Mark an unfinished task SUPERSEDED."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task["state"] in TERMINAL_STATES:
                return False
            task["state"] = SUPERSEDED
            task["attempt_states"][task["attempt"]] = SUPERSEDED
            return True

    def apply_requeue(self, command):
        """Apply a committed REQUEUE_JOB command (job-level or task-level)."""
        if not isinstance(command, dict):
            return False
        attempt = command.get("attempt")
        if not _is_valid_attempt(attempt):
            return False
        task_id = command.get("task_id")
        job_id = command.get("job_id")
        if task_id:
            return self.requeue_task(task_id, attempt, job_id=job_id)
        if not _is_nonempty_text(job_id):
            return False
        return self.requeue(job_id, attempt)

    def apply_task_done(self, command):
        """Apply a committed TASK_DONE command (hook called by PR #88)."""
        if not isinstance(command, dict):
            return False
        task_id = command.get("task_id")
        attempt = command.get("attempt")
        job_id = command.get("job_id")
        if not _is_nonempty_text(task_id) or not _is_valid_attempt(attempt):
            return False
        return self.complete_task(
            task_id,
            attempt=attempt,
            result=command.get("result"),
            job_id=job_id,
        )

    def apply_task_failed(self, command):
        """Apply a committed TASK_FAILED command (hook called by PR #88)."""
        if not isinstance(command, dict):
            return False
        task_id = command.get("task_id")
        attempt = command.get("attempt")
        job_id = command.get("job_id")
        if not _is_nonempty_text(task_id) or not _is_valid_attempt(attempt):
            return False
        return self.fail_task(
            task_id,
            attempt=attempt,
            reason=command.get("reason", ""),
            job_id=job_id,
        )

    def apply_committed_op(self, command):
        """Apply any supported committed log operation to this store."""
        if not isinstance(command, dict):
            return False
        op = command.get("op")
        if op == "ENQUEUE_JOB":
            job_id = command.get("job_id")
            if not _is_nonempty_text(job_id):
                return False
            if self.state(job_id) is None:
                self.create(
                    job_id,
                    command.get("filename", ""),
                    command.get("task_type", ""),
                    dedup_key=command.get("dedup_key"),
                )
            return True
        if op == "SPLIT_JOB":
            return self.apply_split(command)
        if op == "REQUEUE_JOB":
            return self.apply_requeue(command)
        if op == "TASK_DONE":
            return self.apply_task_done(command)
        if op == "TASK_FAILED":
            return self.apply_task_failed(command)
        if op == "JOB_DONE":
            job_id = command.get("job_id")
            if not _is_nonempty_text(job_id):
                return False
            self.remove(job_id)
            return True
        return False

    # ---- job & task inspection helpers --------------------------------------

    def job(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            return _snapshot_job(job_id, job)

    def all_jobs(self):
        """Return thread-safe copied snapshots of all tracked jobs."""
        with self._lock:
            return [
                _snapshot_job(job_id, job)
                for job_id, job in self._jobs.items()
            ]

    def all_tasks(self):
        """Return thread-safe copied snapshots of all tracked tasks."""
        with self._lock:
            return [
                _snapshot_task(task)
                for task in self._tasks.values()
            ]

    def task_state(self, task_id):
        with self._lock:
            task = self._tasks.get(task_id)
            return task["state"] if task is not None else None

    def task_attempt(self, task_id):
        with self._lock:
            task = self._tasks.get(task_id)
            return task["attempt"] if task is not None else None

    def task_attempt_state(self, task_id, attempt):
        with self._lock:
            task = self._tasks.get(task_id)
            return task["attempt_states"].get(attempt) if task is not None else None

    def task(self, task_id):
        with self._lock:
            task = self._tasks.get(task_id)
            return _snapshot_task(task) if task is not None else None

    def tasks_for_job(self, job_id):
        with self._lock:
            return [
                _snapshot_task(self._tasks[tid])
                for tid in self._job_tasks.get(job_id, ())
                if tid in self._tasks
            ]

    def ready_tasks(self, job_id):
        """Return task_ids for job_id currently in READY state."""
        with self._lock:
            return [
                tid
                for tid in self._job_tasks.get(job_id, ())
                if tid in self._tasks and self._tasks[tid]["state"] == READY
            ]
