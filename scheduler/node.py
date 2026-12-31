import signal
import threading
import uuid
import json
import logging
import time
import hashlib
import queue

from scheduler import log_ops
from concurrent import futures

import grpc

from common import config
from common.clock import LamportClock
from common.logging_setup import setup_logging, event
from protos import farm_pb2, farm_pb2_grpc
from scheduler.election import ElectionNode, LEADER
from scheduler.heartbeats import DEAD, HeartbeatMonitor
from scheduler.replicated_log import ReplicatedLog
from scheduler.scheduler_core import SchedulerCore, ready_task_ids
from scheduler.state_store import JobStore
from scheduler.leases import LeaseTable
from scheduler.dedup import Dedup, DONE
from scheduler.versions import VersionTable
from scheduler.scheduled_jobs import ScheduleTable
from scheduler.status import ManagerStatus
from dashboard.status_page import start_status_server
from publisher.client import (
    PublisherClient,
    TaskPublisher,
    extract_publish_metadata,
)

REPLICATION_TIMEOUT = 5.0   # seconds to wait for a majority to copy a job


class Manager(farm_pb2_grpc.ManagerServicer):
    def __init__(self, election=None, log=None, event_log=None, publisher=None):
        self.election = election
        self.log = log
        self.event_log = event_log or logging.getLogger("manager")
        self.applied = 0                      # log entries already applied
        self._apply_lock = threading.Lock()
        self.store = JobStore()
        self._publish_lock = threading.Lock()
        self._failed_publishes = {}
        self._publish_retry_stop = threading.Event()
        self._publish_retry_thread = None
        self.publisher = self._build_publisher(publisher)
        if self.publisher is not None:
            self.store.set_on_task_done(self._on_task_done)
        self.scheduler = SchedulerCore(
            config.WORKER_ADDRESSES,
            is_dead=self._worker_is_dead
        )
        self.clock = LamportClock(owner="manager")
        self._requeue_signals = {}
        self._dispatch_condition = threading.Condition()
        self._dispatching = set()
        self.leases = (
            LeaseTable(
                on_expire=self._lease_expired,
                on_requeue=self._requeue_job,
                on_give_up=self._give_up_job,
                is_leader=self._i_am_leader
            )
            if config.ENABLE_LEASES else None
        )
        self.monitor = HeartbeatMonitor(
            on_dead=self._worker_dead
        )
        self.dedup_keys = {}
        self.dedup = (
            Dedup(key_lookup=self.dedup_key_of)
            if config.ENABLE_DEDUP else None
        )
        self.versions = VersionTable()        # M1: one accepted (version, stamp) per file name
        self.requeue_attempts = {}            # job id -> latest attempt number
        self.split_jobs = {}
        self.done_tasks = set()
        self.failed_tasks = {}
        self._op_handlers = {
            "ENQUEUE_JOB": self._apply_enqueue_job,
            "REQUEUE_JOB": self._apply_requeue_job,
            "JOB_DONE": self._apply_job_done,
            "SPLIT_JOB": self._apply_split_job,
            "TASK_DONE": self._apply_task_done,
            "TASK_FAILED": self._apply_task_failed,
        }
        self.schedules = (
            ScheduleTable(event_log=self.event_log)
            if config.ENABLE_SCHEDULES else None
        )

        if self.schedules is not None:
            if self.log is not None:
                self.schedules.record_op = self._record_op

            self.schedules.enqueue = self.store.create

            self.schedules.is_leader = self._i_am_leader

            self.register_op("SCHEDULE", self._apply_schedule_op)
            self.register_op("FIRE_SCHEDULE", self._apply_schedule_op)

    def _build_publisher(self, publisher=None):
        if publisher is not None:
            return publisher
        url = (config.PUBLISHER_URL or "").strip()
        if not url:
            return None
        return TaskPublisher(
            client=PublisherClient(base_url=url),
            is_leader=self._i_am_leader,
        )

    def _on_task_done(self, task, job=None):
        if self.publisher is None:
            return None
        task_id = task.get("task_id") if isinstance(task, dict) else None
        try:
            response = self.publisher.on_task_done(task, job=job)
        except Exception as exc:
            if task_id:
                video_id, version, title = extract_publish_metadata(task, job=job)
                with self._publish_lock:
                    self._failed_publishes[task_id] = {
                        "video_id": video_id,
                        "version": version,
                        "title": title,
                        "error": str(exc),
                    }
            self.event_log.warning(
                f"publish failed for task={task_id}: {exc}"
            )
            return None
        if response is not None and task_id:
            with self._publish_lock:
                self._failed_publishes.pop(task_id, None)
        return response

    def retry_publish(self, task_id):
        """Retry publishing a committed publish task using its idempotency key.

        Works even after JOB_DONE removes the job/task from JobStore by using
        the preserved publish metadata saved when the initial publish failed.
        """
        if self.publisher is None or not self._i_am_leader():
            return None

        with self._publish_lock:
            saved = dict(self._failed_publishes[task_id]) if task_id in self._failed_publishes else None

        task = self.store.task(task_id)
        if task is None and saved is None:
            return None

        try:
            if task is not None:
                response = self.publisher.publish_task(self.store, task_id)
            else:
                response = self.publisher.client.publish(
                    saved["video_id"],
                    saved["version"],
                    title=saved["title"],
                )
        except Exception as exc:
            with self._publish_lock:
                if task_id in self._failed_publishes:
                    self._failed_publishes[task_id]["error"] = str(exc)
                elif task is not None:
                    video_id, version, title = extract_publish_metadata(task)
                    self._failed_publishes[task_id] = {
                        "video_id": video_id,
                        "version": version,
                        "title": title,
                        "error": str(exc),
                    }
            self.event_log.warning(
                f"publish retry failed for task={task_id}: {exc}"
            )
            return None

        with self._publish_lock:
            self._failed_publishes.pop(task_id, None)
        return response

    def retry_pending_publishes(self):
        """Attempt to retry all failed publishes while this manager is leader."""
        if self.publisher is None or not self._i_am_leader():
            return 0

        with self._publish_lock:
            pending = list(self._failed_publishes.keys())

        succeeded = 0
        for task_id in pending:
            if not self._i_am_leader():
                break
            if self.retry_publish(task_id) is not None:
                succeeded += 1
        return succeeded

    def start_publish_retries(self, interval=2.0):
        """Start background retry loop for failed publishes (leader-only)."""
        if self.publisher is None:
            return None
        if (
            self._publish_retry_thread is not None
            and self._publish_retry_thread.is_alive()
        ):
            return self._publish_retry_thread

        self._publish_retry_stop.clear()

        def _loop():
            while not self._publish_retry_stop.wait(interval):
                try:
                    self.retry_pending_publishes()
                except Exception:
                    self.event_log.exception("publish retry loop failed")

        self._publish_retry_thread = threading.Thread(
            target=_loop,
            daemon=True,
        )
        self._publish_retry_thread.start()
        return self._publish_retry_thread

    def stop_publish_retries(self):
        self._publish_retry_stop.set()
        if self._publish_retry_thread is not None:
            self._publish_retry_thread.join(timeout=2.0)
            self._publish_retry_thread = None

    def _worker_is_dead(self, address):
        """True when the heartbeat monitor says the worker at this address is DEAD."""
        host = address.split(":")[0]
        return any(
            worker_id == host and state == DEAD
            for worker_id, state, _ in self.monitor.snapshot()
        )

    def register_op(self, op_name, handler):
        """Register a handler for a replicated log operation."""
        self._op_handlers[op_name] = handler

    def apply_committed(self):
        """Apply newly committed log entries using their handlers."""
        if self.log is None:
            return

        with self._apply_lock:
            while self.applied < self.log.commit_index:
                self.applied += 1
                command = self.log.entries[self.applied - 1]["command"]
                self._apply_one(command)

    def _apply_one(self, command):
        """Apply a single log entry."""
        if not isinstance(command, dict):
            return

        op = command.get("op")

        if not isinstance(op, str):
            return

        handler = self._op_handlers.get(op)

        if handler is None:
            return

        try:
            handler(command)
        except Exception:
            self.event_log.exception(f"could not apply log entry {op}")

    def _apply_enqueue_job(self, command):
        job_id = command["job_id"]
        key = command.get("dedup_key")

        if self.store.state(job_id) is None:
            self.store.create(
                job_id,
                command["filename"],
                command["task_type"],
                dedup_key=key
            )

        if key:
            self.dedup_keys[job_id] = key
            if self.dedup is not None:
                self.dedup.sync_unfinished_claims(
                    [(job_id, key)],
                    attempt_lookup=self.current_attempt,
                )

    def _apply_requeue_job(self, command):
        job_id = command["job_id"]
        task_id = command.get("task_id")
        name = task_id or job_id

        previous = self.current_attempt(name)
        attempt = command["attempt"]

        self.requeue_attempts[name] = max(previous, attempt)

        if attempt > previous:
            self.store.apply_requeue(command)

        if self.dedup is not None and not task_id:
            self.dedup.rearm_job(job_id, attempt)

    def _apply_job_done(self, command):
        job_id = command["job_id"]

        if self.dedup is not None:
            status = command.get("status")
            key = command.get("dedup_key") or self.dedup_key_of(job_id)

            if status == DONE and key:
                attempt = command.get("attempt") or self.current_attempt(job_id)
                worker_id = command.get("worker_id", "")
                detail = command.get("detail") or f"job={job_id}"
                size = command.get("size", 0)
                self.dedup.sync_unfinished_claims(
                    [(job_id, key)],
                    attempt_lookup=lambda _: attempt,
                )
                self.dedup.complete(
                    key,
                    worker_id,
                    detail,
                    size,
                    job_id=job_id,
                    attempt=attempt,
                )
            elif key:
                self.dedup.fail(key, job_id=job_id)
            else:
                self.dedup.fail_job(job_id)

        self.store.remove(job_id)
        self._forget_job(job_id)

    def _forget_job(self, job_id):
        task_ids = [
            task["task_id"]
            for task in self.split_jobs.pop(job_id, [])
        ]

        for name in [job_id] + task_ids:
            self.requeue_attempts.pop(name, None)
            self.done_tasks.discard(name)
            self.failed_tasks.pop(name, None)

        self.dedup_keys.pop(job_id, None)

    def _apply_split_job(self, command):
        problem = log_ops.check_split_job(command)

        if problem:
            self.event_log.warning(f"ignored SPLIT_JOB: {problem}")
            return

        job_id = command["job_id"]

        if job_id in self.split_jobs:
            return

        self.split_jobs[job_id] = command["tasks"]

        hook = getattr(self.store, "apply_split", None)

        if hook is not None:
            hook(command)

    def dedup_key_of(self, job_id):
        return self.dedup_keys.get(job_id)

    def unfinished_claims(self):
        return list(self.dedup_keys.items())

    def sync_dedup(self):
        """Restore unfinished dedup claims from committed job metadata."""
        if self.dedup is None:
            return
        self.dedup.sync_unfinished_claims(
            self.unfinished_claims(),
            attempt_lookup=self.current_attempt,
        )

    def _wait_for_commit(self, index):
        """Wait until log entry `index` is committed (a majority has a copy).

        Returns True if it was committed, False if the timeout expired.
        """
        end = time.time() + REPLICATION_TIMEOUT

        while time.time() < end:
            if self.log.commit_index >= index:
                self.apply_committed()
                return True

            time.sleep(0.05)

        return False

    def _replicate(self, job_id, filename, task_type, dedup_key=None):
        """Write the job to the log and wait until a majority has a copy."""
        index = self.log.append(self.election.term, {
            "op": "ENQUEUE_JOB",
            "job_id": job_id,
            "filename": filename,
            "task_type": task_type,
            "dedup_key": dedup_key,
        })

        committed = self._wait_for_commit(index)

        if committed:
            self.event_log.info(
                f"job={job_id} committed in log (index {index})"
            )

        return committed

    def _record_op(self, command):
        """Write an operation into the leader's replicated log."""
        if self.log is None or self.election is None:
            return False

        if self.election.state != LEADER:
            return False

        index = self.log.append(self.election.term, command)

        return self._wait_for_commit(index)

    def _apply_schedule_op(self, command):
        self.event_log.info(self.schedules.apply_op(command))

    def _task_entry_is_current(self, command):
        problem = log_ops.check_task_op(command)

        if problem:
            self.event_log.warning(
                f"ignored {command.get('op')}: {problem}"
            )
            return False

        task_id = command["task_id"]
        attempt = command["attempt"]

        if attempt != self.current_attempt(task_id):
            self.event_log.info(
                f"ignored stale {command['op']} for {task_id}: "
                f"attempt {attempt}, "
                f"current {self.current_attempt(task_id)}"
            )
            return False

        return True

    def _apply_task_done(self, command):
        if not self._task_entry_is_current(command):
            return

        task_id = command["task_id"]

        if task_id in self.done_tasks or task_id in self.failed_tasks:
            return

        self.done_tasks.add(task_id)

        hook = getattr(self.store, "apply_task_done", None)

        if hook is not None:
            hook(command)

    def _apply_task_failed(self, command):
        if not self._task_entry_is_current(command):
            return

        task_id = command["task_id"]

        if task_id in self.done_tasks or task_id in self.failed_tasks:
            return

        self.failed_tasks[task_id] = command.get("reason", "")

        hook = getattr(self.store, "apply_task_failed", None)

        if hook is not None:
            hook(command)

    def record_task_done(self, job_id, task_id, attempt):
        command = {
            "op": "TASK_DONE",
            "job_id": job_id,
            "task_id": task_id,
            "attempt": attempt,
        }

        return self._record_checked(
            command, log_ops.check_task_op
        )

    def record_task_failed(self, job_id, task_id, attempt, reason=""):
        command = {
            "op": "TASK_FAILED",
            "job_id": job_id,
            "task_id": task_id,
            "attempt": attempt,
            "reason": reason,
        }

        return self._record_checked(
            command, log_ops.check_task_op
        )

    def _record_checked(self, command, check):
        problem = check(command)

        if problem:
            raise ValueError(problem)

        if self.log is None:
            self._apply_one(command)
            return True

        return self._record_op(command)

    def record_split(self, job_id, tasks):
        command = {
            "op": "SPLIT_JOB",
            "job_id": job_id,
            "tasks": tasks,
        }

        committed = self._record_checked(
            command, log_ops.check_split_job
        )

        if committed:
            self.event_log.info(
                f"job={job_id} split into {len(tasks)} tasks"
            )

        return committed

    def record_requeue(self, job_id, attempt, task_id=None):
        if attempt < 1:
            raise ValueError("attempt must be at least 1")

        command = {
            "op": "REQUEUE_JOB",
            "job_id": job_id,
            "attempt": attempt,
        }

        if task_id:
            command["task_id"] = task_id

        if self.log is None:
            self._apply_one(command)
            return True

        committed = self._record_op(command)

        if committed:
            self.event_log.info(
                f"{task_id or job_id} requeued, attempt {attempt} "
                f"committed in log"
            )

        return committed

    def ready_tasks(self, job_id):
        """Return tasks whose committed dependencies are complete."""

        tasks = self.split_jobs.get(job_id, [])

        return ready_task_ids(
            tasks,
            self.done_tasks,
            self.failed_tasks
        )

    def current_attempt(self, name):
        return self.requeue_attempts.get(name, 1)

    def _dispatch(self, job_id, data, filename, task_type, attempt=1):
        with self._dispatch_condition:
            self._dispatching.add(job_id)

        try:
            return self._send_job(
                job_id, data, filename, task_type, attempt
            )

        finally:
            with self._dispatch_condition:
                self._dispatching.discard(job_id)
                self._dispatch_condition.notify_all()

    def _send_job(self, job_id, data, filename, task_type, attempt):
        for worker_address in self.scheduler.order():
            if not self._i_am_leader():
                return None

            if not self.store.assign(
                job_id, worker_address, attempt=attempt
            ):
                return None

            event(
                self.event_log, "H3",
                f"scheduling job={job_id} -> worker at {worker_address}"
            )

            job = farm_pb2.Job(
                job_id=job_id,
                filename=filename,
                data=data,
                task_type=task_type,
                lamport=self.clock.send() if config.ENABLE_CLOCKS else 0,
                attempt=attempt,
            )

            try:
                with grpc.insecure_channel(
                    worker_address,
                    options=config.CHANNEL_OPTIONS
                ) as channel:
                    worker = farm_pb2_grpc.WorkerStub(channel)

                    ack = worker.SubmitJob(
                        job,
                        timeout=config.WORKER_ACK_TIMEOUT
                    )

            except grpc.RpcError as error:
                self.event_log.info(
                    f"worker {worker_address} unavailable "
                    f"({error.code().name}) - trying next"
                )
                continue

            if ack.accepted:
                if not self._i_am_leader():
                    return None

                if config.ENABLE_CLOCKS:
                    self.event_log.info(
                        f"clock job={job_id} sent lamport={job.lamport} "
                        f"ack lamport={ack.lamport}"
                    )

                if self.leases is not None:
                    self.leases.seed_attempts(job_id, attempt - 1)
                    self.leases.grant(job_id, ack.worker_id)

                return ack

            self.event_log.info(
                f"worker {worker_address} refused job={job_id} - trying next"
            )

        return None
    
    def _pick_task(self, request):
        if request.task_type:
            return request.task_type

        name = request.filename.lower()

        for task in config.TASK_TYPES:
            if task in name:
                return task

        return config.DEFAULT_TASK

    def _i_am_leader(self):
        return self.election is None or self.election.state == LEADER

    def _worker_dead(self, worker_id):
        if self.leases is not None and self._i_am_leader():
            self.leases.release_worker(worker_id)

    def _lease_expired(self, job_id, worker_id):
        self.event_log.info(
            f"lease ended job={job_id} worker={worker_id}"
        )

    def _requeue_job(self, job_id, next_attempt):
        if not self._i_am_leader():
            return

        signal = self._requeue_signals.get(job_id)

        if signal is None:
            self.store.fail(job_id)
            if self.dedup is not None:
                self.dedup.fail_job(job_id)
            return

        if not self.record_requeue(job_id, next_attempt):
            self.store.fail(job_id)
            if self.dedup is not None:
                self.dedup.fail_job(job_id)
            return

        event(
            self.event_log, "H10",
            f"requeued job={job_id} attempt={next_attempt}"
        )

        signal.put(next_attempt)

    def _give_up_job(self, job_id, attempts, reason=""):
        self.event_log.info(
            f"job={job_id} gave up after {attempts} attempts"
        )

        self.store.fail(job_id, reason=reason)

        if self.dedup is not None:
            self.dedup.fail_job(job_id)

    def _wait_for_outcome(self, job_id, signal, deadline):
        while True:
            if not self._i_am_leader():
                return "not_leader"

            remaining = deadline - time.monotonic()

            if remaining <= 0:
                return "timeout"

            try:
                return signal.get_nowait()
            except queue.Empty:
                pass

            if self.store.wait_done(job_id, min(0.1, remaining)):
                return "finished"

    def _log_done(
        self,
        job_id,
        status=None,
        dedup_key=None,
        worker_id="",
        detail="",
        size=0,
        attempt=None,
    ):
        """Tell every manager this job is finished so they can forget it."""
        if self.log is None or self.election is None:
            return

        command = {"op": "JOB_DONE", "job_id": job_id}

        if status is not None:
            command["status"] = status
        if dedup_key:
            command["dedup_key"] = dedup_key
        if worker_id:
            command["worker_id"] = worker_id
        if detail:
            command["detail"] = detail
        if size:
            command["size"] = size
        if attempt is not None:
            command["attempt"] = attempt

        self.log.append(self.election.term, command)

    def _fail_reply(self, job_id, task_type, detail, dedup_key=None):
        self.store.fail(job_id)
        self.store.remove(job_id)

        if self.dedup is not None:
            if dedup_key:
                self.dedup.fail(dedup_key, job_id=job_id)
            else:
                self.dedup.fail_job(job_id)

        if self.log is not None:
            self._log_done(job_id, status="FAILED", dedup_key=dedup_key)
        else:
            self._forget_job(job_id)

        self.event_log.info(
            f"job={job_id} FAILED: {detail}"
        )

        return farm_pb2.UploadReply(
            job_id=job_id,
            data=b"",
            detail=detail,
            task_type=task_type,
            won=False,
        )

    def UploadVideo(self, request, context):
        if self.election is not None and self.election.state != LEADER:
            leader = self.election.leader_id or "unknown"

            self.event_log.info(
                f"rejected upload: not the leader (leader={leader})"
            )

            context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f"NOT_LEADER leader={leader}",
            )

        task_type = self._pick_task(request)

        if task_type not in config.TASK_TYPES:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"Unknown task type: {task_type}",
            )

        # M1: the version referee. Only uploads that DECLARE a version
        # (version >= 1) go through it; phase-1 clients send version 0 and
        # skip it, so their behaviour is exactly as before.
        version_reason = ""

        if request.version >= 1:
            if config.ENABLE_CLOCKS and request.lamport:
                self.clock.recv(request.lamport)   # merge the client's stamp

            won, version_reason = self.versions.check(
                request.filename,
                request.version,
                (request.lamport, request.client_id),
            )

            if not won:
                self.event_log.info(
                    f"version race: {request.filename} v{request.version} "
                    f"from {request.client_id or '?'} declined: {version_reason}"
                )

                return farm_pb2.UploadReply(
                    job_id="-",
                    data=b"",
                    task_type=task_type,
                    detail=version_reason,
                    won=False,
                    verdict=version_reason,
                )

        if self.log is not None:
            self.apply_committed()
        if self.dedup is not None:
            self.sync_dedup()

        job_id = "J-" + uuid.uuid4().hex[:8]
        dedup_key = None

        if self.dedup is not None:
            digest = hashlib.sha256(request.data).hexdigest()

            # M4's planned key change, applied here because the key is
            # built in this file: identical bytes with a DIFFERENT declared
            # version are different inputs, so v2 of the same file is
            # processed instead of being answered from the cache.
            dedup_key = (
                f"{digest}:v{request.version}"
                if request.version >= 1 else digest
            )

            fresh, existing = self.dedup.claim(
                dedup_key,
                job_id=job_id,
                attempt=1,
            )

            if not fresh:
                if existing.status == DONE:
                    self.event_log.info(
                        f"dedup hit: {request.filename} "
                        f"already processed ({existing.detail})"
                    )

                    return farm_pb2.UploadReply(
                        job_id="-",
                        data=b"",
                        task_type=task_type,
                        detail=f"duplicate input: identical file already "
                               f"processed ({existing.detail})",
                        won=True,
                    )

                existing_job = existing.job_id or "-"
                self.event_log.info(
                    f"dedup in-progress: {request.filename} "
                    f"already running (job={existing_job} "
                    f"attempt={existing.attempt})"
                )

                return farm_pb2.UploadReply(
                    job_id=existing_job,
                    data=b"",
                    task_type=task_type,
                    detail=f"duplicate input: identical file already "
                           f"in progress (job={existing_job}, "
                           f"attempt={existing.attempt})",
                    won=False,
                )

        vers_line = (
            f" v{request.version} from {request.client_id}"
            if request.version >= 1 else ""
        )

        event(
            self.event_log, "H2",
            f"got video job={job_id} "
            f"file={request.filename}{vers_line} bytes={len(request.data)}"
        )

        self.store.create(
            job_id,
            request.filename,
            task_type,
            dedup_key=dedup_key
        )

        if dedup_key:
            self.dedup_keys[job_id] = dedup_key

        if self.log is not None and not self._replicate(
            job_id,
            request.filename,
            task_type,
            dedup_key=dedup_key
        ):
            return self._fail_reply(
                job_id,
                task_type,
                "could not copy the job to a majority of managers",
                dedup_key=dedup_key
            )

        if request.version >= 1:
            # M1: the upload survived replication - only now it consumes
            # its version slot (a retry with the same stamp can still win).
            self.versions.accept(
                request.filename,
                request.version,
                (request.lamport, request.client_id),
                job_id
            )

        signal = queue.Queue()
        self._requeue_signals[job_id] = signal

        attempt = 1
        failure = None
        deadline = time.monotonic() + config.JOB_RESULT_TIMEOUT

        try:
            while True:
                if not self._i_am_leader():
                    context.abort(
                        grpc.StatusCode.FAILED_PRECONDITION,
                        "NOT_LEADER"
                    )

                if time.monotonic() >= deadline:
                    failure = "timeout waiting for worker to finish job"
                    break

                ack = self._dispatch(
                    job_id,
                    request.data,
                    request.filename,
                    task_type,
                    attempt
                )

                if not self._i_am_leader():
                    context.abort(
                        grpc.StatusCode.FAILED_PRECONDITION,
                        "NOT_LEADER"
                    )

                if ack is None:
                    failure = (
                        "no worker available"
                        if attempt == 1
                        else "no worker available for the retry"
                    )
                    break

                event(
                    self.event_log, "H5",
                    f"worker={ack.worker_id} got job={job_id} "
                    f"task={task_type} (accepted={ack.accepted})"
                )

                outcome = self._wait_for_outcome(
                    job_id, signal, deadline
                )

                if outcome == "not_leader":
                    context.abort(
                        grpc.StatusCode.FAILED_PRECONDITION,
                        "NOT_LEADER"
                    )

                if isinstance(outcome, int):
                    attempt = outcome
                    continue

                if outcome == "timeout":
                    failure = "timeout waiting for worker to finish job"

                break

        finally:
            self._requeue_signals.pop(job_id, None)

            if self.leases is not None:
                self.leases.forget(job_id)

        if failure is not None:
            return self._fail_reply(
                job_id,
                task_type,
                failure,
                dedup_key=dedup_key
            )

        result = self.store.result(job_id)

        if result is None or self.store.state(job_id) != "DONE":
            return self._fail_reply(
                job_id,
                task_type,
                f"job failed after {attempt} attempt(s)",
                dedup_key=dedup_key
            )

        worker_id = result.worker_id or ack.worker_id
        done_detail = f"job={job_id}"
        result_size = len(result.data)

        if self.dedup is not None and dedup_key:
            self.dedup.complete(
                dedup_key,
                worker_id,
                done_detail,
                result_size,
                job_id=job_id,
                attempt=attempt,
            )

        self.store.remove(job_id)

        if self.log is not None:
            self._log_done(
                job_id,
                status=DONE,
                dedup_key=dedup_key,
                worker_id=worker_id,
                detail=done_detail,
                size=result_size,
                attempt=attempt,
            )
        else:
            self._forget_job(job_id)

        event(
            self.event_log, "H8",
            f"sending result to client job={job_id} "
            f"bytes={len(result.data)}"
        )

        context.add_callback(
            lambda: event(
                self.event_log, "H9",
                f"delivered job={job_id} - happy path complete"
            )
        )

        return farm_pb2.UploadReply(
            job_id=job_id,
            data=result.data,
            detail=result.detail,
            task_type=task_type,
            lamport=self.clock.value if config.ENABLE_CLOCKS else 0,
            won=True,
            verdict=version_reason,
        )

    def _forward_result(self, request):
        """A worker reported to a follower: pass the result on to the leader."""
        leader = self.election.leader_id

        if not leader:
            return farm_pb2.ReportAck(ok=False)

        address = (
            leader if ":" in leader
            else f"{leader}:{config.MANAGER_PORT}"
        )

        self.event_log.info(
            f"forwarding result job={request.job_id} to leader {address}"
        )

        try:
            with grpc.insecure_channel(
                address,
                options=config.CHANNEL_OPTIONS
            ) as channel:
                return farm_pb2_grpc.ManagerStub(channel).ReportResult(
                    request,
                    timeout=config.WORKER_ACK_TIMEOUT
                )

        except grpc.RpcError:
            return farm_pb2.ReportAck(ok=False)

    def Heartbeat(self, request, context):
        self.clock.recv(request.lamport)
        self.monitor.record_heartbeat(request.worker_id)

        return farm_pb2.HeartbeatAck(
            ok=True,
            lamport=self.clock.send()
        )

    def _address_of(self, worker_id):
        """The configured address whose host name is this worker's id (or "")."""
        for address in config.WORKER_ADDRESSES:
            if address.split(":")[0] == worker_id:
                return address

        return ""

    def ListWorkers(self, request, context):
        workers = [
            farm_pb2.WorkerInfo(
                worker_id=worker_id,
                address=self._address_of(worker_id),
                state=state,
                last_seen_epoch=int(last_seen),
            )
            for worker_id, state, last_seen in self.monitor.snapshot()
        ]

        return farm_pb2.WorkerList(workers=workers)

    @staticmethod
    def _is_failed_result(request):
        return (request.detail or "").startswith("FAILED:")

    def _handle_failed_result(self, request, attempt):
        job_id = request.job_id
        state = self.store.state(job_id)

        if state is None or state in ("DONE", "FAILED", "SUPERSEDED"):
            return False

        if self.store.attempt(job_id) != attempt:
            return False

        max_attempts = (
            self.leases.max_attempts
            if self.leases is not None else config.MAX_ATTEMPTS
        )

        self.event_log.info(
            f"worker={request.worker_id} failed job={job_id} "
            f"attempt={attempt}/{max_attempts}: {request.detail}"
        )

        if attempt < max_attempts:
            self._requeue_job(job_id, attempt + 1)
        else:
            self._give_up_job(job_id, attempt, reason=request.detail)

        return True

    def ReportResult(self, request, context):
        if self.election is not None and self.election.state != LEADER:
            return self._forward_result(request)

        job_id = request.job_id
        attempt = request.attempt

        if self.leases is not None:
            if attempt < 1:
                return farm_pb2.ReportAck(ok=False)

            with self._dispatch_condition:
                ready = self._dispatch_condition.wait_for(
                    lambda: job_id not in self._dispatching,
                    timeout=config.WORKER_ACK_TIMEOUT
                )

            if not ready or not self._i_am_leader():
                return farm_pb2.ReportAck(ok=False)

        else:
            attempt = attempt or 1

        if attempt != self.current_attempt(job_id):
            self.event_log.info(
                f"rejected stale result job={job_id} "
                f"attempt={attempt} "
                f"current={self.current_attempt(job_id)}"
            )

            return farm_pb2.ReportAck(ok=False)

        if self.leases is not None:
            if not self.leases.complete(
                job_id,
                request.worker_id,
                attempt=attempt
            ):
                return farm_pb2.ReportAck(ok=False)

        if config.ENABLE_CLOCKS:
            self.clock.recv(request.lamport)

            self.event_log.info(
                f"clock result job={job_id} "
                f"lamport={request.lamport} -> {self.clock.value}"
            )

        if self._is_failed_result(request):
            handled = self._handle_failed_result(request, attempt)
            return farm_pb2.ReportAck(ok=handled)

        accepted = self.store.complete(
            job_id,
            request,
            attempt=attempt
        )

        if accepted:
            event(
                self.event_log, "H7",
                f"worker={request.worker_id} done job={job_id} "
                f"bytes={len(request.data)}"
            )

        return farm_pb2.ReportAck(ok=accepted)

class RaftService(farm_pb2_grpc.RaftServicer):
    """Receives Raft RPCs from other managers."""

    def __init__(self, election, log=None, on_commit=None, event_log=None):
        self.election = election
        self.log = log
        self.on_commit = on_commit
        self.event_log = event_log or logging.getLogger("manager")

    def RequestVote(self, request, context):
        term, granted = self.election.handle_vote_request(
            request.term,
            request.candidate_id,
            request.last_log_index,
            request.last_log_term,
        )

        return farm_pb2.VoteReply(
            term=term,
            vote_granted=granted
        )

    def AppendEntries(self, request, context):
        term, ok = self.election.handle_heartbeat(
            request.term,
            request.leader_id
        )

        if not ok or self.log is None:
            return farm_pb2.AppendEntriesReply(
                term=term,
                success=ok
            )

        entries = [
            {
                "term": e.term,
                "command": json.loads(e.command)
            }
            for e in request.entries
        ]

        previous_commit = self.log.commit_index

        matched = self.log.accept(
            request.prev_log_index,
            request.prev_log_term,
            entries
        )

        if matched:
            last_new = request.prev_log_index + len(entries)

            self.log.commit_to(
                min(request.leader_commit, last_new)
            )

            if self.on_commit:
                self.on_commit()

            if entries or self.log.commit_index > previous_commit:
                self.event_log.info(
                    f"log: copied {len(entries)} entries, "
                    f"now {self.log.last_index()} in log, "
                    f"{self.log.commit_index} committed"
                )

        return farm_pb2.AppendEntriesReply(
            term=term,
            success=matched
        )


class GrpcTransport:
    """Lets ElectionNode phone the other managers. None = no answer."""

    def __init__(self, rpc_timeout=0.5, log=None, clock=None):
        self.rpc_timeout = rpc_timeout
        self.log = log
        self._clock = time.monotonic if clock is None else clock
        self._stubs = {}
        self._lock = threading.Lock()
        self._next_index = {}          # peer -> next log entry to send it
        self._leader_term = None
        self._observed_term = None
        self._peer_observations = {}   # peer -> {"reachable", "observed_at", "term"}

    def _record_peer_reachability(self, peer, reachable, term=None):
        with self._lock:
            if (
                term is not None
                and self._observed_term is not None
                and term != self._observed_term
            ):
                self._peer_observations = {}
            if term is not None:
                self._observed_term = term
            self._peer_observations[peer] = {
                "reachable": bool(reachable),
                "observed_at": self._clock(),
                "term": term,
            }

    def clear_peer_reachability(self):
        with self._lock:
            self._peer_observations = {}

    def peer_reachability(self, term=None, max_age=None):
        with self._lock:
            now = self._clock()
            result = {}
            for peer, obs in self._peer_observations.items():
                if (
                    term is not None
                    and obs["term"] is not None
                    and obs["term"] != term
                ):
                    continue
                if max_age is not None and (now - obs["observed_at"]) > max_age:
                    continue
                result[peer] = obs["reachable"]
            return result

    def _stub(self, address):
        with self._lock:
            if address not in self._stubs:
                channel = grpc.insecure_channel(address)
                self._stubs[address] = farm_pb2_grpc.RaftStub(channel)

            return self._stubs[address]

    def request_vote(
        self, peer, term, candidate_id,
        last_log_index=0, last_log_term=0
    ):
        try:
            reply = self._stub(peer).RequestVote(
                farm_pb2.VoteRequest(
                    term=term,
                    candidate_id=candidate_id,
                    last_log_index=last_log_index,
                    last_log_term=last_log_term,
                ),
                timeout=self.rpc_timeout,
            )

            self._record_peer_reachability(peer, True, term=term)
            return reply.term, reply.vote_granted

        except grpc.RpcError:
            self._record_peer_reachability(peer, False, term=term)
            return None

    def _build_append(self, peer, term, leader_id):
        if self.log is None:
            return farm_pb2.AppendEntriesRequest(
                term=term,
                leader_id=leader_id
            )

        with self._lock:
            if term != self._leader_term:        # new term: start over
                self._leader_term = term
                self._next_index = {}
                self._observed_term = term
                self._peer_observations = {}

            next_index = self._next_index.get(
                peer,
                self.log.last_index() + 1
            )

        prev = next_index - 1

        entries = [
            farm_pb2.LogEntry(
                term=e["term"],
                index=next_index + n,
                command=json.dumps(e["command"]).encode()
            )
            for n, e in enumerate(
                self.log.entries_from(next_index)
            )
        ]

        return farm_pb2.AppendEntriesRequest(
            term=term,
            leader_id=leader_id,
            prev_log_index=prev,
            prev_log_term=self.log.term_at(prev),
            entries=entries,
            leader_commit=self.log.commit_index,
        )

    def send_heartbeat(self, peer, term, leader_id):
        request = self._build_append(peer, term, leader_id)

        try:
            reply = self._stub(peer).AppendEntries(
                request,
                timeout=self.rpc_timeout
            )

            self._record_peer_reachability(peer, True, term=term)

        except grpc.RpcError:
            self._record_peer_reachability(peer, False, term=term)
            return None

        if self.log is not None and reply.term <= term:
            if reply.success:
                match = request.prev_log_index + len(request.entries)

                self._next_index[peer] = match + 1
                self.log.record_ack(match, peer, term)

            else:                                  # follower is missing older entries
                self._next_index[peer] = max(
                    1,
                    request.prev_log_index
                )

        return reply.term, reply.success


def other_managers():
    """All manager addresses except mine (NODE_ID is my name or my address)."""
    me = config.NODE_ID

    return [
        a for a in config.PEER_ADDRESSES
        if a != me and a.split(":")[0] != me
    ]


def build_election_node(transport=None, log=None):
    log_info = None

    if log is not None:
        log_info = lambda: (
            log.last_index(),
            log.term_at(log.last_index())
        )

    return ElectionNode(
        config.NODE_ID,
        other_managers(),
        transport or GrpcTransport(),
        timeout_range=(
            config.ELECTION_TIMEOUT_MIN,
            config.ELECTION_TIMEOUT_MAX
        ),
        heartbeat_every=config.RAFT_HEARTBEAT_INTERVAL,
        log_info=log_info,
    )


def serve():
    event_log = setup_logging("manager")

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        options=config.CHANNEL_OPTIONS,
    )

    election = None
    log = None

    if config.ENABLE_ELECTION:
        log = ReplicatedLog(
            config.NODE_ID,
            len(other_managers()) + 1
        )

        election = build_election_node(
            GrpcTransport(log=log),
            log
        )

    manager = Manager(election, log, event_log)

    if election:
        farm_pb2_grpc.add_RaftServicer_to_server(
            RaftService(
                election,
                log,
                manager.apply_committed,
                event_log=event_log
            ),
            server
        )

    farm_pb2_grpc.add_ManagerServicer_to_server(
        manager,
        server
    )

    server.add_insecure_port(
        f"[::]:{config.MANAGER_PORT}"
    )

    server.start()

    event_log.info(
        f"listening on port {config.MANAGER_PORT}"
    )

    if election:
        election.start()

    if config.ENABLE_HEARTBEATS:
        manager.monitor.start()

    if config.ENABLE_LEASES and manager.leases is not None:
        manager.leases.start()

    if manager.schedules is not None:
        manager.schedules.start()

    if manager.publisher is not None:
        manager.start_publish_retries()

    status_server = None
    if config.MANAGER_STATUS_PORT > 0:
        status_host = config.MANAGER_STATUS_HOST or None
        status_server = start_status_server(
            ManagerStatus(manager),
            config.MANAGER_STATUS_PORT,
            host=status_host,
        )
        event_log.info(
            f"status listening on http://{status_server.server_address[0]}:"
            f"{status_server.server_address[1]}/api/status"
        )

    try:
        server.wait_for_termination()

    except KeyboardInterrupt:
        event_log.info("received interrupt signal")

        if status_server is not None:
            status_server.shutdown()
            status_server.server_close()

        manager.stop_publish_retries()

        manager.monitor.stop()

        if manager.leases is not None:
            manager.leases.stop()

        if manager.schedules is not None:
            manager.schedules.stop()

        if election:
            election.stop()

        server.stop(grace=config.GRACE_SECONDS)


if __name__ == "__main__":
    serve()