import contextlib
import queue
from concurrent import futures

import grpc

from common import config
from protos import farm_pb2, farm_pb2_grpc
from scheduler.node import Manager
from scheduler.replicated_log import ReplicatedLog
from tests.test_apply_log import FakeElection


class FakeWorker(farm_pb2_grpc.WorkerServicer):

    def __init__(self, worker_id, mode):
        self.worker_id = worker_id
        self.mode = mode
        self.jobs = []

    def SubmitJob(self, request, context):
        self.jobs.append((request.job_id, request.attempt))

        return farm_pb2.JobAck(
            job_id=request.job_id,
            accepted=self.mode != "refuse",
            worker_id=self.worker_id
        )


@contextlib.contextmanager
def cluster(workers, **settings):
    settings = {
        "ENABLE_LEASES": False,
        "ENABLE_DEDUP": False,
        **settings
    }

    old = {
        name: getattr(config, name)
        for name in settings
    }
    old["WORKER_ADDRESSES"] = config.WORKER_ADDRESSES

    servers = []
    manager = None

    try:
        addresses = []

        for worker in workers:
            server = grpc.server(
                futures.ThreadPoolExecutor(max_workers=4)
            )

            farm_pb2_grpc.add_WorkerServicer_to_server(
                worker, server
            )

            port = server.add_insecure_port("127.0.0.1:0")
            server.start()

            servers.append(server)
            addresses.append(f"127.0.0.1:{port}")

        config.WORKER_ADDRESSES = addresses

        for name, value in settings.items():
            setattr(config, name, value)

        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(FakeElection(), log)

        yield manager, log

    finally:
        if manager is not None and manager.leases is not None:
            manager.leases.stop()

        for server in servers:
            server.stop(0).wait()

        for name, value in old.items():
            setattr(config, name, value)


def test_dispatch_skips_refusing_worker():
    first = FakeWorker("w1", "refuse")
    second = FakeWorker("w2", "accept")

    with cluster([first, second]) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        ack = manager._dispatch(
            "J-1", b"x", "a.mp4", "transcode"
        )

        assert ack.worker_id == "w2"
        assert first.jobs == [("J-1", 1)]
        assert second.jobs == [("J-1", 1)]


def test_dispatch_returns_none_when_all_refuse():
    first = FakeWorker("w1", "refuse")
    second = FakeWorker("w2", "refuse")

    with cluster([first, second]) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        assert manager._dispatch(
            "J-1", b"x", "a.mp4", "transcode"
        ) is None


def test_dispatch_sends_attempt_number():
    worker = FakeWorker("w1", "accept")

    with cluster([worker]) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        manager._dispatch(
            "J-1", b"x", "a.mp4", "transcode", attempt=3
        )

        assert worker.jobs == [("J-1", 3)]
        
def test_dead_worker_triggers_requeue():
    with cluster([], ENABLE_LEASES=True, MAX_ATTEMPTS=3) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        signal = queue.Queue()
        manager._requeue_signals["J-1"] = signal

        manager.leases.grant("J-1", "w1")

        now = [0.0]
        manager.monitor._clock = lambda: now[0]
        manager.monitor.record_heartbeat("w1")

        now[0] += manager.monitor.dead_after + 1
        manager.monitor.check()

        assert manager.current_attempt("J-1") == 2
        assert signal.get_nowait() == 2

        assert log.entries[-1]["command"] == {
            "op": "REQUEUE_JOB",
            "job_id": "J-1",
            "attempt": 2
        }


def test_expired_lease_triggers_requeue():
    with cluster([], ENABLE_LEASES=True, MAX_ATTEMPTS=3) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        signal = queue.Queue()
        manager._requeue_signals["J-1"] = signal

        now = [0.0]
        manager.leases._clock = lambda: now[0]

        manager.leases.grant("J-1", "w1")

        now[0] += manager.leases.lease_time + 1
        manager.leases.check()

        assert signal.get_nowait() == 2
        assert manager.store.state("J-1") != "FAILED"


def test_follower_cannot_requeue_dead_worker():
    with cluster([], ENABLE_LEASES=True) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")
        manager.leases.grant("J-1", "w1")

        manager.election.state = "FOLLOWER"
        manager._worker_dead("w1")

        assert log.last_index() == 0


def test_failed_requeue_commit_fails_job():
    with cluster([], ENABLE_LEASES=True) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        signal = queue.Queue()
        manager._requeue_signals["J-1"] = signal

        manager.record_requeue = lambda job_id, attempt: False

        manager._requeue_job("J-1", 2)

        assert manager.store.state("J-1") == "FAILED"
        assert signal.empty()
        

def test_job_fails_at_attempt_limit():
    with cluster([], ENABLE_LEASES=True, MAX_ATTEMPTS=1) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        manager.leases.grant("J-1", "w1")
        manager.leases.release_worker("w1")

        assert manager.store.state("J-1") == "FAILED"
        assert log.last_index() == 0


def test_requeue_without_waiting_upload_fails_job():
    with cluster([], ENABLE_LEASES=True) as (manager, log):
        manager.store.create("J-1", "a.mp4", "transcode")

        manager._requeue_job("J-1", 2)

        assert manager.store.state("J-1") == "FAILED"
        assert log.last_index() == 0
        


class UploadContext:

    def add_callback(self, callback):
        return True

    def abort(self, code, detail):
        raise AssertionError(detail)


def test_upload_retries_after_worker_failure():
    first = FakeWorker("w1", "accept")
    second = FakeWorker("w2", "accept")

    with cluster(
        [first, second],
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
        JOB_RESULT_TIMEOUT=5
    ) as (manager, log):

        original_dispatch = manager._dispatch

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(
                job_id, data, filename, task_type, attempt
            )

            if attempt == 1:
                manager.leases.release_worker(ack.worker_id)

            else:
                result_ack = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id=ack.worker_id,
                        data=b"processed",
                        attempt=attempt
                    ),
                    None
                )

                assert result_ack.ok

            return ack

        manager._dispatch = dispatch

        reply = manager.UploadVideo(
            farm_pb2.UploadRequest(
                filename="a.mp4",
                data=b"input",
                task_type="transcode"
            ),
            UploadContext()
        )

        assert reply.won
        assert reply.data == b"processed"
        assert first.jobs == [(reply.job_id, 1)]
        assert second.jobs == [(reply.job_id, 2)]

        assert [
            entry["command"]["op"]
            for entry in log.entries
        ] == ["ENQUEUE_JOB", "REQUEUE_JOB", "JOB_DONE"]

        assert reply.job_id not in manager._requeue_signals
        assert manager.leases.get_holder(reply.job_id) is None


def test_upload_fails_at_retry_limit():
    worker = FakeWorker("w1", "accept")

    with cluster(
        [worker],
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=2,
        JOB_RESULT_TIMEOUT=5
    ) as (manager, log):

        original_dispatch = manager._dispatch

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(
                job_id, data, filename, task_type, attempt
            )

            manager.leases.release_worker(ack.worker_id)

            return ack

        manager._dispatch = dispatch

        reply = manager.UploadVideo(
            farm_pb2.UploadRequest(
                filename="a.mp4",
                data=b"input",
                task_type="transcode"
            ),
            UploadContext()
        )

        assert not reply.won

        assert worker.jobs == [
            (reply.job_id, 1),
            (reply.job_id, 2)
        ]

        assert reply.job_id not in manager._requeue_signals
        assert manager.leases.get_holder(reply.job_id) is None