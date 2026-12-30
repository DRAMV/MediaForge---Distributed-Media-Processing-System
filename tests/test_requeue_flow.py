import contextlib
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