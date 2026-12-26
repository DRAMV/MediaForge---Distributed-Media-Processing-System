import json

from protos import farm_pb2
from scheduler.node import RaftService
from scheduler.replicated_log import ReplicatedLog
from tests.test_apply_log import make_logger


class FakeElection:

    def handle_heartbeat(self, term, leader_id):
        return term, True


def entry(job_id):
    command = json.dumps({
        "op": "ENQUEUE_JOB",
        "job_id": job_id
    }).encode()

    return farm_pb2.LogEntry(
        term=1,
        command=command
    )


def test_a_follower_logs_how_many_entries_it_copied():
    logger, handler = make_logger("raft-service")
    log = ReplicatedLog("m2", total_nodes=3)

    service = RaftService(
        FakeElection(),
        log,
        event_log=logger
    )

    request = farm_pb2.AppendEntriesRequest(
        term=1,
        leader_id="m1",
        prev_log_index=0,
        prev_log_term=0,
        leader_commit=2,
        entries=[entry("J-1"), entry("J-2")]
    )

    reply = service.AppendEntries(request, None)

    assert reply.success
    assert handler.lines == [
        "log: copied 2 entries, now 2 in log, 2 committed"
    ]


def test_a_plain_heartbeat_logs_nothing():
    logger, handler = make_logger("raft-service-quiet")
    log = ReplicatedLog("m2", total_nodes=3)

    service = RaftService(
        FakeElection(),
        log,
        event_log=logger
    )

    request = farm_pb2.AppendEntriesRequest(
        term=1,
        leader_id="m1",
        prev_log_index=0,
        prev_log_term=0,
        leader_commit=0
    )

    assert service.AppendEntries(request, None).success
    assert handler.lines == []


def test_a_refused_append_logs_nothing():
    logger, handler = make_logger("raft-service-refused")
    log = ReplicatedLog("m2", total_nodes=3)

    service = RaftService(
        FakeElection(),
        log,
        event_log=logger
    )

    request = farm_pb2.AppendEntriesRequest(
        term=1,
        leader_id="m1",
        prev_log_index=5,
        prev_log_term=1,
        leader_commit=0,
        entries=[entry("J-9")]
    )

    assert not service.AppendEntries(request, None).success
    assert handler.lines == []


def test_commit_only_heartbeat_logs_progress():
    logger, handler = make_logger("raft-service-commit")
    log = ReplicatedLog("m2", total_nodes=3)

    service = RaftService(
        FakeElection(),
        log,
        event_log=logger
    )

    request = farm_pb2.AppendEntriesRequest(
        term=1,
        leader_id="m1",
        leader_commit=0,
        entries=[entry("J-1")]
    )

    assert service.AppendEntries(request, None).success

    heartbeat = farm_pb2.AppendEntriesRequest(
        term=1,
        leader_id="m1",
        prev_log_index=1,
        prev_log_term=1,
        leader_commit=1
    )

    assert service.AppendEntries(heartbeat, None).success

    assert handler.lines[-1] == (
        "log: copied 0 entries, now 1 in log, 1 committed"
    )


if __name__ == "__main__":
    test_a_follower_logs_how_many_entries_it_copied()
    test_a_plain_heartbeat_logs_nothing()
    test_a_refused_append_logs_nothing()
    test_commit_only_heartbeat_logs_progress()