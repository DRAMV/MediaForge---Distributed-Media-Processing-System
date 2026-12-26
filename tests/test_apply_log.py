import logging
import scheduler.node as node_module
import hashlib
import time

from common import config
from protos import farm_pb2
from scheduler.election import LEADER
from scheduler.node import Manager
from scheduler.replicated_log import ReplicatedLog

JOB = {"op": "ENQUEUE_JOB", "job_id": "J-1", "filename": "a.mp4", "task_type": "transcode"}


def test_follower_creates_then_forgets_a_job():
    log = ReplicatedLog("m1", total_nodes=1)       # one manager: commits at once
    manager = Manager(None, log)

    log.append(1, JOB)
    manager.apply_committed()
    assert manager.store.state("J-1") == "QUEUED"
    print("PASS committed ENQUEUE_JOB creates the job")

    log.append(1, {"op": "JOB_DONE", "job_id": "J-1"})
    manager.apply_committed()
    assert manager.store.state("J-1") is None
    print("PASS committed JOB_DONE removes the job")


def test_applying_twice_changes_nothing():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(None, log)
    log.append(1, JOB)
    manager.apply_committed()
    manager.apply_committed()
    assert manager.store.state("J-1") == "QUEUED"
    print("PASS applying twice is harmless")

class FakeElection:
    """Just enough of an election for record_requeue: a term and a state."""

    def __init__(self, state=LEADER):
        self.term = 1
        self.state = state


def test_requeue_is_stored_on_every_manager():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    other = Manager(None, log)                 # a second manager reading the same log
    log.append(1, JOB)
    assert leader.record_requeue("J-1", 2) is True
    assert leader.requeue_attempts == {"J-1": 2}
    other.apply_committed()
    assert other.requeue_attempts == {"J-1": 2}
    print("PASS REQUEUE_JOB reaches every manager")


def test_job_done_clears_the_attempt():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    log.append(1, JOB)
    leader.record_requeue("J-1", 2)
    log.append(1, {"op": "JOB_DONE", "job_id": "J-1"})
    leader.apply_committed()
    assert leader.requeue_attempts == {}
    print("PASS JOB_DONE clears the attempt")


def test_job_done_for_a_job_never_requeued_is_fine():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(None, log)
    log.append(1, JOB)
    log.append(1, {"op": "JOB_DONE", "job_id": "J-1"})
    manager.apply_committed()                  # must not crash
    assert manager.requeue_attempts == {}
    print("PASS JOB_DONE without a requeue does not crash")


def test_applying_a_requeue_twice_changes_nothing():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    leader.record_requeue("J-1", 2)
    leader.apply_committed()
    leader.apply_committed()
    assert leader.requeue_attempts == {"J-1": 2}
    print("PASS applying a requeue twice is harmless")


def test_a_manager_that_is_not_the_leader_writes_nothing():
    log = ReplicatedLog("m1", total_nodes=1)
    follower = Manager(FakeElection(state="FOLLOWER"), log)
    assert follower.record_requeue("J-1", 2) is False
    assert log.last_index() == 0
    assert follower.requeue_attempts == {}
    print("PASS a non-leader does not write to the log")


def test_requeue_without_a_log_is_remembered_locally():
    manager = Manager(None, None)
    assert manager.record_requeue("J-1", 2) is True
    assert manager.requeue_attempts == {"J-1": 2}
    print("PASS requeue works without a log")


def test_attempt_below_one_is_refused():
    manager = Manager(FakeElection(), ReplicatedLog("m1", total_nodes=1))
    try:
        manager.record_requeue("J-1", 0)
    except ValueError:
        print("PASS attempt 0 refused")
        return
    raise AssertionError("expected ValueError")

class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


def make_logger(name):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    handler = ListHandler()
    logger.handlers = [handler]
    logger.propagate = False
    return logger, handler


def test_replicate_logs_committed_when_it_is_committed():
    logger, handler = make_logger("replicate-ok")
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log, event_log=logger)

    assert manager._replicate("J-1", "a.mp4", "transcode") is True
    assert any("committed in log" in line for line in handler.lines)


def test_replicate_says_nothing_when_there_is_no_majority():
    logger, handler = make_logger("replicate-timeout")
    log = ReplicatedLog("m1", total_nodes=3)
    manager = Manager(FakeElection(), log, event_log=logger)

    old_timeout = node_module.REPLICATION_TIMEOUT
    node_module.REPLICATION_TIMEOUT = 0.2

    try:
        assert manager._replicate("J-1", "a.mp4", "transcode") is False
    finally:
        node_module.REPLICATION_TIMEOUT = old_timeout

    assert not any("committed in log" in line for line in handler.lines)
    
def test_unknown_log_entries_are_ignored():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(None, log)

    log.append(1, {"op": "SOMETHING_NEW", "x": 1})
    log.append(1, "not even a dictionary")
    log.append(1, {"op": []})
    log.append(1, JOB)

    manager.apply_committed()

    assert manager.store.state("J-1") == "QUEUED"


def test_a_failing_handler_does_not_stop_the_next_entries():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(
        None, log, event_log=make_logger("bad-handler")[0]
    )

    def broken(command):
        raise RuntimeError("boom")

    manager.register_op("BROKEN", broken)
    log.append(1, {"op": "BROKEN"})
    log.append(1, JOB)

    manager.apply_committed()

    assert manager.applied == 2
    assert manager.store.state("J-1") == "QUEUED"


def test_register_op_lets_others_handle_their_own_entries():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(None, log)
    seen = []

    manager.register_op("PING", seen.append)
    log.append(1, {"op": "PING", "n": 7})
    manager.apply_committed()

    assert seen == [{"op": "PING", "n": 7}]
    
def test_replicate_puts_the_dedup_key_in_the_log_entry():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)

    assert manager._replicate(
        "J-1", "a.mp4", "transcode", dedup_key="abc:v2"
    ) is True

    assert log.entries[0]["command"]["dedup_key"] == "abc:v2"

    assert manager._replicate("J-2", "b.mp4", "transcode") is True
    assert log.entries[1]["command"]["dedup_key"] is None

def test_every_manager_remembers_the_dedup_key():
    log = ReplicatedLog("m1", total_nodes=1)
    follower = Manager(None, log)

    log.append(1, dict(JOB, dedup_key="abc:v2"))
    follower.apply_committed()

    assert follower.dedup_key_of("J-1") == "abc:v2"
    assert follower.unfinished_claims() == [("J-1", "abc:v2")]


def test_the_leader_remembers_the_key_even_though_it_created_the_job_first():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)

    leader.store.create("J-1", "a.mp4", "transcode")
    log.append(1, dict(JOB, dedup_key="abc"))
    leader.apply_committed()

    assert leader.dedup_key_of("J-1") == "abc"


def test_no_key_means_none_and_job_done_forgets_the_key():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(None, log)

    log.append(1, JOB)
    manager.apply_committed()
    assert manager.dedup_key_of("J-1") is None

    log.append(1, dict(JOB, job_id="J-2", dedup_key="k2"))
    manager.apply_committed()
    assert manager.dedup_key_of("J-2") == "k2"

    log.append(1, {"op": "JOB_DONE", "job_id": "J-2"})
    manager.apply_committed()

    assert manager.dedup_key_of("J-2") is None
    assert manager.unfinished_claims() == []

def test_upload_video_writes_the_dedup_key_into_the_log():
    old_dedup = config.ENABLE_DEDUP
    old_workers = config.WORKER_ADDRESSES

    config.ENABLE_DEDUP = True
    config.WORKER_ADDRESSES = []

    try:
        log = ReplicatedLog("m1", total_nodes=1)
        manager = Manager(
            FakeElection(), log,
            event_log=make_logger("upload-key")[0]
        )

        request = farm_pb2.UploadRequest(
            filename="a.mp4",
            data=b"hello",
            task_type="transcode"
        )

        reply = manager.UploadVideo(request, None)
    finally:
        config.ENABLE_DEDUP = old_dedup
        config.WORKER_ADDRESSES = old_workers

    assert reply.detail == "no worker available"

    entry = log.entries[0]["command"]
    assert entry["op"] == "ENQUEUE_JOB"
    assert entry["dedup_key"] == hashlib.sha256(b"hello").hexdigest()
    
def manager_with_schedules(election, log):
    old = config.ENABLE_SCHEDULES
    config.ENABLE_SCHEDULES = True

    try:
        return Manager(
            election, log,
            event_log=make_logger("sched")[0]
        )
    finally:
        config.ENABLE_SCHEDULES = old


def test_a_schedule_fires_once_and_every_manager_gets_the_job():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = manager_with_schedules(FakeElection(), log)
    follower = manager_with_schedules(None, log)

    ok, detail = leader.schedules.schedule(
        "S-1", time.time() - 1, "a.mp4", "transcode"
    )

    assert ok, detail

    leader.schedules._tick()
    leader.schedules._tick()
    follower.apply_committed()

    job_id = leader.schedules.fired()["S-1"]["job_id"]

    assert len(leader.schedules.fired()) == 1
    assert leader.store.state(job_id) == "QUEUED"
    assert follower.store.state(job_id) == "QUEUED"
    assert follower.schedules.was_fired("S-1")


def test_a_follower_timer_never_fires():
    log = ReplicatedLog("m1", total_nodes=1)
    follower = manager_with_schedules(
        FakeElection(state="FOLLOWER"), log
    )

    follower.schedules._arm({
        "schedule_id": "S-1",
        "fire_at": time.time() - 1,
        "filename": "a.mp4",
        "task_type": "transcode"
    })

    follower.schedules._tick()

    assert log.last_index() == 0
    assert not follower.schedules.was_fired("S-1")


def test_single_manager_without_a_log_still_fires_schedules():
    manager = manager_with_schedules(None, None)

    assert manager.schedules.record_op is None

    ok, detail = manager.schedules.schedule(
        "S-1", time.time() - 1, "a.mp4", "transcode"
    )

    assert ok, detail

    manager.schedules._tick()

    job_id = manager.schedules.fired()["S-1"]["job_id"]

    assert manager.store.state(job_id) == "QUEUED"
    
def test_the_timer_thread_fires_a_due_schedule():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = manager_with_schedules(FakeElection(), log)

    leader.schedules.tick_interval = 0.05

    leader.schedules.schedule(
        "S-1", time.time() + 0.1, "a.mp4", "transcode"
    )

    leader.schedules.start()

    try:
        deadline = time.time() + 3

        while (
            not leader.schedules.was_fired("S-1")
            and time.time() < deadline
        ):
            time.sleep(0.05)

    finally:
        leader.schedules.stop()

    assert leader.schedules.was_fired("S-1")

if __name__ == "__main__":
    test_follower_creates_then_forgets_a_job()
    test_applying_twice_changes_nothing()
    test_requeue_is_stored_on_every_manager()
    test_job_done_clears_the_attempt()
    test_job_done_for_a_job_never_requeued_is_fine()
    test_applying_a_requeue_twice_changes_nothing()
    test_a_manager_that_is_not_the_leader_writes_nothing()
    test_requeue_without_a_log_is_remembered_locally()
    test_attempt_below_one_is_refused()
    test_replicate_logs_committed_when_it_is_committed()
    test_replicate_says_nothing_when_there_is_no_majority()
    test_unknown_log_entries_are_ignored()
    test_a_failing_handler_does_not_stop_the_next_entries()
    test_register_op_lets_others_handle_their_own_entries()
    test_replicate_puts_the_dedup_key_in_the_log_entry()
    test_every_manager_remembers_the_dedup_key()
    test_the_leader_remembers_the_key_even_though_it_created_the_job_first()
    test_no_key_means_none_and_job_done_forgets_the_key()
    test_upload_video_writes_the_dedup_key_into_the_log()
    test_a_schedule_fires_once_and_every_manager_gets_the_job()
    test_a_follower_timer_never_fires()
    test_single_manager_without_a_log_still_fires_schedules()
    test_the_timer_thread_fires_a_due_schedule()