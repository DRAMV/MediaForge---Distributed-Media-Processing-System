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