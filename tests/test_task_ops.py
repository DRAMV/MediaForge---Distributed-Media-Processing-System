from scheduler.replicated_log import ReplicatedLog
from scheduler.node import Manager
from tests.test_apply_log import FakeElection, make_logger


def split(job_id="J-1"):
    return [
        {
            "task_id": job_id + ".seg1",
            "kind": "transcode",
            "depends_on": []
        },
        {
            "task_id": job_id + ".seg2",
            "kind": "transcode",
            "depends_on": []
        },
        {
            "task_id": job_id + ".merge",
            "kind": "merge",
            "depends_on": [
                job_id + ".seg1",
                job_id + ".seg2"
            ]
        },
    ]


def test_split_reaches_every_manager():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    follower = Manager(None, log)

    assert leader.record_split("J-1", split()) is True

    follower.apply_committed()

    assert len(leader.split_jobs["J-1"]) == 3
    assert follower.split_jobs == leader.split_jobs


def test_the_first_split_for_a_job_wins():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)

    leader.record_split("J-1", split())
    leader.record_split("J-1", [
        {"task_id": "J-1.only", "kind": "transcode"}
    ])

    assert len(leader.split_jobs["J-1"]) == 3


def test_a_badly_formed_split_is_refused_by_the_writer():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)

    try:
        leader.record_split("J-1", [
            {"task_id": "a", "kind": "x", "depends_on": ["zzz"]}
        ])
    except ValueError:
        assert log.last_index() == 0
        return

    raise AssertionError("expected ValueError")


def test_a_bad_split_that_reaches_the_log_is_ignored_on_apply():
    log = ReplicatedLog("m1", total_nodes=1)
    logger, handler = make_logger("bad-split")
    manager = Manager(None, log, event_log=logger)

    log.append(1, {
        "op": "SPLIT_JOB",
        "job_id": "J-1",
        "tasks": "oops"
    })

    manager.apply_committed()

    assert manager.split_jobs == {}
    assert any(
        "ignored SPLIT_JOB" in line for line in handler.lines
    )


def test_a_non_leader_writes_nothing():
    log = ReplicatedLog("m1", total_nodes=1)
    follower = Manager(FakeElection(state="FOLLOWER"), log)

    assert follower.record_split("J-1", split()) is False
    assert log.last_index() == 0


def test_split_without_a_log_works_on_a_single_manager():
    manager = Manager(None, None)

    assert manager.record_split("J-1", split()) is True
    assert "J-1" in manager.split_jobs


def test_the_store_hook_is_called_when_the_store_has_one():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)
    seen = []

    manager.store.apply_split = seen.append

    manager.record_split("J-1", split())

    assert len(seen) == 1
    assert seen[0]["job_id"] == "J-1"


def test_job_done_forgets_the_split():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)

    manager.record_split("J-1", split())

    log.append(1, {
        "op": "JOB_DONE",
        "job_id": "J-1"
    })

    manager.apply_committed()

    assert manager.split_jobs == {}
    
def test_requeue_can_name_a_task_and_old_entries_still_work():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    follower = Manager(None, log)

    assert leader.record_requeue("J-1", 2) is True
    assert leader.record_requeue(
        "J-2", 3, task_id="J-2.seg1"
    ) is True

    leader.record_requeue("J-2", 2, task_id="J-2.seg1")

    follower.apply_committed()

    assert follower.current_attempt("J-1") == 2
    assert follower.current_attempt("J-2.seg1") == 3
    assert follower.current_attempt("J-2.seg2") == 1
    assert "task_id" not in log.entries[0]["command"]


def test_requeue_without_a_log_can_name_a_task():
    manager = Manager(None, None)

    assert manager.record_requeue(
        "J-1", 2, task_id="J-1.seg1"
    ) is True

    assert manager.current_attempt("J-1.seg1") == 2


def test_job_done_forgets_the_task_attempts_too():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)

    manager.record_split("J-1", split())
    manager.record_requeue("J-1", 2, task_id="J-1.seg1")

    log.append(1, {"op": "JOB_DONE", "job_id": "J-1"})

    manager.apply_committed()

    assert manager.requeue_attempts == {}


if __name__ == "__main__":
    test_split_reaches_every_manager()
    test_the_first_split_for_a_job_wins()
    test_a_badly_formed_split_is_refused_by_the_writer()
    test_a_bad_split_that_reaches_the_log_is_ignored_on_apply()
    test_a_non_leader_writes_nothing()
    test_split_without_a_log_works_on_a_single_manager()
    test_the_store_hook_is_called_when_the_store_has_one()
    test_job_done_forgets_the_split()
    test_requeue_can_name_a_task_and_old_entries_still_work()
    test_requeue_without_a_log_can_name_a_task()
    test_job_done_forgets_the_task_attempts_too()