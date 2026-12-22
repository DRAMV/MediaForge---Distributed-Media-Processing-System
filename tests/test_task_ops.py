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

def test_task_done_counts_when_it_is_for_the_current_attempt():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    follower = Manager(None, log)

    assert leader.record_task_done("J-1", "J-1.seg1", 1) is True

    follower.apply_committed()

    assert "J-1.seg1" in leader.done_tasks
    assert "J-1.seg1" in follower.done_tasks


def test_a_late_answer_from_an_old_attempt_is_ignored():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)

    leader.record_requeue("J-1", 2, task_id="J-1.seg1")
    leader.record_task_done("J-1", "J-1.seg1", 1)

    assert "J-1.seg1" not in leader.done_tasks

    leader.record_task_done("J-1", "J-1.seg1", 2)

    assert "J-1.seg1" in leader.done_tasks


def test_the_first_final_answer_wins():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)

    leader.record_task_done("J-1", "J-1.seg1", 1)
    leader.record_task_failed(
        "J-1", "J-1.seg1", 1, reason="too late"
    )

    assert "J-1.seg1" in leader.done_tasks
    assert leader.failed_tasks == {}

    leader.record_task_failed(
        "J-1", "J-1.seg2", 1, reason="gave up"
    )
    leader.record_task_done("J-1", "J-1.seg2", 1)

    assert leader.failed_tasks == {"J-1.seg2": "gave up"}
    assert "J-1.seg2" not in leader.done_tasks


def test_task_entries_are_idempotent_and_bad_ones_are_refused_or_ignored():
    log = ReplicatedLog("m1", total_nodes=1)
    logger, handler = make_logger("task-bad")
    leader = Manager(FakeElection(), log, event_log=logger)

    leader.record_task_done("J-1", "J-1.seg1", 1)
    leader.apply_committed()
    leader.apply_committed()

    assert leader.done_tasks == {"J-1.seg1"}

    try:
        leader.record_task_done("J-1", "J-1.seg1", 0)
        raise AssertionError("expected ValueError")
    except ValueError:
        pass

    log.append(1, {
        "op": "TASK_DONE",
        "job_id": "J-1",
        "task_id": "J-1.seg9",
        "attempt": 0
    })

    leader.apply_committed()

    assert "J-1.seg9" not in leader.done_tasks
    assert any(
        "ignored TASK_DONE" in line for line in handler.lines
    )


def test_a_non_leader_writes_no_task_entries():
    log = ReplicatedLog("m1", total_nodes=1)
    follower = Manager(FakeElection(state="FOLLOWER"), log)

    assert follower.record_task_done("J-1", "J-1.seg1", 1) is False
    assert follower.record_task_failed("J-1", "J-1.seg1", 1) is False
    assert log.last_index() == 0


def test_the_store_hooks_are_called_for_task_entries():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)

    done, failed = [], []

    manager.store.apply_task_done = done.append
    manager.store.apply_task_failed = failed.append

    manager.record_task_done("J-1", "J-1.seg1", 1)
    manager.record_task_failed("J-1", "J-1.seg2", 1)

    assert len(done) == 1
    assert len(failed) == 1


def test_job_done_forgets_finished_and_failed_tasks():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)

    manager.record_split("J-1", split())
    manager.record_task_done("J-1", "J-1.seg1", 1)
    manager.record_task_failed("J-1", "J-1.seg2", 1)

    log.append(1, {"op": "JOB_DONE", "job_id": "J-1"})

    manager.apply_committed()

    assert manager.done_tasks == set()
    assert manager.failed_tasks == {}

def test_ready_tasks_follow_the_log():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)
    assert manager.ready_tasks("J-1") == []
    manager.record_split("J-1", split())
    assert manager.ready_tasks("J-1") == [
        "J-1.seg1", "J-1.seg2"
    ]

    manager.record_task_done("J-1", "J-1.seg1", 1)
    assert manager.ready_tasks("J-1") == [
        "J-1.seg2"
    ]

    manager.record_task_done("J-1", "J-1.seg2", 1)
    assert manager.ready_tasks("J-1") == [
        "J-1.merge"
    ]


def test_a_stale_answer_does_not_unlock_the_merge():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)
    manager.record_split("J-1", split())
    manager.record_task_done("J-1", "J-1.seg1", 1)
    manager.record_requeue(
        "J-1",
        2,
        task_id="J-1.seg2"
    )

    manager.record_task_done(
        "J-1",
        "J-1.seg2",
        1
    )

    assert manager.ready_tasks("J-1") == [
        "J-1.seg2"
    ]

def test_the_whole_pipeline_in_log_order_on_every_manager():
    log = ReplicatedLog("m1", total_nodes=1)
    leader = Manager(FakeElection(), log)
    follower = Manager(None, log)

    tasks = split() + [
        {
            "task_id": "J-1.publish",
            "kind": "publish",
            "depends_on": ["J-1.merge"]
        }
    ]

    leader.record_split("J-1", tasks)
    leader.record_task_done(
        "J-1", "J-1.seg1", 1
    )

    leader.record_requeue(
        "J-1", 2, task_id="J-1.seg2"
    )

    # Old attempt: ignored.
    leader.record_task_done(
        "J-1", "J-1.seg2", 1
    )

    assert leader.ready_tasks("J-1") == [
        "J-1.seg2"
    ]

    # Current attempt: accepted.
    leader.record_task_done(
        "J-1", "J-1.seg2", 2
    )

    assert leader.ready_tasks("J-1") == [
        "J-1.merge"
    ]

    leader.record_task_done(
        "J-1", "J-1.merge", 1
    )

    follower.apply_committed()
    for manager in (leader, follower):

        assert manager.ready_tasks("J-1") == [
            "J-1.publish"
        ]

        assert manager.done_tasks == {
            "J-1.seg1",
            "J-1.seg2",
            "J-1.merge"
        }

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
    test_task_done_counts_when_it_is_for_the_current_attempt()
    test_a_late_answer_from_an_old_attempt_is_ignored()
    test_the_first_final_answer_wins()
    test_task_entries_are_idempotent_and_bad_ones_are_refused_or_ignored()
    test_a_non_leader_writes_no_task_entries()
    test_the_store_hooks_are_called_for_task_entries()
    test_job_done_forgets_finished_and_failed_tasks()
    test_ready_tasks_follow_the_log()
    test_a_stale_answer_does_not_unlock_the_merge()
    test_the_whole_pipeline_in_log_order_on_every_manager()