from scheduler.heartbeats import DEAD
from scheduler.node import Manager
from scheduler.scheduler_core import SchedulerCore, ready_task_ids


def test_round_robin_without_health_info():
    core = SchedulerCore(["a:1", "b:1", "c:1"])
    assert core.order() == ["a:1", "b:1", "c:1"]
    assert core.order() == ["b:1", "c:1", "a:1"]
    assert SchedulerCore([]).order() == []
    print("PASS plain round-robin")


def test_dead_workers_go_last():
    core = SchedulerCore(["a:1", "b:1", "c:1"], is_dead=lambda w: w == "b:1")
    assert core.order() == ["a:1", "c:1", "b:1"]     # b is dead -> last
    assert core.order() == ["c:1", "a:1", "b:1"]     # still last, turn moves on
    print("PASS dead workers are tried last")


def test_manager_asks_the_heartbeat_monitor():
    manager = Manager()
    manager.monitor.record_heartbeat("w1")
    manager.monitor._state["w1"] = DEAD               # pretend the monitor marked it
    assert manager._worker_is_dead("w1:50052") is True
    assert manager._worker_is_dead("w2:50052") is False
    assert manager._worker_is_dead("localhost:50052") is False
    print("PASS manager knows which worker is DEAD")

PIPELINE = [
    {
        "task_id": "seg1",
        "kind": "transcode",
        "depends_on": []
    },
    {
        "task_id": "seg2",
        "kind": "transcode",
        "depends_on": []
    },
    {
        "task_id": "merge",
        "kind": "merge",
        "depends_on": ["seg1", "seg2"]
    },
    {
        "task_id": "publish",
        "kind": "publish",
        "depends_on": ["merge"]
    }
]


def test_tasks_without_dependencies_are_ready_at_once():
    assert ready_task_ids(PIPELINE, []) == [
        "seg1", "seg2"
    ]

    assert ready_task_ids([], []) == []


def test_merge_waits_for_both_segments():
    assert ready_task_ids(
        PIPELINE, ["seg1"]
    ) == ["seg2"]

    assert ready_task_ids(
        PIPELINE, ["seg1", "seg2"]
    ) == ["merge"]

    assert ready_task_ids(
        PIPELINE, ["seg1", "seg2", "merge"]
    ) == ["publish"]


def test_finished_and_failed_tasks_are_not_offered_again():
    assert ready_task_ids(
        PIPELINE,
        ["seg1", "seg2", "merge", "publish"]
    ) == []

    assert ready_task_ids(
        PIPELINE,
        done_ids=["seg1"],
        failed_ids=["seg2"]
    ) == []


def test_a_failed_dependency_keeps_the_next_task_blocked():
    ready = ready_task_ids(
        PIPELINE,
        done_ids=["seg1"],
        failed_ids=["seg2"]
    )

    assert "merge" not in ready
    assert "publish" not in ready

if __name__ == "__main__":
    test_round_robin_without_health_info()
    test_dead_workers_go_last()
    test_manager_asks_the_heartbeat_monitor()
    test_tasks_without_dependencies_are_ready_at_once()
    test_merge_waits_for_both_segments()
    test_finished_and_failed_tasks_are_not_offered_again()
    test_a_failed_dependency_keeps_the_next_task_blocked()