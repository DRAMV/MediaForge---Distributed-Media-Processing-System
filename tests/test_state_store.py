from scheduler.state_store import (
    ASSIGNED,
    DONE,
    FAILED,
    QUEUED,
    READY,
    RUNNING,
    SUPERSEDED,
    WAITING,
    JobStore,
)


def _sample_split(job_id="J-1"):
    return {
        "op": "SPLIT_JOB",
        "job_id": job_id,
        "tasks": [
            {"task_id": f"{job_id}.seg1", "kind": "transcode", "depends_on": []},
            {"task_id": f"{job_id}.seg2", "kind": "transcode", "depends_on": []},
            {
                "task_id": f"{job_id}.merge",
                "kind": "merge",
                "depends_on": [f"{job_id}.seg1", f"{job_id}.seg2"],
            },
            {
                "task_id": f"{job_id}.publish",
                "kind": "publish",
                "depends_on": [f"{job_id}.merge"],
                "params": {"video_id": "demo.mp4", "version": "v1"},
            },
        ],
    }


def test_assign_unknown_job_does_not_crash():
    store = JobStore()
    assert store.assign("J-nope", "worker-1") is False
    print("PASS assign on an unknown job returns False")


def test_assign_known_job():
    store = JobStore()
    store.create("J-1", "a.mp4", "transcode")
    assert store.assign("J-1", "worker-1") is True
    assert store.state("J-1") == ASSIGNED
    print("PASS assign marks the job ASSIGNED")


def test_split_job_creates_dag_and_unlocks_dependents():
    completed_events = []
    store = JobStore(on_task_done=lambda task, job: completed_events.append((task["task_id"], job["job_id"])))
    store.create("J-1", "demo.mp4", "transcode", dedup_key="abc:v1")

    assert store.apply_split(_sample_split("J-1")) is True
    assert store.ready_tasks("J-1") == ["J-1.seg1", "J-1.seg2"]
    assert store.task_state("J-1.merge") == WAITING
    assert store.task_state("J-1.publish") == WAITING

    # WAITING task cannot be assigned or completed
    assert store.assign_task("J-1.merge", "worker-1", attempt=1) is False
    assert store.complete_task("J-1.merge", attempt=1) is False

    # Normal READY -> ASSIGNED -> RUNNING -> DONE flow for seg1 and seg2
    assert store.assign_task("J-1.seg1", "worker-1", attempt=1) is True
    assert store.start_task("J-1.seg1", worker_id="worker-2", attempt=1) is False
    assert store.start_task("J-1.seg1", worker_id="worker-1", attempt=1) is True
    assert store.task_state("J-1.seg1") == RUNNING
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.seg1", "attempt": 1}) is True

    # Merge still waits for seg2
    assert store.task_state("J-1.merge") == WAITING
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.seg2", "attempt": 1}) is True
    assert store.task_state("J-1.merge") == READY
    assert store.ready_tasks("J-1") == ["J-1.merge"]

    # Completing merge unlocks publish
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.merge", "attempt": 1}) is True
    assert store.task_state("J-1.publish") == READY
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-1", "task_id": "J-1.publish", "attempt": 1}) is True
    assert store.task_state("J-1.publish") == DONE
    assert [tid for tid, _ in completed_events] == ["J-1.seg1", "J-1.seg2", "J-1.merge", "J-1.publish"]
    print("PASS split DAG unlocks dependents in dependency order")


def test_split_job_validation_rejects_cycles_duplicates_and_second_split():
    store = JobStore()
    # Cycle: a -> b -> a
    cyclic = {
        "op": "SPLIT_JOB",
        "job_id": "J-cyc",
        "tasks": [
            {"task_id": "a", "kind": "transcode", "depends_on": ["b"]},
            {"task_id": "b", "kind": "transcode", "depends_on": ["a"]},
        ],
    }
    assert store.apply_split(cyclic) is False

    # Unknown dependency
    unknown_dep = {
        "op": "SPLIT_JOB",
        "job_id": "J-bad",
        "tasks": [
            {"task_id": "a", "kind": "transcode", "depends_on": ["missing"]},
        ],
    }
    assert store.apply_split(unknown_dep) is False

    # First split wins; second split for same job is rejected
    assert store.apply_split(_sample_split("J-1")) is True
    assert store.apply_split(_sample_split("J-1")) is False
    print("PASS split validation rejects cycles, unknown deps, and duplicate splits")


def test_requeue_job_and_stale_attempt_protection():
    store = JobStore()
    store.create("J-1", "a.mp4", "transcode", dedup_key="k1")
    assert store.state("J-1") == QUEUED
    assert store.attempt("J-1") == 1
    assert store.dedup_key("J-1") == "k1"

    assert store.assign("J-1", "worker-1", attempt=1) is True
    assert store.start("J-1", worker_id="worker-1", attempt=1) is True
    assert store.state("J-1") == RUNNING

    # Requeue to attempt 2 via committed op
    assert store.apply_requeue({"op": "REQUEUE_JOB", "job_id": "J-1", "attempt": 2}) is True
    assert store.state("J-1") == READY
    assert store.attempt("J-1") == 2
    assert store.attempt_state("J-1", 1) == SUPERSEDED
    assert store.attempt_state("J-1", 2) == READY

    # Stale attempt 1 completion, assignment, and omitted-attempt completion are rejected
    assert store.assign("J-1", "worker-1", attempt=1) is False
    assert store.complete("J-1", "stale-result", attempt=1) is False
    assert store.complete("J-1", "ambiguous-result") is False
    assert store.fail("J-1", attempt=1, reason="stale") is False

    # Attempt 2 succeeds
    assert store.assign("J-1", "worker-2", attempt=2) is True
    assert store.complete("J-1", "fresh-result", attempt=2) is True
    assert store.state("J-1") == DONE
    assert store.result("J-1") == "fresh-result"
    assert store.attempt_state("J-1", 2) == DONE
    assert store.wait_done("J-1", 0.01) is True
    print("PASS job requeue supersedes attempt 1 and blocks stale results")


def test_requeue_task_and_stale_task_completion_rejected():
    store = JobStore()
    store.apply_split(_sample_split("J-2"))

    assert store.assign_task("J-2.seg1", "worker-1", attempt=1) is True
    assert store.apply_requeue({"op": "REQUEUE_JOB", "job_id": "J-2", "task_id": "J-2.seg1", "attempt": 2}) is True
    assert store.task_attempt("J-2.seg1") == 2
    assert store.task_state("J-2.seg1") == READY
    assert store.task_attempt_state("J-2.seg1", 1) == SUPERSEDED

    # Stale attempt 1 results (both DONE and FAILED) must be rejected
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-2", "task_id": "J-2.seg1", "attempt": 1}) is False
    assert store.apply_task_failed({"op": "TASK_FAILED", "job_id": "J-2", "task_id": "J-2.seg1", "attempt": 1, "reason": "late"}) is False
    assert store.task_state("J-2.seg1") == READY

    # Current attempt 2 succeeds
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-2", "task_id": "J-2.seg1", "attempt": 2}) is True
    assert store.task_state("J-2.seg1") == DONE
    assert store.task_attempt_state("J-2.seg1", 2) == DONE
    print("PASS task requeue blocks stale TASK_DONE and TASK_FAILED")


def test_failed_task_keeps_dependents_waiting():
    store = JobStore()
    store.apply_split(_sample_split("J-3"))
    assert store.apply_task_done({"op": "TASK_DONE", "job_id": "J-3", "task_id": "J-3.seg1", "attempt": 1}) is True
    assert store.apply_task_failed({"op": "TASK_FAILED", "job_id": "J-3", "task_id": "J-3.seg2", "attempt": 1, "reason": "crash"}) is True
    assert store.task_state("J-3.seg2") == FAILED
    assert store.task("J-3.seg2")["reason"] == "crash"
    assert store.task_state("J-3.merge") == WAITING
    assert store.ready_tasks("J-3") == []
    print("PASS failed task keeps downstream dependents WAITING")


def test_supersede_and_apply_committed_op():
    store = JobStore()
    assert store.apply_committed_op({
        "op": "ENQUEUE_JOB",
        "job_id": "J-4",
        "filename": "clip.mp4",
        "task_type": "transcode",
        "dedup_key": "sha:v1",
    }) is True
    assert store.dedup_key("J-4") == "sha:v1"
    assert store.apply_committed_op(_sample_split("J-4")) is True
    assert store.supersede("J-4") is True
    assert store.state("J-4") == SUPERSEDED
    assert all(t["state"] == SUPERSEDED for t in store.tasks_for_job("J-4"))

    assert store.apply_committed_op({"op": "JOB_DONE", "job_id": "J-4"}) is True
    assert store.state("J-4") is None
    assert store.tasks_for_job("J-4") == []
    print("PASS supersede and apply_committed_op lifecycle work")


if __name__ == "__main__":
    test_assign_unknown_job_does_not_crash()
    test_assign_known_job()
    test_split_job_creates_dag_and_unlocks_dependents()
    test_split_job_validation_rejects_cycles_duplicates_and_second_split()
    test_requeue_job_and_stale_attempt_protection()
    test_requeue_task_and_stale_task_completion_rejected()
    test_failed_task_keeps_dependents_waiting()
    test_supersede_and_apply_committed_op()
    print("PASS all state_store tests")
