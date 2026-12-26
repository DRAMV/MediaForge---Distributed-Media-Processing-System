from scheduler import log_ops


def good_split():
    return {
        "op": "SPLIT_JOB",
        "job_id": "J-1",
        "tasks": [
            {
                "task_id": "J-1.seg1",
                "kind": "transcode",
                "depends_on": []
            },
            {
                "task_id": "J-1.seg2",
                "kind": "transcode",
                "depends_on": []
            },
            {
                "task_id": "J-1.merge",
                "kind": "merge",
                "depends_on": ["J-1.seg1", "J-1.seg2"]
            },
        ]
    }


def test_a_good_split_is_accepted():
    assert log_ops.check_split_job(good_split()) == ""


def test_split_without_job_id_or_tasks_is_refused():
    assert log_ops.check_split_job({"tasks": []}) != ""
    assert log_ops.check_split_job({"job_id": "J-1"}) != ""
    assert log_ops.check_split_job(None) != ""


def test_split_with_a_bad_task_is_refused():
    command = good_split()
    command["tasks"][1]["task_id"] = "J-1.seg1"
    assert "twice" in log_ops.check_split_job(command)

    command = good_split()
    del command["tasks"][0]["kind"]
    assert "kind" in log_ops.check_split_job(command)

    command = good_split()
    command["tasks"][0] = "not a dictionary"
    assert log_ops.check_split_job(command) != ""


def test_split_with_bad_dependencies_is_refused():
    command = good_split()
    command["tasks"][2]["depends_on"] = ["J-1.nowhere"]
    assert "unknown" in log_ops.check_split_job(command)

    command = good_split()
    command["tasks"][0]["depends_on"] = ["J-1.seg1"]
    assert "itself" in log_ops.check_split_job(command)


def test_a_dependency_cycle_is_refused():
    command = {
        "op": "SPLIT_JOB",
        "job_id": "J-1",
        "tasks": [
            {"task_id": "a", "kind": "x", "depends_on": ["b"]},
            {"task_id": "b", "kind": "x", "depends_on": ["a"]},
        ]
    }

    assert "cycle" in log_ops.check_split_job(command)


def test_task_ops_need_ids_and_a_real_attempt():
    good = {
        "op": "TASK_DONE",
        "job_id": "J-1",
        "task_id": "J-1.seg1",
        "attempt": 1
    }

    assert log_ops.check_task_op(good) == ""

    for bad in (
        dict(good, attempt=0),
        dict(good, attempt="1"),
        dict(good, attempt=True),
        dict(good, task_id=""),
        {"op": "TASK_DONE"},
        None
    ):
        assert log_ops.check_task_op(bad) != ""


if __name__ == "__main__":
    test_a_good_split_is_accepted()
    test_split_without_job_id_or_tasks_is_refused()
    test_split_with_a_bad_task_is_refused()
    test_split_with_bad_dependencies_is_refused()
    test_a_dependency_cycle_is_refused()
    test_task_ops_need_ids_and_a_real_attempt()