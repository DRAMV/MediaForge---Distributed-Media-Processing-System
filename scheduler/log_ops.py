"""Validation for replicated task operations.

The log contains metadata only, not video bytes.
"""

def _is_text(value):
    return isinstance(value, str) and value.strip() != ""

def _is_attempt(value):
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and value >= 1
    )

def check_split_job(command):
    if not isinstance(command, dict):
        return "command must be a dictionary"
    if not _is_text(command.get("job_id")):
        return "job_id must be a non-empty text"
    tasks = command.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        return "tasks must be a non-empty list"
    
    ids = []
    
    for task in tasks:
        if not isinstance(task, dict):
            return "every task must be a dictionary"
        
        task_id = task.get("task_id")

        if not _is_text(task_id):
            return "every task needs a task_id"
        if task_id in ids:
            return f"task_id {task_id} appears twice"

        ids.append(task_id)

        if not _is_text(task.get("kind")):
            return f"task {task_id} needs a kind"
        if not isinstance(task.get("depends_on", []), list):
            return f"depends_on of task {task_id} must be a list"
        if not isinstance(task.get("params", {}), dict):
            return f"params of task {task_id} must be a dictionary"

    for task in tasks:
        for dependency in task.get("depends_on", []):
            if dependency == task["task_id"]:
                return f"task {dependency} cannot depend on itself"
            if dependency not in ids:
                return (
                    f"task {task['task_id']} depends on "
                    f"unknown task {dependency}"
                )
    if _has_cycle(tasks):
        return "the dependencies contain a cycle"
    return ""


def _has_cycle(tasks):
    waiting = {
        t["task_id"]: set(t.get("depends_on", []))
        for t in tasks
    }
    while waiting:
        free = [
            task_id
            for task_id, deps in waiting.items()
            if not deps
        ]
        if not free:
            return True
        for task_id in free:
            del waiting[task_id]
        for deps in waiting.values():
            deps.difference_update(free)
    return False

def check_task_op(command):
    if not isinstance(command, dict):
        return "command must be a dictionary"
    if not _is_text(command.get("job_id")):
        return "job_id must be a non-empty text"
    if not _is_text(command.get("task_id")):
        return "task_id must be a non-empty text"
    if not _is_attempt(command.get("attempt")):
        return "attempt must be a whole number, at least 1"
    return ""