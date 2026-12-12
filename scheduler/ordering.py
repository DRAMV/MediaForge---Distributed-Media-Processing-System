"""scheduler/ordering.py - M1 (Time & Ordering).

The referee for notebook notes (the shared replicated log).

clock.py builds the stamps; this file decides what each note
MEANS for a job, so that every manager reaches the SAME conclusion
from the SAME notebook - including a fresh boss that took over
after a crash and has no memory, only the notebook.
"""

from dataclasses import dataclass

from common.clock import happens_before

APPLY = "APPLY"      # note is valid - change the job's state
IGNORE = "IGNORE"    # note is stale/duplicate/nonsense - skip it (not an error)

KNOWN_OPS = ("ENQUEUE_JOB", "REQUEUE_JOB", "JOB_DONE")


@dataclass
class JobRecord:
    """What a manager knows about one job, derived from the notebook alone.

    attempt:    highest try number seen (0 = never requeued)
    last_stamp: (lamport, owner) of the newest note applied to this job
    done:       True once a valid JOB_DONE was applied

    M4's JobStore keeps one JobRecord per job."""
    job_id: str
    attempt: int = 0
    last_stamp: tuple = None
    done: bool = False


def _stamp_of(note: dict) -> tuple:
    """Pull the (lamport, owner) stamp out of a note as a proper pair.

    Notes travel as JSON text, which stores our pair as a plain list
    [41, "manager-1"]; convert it back to the pair for comparisons.
    Missing stamp -> None (old phase-1 notes carry none)."""
    stamp = note.get("stamp")
    if not stamp:
        return None
    return (stamp[0], stamp[1])


def decide(note: dict, job: JobRecord) -> tuple:
    """Judge one note for one job. Returns (APPLY or IGNORE, reason).

    Pure referee: it READS the job's record but never changes it.
    The caller changes state (via apply_note) only on APPLY. The
    reason string goes to the log so demos show WHY a note was
    skipped."""
    op = note.get("op")
    if op not in KNOWN_OPS:
        return IGNORE, "unknown note type"

    if op == "ENQUEUE_JOB":
        if job is None:
            return APPLY, "new job"
        return IGNORE, "job already known (duplicate enqueue)"

    # every other op needs the job to exist first
    if job is None:
        return IGNORE, f"{op} for unknown job"

    if op == "REQUEUE_JOB":
        if job.done:
            return IGNORE, "job already finished - will not resurrect"
        if note.get("attempt", 0) <= job.attempt:
            return IGNORE, "old or duplicate requeue"
        return APPLY, f"requeue to attempt {note.get('attempt')}"

    # op == "JOB_DONE"
    if job.done:
        return IGNORE, "job already finished (duplicate done)"
    requeue_stamp = job.last_stamp
    result_stamp = _stamp_of(note)
    if requeue_stamp and result_stamp and happens_before(result_stamp, requeue_stamp):
        return IGNORE, "stale result from a fired worker (older than the retry)"
    return APPLY, "job finished"


def apply_note(note: dict, job: JobRecord) -> JobRecord:
    """Return the UPDATED record after an APPLY decision.

    Only called when decide() said APPLY. Builds a fresh record
    instead of editing the old one, so anything still holding the
    old record keeps seeing the old state."""
    stamp = _stamp_of(note)
    op = note.get("op")
    if op == "ENQUEUE_JOB":
        return JobRecord(job_id=note["job_id"], attempt=0,
                         last_stamp=stamp, done=False)
    if op == "REQUEUE_JOB":
        return JobRecord(job_id=job.job_id,
                         attempt=note.get("attempt", job.attempt),
                         last_stamp=stamp or job.last_stamp, done=False)
    # op == "JOB_DONE"
    return JobRecord(job_id=job.job_id, attempt=job.attempt,
                     last_stamp=stamp or job.last_stamp, done=True)


def replay(notes) -> dict:
    """Rebuild all job records by walking the notebook IN ORDER.

    Every manager calls this with the same notebook and must get the
    same result: same notes in, same state out, on any machine.
    Used at manager startup (fresh boss after a crash) and in tests."""
    records = {}
    for note in notes:
        job_id = note.get("job_id")
        if job_id is None:
            continue
        job = records.get(job_id)
        decision, _reason = decide(note, job)
        if decision == APPLY:
            records[job_id] = apply_note(note, job)
    return records