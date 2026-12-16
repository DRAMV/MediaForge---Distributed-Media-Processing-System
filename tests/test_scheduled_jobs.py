#!/usr/bin/env python3
"""Stub tests for scheduler/scheduled_jobs.py - no grpc, no real cluster.

Simulates a 2-manager farm:
  - one shared "log": record_op() applies the command to BOTH nodes'
    tables immediately and returns True (that is what "committed" means),
    unless commit_ok=False (majority lost) or we are not the leader.
  - a leadership flag both tables' is_leader() read.
"""
import sys
import time
from pathlib import Path


def _find_repo(start):
    """Walk up from this file until a folder with common/config.py shows up,
    so the test runs from the repo root OR the tests/ folder."""
    for candidate in (start, *start.parents):
        if (candidate / "common" / "config.py").exists():
            return candidate
    raise SystemExit("save this file inside the MediaForge repo "
                     "(repo root or tests/)")


REPO = _find_repo(Path(__file__).resolve().parent)
sys.path.insert(0, str(REPO))

from common import config  # noqa: E402
from scheduler.scheduled_jobs import ScheduleTable  # noqa: E402


class FakeCluster:
    """The 'log' + 'election' both nodes share."""

    def __init__(self):
        self.leader = True
        self.commit_ok = True
        self.tables = {}
        self.appended = []

    def record_op(self, command):
        if not self.leader:
            return False
        if not self.commit_ok:
            return False
        self.appended.append(command)
        for table in self.tables.values():
            table.apply_op(command)
        return True


class EnqueueCounter:
    def __init__(self, name):
        self.name = name
        self.jobs = []

    def __call__(self, job_id, filename, task_type):
        self.jobs.append((job_id, filename, task_type))


def wait_until(fn, timeout=3.0, what=""):
    end = time.time() + timeout
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.02)
    return False


passed = []


def check(label, ok, detail=""):
    passed.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {label}" + (f" - {detail}" if detail and not ok else ""))


def make_pair(cluster):
    lead_c, foll_c = EnqueueCounter("leader"), EnqueueCounter("follower")
    lead = ScheduleTable(tick=0.05)
    foll = ScheduleTable(tick=0.05)
    for t, counter in ((lead, lead_c), (foll, foll_c)):
        t.record_op = cluster.record_op
        t.enqueue = counter
        t.is_leader = lambda: cluster.leader
    cluster.tables = {"leader": lead, "follower": foll}
    return lead, foll, lead_c, foll_c


# ---------------------------------------------------------------- A: armed
cluster = FakeCluster()
lead, foll, lead_c, foll_c = make_pair(cluster)
ok, detail = lead.schedule("S-1", time.time() + 0.3, "assets/sample.mp4", "transcode",
                           client_id="alice")
check("A1 leader.schedule accepted", ok, detail)
check("A2 leader armed", lead.is_armed("S-1"))
check("A3 follower armed too (from the log)", foll.is_armed("S-1"))
check("A4 bad task rejected", lead.schedule("S-bad", time.time() + 5, "x.mp4", "nope")[0] is False)
check("A5 empty id rejected", lead.schedule("", time.time() + 5, "x.mp4", "transcode")[0] is False)
check("A6 bad fire_at rejected", lead.schedule("S-bad2", "soon", "x.mp4", "transcode")[0] is False)
lead.start(); foll.start()

# ------------------------------------- B: leader fires once, follower never
check("B1 leader fired", wait_until(lambda: lead.was_fired("S-1")))
check("B2 follower marked fired via log", wait_until(lambda: foll.was_fired("S-1")))
check("B3 job created exactly once on leader", len(lead_c.jobs) == 1, str(lead_c.jobs))
check("B4 job created exactly once on follower", len(foll_c.jobs) == 1, str(foll_c.jobs))
same = lead_c.jobs and foll_c.jobs and lead_c.jobs[0][0] == foll_c.jobs[0][0]
check("B5 same job_id on both nodes", bool(same))
check("B6 no longer pending", not lead.is_armed("S-1") and not foll.is_armed("S-1"))

# ------------------------------------------- C: duplicate fire is ignored
detail = lead.apply_op({"op": "FIRE_SCHEDULE", "schedule_id": "S-1",
                        "job_id": "J-evil", "filename": "x", "task_type": "transcode"})
check("C1 duplicate FIRE_SCHEDULE ignored", "ignored duplicate" in detail, detail)
check("C2 no second job created", len(lead_c.jobs) == 1)

# ------------------------------------- D: failed commit retried, still once
lead.schedule("S-2", time.time() + 0.3, "assets/sample.mp4", "thumbnail")  # commits fine
check("D0 S-2 armed while commits work", lead.is_armed("S-2"))
cluster.commit_ok = False                        # majority lost from now on
time.sleep(0.5)                                  # fire_at passes, ticks fail
check("D1 uncommitted fire is NOT marked", not lead.was_fired("S-2") and len(lead_c.jobs) == 1,
      f"fired={lead.was_fired('S-2')} jobs={lead_c.jobs}")
cluster.commit_ok = True
check("D2 fires after commit works again", wait_until(lambda: len(lead_c.jobs) == 2))
check("D3 fired exactly once (no dupes)", len(foll_c.jobs) == 2, str(foll_c.jobs))

# --------------------------------------------------- E: failover, no loss
lead.schedule("S-3", time.time() + 0.4, "assets/sample.mp4", "subtitles")  # leader still alive
check("E1 schedule armed on BOTH nodes while leader alive", lead.is_armed("S-3") and foll.is_armed("S-3"))
cluster.leader = False                           # leader dies before fire_at
lead.stop()
time.sleep(0.6)                                  # fire_at passes with no leader
check("E2 nothing fired while no leader", not foll.was_fired("S-3"))
cluster.leader = True                            # follower wins the election
check("E3 new leader fires the orphaned schedule", wait_until(lambda: foll.was_fired("S-3")))
check("E4 exactly once across failover", len(foll_c.jobs) == 3, str(foll_c.jobs))
foll.stop()

# --------------------------------------------------- F: single-manager mode
solo_c = EnqueueCounter("solo")
solo = ScheduleTable(tick=0.05)                    # record_op stays None
solo.enqueue = solo_c
ok, detail = solo.schedule("S-4", time.time() - 0.01, "clip.mp4", "transcode")
check("F1 single-manager schedule accepted", ok, detail)
solo.start()
check("F2 fires locally without any log", wait_until(lambda: len(solo_c.jobs) == 1))
solo.stop()

# ------------------------------------------------------- G: not-yet-due
cluster2 = FakeCluster()
l2, f2, lc2, fc2 = make_pair(cluster2)
l2.schedule("S-5", time.time() + 60, "later.mp4", "transcode")
l2.start(); f2.start()
time.sleep(0.3)
check("G1 future schedule not fired yet", not lc2.jobs and not fc2.jobs)
l2.stop(); f2.stop()

# --------------------------------------------- H: the live-farm demo hook
config.DEMO_SCHEDULE_IN = 0.3                    # what FARM_DEMO_SCHEDULE_IN does
demo_c = EnqueueCounter("demo")
demo = ScheduleTable(tick=0.05)                  # no record_op/is_leader: single-manager
demo.enqueue = demo_c
demo.start()
check("H1 demo hook armed one schedule", wait_until(lambda: bool(demo.pending()) or demo.fired()))
check("H2 demo schedule fired once", wait_until(lambda: len(demo_c.jobs) == 1))
check("H3 fired table holds exactly one entry", len(demo.fired()) == 1)
config.DEMO_SCHEDULE_IN = 0.0
demo.stop()

print(f"\n{sum(passed)}/{len(passed)} checks passed")
sys.exit(0 if all(passed) else 1)
