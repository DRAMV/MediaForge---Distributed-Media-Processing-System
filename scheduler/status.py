"""Manager HTTP status adapter compatible with dashboard/status_page.py.

Exposes thread-safe, read-only snapshots of jobs, split tasks, workers,
publisher counts (when configured), and leader/quorum metadata without
mutating scheduler state or fabricating unavailable reachability values.
"""

import time

from common import config
from scheduler.election import LEADER


def _consistency_metadata():
    return {
        "model": "eventually_consistent",
        "label": "Eventually Consistent",
        "note": (
            "Manager status snapshot reflects local state-machine state "
            "and observed peer replies; followers may briefly lag the leader."
        ),
        "snapshot_epoch": time.time(),
    }


class ManagerStatus:
    """Produces JSON-serializable status snapshots for GET /api/status."""

    def __init__(self, manager, reachability_max_age=None, clock=None):
        self.manager = manager
        self.reachability_max_age = (
            max(3.0 * config.RAFT_HEARTBEAT_INTERVAL, 2.0)
            if reachability_max_age is None
            else reachability_max_age
        )
        self._clock = time.monotonic if clock is None else clock

    def _workers_snapshot(self):
        workers = []
        for worker_id, state, last_seen in self.manager.monitor.snapshot():
            workers.append({
                "worker_id": worker_id,
                "address": self.manager._address_of(worker_id) or worker_id,
                "state": state,
                "last_seen_epoch": int(last_seen),
                "concurrency": config.WORKER_CONCURRENCY,
            })
        return workers

    def _jobs_snapshot(self):
        jobs = []
        for job in self.manager.store.all_jobs():
            jobs.append({
                "job_id": job["job_id"],
                "task_id": None,
                "worker_id": job["worker_id"],
                "filename": job["filename"],
                "task": job["task_type"],
                "state": job["state"],
                "attempt": job["attempt"],
                "detail": job["reason"],
                "dedup_key": job["dedup_key"],
            })
        return jobs

    def _tasks_snapshot(self):
        tasks = []
        for task in self.manager.store.all_tasks():
            tasks.append({
                "task_id": task["task_id"],
                "job_id": task["job_id"],
                "kind": task["kind"],
                "state": task["state"],
                "attempt": task["attempt"],
                "worker_id": task["worker_id"],
                "depends_on": list(task["depends_on"]),
                "detail": task["reason"],
            })
        return tasks

    def _quorum_snapshot(self):
        election = self.manager.election
        if election is None:
            return {
                "role": LEADER,
                "leader_id": config.NODE_ID,
                "term": None,
                "reachable_managers": 1,
                "total_managers": 1,
                "quorum_size": 1,
                "has_majority": True,
                "partition_side": "majority",
            }

        role = getattr(election, "state", None)
        leader_id = getattr(election, "leader_id", None)
        term = getattr(election, "term", None)
        peers = list(getattr(election, "peers", []) or [])
        total_managers = len(peers) + 1
        quorum_size = (total_managers // 2) + 1

        reachable_managers = None
        has_majority = None
        partition_side = "unknown"

        transport = getattr(election, "transport", None)
        reach_fn = getattr(transport, "peer_reachability", None)

        if not peers:
            reachable_managers = 1
            has_majority = True
            partition_side = "majority"
        elif role == LEADER and callable(reach_fn):
            try:
                raw_observed = reach_fn(
                    term=term,
                    max_age=self.reachability_max_age,
                )
            except TypeError:
                raw_observed = reach_fn()

            now = self._clock()
            observed = {}
            for peer, entry in (raw_observed or {}).items():
                if isinstance(entry, dict):
                    obs_term = entry.get("term")
                    obs_time = entry.get("observed_at")
                    if term is not None and obs_term is not None and obs_term != term:
                        continue
                    if (
                        self.reachability_max_age is not None
                        and obs_time is not None
                        and (now - obs_time) > self.reachability_max_age
                    ):
                        continue
                    observed[peer] = bool(entry.get("reachable"))
                else:
                    observed[peer] = bool(entry)

            if observed:
                reachable_peers = sum(
                    1 for peer in peers if observed.get(peer) is True
                )
                reachable_managers = 1 + reachable_peers
                has_majority = reachable_managers >= quorum_size
                partition_side = "majority" if has_majority else "minority"

        return {
            "role": role,
            "leader_id": leader_id,
            "term": term,
            "reachable_managers": reachable_managers,
            "total_managers": total_managers,
            "quorum_size": quorum_size,
            "has_majority": has_majority,
            "partition_side": partition_side,
        }

    def _publish_counts_snapshot(self):
        publisher = getattr(self.manager, "publisher", None)
        if publisher is None:
            return {
                "available": False,
                "source": None,
                "reason": "Publisher not configured (set FARM_PUBLISHER_URL)",
            }

        client = publisher.client
        endpoint = f"{client.base_url}/counts"
        try:
            data = client.counts()
            if not isinstance(data, dict) or "publishes_by_video" not in data:
                return {
                    "available": False,
                    "source": endpoint,
                    "reason": "Publisher returned unexpected payload format",
                }
            return {
                "available": True,
                "source": endpoint,
                "distinct_idempotency_keys": data.get("distinct_idempotency_keys"),
                "distinct_videos": data.get("distinct_videos"),
                "publishes_by_video": dict(data.get("publishes_by_video") or {}),
                "publications": list(data.get("publications") or []),
            }
        except Exception as exc:
            return {
                "available": False,
                "source": endpoint,
                "reason": f"Publisher unreachable at {endpoint} ({type(exc).__name__})",
            }

    def snapshot(self):
        return {
            "consistency": _consistency_metadata(),
            "workers": self._workers_snapshot(),
            "jobs": self._jobs_snapshot(),
            "tasks": self._tasks_snapshot(),
            "quorum": self._quorum_snapshot(),
            "publish_counts": self._publish_counts_snapshot(),
        }
