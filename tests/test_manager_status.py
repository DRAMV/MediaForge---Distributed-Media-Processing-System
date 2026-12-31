import json
import urllib.request
from types import SimpleNamespace

from dashboard.status_page import ClusterStatus, start_status_server
from scheduler.election import FOLLOWER, LEADER
from scheduler.node import Manager
from scheduler.replicated_log import ReplicatedLog
from scheduler.status import ManagerStatus
from tests.test_apply_log import FakeElection
from tests.test_manager_publisher import _mock_publisher_server, _pipeline_tasks


class _FakeTransport:
    def __init__(self, reachability):
        self._reachability = dict(reachability)

    def peer_reachability(self):
        return dict(self._reachability)


class _ClusterElection:
    def __init__(self, state, leader_id, term, peers, reachability=None):
        self.state = state
        self.leader_id = leader_id
        self.term = term
        self.peers = list(peers)
        self.transport = (
            _FakeTransport(reachability) if reachability is not None else None
        )


def test_manager_status_reports_jobs_tasks_attempts_and_workers():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)

    assert manager._replicate("J-1", "clip.mp4", "transcode", dedup_key="k1")
    assert manager.record_requeue("J-1", 2)
    assert manager.record_split("J-1", _pipeline_tasks("J-1", "vid-1", "v1"))
    assert manager.record_task_done("J-1", "J-1.merge", 1)
    assert manager.record_requeue("J-1", 2, task_id="J-1.publish")
    manager.monitor.record_heartbeat("worker-1")

    snap = ManagerStatus(manager).snapshot()

    assert snap["consistency"]["model"] == "eventually_consistent"
    assert len(snap["jobs"]) == 1
    assert snap["jobs"][0]["job_id"] == "J-1"
    assert snap["jobs"][0]["state"] == "READY"
    assert snap["jobs"][0]["attempt"] == 2
    assert snap["jobs"][0]["dedup_key"] == "k1"

    tasks_by_id = {t["task_id"]: t for t in snap["tasks"]}
    assert tasks_by_id["J-1.merge"]["state"] == "DONE"
    assert tasks_by_id["J-1.merge"]["attempt"] == 1
    assert tasks_by_id["J-1.publish"]["job_id"] == "J-1"
    assert tasks_by_id["J-1.publish"]["state"] == "READY"
    assert tasks_by_id["J-1.publish"]["attempt"] == 2
    assert tasks_by_id["J-1.publish"]["depends_on"] == ["J-1.merge"]

    assert len(snap["workers"]) == 1
    assert snap["workers"][0]["worker_id"] == "worker-1"
    assert snap["workers"][0]["state"] == "ALIVE"

    print("PASS ManagerStatus reports real jobs, tasks, attempts, and workers")


def test_quorum_fields_for_single_manager_leader_majority_minority_and_follower():
    # Single-manager mode (election=None)
    single_mgr = Manager(None, None)
    q_single = ManagerStatus(single_mgr).snapshot()["quorum"]
    assert q_single["role"] == LEADER
    assert q_single["total_managers"] == 1
    assert q_single["quorum_size"] == 1
    assert q_single["reachable_managers"] == 1
    assert q_single["has_majority"] is True
    assert q_single["partition_side"] == "majority"

    peers = ["m2:50051", "m3:50051", "m4:50051", "m5:50051"]

    # 5-node LEADER with majority reachable (self + 3 peers = 4/5)
    el_maj = _ClusterElection(
        LEADER,
        "manager-1",
        5,
        peers,
        {"m2:50051": True, "m3:50051": True, "m4:50051": True, "m5:50051": False},
    )
    q_maj = ManagerStatus(Manager(el_maj, None)).snapshot()["quorum"]
    assert q_maj["role"] == LEADER
    assert q_maj["leader_id"] == "manager-1"
    assert q_maj["term"] == 5
    assert q_maj["total_managers"] == 5
    assert q_maj["quorum_size"] == 3
    assert q_maj["reachable_managers"] == 4
    assert q_maj["has_majority"] is True
    assert q_maj["partition_side"] == "majority"

    # 5-node LEADER in minority partition (self + 1 peer = 2/5)
    el_min = _ClusterElection(
        LEADER,
        "manager-1",
        5,
        peers,
        {"m2:50051": True, "m3:50051": False, "m4:50051": False, "m5:50051": False},
    )
    q_min = ManagerStatus(Manager(el_min, None)).snapshot()["quorum"]
    assert q_min["reachable_managers"] == 2
    assert q_min["has_majority"] is False
    assert q_min["partition_side"] == "minority"

    # 5-node LEADER with no peer replies observed yet -> honest unknown, not assumed reachable
    el_unseen = _ClusterElection(LEADER, "manager-1", 5, peers, {})
    q_unseen = ManagerStatus(Manager(el_unseen, None)).snapshot()["quorum"]
    assert q_unseen["total_managers"] == 5
    assert q_unseen["quorum_size"] == 3
    assert q_unseen["reachable_managers"] is None
    assert q_unseen["has_majority"] is None
    assert q_unseen["partition_side"] == "unknown"

    # 5-node FOLLOWER -> does not fabricate reachability
    el_fol = _ClusterElection(FOLLOWER, "manager-2", 6, peers, {})
    q_fol = ManagerStatus(Manager(el_fol, None)).snapshot()["quorum"]
    assert q_fol["role"] == FOLLOWER
    assert q_fol["leader_id"] == "manager-2"
    assert q_fol["term"] == 6
    assert q_fol["total_managers"] == 5
    assert q_fol["quorum_size"] == 3
    assert q_fol["reachable_managers"] is None
    assert q_fol["has_majority"] is None
    assert q_fol["partition_side"] == "unknown"

    print("PASS quorum reports observed majority/minority and handles unknown reachability honestly")


def test_dashboard_cluster_status_consumes_manager_api_status():
    peers = ["m2:50051", "m3:50051", "m4:50051", "m5:50051"]
    election = _ClusterElection(
        LEADER,
        "manager-1",
        3,
        peers,
        {"m2:50051": True, "m3:50051": True, "m4:50051": False, "m5:50051": False},
    )

    with _mock_publisher_server() as (_state, pub_url):
        log = ReplicatedLog("manager-1", total_nodes=1)
        manager = Manager(election, log)
        assert manager._replicate("J-9", "demo.mp4", "transcode")
        assert manager.record_split("J-9", _pipeline_tasks("J-9", "vid-9", "v1"))
        assert manager.record_task_done("J-9", "J-9.merge", 1)
        assert manager.record_task_done("J-9", "J-9.publish", 1)

        server = start_status_server(ManagerStatus(manager), 0, host="127.0.0.1")
        port = server.server_address[1]
        mgr_url = f"http://127.0.0.1:{port}"
        try:
            # Direct GET /api/status check
            with urllib.request.urlopen(f"{mgr_url}/api/status", timeout=2.0) as resp:
                assert resp.status == 200
                raw = json.loads(resp.read().decode("utf-8"))
                assert raw["publish_counts"]["available"] is True
                assert raw["publish_counts"]["publishes_by_video"] == {"vid-9": 1}

            # Dashboard ClusterStatus consumption check
            cluster_status = ClusterStatus(
                [],
                publisher_url=pub_url,
                manager_url=mgr_url,
                timeout=2.0,
            )
            dash_snap = cluster_status.snapshot()
            assert dash_snap["tasks"]["available"] is True
            assert len(dash_snap["tasks"]["items"]) == 2
            pub_task = [
                t for t in dash_snap["tasks"]["items"] if t["task_id"] == "J-9.publish"
            ][0]
            assert pub_task["state"] == "DONE"
            assert pub_task["attempt"] == 1

            assert dash_snap["quorum"]["available"] is True
            assert dash_snap["quorum"]["role"] == LEADER
            assert dash_snap["quorum"]["leader_id"] == "manager-1"
            assert dash_snap["quorum"]["term"] == 3
            assert dash_snap["quorum"]["reachable_managers"] == 3
            assert dash_snap["quorum"]["total_managers"] == 5
            assert dash_snap["quorum"]["quorum_size"] == 3
            assert dash_snap["quorum"]["has_majority"] is True
            assert dash_snap["quorum"]["partition_side"] == "majority"

            assert dash_snap["publish_counts"]["available"] is True
            assert dash_snap["publish_counts"]["publishes_by_video"] == {"vid-9": 1}
        finally:
            server.shutdown()
            server.server_close()

    print("PASS dashboard ClusterStatus consumes manager GET /api/status cleanly")


def test_status_snapshots_are_isolated_copies():
    log = ReplicatedLog("m1", total_nodes=1)
    manager = Manager(FakeElection(), log)
    assert manager._replicate("J-iso", "iso.mp4", "transcode")
    assert manager.record_split("J-iso", _pipeline_tasks("J-iso", "vid-iso", "v1"))

    status = ManagerStatus(manager)
    snap1 = status.snapshot()
    snap1["jobs"][0]["state"] = "MUTATED"
    snap1["tasks"][1]["depends_on"].append("injected")
    snap1["tasks"][1]["state"] = "MUTATED"
    snap1["quorum"]["role"] = "MUTATED"

    snap2 = status.snapshot()
    assert manager.store.state("J-iso") == "QUEUED"
    assert snap2["jobs"][0]["state"] == "QUEUED"
    assert snap2["tasks"][1]["depends_on"] == ["J-iso.merge"]
    assert snap2["tasks"][1]["state"] == "WAITING"
    assert snap2["quorum"]["role"] == LEADER

    print("PASS status snapshots are read-only copies that do not mutate scheduler state")


def test_manager_status_handles_disabled_and_unreachable_publisher():
    # Disabled publisher
    mgr_no_pub = Manager(None, None)
    snap_disabled = ManagerStatus(mgr_no_pub).snapshot()
    assert snap_disabled["publish_counts"]["available"] is False

    # Unreachable publisher (does not crash /api/status)
    broken_pub = SimpleNamespace(
        client=SimpleNamespace(
            base_url="http://127.0.0.1:1",
            counts=lambda: (_ for _ in ()).throw(RuntimeError("connection refused")),
        )
    )
    mgr_down_pub = Manager(None, None, publisher=broken_pub)
    snap_down = ManagerStatus(mgr_down_pub).snapshot()
    assert snap_down["publish_counts"]["available"] is False
    assert "unreachable" in snap_down["publish_counts"]["reason"].lower()

    print("PASS disabled and unreachable publisher handled without crashing status")


def test_quorum_expires_stale_observations_and_clears_on_term_change():
    from scheduler.node import GrpcTransport

    now = [10.0]
    transport = GrpcTransport(clock=lambda: now[0])
    peers = ["m2:50051", "m3:50051", "m4:50051", "m5:50051"]

    class _TransportElection:
        def __init__(self):
            self.state = LEADER
            self.leader_id = "manager-1"
            self.term = 4
            self.peers = list(peers)
            self.transport = transport

    election = _TransportElection()
    manager = Manager(election, None)
    status = ManagerStatus(manager, reachability_max_age=2.0, clock=lambda: now[0])

    # Fresh observations in term 4 -> majority (self + 3 peers = 4/5).
    transport._record_peer_reachability("m2:50051", True, term=4)
    transport._record_peer_reachability("m3:50051", True, term=4)
    transport._record_peer_reachability("m4:50051", True, term=4)
    transport._record_peer_reachability("m5:50051", False, term=4)

    now[0] = 11.0
    q_fresh = status.snapshot()["quorum"]
    assert q_fresh["reachable_managers"] == 4
    assert q_fresh["has_majority"] is True
    assert q_fresh["partition_side"] == "majority"

    # Advance past max_age (2.0s) -> stale observations treated as unknown.
    now[0] = 12.5
    q_expired = status.snapshot()["quorum"]
    assert q_expired["reachable_managers"] is None
    assert q_expired["has_majority"] is None
    assert q_expired["partition_side"] == "unknown"

    # Refresh in term 4, then advance election to term 5 -> old term ignored.
    transport._record_peer_reachability("m2:50051", True, term=4)
    transport._record_peer_reachability("m3:50051", True, term=4)
    assert status.snapshot()["quorum"]["has_majority"] is True

    election.term = 5
    q_new_term = status.snapshot()["quorum"]
    assert q_new_term["term"] == 5
    assert q_new_term["reachable_managers"] is None
    assert q_new_term["has_majority"] is None
    assert q_new_term["partition_side"] == "unknown"

    # New observation in term 5 clears term 4 entries and reports minority (2/5).
    transport._record_peer_reachability("m2:50051", True, term=5)
    q_term5 = status.snapshot()["quorum"]
    assert q_term5["reachable_managers"] == 2
    assert q_term5["has_majority"] is False
    assert q_term5["partition_side"] == "minority"

    # Stepping down to follower reports honest unknown reachability.
    election.state = FOLLOWER
    q_follower = status.snapshot()["quorum"]
    assert q_follower["role"] == FOLLOWER
    assert q_follower["reachable_managers"] is None
    assert q_follower["has_majority"] is None
    assert q_follower["partition_side"] == "unknown"

    print("PASS quorum expires stale observations and clears outdated terms")


if __name__ == "__main__":
    test_manager_status_reports_jobs_tasks_attempts_and_workers()
    test_quorum_fields_for_single_manager_leader_majority_minority_and_follower()
    test_dashboard_cluster_status_consumes_manager_api_status()
    test_status_snapshots_are_isolated_copies()
    test_manager_status_handles_disabled_and_unreachable_publisher()
    test_quorum_expires_stale_observations_and_clears_on_term_change()
    print("PASS all manager status tests")
