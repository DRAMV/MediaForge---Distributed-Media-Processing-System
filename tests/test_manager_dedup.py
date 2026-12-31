import hashlib
import threading

from protos import farm_pb2
from scheduler.dedup import DONE, IN_PROGRESS
from scheduler.node import Manager
from scheduler.replicated_log import ReplicatedLog
from tests.test_apply_log import FakeElection
from tests.test_requeue_flow import FakeWorker, UploadContext, cluster


def _sha256(data):
    return hashlib.sha256(data).hexdigest()


def test_concurrent_duplicate_submissions_create_one_job():
    worker = FakeWorker("w1", "accept")
    dispatched = threading.Event()
    release_first = threading.Event()
    results = {}

    with cluster(
        [worker],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
        JOB_RESULT_TIMEOUT=5,
    ) as (manager, log):
        original_dispatch = manager._dispatch

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(job_id, data, filename, task_type, attempt)
            dispatched.set()

            def finish_later():
                assert release_first.wait(timeout=3)
                report_ack = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id=ack.worker_id,
                        data=b"processed-once",
                        attempt=attempt,
                    ),
                    None,
                )
                assert report_ack.ok

            threading.Thread(target=finish_later, daemon=True).start()
            return ack

        manager._dispatch = dispatch

        req = farm_pb2.UploadRequest(
            filename="clip.mp4",
            data=b"same-video-bytes",
            task_type="transcode",
        )

        def run_first():
            results["first"] = manager.UploadVideo(req, UploadContext())

        first_thread = threading.Thread(target=run_first)
        first_thread.start()

        assert dispatched.wait(timeout=3)

        # Second concurrent upload arrives while first is IN_PROGRESS.
        dup_reply = manager.UploadVideo(req, UploadContext())

        release_first.set()
        first_thread.join(timeout=3)
        assert not first_thread.is_alive()

        first_reply = results["first"]
        assert first_reply.won is True
        assert first_reply.data == b"processed-once"

        # Duplicate did not create a second job or dispatch to worker.
        assert dup_reply.won is False
        assert dup_reply.job_id == first_reply.job_id
        assert "in progress" in dup_reply.detail
        assert worker.jobs == [(first_reply.job_id, 1)]

        enqueue_ops = [
            e["command"] for e in log.entries if e["command"]["op"] == "ENQUEUE_JOB"
        ]
        assert len(enqueue_ops) == 1
        assert enqueue_ops[0]["job_id"] == first_reply.job_id

        # Subsequent upload reuses the DONE dedup result.
        third_reply = manager.UploadVideo(req, UploadContext())
        assert third_reply.won is True
        assert third_reply.job_id == "-"
        assert "already processed" in third_reply.detail
        assert worker.jobs == [(first_reply.job_id, 1)]

    print("PASS concurrent duplicate submissions create one job and reuse DONE")


def test_requeued_job_keeps_dedup_claim_and_blocks_stale_attempt():
    first_worker = FakeWorker("w1", "accept")
    second_worker = FakeWorker("w2", "accept")
    key = _sha256(b"retry-payload")

    with cluster(
        [first_worker, second_worker],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
        JOB_RESULT_TIMEOUT=5,
    ) as (manager, log):
        original_dispatch = manager._dispatch
        observed = {}

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(job_id, data, filename, task_type, attempt)

            if attempt == 1:
                assert manager.store.dedup_key(job_id) == key
                entry_a1 = manager.dedup.lookup(key)
                assert entry_a1 is not None
                assert entry_a1.status == IN_PROGRESS
                assert entry_a1.job_id == job_id
                assert entry_a1.attempt == 1

                # Worker dies -> triggers committed REQUEUE_JOB to attempt 2.
                manager.leases.release_worker(ack.worker_id)

                entry_a2 = manager.dedup.lookup(key)
                assert entry_a2 is not None
                assert entry_a2.status == IN_PROGRESS
                assert entry_a2.job_id == job_id
                assert entry_a2.attempt == 2
                observed["job_id"] = job_id

                # Duplicate upload during retry sees IN_PROGRESS at attempt 2.
                dup = manager.UploadVideo(
                    farm_pb2.UploadRequest(
                        filename="retry.mp4",
                        data=b"retry-payload",
                        task_type="transcode",
                    ),
                    UploadContext(),
                )
                assert dup.won is False
                assert dup.job_id == job_id
                assert "attempt=2" in dup.detail

                # Stale attempt 1 cannot complete dedup or ReportResult.
                assert (
                    manager.dedup.complete(
                        key, "w1", "stale", 10, job_id=job_id, attempt=1
                    )
                    is False
                )
                stale_ack = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id="w1",
                        data=b"stale-data",
                        attempt=1,
                    ),
                    None,
                )
                assert stale_ack.ok is False
            else:
                result_ack = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id=ack.worker_id,
                        data=b"fresh-attempt-2",
                        attempt=attempt,
                    ),
                    None,
                )
                assert result_ack.ok is True

            return ack

        manager._dispatch = dispatch

        reply = manager.UploadVideo(
            farm_pb2.UploadRequest(
                filename="retry.mp4",
                data=b"retry-payload",
                task_type="transcode",
            ),
            UploadContext(),
        )

        assert reply.won is True
        assert reply.job_id == observed["job_id"]
        assert reply.data == b"fresh-attempt-2"
        assert first_worker.jobs == [(reply.job_id, 1)]
        assert second_worker.jobs == [(reply.job_id, 2)]

        done_entry = manager.dedup.lookup(key)
        assert done_entry is not None
        assert done_entry.status == DONE
        assert done_entry.job_id == reply.job_id
        assert done_entry.attempt == 2
        assert done_entry.worker_id == "w2"
        assert done_entry.size == len(b"fresh-attempt-2")

    print("PASS requeued job keeps dedup claim and rejects stale attempts")


def test_permanent_failure_releases_correct_claim():
    worker = FakeWorker("w1", "accept")
    payload = b"always-fails-payload"
    key = _sha256(payload)

    with cluster(
        [worker],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=2,
        JOB_RESULT_TIMEOUT=5,
    ) as (manager, log):
        original_dispatch = manager._dispatch
        fail_mode = [True]

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(job_id, data, filename, task_type, attempt)
            if fail_mode[0]:
                manager.leases.release_worker(ack.worker_id)
            else:
                res = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id=ack.worker_id,
                        data=b"succeeded-after-retry",
                        attempt=attempt,
                    ),
                    None,
                )
                assert res.ok
            return ack

        manager._dispatch = dispatch

        req = farm_pb2.UploadRequest(
            filename="flaky.mp4",
            data=payload,
            task_type="transcode",
        )
        failed_reply = manager.UploadVideo(req, UploadContext())
        assert failed_reply.won is False
        assert manager.dedup.lookup(key) is None

        # A wrong job_id cannot release another active claim.
        assert manager.dedup.claim("other-key", job_id="J-active", attempt=1) == (
            True,
            None,
        )
        manager._fail_reply("J-wrong", "transcode", "nope", dedup_key="other-key")
        assert manager.dedup.lookup("other-key") is not None
        assert manager.dedup.lookup("other-key").job_id == "J-active"

        # After permanent failure released `key`, a fresh upload can succeed.
        fail_mode[0] = False
        ok_reply = manager.UploadVideo(req, UploadContext())
        assert ok_reply.won is True
        assert ok_reply.data == b"succeeded-after-retry"
        assert manager.dedup.lookup(key).status == DONE

    print("PASS permanent failure releases only the matching claim")


def test_give_up_releases_dedup_without_waiting_upload():
    with cluster([], ENABLE_DEDUP=True, ENABLE_LEASES=True, MAX_ATTEMPTS=1) as (
        manager,
        log,
    ):
        assert manager._replicate(
            "J-orphan", "orphan.mp4", "transcode", dedup_key="k-orphan"
        )
        assert manager.dedup.lookup("k-orphan") is not None
        assert manager.dedup.lookup("k-orphan").status == IN_PROGRESS

        manager.leases.grant("J-orphan", "w1")
        manager.leases.release_worker("w1")

        assert manager.store.state("J-orphan") == "FAILED"
        assert manager.dedup.lookup("k-orphan") is None

    print("PASS _give_up_job releases dedup even when no UploadVideo is waiting")


def test_failover_recovers_unfinished_and_completed_dedup_state():
    worker = FakeWorker("w1", "accept")
    inflight_bytes = b"inflight-before-failover"
    inflight_key = _sha256(inflight_bytes)
    done_bytes = b"done-before-failover"
    done_key = _sha256(done_bytes)

    with cluster(
        [worker],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
        JOB_RESULT_TIMEOUT=5,
    ) as (leader1, log):
        # 1) Leader 1 completes a job (writes ENQUEUE_JOB + JOB_DONE with status=DONE).
        original_dispatch = leader1._dispatch

        def auto_complete(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(job_id, data, filename, task_type, attempt)
            res = leader1.ReportResult(
                farm_pb2.ResultReport(
                    job_id=job_id,
                    worker_id=ack.worker_id,
                    data=b"finished-bytes",
                    attempt=attempt,
                ),
                None,
            )
            assert res.ok
            return ack

        leader1._dispatch = auto_complete

        done_req = farm_pb2.UploadRequest(
            filename="done.mp4",
            data=done_bytes,
            task_type="transcode",
        )
        done_reply = leader1.UploadVideo(done_req, UploadContext())
        assert done_reply.won is True
        assert worker.jobs == [(done_reply.job_id, 1)]

        # 2) Leader 1 also has an unfinished job requeued to attempt 2 before crash.
        assert leader1._replicate(
            "J-inflight",
            "inflight.mp4",
            "transcode",
            dedup_key=inflight_key,
        )
        assert leader1.record_requeue("J-inflight", 2)

        # 3) Legacy JOB_DONE without status must also replay cleanly.
        assert leader1._replicate(
            "J-legacy", "legacy.mp4", "transcode", dedup_key="legacy-key"
        )
        log.append(1, {"op": "JOB_DONE", "job_id": "J-legacy"})

        # New leader takes over and replays the committed log.
        leader2 = Manager(FakeElection(), log)
        leader2.apply_committed()

        # Unfinished claim is recovered as IN_PROGRESS at attempt 2.
        recovered_inflight = leader2.dedup.lookup(inflight_key)
        assert recovered_inflight is not None
        assert recovered_inflight.status == IN_PROGRESS
        assert recovered_inflight.job_id == "J-inflight"
        assert recovered_inflight.attempt == 2

        # Duplicate upload on new leader is blocked while IN_PROGRESS.
        dup_inflight = leader2.UploadVideo(
            farm_pb2.UploadRequest(
                filename="inflight.mp4",
                data=inflight_bytes,
                task_type="transcode",
            ),
            UploadContext(),
        )
        assert dup_inflight.won is False
        assert dup_inflight.job_id == "J-inflight"
        assert "attempt=2" in dup_inflight.detail

        # Completed result is recovered as DONE and reused without worker dispatch.
        recovered_done = leader2.dedup.lookup(done_key)
        assert recovered_done is not None
        assert recovered_done.status == DONE
        assert recovered_done.job_id == done_reply.job_id
        assert recovered_done.worker_id == "w1"
        assert recovered_done.size == len(b"finished-bytes")

        reused = leader2.UploadVideo(done_req, UploadContext())
        assert reused.won is True
        assert reused.job_id == "-"
        assert "already processed" in reused.detail
        assert worker.jobs == [(done_reply.job_id, 1)]

        # Legacy JOB_DONE cleanly released the legacy claim.
        assert leader2.dedup.lookup("legacy-key") is None

    print("PASS leader failover recovers unfinished and completed dedup state")


if __name__ == "__main__":
    test_concurrent_duplicate_submissions_create_one_job()
    test_requeued_job_keeps_dedup_claim_and_blocks_stale_attempt()
    test_permanent_failure_releases_correct_claim()
    test_give_up_releases_dedup_without_waiting_upload()
    test_failover_recovers_unfinished_and_completed_dedup_state()
    print("PASS all manager dedup tests")
