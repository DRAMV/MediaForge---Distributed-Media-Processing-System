import hashlib
import queue

from protos import farm_pb2
from scheduler.dedup import DONE, IN_PROGRESS
from tests.test_requeue_flow import FakeWorker, UploadContext, cluster


def _sha256(data):
    return hashlib.sha256(data).hexdigest()


def test_failed_attempt_triggers_requeue_and_succeeds_on_retry():
    w1 = FakeWorker("w1", "accept")
    w2 = FakeWorker("w2", "accept")
    payload = b"transient-worker-error"
    key = _sha256(payload)

    with cluster(
        [w1, w2],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
        JOB_RESULT_TIMEOUT=5,
    ) as (manager, log):
        original_dispatch = manager._dispatch
        seen_job_id = []

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(job_id, data, filename, task_type, attempt)
            if attempt == 1:
                seen_job_id.append(job_id)
                fail_ack = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id=ack.worker_id,
                        data=b"",
                        detail="FAILED: RuntimeError: ffmpeg crashed",
                        attempt=1,
                    ),
                    None,
                )
                assert fail_ack.ok is True

                # Requeue must be committed and dedup must stay IN_PROGRESS at attempt 2.
                assert manager.current_attempt(job_id) == 2
                entry = manager.dedup.lookup(key)
                assert entry is not None
                assert entry.status == IN_PROGRESS
                assert entry.job_id == job_id
                assert entry.attempt == 2

                # Concurrent duplicate during retry is still blocked.
                dup = manager.UploadVideo(
                    farm_pb2.UploadRequest(
                        filename="retry.mp4",
                        data=payload,
                        task_type="transcode",
                    ),
                    UploadContext(),
                )
                assert dup.won is False
                assert dup.job_id == job_id
                assert "attempt=2" in dup.detail
            else:
                ok_ack = manager.ReportResult(
                    farm_pb2.ResultReport(
                        job_id=job_id,
                        worker_id=ack.worker_id,
                        data=b"recovered-output",
                        detail="transcode: converted video",
                        attempt=attempt,
                    ),
                    None,
                )
                assert ok_ack.ok is True

            return ack

        manager._dispatch = dispatch

        reply = manager.UploadVideo(
            farm_pb2.UploadRequest(
                filename="retry.mp4",
                data=payload,
                task_type="transcode",
            ),
            UploadContext(),
        )

        assert reply.won is True
        assert reply.job_id == seen_job_id[0]
        assert reply.data == b"recovered-output"
        assert w1.jobs == [(reply.job_id, 1)]
        assert w2.jobs == [(reply.job_id, 2)]
        assert [e["command"]["op"] for e in log.entries] == [
            "ENQUEUE_JOB",
            "REQUEUE_JOB",
            "JOB_DONE",
        ]
        assert log.entries[1]["command"]["attempt"] == 2
        assert log.entries[2]["command"]["status"] == DONE

        done_entry = manager.dedup.lookup(key)
        assert done_entry is not None
        assert done_entry.status == DONE
        assert done_entry.attempt == 2
        assert done_entry.worker_id == "w2"

    print("PASS failed worker result requeues, preserves dedup, and succeeds on retry")


def test_failed_worker_results_hit_max_attempts_and_release_dedup():
    worker = FakeWorker("w1", "accept")
    payload = b"permanent-worker-error"
    key = _sha256(payload)

    with cluster(
        [worker],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
        JOB_RESULT_TIMEOUT=5,
    ) as (manager, log):
        # Unrelated active claim must remain intact when another job fails permanently.
        assert manager.dedup.claim("unrelated-key", job_id="J-other", attempt=1) == (
            True,
            None,
        )

        original_dispatch = manager._dispatch
        should_fail = [True]

        def dispatch(job_id, data, filename, task_type, attempt=1):
            ack = original_dispatch(job_id, data, filename, task_type, attempt)
            if should_fail[0]:
                report = farm_pb2.ResultReport(
                    job_id=job_id,
                    worker_id=ack.worker_id,
                    data=b"",
                    detail=f"FAILED: ValueError: bad input on try {attempt}",
                    attempt=attempt,
                )
            else:
                report = farm_pb2.ResultReport(
                    job_id=job_id,
                    worker_id=ack.worker_id,
                    data=b"clean-output",
                    detail="transcode: ok",
                    attempt=attempt,
                )
            res = manager.ReportResult(report, None)
            assert res.ok is True
            return ack

        manager._dispatch = dispatch

        req = farm_pb2.UploadRequest(
            filename="bad.mp4",
            data=payload,
            task_type="transcode",
        )
        reply = manager.UploadVideo(req, UploadContext())

        assert reply.won is False
        assert worker.jobs == [
            (reply.job_id, 1),
            (reply.job_id, 2),
            (reply.job_id, 3),
        ]
        assert [e["command"]["op"] for e in log.entries] == [
            "ENQUEUE_JOB",
            "REQUEUE_JOB",
            "REQUEUE_JOB",
            "JOB_DONE",
        ]
        assert log.entries[3]["command"]["status"] == "FAILED"

        # Matching claim was released; unrelated claim was not touched.
        assert manager.dedup.lookup(key) is None
        assert manager.dedup.lookup("unrelated-key") is not None
        assert manager.dedup.lookup("unrelated-key").job_id == "J-other"

        # Because the failed claim was released, a fresh upload can now succeed.
        should_fail[0] = False
        retry_reply = manager.UploadVideo(req, UploadContext())
        assert retry_reply.won is True
        assert retry_reply.data == b"clean-output"
        assert manager.dedup.lookup(key).status == DONE

    print("PASS max attempts marks FAILED and releases only the matching dedup claim")


def test_stale_failed_results_and_wrong_worker_are_rejected():
    with cluster(
        [],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
    ) as (manager, log):
        assert manager._replicate("J-1", "a.mp4", "transcode", dedup_key="k-1")
        manager._requeue_signals["J-1"] = queue.Queue()

        manager.store.assign("J-1", "w1", attempt=1)
        manager.leases.grant("J-1", "w1")
        manager.leases.release_worker("w1")

        assert manager.current_attempt("J-1") == 2
        assert manager.dedup.lookup("k-1").attempt == 2

        manager.store.assign("J-1", "w2", attempt=2)
        manager.leases.grant("J-1", "w2")

        for worker_id, attempt in [
            ("w1", 1),
            ("w2", 1),
            ("w1", 2),
            ("w2", 0),
        ]:
            ack = manager.ReportResult(
                farm_pb2.ResultReport(
                    job_id="J-1",
                    worker_id=worker_id,
                    data=b"",
                    detail="FAILED: RuntimeError: stale crash",
                    attempt=attempt,
                ),
                None,
            )
            assert ack.ok is False

        # Current attempt, lease holder, and dedup claim must be unchanged.
        assert manager.current_attempt("J-1") == 2
        assert manager.leases.get_holder("J-1") == "w2"
        assert manager.dedup.lookup("k-1").status == IN_PROGRESS
        assert manager.dedup.lookup("k-1").attempt == 2

        # Valid success on attempt 2 still completes normally.
        ok_ack = manager.ReportResult(
            farm_pb2.ResultReport(
                job_id="J-1",
                worker_id="w2",
                data=b"valid-output",
                detail="transcode: ok",
                attempt=2,
            ),
            None,
        )
        assert ok_ack.ok is True
        assert manager.store.state("J-1") == "DONE"

    print("PASS stale and wrong-worker failed results are rejected")


def test_successful_worker_result_preserved():
    worker = FakeWorker("w1", "accept")
    payload = b"happy-path-video"
    key = _sha256(payload)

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
            res = manager.ReportResult(
                farm_pb2.ResultReport(
                    job_id=job_id,
                    worker_id=ack.worker_id,
                    data=b"encoded-mp4",
                    detail="transcode: converted video to H.264/AAC MP4",
                    attempt=attempt,
                ),
                None,
            )
            assert res.ok is True
            return ack

        manager._dispatch = dispatch

        reply = manager.UploadVideo(
            farm_pb2.UploadRequest(
                filename="ok.mp4",
                data=payload,
                task_type="transcode",
            ),
            UploadContext(),
        )

        assert reply.won is True
        assert reply.data == b"encoded-mp4"
        assert reply.detail == "transcode: converted video to H.264/AAC MP4"
        assert [e["command"]["op"] for e in log.entries] == [
            "ENQUEUE_JOB",
            "JOB_DONE",
        ]
        assert manager.dedup.lookup(key).status == DONE

    print("PASS existing successful worker result behavior is preserved")


def test_failed_requeue_commit_marks_job_failed_and_releases_dedup():
    with cluster(
        [],
        ENABLE_DEDUP=True,
        ENABLE_LEASES=True,
        MAX_ATTEMPTS=3,
    ) as (manager, log):
        assert manager._replicate("J-quorum", "q.mp4", "transcode", dedup_key="k-q")
        sig = queue.Queue()
        manager._requeue_signals["J-quorum"] = sig

        manager.store.assign("J-quorum", "w1", attempt=1)
        manager.leases.grant("J-quorum", "w1")

        # Simulate failed replication commit (quorum lost).
        manager.record_requeue = lambda job_id, attempt: False

        ack = manager.ReportResult(
            farm_pb2.ResultReport(
                job_id="J-quorum",
                worker_id="w1",
                data=b"",
                detail="FAILED: RuntimeError: worker crashed",
                attempt=1,
            ),
            None,
        )
        assert ack.ok is True
        assert manager.current_attempt("J-quorum") == 1
        assert manager.store.state("J-quorum") == "FAILED"
        assert manager.dedup.lookup("k-q") is None
        assert sig.empty()

    print("PASS failed requeue commit does not advance attempt and releases dedup")


if __name__ == "__main__":
    test_failed_attempt_triggers_requeue_and_succeeds_on_retry()
    test_failed_worker_results_hit_max_attempts_and_release_dedup()
    test_stale_failed_results_and_wrong_worker_are_rejected()
    test_successful_worker_result_preserved()
    test_failed_requeue_commit_marks_job_failed_and_releases_dedup()
    print("PASS all failed worker result tests")
