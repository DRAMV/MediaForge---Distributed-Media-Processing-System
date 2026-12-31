import threading

from scheduler.dedup import Dedup, DONE, IN_PROGRESS


def test_first_claim_wins():
    d = Dedup(enabled=True)
    assert d.claim("k1") == (True, None)
    fresh, entry = d.claim("k1")
    assert fresh is False and entry.status == IN_PROGRESS


def test_complete_then_blocked():
    d = Dedup(enabled=True)
    d.claim("k1")
    assert d.complete("k1", "w1", "ok", 100) is True
    assert d.complete("k1", "w2", "again", 0) is False
    fresh, entry = d.claim("k1")
    assert fresh is False and entry.status == DONE and entry.size == 100


def test_lookup_returns_snapshot_copy():
    d = Dedup(enabled=True)
    d.claim("k1")
    d.complete("k1", "w1", "ok", 5)
    snap = d.lookup("k1")
    snap.size = 999
    assert d.lookup("k1").size == 5
    assert d.lookup("missing") is None


def test_fail_releases_key_for_retry():
    d = Dedup(enabled=True)
    d.claim("k1")
    assert d.fail("k1") is True
    assert d.claim("k1")[0] is True


def test_disabled_passthrough():
    d = Dedup(enabled=False)
    assert d.claim("k1")[0] is True
    assert d.complete("k1", "w", "", 0) is False
    assert d.fail("k1") is False


def test_concurrent_claims_single_winner():
    d = Dedup(enabled=True)
    winners = []

    def racer():
        if d.claim("race")[0]:
            winners.append(1)

    threads = [threading.Thread(target=racer) for _ in range(16)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert len(winners) == 1


def test_bind_job_and_key_lookup_fallback():
    external = {"J-ext": "sha-ext:v1"}
    d = Dedup(enabled=True, key_lookup=external.get)
    assert d.claim("sha-1:v1") == (True, None)
    assert d.bind_job("sha-1:v1", "J-1") is True
    assert d.key_for_job("J-1") == "sha-1:v1"
    # Rebinding to the same job is idempotent; binding to a different job fails
    assert d.bind_job("sha-1:v1", "J-1") is True
    assert d.bind_job("sha-1:v1", "J-other") is False
    # External lookup resolves jobs not yet in local _job_to_key
    assert d.key_for_job("J-ext") == "sha-ext:v1"
    print("PASS bind_job and external key_lookup work")


def test_rearm_keeps_claim_in_progress_and_enforces_max_attempts():
    d = Dedup(enabled=True, max_attempts=3)
    assert d.claim("sha:v1", job_id="J-1", attempt=1) == (True, None)

    # Rearm to attempt 2 keeps claim IN_PROGRESS (duplicate upload still sees IN_PROGRESS)
    assert d.rearm("sha:v1", "J-1", 2) is True
    fresh, entry = d.claim("sha:v1")
    assert fresh is False
    assert entry.status == IN_PROGRESS
    assert entry.job_id == "J-1"
    assert entry.attempt == 2

    # Rearm via job_id lookup to attempt 3 succeeds; older attempt or > max_attempts rejected
    assert d.rearm_job("J-1", 1) is False
    assert d.rearm_job("J-1", 3) is True
    assert d.rearm_job("J-1", 4) is False
    assert d.rearm("sha:v1", "J-wrong", 3) is False
    print("PASS rearm preserves IN_PROGRESS claim and enforces max_attempts")


def test_attempt_aware_completion_blocks_stale_and_wrong_job():
    d = Dedup(enabled=True, max_attempts=3)
    assert d.claim("sha:v2", job_id="J-2", attempt=1) == (True, None)
    assert d.rearm_job("J-2", 2) is True

    # Stale attempt 1, omitted attempt, omitted job_id, and wrong job_id are all rejected
    assert d.complete("sha:v2", "w1", "stale", 10, job_id="J-2", attempt=1) is False
    assert d.complete("sha:v2", "w1", "no-attempt", 10, job_id="J-2") is False
    assert d.complete("sha:v2", "w1", "no-job", 10, attempt=2) is False
    assert d.complete("sha:v2", "w1", "wrong-job", 10, job_id="J-other", attempt=2) is False

    # Matching job_id and current attempt 2 succeeds
    assert d.complete_job("J-2", "w2", "job=J-2", 2048, attempt=2) is True
    done_entry = d.lookup_job("J-2")
    assert done_entry.status == DONE
    assert done_entry.worker_id == "w2"
    assert done_entry.attempt == 2
    assert done_entry.size == 2048

    # Completed claim cannot be rearmed or failed
    assert d.rearm_job("J-2", 3) is False
    assert d.fail_job("J-2") is False
    print("PASS attempt-aware completion rejects stale attempts and wrong job_id")


def test_fail_job_releases_claim_on_terminal_failure():
    d = Dedup(enabled=True, max_attempts=3)
    assert d.claim("sha:v3", job_id="J-3", attempt=1) == (True, None)
    assert d.rearm_job("J-3", 2) is True
    assert d.fail("sha:v3", job_id="J-wrong") is False
    assert d.fail_job("J-3") is True
    assert d.lookup("sha:v3") is None
    assert d.claim("sha:v3", job_id="J-3b", attempt=1) == (True, None)
    print("PASS fail_job releases claim only on terminal failure")


def test_sync_unfinished_claims_failover_recovery():
    external = {"J-10": "sha10:v1", "J-11": "sha11:v2"}
    attempts = {"J-10": 2, "J-11": 99}  # 99 should be clamped to max_attempts=3
    d = Dedup(enabled=True, key_lookup=external.get, max_attempts=3)
    d.sync_unfinished_claims(external.items(), attempt_lookup=attempts.get)

    e10 = d.lookup("sha10:v1")
    assert e10 is not None and e10.status == IN_PROGRESS and e10.job_id == "J-10" and e10.attempt == 2
    e11 = d.lookup("sha11:v2")
    assert e11 is not None and e11.status == IN_PROGRESS and e11.job_id == "J-11" and e11.attempt == 3

    # Rearm on a fresh manager without prior sync also reconstructs the claim
    fresh_mgr = Dedup(enabled=True, key_lookup=external.get, max_attempts=3)
    assert fresh_mgr.rearm_job("J-10", 2) is True
    assert fresh_mgr.complete_job("J-10", "w3", "recovered", 512, attempt=2) is True
    print("PASS sync_unfinished_claims and failover rearm recovery work")


if __name__ == "__main__":
    test_first_claim_wins()
    test_complete_then_blocked()
    test_lookup_returns_snapshot_copy()
    test_fail_releases_key_for_retry()
    test_disabled_passthrough()
    test_concurrent_claims_single_winner()
    test_bind_job_and_key_lookup_fallback()
    test_rearm_keeps_claim_in_progress_and_enforces_max_attempts()
    test_attempt_aware_completion_blocks_stale_and_wrong_job()
    test_fail_job_releases_claim_on_terminal_failure()
    test_sync_unfinished_claims_failover_recovery()
    print("PASS all dedup tests")
