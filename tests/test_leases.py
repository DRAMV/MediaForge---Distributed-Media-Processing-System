from scheduler.leases import LeaseTable

def test_grant_accepts_float_lease_time():
    """Regression for PR #66: self.lease_time() called as a function -> TypeError."""
    t = {"now": 100.0}
    lt = LeaseTable(lease_time=15.0, clock=lambda: t["now"])
    assert lt.grant("job-1", "worker-1") == 1
    assert lt.get_holder("job-1") == "worker-1"

def test_complete_only_by_holder():
    lt = LeaseTable(lease_time=15.0, clock=lambda: 0.0)
    lt.grant("job-1", "w1")
    assert lt.complete("job-1", "w2") is False
    assert lt.complete("job-1", "w1") is True
    assert lt.get_holder("job-1") is None

def test_expiry_fires_callback():
    fired = []
    t = {"now": 0.0}
    lt = LeaseTable(lease_time=15.0, clock=lambda: t["now"],
                    on_expire=lambda j, w: fired.append((j, w)))
    lt.grant("job-1", "w1")
    t["now"] = 16.0
    assert lt.check() == [("job-1", "w1")]
    assert fired == [("job-1", "w1")]
    assert lt.complete("job-1", "w1") is False

def test_superseded_attempt_cannot_complete():
    lt = LeaseTable(lease_time=15.0, clock=lambda: 0.0)
    lt.grant("job-1", "slow")
    lt.grant("job-1", "fast")
    assert lt.attempts("job-1") == 2
    assert lt.complete("job-1", "slow") is False
    assert lt.complete("job-1", "fast") is True

def test_release_worker():
    lt = LeaseTable(lease_time=15.0, clock=lambda: 0.0)
    lt.grant("a", "w1"); lt.grant("b", "w1"); lt.grant("c", "w2")
    assert sorted(lt.release_worker("w1")) == ["a", "b"]
    assert lt.get_holder("c") == "w2"


def _table(**kw):
    t = {"now": 0.0}
    ev = {"requeue": [], "giveup": [], "expire": []}
    lt = LeaseTable(lease_time=15.0, clock=lambda: t["now"],
                    on_expire=lambda j, w: ev["expire"].append((j, w)),
                    on_requeue=lambda j, n: ev["requeue"].append((j, n)),
                    on_give_up=lambda j, n: ev["giveup"].append((j, n)),
                    **kw)
    return lt, t, ev


def test_expiry_requeues_with_next_attempt():
    lt, t, ev = _table(max_attempts=3)
    lt.grant("job-1", "w1")
    t["now"] = 16.0
    lt.check()
    assert ev["requeue"] == [("job-1", 2)] and ev["giveup"] == []


def test_attempts_cap_gives_up():
    lt, t, ev = _table(max_attempts=2)
    lt.grant("job-1", "w1"); t["now"] = 16.0; lt.check()      # attempt 1 -> requeue as 2
    lt.grant("job-1", "w2"); t["now"] = 32.0; lt.check()      # attempt 2 -> cap
    assert ev["requeue"] == [("job-1", 2)]
    assert ev["giveup"] == [("job-1", 2)]


def test_release_worker_requeues_immediately():
    lt, t, ev = _table(max_attempts=3)
    lt.grant("a", "w1"); lt.grant("b", "w1"); lt.grant("c", "w2")
    assert sorted(lt.release_worker("w1")) == ["a", "b"]
    assert sorted(ev["requeue"]) == [("a", 2), ("b", 2)]
    assert lt.get_holder("c") == "w2"


def test_attempt_fencing_blocks_zombie_same_worker():
    lt, t, ev = _table()
    a1 = lt.grant("job-1", "w1")
    t["now"] = 16.0; lt.check()
    a2 = lt.grant("job-1", "w1")                    # same worker, new attempt
    assert lt.complete("job-1", "w1", attempt=a1) is False
    assert lt.complete("job-1", "w1", attempt=a2) is True


def test_non_leader_expiry_is_silent():
    lt, t, ev = _table(is_leader=lambda: False)
    lt.grant("job-1", "w1"); t["now"] = 16.0
    assert lt.check() == [("job-1", "w1")]
    assert ev == {"requeue": [], "giveup": [], "expire": []}


def test_hook_exception_does_not_stop_others():
    seen = []
    def boom(j, n): raise RuntimeError("x")
    t = {"now": 0.0}
    lt = LeaseTable(lease_time=1.0, clock=lambda: t["now"], on_requeue=boom,
                    on_expire=lambda j, w: seen.append(j))
    lt.grant("a", "w"); lt.grant("b", "w"); t["now"] = 2.0
    lt.check()
    assert sorted(seen) == ["a", "b"]


def test_seed_attempts_and_forget():
    lt, t, ev = _table(max_attempts=3)
    lt.seed_attempts("job-1", 2)
    assert lt.grant("job-1", "w1") == 3
    lt.forget("job-1")
    assert lt.attempts("job-1") == 0


if __name__ == "__main__":
    test_grant_accepts_float_lease_time()
    test_complete_only_by_holder()
    test_expiry_fires_callback()
    test_superseded_attempt_cannot_complete()
    test_release_worker()