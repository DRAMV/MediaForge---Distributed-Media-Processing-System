from scheduler.leases import LeaseTable


def table(max_attempts=3, is_leader=None):
    events = {"requeue": [], "give_up": [], "expire": []}
    lt = LeaseTable(
        lease_time=300.0, clock=lambda: 0.0, max_attempts=max_attempts, is_leader=is_leader,
        on_expire=lambda j, w: events["expire"].append((j, w)),
        on_requeue=lambda j, n: events["requeue"].append((j, n)),
        on_give_up=lambda j, n: events["give_up"].append((j, n)),
    )
    return lt, events


def test_failure_requeues_with_the_next_attempt_number():
    lt, ev = table()
    lt.grant("J", "w1")
    assert lt.fail("J", "w1", attempt=1) is True
    assert ev["requeue"] == [("J", 2)] and ev["give_up"] == []
    assert lt.get_holder("J") is None


def test_failure_on_the_last_attempt_gives_up():
    lt, ev = table(max_attempts=2)
    lt.grant("J", "w1"); assert lt.fail("J", "w1", attempt=1)
    lt.grant("J", "w2"); assert lt.fail("J", "w2", attempt=2)
    assert ev["requeue"] == [("J", 2)]
    assert ev["give_up"] == [("J", 2)]


def test_only_the_current_holder_and_attempt_can_fail_a_job():
    lt, ev = table()
    lt.grant("J", "w1")
    assert lt.fail("J", "w2", attempt=1) is False      # not the holder
    assert lt.fail("J", "w1", attempt=9) is False      # stale or made-up attempt
    assert ev["requeue"] == [] and lt.get_holder("J") == "w1"


def test_a_second_report_for_the_same_attempt_does_nothing():
    lt, ev = table()
    lt.grant("J", "w1")
    assert lt.fail("J", "w1", attempt=1) is True
    assert lt.fail("J", "w1", attempt=1) is False
    assert ev["requeue"] == [("J", 2)]                 # requeued once, not twice


def test_a_failure_does_not_leave_a_lease_that_can_expire_later():
    t = {"now": 0.0}
    lt = LeaseTable(lease_time=10.0, clock=lambda: t["now"], on_requeue=lambda j, n: None)
    lt.grant("J", "w1")
    lt.fail("J", "w1")
    t["now"] = 999.0
    assert lt.check() == []


def test_a_follower_stays_silent():
    lt, ev = table(is_leader=lambda: False)
    lt.grant("J", "w1")
    lt.fail("J", "w1")
    assert ev["requeue"] == [] and ev["give_up"] == []


def test_a_hook_that_reads_the_table_does_not_deadlock():
    holder = {}
    lt = LeaseTable(lease_time=300.0, clock=lambda: 0.0,
                    on_requeue=lambda j, n: holder.setdefault("seen", lt.get_holder(j)))
    lt.grant("J", "w1")
    assert lt.fail("J", "w1") is True
    assert holder["seen"] is None