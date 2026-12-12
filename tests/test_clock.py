"""M1: clock tests that need no docker and no special permissions.

The fake clocks are just numbers in a dict that the test moves by hand -
the same injectable pattern LeaseTable already uses (clock=lambda: ...).

Run from the repo root:   python3 -m tests.test_clock
"""
import time

from common.clock import happens_before, order_key, SkewWatchdog, HybridClock


def test_watchdog_silent_when_clock_is_stable():
    """Wall and stopwatch move together -> drift 0, no warning."""
    c = {"wall": 1000.0, "mono": 0.0}
    wd = SkewWatchdog(max_drift_s=2.0,
                      wall=lambda: c["wall"], mono=lambda: c["mono"])
    c["mono"] += 10
    c["wall"] += 10          # ten normal seconds go by
    assert wd.check() == 0.0


def test_watchdog_reports_wall_jump_forward():
    """Wall watch yanked forward while the stopwatch ran honestly."""
    c = {"wall": 1000.0, "mono": 0.0}
    wd = SkewWatchdog(max_drift_s=2.0,
                      wall=lambda: c["wall"], mono=lambda: c["mono"])
    c["mono"] += 10
    c["wall"] += 55          # 10 real seconds passed, wall claims 55
    assert wd.check() == 45.0


def test_watchdog_reports_wall_jump_backward():
    """Skew works both ways - NTP yanking the clock BACK is the usual case."""
    c = {"wall": 1000.0, "mono": 0.0}
    wd = SkewWatchdog(max_drift_s=2.0,
                      wall=lambda: c["wall"], mono=lambda: c["mono"])
    c["mono"] += 10
    c["wall"] -= 30          # wall moved back 30 while 10 s passed: net -40
    assert wd.check() == -40.0


def test_watchdog_background_thread_starts_and_stops():
    """start() checks repeatedly in the background; stop() ends it."""
    c = {"wall": 1000.0, "mono": 0.0}
    wd = SkewWatchdog(max_drift_s=2.0,
                      wall=lambda: c["wall"], mono=lambda: c["mono"])
    checks = []
    real_check = wd.check
    wd.check = lambda: checks.append(1) or real_check()

    thread = wd.start(every_s=0.05)   # fast interval so the test stays quick
    assert thread.is_alive()
    time.sleep(0.3)
    wd.stop()
    thread.join(timeout=1.0)
    assert not thread.is_alive()
    assert len(checks) >= 2


def test_watchdog_start_is_idempotent():
    """Calling start() twice must not spawn two helper threads."""
    c = {"wall": 1000.0, "mono": 0.0}
    wd = SkewWatchdog(max_drift_s=2.0,
                      wall=lambda: c["wall"], mono=lambda: c["mono"])
    first = wd.start(every_s=60.0)
    second = wd.start(every_s=60.0)
    assert first is second
    wd.stop()


def test_hybrid_stamp_survives_backward_wall_jump():
    """The hybrid clock's stamps must NEVER move backward."""
    c = {"ms": 1_000_000}
    hc = HybridClock(owner="manager-1", wall=lambda: c["ms"])
    first = hc.send()
    c["ms"] -= 500_000       # wall watch yanked back ~8 minutes
    second = hc.send()
    assert second > first    # stamp still moves forward


def test_order_tie_broken_by_owner_name():
    """Same lamport number on two managers: the name decides, and it
    decides the SAME way on every machine."""
    a = order_key(41, "manager-1")
    b = order_key(41, "manager-2")
    assert happens_before(a, b)
    assert not happens_before(b, a)


if __name__ == "__main__":
    test_watchdog_silent_when_clock_is_stable()
    test_watchdog_reports_wall_jump_forward()
    test_watchdog_reports_wall_jump_backward()
    test_watchdog_background_thread_starts_and_stops()
    test_watchdog_start_is_idempotent()
    test_hybrid_stamp_survives_backward_wall_jump()
    test_order_tie_broken_by_owner_name()
    print("test_clock.py: all checks passed")
