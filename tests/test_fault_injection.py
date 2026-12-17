import time

import pytest

from worker.fault_injection import CrashInjector


def test_rate_zero_never_arms():
    inj = CrashInjector(rate=0.0, exit_fn=lambda c: None)
    assert all(inj.arm(f"j{i}") is None for i in range(50))


def test_rate_one_crashes_with_137():
    codes = []
    inj = CrashInjector(rate=1.0, delay=0.05, exit_fn=codes.append)
    inj.arm("job-1")
    time.sleep(0.3)
    assert codes == [137]


def test_disarm_cancels_pending_crash():
    codes = []
    inj = CrashInjector(rate=1.0, delay=0.2, exit_fn=codes.append)
    timer = inj.arm("job-1")
    inj.disarm(timer)
    time.sleep(0.4)
    assert codes == []


def test_seed_makes_decisions_repeatable():
    def decisions(seed):
        inj = CrashInjector(rate=0.5, seed=seed, delay=999, exit_fn=lambda c: None)
        out = []
        for i in range(30):
            t = inj.arm(f"j{i}")
            out.append(t is not None)
            inj.disarm(t)
        return out
    assert decisions(7) == decisions(7)
    assert any(decisions(7)) and not all(decisions(7))


def test_invalid_rate_rejected():
    with pytest.raises(ValueError):
        CrashInjector(rate=1.5)


def test_from_env(monkeypatch):
    monkeypatch.setenv("FARM_FAIL_RATE", "0.25")
    monkeypatch.setenv("FARM_FAIL_SEED", "3")
    inj = CrashInjector.from_env(expected_seconds=4.0)
    assert inj.rate == 0.25 and inj.expected_seconds == 4.0