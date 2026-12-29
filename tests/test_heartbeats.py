import time

from common import config
from scheduler.heartbeats import HeartbeatMonitor, ALIVE, DEAD


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def make(**hooks):
    clock = FakeClock()
    return clock, HeartbeatMonitor(dead_after=15, clock=clock, **hooks)


# regressions for bugs that really happened

def test_first_heartbeats_from_unknown_worker_does_not_raise():
    m = HeartbeatMonitor(dead_after=15, clock=lambda: 0.0)
    assert m.record_heartbeat("never-seen") is False


def test_defaults_come_from_config_when_nothing_is_passed():
    m = HeartbeatMonitor()
    assert m.dead_after == config.DEAD_AFTER_SILENCE
    assert callable(m._clock) and isinstance(m._clock(), float)


def test_callback_can_call_the_monitor_without_deadlock():
    clock = FakeClock()
    seen = []
    m = HeartbeatMonitor(dead_after=15, clock=clock,
                         on_dead=lambda w: seen.append(m.alive_workers()))
    m.record_heartbeat("w1"); clock.advance(16); m.check()
    assert seen == [[]]


# detection

def test_beats_keep_a_worker_alive():
    clock, m = make()
    m.record_heartbeat("w1"); clock.advance(10)
    m.record_heartbeat("w1"); clock.advance(10)
    assert m.check() == [] and m.alive_workers() == ["w1"]


def test_silence_marks_dead():
    clock, m = make()
    m.record_heartbeat("w1"); clock.advance(16)
    assert m.check() == ["w1"] and m.alive_workers() == []


def test_exactly_dead_after_seconds_is_still_alive():
    clock, m = make()
    m.record_heartbeat("w1"); clock.advance(15)
    assert m.check() == []


def test_on_dead_fires_once_per_death():
    seen = []
    clock, m = make(on_dead=seen.append)
    m.record_heartbeat("w1"); clock.advance(16)
    m.check(); m.check(); m.check()
    assert seen == ["w1"]


# revival

def test_revival_returns_true_and_marks_alive():
    clock, m = make()
    assert m.record_heartbeat("w1") is False
    clock.advance(16); m.check()
    assert m.record_heartbeat("w1") is True
    assert m.alive_workers() == ["w1"]


# snapshot and thread

def test_snapshot_reports_unix_seconds():
    clock, m = make()
    m.record_heartbeat("w1"); clock.advance(5)
    (worker, state, seen_at), = m.snapshot()
    assert (worker, state) == ("w1", ALIVE)
    assert abs((time.time() - seen_at) - 5) < 1


def test_background_thread_marks_dead_and_stops():
    m = HeartbeatMonitor(dead_after=0.3, check_interval=0.1)
    m.record_heartbeat("w1"); m.start()
    time.sleep(0.7)
    assert m.alive_workers() == []
    assert m._state["w1"] == DEAD
    m.stop()
    assert m._thread is None

# log lines (the measurement script reads these) 

class Recorder:
    """Stands in for the manager's logger."""
    def __init__(self):
        self.lines = []

    def info(self, message):
        self.lines.append(message)

    warning = info


def test_alive_dead_and_revived_lines_are_logged():
    rec = Recorder()
    clock, m = make(event_log=rec)
    m.record_heartbeat("w1"); clock.advance(16); m.check(); m.record_heartbeat("w1")
    assert rec.lines == [
        "worker w1 ALIVE (first heartbeat)",
        "worker w1 DEAD (silent 16.0s)",
        "worker w1 REVIVED",
    ]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)