from common import config
from scheduler.heartbeats import HeartbeatMonitor

def test_first_heartbeats_from_unknown_worker_does_not_raise():
    m = HeartbeatMonitor(dead_after=15, clock=lambda: 0.0)
    assert m.record_heartbeat("never-seen") is False

def test_defaults_come_from_config_when_nothing_is_passed():
    m = HeartbeatMonitor()
    assert m.dead_after == config.DEAD_AFTER_SILENCE
    assert callable(m._clock) and isinstance(m._clock(), float)


def test_on_dead_and_on_revive_fire_once():
    t = {"now": 0.0}
    dead, back = [], []
    m = HeartbeatMonitor(dead_after=3, clock=lambda: t["now"],
                         on_dead=dead.append, on_revive=back.append)
    m.record_heartbeat("w1")
    t["now"] = 4.0
    assert m.check() == ["w1"] and m.check() == []
    assert dead == ["w1"]
    assert m.record_heartbeat("w1") is True
    assert back == ["w1"]
    assert m.record_heartbeat("w1") is False and back == ["w1"]


def test_hooks_silent_when_not_leader():
    t = {"now": 0.0}
    dead = []
    m = HeartbeatMonitor(dead_after=3, clock=lambda: t["now"],
                         on_dead=dead.append, is_leader=lambda: False)
    m.record_heartbeat("w1"); t["now"] = 4.0
    assert m.check() == ["w1"] and dead == []


def test_hook_exception_is_contained():
    t = {"now": 0.0}
    def boom(w): raise RuntimeError("x")
    m = HeartbeatMonitor(dead_after=1, clock=lambda: t["now"], on_dead=boom)
    m.record_heartbeat("w1"); t["now"] = 2.0
    assert m.check() == ["w1"]


if __name__ == "__main__":
    test_defaults_come_from_config_when_nothing_is_passed()
    test_first_heartbeats_from_unknown_worker_does_not_raise()