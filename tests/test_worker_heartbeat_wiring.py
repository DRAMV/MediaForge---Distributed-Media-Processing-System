# WorkerService must hand the configured targets to HeartbeatSender, and stay silent when heartbeats are off.
from common import config
from worker import worker as worker_module
from worker.worker import WorkerService


class RecordingSender:
    made = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.started = False
        RecordingSender.made.append(self)

    def start(self):
        self.started = True


def service(monkeypatch, **settings):
    RecordingSender.made = []
    monkeypatch.setattr(worker_module, "HeartbeatSender", RecordingSender)
    for name, value in settings.items():
        monkeypatch.setattr(config, name, value)
    return WorkerService(None, None)


def test_disabled_creates_no_sender(monkeypatch):
    svc = service(monkeypatch, ENABLE_HEARTBEATS=False)
    assert svc.start_heartbeat_sender() is None
    assert RecordingSender.made == []


def test_every_configured_target_is_passed_on_and_started(monkeypatch):
    targets = ["manager-1:50051", "manager-2:50051", "manager-3:50051"]
    svc = service(monkeypatch, ENABLE_HEARTBEATS=True, HEARTBEAT_TARGETS=targets,
                  HEARTBEAT_INTERVAL=2.5, WORKER_ID="ha-worker-1", ENABLE_CLOCKS=False)
    sender = svc.start_heartbeat_sender()
    assert sender is RecordingSender.made[0] and sender.started
    kw = sender.kwargs
    assert kw["targets"] == targets and kw["interval"] == 2.5 and kw["worker_id"] == "ha-worker-1"


def test_the_existing_shutdown_event_still_stops_the_sender(monkeypatch):
    svc = service(monkeypatch, ENABLE_HEARTBEATS=True, HEARTBEAT_TARGETS=["m:1"])
    svc.start_heartbeat_sender()
    assert RecordingSender.made[0].kwargs["stop_event"] is svc._hb_stop


def test_lamport_hooks_follow_the_clock_flag(monkeypatch):
    off = service(monkeypatch, ENABLE_HEARTBEATS=True, HEARTBEAT_TARGETS=["m:1"], ENABLE_CLOCKS=False)
    off.start_heartbeat_sender()
    assert RecordingSender.made[0].kwargs["stamp"] is None
    assert RecordingSender.made[0].kwargs["on_ack"] is None

    on = service(monkeypatch, ENABLE_HEARTBEATS=True, HEARTBEAT_TARGETS=["m:1"], ENABLE_CLOCKS=True)
    on.start_heartbeat_sender()
    kw = RecordingSender.made[0].kwargs
    assert callable(kw["stamp"]) and callable(kw["on_ack"])