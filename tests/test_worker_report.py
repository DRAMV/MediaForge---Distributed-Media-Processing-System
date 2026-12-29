# The worker must echo Job.attempt in its result so the manager can drop zombie results.
from protos import farm_pb2
from worker import manager_client


class FakeChannel:
    def __init__(self):
        self.sent = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def unary_unary(
            self, 
            method, 
            request_serializer=None, 
            response_deserializer=None, **kw
            ):
            
        def call(request, timeout=None, **kwargs):
            self.sent.append(request)
            return farm_pb2.ReportAck(ok=True)
        return call


def report(monkeypatch, **kwargs):
    channel = FakeChannel()
    monkeypatch.setattr(manager_client.grpc, "insecure_channel", lambda *a, **k: channel)
    assert manager_client.report_result("m:1", "J-1", b"x", "ok", **kwargs) is True
    return channel.sent[0]


def test_attempt_is_echoed(monkeypatch):
    assert report(monkeypatch, attempt=3).attempt == 3


def test_attempt_defaults_to_zero_for_old_callers(monkeypatch):
    sent = report(monkeypatch)
    assert sent.attempt == 0 and sent.job_id == "J-1"