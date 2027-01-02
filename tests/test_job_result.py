from common import config
from common.job_result import FAILURE_PREFIX, failure_detail, is_failure
from worker import worker as worker_module
from worker.worker import WorkerService
from protos import farm_pb2


def test_failure_detail_is_recognised_as_a_failure():
    detail = failure_detail(RuntimeError("Simulated moderation content failure"))
    assert detail == "FAILED: RuntimeError: Simulated moderation content failure"
    assert is_failure(detail)


def test_normal_details_are_not_failures():
    for detail in ("", None, "ok", "transcoded to 720p", "moderation: safe (0.98)", "not FAILED: really"):
        assert not is_failure(detail)


class Recorder:
    sent = None

    @staticmethod
    def report(address, job_id, data, detail, lamport=0, attempt=0):
        Recorder.sent = dict(job_id=job_id, data=data, detail=detail, attempt=attempt)
        return True


class StatusStub:
    def update(self, *args, **kwargs):
        pass


def test_a_task_exception_reaches_the_manager_as_a_marked_failure(monkeypatch):
    def boom(job):
        raise RuntimeError("Simulated moderation content failure")

    monkeypatch.setattr(worker_module, "process_job", boom)
    monkeypatch.setattr(worker_module, "report_result", Recorder.report)
    service = WorkerService(None, StatusStub())
    service.process_in_background(farm_pb2.Job(job_id="J-1", task_type="moderation", attempt=2))
    sent = Recorder.sent
    assert sent["data"] == b"" and sent["attempt"] == 2
    assert is_failure(sent["detail"]) and sent["detail"].startswith(FAILURE_PREFIX)
