import threading
import time

import grpc

from protos import farm_pb2
from worker.heartbeat_sender import HeartbeatSender


class Down(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


class FakeStub:
    def __init__(self, behaviour):
        self.behaviour = behaviour          # "ok", "down" or "hang"
        self.beats = []
        self.release = threading.Event()    # lets a "hang" call finish when the test is over

    def Heartbeat(self, request, timeout=None):
        self.beats.append(request)
        if self.behaviour == "hang":
            self.release.wait()
        elif self.behaviour == "down":
            raise Down()
        return farm_pb2.HeartbeatAck(ok=True, lamport=7)


def sender_for(stubs, **kw):
    closed = []

    def connect(target):
        return stubs[target], lambda: closed.append(target)

    s = HeartbeatSender("w1", list(stubs), 0.05, connect=connect, **kw)
    return s, closed


def stop_and_release(s, stubs):
    for stub in stubs.values():
        stub.release.set()
    s.stop()


def test_every_target_receives_beats_with_the_worker_id():
    stubs = {"m1": FakeStub("ok"), "m2": FakeStub("ok"), "m3": FakeStub("ok")}
    s, _ = sender_for(stubs)
    s.start()
    time.sleep(0.4)
    stop_and_release(s, stubs)
    for stub in stubs.values():
        assert len(stub.beats) >= 3
        assert {b.worker_id for b in stub.beats} == {"w1"}


def test_a_hanging_manager_does_not_delay_the_others():
    stubs = {"m1": FakeStub("ok"), "dead": FakeStub("hang"), "m3": FakeStub("ok")}
    s, _ = sender_for(stubs)
    s.start()
    time.sleep(0.4)
    healthy = (len(stubs["m1"].beats), len(stubs["m3"].beats))
    hung = len(stubs["dead"].beats)
    stop_and_release(s, stubs)
    assert healthy[0] >= 3 and healthy[1] >= 3
    assert hung == 1                       # stuck inside its first call, nothing else waited for it


def test_a_down_manager_keeps_being_retried_and_others_are_unaffected():
    stubs = {"m1": FakeStub("ok"), "m2": FakeStub("down")}
    s, _ = sender_for(stubs)
    s.start()
    time.sleep(0.4)
    stop_and_release(s, stubs)
    assert len(stubs["m1"].beats) >= 3
    assert len(stubs["m2"].beats) >= 3


def test_lamport_stamp_goes_out_and_the_ack_is_merged():
    stubs = {"m1": FakeStub("ok")}
    merged = []
    s, _ = sender_for(stubs, stamp=lambda: 42, on_ack=merged.append)
    s.start()
    time.sleep(0.2)
    stop_and_release(s, stubs)
    assert stubs["m1"].beats[0].lamport == 42
    assert merged and set(merged) == {7}


def test_stop_ends_every_thread_and_closes_every_channel():
    stubs = {"m1": FakeStub("ok"), "m2": FakeStub("ok")}
    s, closed = sender_for(stubs)
    threads = s.start()
    time.sleep(0.1)
    stop_and_release(s, stubs)
    assert not any(t.is_alive() for t in threads)
    assert sorted(closed) == ["m1", "m2"]