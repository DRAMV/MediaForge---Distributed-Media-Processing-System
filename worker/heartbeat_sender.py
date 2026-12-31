import logging
import threading

import grpc

from protos import farm_pb2, farm_pb2_grpc

log = logging.getLogger("worker")


class HeartbeatSender:
    def __init__(self, worker_id, targets, interval, channel_options=None,
                 stop_event=None, stamp=None, on_ack=None, connect=None):
        self.worker_id = worker_id
        self.targets = list(targets)
        self.interval = interval
        self._options = channel_options
        self._stop = stop_event if stop_event is not None else threading.Event()
        self._stamp = stamp if stamp is not None else (lambda: 0)   # lamport to put in each beat
        self._on_ack = on_ack if on_ack is not None else (lambda lamport: None)
        self._connect = connect if connect is not None else self._grpc_connect
        self._threads = []

    def _grpc_connect(self, target):
        channel = grpc.insecure_channel(target, options=self._options)
        return farm_pb2_grpc.ManagerStub(channel), channel.close

    def start(self):
        log.info("heartbeats -> %s every %ss", ", ".join(self.targets), self.interval)
        for target in self.targets:
            t = threading.Thread(target=self._run, args=(target,),
                                 name=f"heartbeat-{target}", daemon=True)
            t.start()
            self._threads.append(t)
        return self._threads

    def stop(self, wait=2.0):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=wait)

    def _run(self, target):
        stub, close = self._connect(target)
        delivering = True
        try:
            while not self._stop.wait(self.interval):
                try:
                    ack = stub.Heartbeat(
                        farm_pb2.HeartbeatRequest(worker_id=self.worker_id, lamport=self._stamp()),
                        timeout=self.interval,
                    )
                except grpc.RpcError as e:
                    if delivering:      # say it once per outage, not once per beat
                        log.info("heartbeat to %s not delivered (%s) - will retry",
                                 target, e.code().name)
                    delivering = False
                    continue
                if not delivering:
                    log.info("heartbeat to %s delivered again", target)
                    delivering = True
                if ack.lamport:
                    self._on_ack(ack.lamport)
        finally:
            close()