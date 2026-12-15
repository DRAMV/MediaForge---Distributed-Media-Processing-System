import argparse, os, pathlib, sys, time
import grpc
from common import config
from common.clock import LamportClock
from protos import farm_pb2, farm_pb2_grpc

MAX_MSG = 64 * 1024 * 1024

def parse_args():
    p = argparse.ArgumentParser(description="Upload a video to the media farm")
    p.add_argument("file")
    p.add_argument("--manager", default="localhost:50051")
    p.add_argument("--out", default="results")
    p.add_argument("--timeout", type=float, default=60) #must exceed manager's 30s wait
    p.add_argument(
        "--task",
        choices=("transcode", "thumbnail", "subtitles", "moderation"),
        help="Task to perform; omit to let the manager choose",
    )
    # M1: which edit of this video this is. Two clients uploading the same
    # file with different versions is what makes the version race visible;
    # the manager's version referee (scheduler/versions.py) picks ONE winner.
    p.add_argument(
        "--version",
        type=int,
        default=1,
        help="Which edit of this video this is (v1, v2, ...); default 1",
    )
    # M1: unique uploader name. Two uploads of the SAME version number are
    # settled by the (lamport, client_id) stamp, so each uploader needs a
    # name of its own or the tie-break blurs them together.
    p.add_argument(
        "--client-id",
        default="",
        help="Unique uploader name, e.g. alice or bob; default client-<process id>",
    )
    return p.parse_args()

def main():
    from common.logging_setup import setup_logging, event
    log = setup_logging("client")

    args = parse_args()
    path = pathlib.Path(args.file)

    if not path.is_file():
        sys.exit(f"[client] file not found: {path}")
    if args.version < 1:
        sys.exit(f"[client] --version must be 1 or higher (got {args.version})")
    client_id = args.client_id or f"client-{os.getpid()}"

    # M1: the client keeps its own logical clock. Rule: tick before you
    # send (the upload is one of my events), merge the manager's stamp
    # when the reply comes back. The stamp proves WHO acted first.
    clock = LamportClock(owner=client_id)

    data = path.read_bytes()
    channel = grpc.insecure_channel(args.manager, options=[
        ("grpc.max_send_message_length", MAX_MSG),
        ("grpc.max_receive_message_length", MAX_MSG)
    ])
    stub = farm_pb2_grpc.ManagerStub(channel)

    clock_line = ""
    my_lamport = 0
    if config.ENABLE_CLOCKS:
        my_lamport = clock.send()  # tick-before-send: this upload is my event
        clock_line = f" my stamp={clock.stamp()}"

    event(log, "H1", f"uploading {path.name} v{args.version} as {client_id} "
          f"({len(data)} bytes) to {args.manager}{clock_line}")
    start = time.time()

    request = farm_pb2.UploadRequest(
        filename=path.name,
        data=data,
        task_type=args.task or "",
    )
    # M1: the three new boxes only exist once the farm.proto v3 PR is
    # merged and the protos are regenerated. Ask the form whether it has
    # the boxes before writing in them, so this client also works on
    # machines that still run the old contract.
    fields = farm_pb2.UploadRequest.DESCRIPTOR.fields_by_name
    if "version" in fields:
        request.version = args.version
        request.client_id = client_id
    elif args.version != 1:
        event(log, "H1", f"proto here has no version box yet - "
              f"v{args.version} sent without it (old contract)")
    if config.ENABLE_CLOCKS and "lamport" in fields:
        request.lamport = my_lamport

    try:
        reply = stub.UploadVideo(request, timeout=args.timeout)
    except grpc.RpcError as e:
        sys.exit(f"[client] RPC failed: {e.code().name} - {e.details()}")

    if config.ENABLE_CLOCKS and reply.lamport:
        clock.recv(reply.lamport)  # merge the manager's stamp into mine

    reply_fields = farm_pb2.UploadReply.DESCRIPTOR.fields_by_name
    has_won = "won" in reply_fields

    if has_won and not reply.won:
        # the manager declined this upload (version race or a manager error)
        if "duplicate" in (reply.detail or "").lower():
            print(f"[client] VERDICT: skipped - {reply.detail}")
            return
        reason = (reply.verdict if "verdict" in reply_fields else "") \
            or (reply.detail or "")
        print(f"[client] VERDICT: loser - v{args.version} of {path.name} "
              f"from {client_id} was not accepted (job={reply.job_id})")
        print(f"[client] referee said: {reason or 'no reason given'}")
        return

    if not reply.data:
        # accepted but nothing to deliver (e.g. a dedup duplicate)
        if "duplicate" in (reply.detail or "").lower():
            print(f"[client] VERDICT: skipped - {reply.detail}")
            return
        sys.exit(f"[client] no result for job={reply.job_id}: {reply.detail}")

    out = pathlib.Path(args.out); out.mkdir(parents=True, exist_ok=True)
    out_path = out / f"{reply.job_id}_{path.name}"

    if reply.detail.startswith("thumbnail: created"):
        out_path = out_path.with_suffix(".jpg")

    elif reply.detail.startswith("transcode: converted"):
        out_path = out_path.with_suffix(".mp4")

    elif reply.task_type == "subtitles":
        out_path = out_path.with_suffix(".srt")

    elif reply.task_type == "moderation":
        out_path = out_path.with_suffix(".json")

    out_path.write_bytes(reply.data)

    stamp = (f" lamport={reply.lamport} myclock={clock.value}"
             if config.ENABLE_CLOCKS else "")
    event(log, "H9", f"job={reply.job_id} v{args.version} done in "
          f"{time.time()-start:.1f}s: {reply.detail}{stamp}")
    print(f"[client] VERDICT: winner - v{args.version} of {path.name} "
          f"from {client_id} is the accepted cut (job={reply.job_id})")
    if "verdict" in reply_fields and reply.verdict:
        print(f"[client] referee said: {reply.verdict}")
    print(f"[client] saved {len(reply.data)} bytes -> {out_path}")

if __name__ == "__main__":
    main()
