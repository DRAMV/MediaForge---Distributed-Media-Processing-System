import argparse
import concurrent.futures
import logging
import pathlib
import sys
import time

import grpc
from common import config
from common.clock import LamportClock
from common.logging_setup import setup_logging
from protos import farm_pb2, farm_pb2_grpc

# The manager's gRPC pool has 10 threads and each UploadVideo holds one while it
# waits for a worker. ReportResult needs a free thread too, so stay below 10.
MAX_SAFE_UPLOADS = 8

log = logging.getLogger("client")


def proto_supports_versions():
    """Return (req_has_version, reply_has_won) for the generated protobuf stubs."""
    req_fields = farm_pb2.UploadRequest.DESCRIPTOR.fields_by_name
    reply_fields = farm_pb2.UploadReply.DESCRIPTOR.fields_by_name
    req_ok = "version" in req_fields and "client_id" in req_fields
    reply_ok = "won" in reply_fields
    return req_ok, reply_ok


def parse_versions(raw, count):
    """Parse --versions or generate distinct versions [1..count] for --same-video."""
    if not raw:
        return list(range(1, count + 1))
    versions = []
    for part in raw.split(","):
        token = part.strip()
        if not token:
            continue
        try:
            value = int(token)
        except ValueError as exc:
            raise ValueError(f"invalid version number: {token!r}") from exc
        if value < 1:
            raise ValueError(f"versions must be >= 1 (got {value})")
        versions.append(value)
    if not versions:
        raise ValueError("--versions must contain at least one integer >= 1")
    return versions


def m1_order_key(result):
    """M1 total-order key matching scheduler/versions.py: higher version wins,
    then higher (lamport, client_id) stamp breaks ties.
    """
    return (
        int(result.get("version") or 0),
        int(result.get("lamport") or 0),
        str(result.get("client_id") or ""),
    )


def pick_deterministic_winner(results):
    """Return the single deterministic winner among accepted results under M1's rules."""
    accepted = [r for r in results if r.get("accepted")]
    if not accepted:
        return None
    return max(accepted, key=m1_order_key)


def classify_same_video_outcomes(results):
    """Assign WINNER / SUPERSEDED / LOSER / SKIPPED / FAILED / ERROR outcomes."""
    winner = pick_deterministic_winner(results)
    for r in results:
        if r.get("outcome") in ("ERROR", "LOSER", "SKIPPED", "FAILED"):
            continue
        if r.get("accepted"):
            r["outcome"] = "WINNER" if r is winner else "SUPERSEDED"
        else:
            r["outcome"] = "FAILED"
    return winner


def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Upload a video several times in parallel (or race versions of the same video)"
    )
    p.add_argument("file")
    p.add_argument("-n", "--count", type=int, default=None,
                   help="number of parallel uploads (default 4, or len(--versions))")
    p.add_argument("--manager", default=config.MANAGER_ADDRESS)
    p.add_argument("--out", default="results")
    p.add_argument("--timeout", type=float, default=config.CLIENT_RPC_TIMEOUT)
    p.add_argument("--task",
                   choices=("transcode", "thumbnail", "subtitles", "moderation"),
                   help="task type for every upload; omit to let the manager choose")
    p.add_argument("--same-video", action="store_true",
                   help="submit concurrent versions of the same logical video using M1 version ordering")
    p.add_argument("--versions", default="",
                   help="comma-separated integer versions for --same-video (default: 1..count)")
    p.add_argument("--video-name", default="",
                   help="logical video filename shared across --same-video uploads (default: basename of file)")
    p.add_argument("--client-prefix", default="client",
                   help="uploader client_id prefix for --same-video tie-breaking (default: client)")
    args = p.parse_args(argv)

    if args.versions and not args.same_video:
        p.error("--versions can only be used together with --same-video")

    if args.same_video:
        if args.versions:
            try:
                versions = parse_versions(args.versions, args.count or 4)
            except ValueError as exc:
                p.error(str(exc))
            if args.count is not None and args.count != len(versions):
                p.error(
                    f"--count ({args.count}) does not match number of --versions ({len(versions)})"
                )
            args.count = len(versions)
            args.version_list = versions
        else:
            args.count = 4 if args.count is None else args.count
            args.version_list = list(range(1, args.count + 1))
    else:
        args.count = 4 if args.count is None else args.count
        args.version_list = []

    if not 1 <= args.count <= MAX_SAFE_UPLOADS:
        p.error(f"--count must be between 1 and {MAX_SAFE_UPLOADS} "
                f"(the manager's thread pool would starve above that)")
    return args


def upload_one(
    index,
    stub,
    filename,
    data,
    task,
    timeout,
    out_dir,
    version=None,
    client_id="",
):
    result = {
        "index": index,
        "job_id": "-",
        "ok": False,
        "accepted": False,
        "outcome": "FAILED",
        "version": version,
        "client_id": client_id,
        "lamport": 0,
        "seconds": 0.0,
        "bytes": 0,
        "task": task or "-",
        "detail": "",
        "verdict": "",
    }
    start = time.perf_counter()

    clock = LamportClock(owner=client_id or f"client-{index}")
    sent_lamport = clock.send() if config.ENABLE_CLOCKS else 0
    result["lamport"] = sent_lamport

    if version is not None:
        log.info("upload #%d started (file=%s v%d client=%s)",
                 index, filename, version, client_id)
    else:
        log.info("upload #%d started", index)

    request = farm_pb2.UploadRequest(
        filename=filename,
        data=data,
        task_type=task or "",
    )
    req_fields = farm_pb2.UploadRequest.DESCRIPTOR.fields_by_name
    if version is not None:
        if "version" in req_fields:
            request.version = version
        if "client_id" in req_fields and client_id:
            request.client_id = client_id
    if config.ENABLE_CLOCKS and "lamport" in req_fields:
        request.lamport = sent_lamport

    try:
        reply = stub.UploadVideo(request, timeout=timeout)
        if config.ENABLE_CLOCKS and getattr(reply, "lamport", 0):
            clock.recv(reply.lamport)

        result["job_id"] = reply.job_id or "-"
        result["task"] = reply.task_type or result["task"]
        result["detail"] = reply.detail

        reply_fields = farm_pb2.UploadReply.DESCRIPTOR.fields_by_name
        has_won = "won" in reply_fields
        verdict = reply.verdict if "verdict" in reply_fields else ""
        result["verdict"] = verdict

        if has_won and not reply.won:
            if "duplicate" in (reply.detail or "").lower():
                result["outcome"] = "SKIPPED"
            else:
                result["outcome"] = "LOSER"
                result["detail"] = verdict or reply.detail or "declined by version referee"
        elif reply.data:
            out_path = out_dir / f"{reply.job_id}_{filename}"
            out_path.write_bytes(reply.data)
            result["bytes"] = len(reply.data)
            result["ok"] = True
            result["accepted"] = True
            result["outcome"] = "OK"
            if verdict:
                result["detail"] = f"{verdict}; {reply.detail}" if reply.detail else verdict
        elif "duplicate" in (reply.detail or "").lower():
            result["outcome"] = "SKIPPED"
        else:
            result["outcome"] = "FAILED"

    except grpc.RpcError as e:
        result["outcome"] = "ERROR"
        result["detail"] = f"{e.code().name}: {e.details()}"

    except Exception as e:
        result["outcome"] = "ERROR"
        result["detail"] = f"{type(e).__name__}: {e}"

    result["seconds"] = time.perf_counter() - start
    status_label = result["outcome"] if version is not None else ("done" if result["ok"] else "FAILED")
    log.info("upload #%d %s in %.1fs", index, status_label, result["seconds"])
    return result


def print_table(results, wall):
    print()
    print(f"{'#':>2}  {'job_id':<12} {'status':<7} {'task':<11} {'secs':>6} {'bytes':>9}  detail")
    print("-" * 92)
    for r in results:
        detail = r["detail"] if len(r["detail"]) <= 36 else r["detail"][:33] + "..."
        print(f"{r['index']:>2}  {r['job_id'][:12]:<12} {'OK' if r['ok'] else 'FAILED':<7} "
              f"{r['task']:<11} {r['seconds']:>6.1f} {r['bytes']:>9}  {detail}")
    ok = sum(r["ok"] for r in results)
    print("-" * 92)
    print(f"{ok}/{len(results)} succeeded, total wall time {wall:.1f}s")


def print_same_video_table(results, wall, filename, req_has_version, reply_has_won):
    winner = classify_same_video_outcomes(results)
    print()
    print(f"Logical video: {filename}")
    if not req_has_version or not reply_has_won:
        print(
            "NOTE: local protos/farm.proto does not include M1's version fields "
            "(UploadRequest.version/client_id/lamport and UploadReply.won/verdict "
            "from PR #80 on dev); requests were sent without wire-level version metadata."
        )
    print(
        f"{'#':>2}  {'ver':<4} {'client_id':<12} {'job_id':<12} {'outcome':<10} "
        f"{'task':<11} {'secs':>6} {'bytes':>9}  detail"
    )
    print("-" * 114)
    for r in results:
        ver_text = f"v{r['version']}" if r["version"] is not None else "-"
        detail = r["detail"] if len(r["detail"]) <= 36 else r["detail"][:33] + "..."
        print(
            f"{r['index']:>2}  {ver_text:<4} {r['client_id'][:12]:<12} "
            f"{r['job_id'][:12]:<12} {r['outcome']:<10} {r['task']:<11} "
            f"{r['seconds']:>6.1f} {r['bytes']:>9}  {detail}"
        )
    print("-" * 114)
    accepted = sum(1 for r in results if r["accepted"])
    losers = sum(1 for r in results if r["outcome"] == "LOSER")
    errors = sum(1 for r in results if r["outcome"] in ("ERROR", "FAILED"))
    print(
        f"{accepted} accepted, {losers} declined by referee, {errors} failed/error, "
        f"total wall time {wall:.1f}s"
    )
    if winner is not None:
        print(
            f"Deterministic winner (M1 order): #{winner['index']} "
            f"v{winner['version']} client={winner['client_id']} "
            f"job={winner['job_id']}"
        )
    else:
        print("Deterministic winner (M1 order): none (no upload accepted)")
    return winner


def main():
    setup_logging("client")
    args = parse_args()
    path = pathlib.Path(args.file)
    if not path.is_file():
        sys.exit(f"[client] file not found: {path}")

    data = path.read_bytes()
    out_dir = pathlib.Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    channel = grpc.insecure_channel(args.manager, options=config.CHANNEL_OPTIONS)
    stub = farm_pb2_grpc.ManagerStub(channel)

    if not args.same_video:
        log.info("firing %d parallel uploads of %s (%d bytes) at %s",
                 args.count, path.name, len(data), args.manager)
        wall_start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.count) as pool:
            futures = [pool.submit(upload_one, i + 1, stub, path.name, data,
                                   args.task, args.timeout, out_dir)
                       for i in range(args.count)]
            results = [f.result() for f in futures]   # submit order, so the table is ordered
        print_table(results, time.perf_counter() - wall_start)
        sys.exit(0 if all(r["ok"] for r in results) else 1)

    req_has_version, reply_has_won = proto_supports_versions()
    logical_name = args.video_name.strip() or path.name
    if not req_has_version or not reply_has_won:
        log.warning(
            "protos/farm.proto on this branch does not carry UploadRequest.version/"
            "client_id or UploadReply.won (merged on dev in PR #80); proceeding with "
            "available proto fields"
        )

    log.info(
        "firing %d parallel versioned uploads for logical video %s (versions=%s, %d bytes) at %s",
        args.count,
        logical_name,
        ",".join(f"v{v}" for v in args.version_list),
        len(data),
        args.manager,
    )
    wall_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.count) as pool:
        futures = [
            pool.submit(
                upload_one,
                i + 1,
                stub,
                logical_name,
                data,
                args.task,
                args.timeout,
                out_dir,
                version=version,
                client_id=f"{args.client_prefix}-{i + 1}",
            )
            for i, version in enumerate(args.version_list)
        ]
        results = [f.result() for f in futures]

    winner = print_same_video_table(
        results,
        time.perf_counter() - wall_start,
        logical_name,
        req_has_version,
        reply_has_won,
    )
    has_errors = any(r["outcome"] in ("ERROR", "FAILED") for r in results)
    sys.exit(0 if winner is not None and not has_errors else 1)


if __name__ == "__main__":
    main()
