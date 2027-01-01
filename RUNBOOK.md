# MediaForge — complete runbook (Docker → every feature)

All commands assume you are in the repo root:

```bash
cd "/Volumes/EXTERNAL/Uni Projects/MediaForge/MediaForge---Distributed-Media-Processing-System"
```

Verified on: Docker Desktop 29.9.3 / Compose v5.7.0, image `mediaforge` (Python 3.12 + ffmpeg),
`tests/` green, sample job `J-cdd91b90` produced `results/J-cdd91b90_sample.mp4`.

---

## 0. Before you start

- Docker Desktop must be running. The Dockerfile installs PyTorch from the **CPU index**
  before `COPY requirements.txt`, so no NVIDIA CUDA wheels (~5 GB of waste on macOS/arm64)
  are downloaded; that layer also survives `requirements.txt` edits.
- `requirements.txt` pins `av==18.1.0`: faster-whisper 1.2.1 passes `metadata_errors` to
  `av.open()`, which PyAV 19 removed (subtitle jobs fail with a TypeError otherwise).
- Ports: `50051` (manager), `50061-50065` (HA managers), `8080`/`8081` (status pages).
- Input file exists: `samples/sample.mp4` (~40 MB, under the 64 MiB gRPC limit).
- macOS on this external volume can create `._*` AppleDouble sidecars that break Docker's
  context reader. If a build fails with `failed to xattr ._...`, run:
  `find . -maxdepth 1 -name '._*' -delete`

---

## 1. One-time build and normal start/stop

```bash
docker compose up -d --build manager worker-1 worker-2   # first time / after Dockerfile, requirements.txt or farm.proto change
docker compose ps                                        # expect manager, worker-1, worker-2 "Up"
docker compose logs -f manager                           # expect "listening on port 50051"
```

Later starts (no rebuild needed) and shutdown:

```bash
docker compose up -d            # plain up — does NOT rebuild
docker compose down             # stop + remove basic containers (keeps image, volumes, results)
docker compose --profile ha down  # ALSO needed to remove profiled HA containers, if you ran them
```

Rapid `.py` editing without rebuilds (uses `docker-compose.dev.yml`, which mounts `.:/app`):

```bash
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build
# edit any .py file, then:
docker compose -f docker-compose.yml -f docker-compose.dev.yml restart worker-1
# farm.proto edits STILL need a rebuild (gen_proto.py runs at build time)
```

---

## 2. Core request pipeline (H1 → H9)

```bash
docker compose run --rm client python -m client.client \
  samples/sample.mp4 --manager manager:50051 --task transcode --timeout 120
```

Expected client stdout:

```text
[H1] uploading sample.mp4 (41491762 bytes) to manager:50051
[H9] job=J-xxxxxxxx done in ~3s: transcode: converted video to H.264/AAC MP4
[client] saved 43938886 bytes -> results/J-xxxxxxxx_sample.mp4
```

Expected `docker compose logs manager`:

```text
[H2] got video job=J-... file=sample.mp4 bytes=41491762
[H3] scheduling job=J-... -> worker at worker-1:50052
[H5] worker=worker-1 got job=J-... task=transcode (accepted=True)
[H7] worker=worker-1 done job=J-... bytes=...
[H8] sending result to client job=J-... bytes=...
[H9] delivered job=J-... - happy path complete
```

Expected `docker compose logs worker-1`: `[worker:worker-1]lsitening on port 50052`,
`status: http://localhost:8080`, `accepted job=...`, `DONE job=...: transcode: converted ...`
(`lsitening` is a real typo in the source, not a failure).

Verify the output codec inside the client container (it mounts `./results`):

```bash
docker compose run --rm --no-deps client sh -c \
  'ffprobe -v error -show_entries stream=codec_name -of default=nw=1 results/J-*_sample.mp4 | head -4'
```

Rounds alternate between `worker-1` and `worker-2` — submit a few jobs and watch `[H3]`.

---

## 3. Every processing task

```bash
# 2) thumbnail -> results/J-..._sample.jpg (320px wide)
docker compose run --rm client python -m client.client samples/sample.mp4 \
  --manager manager:50051 --task thumbnail

# 3) subtitles -> results/J-..._sample.srt (downloads a faster-whisper model on first use)
docker compose run --rm client python -m client.client samples/sample.mp4 \
  --manager manager:50051 --task subtitles --timeout 300

# 4) moderation -> results/J-..._sample.json (downloads Falconsai/nsfw_image_detection)
docker compose run --rm client python -m client.client samples/sample.mp4 \
  --manager manager:50051 --task moderation --timeout 300
```

Notes:
- The whisper/NSFW models are cached in the named volume `hf-models` mounted at
  `/root/.cache/huggingface` on every worker. Only the **first ever** subtitle/moderation job
  downloads them; `docker compose down` no longer loses them.
- The manager's `FARM_JOB_RESULT_TIMEOUT` is set to 300 in `docker-compose.yml` because the first
  model load can take longer than the 30 s code default. Always pass `--timeout 300` to the client
  as well (client default is 60 s).
- Subtitles on a video with no speech returns `FAILED: ValueError: No speech was recognized`.
- Moderation needs ffmpeg **and** ffprobe (both are in the image). Inspect the JSON with
  `python -c 'import json,glob; d=json.load(open(sorted(glob.glob("results/*.json"))[-1])); print(d["status"], d["frames_checked"], d["frames_flagged"])'`.

Task auto-selection (no `--task`): manager looks for `transcode`, `thumbnail`, `subtitles`,
`moderation` in the filename, else uses `FARM_DEFAULT_TASK=transcode`:

```bash
cp samples/sample.mp4 samples/thumbnail_demo.mp4
docker compose run --rm client python -m client.client samples/thumbnail_demo.mp4 \
  --manager manager:50051 --timeout 120
docker compose logs manager | grep 'task=thumbnail'
```

---

## 4. Failure paths and concurrent uploads

```bash
# invalid task -> gRPC INVALID_ARGUMENT "Unknown task type: bogus"
docker compose run --rm --no-deps client python -c 'import grpc; from protos import farm_pb2 as pb, farm_pb2_grpc as svc; ch=grpc.insecure_channel("manager:50051");
try: svc.ManagerStub(ch).UploadVideo(pb.UploadRequest(filename="bad.mp4", data=b"x", task_type="bogus"))
except grpc.RpcError as e: print(e.code().name, e.details())'

# missing local file -> client exits before any RPC
docker compose run --rm client python -m client.client samples/nope.mp4 --manager manager:50051

# 9 parallel uploads -> argparse error (limit is 1..8; manager has 10 gRPC threads)
docker compose run --rm client python -m client.client samples/sample.mp4 -n 9 --manager manager:50051 2>/dev/null || true
docker compose run --rm client python -m client.concurrent_client samples/sample.mp4 -n 9 --manager manager:50051

# valid concurrent run: 4 identical uploads, per-upload table + totals
docker compose run --rm client python -m client.concurrent_client \
  samples/sample.mp4 -n 4 --manager manager:50051 --task transcode --timeout 120
```

`concurrent_client` prints a table of `job_id / ok / seconds / bytes / task / detail` and exits 0
only if all uploads succeed. It never remaps file suffixes, so subtitle/moderation results from it
keep `.mp4`; rename manually before inspecting.
Manager-side failure tokens: `FAILED: no worker available`,
`FAILED: timeout waiting for worker to finish job`.

---

## 5. Worker status page + cluster dashboard

Each worker runs an HTTP status server on `127.0.0.1:8080` **inside its container**
(`GET /` = HTML, `GET /api/status` = JSON). It is loopback-bound and not published by compose,
so query it from inside that worker:

```bash
# start a job in one shell (keep it running), then in another:
docker compose exec worker-1 python -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8080/api/status").read().decode())'
docker compose exec worker-1 python -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8080/").status)'
```

Standalone cluster dashboard (also loopback-bound):

```bash
docker compose exec -d worker-1 python -m dashboard.status_page --port 8081 \
  --workers http://127.0.0.1:8080
docker compose exec worker-1 python -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8081/api/status").read().decode())'
```

Cross-container URLs like `http://worker-2:8080` will show `UNREACHABLE` because the worker binds
to loopback only. To see two real workers in one dashboard, run two workers on the host with
`FARM_WORKER_PORT=50052/50053`, `FARM_STATUS_PORT=8080/8081` and start the dashboard with those
two URLs (host Python must be ≥3.10). There is no dashboard service in compose.

Job states visible on the page: `QUEUED → RUNNING → DONE/FAILED`; finished jobs are pruned to 100.

---

## 6. Optional features that are OFF by default (leases, dedup, clocks, heartbeats)

Save this as `docker-compose.flags.yml`, then recreate the basic stack with it:

```yaml
services:
  manager:
    environment:
      FARM_ENABLE_HEARTBEATS: "1"
      FARM_ENABLE_LEASES: "1"
      FARM_LEASE_SECONDS: "5"
      FARM_ENABLE_DEDUP: "1"
      FARM_ENABLE_CLOCKS: "1"
      FARM_JOB_RESULT_TIMEOUT: "300"
  worker-1:
    environment:
      FARM_ENABLE_HEARTBEATS: "1"
      FARM_ENABLE_CLOCKS: "1"
      FARM_HEARTBEAT_INTERVAL: "1"
      FARM_DEAD_AFTER_SILENCE: "5"
  worker-2:
    environment:
      FARM_ENABLE_HEARTBEATS: "1"
      FARM_ENABLE_CLOCKS: "1"
      FARM_HEARTBEAT_INTERVAL: "1"
      FARM_DEAD_AFTER_SILENCE: "5"
```

```bash
docker compose down
docker compose -f docker-compose.yml -f docker-compose.flags.yml up -d --force-recreate manager worker-1 worker-2
```

### 6.1 Heartbeats + dead-worker ordering

```bash
docker compose logs worker-1 | grep 'heartbeats ->'
docker compose exec manager python -c 'import grpc; from protos import farm_pb2 as pb, farm_pb2_grpc as svc; ch=grpc.insecure_channel("localhost:50051"); print(list(svc.ManagerStub(ch).ListWorkers(pb.Empty()).workers))'
docker compose pause worker-2          # silence it; wait > 5s (FARM_DEAD_AFTER_SILENCE)
docker compose exec manager python -c 'import grpc; from protos import farm_pb2 as pb, farm_pb2_grpc as svc; ch=grpc.insecure_channel("localhost:50051"); print(list(svc.ManagerStub(ch).ListWorkers(pb.Empty()).workers))'
docker compose unpause worker-2
```

Expect `state: "ALIVE"` to become `"DEAD"`. DEAD status is only visible through `ListWorkers`
(not logs), and `[H3]` scheduling then tries that worker last. With heartbeats off (default),
`ListWorkers` is empty.

### 6.2 Dedup (SHA-256 of file bytes)

```bash
docker compose run --rm client python -m client.client samples/sample.mp4 --manager manager:50051 --task transcode
docker compose run --rm client python -m client.client samples/sample.mp4 --manager manager:50051 --task transcode
docker compose logs manager | grep 'dedup hit'
```

Second upload has `data=b""` and detail starting `duplicate input: identical file already processed`;
the simple client treats that as "no result" and exits non-zero. Dedup keys are per-manager, in-memory.

### 6.3 Lamport clocks

```bash
docker compose run --rm client python -m client.client samples/sample.mp4 --manager manager:50051 --task transcode
docker compose logs manager worker-1 | grep -E 'clock job=|clock result'
# inject a skewed clock: manager merges max(local, remote)+1
docker compose exec manager python -c 'import grpc; from protos import farm_pb2 as pb, farm_pb2_grpc as svc; ch=grpc.insecure_channel("localhost:50051"); print(svc.ManagerStub(ch).Heartbeat(pb.HeartbeatRequest(worker_id="skewed", lamport=999)))'
docker compose run --rm client python -c 'import os; os.environ["FARM_ENABLE_CLOCKS"]="1"; import runpy,sys; sys.argv=["client.client","samples/sample.mp4","--manager","manager:50051","--task","transcode"]; runpy.run_module("client.client", run_name="__main__")' 2>&1 | grep 'lamport='
```

The client only prints `lamport=` when **its own** process has `FARM_ENABLE_CLOCKS=1`.

### 6.4 Lease expiry

Requires `FARM_ENABLE_LEASES=1` and `FARM_LEASE_SECONDS=5` (above).

1. In terminal A, start a job with a generous client timeout:
   `docker compose run --rm client python -m client.client samples/sample.mp4 --manager manager:50051 --task transcode --timeout 60`
2. In terminal B, as soon as `docker compose logs manager | grep '\[H5\]'` appears, freeze both
   workers: `docker compose pause worker-1 worker-2`.
3. Wait > 5 s, then: `docker compose logs manager | grep 'lease expired job='`.
4. Unpause: `docker compose unpause worker-1 worker-2`.

Known limitation: expiry marks the job FAILED; it does **not** silently requeue it
(explicit M2 TODO in `scheduler/node.py`). A late worker result after expiry can produce a client-side error.

---

## 7. HA: election, replicated log, failover

Stop the basic stack first, then start the HA profiles by name:

```bash
docker compose down                 # if the basic stack is running
docker compose up -d --build manager-1 manager-2 manager-3 manager-4 manager-5 ha-worker-1 ha-worker-2 ha-worker-3
docker compose logs manager-1 manager-2 manager-3 manager-4 manager-5 | grep 'became LEADER'
```

`FARM_PEERS`, `FARM_WORKERS`, election and heartbeats are already set in `docker-compose.yml`.
Host ports: manager-1 → `50061`, manager-2 → `50062`, manager-3 → `50063`, manager-4 → `50064`, manager-5 → `50065` (all internal `50051`).
A majority is 3 of 5, so the cluster keeps working with up to 2 managers down.

Only the leader accepts uploads; each candidate logs `became CANDIDATE`, the winner
`became LEADER (N votes)`, the others `became FOLLOWER`.

```bash
# try each manager from inside the compose network:
for n in 1 2 3 4 5; do
  echo "== manager-$n =="
  docker compose run --rm client python -m client.client samples/sample.mp4 \
    --manager manager-$n:50051 --task transcode --timeout 120 2>&1 | tail -3
done

# replication evidence on the leader:
docker compose logs manager-1 manager-2 manager-3 manager-4 manager-5 | grep 'committed in log (index'
# non-leader rejection evidence:
docker compose logs manager-1 manager-2 manager-3 manager-4 manager-5 | grep -E 'NOT_LEADER|rejected upload'
# workers forwarding a result to a follower:
docker compose logs manager-1 manager-2 manager-3 manager-4 manager-5 | grep 'forwarding result job='
```

Inject a Lamport-skewed heartbeat on any node as in §6.3; votes use log freshness
(`last_log_term, last_log_index`), so a node with a stale log cannot win.

Fault scripts (run from the repo root, all five managers must be up):

```bash
./faults/kill_leader.sh                 # auto-detects current leader from "became LEADER" and kills it
docker compose logs -f manager-1 manager-2 manager-3 manager-4 manager-5   # watch a new LEADER line (usually ~2 s)
./faults/demo_failover.sh               # kills leader, prints "New leader elected X.XX s after the kill"
./faults/restart_node.sh manager-1      # restart the victim; it catches up via AppendEntries
```

Manual partition/heal (the `partition_network.sh`, `heal_network.sh`, `skew_clock.sh` files are empty):

```bash
docker compose pause manager-4 manager-5; sleep 20; docker compose logs -f manager-1 manager-2 manager-3
docker compose unpause manager-4 manager-5
```

Caveat: HA workers are configured with `FARM_MANAGER_ADDRESS=manager-1:50051`. If manager-1 is the
one killed, workers lose their reporting endpoint and jobs can hit
`timeout waiting for worker to finish job`; restart manager-1 to restore end-to-end results.

---

## 8. Test suite (all 11 modules, no pytest needed)

Pytest is not installed in the image. Tests have `__main__` blocks; invoke them as modules from
`/app` (running `python tests/test_x.py` directly fails with `ModuleNotFoundError: scheduler`):

```bash
docker compose run --rm --no-deps client sh -c 'set -e; for f in tests/test_*.py; do m="tests.$(basename "$f" .py)"; echo "=== $m ==="; python -m "$m"; done'
```

Verified output ends with all PASS lines (`PASS election thread survives an error` includes an
intentional traceback from fault injection — not a failure). Two tests bind real sockets:
`test_raft_grpc.py` uses `50061-50063`, `test_log_replication.py` uses `50071-50073`; run them with
`--no-deps` and while the HA stack is **down**. Host Python here is 3.9 and has no pytest/grpcio,
so run tests in the container.

Coverage: `test_apply_log` (ENQUEUE_JOB/JOB_DONE applied to store), `test_dedup` (16-thread single
winner, DONE blocks repeat, fail releases key), `test_election` (leader/no-majority/stale-log vote
rules, thread survives error), `test_heartbeat_handlers` (clock merge + ListWorkers ALIVE),
`test_heartbeats` (unknown worker, config defaults), `test_leases` (holder-only completion, expiry,
superseded attempt), `test_log_replication` (quorum commit, catch-up, stale node cannot win),
`test_raft_grpc` (real gRPC election + failover), `test_replicated_log` (majority commit, conflict
truncation, heartbeat), `test_scheduler_core` (round-robin, DEAD last), `test_state_store`
(assign/create). No tests cover client, worker tasks, dashboard, or fault scripts — use §2-§7 for those.

---

## 9. Cleanup

```bash
docker compose down                                     # basic stack
docker compose --profile ha down                        # profiled HA containers need the profile flag
docker compose -f docker-compose.yml -f docker-compose.flags.yml down
docker compose ps -a                                    # verify nothing is left running
rm -f samples/thumbnail_demo.mp4                        # optional test artifact
```

`results/` is gitignored; generated result files are safe to keep/delete. `logs/` files appear only
if you set `LOG_FILE=1` (election transitions and worker print-lines still go only to stdout).
`docker compose down` keeps the `hf-models` volume; delete it only if you want to re-download models:
`docker volume ls | grep hf-models` then `docker volume rm <project>_hf-models`.

**Build cache:** never run `docker builder prune` / `docker system prune -a` if you want to keep
pip/apt downloads. Check what is cached with `docker system df`.

---

## 10. Quick troubleshooting

| Symptom | Fix |
|---|---|
| Build fails `failed to xattr ._...` | Delete macOS sidecars: `find . -maxdepth 1 -name '._*' -delete` |
| `ModuleNotFoundError: scheduler` in tests | Use `python -m tests.test_x`, not `python tests/test_x.py` |
| Test ports busy | Stop HA stack; `test_raft_grpc` wants 50061-50063 |
| Subtitles/moderation time out | `FARM_JOB_RESULT_TIMEOUT=300` is set in compose; also pass `--timeout 300` to the client |
| Subtitles fail `unexpected keyword argument 'metadata_errors'` | `av==18.1.0` is pinned in requirements; rebuild the image so it replaces PyAV 19 |
| Dashboard shows only one/`UNREACHABLE` workers | Worker status binds `127.0.0.1`; run workers on host for multi-worker view |
| Every upload says `NOT_LEADER` | You are hitting an HA follower; upload to the node that logged `became LEADER` |
| Results over ~64 MiB | gRPC limit `FARM_MAX_MSG=67108864`; use a smaller file |
| `python -m scheduler.node --help` starts a server | No argparse on manager/worker; config is env-only |

## Measuring fault 1 and fault 4 (M2)

Measurements are saved in metrics/results.csv.

The CSV columns are:

fault_id,metric,value,unit,run_id,timestamp

### Fault 1 - Leader election time

Start the five-manager HA stack and allow a leader to be elected.

To perform ten experiments:

```bash
./faults/measure_election.sh 10
```

Each experiment stops the selected leader, measures the
election duration and restarts the stopped manager.

### Fault 4 - Follower log catch-up

Stop a follower:

```bash
docker compose --profile ha stop manager-3
```

Submit several jobs using the current leader's address.
Wait for the jobs to finish before restarting the follower.

```bash
./faults/restart_node.sh manager-3
```

The script records the received entries and the elapsed time
until local commit completion.

Use a dedicated test cluster for these experiments.
Raw fault events are recorded in results/fault_events.log.


## HA Compose Configuration

| File | Purpose |
|---|---|
| `docker-compose.yml` | Main configuration for the basic and five-manager HA stacks. |
| `docker-compose.override.yml` | Existing clock-skew override, retained for compatibility. |
| `docker-compose.heartbeat.yml` | Optional legacy heartbeat configuration. Not required for the HA stack. |
| `docker-compose.dev.yml` | Development configuration for mounting local source code into containers. |

The HA managers share the `x-ha-env` configuration, while the three HA workers share `x-ha-worker-env`.

Worker heartbeats are configured to target all five managers. Each worker retains a unique ID matching its service hostname. Clock-skew monitoring is configured for all five managers.

### Starting the HA stack

After the worker recovery and requeue changes have been integrated, run:

```bash
docker compose -f docker-compose.yml --profile ha up -d --build \
  manager-1 manager-2 manager-3 manager-4 manager-5 \
  ha-worker-1 ha-worker-2 ha-worker-3
```

Specifying the HA services explicitly avoids starting the basic stack alongside them.

To validate the configuration:

```bash
docker compose -f docker-compose.yml --profile ha config --quiet
```

Configuration flags are read at startup. Recreate the affected containers after changing environment variables.


### Worker recovery and deduplication

The HA managers run with leases and deduplication enabled.
A worker declared dead by the heartbeat monitor can have
its active job requeued by the leader.

Jobs have a maximum of three attempts. The lease duration
is 300 seconds to accommodate longer media-processing tasks.

Repeated fault experiments should use distinct input content
or appropriate new versions to avoid deduplication hits.


docker compose -f docker-compose.yml --profile ha up -d --build \
  publisher manager-1 manager-2 manager-3 manager-4 manager-5 \
  ha-worker-1 ha-worker-2 ha-worker-3