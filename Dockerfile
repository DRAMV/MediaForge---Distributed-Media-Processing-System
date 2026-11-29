# syntax=docker/dockerfile:1
# ---------------------------------------------------------------------------
# MediaForge — ONE shared image for every service (manager, worker, client,
# dashboard). docker-compose.yml (M2) picks what each container RUNS via its
# `command:` override; the image itself is identical everywhere.
#
# Build:   docker build -t mediaforge .
# ---------------------------------------------------------------------------

FROM python:3.12-slim

# PYTHONUNBUFFERED=1 is critical: without it Python buffers stdout inside
# containers and `docker compose logs` shows our H1..H9 story late (or never).
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# 1) system deps FIRST — cached until the base image / Dockerfile changes.
#    BuildKit cache mounts keep .deb packages and apt lists across rebuilds;
#    because the lists live in a mount they never bloat the final image, so
#    there is no need to `rm -rf /var/lib/apt/lists/*` here.
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg

# 2) PyTorch CPU build SECOND — before any COPY, so this expensive layer
#    survives requirements.txt edits. The default PyPI torch wheel on Linux
#    pulls ~5 GB of NVIDIA CUDA libs that macOS/Docker Desktop can never use;
#    the CPU index has linux/arm64 wheels (verify at
#    https://download.pytorch.org/whl/cpu/torch/) and pytest/whisper/moderation
#    only use CPU paths. Mounted pip cache keeps the download across rebuilds.
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install torch torchvision --index-url https://download.pytorch.org/whl/cpu

# 3) remaining python deps — cached until requirements.txt changes.
#    torch/torchvision above already satisfy the unpinned entries here, so pip
#    skips them and never pulls the CUDA variants from PyPI.
COPY requirements.txt .
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements.txt

# 4) application code LAST — the only layer that re-runs on code edits
COPY . .

# 5) build the gRPC stubs fresh from the committed farm.proto, so the image
#    always matches the contract (never trusts hand-committed stub files)
RUN python protos/gen_proto.py

# client saves results here; LOG_FILE=1 mirrors logs here
RUN mkdir -p results logs

# manager listens here (informational; compose -P / docker run -P uses it)
EXPOSE 50051

# default = manager. docker-compose overrides this per service, e.g.
#   worker:  command: python -m worker.worker
#   client:  command: python -m client.client --file assets/sample.mp4 --manager manager:50051
CMD ["python", "-m", "scheduler.node"]
