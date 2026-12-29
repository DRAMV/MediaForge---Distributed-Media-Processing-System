# faults/kill_worker.sh  (M3)
# Hard-kills one worker container while it is busy, to demo reassignment.
#
#   ./faults/kill_worker.sh                 kill the worker that most recently got a job
#   ./faults/kill_worker.sh ha-worker-2     kill this one
#
# Writes "<epoch> KILL_WORKER <name>" to results/fault_events.log, then prints the command that
# measures detection and reassignment time from the logs.

set -e
cd "$(dirname "$0")/.."

MANAGERS="manager-1 manager-2 manager-3 manager-4 manager-5"
EVENTS="results/fault_events.log"
mkdir -p results

is_running() {
  [ -n "$(docker ps -q --filter "label=com.docker.compose.service=$1" --filter status=running)" ]
}

TARGET="$1"

if [ -z "$TARGET" ]; then
  # manager lines look like: [manager-1] [H5] worker=ha-worker-2 got job=J-ab12 task=transcode ...
  TARGET=$(docker compose --profile ha logs --no-color $MANAGERS 2>/dev/null \
    | sed -n 's/.*\[H5\] worker=\([A-Za-z0-9_.-]*\) got job=.*/\1/p' | tail -1)
fi

if [ -z "$TARGET" ]; then
  echo "Could not tell which worker is busy. Submit a job first, or pass a name:"
  echo "  ./faults/kill_worker.sh ha-worker-1"
  exit 1
fi

if ! is_running "$TARGET"; then
  echo "$TARGET is not running. Start it (docker compose --profile ha start $TARGET) or pass another name."
  exit 1
fi

T0=$(date +%s)
echo "Killing worker: $TARGET at $(date +%H:%M:%S) (epoch $T0)"
echo "$T0 KILL_WORKER $TARGET" >> "$EVENTS"
docker compose --profile ha kill "$TARGET"

CONTAINER=$(docker compose --profile ha ps -aq "$TARGET")
KILLED_AT=$(docker inspect -f '{{.State.FinishedAt}}' "$CONTAINER")
echo "Container stopped at $KILLED_AT"
echo
echo "After the job finishes (about lease time + a few seconds), measure it with:"
echo "  docker compose --profile ha logs --no-color --timestamps $MANAGERS \\"
echo "    | python3 -m scripts.measure_worker_failure --killed $TARGET --killed-at $KILLED_AT"
