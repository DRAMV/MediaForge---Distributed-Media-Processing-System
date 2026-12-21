#!/usr/bin/env bash
# Fault 4: measure follower catch-up after restart.

set -uo pipefail
cd "$(dirname "$0")/.."

TARGET="${1:-}"
EVENTS="results/fault_events.log"
WAIT_TRIES="${WAIT_TRIES:-30}"

if ! [[ "$TARGET" =~ ^manager-[1-5]$ ]]; then
  echo "Usage: ./faults/restart_node.sh manager-1"
  exit 1
fi

mkdir -p results

RUNNING=$(docker compose --profile ha ps --status running --services) || exit 1

if printf '%s\n' "$RUNNING" | grep -qx "$TARGET"; then
  echo "$TARGET is already running."
  exit 1
fi

echo "$(date +%s) RESTART_NODE $TARGET" >> "$EVENTS"

echo "Restarting $TARGET ..."

if ! docker compose --profile ha start "$TARGET"; then
  echo "Could not start $TARGET"
  exit 1
fi

CONTAINER=$(docker compose --profile ha ps -aq "$TARGET")

STARTED_AT=$(docker inspect -f '{{.State.StartedAt}}' "$CONTAINER") || exit 1

RUN_ID="restart-$TARGET-$(date +%s)"

for attempt in $(seq 1 "$WAIT_TRIES"); do

  sleep 2

  if docker compose --profile ha logs \
    --no-color \
    --timestamps \
    --since "$STARTED_AT" \
    "$TARGET" \
    | python3 scripts/measure_faults.py catchup \
        --run-id "$RUN_ID" 2>/dev/null; then

    echo "$(date +%s) CATCHUP_DONE $TARGET" >> "$EVENTS"

    exit 0

  fi

done

echo "Catch-up not detected within $((WAIT_TRIES * 2)) seconds."

echo "Make sure new entries were committed while the manager was stopped."

exit 1