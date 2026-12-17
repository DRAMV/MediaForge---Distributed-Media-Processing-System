#!/usr/bin/env bash
# faults/kill_leader.sh  (M3, fixed)
# Stops the current leader manager so the others must elect a new one.
#
#   ./faults/kill_leader.sh              find the leader (highest term in the logs), kill it
#   ./faults/kill_leader.sh manager-2    kill this one
#
# Fixes over the old version: searches all 5 managers, picks the leader of the
# HIGHEST term (not just the last line of merged logs), refuses to "kill" a
# manager that is not running, and records the kill time for the metrics.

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
  # lines look like: [manager-2] term=3 became LEADER (3 votes)
  TARGET=$(docker compose --profile ha logs --no-color $MANAGERS 2>/dev/null \
    | sed -n 's/.*\[\(manager-[0-9]*\)\] term=\([0-9][0-9]*\) became LEADER.*/\2 \1/p' \
    | sort -n | tail -1 | awk '{print $2}')
fi

if [ -z "$TARGET" ]; then
  echo "Could not find a leader. Pass a name, e.g. ./faults/kill_leader.sh manager-1"
  exit 1
fi

if ! is_running "$TARGET"; then
  echo "$TARGET is not running - the highest-term leader may already be dead (election in progress?)."
  echo "Wait a few seconds and retry, or pass a name explicitly."
  exit 1
fi

T0=$(date +%s)
echo "Killing leader: $TARGET at $(date +%H:%M:%S) (epoch $T0)"
echo "$T0 KILL_LEADER $TARGET" >> "$EVENTS"
docker compose --profile ha kill "$TARGET"
echo "Watch the other managers: docker compose --profile ha logs -f"