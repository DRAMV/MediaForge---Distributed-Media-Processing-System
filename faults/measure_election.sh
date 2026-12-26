#!/usr/bin/env bash
# Fault 1: measure leader election after failure.

set -uo pipefail
cd "$(dirname "$0")/.."

RUNS="${1:-1}"
MANAGERS="manager-1 manager-2 manager-3 manager-4 manager-5"
EVENTS="results/fault_events.log"

ELECTION_WAIT="${ELECTION_WAIT:-6}"
REJOIN_WAIT="${REJOIN_WAIT:-8}"

mkdir -p results

if ! [[ "$RUNS" =~ ^[1-9][0-9]*$ ]]; then
  echo "Number of runs must be a positive integer."
  exit 1
fi

current_leader() {
  docker compose --profile ha logs --no-color $MANAGERS \
    | sed -n 's/.*\[\(manager-[0-9]*\)\] term=\([0-9]*\) became LEADER.*/\2 \1/p' \
    | sort -n | tail -1 | cut -d' ' -f2
}

FAILED=0

for run in $(seq 1 "$RUNS"); do

  RUNNING=$(docker compose --profile ha ps --status running --services) || exit 1

  for manager in $MANAGERS; do
    if ! printf '%s\n' "$RUNNING" | grep -qx "$manager"; then
      echo "$manager is not running. Aborting experiment."
      exit 1
    fi
  done

  OLD=$(current_leader) || exit 1

  if [ -z "$OLD" ]; then
    echo "No leader found."
    exit 1
  fi

  echo "Run $run of $RUNS: killing $OLD"

  echo "$(date +%s) KILL_LEADER $OLD" >> "$EVENTS"

  if ! docker compose --profile ha kill "$OLD"; then
    echo "Could not stop $OLD"
    exit 1
  fi

  CONTAINER=$(docker compose --profile ha ps -aq "$OLD")

  if ! KILLED_AT=$(docker inspect -f '{{.State.FinishedAt}}' "$CONTAINER"); then
    docker compose --profile ha start "$OLD"
    exit 1
  fi

  sleep "$ELECTION_WAIT"

  if ! docker compose --profile ha logs --no-color --timestamps $MANAGERS \
    | python3 scripts/measure_faults.py election \
        --killed "$OLD" \
        --killed-at "$KILLED_AT" \
        --run-id "election-$run-$(date +%s)"; then

    echo "No valid measurement for run $run"
    FAILED=1

  fi

  if ! docker compose --profile ha start "$OLD"; then
    echo "Could not restart $OLD"
    exit 1
  fi

  sleep "$REJOIN_WAIT"

done

echo "Successful measurements are in metrics/results.csv"

exit "$FAILED"