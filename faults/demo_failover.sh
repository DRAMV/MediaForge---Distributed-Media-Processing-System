#!/usr/bin/env bash
# faults/demo_failover.sh (M2)
# Kills the current leader and measures how long
# until a new leader appears.
#
# Usage: ./faults/demo_failover.sh
# Requires the five-manager HA stack.

cd "$(dirname "$0")/.."

MANAGERS="manager-1 manager-2 manager-3 manager-4 manager-5"

now() {
  python3 -c 'import time; print(time.time())'
}

leaders() {
  docker compose --profile ha logs --no-color $MANAGERS 2>/dev/null \
    | grep -c "became LEADER"
}

# Find the leader with the highest recorded term.
OLD=$(docker compose --profile ha logs --no-color $MANAGERS 2>/dev/null \
  | sed -n 's/.*\[\(manager-[0-9]*\)\] term=\([0-9]*\) became LEADER.*/\2 \1/p' \
  | sort -n | tail -1 | cut -d' ' -f2)

if [ -z "$OLD" ]; then
  echo "No leader found. Start the managers first."
  exit 1
fi

BEFORE=$(leaders)
START=$(now)

echo "Killing leader $OLD ..."

if ! docker compose --profile ha kill "$OLD"; then
  echo "Failed to kill leader $OLD"
  exit 1
fi

for i in $(seq 1 100); do
  sleep 0.2

  if [ "$(leaders)" -gt "$BEFORE" ]; then
    END=$(now)
    python3 -c "print('New leader elected %.2f s after the kill' % ($END - $START))"
    exit 0
  fi
done

echo "No new leader detected within the polling window"
exit 1