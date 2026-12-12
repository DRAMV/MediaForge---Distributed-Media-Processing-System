#!/usr/bin/env bash
# faults/skew_clock.sh  (M1 - time & ordering)
# Makes one container's WALL clock read wrong by writing a tiny control
# file inside it: /tmp/farm_clock_offset. The farm's wall-clock reader
# (wall_now in common/clock.py) adds that number of seconds to every
# wall reading, so the node behaves exactly as if its clock had been
# shifted - and the SkewWatchdog reports the gap as a WARNING.
#
# Needs NO special docker permission (a plain `echo`, no SYS_TIME).
#
#   ./faults/skew_clock.sh                   manager-1: wall 45 s fast
#   ./faults/skew_clock.sh manager-2 30      manager-2: wall 30 s fast
#   ./faults/skew_clock.sh manager-2 -30     manager-2: wall 30 s slow
#   ./faults/skew_clock.sh manager-1 0       manager-1: back to correct
#
# The number is the TOTAL offset to set (not added to a previous one),
# so 0 always fully resets - safe to run twice in a row.
#
# What to watch a few seconds later:
#   docker compose logs -f manager-1 | grep "clock skew"
#     -> clock skew detected: wall drifted 45.00s vs monotonic ...
# Needs FARM_ENABLE_SKEW_WATCH=1 on that node (see
# docker-compose.override.yml or ask M2 to put it in x-ha-env).
#
# NOTE for Docker Desktop (Mac/Windows): with the OS-level method
# every container would share one clock - this method does not have
# that problem: the file lives inside ONE container, so only that
# node's wall watch goes wrong. Even more realistic demo.
#
# Alternative (OS-level, REAL clock move, needs 'cap_add: [SYS_TIME]'
# under the x-farm anchor in docker-compose.yml):
#   docker compose exec manager-1 date -s "+45 seconds"
#
# Undo before recording another demo run:
#   ./faults/skew_clock.sh manager-1 0

set -e

TARGET="${1:-manager-1}"
AMT="${2:-45}"

case "$AMT" in
  -[0-9]*|[0-9]*)
    ;;                # a plain number, optionally negative - good
  *)
    echo "Amount must be a number of seconds, e.g. 45, -30 or 0."
    exit 1
    ;;
esac

OFFSET_FILE="${FARM_CLOCK_CONTROL_FILE:-/tmp/farm_clock_offset}"

echo "Setting wall-clock offset of $TARGET to ${AMT}s at $(date +%H:%M:%S)"

if ! docker compose exec "$TARGET" sh -c "printf '%s\n' '$AMT' > '$OFFSET_FILE'"; then
  echo ""
  echo "  Could not write $OFFSET_FILE inside $TARGET."
  echo "  Is the container up?  docker compose ps"
  exit 1
fi

echo "Done. Watch:  docker compose logs -f $TARGET | grep 'clock skew'"
echo "Reset with:   ./faults/skew_clock.sh $TARGET 0"
