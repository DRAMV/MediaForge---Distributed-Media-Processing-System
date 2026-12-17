#!/usr/bin/env bash
# faults/partition_network.sh  (M3)
# Cuts the given managers off the compose network (default: the minority manager-4 manager-5).
# The other 3 managers + the workers stay connected, so they are the majority and keep working;
# the cut-off managers cannot reach anyone and must refuse writes. Undo with heal_network.sh.
#
#   ./faults/partition_network.sh                    isolate manager-4 and manager-5
#   ./faults/partition_network.sh manager-1 manager-2   isolate these instead
#
# Note: if you isolate the current LEADER, the majority side must elect a new one first -
# a good variant of demo fault 2.

set -e
cd "$(dirname "$0")/.."

TARGETS="${*:-manager-4 manager-5}"
STATE="results/.partition_state"
EVENTS="results/fault_events.log"
mkdir -p results

cid() { docker ps -q --filter "label=com.docker.compose.service=$1" --filter status=running | head -1; }
net_of() { docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$1" | awk '{print $1}'; }

: > "$STATE"
T0=$(date +%s)
for svc in $TARGETS; do
  C=$(cid "$svc")
  if [ -z "$C" ]; then echo "skip $svc: not running"; continue; fi
  NET=$(net_of "$C")
  if [ -z "$NET" ]; then echo "skip $svc: not on any network (already partitioned?)"; continue; fi
  docker network disconnect "$NET" "$C"
  echo "$svc $NET" >> "$STATE"
  echo "isolated $svc (network $NET)"
done

if [ ! -s "$STATE" ]; then echo "nothing was partitioned"; exit 1; fi
echo "$T0 PARTITION $(cut -d' ' -f1 "$STATE" | tr '\n' ',' | sed 's/,$//')" >> "$EVENTS"
echo "Partition active since $(date +%H:%M:%S) (epoch $T0). Heal with ./faults/heal_network.sh"