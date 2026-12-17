#!/usr/bin/env bash
# faults/heal_network.sh  (M3)
# Reconnects whatever partition_network.sh cut off, restoring each container's service-name
# DNS alias (without --alias, peers could no longer resolve e.g. "manager-4").
#
#   ./faults/heal_network.sh
#   ./faults/heal_network.sh manager-4 manager-5     (explicit, if the state file is gone)

set -e
cd "$(dirname "$0")/.."

STATE="results/.partition_state"
EVENTS="results/fault_events.log"
mkdir -p results

cid() { docker ps -q --filter "label=com.docker.compose.service=$1" --filter status=running | head -1; }

PAIRS=""
if [ $# -gt 0 ]; then
  NET=$(docker network ls --format '{{.Name}}' --filter "label=com.docker.compose.network=default" | head -1)
  [ -z "$NET" ] && { echo "Cannot work out the compose network; use the state file route."; exit 1; }
  for svc in "$@"; do PAIRS="$PAIRS$svc $NET"$'\n'; done
elif [ -s "$STATE" ]; then
  PAIRS=$(cat "$STATE")
else
  echo "No partition recorded and no names given - nothing to heal."
  exit 1
fi

T0=$(date +%s)
HEALED=""
while read -r svc NET; do
  [ -z "$svc" ] && continue
  C=$(cid "$svc")
  if [ -z "$C" ]; then echo "skip $svc: not running"; continue; fi
  docker network connect --alias "$svc" "$NET" "$C"
  HEALED="$HEALED,$svc"
  echo "reconnected $svc to $NET"
done <<< "$PAIRS"

rm -f "$STATE"
echo "$T0 HEAL ${HEALED#,}" >> "$EVENTS"
echo "Healed at $(date +%H:%M:%S) (epoch $T0). Watch catch-up: docker compose --profile ha logs -f"