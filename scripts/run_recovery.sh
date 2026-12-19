#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
  echo "usage: $0 sync|async HEARTBEAT_TIMEOUT (for example 1s or 2s)" >&2
  exit 2
fi
mode=$1
timeout=$2
case "$mode" in
  sync) replication=true ;;
  async) replication=false ;;
  *) echo "mode must be sync or async" >&2; exit 2 ;;
esac
case "$timeout" in
  *[!0-9a-zA-Z.]*|'') echo "invalid timeout" >&2; exit 2 ;;
esac

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
compose="$root/deploy/docker-compose.yml"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
name="recovery-${mode}-${timeout}-${stamp}-$$"
dir="$root/results/$name"
mkdir -p "$dir"
project="shardpilot-recovery-$$"

export POLICY=static REPLICAS=1 SYNC_REPLICATION=$replication HEARTBEAT_TIMEOUT=$timeout
export REPLICATION_DELAY=${REPLICATION_DELAY:-40ms}
export COORDINATOR_PORT=${COORDINATOR_PORT:-18000}

cleanup() {
  docker compose -p "$project" -f "$compose" down >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

docker compose -p "$project" -f "$compose" up -d --build coordinator node1 node2 node3
experiment=$(docker compose -p "$project" -f "$compose" run -d --no-deps recoveryexp \
  -target=n2 -out="/results/$name" -rate="${WRITE_RATE:-80}" \
  -mode="$mode" -heartbeat-timeout="$timeout" -replication-delay="$REPLICATION_DELAY")

echo "Waiting for a seeded backup in $name"
elapsed=0
while [ ! -f "$dir/ready.txt" ]; do
  if [ "$elapsed" -ge 120 ]; then
    docker logs "$experiment" >&2 || true
    echo "experiment did not become ready" >&2
    exit 1
  fi
  sleep 1
  elapsed=$((elapsed + 1))
done

sleep "${PRECRASH_SECONDS:-3}"
victim=$(docker compose -p "$project" -f "$compose" ps -q node2)
docker compose -p "$project" -f "$compose" kill node2
docker inspect -f '{{.State.FinishedAt}}' "$victim" > "$dir/crash.tmp"
mv "$dir/crash.tmp" "$dir/crash.txt"

exit_code=$(docker wait "$experiment")
docker logs "$experiment"
if [ "$exit_code" -ne 0 ]; then
  exit "$exit_code"
fi
echo "Results: $dir"
