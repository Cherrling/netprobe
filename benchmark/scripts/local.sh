#!/usr/bin/env bash
# Local-only, disposable benchmark. Keep generated data off NFS.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d /tmp/netprobe-benchmark.XXXXXX)
name="netprobe-bench-$$"
image=${CH_IMAGE:-clickhouse/clickhouse-server:24.8-alpine}
cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cp "$root/go.mod" "$work/"
cp -r "$root/benchmark" "$work/"
export GOPATH="$work/gopath" GOCACHE="$work/cache" GOMODCACHE="$work/mod" GOTMPDIR="$work/tmp"
mkdir -p "$GOTMPDIR"
export CH_USER=bench CH_PASSWORD=local-benchmark-only
docker run -d --name "$name" --cpus 4 --memory 4g \
  --ulimit nofile=262144:262144 \
  --tmpfs /var/lib/clickhouse:rw,size=3g \
  --tmpfs /var/log/clickhouse-server:rw,size=128m \
  -e CLICKHOUSE_USER="$CH_USER" -e CLICKHOUSE_PASSWORD="$CH_PASSWORD" \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  -p 127.0.0.1::8123 "$image" >/dev/null
port=$(docker port "$name" 8123/tcp | sed 's/.*://')
ready=0
for ((i=0;i<60;i++)); do
  if curl --noproxy '*' -fsS -u "$CH_USER:$CH_PASSWORD" "http://127.0.0.1:$port/ping" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 1
done
if [[ $ready == 0 ]]; then docker logs "$name"; exit 1; fi
cd "$work"
go run -buildvcs=false ./benchmark/generator "$@" > windows.jsonl
python3 benchmark/scripts/compare.py windows.jsonl --url "http://127.0.0.1:$port/" --out "$work/results"
printf 'Retained input and results: %s\n' "$work"
