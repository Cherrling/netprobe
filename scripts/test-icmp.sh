#!/usr/bin/env bash
# Network-isolated ICMP validation; never changes host sysctls or network links.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d /tmp/netprobe-icmp.XXXXXX)
image=${ICMP_TEST_IMAGE:-docker.m.daocloud.io/library/ubuntu:22.04}
mkdir -p "$work/src"
cp "$root/go.mod" "$root/go.sum" "$work/src/"
cp -r "$root/internal" "$work/src/"
export GOPATH="$work/gopath" GOCACHE="$work/cache" GOMODCACHE="$work/mod" GOTMPDIR="$work/tmp"
mkdir -p "$GOTMPDIR"
cd "$work/src"
go version > "$work/environment.txt"
printf 'NETPROBE_RACE=%s\n' "${NETPROBE_RACE:-0}" >> "$work/environment.txt"
uname -a >> "$work/environment.txt"
docker image inspect "$image" --format '{{.Id}}' >> "$work/environment.txt"
if [[ ${NETPROBE_RACE:-0} == 1 ]]; then
  CGO_ENABLED=1 go test -race -c -o "$work/icmp.test" ./internal/probe/icmp
else
  CGO_ENABLED=0 go test -c -o "$work/icmp.test" ./internal/probe/icmp
fi
common=(--rm --network none --cap-drop ALL --mount "type=bind,src=$work/icmp.test,dst=/tests,readonly" --env NETPROBE_ICMP_REQUIRED=1)
run() {
  local label=$1
  shift
  docker run "${common[@]}" "$@" --entrypoint /tests "$image" -test.v | tee "$work/$label.txt"
}
run ping --user 65534:65534 --sysctl 'net.ipv4.ping_group_range=65534 65534'
run raw --cap-add NET_RAW --env NETPROBE_ICMP_MODE=raw
run ping-drop --user 65534:65534 --sysctl 'net.ipv4.ping_group_range=65534 65534' \
  --sysctl net.ipv4.icmp_echo_ignore_all=1 --env NETPROBE_ICMP_DROP=1
run raw-drop --cap-add NET_RAW --env NETPROBE_ICMP_MODE=raw \
  --sysctl net.ipv4.icmp_echo_ignore_all=1 --env NETPROBE_ICMP_DROP=1
for mode in ping raw; do
  docker run "${common[@]}" --cap-add NET_RAW --sysctl 'net.ipv4.ping_group_range=0 0' \
    --sysctl net.ipv4.icmp_echo_ignore_all=1 --sysctl net.ipv6.icmp.echo_ignore_all=1 \
    --env NETPROBE_ICMP_MODE="$mode" --env NETPROBE_ICMP_INJECT=1 \
    --entrypoint /tests "$image" -test.v -test.run TestInjectedDestinationUnreachable | tee "$work/$mode-errors.txt"
done
# Exercise the complete scheduler/DNS/backend/collector loop with both transports.
if [[ ${NETPROBE_RACE:-0} == 1 ]]; then
  CGO_ENABLED=1 go test -race -c -o "$work/engine.test" ./internal/engine
else
  CGO_ENABLED=0 go test -c -o "$work/engine.test" ./internal/engine
fi
docker run --rm --network none --cap-drop ALL --user 65534:65534 \
  --sysctl 'net.ipv4.ping_group_range=65534 65534' \
  --mount "type=bind,src=$work/engine.test,dst=/tests,readonly" \
  --env NETPROBE_ENGINE_ICMP=1 --entrypoint /tests "$image" -test.v | tee "$work/engine.txt"
printf 'Retained validation evidence: %s\n' "$work"
