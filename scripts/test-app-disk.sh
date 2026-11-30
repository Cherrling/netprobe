#!/usr/bin/env bash
# Full CLI disk failures in a bounded, unprivileged, network-isolated container.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d /tmp/netprobe-app-disk.XXXXXX)"
image="${NETPROBE_TEST_IMAGE:-docker.m.daocloud.io/library/ubuntu:22.04}"
mkdir -p "$work/tmp"
cp "$repo/go.mod" "$repo/go.sum" "$work/"
cp -R "$repo/internal" "$repo/cmd" "$work/"
export GOPATH=/tmp/netprobe-gopath GOCACHE=/tmp/netprobe-cache
export GOMODCACHE=/tmp/netprobe-mod GOTMPDIR="$work/tmp"
cd "$work"
go version > environment.txt
uname -a >> environment.txt
docker image inspect --format '{{.Id}}' "$image" >> environment.txt
CGO_ENABLED=0 go build -buildvcs=false -o netprobe ./cmd/netprobe
go test -race -c -o app.test ./internal/app
chmod 755 "$work"
docker run --rm --network none --cap-drop ALL --user 65534:65534 \
  --tmpfs /disk:rw,nosuid,nodev,noexec,size=1m,mode=1777 \
  --env NETPROBE_APP_DISK_DIR=/disk --env NETPROBE_BIN=/netprobe \
  --mount "type=bind,src=$work/app.test,dst=/app.test,readonly" \
  --mount "type=bind,src=$work/netprobe,dst=/netprobe,readonly" \
  "$image" /app.test -test.v -test.run '^TestCLIDiskFailureAndCorruption$' 2>&1 | tee disk.txt
printf 'Retained validation evidence: %s\n' "$work"
