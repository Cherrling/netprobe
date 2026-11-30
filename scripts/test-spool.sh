#!/usr/bin/env bash
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d /tmp/netprobe-spool.XXXXXX)"
image="${NETPROBE_TEST_IMAGE:-docker.m.daocloud.io/library/ubuntu:22.04}"
mkdir -p "$work/internal" "$work/tmp"
cp "$repo/go.mod" "$repo/go.sum" "$work/"
cp -R "$repo/internal/spool" "$work/internal/"
export GOPATH=/tmp/netprobe-gopath GOCACHE=/tmp/netprobe-cache
export GOMODCACHE=/tmp/netprobe-mod GOTMPDIR="$work/tmp"
cd "$work"
go version > environment.txt
uname -a >> environment.txt
docker image inspect --format '{{.Id}}' "$image" >> environment.txt
go test -race -c -o spool.test ./internal/spool
chmod 755 "$work"
docker run --rm --network none --cap-drop ALL --user 65534:65534 \
  --tmpfs /disk:rw,nosuid,nodev,noexec,size=1m,mode=1777 \
  --env NETPROBE_SPOOL_ENOSPC_DIR=/disk \
  --mount "type=bind,src=$work/spool.test,dst=/spool.test,readonly" \
  "$image" /spool.test -test.v 2>&1 | tee spool.txt
printf 'Retained validation evidence: %s\n' "$work"
