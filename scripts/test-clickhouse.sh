#!/usr/bin/env bash
# Disposable native-protocol and TLS integration; generated state stays off NFS.
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d /tmp/netprobe-native.XXXXXX)"
name="netprobe-native-${work##*.}"
created=0
image="${CH_IMAGE:-docker.m.daocloud.io/clickhouse/clickhouse-server@sha256:cd0a3a1ada19ccf1b85d9d56d823dee5b7086583bb6a5801489caef8f4a47893}"
cleanup() {
  if [[ "$created" == 1 ]]; then
    docker logs "$name" > "$work/server.log" 2>&1 || true
    docker rm -f "$name" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
mkdir -p "$work/internal" "$work/certs" "$work/tmp" "$work/data"
chmod 755 "$work" "$work/certs"
cp "$repo/go.mod" "$repo/go.sum" "$repo/config.example.yaml" "$work/"
cp -R "$repo/internal/." "$work/internal/"
cp -R "$repo/cmd" "$repo/grafana" "$work/"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=netprobe-test-ca \
  -keyout "$work/certs/ca.key" -out "$work/certs/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost \
  -keyout "$work/certs/server.key" -out "$work/certs/server.csr" >/dev/null 2>&1
cat > "$work/certs/extensions" <<'EXT'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
basicConstraints=CA:FALSE
EXT
openssl x509 -req -in "$work/certs/server.csr" -CA "$work/certs/ca.pem" \
  -CAkey "$work/certs/ca.key" -CAcreateserial -days 2 -extfile "$work/certs/extensions" \
  -out "$work/certs/server.pem" >/dev/null 2>&1
# Throwaway test key; readable by the container's unprivileged ClickHouse user.
chmod 644 "$work/certs/server.key" "$work/certs/server.pem" "$work/certs/ca.pem"
cat > "$work/tls.xml" <<'XML'
<clickhouse>
  <tcp_port_secure>9440</tcp_port_secure>
  <openSSL><server>
    <certificateFile>/certs/server.pem</certificateFile>
    <privateKeyFile>/certs/server.key</privateKeyFile>
    <verificationMode>none</verificationMode>
    <disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols>
  </server></openSSL>
</clickhouse>
XML
# Docker's randomly published port can change after stop/start. Choose explicit
# loopback ports so the running probe keeps the same endpoint across the fault.
# If another process claims a port before Docker binds it, startup fails visibly.
read -r native_port tls_port http_port < <(python3 - <<'PORTS'
import socket
sockets = [socket.socket() for _ in range(3)]
for sock in sockets:
    sock.bind(("127.0.0.1", 0))
print(*(sock.getsockname()[1] for sock in sockets))
for sock in sockets:
    sock.close()
PORTS
)
docker run -d --name "$name" --cpus 4 --memory 4g --ulimit nofile=262144:262144 \
  --mount "type=bind,src=$work/data,dst=/var/lib/clickhouse" \
  --tmpfs /var/log/clickhouse-server:rw,size=128m \
  --mount "type=bind,src=$work/certs,dst=/certs,readonly" \
  --mount "type=bind,src=$work/tls.xml,dst=/etc/clickhouse-server/config.d/tls.xml,readonly" \
  -e CLICKHOUSE_USER=test -e CLICKHOUSE_PASSWORD=local-test-only \
  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  -p "127.0.0.1:$native_port:9000" -p "127.0.0.1:$tls_port:9440" -p "127.0.0.1:$http_port:8123" "$image" >/dev/null
created=1
port="$(docker port "$name" 8123/tcp | sed 's/.*://')"
ready=0
for ((i=0;i<60;i++)); do
  if curl --noproxy '*' -fsS -u test:local-test-only "http://127.0.0.1:$port/ping" >/dev/null 2>&1; then
    ready=1; break
  fi
  sleep 1
done
if [[ "$ready" != 1 ]]; then docker logs "$name"; exit 1; fi
export NETPROBE_CH_ADDR="127.0.0.1:$(docker port "$name" 9000/tcp | sed 's/.*://')"
export NETPROBE_CH_TLS_ADDR="127.0.0.1:$(docker port "$name" 9440/tcp | sed 's/.*://')"
export NETPROBE_CH_CA="$work/certs/ca.pem"
export GOPATH=/tmp/netprobe-gopath GOCACHE=/tmp/netprobe-cache GOMODCACHE=/tmp/netprobe-mod GOTMPDIR="$work/tmp"
cd "$work"
go version > environment.txt
uname -a >> environment.txt
docker image inspect --format '{{.Id}}' "$image" >> environment.txt
go build -buildvcs=false -o "$work/netprobe" ./cmd/netprobe
export NETPROBE_BIN="$work/netprobe"
go test -race -v -count=1 ./internal/storage/... ./internal/app ./grafana/queries 2>&1 | tee native.txt
# Restart only after all other database tests have joined.
NETPROBE_CH_CONTAINER="$name" go test -race -v -count=1 -run '^TestProcessCrashAndDatabaseRestart$' ./internal/app 2>&1 | tee restart.txt
printf 'Retained validation evidence: %s\n' "$work"
