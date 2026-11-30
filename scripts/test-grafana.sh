#!/usr/bin/env bash
set -euo pipefail
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
python3 "$repo/grafana/build.py" --check
work="$(mktemp -d /tmp/netprobe-grafana.XXXXXX)"
suffix="${work##*.}"
ch="netprobe-grafana-ch-$suffix"
grafana="netprobe-grafana-ui-$suffix"
network="netprobe-grafana-$suffix"
ch_created=0; gf_created=0; net_created=0
cleanup() {
  if [[ "$gf_created" == 1 ]]; then docker logs "$grafana" > "$work/grafana.log" 2>&1 || true; docker rm -f "$grafana" >/dev/null 2>&1 || true; fi
  if [[ "$ch_created" == 1 ]]; then docker logs "$ch" > "$work/clickhouse.log" 2>&1 || true; docker rm -f "$ch" >/dev/null 2>&1 || true; fi
  if [[ "$net_created" == 1 ]]; then docker network rm "$network" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT
mkdir -p "$work/plugins"
cp -R "$repo/grafana" "$work/"
# A caller may cache this public signed distribution outside the repository.
plugin="${NETPROBE_PLUGIN_ZIP:-$work/plugin.zip}"
if [[ ! -f "$plugin" ]]; then curl -fsSL --max-time 120 https://grafana.com/api/plugins/grafana-clickhouse-datasource/versions/4.24.0/download -o "$plugin"; fi
printf 'c88e69806146fa104c463ab8d4a5de371be93b7b2ad30fe0442d9028b89ae8cb  %s\n' "$plugin" | sha256sum -c -
sha256sum "$plugin" > "$work/plugin-sha256.txt"
python3 - "$plugin" "$work/plugins" <<'PY'
import sys, zipfile, pathlib
with zipfile.ZipFile(sys.argv[1]) as archive:
    archive.extractall(sys.argv[2])
for path in pathlib.Path(sys.argv[2]).rglob('gpx_*'):
    if path.is_file(): path.chmod(0o755)
PY
chmod -R a+rX "$work"
docker network create "$network" >/dev/null
net_created=1
docker run -d --name "$ch" --network "$network" --network-alias clickhouse --cpus 4 --memory 4g \
 --tmpfs /var/lib/clickhouse:rw,size=1g --tmpfs /var/log/clickhouse-server:rw,size=64m \
 -e CLICKHOUSE_USER=test -e CLICKHOUSE_PASSWORD=local-test-only -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
 docker.m.daocloud.io/clickhouse/clickhouse-server@sha256:cd0a3a1ada19ccf1b85d9d56d823dee5b7086583bb6a5801489caef8f4a47893 >/dev/null
ch_created=1
for ((i=0;i<60;i++)); do
 if docker exec "$ch" clickhouse-client --user test --password local-test-only -q 'SELECT 1' >/dev/null 2>&1; then break; fi
 sleep 1
done
sed 's/{{database}}/netprobe/g' "$repo/internal/storage/clickhouse/schema.sql" > "$work/schema.sql"
docker exec "$ch" clickhouse-client --user test --password local-test-only -q 'CREATE DATABASE netprobe'
docker exec -i "$ch" clickhouse-client --user test --password local-test-only --multiquery < "$work/schema.sql"
docker exec "$ch" clickhouse-client --user test --password local-test-only --multiquery -q "CREATE USER grafana IDENTIFIED BY 'local-grafana-only' SETTINGS readonly=2; GRANT SELECT ON netprobe.* TO grafana"
python3 "$repo/grafana/verify.py" seed > "$work/fixture.jsonl"
docker exec -i "$ch" clickhouse-client --user test --password local-test-only -q 'INSERT INTO netprobe.events_v1 FORMAT JSONEachRow' < "$work/fixture.jsonl"
docker run -d --name "$grafana" --network "$network" --cpus 2 --memory 1g \
 -p 127.0.0.1::3000 \
 -e GF_SECURITY_ADMIN_USER=admin -e GF_SECURITY_ADMIN_PASSWORD=local-admin-only \
 -e GF_PLUGINS_PREINSTALL_DISABLED=true -e GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false -e GF_AUTH_ANONYMOUS_ENABLED=false -e GF_ANALYTICS_REPORTING_ENABLED=false -e GF_ANALYTICS_CHECK_FOR_UPDATES=false \
 -e CLICKHOUSE_HOST=clickhouse -e CLICKHOUSE_GRAFANA_USER=grafana -e CLICKHOUSE_GRAFANA_PASSWORD=local-grafana-only \
 --mount "type=bind,src=$work/plugins,dst=/var/lib/grafana/plugins,readonly" \
 --mount "type=bind,src=$work/grafana/provisioning,dst=/etc/grafana/provisioning,readonly" \
 --mount "type=bind,src=$work/grafana/dashboards,dst=/var/lib/grafana/dashboards/netprobe,readonly" \
 grafana/grafana@sha256:5dad0df181cb644a14e13617b913b261a54f7d4fd4510721dba420929f35bea2 >/dev/null
gf_created=1
url="http://127.0.0.1:$(docker port "$grafana" 3000/tcp | sed 's/.*://')"
for ((i=0;i<60;i++)); do
 if curl --noproxy '*' --max-time 2 -fsS "$url/api/health" >/dev/null 2>&1; then break; fi
 sleep 1
done
printf '%s\n' "$url" > "$work/url.txt"
docker inspect --format '{{.Image}}' "$grafana" >> "$work/environment.txt"
docker exec "$ch" clickhouse-client --user test --password local-test-only -q 'SELECT version()' >> "$work/environment.txt"
python3 "$repo/grafana/verify.py" "$url" "$work" | tee "$work/queries.txt"
if [[ -n "${NETPROBE_PLAYWRIGHT:-}" ]]; then
 NETPROBE_GRAFANA_URL="$url" NETPROBE_GRAFANA_WORK="$work" node "$repo/grafana/browser-check.mjs"
fi
printf 'Retained Grafana evidence: %s\n' "$work"
