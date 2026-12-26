#!/usr/bin/env bash
# The database servers timebench compares against (spec 44, spec 45), in Docker at pinned versions, so that changes
# in the history are ours; move a version deliberately. Used on a laptop and on the benchmark instance.
#   bench/infra/servers.sh up [name...]     start them (a running one with the same options is kept); default: all
#   bench/infra/servers.sh down [name...]   remove the containers (their data directories stay)
#   eval "$(bench/infra/servers.sh env)"    the variables timebench's adapters read
# Data lives in $BENCH_SERVERS_DIR (default bench/data/servers; /mnt/bench/servers on the instance). Ports are the
# servers' own plus 20000 (TimescaleDB 25432, ClickHouse 28123, ...), clear of servers already running on a laptop;
# QuestDB's HTTP port is 29900, as timebench's own S3 proxy uses 29000. All are below 32768: Linux gives outgoing
# connections the ports from there to 60999, and one of them could have a server's.
# They listen on this machine only: their passwords are no secret.
# Names: timescaledb clickhouse questdb influxdb3 influxdb3-defaults postgres (DuckLake's catalog)
set -euo pipefail
DIR=${BENCH_SERVERS_DIR:-$(cd "$(dirname "$0")/.." && pwd)/data/servers}
ALL=(timescaledb clickhouse questdb influxdb3 influxdb3-defaults postgres)

TIMESCALEDB=timescale/timescaledb:2.30.2-pg18
CLICKHOUSE=clickhouse/clickhouse-server:26.8.28.14
QUESTDB=questdb/questdb:10.0.1
POSTGRES=postgres:18.7
INFLUXDB=influxdb:3.12.1-core
INFLUXDB_FILE_LIMIT=100000  # InfluxDB 3 Core's default is 432 files, about 3 days in 10-minute files

# start <name> <image> [docker run options...] [-- command...]
start() {
  local name=$1 image=$2 c=timelake-bench-$1 opts=() cmd=()
  shift 2
  while [ $# -gt 0 ] && [ "$1" != -- ]; do opts+=("$1"); shift; done
  [ $# -gt 0 ] && shift && cmd=("$@")
  local options="$image ${opts[*]-} ${cmd[*]-}"
  if [ "$(docker inspect -f '{{index .Config.Labels "options"}} {{.State.Running}}' "$c" 2> /dev/null)" = "$options true" ]; then
    echo "$name: running ($image)"
    return
  fi
  docker rm -f "$c" > /dev/null 2>&1 || true
  # Images that run as their own user (InfluxDB) write here too. ClickHouse and QuestDB make it their own directory, so
  # that only root could change it later.
  [ -d "$DIR/$name" ] || { mkdir -p "$DIR/$name"; chmod 0777 "$DIR/$name"; }
  # ${a[@]+"${a[@]}"}: an empty array under set -u, which bash before 4.4 (macOS's 3.2) calls unbound
  docker run -d --name "$c" --label "options=$options" --restart unless-stopped ${opts[@]+"${opts[@]}"} "$image" ${cmd[@]+"${cmd[@]}"} > /dev/null
  echo "$name: started ($image)"
}

# wait_for <name> <command...>: until the command succeeds. After SERVERS_WAIT seconds (120), it says which server didn't
# come up, and the end of its log. The command needs a time limit of its own.
wait_for() {
  local name=$1 end=$((SECONDS + ${SERVERS_WAIT:-120}))
  shift
  while ! "$@" > /dev/null 2>&1; do
    if [ $SECONDS -ge $end ]; then
      echo "$name didn't come up. The end of its log:" >&2
      docker logs --tail 20 "timelake-bench-$name" >&2 || true
      return 1
    fi
    sleep 1
  done
}

up() {
  case $1 in
    timescaledb)
      start timescaledb $TIMESCALEDB -p 127.0.0.1:25432:5432 -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=bench \
        -v "$DIR/timescaledb:/var/lib/postgresql"
      # Over TCP: the server that initializes the database listens on the socket only, then restarts.
      wait_for timescaledb docker exec timelake-bench-timescaledb pg_isready -q -t 5 -h 127.0.0.1 -U postgres
      ;;
    clickhouse)
      start clickhouse $CLICKHOUSE -p 127.0.0.1:28123:8123 --ulimit nofile=262144:262144 -e CLICKHOUSE_PASSWORD=bench \
        -v "$DIR/clickhouse:/var/lib/clickhouse"
      wait_for clickhouse curl -sf -m 5 http://localhost:28123/ping
      ;;
    questdb)
      start questdb $QUESTDB -p 127.0.0.1:29900:9000 -p 127.0.0.1:28812:8812 -v "$DIR/questdb:/var/lib/questdb"
      # Not its first page: that redirects without saying that no body follows, and curl waits for one.
      wait_for questdb curl -sf -m 5 "http://localhost:29900/exec?query=select%201"
      ;;
    influxdb3 | influxdb3-defaults)
      local port=28181 limit=(--query-file-limit $INFLUXDB_FILE_LIMIT) more=()
      # For one run, e.g. INFLUXDB_OPTIONS="--wal-files-per-snapshot 100" where the default needs more memory than there is.
      read -ra more <<< "${INFLUXDB_OPTIONS:-}"
      limit+=(${more[@]+"${more[@]}"})
      [ "$1" = influxdb3-defaults ] && port=28182 limit=()
      start "$1" $INFLUXDB -p 127.0.0.1:$port:8181 -v "$DIR/$1:/var/lib/influxdb3" -- influxdb3 serve --node-id bench \
        --object-store file --data-dir /var/lib/influxdb3/data --without-auth ${limit[@]+"${limit[@]}"}
      wait_for "$1" curl -sf -m 5 http://localhost:$port/health
      ;;
    postgres)
      start postgres $POSTGRES -p 127.0.0.1:25433:5432 -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=bench \
        -v "$DIR/postgres:/var/lib/postgresql"
      wait_for postgres docker exec timelake-bench-postgres pg_isready -q -t 5 -h 127.0.0.1 -U postgres
      ;;
    *) echo "unknown server $1 (${ALL[*]})" >&2; return 1 ;;
  esac
}

env_vars() {
  echo "export BENCH_TIMESCALEDB_DSN=postgresql://postgres:bench@localhost:25432/bench"
  echo "export BENCH_DUCKLAKE_POSTGRES_DSN=postgresql://postgres:bench@localhost:25433/bench"
  echo "export BENCH_CLICKHOUSE_URL=http://default:bench@localhost:28123"
  echo "export BENCH_QUESTDB_HTTP=localhost:29900 BENCH_QUESTDB_PG=localhost:28812"
  echo "export BENCH_INFLUXDB_URL=http://localhost:28181"
  echo "export BENCH_INFLUXDB_DEFAULTS_URL=http://localhost:28182"
}

cmd=${1:-}
shift || true
names=("$@")
[ ${#names[@]} -eq 0 ] && names=("${ALL[@]}")
case $cmd in
  up) for n in "${names[@]}"; do up "$n"; done ;;
  down) for n in "${names[@]}"; do docker rm -f "timelake-bench-$n" > /dev/null 2>&1 || true; done ;;
  env) env_vars ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
