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
# IoTDB and Cassandra have no container here: they run from their projects' archives, on Linux, with the JDK of jdk.sh.
# They are started only by name: iotdb cassandra cassandra-defaults
set -euo pipefail
source "$(dirname "$0")/jdk.sh"
DIR=${BENCH_SERVERS_DIR:-$(cd "$(dirname "$0")/.." && pwd)/data/servers}
ALL=(timescaledb clickhouse questdb influxdb3 influxdb3-defaults postgres)

TIMESCALEDB=timescale/timescaledb:2.30.2-pg18
CLICKHOUSE=clickhouse/clickhouse-server:26.8.28.14
QUESTDB=questdb/questdb:10.0.1
POSTGRES=postgres:18.7
INFLUXDB=influxdb:3.12.1-core
IOTDB=2.0.12
IOTDB_SHA512=a6c5dd40a7220840f73176ef7fbcd2c4757be552a8604837f28a7e89ed3192d1d4bd2038d86904ed7edfb5a620b1b9863c6eed5619851486f5aac4c6bdfbe0d4
CASSANDRA=5.0.9
CASSANDRA_SHA512=beaf3df6342ef1a0ccc83fa80214f250b32c35cfbb1af591b00e3fd539eef0915bc3b89f0e7ae73f6d50cbb03f6075c4e4cf32d3c46ff9c33f745542fcc925df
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

# The processes of a server that has no container, from $DIR/<name>/pids. A number that another program got since is left
# out: a server's command has its directory in it.
pids() {
  local pid
  for pid in $(cat "$DIR/$1/pids" 2> /dev/null); do
    if ps -ww -o command= -p "$pid" 2> /dev/null | grep -qF "$DIR/$1/"; then echo "$pid"; fi
  done
}

# launch <name> <command...>: one process of such a server; its output goes to $DIR/<name>/log
launch() {
  local home=$DIR/$1
  shift
  nohup "$@" >> "$home/log" 2>&1 < /dev/null &
  echo $! >> "$home/pids"
}

stop() {
  local pid
  for pid in $(pids "$1"); do kill "$pid"; done
  for _ in $(seq 60); do [ -z "$(pids "$1")" ] && break; sleep 1; done
  for pid in $(pids "$1"); do kill -9 "$pid"; done
  rm -f "$DIR/$1/pids"
}

listens() { (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }

# IoTDB's two processes, with the settings it ships, its own ports plus 20000. Its data directory is a copy of its conf
# folder, links to its programs, and what it writes. IOTDB_MEMORY (such as 8G) is the DataNode's memory, for a machine
# that does more than this: by default it takes half of the machine's, and the ConfigNode up to 30%.
iotdb() {
  local home=$bench/.bin/iotdb-$IOTDB to=$DIR/iotdb
  if [ "$(pids iotdb | wc -l)" -eq 2 ]; then
    wait_for iotdb listens 26667
    echo "iotdb: running ($IOTDB)"
    return
  fi
  stop iotdb
  jdk
  fetch "https://archive.apache.org/dist/iotdb/$IOTDB/apache-iotdb-$IOTDB-all-bin.zip" sha512sum $IOTDB_SHA512 "$home"
  mkdir -p "$to" && rm -rf "$to/conf" && cp -r "$home/conf" "$to/conf" && : > "$to/log"
  sed -i -E 's/^(.*(_port|_config_node)=(127\.0\.0\.1:)?)([0-9]{4,5})$/echo "\1$((\4 + 20000))"/e' "$to/conf/iotdb-system.properties"
  # It writes beside what it runs, so its home is this folder.
  ln -sfn "$home/lib" "$to/lib" && ln -sfn "$home/sbin" "$to/sbin"
  (
    export IOTDB_HOME=$to CONFIGNODE_HOME=$to
    MEMORY_SIZE=${IOTDB_MEMORY:+1G} launch iotdb bash "$to/sbin/start-confignode.sh"
    wait_for iotdb grep -q "started and joined the cluster" "$to/log"
    MEMORY_SIZE=${IOTDB_MEMORY:-} launch iotdb bash "$to/sbin/start-datanode.sh"
  )
  wait_for iotdb listens 26667
  echo "iotdb: started ($IOTDB)"
}

# One Cassandra node: `cassandra` with cassandra_latest.yaml, which the project ships for evaluating the version, and
# `cassandra-defaults` with cassandra.yaml. Its own ports plus 20000, and one more for the defaults. Dropped tables
# leave no snapshots, which would fill the disk. CASSANDRA_HEAP (such as 4G): by default a quarter of the machine's
# memory, and 8 GB at most.
cassandra() {
  local name=$1 more=0 yaml=cassandra_latest.yaml home=$bench/.bin/cassandra-$CASSANDRA to=$DIR/$1
  [ "$name" = cassandra-defaults ] && more=1 yaml=cassandra.yaml
  if [ -n "$(pids "$name")" ]; then echo "$name: running ($CASSANDRA)"; return; fi
  jdk
  fetch "https://archive.apache.org/dist/cassandra/$CASSANDRA/apache-cassandra-$CASSANDRA-bin.tar.gz" sha512sum \
    $CASSANDRA_SHA512 "$home"
  mkdir -p "$to" && rm -rf "$to/conf" "$to/bin" "$to/pids" && cp -r "$home/conf" "$home/bin" "$to" && : > "$to/log"
  ln -sfn "$home/lib" "$to/lib"  # it writes beside its programs
  cp "$home/conf/$yaml" "$to/conf/cassandra.yaml"
  sed -i -E -e "s/^native_transport_port:.*/native_transport_port: $((29042 + more))/" \
    -e "s/^storage_port:.*/storage_port: $((27000 + 2 * more))/; s/127\.0\.0\.1:7000/127.0.0.1:$((27000 + 2 * more))/" \
    -e "s/^ssl_storage_port:.*/ssl_storage_port: $((27001 + 2 * more))/; s/^auto_snapshot:.*/auto_snapshot: false/" \
    "$to/conf/cassandra.yaml"
  sed -i "s/^JMX_PORT=.*/JMX_PORT=$((27199 + more))/" "$to/conf/cassandra-env.sh"
  (
    export CASSANDRA_CONF=$to/conf CASSANDRA_LOG_DIR=$to/logs
    [ -n "${CASSANDRA_HEAP:-}" ] && export MAX_HEAP_SIZE=$CASSANDRA_HEAP
    launch "$name" bash "$to/bin/cassandra" -f -R
  )
  wait_for "$name" grep -q "Startup complete" "$to/log"
  echo "$name: started ($CASSANDRA)"
}

# wait_for <name> <command...>: until the command succeeds. After SERVERS_WAIT seconds (120), it says which server didn't
# come up, and the end of its log. The command needs a time limit of its own.
wait_for() {
  local name=$1 end=$((SECONDS + ${SERVERS_WAIT:-120}))
  shift
  while ! "$@" > /dev/null 2>&1; do
    if [ $SECONDS -ge $end ]; then
      echo "$name didn't come up. The end of its log:" >&2
      if [ -e "$DIR/$name/pids" ]; then tail -n 20 "$DIR/$name/log" >&2; else docker logs --tail 20 "timelake-bench-$name" >&2; fi || true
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
    iotdb) iotdb ;;
    cassandra | cassandra-defaults) cassandra "$1" ;;
    *) echo "unknown server $1 (${ALL[*]} iotdb cassandra cassandra-defaults)" >&2; return 1 ;;
  esac
}

env_vars() {
  echo "export BENCH_TIMESCALEDB_DSN=postgresql://postgres:bench@localhost:25432/bench"
  echo "export BENCH_DUCKLAKE_POSTGRES_DSN=postgresql://postgres:bench@localhost:25433/bench"
  echo "export BENCH_CLICKHOUSE_URL=http://default:bench@localhost:28123"
  echo "export BENCH_QUESTDB_HTTP=localhost:29900 BENCH_QUESTDB_PG=localhost:28812"
  echo "export BENCH_INFLUXDB_URL=http://localhost:28181"
  echo "export BENCH_INFLUXDB_DEFAULTS_URL=http://localhost:28182"
  echo "export BENCH_IOTDB=localhost:26667"
  echo "export BENCH_CASSANDRA=localhost:29042 BENCH_CASSANDRA_DEFAULTS=localhost:29043"
}

cmd=${1:-}
shift || true
names=("$@")
[ ${#names[@]} -eq 0 ] && names=("${ALL[@]}")
case $cmd in
  up) for n in "${names[@]}"; do up "$n"; done ;;
  down)
    for n in "${names[@]}"; do
      case $n in
        iotdb | cassandra | cassandra-defaults) stop "$n" ;;
        *) docker rm -f "timelake-bench-$n" > /dev/null 2>&1 || true ;;
      esac
    done
    ;;
  env) env_vars ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
