#!/usr/bin/env bash
# The benchmark's own ports, for CI, remote.sh, and run_aws.sh: source it.
#   reserve_ports                                  keep Linux from giving them to outgoing connections
#   start_proxy <log> <admin port> <s3proxy> ...   start a proxy (tools/s3proxy) and wait until it serves

# servers.sh's ports and those of the S3 proxies. All are in the range Linux takes the local port of an outgoing
# connection from (32768 to 60999), so any connection could hold one when its server starts.
BENCH_PORTS=55432,58123,58181-58182,58812,59000-59001,59100-59102,59900

# Call it before anything connects: a connection that has one of the ports keeps it. Lasts until the next restart.
reserve_ports() {
  local settings=/proc/sys/net/ipv4 reserved
  [ -e "$settings/ip_local_reserved_ports" ] || return 0 # not Linux
  reserved=$(cat "$settings/ip_local_reserved_ports")
  sudo sysctl -q -w "net.ipv4.ip_local_reserved_ports=${reserved:+$reserved,}$BENCH_PORTS" || return
  echo "local ports of outgoing connections: $(tr '\t' '-' < "$settings/ip_local_port_range")," \
    "except $(cat "$settings/ip_local_reserved_ports")"
}

# The proxy's admin port answers once it has its other ports. If the proxy ends before, or doesn't answer within
# PROXY_TRIES * 0.2 s, this shows what it logged and who holds the ports, and fails.
start_proxy() {
  local log=$1 admin=$2 pid
  shift 2
  if curl -sf -m 2 "localhost:$admin/stats" > /dev/null; then
    echo "a proxy runs already: admin port $admin answers" >&2
    return 1
  fi
  nohup "$@" -admin ":$admin" >> "$log" 2>&1 &
  pid=$!
  for _ in $(seq "${PROXY_TRIES:-150}"); do
    curl -sf -m 2 "localhost:$admin/stats" > /dev/null && return
    kill -0 "$pid" 2> /dev/null || break
    sleep 0.2
  done
  kill "$pid" 2> /dev/null || true
  echo "the S3 proxy with admin port $admin didn't start. The end of $log:" >&2
  tail -n 5 "$log" >&2
  if command -v ss > /dev/null; then ss -tanp '( sport >= :59000 and sport <= :59102 )' >&2 || true; fi
  return 1
}
