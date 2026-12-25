#!/usr/bin/env bash
# Starting an S3 proxy (tools/s3proxy), for CI, remote.sh, and run_aws.sh: source it.
#   start_proxy <log> <admin port> <s3proxy> ...   starts it and waits until it serves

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
  if command -v ss > /dev/null; then ss -tanp '( sport >= :29000 and sport <= :29102 )' >&2 || true; fi
  return 1
}
