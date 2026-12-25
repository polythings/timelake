#!/usr/bin/env bash
# The weekly regression run (spec 44) on the weekly stack's instance. Run by .github/workflows/bench-weekly.yml,
# or by hand (with STACK=timelake-bench-weekly):
#   bench/infra/weekly.sh start [commit] [profile]   start the instance and the run of profiles/weekly.toml (or
#                                          another profile) at a commit (default HEAD, which must be pushed); the
#                                          instance stops itself when done
#   bench/infra/weekly.sh collect          copy finished run files from the bucket into bench/results/runs, and warn
#                                          about the files of runs that broke off
#   bench/infra/weekly.sh missed           fail if the last run failed or broke off, or if yesterday's start never
#                                          came (needs gh and GH_REPO)
# One-time setup of the stack: bench/infra/README.md, "Weekly runs".
set -Eeuo pipefail  # -E: functions inherit the ERR trap
cd "$(dirname "$0")"
source env.sh

# online <instance>: waits until SSM can reach the instance, for 10 minutes at most
online() {
  for _ in $(seq 60); do
    [ "$(aws ssm describe-instance-information --filters Key=InstanceIds,Values="$1" \
      --query 'InstanceInformationList[0].PingStatus' --output text)" = Online ] && return
    sleep 10
  done
  echo "$1 isn't online in SSM after 10 minutes" >&2
  return 1
}

# start_instance <instance>: AWS may have no free machine of the type for hours, so ask again every START_RETRY_S
# seconds, START_TRIES times. Any other error fails at once.
start_instance() {
  local tries=${START_TRIES:-20} wait=${START_RETRY_S:-900} try error
  for try in $(seq "$tries"); do
    if error=$(aws ec2 start-instances --instance-ids "$1" 2>&1 > /dev/null); then return 0; fi
    echo "$error" >&2
    [[ $error == *InsufficientInstanceCapacity* ]] || return 1
    [ "$try" = "$tries" ] && break
    echo "no capacity for $1 (try $try of $tries); next try in $wait s"
    sleep "$wait"
  done
  echo "no capacity for $1 after $tries tries" >&2
  return 1
}

start() {
  local ref=${1:-$(git rev-parse HEAD)} profile=${2:-weekly} id
  id=$(output InstanceId)
  # If anything below fails, the run never started: stop the instance again.
  trap 'aws ec2 stop-instances --instance-ids "$id" > /dev/null; echo "start failed; stopping $id"' ERR
  start_instance "$id"
  aws ec2 wait instance-running --instance-ids "$id"
  online "$id"
  echo "$id is up; running $ref"
  # Stopping wiped the NVMe SSD: mount it again. Then check out the commit (remote.sh runs from it); earlier runs' files
  # are in the bucket already, and may be in the repository by now.
  ./ssm.sh "sudo bench/infra/mount.sh > /dev/null 2>&1 && git clean -fdq bench/results/runs && git fetch -q origin \
    && git checkout -q $ref && git log -1 --oneline"
  if [ "$profile" = weekly ]; then
    ./ssm.sh --bg 'bench/infra/remote.sh weekly'
  else
    ./ssm.sh --bg "bench/infra/remote.sh profile $profile"
  fi
  trap - ERR
}

# unfinished <file>: warns about a run file without an end record once it hasn't changed for a day (sync keeps the
# bucket's time).
unfinished() {
  local last
  [ -n "$(find "$1" -mmin +1440)" ] || return 0
  last=$(tail -n 1 "$1")
  last=${last:0:300}
  echo "::warning title=A run broke off::$(basename "$1") has no end record, and hasn't changed for a day." \
    "Its last record: ${last//\%/%25}"
}

# Run files reach the bucket after each run; only complete ones (with an end record) that aren't in the repository yet
# are copied. A published run file is never replaced: later fixes to it (such as backfilled costs) stay.
collect() {
  local tmp
  tmp=$(mktemp -d)
  aws s3 sync "s3://$(output DataBucket)/_out/runs" "$tmp" --only-show-errors
  for f in "$tmp"/*.jsonl; do
    [ -e "$f" ] || continue
    [ -e "../results/runs/$(basename "$f")" ] && continue
    grep -q '"kind": "end"' "$f" || { unfinished "$f"; continue; }
    cp "$f" ../results/runs/ && echo "new: $(basename "$f")"
  done
  rm -rf "$tmp"
}

# ended <workflow run> <time>: how the benchmark ended that this workflow run started at this time (UTC, as
# 2026-12-24T13:00:21Z). remote.sh leaves the mark <stage>.done or <stage>.failed with the logs in the bucket, and the
# marks of earlier runs stay there.
ended() {
  local marks state
  marks=$(aws s3api list-objects-v2 --bucket "$(output DataBucket)" --prefix _out/logs/ \
    --query 'Contents[].[LastModified, Key]' --output text \
    | awk -v since="${2%Z}" 'substr($1, 1, 19) >= since && $2 ~ /\.(done|failed)$/ { print $2 }')
  case $marks in
    *.failed*)
      echo "::error::The run that $1 started failed. For its logs: STACK=$STACK bench/infra/fetch.sh"
      return 1
      ;;
    *.done*) echo "the run that $1 started is done"; return ;;
  esac
  state=$(aws ec2 describe-instances --instance-ids "$(output InstanceId)" \
    --query 'Reservations[0].Instances[0].State.Name' --output text)
  case $state in
    pending | running) echo "the run that $1 started isn't done yet" ;;
    *)
      echo "::error::The run that $1 started broke off: its instance is $state, and it left no mark that it's done."
      return 1
      ;;
  esac
}

# Looks at the newest start since yesterday. One that failed is as good as none.
missed() {
  local yesterday run start
  yesterday=$(date -u -d yesterday +%F 2> /dev/null || date -u -v-1d +%F)  # GNU's, or macOS'
  for run in $(gh run list --workflow bench-weekly.yml --created ">=$yesterday" --limit 100 --json databaseId \
    --jq '.[].databaseId'); do
    start=$(gh run view "$run" --json jobs \
      --jq '.jobs[] | select(.name == "Start the run") | "\(.conclusion) \(.startedAt)"')
    case $start in
      "success "*) ended "$run" "${start#* }"; return ;;
      " "*) echo "$run is still starting a run"; return ;;
    esac
  done
  case "$(date -u +%u)" in
    2 | 5)
      echo "::error::No run has started since $yesterday, when one was due: GitHub skipped the start, or it failed." \
        "Start it by hand: Actions, Weekly benchmark, Run workflow."
      return 1
      ;;
    *) echo "no start was due yesterday" ;;
  esac
}

case ${1:-} in
  start) start "${2:-}" "${3:-}" ;;
  collect) collect ;;
  missed) missed ;;
  *) sed -n '2,11p' "$0"; exit 2 ;;
esac
