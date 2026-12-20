#!/usr/bin/env bash
# Runs a 3-node RaftKV cluster on localhost.
#
#   scripts/cluster.sh start            build if needed, start nodes 1-3
#   scripts/cluster.sh stop             stop all nodes
#   scripts/cluster.sh kill <id>        kill -9 one node
#   scripts/cluster.sh restart <id>     start one node again (from its data dir)
#   scripts/cluster.sh status           role/term/commit index of every node
#   scripts/cluster.sh wipe             stop and delete all data
#
# Extra node settings can be passed through RAFTKV_OPTS, e.g. RAFTKV_OPTS="--read.mode=readindex".
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/server/build/install/raftkv-server/bin/raftkv-server"
CLI="$ROOT/client/build/install/raftkv/bin/raftkv"
LOGS="$ROOT/data/logs"
IDS=(1 2 3)

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) WINDOWS=1 ;;
  *) WINDOWS=0 ;;
esac

build() {
  if [[ ! -x "$BIN" || ! -x "$CLI" ]]; then
    (cd "$ROOT" && ./gradlew -q :server:installDist :client:installDist)
  fi
}

# The server writes its own pid; the launcher script's pid is not the JVM on every platform.
pid_of() {
  local f="$ROOT/data/node-$1/server.pid"
  if [[ -f "$f" ]]; then tr -d '[:space:]' < "$f"; fi
}

alive() {
  local pid; pid="$(pid_of "$1")"
  [[ -z "$pid" ]] && return 1
  if [[ $WINDOWS == 1 ]]; then
    tasklist //FI "PID eq $pid" //NH 2>/dev/null | grep -q java
  else
    kill -0 "$pid" 2>/dev/null
  fi
}

start_node() {
  local id="$1"
  if alive "$id"; then
    echo "node $id already running (pid $(pid_of "$id"))"
    return
  fi
  mkdir -p "$LOGS"
  rm -f "$ROOT/data/node-$id/server.pid"
  (cd "$ROOT" && nohup "$BIN" --config "config/node-$id.properties" ${RAFTKV_OPTS:-} >> "$LOGS/node-$id.log" 2>&1 &)
}

report_started() {
  local id="$1"
  for _ in $(seq 100); do
    [[ -n "$(pid_of "$id")" ]] && break
    sleep 0.1
  done
  echo "node $id started (pid $(pid_of "$id"), log data/logs/node-$id.log)"
}

kill_node() {
  local id="$1" hard="$2"
  if ! alive "$id"; then
    echo "node $id is not running"
    return
  fi
  local pid; pid="$(pid_of "$id")"
  if [[ $WINDOWS == 1 ]]; then
    taskkill //F //PID "$pid" > /dev/null   # TerminateProcess: as abrupt as kill -9
  elif [[ $hard == 1 ]]; then
    kill -KILL "$pid"
  else
    kill -TERM "$pid"
  fi
  echo "node $id (pid $pid) $([[ $hard == 1 ]] && echo killed || echo stopped)"
}

case "${1:-}" in
  start)   build; for id in "${IDS[@]}"; do start_node "$id"; done; for id in "${IDS[@]}"; do report_started "$id"; done ;;
  stop)    for id in "${IDS[@]}"; do kill_node "$id" 0; done ;;
  kill)    kill_node "${2:?node id}" 1 ;;
  restart) build; start_node "${2:?node id}"; report_started "$2" ;;
  status)  build; "$CLI" status ;;
  wipe)    for id in "${IDS[@]}"; do kill_node "$id" 1; done; rm -rf "$ROOT/data" ;;
  *)       sed -n '2,12p' "$0"; exit 2 ;;
esac
