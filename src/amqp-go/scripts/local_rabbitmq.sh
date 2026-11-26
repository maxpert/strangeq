#!/usr/bin/env bash
# Local RabbitMQ for head-to-head benchmarks on one machine (Homebrew RabbitMQ, no services).
# Usage: local_rabbitmq.sh start1|start3|stop|status <dir>
# Settings mirror scripts/cluster_compare.py launch_rabbitmq: shipping durability, no plugins,
# loopback listeners, balanced leader locator, classic default (1 node) or quorum size 3 with
# commands_soft_limit 32 (3 nodes).
set -euo pipefail

SBIN="${RMQ_SBIN:-/opt/homebrew/opt/rabbitmq/sbin}"
BASE_PORT="${RMQ_PORT:-5672}"
DIST_BASE="${RMQ_DIST_PORT:-25672}"
HOST=localhost
CAP="${RMQ_CAP:-60}"

die() { echo "local_rabbitmq: $*" >&2; exit 1; }

abs_dir() {
  [ -n "${1:-}" ] || die "usage: $0 start1|start3|stop|status <dir>"
  mkdir -p "$1"
  (cd "$1" && pwd -P)
}

node_name() { echo "rmqbench$1@$HOST"; }

# node_env <dir> <i> <total>: prints the config for node i and sets up its files.
prepare_node() {
  local dir=$1 i=$2 total=$3 nd="$1/node-$2"
  mkdir -p "$nd/log"
  printf 'listeners.tcp.1 = 127.0.0.1:%s\ndistribution.listener.interface = 127.0.0.1\nqueue_leader_locator = balanced\n' \
    "$((BASE_PORT + i - 1))" >"$nd/rabbitmq.conf"
  if [ "$total" = 1 ]; then
    echo 'default_queue_type = classic' >>"$nd/rabbitmq.conf"
  else
    printf 'quorum_queue.initial_cluster_size = 3\nquorum_queue.commands_soft_limit = 32\n' >>"$nd/rabbitmq.conf"
  fi
  echo '[].' >"$nd/enabled_plugins"
  if [ ! -f "$dir/.erlang.cookie" ]; then
    (umask 077; head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$dir/.erlang.cookie")
  fi
}

# with_env <dir> <i> cmd...: run cmd with the node's environment.
with_env() {
  local dir=$1 i=$2 nd="$1/node-$2"
  shift 2
  env HOME="$dir" \
    RABBITMQ_BASE="$nd" RABBITMQ_MNESIA_BASE="$nd" RABBITMQ_MNESIA_DIR="$nd/db" \
    RABBITMQ_LOG_BASE="$nd/log" RABBITMQ_CONFIG_FILE="$nd/rabbitmq.conf" \
    RABBITMQ_ENABLED_PLUGINS_FILE="$nd/enabled_plugins" RABBITMQ_PLUGINS_EXPAND_DIR="$nd/plugins" \
    RABBITMQ_NODENAME="$(node_name "$i")" RABBITMQ_NODE_PORT="$((BASE_PORT + i - 1))" \
    RABBITMQ_DIST_PORT="$((DIST_BASE + i - 1))" RABBITMQ_PID_FILE="$nd/pid" \
    RABBITMQ_CONF_ENV_FILE="$nd/rabbitmq-env.conf" RABBITMQ_CONFIG_FILES="$nd/conf.d" \
    RABBITMQ_ADVANCED_CONFIG_FILE="$nd/advanced.config" ERL_CRASH_DUMP="$nd/erl_crash.dump" \
    RUNNING_UNDER_SYSTEMD=true RABBITMQ_LOGS=- \
    "$@"
}

ctl() { local dir=$1 i=$2; shift 2; with_env "$dir" "$i" "$SBIN/rabbitmqctl" --quiet -n "$(node_name "$i")" "$@"; }
diag() { local dir=$1 i=$2; shift 2; with_env "$dir" "$i" "$SBIN/rabbitmq-diagnostics" --quiet -n "$(node_name "$i")" "$@"; }

check_ports_free() {
  local total=$1 i p
  for ((i = 0; i < total; i++)); do
    p=$((BASE_PORT + i))
    if lsof -nP -iTCP:"$p" -sTCP:LISTEN >/dev/null 2>&1; then die "port $p already in use"; fi
  done
}

launch_node() {
  local dir=$1 i=$2
  with_env "$dir" "$i" nohup "$SBIN/rabbitmq-server" >"$dir/node-$i/stdout.log" 2>&1 </dev/null &
  echo "$i $!" >>"$dir/pids"
  disown
}

# wait_ready <dir> <i>: capped at 60 s, aborts early if the launcher PID dies.
wait_ready() {
  local dir=$1 i=$2 pid start=$SECONDS
  pid=$(awk -v n="$i" '$1 == n {p = $2} END {print p}' "$dir/pids")
  while ((SECONDS - start < CAP)); do
    kill -0 "$pid" 2>/dev/null || die "node $i (pid $pid) exited early, see $dir/node-$i/stdout.log"
    if diag "$dir" "$i" check_port_connectivity >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  die "node $i not ready after ${CAP}s, see $dir/node-$i/stdout.log"
}

start() {
  local dir total=$2 i pid
  dir=$(abs_dir "$1")
  [ ! -s "$dir/pids" ] || die "$dir/pids exists; run stop first"
  check_ports_free "$total"
  : >"$dir/pids"
  for ((i = 1; i <= total; i++)); do prepare_node "$dir" "$i" "$total"; done
  for ((i = 1; i <= total; i++)); do launch_node "$dir" "$i"; done
  for ((i = 1; i <= total; i++)); do wait_ready "$dir" "$i"; done
  for pid in $(beam_pids "$dir"); do echo "beam $pid" >>"$dir/pids"; done
  if [ "$total" -gt 1 ]; then
    for ((i = 2; i <= total; i++)); do
      ctl "$dir" "$i" stop_app
      ctl "$dir" "$i" join_cluster "$(node_name 1)"
      ctl "$dir" "$i" start_app
    done
    local start=$SECONDS n
    while true; do
      n=$(ctl "$dir" 1 cluster_status --formatter json 2>/dev/null |
        python3 -c 'import json,sys; print(len(json.load(sys.stdin)["running_nodes"]))' 2>/dev/null || echo 0)
      [ "$n" = "$total" ] && break
      ((SECONDS - start < CAP)) || die "cluster has $n of $total running nodes after ${CAP}s"
      sleep 1
    done
  fi
  echo "started $total node(s) in $dir; clients: amqp://guest:guest@localhost:$BASE_PORT/"
}

# beam_pids <dir>: beam.smp processes whose environment points at <dir>.
beam_pids() {
  local dir=$1 pid
  for pid in $(pgrep -f beam.smp || true); do
    if ps -E -p "$pid" -o command= 2>/dev/null | grep -q "RABBITMQ_BASE=$dir/node-"; then echo "$pid"; fi
  done
}

stop() {
  local dir i left start=$SECONDS
  dir=$(abs_dir "$1")
  for i in 1 2 3; do
    [ -d "$dir/node-$i" ] || continue
    ctl "$dir" "$i" stop >/dev/null 2>&1 || true
  done
  while ((SECONDS - start < 30)); do
    [ -z "$(beam_pids "$dir")" ] && break
    sleep 1
  done
  left=$(beam_pids "$dir")
  if [ -n "$left" ]; then
    echo "killing leftover beam.smp: $left" >&2
    # shellcheck disable=SC2086
    kill $left
    sleep 2
    left=$(beam_pids "$dir")
    # shellcheck disable=SC2086
    [ -z "$left" ] || kill -9 $left
  fi
  [ -z "$(beam_pids "$dir")" ] || die "beam.smp from $dir still running"
  : >"$dir/pids"
  echo "stopped; no beam.smp from $dir remains"
}

status() {
  local dir i pid
  dir=$(abs_dir "$1")
  [ -s "$dir/pids" ] || { echo "no pids recorded in $dir"; return 0; }
  while read -r i pid; do
    if [ "$i" = beam ]; then continue; fi
    if kill -0 "$pid" 2>/dev/null; then
      echo "node $i ($(node_name "$i")) launcher pid $pid alive, port $((BASE_PORT + i - 1))"
      diag "$dir" "$i" check_port_connectivity 2>&1 | tail -1 || true
    else
      echo "node $i launcher pid $pid dead"
    fi
  done <"$dir/pids"
  echo "beam.smp pids: $(beam_pids "$dir" | tr '\n' ' ')"
}

case "${1:-}" in
  start1) start "${2:-}" 1 ;;
  start3) start "${2:-}" 3 ;;
  stop) stop "${2:-}" ;;
  status) status "${2:-}" ;;
  *) die "usage: $0 start1|start3|stop|status <dir>" ;;
esac
