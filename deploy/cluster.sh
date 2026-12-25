#!/usr/bin/env bash
# Run on: master, as the Hadoop user (adm-mcsc).
# Starts HDFS and YARN after the VMs reboot, and checks Kafka and the serving database.
#
#   deploy/cluster.sh start [--wait SECONDS] [--with-stream]
#   deploy/cluster.sh stop
#   deploy/cluster.sh status                 every check below, exit code 1 if any fails
#   deploy/cluster.sh check hdfs|yarn|kafka|influx|tsdb|stream
#   deploy/cluster.sh start-stream           resubmit spark/submit_ingest_raw.sh if not running
#
# Everything is safe to run twice: daemons that are already up are left alone.
# deploy/hadoop-cluster.service runs "start --wait 900" at every boot.
set -uo pipefail

HADOOP_HOME=${HADOOP_HOME:-/usr/local/hadoop}
HADOOP_CONF_DIR=${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}
KAFKA_HOME=${KAFKA_HOME:-/opt/kafka}
REPO=${REPO:-/opt/air-traffic-monitor}
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-worker2:9092,worker3:9092,worker4:9092}
KAFKA_TOPIC=${KAFKA_TOPIC:-opensky.states.raw}
INFLUX_URL=${INFLUX_URL:-http://worker5:8086}
TSDB_HOST=${TSDB_HOST:-}                  # unset = TimescaleDB not deployed, check skipped
TSDB_PORT=${TSDB_PORT:-5432}
NAMENODE=${NAMENODE:-master:9000}
RM_HOST=${RM_HOST:-master}
export HADOOP_HOME HADOOP_CONF_DIR
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH

FAILS=0
ok()   { printf '  \033[32mOK\033[0m    %s\n' "$*"; }
warn() { printf '  \033[33mWARN\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m  %s\n' "$*"; FAILS=$((FAILS + 1)); }
head_() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
log()  { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }

# true if host:port accepts a TCP connection within 3 s
port_open() { timeout 3 bash -c "</dev/tcp/$1/$2" 2>/dev/null; }

# Hosts from the Hadoop workers file; "localhost" is the master itself.
hadoop_hosts() {
  sed -e 's/#.*//' -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' "$HADOOP_CONF_DIR/workers" \
    | sed 's/^localhost$/master/' | grep -v '^$' | awk '!seen[$0]++'
}

# Java daemons running on a host, e.g. "DataNode NodeManager"
daemons_on() {
  if [ "$1" = "$(hostname -s)" ] || [ "$1" = master ]; then jps 2>/dev/null
  else timeout 15 ssh -o BatchMode=yes -o ConnectTimeout=5 "$1" jps 2>/dev/null; fi | awk '{print $2}'
}

# ---------------------------------------------------------------- start / stop

# Waits until every Hadoop host answers on SSH, or until the timeout. Workers
# often boot a minute or two after the master.
wait_for_hosts() {
  local limit=$1 start=$SECONDS down
  while :; do
    down=$(for h in $(hadoop_hosts); do port_open "$h" 22 || echo "$h"; done | xargs)
    [ -z "$down" ] && { log "all Hadoop hosts reachable"; return 0; }
    if (( SECONDS - start >= limit )); then
      log "still unreachable after ${limit}s: $down (starting without them)"; return 1
    fi
    log "waiting for: $down"; sleep 15
  done
}

# Starts DataNode / NodeManager on hosts where start-*.sh missed them
# (for example a worker that booted after the scripts ran).
ensure_worker_daemons() {
  local h running
  for h in $(hadoop_hosts); do
    port_open "$h" 22 || { log "$h unreachable, skipped"; continue; }
    running=$(daemons_on "$h")
    if ! grep -qx DataNode <<<"$running"; then
      log "starting DataNode on $h"
      ssh -o BatchMode=yes "$h" "$HADOOP_HOME/bin/hdfs --daemon start datanode"
    fi
    if ! grep -qx NodeManager <<<"$running"; then
      log "starting NodeManager on $h"
      ssh -o BatchMode=yes "$h" "$HADOOP_HOME/bin/yarn --daemon start nodemanager"
    fi
  done
}

cmd_start() {
  local wait=0 stream=0
  while [ $# -gt 0 ]; do
    case $1 in
      --wait) wait=$2; shift 2 ;;
      --with-stream) stream=1; shift ;;
      *) echo "unknown option $1" >&2; exit 2 ;;
    esac
  done
  (( wait > 0 )) && wait_for_hosts "$wait"

  if jps | grep -qx '[0-9]* NameNode'; then log "NameNode already running"
  else log "start-dfs.sh"; start-dfs.sh; fi

  log "waiting for HDFS to leave safe mode (up to 5 min)"
  if timeout 300 hdfs dfsadmin -safemode wait >/dev/null 2>&1; then log "HDFS out of safe mode"
  else log "HDFS still in safe mode: some DataNodes are probably down (see: $0 check hdfs)"; fi

  if jps | grep -qx '[0-9]* ResourceManager'; then log "ResourceManager already running"
  else log "start-yarn.sh"; start-yarn.sh; fi

  ensure_worker_daemons
  (( stream )) && cmd_start_stream
  cmd_status
}

cmd_stop() {
  log "stop-yarn.sh"; stop-yarn.sh
  log "stop-dfs.sh";  stop-dfs.sh
}

cmd_start_stream() {
  head_ "Raw stream"
  if stream_running; then ok "opensky-ingest-raw already running on YARN"; return; fi
  local before=$FAILS
  check_kafka >/dev/null
  if (( FAILS > before )); then FAILS=$before; fail "Kafka is not healthy, stream not submitted"; return; fi
  log "submitting spark/submit_ingest_raw.sh"
  "$REPO/spark/submit_ingest_raw.sh" && ok "submitted" || fail "spark-submit failed"
}

# ---------------------------------------------------------------- checks

check_hdfs() {
  head_ "HDFS"
  if ! port_open "${NAMENODE%:*}" "${NAMENODE#*:}"; then fail "NameNode not answering on $NAMENODE"; return; fi
  ok "NameNode answering on $NAMENODE"
  local report live dead mode missing
  report=$(timeout 30 hdfs dfsadmin -report 2>/dev/null)
  live=$(grep -oP 'Live datanodes \(\K[0-9]+' <<<"$report")
  dead=$(grep -oP 'Dead datanodes \(\K[0-9]+' <<<"$report")
  missing=$(grep -oP '^\s*Missing blocks: \K[0-9]+' <<<"$report" | head -1)
  mode=$(timeout 15 hdfs dfsadmin -safemode get 2>/dev/null)
  [ "${live:-0}" -gt 0 ] && ok "$live live DataNodes" || fail "no live DataNodes"
  [ "${dead:-0}" -gt 0 ] && warn "$dead dead DataNodes"
  [ "${missing:-0}" -gt 0 ] && fail "$missing missing blocks" || ok "no missing blocks"
  grep -q OFF <<<"$mode" && ok "safe mode off" || fail "safe mode ON (writes refused)"
}

check_yarn() {
  head_ "YARN"
  if ! port_open "$RM_HOST" 8032; then fail "ResourceManager not answering on $RM_HOST:8032"; return; fi
  ok "ResourceManager answering on $RM_HOST:8032"
  local n
  n=$(timeout 30 yarn node -list -states RUNNING 2>/dev/null | grep -oP 'Total Nodes:\K[0-9]+')
  [ "${n:-0}" -gt 0 ] && ok "$n NodeManagers running" || fail "no NodeManagers running"
}

check_kafka() {
  head_ "Kafka"
  local b up=0 total=0
  for b in ${KAFKA_BOOTSTRAP//,/ }; do
    total=$((total + 1))
    if port_open "${b%:*}" "${b#*:}"; then ok "broker $b answering"; up=$((up + 1))
    # A KRaft node opens its client port only once a controller majority exists,
    # so a running kafka.service with port 9092 closed is waiting for a quorum.
    elif ! port_open "${b%:*}" 22; then fail "broker $b: VM unreachable"
    elif timeout 10 ssh -o BatchMode=yes -o ConnectTimeout=5 "${b%:*}" systemctl is-active --quiet kafka; then
      fail "broker $b: kafka.service running, waiting for a controller quorum"
    else fail "broker $b: kafka.service not running"; fi
  done
  # The controllers need a majority, and the topic needs min.insync.replicas=2 for writes.
  if (( up * 2 <= total )); then fail "only $up of $total brokers up: no quorum, producer cannot write"; return; fi

  local quorum leader
  quorum=$(timeout 20 "$KAFKA_HOME/bin/kafka-metadata-quorum.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" describe --status 2>/dev/null)
  leader=$(grep -oP 'LeaderId:\s*\K-?[0-9]+' <<<"$quorum")
  [ -n "$leader" ] && [ "$leader" != -1 ] && ok "controller quorum has a leader (node $leader)" \
    || fail "controller quorum has no leader"

  local topics under unavail
  topics=$(timeout 20 "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --list 2>/dev/null)
  if ! grep -qx "$KAFKA_TOPIC" <<<"$topics"; then fail "topic $KAFKA_TOPIC missing"; return; fi
  under=$(timeout 20 "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --describe \
            --topic "$KAFKA_TOPIC" --under-replicated-partitions 2>/dev/null | grep -c Partition:)
  unavail=$(timeout 20 "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --describe \
            --topic "$KAFKA_TOPIC" --unavailable-partitions 2>/dev/null | grep -c Partition:)
  (( unavail > 0 )) && fail "$unavail partitions of $KAFKA_TOPIC have no leader"
  (( under > 0 )) && warn "$under partitions of $KAFKA_TOPIC under-replicated"
  (( unavail == 0 && under == 0 )) && ok "$KAFKA_TOPIC: all partitions fully replicated"
}

check_influx() {
  head_ "InfluxDB"
  local health status
  health=$(curl -s -m 5 "$INFLUX_URL/health")
  status=$(jq -r '.status // empty' <<<"$health" 2>/dev/null)
  if [ "$status" = pass ]; then ok "$INFLUX_URL healthy (version $(jq -r '.version' <<<"$health"))"
  elif [ -n "$health" ]; then fail "$INFLUX_URL answered but status is '${status:-unknown}'"
  else fail "$INFLUX_URL not answering"; fi
}

check_tsdb() {
  head_ "TimescaleDB"
  if [ -z "$TSDB_HOST" ]; then warn "TSDB_HOST not set, skipped"; return; fi
  if command -v pg_isready >/dev/null; then
    pg_isready -q -h "$TSDB_HOST" -p "$TSDB_PORT" -t 5 \
      && ok "$TSDB_HOST:$TSDB_PORT accepting connections" \
      || fail "$TSDB_HOST:$TSDB_PORT not accepting connections"
  elif port_open "$TSDB_HOST" "$TSDB_PORT"; then
    ok "$TSDB_HOST:$TSDB_PORT open (install postgresql-client for a real check)"
  else
    fail "$TSDB_HOST:$TSDB_PORT not answering"
  fi
}

stream_running() {
  port_open "$RM_HOST" 8032 || return 1
  timeout 30 yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | grep -q opensky-ingest-raw
}

check_stream() {
  head_ "Raw stream"
  stream_running && ok "opensky-ingest-raw running on YARN" || fail "opensky-ingest-raw not running"
}

cmd_status() {
  check_hdfs; check_yarn; check_kafka; check_influx; check_tsdb; check_stream
  echo
  (( FAILS == 0 )) && log "all checks passed" || log "$FAILS check(s) failed"
  (( FAILS == 0 ))
}

case ${1:-status} in
  start)        shift; cmd_start "$@" ;;
  stop)         cmd_stop ;;
  status)       cmd_status ;;
  start-stream) cmd_start_stream ;;
  check)
    case ${2:-} in
      hdfs|yarn|kafka|influx|tsdb|stream) "check_$2"; (( FAILS == 0 )) ;;
      *) echo "usage: $0 check hdfs|yarn|kafka|influx|tsdb|stream" >&2; exit 2 ;;
    esac ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
