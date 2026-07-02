#!/usr/bin/env bash
# kafka.sh — Apache Kafka storage driver (event sourcing over kcat).
#
# Scope: the storage axis, "kafka" driver. Sourced lazily by lib/storage.sh only
# when the active storage driver is "kafka" (see agmsg_storage_driver).
#
# Unlike the sqlite/d1 drivers, Kafka is NOT a database: it is an append-only,
# partitioned commit log with no random-access query and no row update. So this
# driver does NOT run agmsg's SQL against Kafka. Instead it is event sourcing:
#
#   - Kafka is the source of truth. Every mutation is produced as an event.
#   - Each machine consumes the log and PROJECTS it into a local SQLite
#     "materialized view" (the same messages / team_members schema the sqlite
#     driver uses — see init-db.sh). The read-side scripts (inbox/history/team)
#     keep issuing their normal SQL against that local view, unchanged; for the
#     kafka driver agmsg_sqlite falls through to the local sqlite3 path.
#   - The local view is derived and disposable: delete it and re-consume from
#     the beginning to rebuild.
#
# Topics (prefix defaults to "agmsg"):
#   <prefix>.messages  cleanup=delete,  retention=-1  message body events
#   <prefix>.reads     cleanup=delete,  retention=-1  read events (id batches)
#   <prefix>.roster    cleanup=compact                team membership (latest)
#
# Why UUID-ish producer-assigned ids (not AUTOINCREMENT like sqlite/d1): each
# machine has its own local view, so a local rowid would diverge across nodes
# and reads events could not be correlated. The PRODUCER assigns a stable,
# time-sortable id on send; projection is idempotent (INSERT OR IGNORE by id).
# See ADR 0003 and docs/kafka.md.
#
# Dependencies: kcat (a.k.a. kafkacat) for produce/consume, and the local
# sqlite3 the default install already requires — reused here purely as a
# dependency-free JSON builder/parser (json_object / json_extract / json_each).
# No client library, no Node, no jq.
#
# Config (read from config.yaml via config.sh; env overrides where noted):
#   storage.driver: kafka                selects this driver
#   kafka.brokers:  host:9092,host2:9092 bootstrap brokers (AGMSG_KAFKA_BROKERS)
#   kafka.topic_prefix: agmsg            topic namespace (AGMSG_KAFKA_TOPIC_PREFIX)
#   kafka.extra_args: -X security.protocol=SASL_SSL -X sasl.mechanisms=PLAIN ...
#                                        extra kcat args, e.g. SASL/TLS
#                                        (AGMSG_KAFKA_EXTRA_ARGS). Keep secrets in
#                                        the env var, not config, when possible.
#
# This file assumes lib/storage.sh has already been sourced: it relies on
# agmsg_scripts_dir, agmsg_db_path, agmsg_sql_readfile_path and agmsg_sqlite.

# --- config resolution ------------------------------------------------------

# Echo a single kafka.<key> config value, or empty.
agmsg_kafka_config() {
  local key="$1"
  "$(agmsg_scripts_dir)/config.sh" get "kafka.$key" "" 2>/dev/null || true
}

# Bootstrap broker list. Env wins over config (mirrors the driver-selection
# order); no built-in default — brokers are mandatory.
agmsg_kafka_brokers() {
  if [ -n "${AGMSG_KAFKA_BROKERS:-}" ]; then
    printf '%s' "$AGMSG_KAFKA_BROKERS"
  else
    agmsg_kafka_config brokers
  fi
}

# Topic namespace. Env > config > "agmsg".
agmsg_kafka_topic_prefix() {
  local p
  if [ -n "${AGMSG_KAFKA_TOPIC_PREFIX:-}" ]; then
    p="$AGMSG_KAFKA_TOPIC_PREFIX"
  else
    p="$(agmsg_kafka_config topic_prefix)"
  fi
  [ -n "$p" ] || p="agmsg"
  printf '%s' "$p"
}

# Full topic name for a short name (messages | reads | roster).
agmsg_kafka_topic() {
  printf '%s.%s' "$(agmsg_kafka_topic_prefix)" "$1"
}

# Extra kcat args (SASL/TLS/etc.). Env > config. Word-split by the caller.
agmsg_kafka_extra_args() {
  if [ -n "${AGMSG_KAFKA_EXTRA_ARGS:-}" ]; then
    printf '%s' "$AGMSG_KAFKA_EXTRA_ARGS"
  else
    agmsg_kafka_config extra_args
  fi
}

# Consumer-group name for the live delivery stream. One group PER session so
# every session sees every message (a broadcast), and offsets are committed
# broker-side so a restart resumes without a gap — this replaces watch.sh's
# on-disk watermark for the kafka driver.
agmsg_kafka_group() {
  local sid="${1:-default}"
  printf '%s-%s' "$(agmsg_kafka_topic_prefix)" "$sid"
}

# Resolve the kcat binary (kcat is the current name; kafkacat the older one).
agmsg_kafka_bin() {
  if command -v kcat >/dev/null 2>&1; then
    printf 'kcat'
  elif command -v kafkacat >/dev/null 2>&1; then
    printf 'kafkacat'
  else
    return 1
  fi
}

# True when kcat is installed and brokers are configured. Used by
# agmsg_storage_ready and the connectivity probe in `agmsg storage`.
agmsg_kafka_configured() {
  agmsg_kafka_bin >/dev/null 2>&1 && [ -n "$(agmsg_kafka_brokers)" ]
}

# --- id / json helpers ------------------------------------------------------

_agmsg_kafka_sqlesc() { printf '%s' "$1" | sed "s/'/''/g"; }

# A globally-unique, roughly time-sortable message id assigned by the producer.
# Format: <epoch-seconds, zero-padded>-<random hex>. Second precision is enough
# for ordering — history orders by created_at anyway — and the random suffix
# guarantees uniqueness under a same-second fan-out. No uuidgen dependency.
agmsg_kafka_msgid() {
  local ts rand=""
  ts="$(date -u +%s)"
  if [ -r /dev/urandom ]; then
    rand="$(od -An -N8 -tx1 /dev/urandom 2>/dev/null | tr -d ' \n')"
  fi
  [ -n "$rand" ] || rand="$(printf '%04x%04x%04x%04x' "$RANDOM" "$RANDOM" "$RANDOM" "$RANDOM")"
  printf '%011d-%s' "$ts" "$rand"
}

# Build a message event JSON. All field values are escaped through sqlite3's
# json_object (handles quotes, newlines, control bytes) so the payload is always
# valid single-line JSON, matching what projection's json_extract expects.
agmsg_kafka_message_json() {
  local id="$1" team="$2" from="$3" to="$4" body="$5" created="$6"
  sqlite3 :memory: "SELECT json_object(
    'id','$(_agmsg_kafka_sqlesc "$id")',
    'team','$(_agmsg_kafka_sqlesc "$team")',
    'from','$(_agmsg_kafka_sqlesc "$from")',
    'to','$(_agmsg_kafka_sqlesc "$to")',
    'body','$(_agmsg_kafka_sqlesc "$body")',
    'created_at','$(_agmsg_kafka_sqlesc "$created")'
  );" | tr -d '\r'
}

# --- produce ----------------------------------------------------------------

# Low-level produce: agmsg_kafka_produce <topic-short> <key> <payload> [tombstone]
# When the 4th arg is "tombstone", produces an empty (null) value for the key —
# used only by the compacted roster topic. Returns 13 on missing kcat/brokers.
agmsg_kafka_produce() {
  local topic_short="$1" key="$2" payload="${3:-}" mode="${4:-}"
  local kc topic brokers
  kc="$(agmsg_kafka_bin)" || { echo "agmsg kafka: kcat not found on PATH" >&2; return 13; }
  brokers="$(agmsg_kafka_brokers)"
  if [ -z "$brokers" ]; then
    echo "agmsg kafka: no brokers configured (set kafka.brokers or AGMSG_KAFKA_BROKERS)" >&2
    return 13
  fi
  topic="$(agmsg_kafka_topic "$topic_short")"
  local extra; extra="$(agmsg_kafka_extra_args)"
  # shellcheck disable=SC2086  # intentional word-split of extra kcat args
  if [ "$mode" = "tombstone" ]; then
    printf '' | "$kc" -b "$brokers" -t "$topic" -P -k "$key" -Z $extra \
      || { echo "agmsg kafka: produce to $topic failed" >&2; return 13; }
  else
    printf '%s' "$payload" | "$kc" -b "$brokers" -t "$topic" -P -k "$key" $extra \
      || { echo "agmsg kafka: produce to $topic failed" >&2; return 13; }
  fi
}

# Emit a message event; echoes the assigned message id on success so the caller
# (send.sh) can optimistically apply it to the local view (read-your-writes).
agmsg_kafka_emit_message() {
  local team="$1" from="$2" to="$3" body="$4" id created json
  id="$(agmsg_kafka_msgid)"
  created="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  json="$(agmsg_kafka_message_json "$id" "$team" "$from" "$to" "$body" "$created")"
  agmsg_kafka_produce messages "$team" "$json" || return $?
  printf '%s' "$id"
}

# Emit a read event covering a batch of message ids:
#   agmsg_kafka_emit_read <team> <to> <read_at> <id> [<id> ...]
# The ids are our own [0-9]+-<hex> tokens, safe to embed directly in JSON.
agmsg_kafka_emit_read() {
  local team="$1" to="$2" read_at="$3"; shift 3
  [ $# -gt 0 ] || return 0
  local ids_json="[" sep="" i
  for i in "$@"; do
    ids_json="${ids_json}${sep}\"${i}\""
    sep=","
  done
  ids_json="${ids_json}]"
  local json
  json="$(sqlite3 :memory: "SELECT json_object(
    't','read',
    'team','$(_agmsg_kafka_sqlesc "$team")',
    'to','$(_agmsg_kafka_sqlesc "$to")',
    'read_at','$(_agmsg_kafka_sqlesc "$read_at")',
    'ids',json('$(_agmsg_kafka_sqlesc "$ids_json")')
  );" | tr -d '\r')"
  agmsg_kafka_produce reads "${team}:${to}" "$json"
}

# Roster join / leave. Team+agent are carried in the PAYLOAD (not parsed from the
# key) so projection is robust to any characters in the names. The key groups a
# member for log compaction. Leave uses t=leave (a logical delete the projector
# turns into a DELETE) rather than a null tombstone, so the payload always
# carries the team/agent the projector needs.
agmsg_kafka_emit_roster_join() {
  local team="$1" agent="$2" json
  json="$(sqlite3 :memory: "SELECT json_object('t','join','team','$(_agmsg_kafka_sqlesc "$team")','agent','$(_agmsg_kafka_sqlesc "$agent")');" | tr -d '\r')"
  agmsg_kafka_produce roster "${team}:${agent}" "$json"
}
agmsg_kafka_emit_roster_leave() {
  local team="$1" agent="$2" json
  json="$(sqlite3 :memory: "SELECT json_object('t','leave','team','$(_agmsg_kafka_sqlesc "$team")','agent','$(_agmsg_kafka_sqlesc "$agent")');" | tr -d '\r')"
  agmsg_kafka_produce roster "${team}:${agent}" "$json"
}

# --- projection (log event -> local materialized view) ----------------------

# Project one consumed event into the local view. Args: <db> <topic> <payload>.
# An empty payload on the roster topic is treated as a compaction tombstone
# (DELETE). Idempotent: messages INSERT OR IGNORE by id, so replays and
# at-least-once redelivery never duplicate. Writes go through agmsg_sqlite, which
# for the kafka driver targets the local sqlite3 file (the materialized view).
#
# Pure side-effect (no stdout). The live watcher decides what to STREAM from the
# consumer-group offset (each event delivered once), NOT from whether a row was
# newly inserted — the sender's optimistic local apply (send.sh) would otherwise
# suppress streaming to a co-located recipient sharing the same materialized view.
agmsg_kafka_project() {
  local db="$1" topic="$2" payload="$3"
  local tmp path
  case "$topic" in
    *reads)
      [ -n "$payload" ] || return 0
      tmp="$(mktemp)" || return 0
      printf '%s' "$payload" > "$tmp"; path="$(agmsg_sql_readfile_path "$tmp")"
      agmsg_sqlite "$db" "
        WITH e AS (SELECT CAST(readfile('$path') AS TEXT) AS j)
        UPDATE messages SET read_at=(SELECT json_extract(j,'\$.read_at') FROM e)
        WHERE team=(SELECT json_extract(j,'\$.team') FROM e)
          AND to_agent=(SELECT json_extract(j,'\$.to') FROM e)
          AND id IN (SELECT value FROM e, json_each(json_extract(e.j,'\$.ids')));
      " >/dev/null 2>&1 || true
      rm -f "$tmp"
      ;;
    *roster)
      if [ -z "$payload" ]; then
        # Null tombstone with no payload — cannot know which key; skip. (Our
        # own leaves carry t=leave with team/agent, handled below.)
        return 0
      fi
      tmp="$(mktemp)" || return 0
      printf '%s' "$payload" > "$tmp"; path="$(agmsg_sql_readfile_path "$tmp")"
      local t; t="$(agmsg_sqlite_mem "SELECT json_extract(CAST(readfile('$path') AS TEXT),'\$.t');")"
      if [ "$t" = "leave" ]; then
        agmsg_sqlite "$db" "
          WITH e AS (SELECT CAST(readfile('$path') AS TEXT) AS j)
          DELETE FROM team_members
          WHERE team=(SELECT json_extract(j,'\$.team') FROM e)
            AND agent=(SELECT json_extract(j,'\$.agent') FROM e);
        " >/dev/null 2>&1 || true
      else
        agmsg_sqlite "$db" "
          WITH e AS (SELECT CAST(readfile('$path') AS TEXT) AS j)
          INSERT OR IGNORE INTO team_members (team, agent)
          SELECT json_extract(j,'\$.team'), json_extract(j,'\$.agent') FROM e;
        " >/dev/null 2>&1 || true
      fi
      rm -f "$tmp"
      ;;
    *messages|*)
      [ -n "$payload" ] || return 0
      tmp="$(mktemp)" || return 0
      printf '%s' "$payload" > "$tmp"; path="$(agmsg_sql_readfile_path "$tmp")"
      agmsg_sqlite "$db" "
        WITH e AS (SELECT CAST(readfile('$path') AS TEXT) AS j)
        INSERT OR IGNORE INTO messages (id, team, from_agent, to_agent, body, created_at)
        SELECT json_extract(j,'\$.id'), json_extract(j,'\$.team'),
               json_extract(j,'\$.from'), json_extract(j,'\$.to'),
               json_extract(j,'\$.body'), json_extract(j,'\$.created_at')
        FROM e;
      " >/dev/null 2>&1 || true
      rm -f "$tmp"
      ;;
  esac
}

# Parse a message-event payload into the char(31)-separated row the watcher
# streams: id | created_at | team | from | to | body (CR stripped, LF -> "\n"),
# mirroring the sqlite watch stream's column layout so the reader is identical.
# Echoes nothing for a payload that is not a valid message event.
agmsg_kafka_message_fields() {
  local payload="$1" tmp path
  [ -n "$payload" ] || return 0
  tmp="$(mktemp)" || return 0
  printf '%s' "$payload" > "$tmp"; path="$(agmsg_sql_readfile_path "$tmp")"
  agmsg_sqlite_mem "
    WITH e AS (SELECT CAST(readfile('$path') AS TEXT) AS j)
    SELECT json_extract(j,'\$.id') || char(31) || json_extract(j,'\$.created_at') || char(31)
        || json_extract(j,'\$.team') || char(31) || json_extract(j,'\$.from') || char(31)
        || json_extract(j,'\$.to') || char(31)
        || replace(replace(json_extract(j,'\$.body'), char(13), ''), char(10), '\n')
    FROM e
    WHERE json_extract(j,'\$.id') IS NOT NULL;
  "
  rm -f "$tmp"
}

# --- consume ----------------------------------------------------------------

# Catch-up: read every partition of all three topics from the beginning to the
# current end, then exit (-e). Used at watcher startup to (re)build the local
# materialized view fully before the live stream begins. Emits one
# "<topic>\t<payload>" line per event on stdout.
#
# NOTE: this replays the whole log each startup. With retention=-1 that grows
# unbounded; a future optimization is an incremental projection consumer group.
# Correctness first. (See docs/kafka.md operational notes.)
agmsg_kafka_consume_catchup() {
  local kc brokers extra
  kc="$(agmsg_kafka_bin)" || return 13
  brokers="$(agmsg_kafka_brokers)"; [ -n "$brokers" ] || return 13
  extra="$(agmsg_kafka_extra_args)"
  # shellcheck disable=SC2086
  "$kc" -b "$brokers" -C -q -e -o beginning -f '%t\t%s\n' \
    -t "$(agmsg_kafka_topic messages)" \
    -t "$(agmsg_kafka_topic reads)" \
    -t "$(agmsg_kafka_topic roster)" \
    $extra 2>/dev/null
}

# Live: consumer-group stream (offsets committed broker-side, so a restart
# resumes gap-free). Runs until killed. Emits one "<topic>\t<payload>" line per
# event, unbuffered (-u) so each is delivered immediately.
agmsg_kafka_consume_stream() {
  local group="$1" kc brokers extra
  kc="$(agmsg_kafka_bin)" || return 13
  brokers="$(agmsg_kafka_brokers)"; [ -n "$brokers" ] || return 13
  extra="$(agmsg_kafka_extra_args)"
  # shellcheck disable=SC2086
  "$kc" -b "$brokers" -G "$group" -q -u -f '%t\t%s\n' \
    "$(agmsg_kafka_topic messages)" \
    "$(agmsg_kafka_topic reads)" \
    "$(agmsg_kafka_topic roster)" \
    $extra 2>/dev/null
}

# Connectivity probe for `agmsg storage check kafka`: fetch cluster metadata.
agmsg_kafka_probe() {
  local kc brokers extra
  kc="$(agmsg_kafka_bin)" || return 13
  brokers="$(agmsg_kafka_brokers)"; [ -n "$brokers" ] || return 13
  extra="$(agmsg_kafka_extra_args)"
  # shellcheck disable=SC2086
  "$kc" -b "$brokers" -L -q $extra >/dev/null 2>&1
}
