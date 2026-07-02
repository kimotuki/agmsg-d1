#!/usr/bin/env bash
# kafka.sh — Apache Kafka storage driver (compacted state topics + local projection).
#
# Scope: the storage axis, "kafka" driver. Sourced lazily by lib/storage.sh only
# when the active storage driver is "kafka". Unlike d1.sh, this driver CANNOT
# ride the SQL-dispatch seam (Kafka is not a SQL store); instead it exposes
# CRUD-shaped operations (insert / mark-read / roster / sync / compact) that
# lib/storage.sh dispatches to. Reads still run the call sites' unchanged SQL —
# against a LOCAL SQLite projection that agmsg_kafka_sync keeps caught up with
# the topics. See ADR-0003.
#
# Source of truth: two compacted topics (cleanup.policy=compact, 1 partition):
#   <prefix>.messages  key = message id (UUIDv7)
#                      value = full message state JSON
#                        {"id","team","from","to","body","created_at","read_at"}
#                      A read mark re-produces the same key with read_at set, so
#                      compaction collapses each message to one record. Messages
#                      older than kafka.retention_days are tombstoned by
#                      agmsg_kafka_compact (the ADR-0003 30-day window).
#   <prefix>.roster    key = "<team>/<agent>" (team names cannot contain "/",
#                      see lib/validate.sh, so the first "/" is the separator)
#                      value = {"team","agent","created_at"}; leave = tombstone.
#
# Projection: kafka-projection.db (see agmsg_db_path) — same messages /
# team_members shape as the sqlite driver but with TEXT message ids, plus a
# kafka_offsets(topic, next_offset) table so the consumed position commits in
# the SAME transaction as the applied records (a lost projection rebuilds from
# offset 0; a torn sync can never skip or double-apply). The projection is a
# disposable cache: deleting the file is always safe.
#
# Dependencies: kcat (produce/consume/metadata; installed via AGMSG-DIRECTIVE)
# and the local sqlite3 the default install already requires (projection store
# and, as elsewhere, dependency-free JSON building/parsing).
#
# Config (read from config.yaml via config.sh; env overrides noted):
#   storage.driver: kafka          — selects this driver
#   kafka.brokers:  <host:port,..> — bootstrap servers (AGMSG_KAFKA_BROKERS env wins)
#   kafka.topic_prefix: agmsg      — topic namespace (default: agmsg)
#   kafka.retention_days: 30       — tombstone window for storage_compact
#   AGMSG_KAFKA_KCAT_OPTS          — extra kcat args appended verbatim, e.g.
#                                    SASL/TLS: "-X security.protocol=SASL_SSL ..."
#
# This file assumes lib/storage.sh has already been sourced (agmsg_scripts_dir,
# agmsg_db_path, agmsg_sqlite).

# Echo a single kafka.<key> config value, or the given default.
agmsg_kafka_config() {
  "$(agmsg_scripts_dir)/config.sh" get "kafka.$1" "${2:-}" 2>/dev/null || printf '%s' "${2:-}"
}

# Bootstrap servers. Env wins over config (mirrors the d1 token precedence:
# agent-runtime hooks don't reliably inherit shell-profile exports, so config
# is what makes unattended runs work; env is the local override).
agmsg_kafka_brokers() {
  if [ -n "${AGMSG_KAFKA_BROKERS:-}" ]; then
    printf '%s' "$AGMSG_KAFKA_BROKERS"
  else
    agmsg_kafka_config brokers
  fi
}

agmsg_kafka_topic_prefix() {
  local p
  p="$(agmsg_kafka_config topic_prefix)"
  printf '%s' "${p:-agmsg}"
}

# Echo the full topic name for a kind (messages | roster).
agmsg_kafka_topic() {
  printf '%s.%s' "$(agmsg_kafka_topic_prefix)" "$1"
}

agmsg_kafka_retention_days() {
  local d
  d="$(agmsg_kafka_config retention_days)"
  case "$d" in ''|*[!0-9]*) d=30 ;; esac
  printf '%s' "$d"
}

# True when the driver is usable: kcat on PATH and brokers configured. Used by
# agmsg_storage_ready (schema/topics are checked separately, like d1's).
agmsg_kafka_configured() {
  command -v kcat >/dev/null 2>&1 && [ -n "$(agmsg_kafka_brokers)" ]
}

# UUIDv7: 48-bit unix-ms timestamp + version/variant bits + random. Second
# precision (macOS date has no %N) is fine — IDs are opaque; ordering comes
# from created_at. No counter file (spec §2.4).
agmsg_uuidv7() {
  local ms t rnd
  ms=$(( $(date +%s) * 1000 ))
  t="$(printf '%012x' "$ms")"
  rnd="$(od -An -N10 -tx1 /dev/urandom | tr -d ' \n\r')"
  printf '%s-%s-7%s-%x%s-%s\n' \
    "${t:0:8}" "${t:8:4}" "${rnd:0:3}" "$(( (0x${rnd:3:1} & 3) | 8 ))" "${rnd:4:3}" "${rnd:7:12}"
}

# Produce records to a topic. stdin: one record per line, "key<TAB>value".
# With --tombstone, lines are "key<TAB>" and the empty value is sent as NULL
# (kcat -Z), i.e. a compaction tombstone. Values are single-line by
# construction: they are JSON strings built by sqlite3's json_object, which
# escapes all control characters (newlines, tabs) — so line/TAB framing is safe.
# Returns non-zero when kcat fails (broker unreachable, delivery failure).
agmsg_kafka_produce_lines() {
  local kind="$1" tombstone="${2:-}" topic
  topic="$(agmsg_kafka_topic "$kind")"
  # shellcheck disable=SC2086  # AGMSG_KAFKA_KCAT_OPTS is intentionally word-split
  if [ "$tombstone" = "--tombstone" ]; then
    kcat -P -b "$(agmsg_kafka_brokers)" -t "$topic" -p 0 -K $'\t' -Z \
      -X "message.timeout.ms=${AGMSG_KAFKA_TIMEOUT_MS:-10000}" \
      ${AGMSG_KAFKA_KCAT_OPTS:-}
  else
    kcat -P -b "$(agmsg_kafka_brokers)" -t "$topic" -p 0 -K $'\t' \
      -X "message.timeout.ms=${AGMSG_KAFKA_TIMEOUT_MS:-10000}" \
      ${AGMSG_KAFKA_KCAT_OPTS:-}
  fi
}

# --- sync: catch-up consume → apply to the local projection ----------------

# Ensure the projection db exists (schema comes from init-db.sh, which is
# driver-aware and idempotent).
_agmsg_kafka_ensure_projection() {
  [ -f "$(agmsg_db_path)" ] || bash "$(agmsg_scripts_dir)/init-db.sh" >/dev/null 2>&1 || true
}

# Consume one topic from its stored offset to end-of-topic and apply every
# record to the projection in a single transaction, committing the advanced
# offset atomically with the rows. Tombstones delete; state records UPSERT.
# The UPSERT (not INSERT OR REPLACE) keeps each row's rowid stable, which
# watch.sh relies on for its watermark — a read-mark update must not make the
# message look "new" again.
_agmsg_kafka_sync_topic() {
  local kind="$1" db topic off out sqlfile last="" o k v vesc kesc team agent
  db="$(agmsg_db_path)"
  topic="$(agmsg_kafka_topic "$kind")"

  off="$(agmsg_sqlite "$db" "SELECT next_offset FROM kafka_offsets WHERE topic='$kind';" 2>/dev/null | tr -d '\r' || true)"
  case "$off" in ''|*[!0-9]*) off=0 ;; esac

  out="$(mktemp)" || return 13
  # -e exits at end of partition; -q silences the "Reached end" notice. A
  # missing topic / unreachable broker leaves $out empty → no-op (reads then
  # serve the stale projection, which is the intended offline behavior).
  # shellcheck disable=SC2086
  kcat -C -b "$(agmsg_kafka_brokers)" -t "$topic" -p 0 -o "$off" -e -q \
    -f '%o\t%k\t%s\n' ${AGMSG_KAFKA_KCAT_OPTS:-} > "$out" 2>/dev/null || true

  if ! [ -s "$out" ]; then
    rm -f "$out"
    return 0
  fi

  sqlfile="$(mktemp)" || { rm -f "$out"; return 13; }
  echo "BEGIN;" > "$sqlfile"
  while IFS=$'\t' read -r o k v; do
    [ -z "$o" ] && continue
    case "$o" in *[!0-9]*) continue ;; esac
    last="$o"
    kesc="$(printf '%s' "$k" | sed "s/'/''/g")"
    if [ "$kind" = "messages" ]; then
      if [ -n "$v" ]; then
        vesc="$(printf '%s' "$v" | sed "s/'/''/g")"
        cat >> "$sqlfile" <<EOF
INSERT INTO messages (id, team, from_agent, to_agent, body, created_at, read_at)
SELECT json_extract(j.v,'\$.id'), json_extract(j.v,'\$.team'), json_extract(j.v,'\$.from'),
       json_extract(j.v,'\$.to'), json_extract(j.v,'\$.body'), json_extract(j.v,'\$.created_at'),
       json_extract(j.v,'\$.read_at')
FROM (SELECT '$vesc' AS v) j
WHERE json_valid(j.v) AND json_extract(j.v,'\$.id') IS NOT NULL
ON CONFLICT(id) DO UPDATE SET
  team=excluded.team, from_agent=excluded.from_agent, to_agent=excluded.to_agent,
  body=excluded.body, created_at=excluded.created_at, read_at=excluded.read_at;
EOF
      else
        printf "DELETE FROM messages WHERE id='%s';\n" "$kesc" >> "$sqlfile"
      fi
    else # roster
      if [ -n "$v" ]; then
        vesc="$(printf '%s' "$v" | sed "s/'/''/g")"
        cat >> "$sqlfile" <<EOF
INSERT INTO team_members (team, agent, created_at)
SELECT json_extract(j.v,'\$.team'), json_extract(j.v,'\$.agent'),
       COALESCE(json_extract(j.v,'\$.created_at'), strftime('%Y-%m-%dT%H:%M:%SZ','now'))
FROM (SELECT '$vesc' AS v) j
WHERE json_valid(j.v) AND json_extract(j.v,'\$.team') IS NOT NULL
ON CONFLICT(team, agent) DO NOTHING;
EOF
      else
        # Key is "<team>/<agent>"; team names cannot contain "/" (validate.sh).
        team="${k%%/*}"; agent="${k#*/}"
        printf "DELETE FROM team_members WHERE team='%s' AND agent='%s';\n" \
          "$(printf '%s' "$team" | sed "s/'/''/g")" \
          "$(printf '%s' "$agent" | sed "s/'/''/g")" >> "$sqlfile"
      fi
    fi
  done < "$out"

  if [ -n "$last" ]; then
    cat >> "$sqlfile" <<EOF
INSERT INTO kafka_offsets (topic, next_offset) VALUES ('$kind', $(( last + 1 )))
ON CONFLICT(topic) DO UPDATE SET next_offset=excluded.next_offset;
COMMIT;
EOF
    agmsg_sqlite "$db" < "$sqlfile"
  fi
  rm -f "$out" "$sqlfile"
}

# Catch the projection up with the topics. Args narrow the sync (e.g.
# `agmsg_kafka_sync messages` from watch.sh's hot loop); no args = both.
# Best-effort by design at call sites: readers degrade to the stale local
# projection when the broker is unreachable.
agmsg_kafka_sync() {
  _agmsg_kafka_ensure_projection
  if [ $# -eq 0 ]; then
    _agmsg_kafka_sync_topic messages
    _agmsg_kafka_sync_topic roster
  else
    local kind
    for kind in "$@"; do
      _agmsg_kafka_sync_topic "$kind"
    done
  fi
}

# --- CRUD-shaped writes ------------------------------------------------------

# Produce a new message state record. The projection picks it up on the next
# sync (every read path syncs first), so no local write is needed here.
agmsg_kafka_insert_message() {
  local team="$1" from="$2" to="$3" body="$4" id now json
  agmsg_kafka_configured || {
    echo "agmsg kafka: not configured (need kcat on PATH and kafka.brokers config or AGMSG_KAFKA_BROKERS env)" >&2
    return 13
  }
  id="$(agmsg_uuidv7)"
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  # Build the state JSON with sqlite3's json_object so every field is escaped
  # correctly. The body goes through a temp file + readfile() — NOT `.param set`
  # — because dot-commands are line-based: an embedded newline in the body
  # truncates the .param command and the binding silently becomes NULL (the
  # same reason d1.sh ships SQL via readfile). team/from/to use .param; names
  # with control characters are invalid throughout agmsg (lib/validate.sh).
  local tmp path
  tmp="$(mktemp)" || return 13
  printf '%s' "$body" > "$tmp"
  path="$(agmsg_sql_readfile_path "$tmp")"
  json="$(sqlite3 :memory: \
    ".param set :team '$(printf '%s' "$team" | sed "s/'/''/g")'" \
    ".param set :from '$(printf '%s' "$from" | sed "s/'/''/g")'" \
    ".param set :to '$(printf '%s' "$to" | sed "s/'/''/g")'" \
    "SELECT json_object('id','$id','team',:team,'from',:from,'to',:to,'body',CAST(readfile('$path') AS TEXT),'created_at','$now','read_at',NULL);" \
    | tr -d '\r')"
  rm -f "$tmp"
  printf '%s\t%s\n' "$id" "$json" | agmsg_kafka_produce_lines messages
}

# Mark every unread message for (team, agent) read: re-produce each one's full
# state with read_at set, then apply the same update locally so this machine
# is consistent without waiting for the next sync (the consumed-back records
# are identical, so the later UPSERT is a no-op). Assumes the caller (inbox /
# check-inbox) has just synced — it needed to, to display the messages.
agmsg_kafka_mark_read() {
  local team="$1" agent="$2" db now team_sql agent_sql rows
  db="$(agmsg_db_path)"
  [ -f "$db" ] || return 0
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  team_sql="$(printf '%s' "$team" | sed "s/'/''/g")"
  agent_sql="$(printf '%s' "$agent" | sed "s/'/''/g")"
  # One "id<TAB>json" line per unread message — exactly produce_lines' framing.
  rows="$(agmsg_sqlite "$db" "
    SELECT id || char(9) || json_object('id',id,'team',team,'from',from_agent,'to',to_agent,'body',body,'created_at',created_at,'read_at','$now')
    FROM messages WHERE team='$team_sql' AND to_agent='$agent_sql' AND read_at IS NULL;
  ")"
  [ -z "$rows" ] && return 0
  printf '%s\n' "$rows" | agmsg_kafka_produce_lines messages || return 13
  agmsg_sqlite "$db" "UPDATE messages SET read_at='$now' WHERE team='$team_sql' AND to_agent='$agent_sql' AND read_at IS NULL;"
}

# Roster: produce the membership record AND apply it locally right away, so
# `team` on this machine reflects the join/leave without a broker round-trip
# (the consumed-back record is identical — the sync UPSERT is a no-op).
agmsg_kafka_roster_add() {
  local team="$1" agent="$2" now json
  now="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  json="$(sqlite3 :memory: \
    ".param set :team '$(printf '%s' "$team" | sed "s/'/''/g")'" \
    ".param set :agent '$(printf '%s' "$agent" | sed "s/'/''/g")'" \
    "SELECT json_object('team',:team,'agent',:agent,'created_at','$now');" \
    | tr -d '\r')"
  printf '%s/%s\t%s\n' "$team" "$agent" "$json" | agmsg_kafka_produce_lines roster || return 13
  _agmsg_kafka_ensure_projection
  agmsg_sqlite "$(agmsg_db_path)" "INSERT OR IGNORE INTO team_members (team, agent) VALUES ('$(printf '%s' "$team" | sed "s/'/''/g")', '$(printf '%s' "$agent" | sed "s/'/''/g")');" 2>/dev/null || true
}

agmsg_kafka_roster_remove() {
  local team="$1" agent="$2"
  printf '%s/%s\t\n' "$team" "$agent" | agmsg_kafka_produce_lines roster --tombstone || return 13
  agmsg_sqlite "$(agmsg_db_path)" "DELETE FROM team_members WHERE team='$(printf '%s' "$team" | sed "s/'/''/g")' AND agent='$(printf '%s' "$agent" | sed "s/'/''/g")';" 2>/dev/null || true
}

# --- storage_compact: the ADR-0003 retention window --------------------------

# ISO timestamp <days> days ago. GNU date (-d @epoch) and BSD/macOS date
# (-r epoch) both supported.
_agmsg_kafka_cutoff_iso() {
  local epoch
  epoch=$(( $(date +%s) - $1 * 86400 ))
  date -u -r "$epoch" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null \
    || date -u -d "@$epoch" +%Y-%m-%dT%H:%M:%SZ
}

# Tombstone every message older than kafka.retention_days, then delete them
# locally. Log compaction turns the tombstones into physical deletion broker-
# side; other machines apply them on their next sync. delete.retention.ms on
# the topic must exceed the longest machine offline period (see ADR-0003).
agmsg_kafka_compact() {
  local db cutoff ids
  agmsg_kafka_sync messages || true
  db="$(agmsg_db_path)"
  [ -f "$db" ] || return 0
  cutoff="$(_agmsg_kafka_cutoff_iso "$(agmsg_kafka_retention_days)")"
  ids="$(agmsg_sqlite "$db" "SELECT id FROM messages WHERE created_at < '$cutoff';")"
  [ -z "$ids" ] && return 0
  printf '%s\n' "$ids" | sed 's/$/	/' | agmsg_kafka_produce_lines messages --tombstone || return 13
  agmsg_sqlite "$db" "DELETE FROM messages WHERE created_at < '$cutoff';"
}

# Opportunistic daily compact — piggybacked on session-start (ADR-0003
# decision 2). The marker throttles to at most once per 24h per machine.
agmsg_kafka_maybe_compact() {
  local run_dir marker now last
  run_dir="$(agmsg_scripts_dir)/../run"
  marker="$run_dir/.kafka-last-compact"
  if [ -f "$marker" ]; then
    if [ "$(uname)" = "Darwin" ]; then
      last="$(stat -f %m "$marker" 2>/dev/null || echo 0)"
    else
      last="$(stat -c %Y "$marker" 2>/dev/null || echo 0)"
    fi
    now="$(date +%s)"
    [ $(( now - last )) -lt 86400 ] && return 0
  fi
  mkdir -p "$run_dir" 2>/dev/null || true
  touch "$marker" 2>/dev/null || true
  agmsg_kafka_compact
}
