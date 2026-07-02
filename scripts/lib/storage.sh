#!/usr/bin/env bash
# storage.sh — resolve the path to the sqlite message store (messages.db).
#
# Scope: the storage axis only — where messages are persisted. This is NOT a
# storage-driver interface; it just centralizes the path resolution that was
# previously duplicated across the script set.
#
# Resolution order:
#   1. AGMSG_STORAGE_PATH — directory that holds messages.db (env override)
#   2. SKILL_DIR env var  — set by callers before sourcing (sandbox fallback)
#   3. BASH_SOURCE[0]     — derive from this file's own path (standard case)
#
# [seam] A config-file layer is expected to slot in between the env override
# and the built-in default once the storage-driver work lands; the intended
# full order is env > config > default. Keep that logic here so call sites
# stay unchanged.

# Echo the directory that holds (or will hold) the message store.
agmsg_storage_dir() {
  if [ -n "${AGMSG_STORAGE_PATH:-}" ]; then
    # Strip a single trailing slash for a stable join with the filename.
    printf '%s\n' "${AGMSG_STORAGE_PATH%/}"
    return
  fi
  local lib_dir skill_dir
  if [ -n "${BASH_SOURCE[0]:-}" ]; then
    lib_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    skill_dir="$(cd "$lib_dir/../.." && pwd)"
  elif [ -n "${SKILL_DIR:-}" ]; then
    # BASH_SOURCE empty — e.g. Claude Code sandbox runs Bash via pipe/eval
    # so BASH_SOURCE is not populated. Fall back to SKILL_DIR which the
    # calling script resolves from $0 (which IS populated correctly).
    skill_dir="$SKILL_DIR"
  else
    echo "Error: cannot resolve storage dir (BASH_SOURCE and SKILL_DIR both empty)" >&2
    return 1
  fi
  printf '%s\n' "$skill_dir/db"
}

# Echo the full path to the local store. For sqlite this is the message store
# itself; for kafka it is the local read PROJECTION (a disposable cache of the
# topics — deleting it is safe, the next sync rebuilds it from offset 0). The
# kafka projection is a separate file because its schema differs (TEXT UUIDv7
# ids), so switching drivers never mixes the two stores. d1 call sites still
# receive a path but never open it (agmsg_sqlite routes their SQL over HTTP).
agmsg_db_path() {
  if [ "$(agmsg_storage_driver)" = "kafka" ]; then
    printf '%s/kafka-projection.db\n' "$(agmsg_storage_dir)"
  else
    printf '%s/messages.db\n' "$(agmsg_storage_dir)"
  fi
}

# Echo the scripts directory (the one holding dispatch.sh, config.sh, …). The
# storage *driver* selection and the d1 connection details live in config.yaml,
# read via config.sh — which resolves relative to the scripts dir, NOT the
# message-store dir, so an overridden AGMSG_STORAGE_PATH still reads the right
# config. Resolution mirrors agmsg_storage_dir's BASH_SOURCE / SKILL_DIR order.
agmsg_scripts_dir() {
  local lib_dir
  if [ -n "${BASH_SOURCE[0]:-}" ]; then
    lib_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    printf '%s\n' "$(cd "$lib_dir/.." && pwd)"
  elif [ -n "${SKILL_DIR:-}" ]; then
    printf '%s\n' "$SKILL_DIR/scripts"
  else
    echo "Error: cannot resolve scripts dir (BASH_SOURCE and SKILL_DIR both empty)" >&2
    return 1
  fi
}

# Echo the active storage driver: "sqlite" (default) or "d1". Resolution order
# is env override > config.yaml (storage.driver) > built-in default. Cached for
# the lifetime of the process (the escape-flag probe below uses the same
# probe-once pattern) so agmsg_sqlite stays a cheap call.
_AGMSG_STORAGE_DRIVER=
agmsg_storage_driver() {
  if [ -z "$_AGMSG_STORAGE_DRIVER" ]; then
    if [ -n "${AGMSG_STORAGE_DRIVER:-}" ]; then
      _AGMSG_STORAGE_DRIVER="$AGMSG_STORAGE_DRIVER"
    else
      _AGMSG_STORAGE_DRIVER="$("$(agmsg_scripts_dir)/config.sh" get storage.driver sqlite 2>/dev/null || echo sqlite)"
    fi
    [ -n "$_AGMSG_STORAGE_DRIVER" ] || _AGMSG_STORAGE_DRIVER=sqlite
  fi
  printf '%s' "$_AGMSG_STORAGE_DRIVER"
}

# Source the d1 driver lib once, on demand. Kept out of the hot path so the
# default sqlite install never pays for it.
_AGMSG_D1_SOURCED=
_agmsg_load_d1() {
  if [ -z "$_AGMSG_D1_SOURCED" ]; then
    # shellcheck disable=SC1091
    source "$(agmsg_scripts_dir)/lib/d1.sh"
    _AGMSG_D1_SOURCED=1
  fi
}

# Source the kafka driver lib once, on demand (same lazy pattern as d1).
_AGMSG_KAFKA_SOURCED=
_agmsg_load_kafka() {
  if [ -z "$_AGMSG_KAFKA_SOURCED" ]; then
    # shellcheck disable=SC1091
    source "$(agmsg_scripts_dir)/lib/kafka.sh"
    _AGMSG_KAFKA_SOURCED=1
  fi
}

# True when the active store is usable. For sqlite this is "the db file exists";
# for d1 it is "the connection is configured" (the schema is created by
# init-db.sh, the same way an empty sqlite file is). Call sites use this in
# place of a bare `[ -f "$DB" ]` so the "DB not initialized" guard is correct
# regardless of driver.
agmsg_storage_ready() {
  case "$(agmsg_storage_driver)" in
    d1)
      _agmsg_load_d1
      agmsg_d1_configured
      ;;
    kafka)
      _agmsg_load_kafka
      agmsg_kafka_configured
      ;;
    *)
      [ -f "$(agmsg_db_path)" ]
      ;;
  esac
}

# --- CRUD-shaped dispatch (ADR-0003) -----------------------------------------
# The kafka driver cannot ride the SQL seam below (Kafka is not a SQL store),
# so the operations that MUTATE shared state dispatch here instead. Read paths
# keep their SQL — they call agmsg_storage_sync first, which catches the local
# projection up with the topics, then query it like any local sqlite file.
# For sqlite/d1 these helpers run the exact SQL their call sites ran before.

# Catch the read store up with the shared source of truth. No-op for sqlite
# and d1 (their agmsg_sqlite reads ARE the source of truth). Best-effort: an
# unreachable broker degrades reads to the (stale) local projection.
agmsg_storage_sync() {
  if [ "$(agmsg_storage_driver)" = "kafka" ]; then
    _agmsg_load_kafka
    agmsg_kafka_sync "$@" 2>/dev/null || true
  fi
  return 0
}

# Insert one message. Mirrors send.sh's historical INSERT for sqlite/d1
# (body escaped, team/agent names taken as-is like every other call site).
agmsg_storage_insert_message() {
  local team="$1" from="$2" to="$3" body="$4"
  if [ "$(agmsg_storage_driver)" = "kafka" ]; then
    _agmsg_load_kafka
    agmsg_kafka_insert_message "$team" "$from" "$to" "$body"
  else
    agmsg_sqlite "$(agmsg_db_path)" "INSERT INTO messages (team, from_agent, to_agent, body) VALUES ('$team', '$from', '$to', '$(printf '%s' "$body" | sed "s/'/''/g")');"
  fi
}

# Mark all currently-unread messages for (team, agent) read.
agmsg_storage_mark_read() {
  local team="$1" agent="$2"
  if [ "$(agmsg_storage_driver)" = "kafka" ]; then
    _agmsg_load_kafka
    agmsg_kafka_mark_read "$team" "$agent"
  else
    agmsg_sqlite "$(agmsg_db_path)" "UPDATE messages SET read_at=strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE team='$team' AND to_agent='$agent' AND read_at IS NULL;"
  fi
}

# Shared roster (team_members) add/remove.
agmsg_storage_roster_add() {
  local team_sql agent_sql
  if [ "$(agmsg_storage_driver)" = "kafka" ]; then
    _agmsg_load_kafka
    agmsg_kafka_roster_add "$1" "$2"
  else
    team_sql="$(printf '%s' "$1" | sed "s/'/''/g")"
    agent_sql="$(printf '%s' "$2" | sed "s/'/''/g")"
    agmsg_sqlite "$(agmsg_db_path)" "INSERT OR IGNORE INTO team_members (team, agent) VALUES ('$team_sql', '$agent_sql');"
  fi
}

agmsg_storage_roster_remove() {
  local team_sql agent_sql
  if [ "$(agmsg_storage_driver)" = "kafka" ]; then
    _agmsg_load_kafka
    agmsg_kafka_roster_remove "$1" "$2"
  else
    team_sql="$(printf '%s' "$1" | sed "s/'/''/g")"
    agent_sql="$(printf '%s' "$2" | sed "s/'/''/g")"
    agmsg_sqlite "$(agmsg_db_path)" "DELETE FROM team_members WHERE team='$team_sql' AND agent='$agent_sql';"
  fi
}

# Run sqlite3 against the message store with a busy_timeout, so a writer that
# finds the DB locked WAITS for it instead of failing immediately with
# SQLITE_BUSY. WAL (set at init) lets readers and a single writer coexist, but
# concurrent writers still serialize; with the default busy_timeout=0 a leader
# fanning a job out to N members would lose all but one write — and silently,
# since the failed sends just exit non-zero. All DB-backed call sites go through
# this wrapper. In-memory JSON parsing (`sqlite3 :memory:`) does not need it —
# it has no file lock to contend for. Override the timeout via
# $AGMSG_BUSY_TIMEOUT (milliseconds). See #114.
#
# Uses the `.timeout` dot-command rather than `PRAGMA busy_timeout=N`: the
# PRAGMA returns its value as a row, which sqlite3 would print to stdout and
# corrupt every SELECT's output (and the watch stream). `.timeout` sets the
# same busy timeout silently.
# sqlite3 >= 3.50 renders control bytes in CLI output using caret notation —
# the char(31) record separator becomes the two literal chars "^_", and a CR
# becomes "^M". That breaks the `IFS=$'\x1f' read` field splitting in
# inbox/check-inbox/history and the monitor watch stream (#102), the same
# sqlite3 >= 3.50 escaping behaviour behind #143. `-escape off` restores the
# raw bytes. Older sqlite3 (< 3.50) doesn't know the option (and emits raw bytes
# anyway), so probe once and only pass the flag when the build accepts it.
_AGMSG_ESCAPE_FLAG=
_AGMSG_ESCAPE_PROBED=
_agmsg_escape_flag() {
  if [ -z "$_AGMSG_ESCAPE_PROBED" ]; then
    _AGMSG_ESCAPE_PROBED=1
    if sqlite3 -escape off :memory: "SELECT 1;" >/dev/null 2>&1; then
      _AGMSG_ESCAPE_FLAG="-escape off"
    fi
  fi
  printf '%s' "$_AGMSG_ESCAPE_FLAG"
}

# Pull the SQL text out of an agmsg_sqlite-style argument list for the d1 path.
# Call sites invoke agmsg_sqlite in three shapes:
#   agmsg_sqlite "$DB" "$SQL"                 — db path + SQL
#   agmsg_sqlite "$DB" <<'SQL' … SQL          — db path + SQL on stdin
#   agmsg_sqlite -separator $'\x1f' "$DB" …   — leading sqlite3 flag(s)
# The db path and any sqlite3 CLI flags are meaningless to D1, so skip them and
# return just the SQL (reading stdin when no SQL argument was passed).
_agmsg_extract_sql() {
  while [ $# -gt 0 ]; do
    case "$1" in
      # value-taking sqlite3 flags used (or plausibly used) by call sites
      -separator|-cmd|-init|-nullvalue|-newline|-escape) shift 2 || shift; continue ;;
      -*) shift; continue ;;            # any other boolean flag
      *) break ;;                        # first non-flag is the db path
    esac
  done
  if [ $# -ge 2 ]; then
    shift                                # drop the db path
    printf '%s' "$*"
  else
    cat                                  # db path only → SQL arrives on stdin
  fi
}

agmsg_sqlite() {
  if [ "$(agmsg_storage_driver)" = "d1" ]; then
    _agmsg_load_d1
    local sql
    sql="$(_agmsg_extract_sql "$@")"
    # PRAGMA / journal-mode tuning is a no-op on a managed D1 database.
    case "$sql" in
      [Pp][Rr][Aa][Gg][Mm][Aa]*) return 0 ;;
    esac
    agmsg_d1_query "$sql"
    return $?
  fi
  # shellcheck disable=SC2046  # intentional split: "-escape off" → two args, or none
  sqlite3 $(_agmsg_escape_flag) -cmd ".timeout ${AGMSG_BUSY_TIMEOUT:-5000}" "$@"
}

# In-memory sqlite for JSON parsing / scalar lookups whose stdout is captured in
# a command substitution ($(...)). On Windows, sqlite3.exe writes stdout in text
# mode and turns every \n into \r\n; command substitution strips the trailing \n
# but keeps the \r, so a captured "1" becomes "1\r" and string / integer
# comparisons silently fail — hooks don't get written, counts misparse, etc.
# (#130). Strip the CR; it is never a meaningful byte in a JSON or scalar result.
# No busy_timeout (a :memory: db has no file lock) and no escape flag (these
# call sites parse JSON/scalars, not the control-byte message stream).
agmsg_sqlite_mem() {
  sqlite3 :memory: "$@" | tr -d '\r'
}

# Turn a filesystem path into a form sqlite3's readfile() can open, then escape
# it as a SQL string literal. On Windows, sqlite3.exe is a native binary that
# can't open a Git Bash path like /d/a/agmsg/x.json — readfile() returns NULL
# and the surrounding json parse silently yields no rows. cygpath -w converts to
# the native D:\a\agmsg\x.json form first. No-op off Windows (cygpath absent).
# Mirrors delivery.sh's sql_readfile_path for the registry readfile() sites.
agmsg_sql_readfile_path() {
  local path="$1"
  if command -v cygpath >/dev/null 2>&1; then
    path=$(cygpath -w "$path" 2>/dev/null || printf '%s' "$path")
  fi
  printf '%s' "$path" | sed "s/'/''/g"
}
