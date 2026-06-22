#!/usr/bin/env bash
# d1.sh — Cloudflare D1 storage driver (HTTP REST over curl).
#
# Scope: the storage axis, "d1" driver. Sourced lazily by lib/storage.sh only
# when the active storage driver is "d1" (see agmsg_storage_driver). It speaks
# the SAME SQL the sqlite path uses — D1 is SQLite-compatible — so call sites
# need not change their queries; this file only swaps the *execution* of that
# SQL from a local sqlite3 process to an HTTP request against the D1 REST API.
#
# Why D1: cross-machine messaging. The bundled sqlite driver shares a local
# file between same-machine agents; D1 is a single cloud database that agents
# on different machines write to and read from. See ADR-0002.
#
# Dependencies: curl (effectively always present) and the local sqlite3 the
# default install already requires — sqlite3 is reused here purely as a
# dependency-free JSON parser (json_extract/json_each) to turn D1's JSON
# response back into the unit-separator rows the call sites expect. No jq,
# no wrangler, no Node.
#
# Config (read from config.yaml via config.sh, except the secret token):
#   storage.driver: d1            — selects this driver
#   d1.account_id:  <cf account>  — Cloudflare account id
#   d1.database_id: <d1 db id>    — D1 database id
#   CLOUDFLARE_API_TOKEN          — API token, env var only (never in config)
#
# This file assumes lib/storage.sh has already been sourced: it relies on
# agmsg_scripts_dir and agmsg_sql_readfile_path defined there.

# API base is overridable so tests / self-hosted gateways can redirect it.
AGMSG_D1_API_BASE="${AGMSG_D1_API_BASE:-https://api.cloudflare.com/client/v4}"

# Echo a single d1.<key> config value (account_id | database_id), or empty.
agmsg_d1_config() {
  local key="$1"
  "$(agmsg_scripts_dir)/config.sh" get "d1.$key" "" 2>/dev/null || true
}

# Resolve the API token. Order: CLOUDFLARE_API_TOKEN env > d1.api_token config.
# The env var is preferred (a secret is safer out of a config file), but agent
# runtimes (Claude Code hooks/skills) do not reliably inherit a shell-profile
# export, so a config fallback is what actually makes d1 work unattended. When
# the token lives in config, treat config.yaml as a secret file (chmod 600).
agmsg_d1_token() {
  if [ -n "${CLOUDFLARE_API_TOKEN:-}" ]; then
    printf '%s' "$CLOUDFLARE_API_TOKEN"
  else
    agmsg_d1_config api_token
  fi
}

# True when account id, database id and token are all present. Used by
# agmsg_storage_ready and by the connectivity check in `agmsg storage switch`.
agmsg_d1_configured() {
  [ -n "$(agmsg_d1_config account_id)" ] \
    && [ -n "$(agmsg_d1_config database_id)" ] \
    && [ -n "$(agmsg_d1_token)" ]
}

# Build the JSON request body {"sql":"..."} with correct escaping. Pure bash
# JSON-string escaping is error-prone, so reuse the sqlite3 we already depend on:
# json_object handles all escaping. The SQL is passed via a temp file + readfile
# (mirrors agmsg_sql_readfile_path elsewhere) so no quoting of the SQL itself is
# needed on the command line.
agmsg_d1_json_body() {
  local sql="$1" tmp path
  tmp="$(mktemp)" || return 13
  printf '%s' "$sql" > "$tmp"
  path="$(agmsg_sql_readfile_path "$tmp")"
  sqlite3 :memory: "SELECT json_object('sql', CAST(readfile('$path') AS TEXT));" | tr -d '\r'
  rm -f "$tmp"
}

# POST one SQL string to D1; echo the raw JSON response on stdout. Returns:
#   0  transport ok (HTTP 2xx) — response may still carry a SQL-level error
#   13 runtime_error (missing config, curl missing, or HTTP/transport failure)
agmsg_d1_request() {
  local sql="$1" account database token url body
  if ! command -v curl >/dev/null 2>&1; then
    echo "agmsg d1: curl is required but not found on PATH" >&2
    return 13
  fi
  account="$(agmsg_d1_config account_id)"
  database="$(agmsg_d1_config database_id)"
  token="$(agmsg_d1_token)"
  if [ -z "$account" ] || [ -z "$database" ] || [ -z "$token" ]; then
    echo "agmsg d1: missing config (need d1.account_id, d1.database_id, and CLOUDFLARE_API_TOKEN env or d1.api_token config)" >&2
    return 13
  fi
  url="$AGMSG_D1_API_BASE/accounts/$account/d1/database/$database/query"
  body="$(agmsg_d1_json_body "$sql")"
  curl -fsS -X POST "$url" \
    -H "Authorization: Bearer $token" \
    -H "Content-Type: application/json" \
    --data "$body" \
    || { echo "agmsg d1: request failed ($url)" >&2; return 13; }
}

# Read a D1 JSON response on stdin; exit 0 iff top-level "success" is true.
# On failure, surface the API error messages on stderr and return 13. Uses a
# temp file + readfile rather than readfile('/dev/stdin') for portability across
# sqlite3 builds.
agmsg_d1_check_success() {
  local tmp path ok errs
  tmp="$(mktemp)"; cat > "$tmp"; path="$(agmsg_sql_readfile_path "$tmp")"
  ok="$(sqlite3 :memory: "SELECT json_extract(CAST(readfile('$path') AS TEXT), '\$.success');" | tr -d '\r')"
  if [ "$ok" = "1" ] || [ "$ok" = "true" ]; then
    rm -f "$tmp"
    return 0
  fi
  errs="$(sqlite3 :memory: "SELECT group_concat(json_extract(value,'\$.message'), '; ') FROM json_each(json_extract(CAST(readfile('$path') AS TEXT), '\$.errors'));" 2>/dev/null | tr -d '\r')"
  rm -f "$tmp"
  [ -n "$errs" ] && echo "agmsg d1: API error: $errs" >&2
  return 13
}

# Read a D1 JSON response on stdin; emit one line per result row, each line the
# row's single column value. Call sites that need multiple fields concatenate
# them in SQL with char(31) (as inbox/history/check-inbox already do), so every
# row projects to exactly one column here — which sidesteps any json_each object
# key-order ambiguity. Mirrors the newline-delimited rows sqlite3 would print.
agmsg_d1_rows() {
  local tmp path
  tmp="$(mktemp)"; cat > "$tmp"; path="$(agmsg_sql_readfile_path "$tmp")"
  sqlite3 :memory: "
    SELECT (SELECT je.value FROM json_each(rows.value) je LIMIT 1)
    FROM json_each(
      json_extract(CAST(readfile('$path') AS TEXT), '\$.result[0].results')
    ) AS rows;
  " | tr -d '\r'
  rm -f "$tmp"
}

# Execute SQL against D1 and emit normalized rows. The public entry the storage
# dispatcher calls. Returns the request status; on a SQL-level API error returns
# 13 without emitting rows.
agmsg_d1_query() {
  local sql="$1" resp
  resp="$(agmsg_d1_request "$sql")" || return $?
  printf '%s' "$resp" | agmsg_d1_check_success || return 13
  printf '%s' "$resp" | agmsg_d1_rows
}
