#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib/storage.sh"
DB="$(agmsg_db_path)"
DB_DIR="$(dirname "$DB")"
mkdir -p "$DB_DIR"

# Idempotent and safe to run concurrently. When a leader fans a job out to N
# members against a fresh/override store (see #106), every send.sh races to
# initialize. Running unconditionally with IF NOT EXISTS (rather than guarding
# on the file's existence) means a process that sees the DB file but not yet
# its schema still ends up with a usable table. See #114.

# WAL is a persistent, one-time DB property and only an optimization. Changing
# the journal mode wants exclusive access, so a concurrent set on a brand-new
# DB can return "database is locked" even with a busy_timeout — set it
# best-effort; whichever initializer wins makes it stick for everyone.
agmsg_sqlite "$DB" "PRAGMA journal_mode=WAL;" >/dev/null 2>&1 || true

# Schema. IF NOT EXISTS + the busy_timeout from agmsg_sqlite make a concurrent
# first-time creation a no-op for the losers rather than an "already exists"
# abort.
#
# The messages.id column differs by driver. sqlite/d1 use INTEGER AUTOINCREMENT:
# a single shared database assigns monotonic ids (ADR 0002 decision 3). The
# kafka driver's local store is a per-machine MATERIALIZED VIEW of the shared
# event log — a local autoincrement would diverge across machines and reads
# events could not be correlated by id — so ids are producer-assigned text
# tokens carried in the event (ADR 0003 decision 4) and the id column is TEXT.
# Projection relies on INSERT OR IGNORE by this primary key for idempotency.
if [ "$(agmsg_storage_driver)" = "kafka" ]; then
  agmsg_sqlite "$DB" <<'SQL'
CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  team TEXT NOT NULL,
  from_agent TEXT NOT NULL,
  to_agent TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
  read_at TEXT
);
SQL
else
  agmsg_sqlite "$DB" <<'SQL'
CREATE TABLE IF NOT EXISTS messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  team TEXT NOT NULL,
  from_agent TEXT NOT NULL,
  to_agent TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
  read_at TEXT
);
SQL
fi

agmsg_sqlite "$DB" <<'SQL'

CREATE INDEX IF NOT EXISTS idx_unread ON messages(team, to_agent, read_at) WHERE read_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_history ON messages(team, created_at DESC);

-- Shared team roster (team -> agent names). Lives in the message store so the
-- d1 driver shares it across machines; the per-machine registration detail
-- (agent type + project path) stays in the local teams/<team>/config.json.
-- See ADR 0002 and docs/d1.md (cross-machine roster).
CREATE TABLE IF NOT EXISTS team_members (
  team TEXT NOT NULL,
  agent TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
  PRIMARY KEY (team, agent)
);
SQL
