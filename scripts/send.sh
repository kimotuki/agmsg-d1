#!/usr/bin/env bash
set -euo pipefail

# Usage: send.sh <team> <from> <to> <message>

TEAM="${1:?Usage: send.sh <team> <from> <to> <message>}"
FROM="${2:?Missing from agent}"
TO="${3:?Missing to agent}"
BODY="${4:?Missing message body}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib/storage.sh"
DB="$(agmsg_db_path)"

# Kafka driver (event sourcing, ADR 0003): the send is a PRODUCE to the
# <prefix>.messages topic — Kafka is the source of truth. The producer assigns
# the message id (decision 4); we then optimistically apply the same row to the
# local materialized view so the sender's own history/inbox reflects it without
# waiting for the consume round-trip (read-your-writes). The later projection of
# our own event is a no-op thanks to INSERT OR IGNORE by id.
if [ "$(agmsg_storage_driver)" = "kafka" ]; then
  _agmsg_load_kafka
  MSG_ID="$(agmsg_kafka_emit_message "$TEAM" "$FROM" "$TO" "$BODY")" || {
    echo "agmsg send: kafka produce failed; message NOT sent" >&2
    exit 13
  }
  # Optimistic local apply — best-effort; the watcher's projection will land
  # the row anyway if this fails (e.g. local view not initialized yet).
  [ -f "$DB" ] || bash "$SCRIPT_DIR/init-db.sh" >/dev/null 2>&1 || true
  CREATED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  agmsg_sqlite "$DB" "INSERT OR IGNORE INTO messages (id, team, from_agent, to_agent, body, created_at)
    VALUES ('$MSG_ID', '$(echo "$TEAM" | sed "s/'/''/g")', '$(echo "$FROM" | sed "s/'/''/g")',
            '$(echo "$TO" | sed "s/'/''/g")', '$(echo "$BODY" | sed "s/'/''/g")', '$CREATED');" 2>/dev/null || true
  echo "Sent to $TO in team $TEAM"
  exit 0
fi

agmsg_storage_ready || bash "$SCRIPT_DIR/init-db.sh" >/dev/null

INSERT="INSERT INTO messages (team, from_agent, to_agent, body) VALUES ('$TEAM', '$FROM', '$TO', '$(echo "$BODY" | sed "s/'/''/g")');"

# Retry once after ensuring the schema. Under a concurrent first-write fan-out
# (leader → N members against a fresh/override store), one process can see the
# DB file exist before the winning initializer has finished creating the table,
# so its INSERT would hit "no such table". init-db.sh is idempotent + uses the
# busy_timeout, so re-running it waits for the schema, then the INSERT lands.
# See #114.
if ! agmsg_sqlite "$DB" "$INSERT" 2>/dev/null; then
  bash "$SCRIPT_DIR/init-db.sh" >/dev/null
  agmsg_sqlite "$DB" "$INSERT"
fi

echo "Sent to $TO in team $TEAM"
