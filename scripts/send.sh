#!/usr/bin/env bash
set -euo pipefail

# Usage: send.sh <team> <from> <to> <message>

TEAM="${1:?Usage: send.sh <team> <from> <to> <message>}"
FROM="${2:?Missing from agent}"
TO="${3:?Missing to agent}"
BODY="${4:?Missing message body}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib/storage.sh"

agmsg_storage_ready || bash "$SCRIPT_DIR/init-db.sh" >/dev/null

# Retry once after ensuring the schema. Under a concurrent first-write fan-out
# (leader → N members against a fresh/override store), one process can see the
# DB file exist before the winning initializer has finished creating the table,
# so its INSERT would hit "no such table". init-db.sh is idempotent + uses the
# busy_timeout, so re-running it waits for the schema, then the INSERT lands.
# See #114. (With the kafka driver the insert is a topic produce — no schema
# race — but the retry is harmless and covers a transient broker hiccup.)
if ! agmsg_storage_insert_message "$TEAM" "$FROM" "$TO" "$BODY" 2>/dev/null; then
  bash "$SCRIPT_DIR/init-db.sh" >/dev/null
  agmsg_storage_insert_message "$TEAM" "$FROM" "$TO" "$BODY"
fi

echo "Sent to $TO in team $TEAM"
