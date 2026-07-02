#!/usr/bin/env bash
set -euo pipefail

# Usage: inbox.sh <team> <agent_id> [--quiet]
# Shows unread messages and marks them as read.
# --quiet: only output if there are unread messages (for hooks)

TEAM="${1:?Usage: inbox.sh <team> <agent_id> [--quiet]}"
AGENT="${2:?Missing agent_id}"
QUIET=false
if [ "${3:-}" = "--quiet" ]; then
  QUIET=true
fi

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
source "$SCRIPT_DIR/lib/storage.sh"
DB="$(agmsg_db_path)"

if ! agmsg_storage_ready; then
  if [ "$QUIET" = true ]; then exit 0; fi
  echo "No messages (DB not initialized)"
  exit 0
fi

# Get unread messages — escape newlines/tabs in body to keep one record per line
UNREAD=$(agmsg_sqlite "$DB" "
  SELECT from_agent || char(31) || replace(replace(body, char(10), '\n'), char(9), '\t') || char(31) || created_at
  FROM messages WHERE team='$TEAM' AND to_agent='$AGENT' AND read_at IS NULL
  ORDER BY created_at ASC;
")

if [ -z "$UNREAD" ]; then
  if [ "$QUIET" = true ]; then exit 0; fi
  echo "No new messages."
  exit 0
fi

# Display
COUNT=$(echo "$UNREAD" | wc -l | tr -d ' ')
echo "$COUNT new message(s):"
echo ""
while IFS=$'\x1f' read -r from body ts; do
  echo "  [$ts] $from: $body"
done <<< "$UNREAD"
echo ""

# Mark as read (non-fatal — may fail in sandboxed environments).
#
# Kafka driver (ADR 0003 decision 2): "read" is an appended fact, not a row
# update, so publish a read event carrying the ids just displayed BEFORE the
# local apply (once read_at is set they no longer match "read_at IS NULL"). The
# local UPDATE below then optimistically reflects it in this node's view; the
# event lets other nodes converge.
if [ "$(agmsg_storage_driver)" = "kafka" ]; then
  _agmsg_load_kafka
  _ids=()
  while IFS= read -r _id; do [ -n "$_id" ] && _ids+=("$_id"); done < <(
    agmsg_sqlite "$DB" "SELECT id FROM messages WHERE team='$TEAM' AND to_agent='$AGENT' AND read_at IS NULL;" 2>/dev/null || true)
  if [ ${#_ids[@]} -gt 0 ]; then
    agmsg_kafka_emit_read "$TEAM" "$AGENT" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${_ids[@]}" 2>/dev/null || true
  fi
fi
agmsg_sqlite "$DB" "UPDATE messages SET read_at=strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE team='$TEAM' AND to_agent='$AGENT' AND read_at IS NULL;" 2>/dev/null || true
