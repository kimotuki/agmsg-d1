#!/usr/bin/env bash
set -euo pipefail

# Usage: leave.sh <team> <agent_id>
#
# Removes an agent from a team. Removes the team if empty.

TEAM="${1:?Usage: leave.sh <team> <agent_id>}"
AGENT_ID="${2:?Missing agent_id}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
TEAMS_DIR="$SCRIPT_DIR/../teams"

# Reject team names that would escape teams/ as a path segment (#140).
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib/validate.sh"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib/storage.sh"
agmsg_validate_team_name "$TEAM" || exit 1

TEAM_CONFIG="$TEAMS_DIR/$TEAM/config.json"

if [ ! -f "$TEAM_CONFIG" ]; then
  echo "Team not found: $TEAM"
  exit 1
fi

CONFIG_ESCAPED=$(sed "s/'/''/g" "$TEAM_CONFIG")

# Check if agent exists
EXISTS=$(agmsg_sqlite_mem ".param set :json '$CONFIG_ESCAPED'" \
  "SELECT json_extract(:json, '$.agents.$AGENT_ID');")
if [ -z "$EXISTS" ] || [ "$EXISTS" = "null" ]; then
  echo "Agent $AGENT_ID not in team $TEAM"
  exit 1
fi

# Remove agent
UPDATED=$(agmsg_sqlite_mem ".param set :json '$CONFIG_ESCAPED'" \
  "SELECT json_remove(:json, '$.agents.$AGENT_ID');")

# Check if agents is now empty
AGENT_COUNT=$(agmsg_sqlite_mem \
  "SELECT count(*) FROM json_each(json_extract('$(echo "$UPDATED" | sed "s/'/''/g")', '$.agents'));")

if [ "$AGENT_COUNT" -eq 0 ]; then
  rm -f "$TEAM_CONFIG"
  rmdir "$TEAMS_DIR/$TEAM" 2>/dev/null || true
  echo "Left team $TEAM (team removed — no members left)"
else
  echo "$UPDATED" > "$TEAM_CONFIG"
  echo "Left team $TEAM"
fi

# Drop the agent from the shared roster (team_members) too. leave removes the
# whole agent entry locally, so the shared name should go with it. Best-effort:
# the table may not exist on legacy stores. Note: if the SAME agent name was
# joined from another machine, this also clears it there — distinct machines are
# expected to use distinct agent names (that is the identity model). See docs/d1.md.
DB="$(agmsg_db_path)"
TEAM_SQL=$(printf '%s' "$TEAM" | sed "s/'/''/g")
AGENT_SQL=$(printf '%s' "$AGENT_ID" | sed "s/'/''/g")
agmsg_sqlite "$DB" "DELETE FROM team_members WHERE team='$TEAM_SQL' AND agent='$AGENT_SQL';" 2>/dev/null || true

# Kafka driver: publish the roster leave so other nodes' materialized views drop
# this member too (ADR 0003 decision 6). The local DELETE above is the optimistic
# apply to this node's view.
if [ "$(agmsg_storage_driver)" = "kafka" ]; then
  _agmsg_load_kafka
  agmsg_kafka_emit_roster_leave "$TEAM" "$AGENT_ID" 2>/dev/null || true
fi
