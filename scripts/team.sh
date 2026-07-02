#!/usr/bin/env bash
set -euo pipefail

# Usage: team.sh <team>
# Shows team members.

TEAM="${1:?Usage: team.sh <team>}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# Reject team names that would escape teams/ as a path segment (#140).
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib/validate.sh"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib/storage.sh"
agmsg_validate_team_name "$TEAM" || exit 1

CONFIG="$SCRIPT_DIR/../teams/$TEAM/config.json"

# Shared roster (team_members): with the d1/kafka drivers this lists agents
# joined from every machine; with sqlite it mirrors the local joins. Agents that
# appear here but are NOT registered on THIS machine are shown as "(remote)".
# Best-effort — the table may be absent on a legacy store.
agmsg_storage_sync roster
TEAM_SQL=$(printf '%s' "$TEAM" | sed "s/'/''/g")
ROSTER=$(agmsg_sqlite "$(agmsg_db_path)" \
  "SELECT agent FROM team_members WHERE team='$TEAM_SQL' ORDER BY agent;" 2>/dev/null || true)

if [ ! -f "$CONFIG" ] && [ -z "$ROSTER" ]; then
  echo "Team not found: $TEAM"
  exit 1
fi

echo "Team: $TEAM"
echo ""

COUNT=0
LOCAL_NAMES=""
if [ -f "$CONFIG" ]; then
  while IFS='	' read -r name types project registrations; do
    [ -z "$name" ] && continue
    if [ "${registrations:-0}" -gt 1 ]; then
      echo "  $name ($types) — $project (+$((registrations - 1)) more)"
    else
      echo "  $name ($types) — $project"
    fi
    LOCAL_NAMES="${LOCAL_NAMES}${name}"$'\n'
    COUNT=$((COUNT + 1))
  # tr -d '\r': sqlite3.exe on Windows emits CRLF rows; the trailing CR would make
  # the `registrations` field "N\r" and trip the integer test in the loop (#130).
  done < <(sqlite3 -separator '	' :memory: \
    ".param set :json '$(sed "s/'/''/g" "$CONFIG")'" \
    "WITH agents AS (
       SELECT
         key AS name,
         CASE
           WHEN json_type(json_extract(value, '$.registrations')) = 'array' THEN json_extract(value, '$.registrations')
           ELSE json_array(json_object('type', json_extract(value, '$.type'), 'project', json_extract(value, '$.project')))
         END AS registrations
       FROM json_each(json_extract(:json, '$.agents'))
     )
     SELECT
       name,
       group_concat(DISTINCT json_extract(r.value, '$.type')),
       COALESCE((
         SELECT json_extract(r2.value, '$.project')
         FROM json_each(agents.registrations) AS r2
         ORDER BY CAST(r2.key AS INTEGER) DESC
         LIMIT 1
       ), '?'),
       json_array_length(registrations)
     FROM agents, json_each(agents.registrations) AS r
     GROUP BY name, registrations;" | tr -d '\r')
fi

# Roster members not registered on this machine → show as remote.
if [ -n "$ROSTER" ]; then
  while IFS= read -r rname; do
    [ -z "$rname" ] && continue
    if ! printf '%s' "$LOCAL_NAMES" | grep -qxF "$rname"; then
      echo "  $rname (remote)"
      COUNT=$((COUNT + 1))
    fi
  done <<< "$ROSTER"
fi

echo ""
echo "$COUNT member(s)"
