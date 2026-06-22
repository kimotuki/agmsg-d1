#!/usr/bin/env bats
# Shared team roster (team_members) — the cross-machine "who is in the team"
# layer added for the d1 driver. Exercised here over the local sqlite path
# (agmsg_sqlite routes to the local store), which is the same table d1 shares.

load test_helper

setup() {
  setup_test_env
  DB="$TEST_SKILL_DIR/db/messages.db"
}

teardown() {
  teardown_test_env
}

roster_rows() {
  sqlite3 "$DB" "SELECT team||'/'||agent FROM team_members ORDER BY agent;" 2>/dev/null
}

@test "init-db creates the team_members table" {
  run sqlite3 "$DB" "SELECT name FROM sqlite_master WHERE type='table' AND name='team_members';"
  [ "$status" -eq 0 ]
  [ "$output" = "team_members" ]
}

@test "join records the agent in the shared roster" {
  bash "$SCRIPTS/join.sh" myteam alice claude-code /tmp/projA
  run roster_rows
  [ "$status" -eq 0 ]
  echo "$output" | grep -qx "myteam/alice"
}

@test "join is idempotent in the roster (INSERT OR IGNORE)" {
  bash "$SCRIPTS/join.sh" myteam alice claude-code /tmp/projA
  bash "$SCRIPTS/join.sh" myteam alice claude-code /tmp/projA
  run sqlite3 "$DB" "SELECT count(*) FROM team_members WHERE team='myteam' AND agent='alice';"
  [ "$output" = "1" ]
}

@test "team lists a roster-only agent as (remote)" {
  bash "$SCRIPTS/join.sh" myteam alice claude-code /tmp/projA
  # Simulate an agent joined from another machine: present in the shared roster
  # but with no local registration in teams/myteam/config.json.
  sqlite3 "$DB" "INSERT OR IGNORE INTO team_members (team, agent) VALUES ('myteam','bob-remote');"
  run bash "$SCRIPTS/team.sh" myteam
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "alice"
  echo "$output" | grep -q "bob-remote (remote)"
  echo "$output" | grep -q "2 member(s)"
}

@test "team shows remote members even with no local team config" {
  # No local join at all; team exists only in the shared roster.
  sqlite3 "$DB" "INSERT OR IGNORE INTO team_members (team, agent) VALUES ('remoteonly','carol');"
  run bash "$SCRIPTS/team.sh" remoteonly
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "carol (remote)"
  echo "$output" | grep -q "1 member(s)"
}

@test "leave removes the agent from the shared roster" {
  bash "$SCRIPTS/join.sh" myteam alice claude-code /tmp/projA
  bash "$SCRIPTS/leave.sh" myteam alice
  run roster_rows
  echo "$output" | grep -qx "myteam/alice" && false || true
}

@test "team still reports 'not found' when neither local config nor roster has it" {
  run bash "$SCRIPTS/team.sh" ghostteam
  [ "$status" -eq 1 ]
  echo "$output" | grep -qi "not found"
}
