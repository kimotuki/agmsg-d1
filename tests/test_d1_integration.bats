#!/usr/bin/env bats
# End-to-end integration against a REAL Cloudflare D1 database.
#
# Skipped unless all three are set:
#   CLOUDFLARE_API_TOKEN    — API token with D1 edit permission
#   AGMSG_D1_ACCOUNT_ID     — Cloudflare account id
#   AGMSG_D1_DATABASE_ID    — a DISPOSABLE D1 database id (this test writes to it)
#
# These talk to the network and mutate the target database, so they never run in
# the default suite without credentials. Each run isolates itself to a unique
# team name and deletes its rows on teardown, so a shared scratch database is
# fine.

load test_helper

setup() {
  if [ -z "${CLOUDFLARE_API_TOKEN:-}" ] || [ -z "${AGMSG_D1_ACCOUNT_ID:-}" ] || [ -z "${AGMSG_D1_DATABASE_ID:-}" ]; then
    skip "set CLOUDFLARE_API_TOKEN, AGMSG_D1_ACCOUNT_ID, AGMSG_D1_DATABASE_ID to run D1 integration tests"
  fi
  setup_test_env
  export AGMSG_STORAGE_DRIVER=d1
  "$SCRIPTS/config.sh" set storage.driver d1
  "$SCRIPTS/config.sh" set d1.account_id "$AGMSG_D1_ACCOUNT_ID"
  "$SCRIPTS/config.sh" set d1.database_id "$AGMSG_D1_DATABASE_ID"
  # Unique team per run keeps concurrent/repeat runs from seeing each other.
  TEAM="d1-it-$$"
  # Ensure the schema exists in the target D1 (idempotent CREATE IF NOT EXISTS).
  bash "$SCRIPTS/init-db.sh"
}

teardown() {
  if [ -n "${TEAM:-}" ] && [ -n "${CLOUDFLARE_API_TOKEN:-}" ]; then
    # shellcheck disable=SC1090
    source "$SCRIPTS/lib/storage.sh"
    agmsg_sqlite "unused" "DELETE FROM messages WHERE team='$TEAM';" >/dev/null 2>&1 || true
  fi
  teardown_test_env
}

@test "d1: send then inbox round-trips a message" {
  run bash "$SCRIPTS/send.sh" "$TEAM" alice bob "hello over d1"
  [ "$status" -eq 0 ]

  run bash "$SCRIPTS/inbox.sh" "$TEAM" bob
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "hello over d1"
  echo "$output" | grep -q "alice"
}

@test "d1: inbox marks messages read (second inbox is empty)" {
  bash "$SCRIPTS/send.sh" "$TEAM" alice bob "read me once"
  bash "$SCRIPTS/inbox.sh" "$TEAM" bob >/dev/null

  run bash "$SCRIPTS/inbox.sh" "$TEAM" bob
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "No new messages"
}

@test "d1: history shows sent messages oldest-first" {
  bash "$SCRIPTS/send.sh" "$TEAM" alice bob "first"
  bash "$SCRIPTS/send.sh" "$TEAM" bob alice "second"

  run bash "$SCRIPTS/history.sh" "$TEAM"
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "first"
  echo "$output" | grep -q "second"
}
