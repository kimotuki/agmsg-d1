#!/usr/bin/env bats
# Storage-driver dispatch + Cloudflare D1 driver (lib/d1.sh, lib/storage.sh).
#
# These are unit tests: the HTTP boundary (agmsg_d1_request) is stubbed so no
# network or Cloudflare credentials are needed. A gated integration test that
# talks to a real D1 lives in test_d1_integration.bats and skips without creds.

load test_helper

setup() {
  setup_test_env
  # Source the storage lib from the isolated skill dir so BASH_SOURCE resolves
  # the scripts/config dir to the sandbox, not the developer's checkout.
  # shellcheck disable=SC1090
  source "$SCRIPTS/lib/storage.sh"
}

teardown() {
  teardown_test_env
}

# --- driver resolution ---------------------------------------------------

@test "storage driver defaults to sqlite with no config or env" {
  unset AGMSG_STORAGE_DRIVER
  run agmsg_storage_driver
  [ "$status" -eq 0 ]
  [ "$output" = "sqlite" ]
}

@test "AGMSG_STORAGE_DRIVER env overrides the default" {
  export AGMSG_STORAGE_DRIVER=d1
  run agmsg_storage_driver
  [ "$output" = "d1" ]
}

@test "storage.driver in config.yaml selects the driver" {
  unset AGMSG_STORAGE_DRIVER
  "$SCRIPTS/config.sh" set storage.driver d1
  # re-source so the per-process cache is fresh for this assertion
  source "$SCRIPTS/lib/storage.sh"
  run agmsg_storage_driver
  [ "$output" = "d1" ]
}

# --- storage readiness ---------------------------------------------------

@test "agmsg_storage_ready is true for sqlite once the db exists" {
  unset AGMSG_STORAGE_DRIVER
  # setup_test_env already ran init-db.sh, so messages.db exists
  run agmsg_storage_ready
  [ "$status" -eq 0 ]
}

@test "agmsg_storage_ready is false for d1 when unconfigured" {
  export AGMSG_STORAGE_DRIVER=d1
  unset CLOUDFLARE_API_TOKEN
  run agmsg_storage_ready
  [ "$status" -ne 0 ]
}

@test "agmsg_storage_ready is true for d1 when fully configured" {
  export AGMSG_STORAGE_DRIVER=d1
  export CLOUDFLARE_API_TOKEN=tok
  "$SCRIPTS/config.sh" set d1.account_id acct
  "$SCRIPTS/config.sh" set d1.database_id db
  run agmsg_storage_ready
  [ "$status" -eq 0 ]
}

@test "d1 token falls back to d1.api_token config when env is unset" {
  export AGMSG_STORAGE_DRIVER=d1
  unset CLOUDFLARE_API_TOKEN
  "$SCRIPTS/config.sh" set d1.account_id acct
  "$SCRIPTS/config.sh" set d1.database_id db
  "$SCRIPTS/config.sh" set d1.api_token tok-from-config
  # not ready yet without the token? it IS set in config now → ready
  run agmsg_storage_ready
  [ "$status" -eq 0 ]
  # and agmsg_d1_token resolves to the config value
  run bash -c "source '$SCRIPTS/lib/storage.sh'; _agmsg_load_d1; unset CLOUDFLARE_API_TOKEN; agmsg_d1_token"
  [ "$output" = "tok-from-config" ]
}

@test "d1 token prefers CLOUDFLARE_API_TOKEN env over config" {
  export AGMSG_STORAGE_DRIVER=d1
  "$SCRIPTS/config.sh" set d1.api_token tok-from-config
  run bash -c "source '$SCRIPTS/lib/storage.sh'; _agmsg_load_d1; export CLOUDFLARE_API_TOKEN=tok-from-env; agmsg_d1_token"
  [ "$output" = "tok-from-env" ]
}

# --- D1 response normalization ------------------------------------------
# \u001f is the unit separator (0x1f) the call sites concatenate fields with;
# D1 returns it JSON-escaped and sqlite3's JSON parser decodes it back to the
# raw byte, which is exactly what the IFS=$'\x1f' readers downstream expect.

@test "agmsg_d1_rows projects each result row to its single column value" {
  json='{"result":[{"results":[{"line":"alice\u001fhello\u001f2026-01-01T00:00:00Z"},{"line":"bob\u001fhi\u001f2026-01-01T00:01:00Z"}],"success":true}],"success":true,"errors":[]}'
  run bash -c "source '$SCRIPTS/lib/storage.sh'; source '$SCRIPTS/lib/d1.sh'; printf '%s' '$json' | agmsg_d1_rows"
  [ "$status" -eq 0 ]
  [ "${#lines[@]}" -eq 2 ]
  printf '%s' "$output" | grep -q $'alice\x1fhello\x1f2026-01-01T00:00:00Z'
}

@test "agmsg_d1_rows emits nothing for an empty result set (e.g. INSERT)" {
  json='{"result":[{"results":[],"success":true}],"success":true}'
  run bash -c "source '$SCRIPTS/lib/storage.sh'; source '$SCRIPTS/lib/d1.sh'; printf '%s' '$json' | agmsg_d1_rows"
  [ "$status" -eq 0 ]
  [ -z "$output" ]
}

@test "agmsg_d1_check_success fails and surfaces the API error message" {
  json='{"result":[],"success":false,"errors":[{"code":7500,"message":"no such table: messages"}]}'
  run bash -c "source '$SCRIPTS/lib/storage.sh'; source '$SCRIPTS/lib/d1.sh'; printf '%s' '$json' | agmsg_d1_check_success"
  [ "$status" -ne 0 ]
  echo "$output" | grep -q "no such table"
}

# --- dispatch through agmsg_sqlite --------------------------------------

@test "agmsg_sqlite routes to D1 and normalizes when driver=d1" {
  export AGMSG_STORAGE_DRIVER=d1
  run bash -c "
    source '$SCRIPTS/lib/storage.sh'
    _agmsg_load_d1
    # stub the HTTP boundary with a canned response
    agmsg_d1_request() { printf '%s' '{\"result\":[{\"results\":[{\"v\":\"42\"}],\"success\":true}],\"success\":true}'; }
    agmsg_sqlite '/unused/db/path' 'SELECT 42;'
  "
  [ "$status" -eq 0 ]
  [ "$output" = "42" ]
}

@test "agmsg_sqlite treats PRAGMA as a no-op on D1" {
  export AGMSG_STORAGE_DRIVER=d1
  run bash -c "
    source '$SCRIPTS/lib/storage.sh'
    _agmsg_load_d1
    agmsg_d1_request() { echo 'SHOULD NOT BE CALLED'; return 1; }
    agmsg_sqlite '/unused' 'PRAGMA journal_mode=WAL;'
  "
  [ "$status" -eq 0 ]
  [ -z "$output" ]
}

@test "agmsg_sqlite reads SQL from stdin (heredoc form) on D1" {
  export AGMSG_STORAGE_DRIVER=d1
  run bash -c "
    source '$SCRIPTS/lib/storage.sh'
    _agmsg_load_d1
    agmsg_d1_request() { case \"\$1\" in *CREATE*) printf '%s' '{\"result\":[{\"results\":[],\"success\":true}],\"success\":true}';; *) return 1;; esac; }
    agmsg_sqlite '/unused' <<'SQL'
CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY);
SQL
  "
  [ "$status" -eq 0 ]
}
