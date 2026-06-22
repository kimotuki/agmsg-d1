#!/usr/bin/env bats
# `agmsg storage` CLI (scripts/storage.sh): show / list / switch / check.
# No network: the d1 happy-path switch needs connectivity and is covered by
# test_d1_integration.bats; here we exercise the show/list output and the
# guard paths (unconfigured d1 must not switch).

load test_helper

setup() {
  setup_test_env
  unset AGMSG_STORAGE_DRIVER
  unset CLOUDFLARE_API_TOKEN
}

teardown() {
  teardown_test_env
}

@test "storage show reports sqlite by default" {
  run bash "$SCRIPTS/storage.sh" show
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "Active storage driver: sqlite"
}

@test "storage list marks the active driver and lists both" {
  run bash "$SCRIPTS/storage.sh" list
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "sqlite"
  echo "$output" | grep -q "d1"
  # active sqlite is marked with a leading '*'
  echo "$output" | grep -q '^\* sqlite'
}

@test "storage switch sqlite succeeds (no deps)" {
  run bash "$SCRIPTS/storage.sh" switch sqlite
  [ "$status" -eq 0 ]
  echo "$output" | grep -q "Switched active storage driver to: sqlite"
}

@test "storage switch d1 without config does NOT switch and emits a directive" {
  run bash "$SCRIPTS/storage.sh" switch d1
  [ "$status" -ne 0 ]
  echo "$output" | grep -q "AGMSG-DIRECTIVE:"
  echo "$output" | grep -q '"type":"configure"'
  # config.yaml must still resolve to sqlite afterwards
  run bash "$SCRIPTS/storage.sh" show
  echo "$output" | grep -q "sqlite"
}

@test "storage check d1 reports runtime_error and emits a directive when unconfigured" {
  run bash "$SCRIPTS/storage.sh" check d1
  [ "$status" -eq 13 ]
  echo "$output" | grep -q "runtime_error"
  # check must surface the config-guidance directive, like switch does
  echo "$output" | grep -q "AGMSG-DIRECTIVE:"
  echo "$output" | grep -q '"type":"configure"'
}

@test "storage switch rejects an unknown driver" {
  run bash "$SCRIPTS/storage.sh" switch nosuchdriver
  [ "$status" -ne 0 ]
  echo "$output" | grep -qi "unknown driver"
}
