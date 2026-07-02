#!/usr/bin/env bats
# End-to-end Kafka driver test against a REAL broker. Skips unless
# AGMSG_KAFKA_BROKERS points at a reachable Kafka (and kcat is installed).
#
# Each run isolates itself to a unique topic prefix so a shared scratch broker
# is safe. Auto-created topics are NOT deleted on teardown (kcat cannot delete
# topics); the unique prefix keeps runs from colliding. Point this at a
# DISPOSABLE broker.
#
#   export AGMSG_KAFKA_BROKERS=localhost:9092
#   bats tests/test_kafka_integration.bats

load test_helper

setup() {
  if [ -z "${AGMSG_KAFKA_BROKERS:-}" ]; then
    skip "set AGMSG_KAFKA_BROKERS to run the kafka integration test"
  fi
  if ! command -v kcat >/dev/null 2>&1 && ! command -v kafkacat >/dev/null 2>&1; then
    skip "kcat/kafkacat not installed"
  fi
  setup_test_env
  export AGMSG_STORAGE_DRIVER=kafka
  export AGMSG_KAFKA_TOPIC_PREFIX="agmsgit-$$-${RANDOM}"
  rm -f "$TEST_SKILL_DIR/db/messages.db"
  bash "$SCRIPTS/init-db.sh"
  DB="$TEST_SKILL_DIR/db/messages.db"
  # shellcheck disable=SC1090
  source "$SCRIPTS/lib/storage.sh"
  _agmsg_load_kafka
}

teardown() {
  teardown_test_env
}

@test "connectivity probe succeeds against the configured broker" {
  run agmsg_kafka_probe
  [ "$status" -eq 0 ]
}

@test "produced message round-trips through catch-up projection" {
  id="$(agmsg_kafka_emit_message teamRT alice bob 'roundtrip body')"
  [ -n "$id" ]

  # Catch-up may race the just-produced record reaching the log end; retry.
  got=""
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    while IFS=$'\t' read -r _t _payload; do
      [ -z "$_t" ] && continue
      agmsg_kafka_project "$DB" "$_t" "$_payload" >/dev/null 2>&1 || true
    done < <(agmsg_kafka_consume_catchup || true)
    got="$(sqlite3 "$DB" "SELECT body FROM messages WHERE id='$id';")"
    [ -n "$got" ] && break
    sleep 1
  done
  [ "$got" = "roundtrip body" ]
}

@test "read event round-trips and marks the message read" {
  id="$(agmsg_kafka_emit_message teamRT carol dave 'to be read')"
  agmsg_kafka_emit_read teamRT dave "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$id"

  read_at=""
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    while IFS=$'\t' read -r _t _payload; do
      [ -z "$_t" ] && continue
      agmsg_kafka_project "$DB" "$_t" "$_payload" >/dev/null 2>&1 || true
    done < <(agmsg_kafka_consume_catchup || true)
    read_at="$(sqlite3 "$DB" "SELECT read_at FROM messages WHERE id='$id';")"
    [ -n "$read_at" ] && break
    sleep 1
  done
  [ -n "$read_at" ]
}
