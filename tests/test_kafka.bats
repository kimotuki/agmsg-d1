#!/usr/bin/env bats
# Storage-driver dispatch + Apache Kafka driver (lib/kafka.sh, lib/storage.sh).
#
# These are unit tests: kcat is stubbed with a fake recorder so no broker is
# needed, and projection is exercised directly against the local materialized
# view (no kcat at all). A gated end-to-end test against a real broker lives in
# test_kafka_integration.bats and skips without AGMSG_KAFKA_BROKERS.

load test_helper

setup() {
  setup_test_env
  # The kafka materialized view uses a TEXT id (not the sqlite AUTOINCREMENT),
  # so rebuild the schema under the kafka driver before each test.
  export AGMSG_STORAGE_DRIVER=kafka
  rm -f "$TEST_SKILL_DIR/db/messages.db"
  bash "$SCRIPTS/init-db.sh"
  DB="$TEST_SKILL_DIR/db/messages.db"

  # Fake kcat: records argv (first line) then stdin (rest) to $KCAT_LOG.
  export FAKE_BIN="$TEST_SKILL_DIR/bin"
  mkdir -p "$FAKE_BIN"
  export KCAT_LOG="$TEST_SKILL_DIR/kcat.log"
  cat > "$FAKE_BIN/kcat" <<'EOF'
#!/usr/bin/env bash
{ echo "ARGV: $*"; cat; } >> "$KCAT_LOG"
EOF
  chmod +x "$FAKE_BIN/kcat"
  export PATH="$FAKE_BIN:$PATH"

  export AGMSG_KAFKA_BROKERS="localhost:9092"

  # shellcheck disable=SC1090
  source "$SCRIPTS/lib/storage.sh"
  _agmsg_load_kafka
}

teardown() {
  teardown_test_env
}

# --- driver resolution ---------------------------------------------------

@test "AGMSG_STORAGE_DRIVER=kafka selects the kafka driver" {
  run agmsg_storage_driver
  [ "$output" = "kafka" ]
}

@test "storage.driver=kafka in config selects the driver" {
  unset AGMSG_STORAGE_DRIVER
  "$SCRIPTS/config.sh" set storage.driver kafka
  source "$SCRIPTS/lib/storage.sh"
  run agmsg_storage_driver
  [ "$output" = "kafka" ]
}

# --- config / naming -----------------------------------------------------

@test "topic name is <prefix>.<short>, default prefix agmsg" {
  run agmsg_kafka_topic messages
  [ "$output" = "agmsg.messages" ]
}

@test "kafka.topic_prefix config overrides the topic prefix" {
  export AGMSG_KAFKA_TOPIC_PREFIX=team7
  run agmsg_kafka_topic reads
  [ "$output" = "team7.reads" ]
}

@test "brokers resolve from env over config" {
  "$SCRIPTS/config.sh" set kafka.brokers cfg:9092
  run agmsg_kafka_brokers
  [ "$output" = "localhost:9092" ]   # env wins
}

# --- message id ----------------------------------------------------------

@test "msgid is time-sortable-ish and unique across calls" {
  a="$(agmsg_kafka_msgid)"
  b="$(agmsg_kafka_msgid)"
  [ -n "$a" ] && [ -n "$b" ]
  [ "$a" != "$b" ]
  # format: <digits>-<hex>
  [[ "$a" =~ ^[0-9]+-[0-9a-f]+$ ]]
}

# --- json build / projection roundtrip -----------------------------------

@test "message_json builds valid JSON that projection can read back" {
  json="$(agmsg_kafka_message_json 'id-1' 'teamA' 'alice' 'bob' "hi there" '2026-01-01T00:00:00Z')"
  # valid JSON
  run sqlite_mem "SELECT json_valid('$(printf '%s' "$json" | sed "s/'/''/g")');"
  [ "$output" = "1" ]
  # project into the local view
  agmsg_kafka_project "$DB" "agmsg.messages" "$json"
  run sqlite_mem "$(printf "SELECT from_agent||'/'||to_agent||'/'||body FROM messages WHERE id='id-1';")"
  # assert via the real db
  got="$(sqlite3 "$DB" "SELECT from_agent||'/'||to_agent||'/'||body FROM messages WHERE id='id-1';")"
  [ "$got" = "alice/bob/hi there" ]
}

@test "projection is idempotent — replaying the same message does not duplicate" {
  json="$(agmsg_kafka_message_json 'dup-1' 'teamA' 'a' 'b' 'x' '2026-01-01T00:00:00Z')"
  agmsg_kafka_project "$DB" "agmsg.messages" "$json"
  agmsg_kafka_project "$DB" "agmsg.messages" "$json"
  n="$(sqlite3 "$DB" "SELECT count(*) FROM messages WHERE id='dup-1';")"
  [ "$n" = "1" ]
}

@test "read event projection marks the listed ids read" {
  agmsg_kafka_project "$DB" "agmsg.messages" "$(agmsg_kafka_message_json 'm1' 't' 'a' 'bob' 'one' '2026-01-01T00:00:00Z')"
  agmsg_kafka_project "$DB" "agmsg.messages" "$(agmsg_kafka_message_json 'm2' 't' 'a' 'bob' 'two' '2026-01-01T00:00:01Z')"
  read_json="$(sqlite3 :memory: "SELECT json_object('t','read','team','t','to','bob','read_at','2026-01-01T00:05:00Z','ids',json('[\"m1\"]'));")"
  agmsg_kafka_project "$DB" "agmsg.reads" "$read_json"
  r1="$(sqlite3 "$DB" "SELECT read_at IS NOT NULL FROM messages WHERE id='m1';")"
  r2="$(sqlite3 "$DB" "SELECT read_at IS NULL FROM messages WHERE id='m2';")"
  [ "$r1" = "1" ]
  [ "$r2" = "1" ]
}

@test "roster join then leave projects into and out of team_members" {
  join_json="$(sqlite3 :memory: "SELECT json_object('t','join','team','teamZ','agent','zoe');")"
  agmsg_kafka_project "$DB" "agmsg.roster" "$join_json"
  n1="$(sqlite3 "$DB" "SELECT count(*) FROM team_members WHERE team='teamZ' AND agent='zoe';")"
  [ "$n1" = "1" ]
  leave_json="$(sqlite3 :memory: "SELECT json_object('t','leave','team','teamZ','agent','zoe');")"
  agmsg_kafka_project "$DB" "agmsg.roster" "$leave_json"
  n2="$(sqlite3 "$DB" "SELECT count(*) FROM team_members WHERE team='teamZ' AND agent='zoe';")"
  [ "$n2" = "0" ]
}

@test "message_fields emits the char(31) stream row" {
  json="$(agmsg_kafka_message_json 'fid' 'tm' 'al' 'bo' $'multi\nline' '2026-02-02T02:02:02Z')"
  row="$(agmsg_kafka_message_fields "$json")"
  # split on unit separator and check fields; newline in body became literal \n
  IFS=$'\x1f' read -r id ts team from to body <<< "$row"
  [ "$id" = "fid" ]
  [ "$ts" = "2026-02-02T02:02:02Z" ]
  [ "$team" = "tm" ]
  [ "$from" = "al" ]
  [ "$to" = "bo" ]
  [ "$body" = 'multi\nline' ]
}

# --- produce (fake kcat) -------------------------------------------------

@test "produce sends to the right topic with key and payload" {
  agmsg_kafka_produce messages teamA '{"hello":"world"}'
  grep -q -- "-t agmsg.messages" "$KCAT_LOG"
  grep -q -- "-k teamA" "$KCAT_LOG"
  grep -q -- "-P" "$KCAT_LOG"
  grep -q '{"hello":"world"}' "$KCAT_LOG"
}

@test "emit_message produces to messages and echoes the id" {
  id="$(agmsg_kafka_emit_message teamA alice bob 'hey')"
  [ -n "$id" ]
  grep -q -- "-t agmsg.messages" "$KCAT_LOG"
  # payload carries the fields
  grep -q '"from":"alice"' "$KCAT_LOG"
  grep -q '"to":"bob"' "$KCAT_LOG"
  grep -q '"body":"hey"' "$KCAT_LOG"
}

@test "roster leave produces a t=leave event (carries team/agent)" {
  agmsg_kafka_emit_roster_leave teamA alice
  grep -q -- "-t agmsg.roster" "$KCAT_LOG"
  grep -q '"t":"leave"' "$KCAT_LOG"
  grep -q '"agent":"alice"' "$KCAT_LOG"
}

# --- configured / readiness ---------------------------------------------

@test "configured is true with kcat on PATH and brokers set" {
  run agmsg_kafka_configured
  [ "$status" -eq 0 ]
}

@test "configured is false with no brokers" {
  unset AGMSG_KAFKA_BROKERS
  run agmsg_kafka_configured
  [ "$status" -ne 0 ]
}

@test "storage_ready is true for kafka when configured and the view exists" {
  run agmsg_storage_ready
  [ "$status" -eq 0 ]
}

@test "storage_ready is false for kafka when the local view is missing" {
  rm -f "$DB"
  run agmsg_storage_ready
  [ "$status" -ne 0 ]
}

# --- storage CLI ---------------------------------------------------------

@test "storage list includes the kafka driver" {
  run "$SCRIPTS/storage.sh" list
  echo "$output" | grep -q "kafka —"
}

@test "storage check kafka reports runtime_error/configure when brokers unset" {
  unset AGMSG_KAFKA_BROKERS
  run "$SCRIPTS/storage.sh" check kafka
  [ "$status" -eq 13 ]
  echo "$output" | grep -q '"type":"configure"'
  echo "$output" | grep -q "runtime_error"
}
