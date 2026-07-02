#!/usr/bin/env bats
# Apache Kafka storage driver (lib/kafka.sh, lib/storage.sh dispatch). ADR-0003.
#
# These are unit tests: kcat is replaced by a PATH stub that spools produced
# records to a file and serves consumes from it (per-topic offsets), so no
# broker is needed. The stub mirrors the exact kcat invocations the driver
# makes: -P -K'\t' [-Z] for produce, -C -o <off> -e for consume, -L for
# metadata.

load test_helper

setup() {
  setup_test_env
  export AGMSG_STORAGE_DRIVER=kafka
  export AGMSG_KAFKA_BROKERS=stub:9092
  export KCAT_SPOOL="$TEST_SKILL_DIR/kafka-spool"
  : > "$KCAT_SPOOL"

  # kcat stub. Spool line format: topic<TAB>key<TAB>value (empty value = tombstone).
  mkdir -p "$TEST_SKILL_DIR/bin"
  cat > "$TEST_SKILL_DIR/bin/kcat" <<'STUB'
#!/usr/bin/env bash
# Minimal kcat stand-in for tests. Understands the subset lib/kafka.sh uses.
SPOOL="${KCAT_SPOOL:?}"
mode="" topic="" offset=0
while [ $# -gt 0 ]; do
  case "$1" in
    -P) mode=P; shift ;;
    -C) mode=C; shift ;;
    -L) mode=L; shift ;;
    -t) topic="$2"; shift 2 ;;
    -o) offset="$2"; shift 2 ;;
    -b|-K|-p|-f|-m|-X) shift 2 ;;
    -Z|-e|-q) shift ;;
    *) shift ;;
  esac
done
case "$mode" in
  P)
    while IFS=$'\t' read -r k v; do
      [ -z "$k" ] && continue
      printf '%s\t%s\t%s\n' "$topic" "$k" "$v" >> "$SPOOL"
    done
    ;;
  C)
    awk -F'\t' -v t="$topic" -v o="$offset" '
      $1 == t { if (i >= o) printf "%d\t%s\t%s\n", i, $2, $3; i++ }
    ' "$SPOOL"
    ;;
  L)
    for t in ${KCAT_TOPICS:-agmsg.messages agmsg.roster}; do
      printf '  topic "%s" with %s partitions:\n' "$t" "${KCAT_PARTITIONS:-1}"
    done
    ;;
esac
STUB
  chmod +x "$TEST_SKILL_DIR/bin/kcat"
  export PATH="$TEST_SKILL_DIR/bin:$PATH"

  # shellcheck disable=SC1090
  source "$SCRIPTS/lib/storage.sh"
}

teardown() {
  teardown_test_env
}

# Seed the spool as if another machine produced a message state record.
seed_message() { # id team from to body [read_at]
  local read_at="null"
  [ -n "${6:-}" ] && read_at="\"$6\""
  printf 'agmsg.messages\t%s\t{"id":"%s","team":"%s","from":"%s","to":"%s","body":"%s","created_at":"2026-07-01T00:00:00Z","read_at":%s}\n' \
    "$1" "$1" "$2" "$3" "$4" "$5" "$read_at" >> "$KCAT_SPOOL"
}

# --- driver resolution / readiness ----------------------------------------

@test "kafka driver selected via env; db path is the projection file" {
  run agmsg_storage_driver
  [ "$output" = "kafka" ]
  run agmsg_db_path
  [[ "$output" == */kafka-projection.db ]]
}

@test "storage_ready false without brokers, true with brokers + kcat" {
  unset AGMSG_KAFKA_BROKERS
  run agmsg_storage_ready
  [ "$status" -ne 0 ]
  export AGMSG_KAFKA_BROKERS=stub:9092
  run agmsg_storage_ready
  [ "$status" -eq 0 ]
}

@test "init-db creates the projection schema (TEXT ids + kafka_offsets)" {
  bash "$SCRIPTS/init-db.sh"
  DB="$TEST_SKILL_DIR/db/kafka-projection.db"
  [ -f "$DB" ]
  type="$(sqlite3 "$DB" "SELECT type FROM pragma_table_info('messages') WHERE name='id';" | tr -d '\r')"
  [ "$type" = "TEXT" ]
  n="$(sqlite3 "$DB" "SELECT count(*) FROM sqlite_master WHERE name='kafka_offsets';" | tr -d '\r')"
  [ "$n" = "1" ]
}

@test "uuidv7 has version 7 and variant bits" {
  source "$SCRIPTS/lib/kafka.sh"
  id="$(agmsg_uuidv7)"
  [[ "$id" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$ ]]
}

# --- send: produce to the messages topic -----------------------------------

@test "send produces a full-state record keyed by a UUIDv7 id" {
  run bash "$SCRIPTS/send.sh" myteam alice bob "hello kafka"
  [ "$status" -eq 0 ]
  [[ "$output" == *"Sent to bob"* ]]
  line="$(grep $'^agmsg.messages\t' "$KCAT_SPOOL")"
  [ -n "$line" ]
  key="$(printf '%s' "$line" | cut -f2)"
  val="$(printf '%s' "$line" | cut -f3)"
  [[ "$key" =~ ^[0-9a-f]{8}- ]]
  [ "$(sqlite_mem "SELECT json_extract('$val','\$.body');")" = "hello kafka" ]
  [ "$(sqlite_mem "SELECT json_extract('$val','\$.id');")" = "$key" ]
  [ "$(sqlite_mem "SELECT json_extract('$val','\$.read_at');")" = "" ]
}

@test "send fails loudly when kafka is unconfigured" {
  unset AGMSG_KAFKA_BROKERS
  run bash "$SCRIPTS/send.sh" myteam alice bob "hello"
  [ "$status" -ne 0 ]
}

@test "send round-trips quotes and newlines through JSON" {
  run bash "$SCRIPTS/send.sh" myteam alice bob "line1
line2 with 'quote'"
  [ "$status" -eq 0 ]
  run bash "$SCRIPTS/inbox.sh" myteam bob
  [ "$status" -eq 0 ]
  [[ "$output" == *"line1\nline2 with 'quote'"* ]]
}

# --- sync + inbox -----------------------------------------------------------

@test "inbox syncs remote records from the topic and marks them read via re-produce" {
  seed_message id-1 myteam alice bob "first"
  seed_message id-2 myteam alice bob "second"
  run bash "$SCRIPTS/inbox.sh" myteam bob
  [ "$status" -eq 0 ]
  [[ "$output" == *"2 new message(s):"* ]]
  [[ "$output" == *"first"* ]]
  [[ "$output" == *"second"* ]]
  # read marks were produced back to the topic with read_at set
  reads="$(awk -F'\t' '$1=="agmsg.messages" && $3 ~ /"read_at":"20/' "$KCAT_SPOOL" | wc -l | tr -d ' ')"
  [ "$reads" = "2" ]
  # and a second inbox shows nothing
  run bash "$SCRIPTS/inbox.sh" myteam bob
  [[ "$output" == *"No new messages."* ]]
}

@test "sync advances the stored offset (idempotent re-run)" {
  seed_message id-1 myteam alice bob "first"
  bash "$SCRIPTS/inbox.sh" myteam bob >/dev/null
  DB="$TEST_SKILL_DIR/db/kafka-projection.db"
  off1="$(sqlite3 "$DB" "SELECT next_offset FROM kafka_offsets WHERE topic='messages';" | tr -d '\r')"
  # first message + its read-mark re-produce = 2 records consumed on the NEXT sync
  run bash "$SCRIPTS/history.sh" myteam
  [ "$status" -eq 0 ]
  off2="$(sqlite3 "$DB" "SELECT next_offset FROM kafka_offsets WHERE topic='messages';" | tr -d '\r')"
  [ "$off2" -ge "$off1" ]
  n="$(sqlite3 "$DB" "SELECT count(*) FROM messages;" | tr -d '\r')"
  [ "$n" = "1" ]
}

@test "a read-state record from another machine updates, not duplicates" {
  seed_message id-1 myteam alice bob "first"
  bash "$SCRIPTS/history.sh" myteam >/dev/null   # sync in
  seed_message id-1 myteam alice bob "first" "2026-07-01T01:00:00Z"
  run bash "$SCRIPTS/history.sh" myteam
  [ "$status" -eq 0 ]
  DB="$TEST_SKILL_DIR/db/kafka-projection.db"
  n="$(sqlite3 "$DB" "SELECT count(*) FROM messages;" | tr -d '\r')"
  [ "$n" = "1" ]
  read_at="$(sqlite3 "$DB" "SELECT read_at FROM messages WHERE id='id-1';" | tr -d '\r')"
  [ "$read_at" = "2026-07-01T01:00:00Z" ]
}

@test "upsert keeps rowid stable so watch watermarks survive read marks" {
  seed_message id-1 myteam alice bob "first"
  bash "$SCRIPTS/history.sh" myteam >/dev/null
  DB="$TEST_SKILL_DIR/db/kafka-projection.db"
  rowid1="$(sqlite3 "$DB" "SELECT rowid FROM messages WHERE id='id-1';" | tr -d '\r')"
  seed_message id-1 myteam alice bob "first" "2026-07-01T01:00:00Z"
  bash "$SCRIPTS/history.sh" myteam >/dev/null
  rowid2="$(sqlite3 "$DB" "SELECT rowid FROM messages WHERE id='id-1';" | tr -d '\r')"
  [ "$rowid1" = "$rowid2" ]
}

@test "a tombstone deletes the message from the projection" {
  seed_message id-1 myteam alice bob "first"
  bash "$SCRIPTS/history.sh" myteam >/dev/null
  printf 'agmsg.messages\tid-1\t\n' >> "$KCAT_SPOOL"
  bash "$SCRIPTS/history.sh" myteam >/dev/null
  DB="$TEST_SKILL_DIR/db/kafka-projection.db"
  n="$(sqlite3 "$DB" "SELECT count(*) FROM messages;" | tr -d '\r')"
  [ "$n" = "0" ]
}

# --- roster ------------------------------------------------------------------

@test "join produces a roster record; leave produces a tombstone" {
  run bash "$SCRIPTS/join.sh" myteam alice claude-code "$TEST_SKILL_DIR"
  [ "$status" -eq 0 ]
  grep -q $'^agmsg.roster\tmyteam/alice\t{' "$KCAT_SPOOL"
  run bash "$SCRIPTS/leave.sh" myteam alice
  [ "$status" -eq 0 ]
  # tombstone = empty value
  grep -q $'^agmsg.roster\tmyteam/alice\t$' "$KCAT_SPOOL"
}

@test "team shows a member joined from another machine as (remote)" {
  printf 'agmsg.roster\tmyteam/remoto\t{"team":"myteam","agent":"remoto","created_at":"2026-07-01T00:00:00Z"}\n' >> "$KCAT_SPOOL"
  run bash "$SCRIPTS/team.sh" myteam
  [ "$status" -eq 0 ]
  [[ "$output" == *"remoto (remote)"* ]]
}

@test "a roster tombstone from another machine removes the member" {
  printf 'agmsg.roster\tmyteam/remoto\t{"team":"myteam","agent":"remoto","created_at":"2026-07-01T00:00:00Z"}\n' >> "$KCAT_SPOOL"
  bash "$SCRIPTS/team.sh" myteam >/dev/null
  printf 'agmsg.roster\tmyteam/remoto\t\n' >> "$KCAT_SPOOL"
  run bash "$SCRIPTS/team.sh" myteam
  [[ "$output" != *"remoto"* ]]
}

# --- compact (retention window) ----------------------------------------------

@test "compact tombstones messages older than the retention window" {
  source "$SCRIPTS/lib/kafka.sh"
  seed_message id-old myteam alice bob "ancient"   # created 2026-07-01 in seed
  # make it ancient: rewrite created_at directly in the spool record
  sed -i.bak 's/2026-07-01T00:00:00Z/2020-01-01T00:00:00Z/' "$KCAT_SPOOL" && rm -f "$KCAT_SPOOL.bak"
  seed_message id-new myteam alice bob "fresh"
  run agmsg_kafka_compact
  [ "$status" -eq 0 ]
  grep -q $'^agmsg.messages\tid-old\t$' "$KCAT_SPOOL"
  ! grep -q $'^agmsg.messages\tid-new\t$' "$KCAT_SPOOL"
  DB="$TEST_SKILL_DIR/db/kafka-projection.db"
  n="$(sqlite3 "$DB" "SELECT count(*) FROM messages;" | tr -d '\r')"
  [ "$n" = "1" ]
}

# --- storage CLI ---------------------------------------------------------------

@test "storage check kafka: ok when kcat + brokers + topics are present" {
  run bash "$SCRIPTS/storage.sh" check kafka
  [ "$status" -eq 0 ]
  [ "$(printf '%s\n' "$output" | tail -1)" = "ok" ]
}

@test "storage check kafka: missing topic fails with a create directive" {
  export KCAT_TOPICS="agmsg.messages"
  run bash "$SCRIPTS/storage.sh" check kafka
  [ "$status" -eq 13 ]
  [[ "$output" == *"AGMSG-DIRECTIVE"* ]]
  [[ "$output" == *"agmsg.roster"* ]]
}

@test "storage check kafka: multi-partition topic fails" {
  export KCAT_PARTITIONS=3
  run bash "$SCRIPTS/storage.sh" check kafka
  [ "$status" -eq 13 ]
  [[ "$output" == *"1 partition"* ]]
}

@test "storage check kafka: unconfigured brokers emit a configure directive" {
  unset AGMSG_KAFKA_BROKERS
  run bash "$SCRIPTS/storage.sh" check kafka
  [ "$status" -eq 13 ]
  [[ "$output" == *'"type":"configure"'* ]]
}

@test "storage switch kafka flips config when the check passes" {
  unset AGMSG_STORAGE_DRIVER
  run bash "$SCRIPTS/storage.sh" switch kafka
  [ "$status" -eq 0 ]
  [[ "$output" == *"Switched active storage driver to: kafka"* ]]
  run "$SCRIPTS/config.sh" get storage.driver
  [ "$output" = "kafka" ]
}

@test "storage list includes kafka" {
  run bash "$SCRIPTS/storage.sh" list
  [[ "$output" == *"kafka — Apache Kafka"* ]]
}
