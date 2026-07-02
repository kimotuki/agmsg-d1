#!/usr/bin/env bash
set -euo pipefail

# storage.sh — user-facing CLI for the storage axis (see ADR-0001/0002).
#
# Usage:
#   agmsg storage              show the active storage driver
#   agmsg storage show         (alias for the above)
#   agmsg storage list         list available drivers
#   agmsg storage switch <d>   switch the active driver (sqlite | d1 | kafka)
#   agmsg storage check [<d>]  check the active (or named) driver's readiness
#
# Switching to d1 runs a readiness + connectivity check first and only updates
# config.yaml when it passes. A failed check leaves the current driver active
# and, when a dependency/config is missing, emits an AGMSG-DIRECTIVE line the
# host agent can act on.

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck disable=SC1091
source "$SCRIPT_DIR/lib/storage.sh"

ACTION="${1:-show}"
[ $# -gt 0 ] && shift || true

describe_driver() {
  case "$1" in
    sqlite) echo "sqlite — local SQLite file (default). Same-machine agents share one messages.db. No extra dependencies." ;;
    d1)     echo "d1 — Cloudflare D1 over HTTP (curl). Cross-machine messaging. Needs CLOUDFLARE_API_TOKEN + d1.account_id / d1.database_id." ;;
    kafka)  echo "kafka — Apache Kafka event sourcing (kcat). Cross-machine, push delivery. Needs kcat + kafka.brokers. Local SQLite is a materialized view." ;;
    *)      echo "$1 — unknown driver" ;;
  esac
}

# Check a driver's readiness. Echoes a status name (ok | missing_deps |
# runtime_error) as the last line and returns the matching code (0 | 10 | 13),
# mirroring docs/spec/driver-interface.md §1.4.
storage_check() {
  local driver="$1"
  case "$driver" in
    sqlite)
      if ! command -v sqlite3 >/dev/null 2>&1; then
        echo 'AGMSG-DIRECTIVE: {"type":"install_deps","driver":"sqlite","commands":["brew install sqlite3"],"reason":"sqlite3 not found on PATH"}'
        echo missing_deps; return 10
      fi
      echo ok; return 0
      ;;
    d1)
      _agmsg_load_d1
      if ! command -v curl >/dev/null 2>&1; then
        echo 'AGMSG-DIRECTIVE: {"type":"install_deps","driver":"d1","commands":["brew install curl"],"reason":"curl is required by the d1 driver but not found on PATH"}'
        echo missing_deps; return 10
      fi
      if ! agmsg_d1_configured; then
        echo 'AGMSG-DIRECTIVE: {"type":"configure","driver":"d1","reason":"run: agmsg config set d1.account_id <id>; agmsg config set d1.database_id <id>; then provide the token via CLOUDFLARE_API_TOKEN env or: agmsg config set d1.api_token <token>"}'
        echo "d1 is not configured (need d1.account_id, d1.database_id, and a token via CLOUDFLARE_API_TOKEN env or d1.api_token config)." >&2
        echo runtime_error; return 13
      fi
      # Connectivity probe — a trivial query that must round-trip.
      local probe
      if ! probe="$(agmsg_d1_query "SELECT 1;" 2>/dev/null)" || [ "$probe" != "1" ]; then
        echo "d1 connectivity check failed (auth, ids, or network). Run: agmsg storage check d1" >&2
        echo runtime_error; return 13
      fi
      echo ok; return 0
      ;;
    kafka)
      _agmsg_load_kafka
      if ! agmsg_kafka_bin >/dev/null 2>&1; then
        echo 'AGMSG-DIRECTIVE: {"type":"install_deps","driver":"kafka","commands":["brew install kcat"],"reason":"kcat (kafkacat) is required by the kafka driver but not found on PATH"}'
        echo missing_deps; return 10
      fi
      if [ -z "$(agmsg_kafka_brokers)" ]; then
        echo 'AGMSG-DIRECTIVE: {"type":"configure","driver":"kafka","reason":"run: agmsg config set kafka.brokers <host:9092,...>; optionally agmsg config set kafka.topic_prefix <prefix>; and agmsg config set kafka.extra_args <kcat -X options> for SASL/TLS"}'
        echo "kafka is not configured (need kafka.brokers or AGMSG_KAFKA_BROKERS)." >&2
        echo runtime_error; return 13
      fi
      # Connectivity probe — fetch cluster metadata.
      if ! agmsg_kafka_probe; then
        echo "kafka connectivity check failed (brokers unreachable, auth, or network). Run: agmsg storage check kafka" >&2
        echo runtime_error; return 13
      fi
      echo ok; return 0
      ;;
    *)
      echo "Unknown driver: $driver (known: sqlite, d1, kafka)" >&2
      echo runtime_error; return 13
      ;;
  esac
}

case "$ACTION" in
  show|"")
    driver="$(agmsg_storage_driver)"
    echo "Active storage driver: $driver"
    describe_driver "$driver"
    ;;

  list)
    active="$(agmsg_storage_driver)"
    for d in sqlite d1 kafka; do
      marker="  "
      [ "$d" = "$active" ] && marker="* "
      printf '%s%s\n' "$marker" "$(describe_driver "$d")"
    done
    ;;

  check)
    driver="${1:-$(agmsg_storage_driver)}"
    # storage_check emits any AGMSG-DIRECTIVE / config-guidance lines on stdout
    # followed by the status name as the last line. Surface ALL of it (matching
    # how `switch` shows directives) so a failing check tells the user how to
    # fix it, not just that it failed.
    check_out="$(storage_check "$driver" || true)"
    printf '%s\n' "$check_out"
    case "$(printf '%s\n' "$check_out" | tail -1)" in
      ok) exit 0 ;;
      missing_deps) exit 10 ;;
      *) exit 13 ;;
    esac
    ;;

  switch)
    driver="${1:?usage: agmsg storage switch <sqlite|d1|kafka>}"
    case "$driver" in
      sqlite|d1|kafka) ;;
      *) echo "Unknown driver: $driver (known: sqlite, d1, kafka)" >&2; exit 2 ;;
    esac
    # Run the readiness check; only flip config on ok. Capture so directives are
    # surfaced to the user/host agent regardless of outcome.
    set +e
    check_out="$(storage_check "$driver")"
    code=$?
    set -e
    # Echo everything except the trailing status name to the user.
    printf '%s\n' "$check_out" | sed '$d'
    if [ "$code" -ne 0 ]; then
      echo "Not switching: '$driver' is not ready (status: $(printf '%s\n' "$check_out" | tail -1))." >&2
      exit "$code"
    fi
    "$SCRIPT_DIR/config.sh" set storage.driver "$driver" >/dev/null
    echo "Switched active storage driver to: $driver"
    if [ "$driver" = "d1" ]; then
      echo "Note: existing local sqlite messages are not migrated; d1 starts fresh."
    elif [ "$driver" = "kafka" ]; then
      echo "Note: the local SQLite store is now a materialized view of the Kafka log."
      echo "      Existing local messages are not published; history is (re)built by the"
      echo "      watcher's catch-up projection from the topics on next start."
    fi
    ;;

  *)
    echo "usage: agmsg storage [show|list|switch <driver>|check [driver]]" >&2
    exit 2
    ;;
esac
