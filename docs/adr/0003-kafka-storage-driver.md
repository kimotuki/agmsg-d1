# ADR 0003: Apache Kafka as an opt-in cross-machine storage driver (compacted state topics + local projection)

**Status:** proposed
**Date:** 2026-07-02
**Deciders:** @y-arai
**Supersedes/Amends:** none (extends [ADR 0001](0001-storage-driver-pluginization.md), sibling of [ADR 0002](0002-d1-cross-machine-storage-driver.md))

## Context

ADR 0002 added cross-machine messaging via Cloudflare D1 by dispatching the *same
SQL* to either local `sqlite3` or the D1 REST API. That shortcut works only
because D1 is SQLite-compatible. Apache Kafka is not a SQL store — it is an
append-only, replicated log — so a Kafka driver **cannot ride the
`agmsg_sqlite` SQL-dispatch seam**. It is the first driver that must be built
against a CRUD-shaped boundary, i.e. a (partial) realization of the
`storage_*` interface from [`driver-interface.md`](../spec/driver-interface.md) §2.1
that ADR 0002 deferred.

Facts and constraints that shape this decision:

1. **Kafka is itself durable storage.** With `replication.factor >= 3`,
   `min.insync.replicas = 2`, and producer `acks=all`, a Kafka topic is a
   persistent, machine-failure-tolerant store. No database needs to sit behind
   it for durability.
2. **agmsg's queries do not map onto raw log + consumer offsets.** The storage
   axis needs per-recipient unread lists, per-message read marks (including
   marking message 3 read while 1–2 stay unread), and newest-first history.
   Offset-based "read up to N" cannot express these.
3. **Unbounded retention is not acceptable.** `retention.ms=-1` grows forever.
   The agreed requirement is: the log stays bounded, messages older than a
   window (default **30 days**) may disappear, and Kafka remains the **source
   of truth** for everything inside that window.
4. **ADR 0001's hard constraint holds:** the default install stays bash +
   sqlite3 only. Kafka support is opt-in; its dependencies arrive via
   `AGMSG-DIRECTIVE`.
5. **No daemon.** agmsg has no resident process; any consumption must happen
   inside the lifetime of a command invocation (or an explicitly long-running
   `watch`).

## Decision

Add **Kafka as an opt-in storage driver** where **compacted Kafka topics are the
source of truth** and each machine keeps a **local SQLite projection** as its
read cache, synchronized by catch-up consumption at read time.

1. **State records, not fine-grained events.** Records carry the *full current
   state* of an entity, keyed by its identity, so log compaction can collapse
   history:
   - `agmsg.messages` — key = message ID (UUIDv7), value = the whole message
     `{team, from, to, body, created_at, read_at}`. `send` produces the state
     with `read_at = null`; `mark read` re-produces the same key with `read_at`
     set. After compaction one live message is exactly one record. This
     deliberately deviates from the append-only `message_sent`/`message_read`
     event schema in `driver-interface.md` §2.2 — split events with distinct
     keys can never compact down to one record per message.
   - `agmsg.roster` — key = `<team>/<agent>`, value = the membership record;
     `leave` produces a tombstone. Replaces the `team_members` table role from
     ADR 0002. Never expires.
2. **Bounded log via `cleanup.policy=compact` + application-level tombstones —
   this is `storage_compact`.** Both topics use pure `compact` (no
   time-based `delete` policy). The 30-day window is enforced by the driver's
   `storage_compact` (spec §2.6): produce a tombstone for every message whose
   `created_at` is older than `kafka.retention_days` (default 30). It runs
   opportunistically (piggybacked on `session-start`, at most once per day) and
   is exposed as an internal command. Broker-side requirement:
   `delete.retention.ms` on `agmsg.messages` must exceed the longest expected
   machine offline period (default 30 days), otherwise a long-offline machine
   misses tombstones and keeps zombie rows in its projection.
3. **Local SQLite projection, catch-up-on-read.** Each machine keeps a
   projection (`db/kafka-projection.db`, same shape as the sqlite schema but
   with TEXT ids). Before any read (`inbox`, `check-inbox`, `history`,
   `team`), the driver consumes from its stored offset to end-of-topic
   (`kcat -e`), applies records to the projection (UPSERT by message ID —
   never `INSERT OR REPLACE`, which would re-mint the rowid `watch` uses as
   its watermark; tombstone → `DELETE`), and then runs the **unchanged SQL
   read path** against local sqlite3. Consumed offsets live in a
   `kafka_offsets` table **inside the projection**, committed in the same
   transaction as the applied rows — a torn sync can never skip or
   double-apply, and deleting the projection deletes the offsets with it. The
   projection is disposable: delete it and the next read rebuilds from
   offset 0.
4. **Write paths produce; read paths project.** The seam is CRUD-shaped, not
   SQL-shaped: `send` → produce message state; mark-read → re-produce with
   `read_at`; `join`/`leave` → produce/tombstone roster records. Read call
   sites keep their SQL but gain a "sync first" prelude. This implements the
   spirit of `storage_*` (`storage_insert_message`, `storage_mark_read`,
   `storage_unread`, `storage_history`, `storage_team_members`,
   `storage_compact`) for one driver without building the full ADR 0001
   loader/framework — same lean posture as ADR 0002, one level up the stack.
5. **UUIDv7 message IDs.** Writers on different machines produce concurrently,
   so the server-assigned `AUTOINCREMENT` integers of ADR 0002 are impossible.
   This driver adopts UUIDv7 (ADR 0001 decision 4); readers already treat IDs
   as opaque. The projection's `messages` table gains a driver-local variant
   with a TEXT primary key.
6. **`kcat` as the client dependency, via `AGMSG-DIRECTIVE`.** No JVM, no
   Node. `kcat` covers produce, bounded consume (`-e`), and streaming consume.
   `agmsg storage switch kafka` runs `storage_check` (kcat present, brokers
   reachable, topics exist/creatable) and only flips config on `ok`, per ADR
   0001 failure semantics. JSON is parsed with the bundled `sqlite3`
   (`json_extract`/`json_each`), as in ADR 0002.
7. **Config in `config.yaml`, secrets env-first.** `storage.driver: kafka`;
   `kafka.brokers`, `kafka.topic_prefix` (default `agmsg`),
   `kafka.retention_days` (default 30) in config. SASL/TLS credentials resolve
   **env > config** (`AGMSG_KAFKA_SASL_*`), mirroring the ADR 0002 token
   precedence and its rationale (hook environments don't reliably inherit
   shell-profile exports).
8. **Single partition per topic (v1).** agmsg's volume is tiny; one partition
   gives total order and the simplest offset bookkeeping. Correctness does not
   depend on it — records are full-state per key and compaction/ordering are
   per-key — so partitioning can be revisited without a format change.
9. **`watch` polls the local projection with a catch-up consume per tick
   (v1).** Each tick runs `agmsg_kafka_sync messages` then queries the local
   projection, using the projection **rowid** as its watermark (kafka message
   ids are UUIDv7 strings, not integer-comparable; the rowid is monotonic per
   machine and stable across read-mark UPSERTs). Default interval 10s
   (`AGMSG_KAFKA_WATCH_INTERVAL`) — between sqlite's local 5s and d1's HTTP
   15s. A streaming `kcat` consumer (true push, near-immediate latency, one
   long-lived connection for the duration of `watch` only) is the intended
   follow-up; it changes no record format, only watch.sh's loop.
10. **Broker durability baseline (documented, not enforced):**
    `replication.factor >= 3`, `min.insync.replicas = 2`, producer `acks=all`.
    Managed Kafka (Confluent Cloud, Amazon MSK, Redpanda Cloud) satisfies this
    out of the box; `storage_check` warns when it can detect weaker settings.

## Alternatives considered

- **Kafka alone, read state = consumer group offsets.** No projection, no local
  DB. Rejected: offsets model "read up to here", not per-message read marks;
  per-recipient unread over a shared topic doesn't map; newest-first history
  requires full re-consumption per query. The implementation would fight the
  storage contract at every function.
- **Kafka as notification transport + shared DB (Postgres/D1) as truth.**
  Rejected: the DB alone already delivers cross-machine messaging (that is ADR
  0002); Kafka would add a broker cluster to operate solely to replace `watch`
  polling with push, plus a dual-write consistency problem (outbox pattern) —
  disproportionate cost for the gain.
- **Append-only event topics with `retention.ms=-1`** (the literal
  `driver-interface.md` §2.2 shape). Rejected: unbounded growth, and
  split-event schemas defeat compaction (a `message_read` event can never
  compact away its `message_sent` sibling under a different key).
- **`cleanup.policy=compact,delete` with `retention.ms=30d` instead of
  tombstones.** Viable and simpler (no cleanup job), but expiry becomes
  segment-granular and broker-driven, and the driver loses the ability to
  decide *what* expires (e.g. future per-team retention). Kept as a documented
  fallback; the tombstone route also exercises `storage_compact`, which the
  spec requires anyway.
- **Tiered storage (KIP-405) for full history.** Deferred: requires Kafka 3.9+
  with remote storage configured (realistically managed clusters), is
  incompatible with compacted topics, and the 30-day product decision removes
  the need. Revisit if "history must outlive the window inside Kafka" returns.
- **JVM tooling (`kafka-console-producer`/`consumer`) instead of `kcat`.**
  Rejected: a JRE is a far heavier dependency than a single C binary, against
  agmsg's minimal-dependency philosophy.

## Consequences

### Positive
- Cross-machine messaging with Kafka as the sole persistent store inside the
  window — no companion database, and the log cannot grow unbounded
  (compaction bounds it by live-message count, tombstones bound that by time).
- Reads are **local** after a bounded catch-up: `inbox`/`history` query local
  sqlite3, unlike D1's per-query HTTP round-trip; `watch` can later upgrade to
  a streaming consumer (true push) without a format change.
- Offline machines catch up naturally from their stored offset; a lost
  projection rebuilds from the topic; read marks converge across machines
  because they are records in the same topic.
- First concrete realization of the CRUD-shaped storage seam, paving the way
  for other non-SQL drivers (`jsonl-duckdb`) without committing to the full
  ADR 0001 framework yet.

### Negative / trade-offs
- **History horizon.** Messages older than `retention_days` exist only in
  whatever local projections already consumed them — per-machine leftovers,
  not shared truth. A brand-new machine sees only the window. (Accepted
  product decision; agent work-coordination messages age out fast.)
- **An operating Kafka cluster is a much heavier prerequisite than D1's HTTP
  endpoint** — realistic mainly with managed Kafka or an existing cluster.
- **New opt-in dependency (`kcat`)** and non-trivial connection config
  (brokers, SASL/TLS) to get right per machine.
- **Read-time latency tax:** every read pays a catch-up consume (typically
  small; worst case a full-topic replay after projection loss).
- **Eventual consistency:** a message is visible on another machine only after
  that machine's next sync; two machines can briefly disagree on `read_at`
  (last-writer-wins per key — benign here because only the recipient writes
  read marks).
- **Zombie risk if `delete.retention.ms` is misconfigured** below the longest
  machine offline period (decision 2). `storage_check` should verify it.
- **Further divergence of shipped drivers from `driver-interface.md`:** the
  state-record schema replaces §2.2's event schema for this driver, and
  `storage_*` is implemented as sourced bash functions, not the loader
  protocol. The spec remains aspirational, now in a third variant.

### Neutral
- Message IDs become UUIDv7 strings under kafka while sqlite/d1 keep integers;
  the readers already treat IDs opaquely (spec §2.4).
- `storage convert` between sqlite/d1 and kafka (history import/export) is out
  of scope for v1, matching ADR 0002's "starts empty" stance.

## References
- Extends: [ADR 0001](0001-storage-driver-pluginization.md) (driver model, failure semantics, UUIDv7)
- Sibling: [ADR 0002](0002-d1-cross-machine-storage-driver.md) (SQL-dispatch shortcut this driver cannot use; config/env precedence reused)
- Spec: [`docs/spec/driver-interface.md`](../spec/driver-interface.md) §2.1 (`storage_*`), §2.2 (event schema — deviated from), §2.6 (`storage_compact`)
- Kafka log compaction: `cleanup.policy=compact`, `delete.retention.ms` (tombstone visibility window)
- KIP-405 (tiered storage) — considered and deferred
- `kcat` (formerly kafkacat): https://github.com/edenhill/kcat
