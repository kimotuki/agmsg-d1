# ADR 0003: Apache Kafka as an opt-in cross-machine storage driver (event sourcing)

**Status:** accepted (implemented; end-to-end broker test gated behind `AGMSG_KAFKA_BROKERS`)
**Date:** 2026-07-01
**Deciders:** @y-arai
**Supersedes/Amends:** none (extends [ADR 0001](0001-storage-driver-pluginization.md); contrasts with [ADR 0002](0002-d1-cross-machine-storage-driver.md))

## Context

[ADR 0002](0002-d1-cross-machine-storage-driver.md) added cross-machine messaging
by dispatching the **same SQL** to either a local `sqlite3` or Cloudflare D1's REST
API. That shortcut works precisely because D1 *is* SQLite: it speaks SQL, supports
random-access `SELECT … WHERE`, and in-place `UPDATE`.

We now want agmsg to run on **Apache Kafka** as well — for teams that already
operate Kafka, or need its throughput and true push delivery. But Kafka is not a
database. It is an **append-only, partitioned, distributed commit log**. It has no
random-access query and no row update, so the queries agmsg depends on cannot run
against it:

- `inbox` = `WHERE to_agent=? AND read_at IS NULL` — no random access.
- ack = `UPDATE messages SET read_at` — no row update, append only.
- `history` = `WHERE … ORDER BY … LIMIT` — no ad-hoc query, only log replay.

So the ADR 0002 SQL-dispatch cannot be extended with a third `agmsg_sqlite` branch
for Kafka; the persistence model itself has to differ. The hard constraint from
[ADR 0001](0001-storage-driver-pluginization.md) still holds: **the default install
stays bash + sqlite3 only.** Anything more is opt-in.

Interestingly, this pushes the Kafka driver *back toward* ADR 0001's original
event-log + UUIDv7 shape — the shape ADR 0002 deliberately skipped for SQL
backends. Kafka is exactly the non-SQL backend ADR 0001 §5 anticipated.

## Decision

Add **Kafka as an opt-in storage driver implemented as event sourcing + a local
materialized view**, not as SQL dispatch (ADR 0002) and not as the CRUD interface
in `driver-interface.md` verbatim.

1. **Kafka is the source of truth; the local store is a projection.** Every
   mutation is produced as an event to Kafka. Each machine independently consumes
   the log and projects it into a **local SQLite materialized view** that reuses the
   existing `messages` / `team_members` schema. The query-side scripts
   (`inbox.sh`, `history.sh`, `team.sh`) read that local view **unchanged** — they
   keep issuing the same SQL to a local `sqlite3`. The local view is derived and
   disposable: delete it and re-consume from offset 0 to rebuild.

2. **Reads become events, not row updates.** Kafka cannot `UPDATE`, so ack is an
   appended fact on `agmsg.reads` (`{msg_id, agent, read_at}`); the consumer applies
   it to the local view's `read_at`. This is the event log ADR 0001 envisioned,
   required here by Kafka's append-only nature (unlike D1, where ADR 0002 kept
   in-place updates).

3. **Kafka consumer-group offset ≠ business `read_at`.** Two independent positions:
   the **consumer offset** records how far a node has *projected* the log (it
   replaces `watch.sh`'s watermark file, now stored broker-side via `-G`); `read_at`
   records whether an *agent* read a message. Advancing one never implies the other.

4. **Producer-assigned UUIDv7 message IDs (returns to ADR 0001 decision 4).** With a
   separate local store per machine, local `AUTOINCREMENT` (ADR 0002 decision 3)
   would diverge across nodes and break `agmsg.reads` correlation by id. The
   **producer** assigns a globally-unique, time-sortable id (UUIDv7) on `send`,
   carried in the event; projection is idempotent (`INSERT OR IGNORE` by id) so
   at-least-once delivery and replays never duplicate. The time-sortable id also
   gives `history` a stable global order without depending on partition offsets.

5. **Native protocol via `kcat` CLI; JSON parsed with the bundled `sqlite3`.** No
   client library, no Node — the same shell-out philosophy as sqlite3/`curl`.
   Produce is `kcat -P`; delivery is a `kcat -G <group>` consumer stream that
   projects into the local view and emits one line per message to the Monitor
   stream. `kcat` becomes a per-machine dependency, added like `sqlite3`.

6. **Topics.** `agmsg.messages` and `agmsg.reads`: `cleanup.policy=delete`,
   `retention.ms=-1` (infinite) so any new node reconstructs full history from
   offset 0. `agmsg.roster`: `cleanup.policy=compact` — latest membership per
   `(team, agent)` key, tombstone = leave — the streaming analogue of ADR 0002's
   shared `team_members` table.

7. **`watch` is push, not poll.** The consumer is pushed each event as it lands,
   eliminating the sqlite (5s) / d1 (15s) poll intervals — the clearest operational
   win over the SQL drivers.

8. **Config in `config.yaml` via `config.sh`; `agmsg storage` CLI reused.**
   `kafka.brokers`, `kafka.topic_prefix` (default `agmsg`), `kafka.security_protocol`.
   `storage switch kafka` runs a readiness probe (`kcat` present, brokers reachable,
   topics exist) and only flips on `ok`; otherwise emits an `AGMSG-DIRECTIVE` and
   leaves the current driver active (ADR 0001 failure semantics; same structured
   status names as ADR 0002 decision 6).

## Alternatives considered

- **SQL-dispatch like ADR 0002 (a third `agmsg_sqlite` branch).** Rejected as
  impossible: Kafka has no `SELECT … WHERE` and no `UPDATE`, so the call-site SQL
  cannot run against it. The SQL-dispatch shortcut is fundamentally a
  SQLite-compatible-backend technique.
- **Kafka only, no local materialized view** (read state = consumer offset,
  history = retention-window replay, roster = compacted topic). Rejected: it drops
  per-message `read_at` acks and ad-hoc `history` queries — a regression in agmsg's
  feature set — for a backend that is far heavier to operate.
- **Confluent REST Proxy + `curl`** (mirroring the d1 driver's curl pattern).
  Considered for consistency with ADR 0002, but rejected: it needs an extra Proxy
  service to run and maintain, adds HTTP latency over the native protocol, and gives
  up Kafka's push consumption. `kcat` is lighter and natively push.
- **ksqlDB / Kafka Streams state stores** to materialize views. Rejected:
  RocksDB-backed stream processors are disproportionately heavy for a bash + CLI
  tool; a plain `kcat` consumer projecting into local SQLite is enough.
- **Do nothing (sqlite/d1 only).** Valid for most users and remains the default;
  this ADR only adds an opt-in path for teams that specifically want Kafka.

## Consequences

### Positive
- **True push delivery** — no poll interval; the broker pushes each event.
- **Full reconstructability** — infinite-retention log lets any node rebuild its
  entire view from offset 0; the local store is disposable.
- Fits teams that already run Kafka; integrates agmsg into an existing event bus.
- Realizes ADR 0001's event-log + UUIDv7 intent for the non-SQL backend it was
  meant for.

### Negative / trade-offs
- **A third storage shape.** After ADR 0002's SQL-dispatch, this adds a distinct
  event-sourcing shape — neither the `driver-interface.md` CRUD contract verbatim
  nor the SQL-dispatch. Three coexisting models raise conceptual load; the docs are
  now further from a single canonical driver interface.
- **Heavy infrastructure.** Unlike a sqlite file or a d1 token, Kafka needs a
  running broker cluster (self-hosted or managed: Confluent Cloud / Redpanda /
  WarpStream). Much larger operational commitment.
- **Unbounded storage growth** under `retention.ms=-1`; tiered storage / snapshots
  to a compacted topic or object storage (R2) are future mitigation.
- **Eventual consistency & read-your-writes lag.** A sender's own message reaches
  its local view only after it round-trips through Kafka; the implemented
  optimistic local apply in `send.sh` (safe because projection is idempotent by id)
  mitigates this.
- **Catch-up replays the whole log each watcher start.** The initial projection
  reads every topic from the beginning to rebuild the local view. With
  `retention.ms=-1` this cost grows over time; an incremental projection consumer
  group is the planned optimization (noted in `docs/kafka.md`).
- **End-to-end verification is gated.** Unit tests stub kcat; the real-broker
  round-trip (`tests/test_kafka_integration.bats`) runs only when
  `AGMSG_KAFKA_BROKERS` is set, so CI without a broker does not exercise it.

### Neutral
- Message IDs are UUIDv7 text here (matching ADR 0001), diverging from the integer
  `AUTOINCREMENT` ids of sqlite/d1 (ADR 0002). Readers still treat ids opaquely.
- `team_members` reappears as a compacted topic projected back into the same table,
  so the roster feature (ADR 0002 decision 8) is preserved end-to-end.

## References
- Design doc: [`docs/kafka.md`](../kafka.md)
- Extends: [ADR 0001](0001-storage-driver-pluginization.md) (event log + UUIDv7 for non-SQL backends)
- Contrasts with: [ADR 0002](0002-d1-cross-machine-storage-driver.md) (SQL-dispatch, no event log, AUTOINCREMENT)
- Spec: [`docs/spec/driver-interface.md`](../spec/driver-interface.md) §5 (cross-machine drivers)
- `kcat` (kafkacat): native Kafka producer/consumer CLI
