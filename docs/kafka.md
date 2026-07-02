# Cross-machine messaging with Apache Kafka

> **Status: implemented (opt-in).** The `kafka` storage driver
> ([`scripts/lib/kafka.sh`](../scripts/lib/kafka.sh)) ships with unit tests
> ([`tests/test_kafka.bats`](../tests/test_kafka.bats)); an end-to-end test
> against a real broker
> ([`tests/test_kafka_integration.bats`](../tests/test_kafka_integration.bats))
> is gated behind `AGMSG_KAFKA_BROKERS`. Like [`d1.md`](d1.md) this page is the
> long-form reference; the design rationale is in
> [ADR 0003](adr/0003-kafka-event-sourcing-storage-driver.md). Kafka is a
> fundamentally different backend from sqlite/d1 — the sections below explain how
> and why.

The default agmsg store is a local SQLite file, and the [D1 driver](d1.md) swaps
that file for a hosted SQLite-compatible database so agents on different machines
can share one team. **Kafka is a fundamentally different kind of backend** and does
not fit the same pluggable-driver slot — this page explains why, and lays out the
event-sourcing design that does fit.

## Why Kafka is not "just another storage driver"

Every existing store access in agmsg goes through `agmsg_sqlite` in
[`scripts/lib/storage.sh`](../scripts/lib/storage.sh), which dispatches the **same
SQL** to either a local `sqlite3` or D1's REST API. That works because D1 *is*
SQLite — it speaks SQL, supports random-access `SELECT … WHERE`, and row `UPDATE`.

Kafka is not a database. It is an **append-only, partitioned, distributed commit
log**. It cannot serve the queries agmsg relies on:

| agmsg operation | SQL form (today) | Kafka alone |
|---|---|---|
| `send` | `INSERT` | ✅ produce (its core strength) |
| real-time delivery | `watch.sh` polls every 5s/15s | ✅✅ **true push** — the biggest win |
| `inbox` (unread) | `WHERE to_agent=? AND read_at IS NULL` | ❌ no random access |
| ack (mark read) | `UPDATE … SET read_at` | ❌ no row update (only append) |
| `history` (filtered) | `WHERE … ORDER BY … LIMIT` | ❌ no ad-hoc query (replay only) |
| `team_members` | `SELECT … WHERE team=?` | △ compacted topic holds latest, but querying it needs a materialized view |

So a Kafka backend cannot be added by teaching `agmsg_sqlite` a third branch. The
persistence model has to change: **Kafka becomes the source of truth (an event
log), and each machine projects it into a local, queryable materialized view.**
This is event sourcing / CQRS.

## The two-layer persistence model

```
┌─────────────── Kafka (source of truth) ──────────────────────────────┐
│  agmsg.messages   cleanup=delete,  retention.ms=-1   message events    │
│  agmsg.reads      cleanup=delete,  retention.ms=-1   read events       │
│  agmsg.roster     cleanup=compact                    roster (latest)   │
└───────────────────────────────┬──────────────────────────────────────┘
                                │ consume & project (each node, independently)
                                ▼
   local SQLite = materialized view (derived, disposable)
     messages / team_members  (the existing schema, reused verbatim)
                                ▲
                                │ inbox.sh / history.sh / team.sh SELECT here — UNCHANGED
```

- **Kafka is the only durable truth.** With `retention.ms=-1` on the history topics,
  any node can rebuild its entire view from offset 0. The roster topic is
  log-compacted, so the latest membership state is retained forever per key.
- **The local SQLite view is derived and disposable.** Delete it and re-consume from
  offset 0 to rebuild. It reuses the existing `messages` / `team_members` schema, so
  the **query-side scripts (`inbox.sh`, `history.sh`, `team.sh`) need no changes** —
  they keep reading a local SQLite file.
- **Reads become events.** Today ack is `UPDATE messages SET read_at`. Here the
  reader produces to `agmsg.reads`; a consumer applies it to the local view's
  `read_at` column. Kafka can't update rows, so "this was read" is an appended fact.

### ⚠️ Kafka offset ≠ business read state

Two independent notions of "position" exist here and must never be conflated:

- **Kafka consumer-group offset** — how far this node has *projected* the log into
  its materialized view. This replaces `watch.sh`'s watermark file.
- **`read_at`** — whether an *agent* has read a message. A business fact, carried on
  `agmsg.reads`.

Advancing the consumer offset does **not** mark a message read, and marking a
message read does **not** move the consumer offset.

## How it works

- **kcat, no client library.** produce/consume go through the `kcat` (kafkacat)
  CLI, mirroring how the sqlite driver shells out to `sqlite3` and the d1 driver to
  `curl`. `kcat` becomes a per-machine dependency, added the same way `sqlite3` is.
- **Producing** (`send.sh`): the sender assigns a message id (see below), builds a
  JSON event, and pipes it to `kcat -P`.

  ```bash
  echo "$json" | kcat -b "$BROKER" -t agmsg.messages -k "$team" -P
  ```

- **Consuming + delivery** (`watch.sh` replacement): a consumer-group stream reads
  all three topics, projects each event into the local SQLite view, and emits one
  line per new message to the Monitor stream — true push, no poll interval.

  ```bash
  kcat -b "$BROKER" -G "agmsg-$SESSION" agmsg.messages agmsg.reads agmsg.roster
    # → parse JSON → project into local SQLite → print "<ts> | <team> | <from> → <to> | <body>"
  ```

  `-G <group>` stores offsets on the broker, which **replaces the on-disk watermark**
  that `watch.sh` currently persists per session.

### Message ids must be assigned by the producer

Today `messages.id` is a local `AUTOINCREMENT`. Under D1 that is still fine — a
single shared database assigns monotonic ids, so [no distributed-id scheme is
needed](d1.md#schema). **Kafka is the opposite case.** Each node has its own local
SQLite, so local autoincrement ids would diverge across machines, and `agmsg.reads`
events (which reference a message by id) could not be correlated.

Therefore the **producer** assigns a stable, globally-unique id on `send` — a UUID,
or a sortable `team:timestamp:seq` — and carries it in the event. Projection is
idempotent: `INSERT OR IGNORE` keyed by that id, so replays and at-least-once
delivery never duplicate a row. A time-sortable id (UUIDv7) also gives a stable
global ordering for `history` without relying on per-partition offsets.

### Read-your-writes

A sender's own message reaches its local view only after it round-trips through
Kafka and is consumed back. Two acceptable options:

1. **Accept the lag** — the local view is eventually consistent with the log.
2. **Optimistic local apply** — `send.sh` also writes the row locally immediately.
   Safe because projection is idempotent (`INSERT OR IGNORE` by message id), so the
   later consume is a no-op.

## Topics

| Topic | Key | cleanup.policy | retention | Role |
|---|---|---|---|---|
| `agmsg.messages` | `team` (or `team:to_agent`) | `delete` | `-1` (infinite) | Message body events — the durable history |
| `agmsg.reads` | `team:to_agent` | `delete` | `-1` (infinite) | Read events `{msg_id, agent, read_at}` |
| `agmsg.roster` | `team:agent` | `compact` | — | Team roster; latest membership per key, tombstone = leave |

**Partitioning & ordering.** Kafka guarantees order only *within* a partition.
Keying `agmsg.messages` by `team` preserves per-team order; keying by
`team:to_agent` raises parallelism at the cost of only guaranteeing per-recipient
order. Choose based on whether whole-team ordering matters to you. Because message
ids are producer-assigned and time-sortable, `history` can order globally without
depending on the partition layout.

**Infinite retention trade-off.** `retention.ms=-1` keeps every message and read
event forever, so any new node fully reconstructs the past — at the cost of
monotonically growing storage. Tiered storage or periodic snapshots (to a compacted
topic or object storage such as R2) are the natural future mitigation.

## Local materialized view (schema)

Identical to the existing local store, reused as the projection target:

```sql
CREATE TABLE IF NOT EXISTS messages (
  id   TEXT PRIMARY KEY,      -- producer-assigned (UUIDv7 / team:ts:seq), NOT autoincrement
  team TEXT NOT NULL,
  from_agent TEXT NOT NULL,
  to_agent   TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at TEXT NOT NULL,
  read_at    TEXT             -- set when an agmsg.reads event is projected
);
```

The only schema change from sqlite/d1 is `id`: a producer-assigned text id instead
of an `INTEGER … AUTOINCREMENT`, for the reason in
[Message ids](#message-ids-must-be-assigned-by-the-producer) above.

## CLI & configuration

Following the `d1` driver's shape:

| Command / key | Effect |
|---|---|
| `agmsg config set kafka.brokers <host:port,...>` | Bootstrap broker list |
| `agmsg config set kafka.topic_prefix <prefix>` | Topic namespace (default `agmsg`) |
| `agmsg config set kafka.security_protocol <…>` | e.g. `SASL_SSL` for hosted Kafka |
| `agmsg storage switch kafka` | Probe readiness (`kcat` present, brokers reachable, topics exist), then activate |
| `agmsg storage check kafka` | Re-run the readiness probe; prints a status name |

`check` / `switch` report the same structured status names as other drivers
(`ok`, `missing_deps`, `runtime_error`) per
[`driver-interface.md` §1.4](spec/driver-interface.md), so a host agent can tell
"install/configure kcat or a broker" apart from "the broker is down".

## Operational notes & trade-offs

- **Real push delivery.** The single clearest win over sqlite/d1: `watch` stops
  polling. The consumer is pushed each event by the broker as it lands.
- **Infrastructure cost.** Unlike sqlite (a file) or d1 (an API token), Kafka needs
  a running broker cluster (self-hosted, or a managed service such as Confluent
  Cloud / Redpanda / WarpStream). This is a much heavier operational commitment and
  is why Kafka is only worth it when you already run Kafka or need its throughput.
- **Storage grows unbounded** under `retention.ms=-1` — see the trade-off above.
- **Eventual consistency.** A send is visible to others only after it is consumed;
  there is no single synchronous store as with d1.
- **Same brokers & topic prefix everywhere.** All machines must point at the same
  cluster and prefix to share a team.
- **Opt-in, like every driver.** Per [ADR 0001](adr/0001-storage-driver-pluginization.md),
  none of this touches a default install: no broker, no `kcat`, unless you switch.

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `storage switch kafka` → `missing_deps` | `kcat` not on `PATH`. Install kafkacat/kcat. |
| `storage check kafka` → `runtime_error` | Brokers unreachable, wrong `kafka.brokers`, or auth (`security_protocol`/SASL) misconfigured. |
| Messages don't appear on another machine | Confirm both machines are on `kafka`, same brokers **and** same `kafka.topic_prefix`. |
| A node is missing old history | Its local view was rebuilt but the consumer group started at latest — reset the group to offset 0 to re-project from the infinite-retention log. |
| Duplicate rows after a replay | Projection isn't idempotent — it must `INSERT OR IGNORE` by producer-assigned message id. |

## See also

- [d1.md — Cross-machine messaging with Cloudflare D1](d1.md) (the shipped, SQL-based driver — contrast with this design)
- [ADR 0003 — Kafka event-sourcing storage driver (design rationale)](adr/0003-kafka-event-sourcing-storage-driver.md)
- [ADR 0001 — Storage driver pluginization](adr/0001-storage-driver-pluginization.md)
- [ADR 0002 — D1 cross-machine storage driver](adr/0002-d1-cross-machine-storage-driver.md)
- [Driver interface specification](spec/driver-interface.md)
- [ARCHITECTURE.md — the 3-axis driver model](../ARCHITECTURE.md)
