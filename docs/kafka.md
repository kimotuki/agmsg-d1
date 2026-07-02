# Cross-machine messaging with Apache Kafka

The `kafka` storage driver lets agents on **different machines** share one
team's messages through an Apache Kafka cluster. Two compacted topics are the
source of truth; each machine keeps a small local SQLite **projection** it
catches up on every read. The default `sqlite` driver is unchanged and remains
the default — kafka is strictly opt-in. Design record: [ADR 0003](adr/0003-kafka-storage-driver.md).

## When to use it

- You already run (or rent) a Kafka cluster and want agmsg to ride it instead
  of adding a cloud database.
- You want reads to stay local-fast: after a bounded catch-up consume,
  `inbox`/`history` query a local SQLite file — no per-query HTTP round-trip.
- You accept a **history horizon**: messages older than `kafka.retention_days`
  (default 30) are tombstoned away. Agent work-coordination messages age out
  fast; if you need forever-history inside the shared store, use `d1`.

If you don't already have Kafka, `d1` is far less to operate — a managed HTTP
endpoint versus a broker cluster.

## How it works

```
send.sh ──produce──▶  <prefix>.messages (compacted)  ──catch-up consume──▶ kafka-projection.db
join.sh ──produce──▶  <prefix>.roster   (compacted)       (on every read)      │
                                                                               ▼
                                                     inbox/history/team: unchanged SQL, locally
```

- **`<prefix>.messages`** — key = message id (UUIDv7), value = the message's
  *full state* JSON (`{"id","team","from","to","body","created_at","read_at"}`).
  Sending produces the state with `read_at: null`; reading re-produces the same
  key with `read_at` set. Log compaction collapses each message to one record.
- **`<prefix>.roster`** — key = `<team>/<agent>`, value = the membership
  record; `leave` produces a tombstone. This is the cross-machine team roster.
- **Projection** — `db/kafka-projection.db` is a disposable cache. Every read
  first consumes from the stored offset to end-of-topic and applies the records
  (UPSERT / tombstone-delete) in one transaction together with the new offset
  (`kafka_offsets` table). Delete the file any time; the next read rebuilds it
  from offset 0.
- **Retention window** — a daily opportunistic pass (piggybacked on session
  start) tombstones messages older than `kafka.retention_days`. Compaction then
  physically deletes them broker-side; other machines apply the tombstones on
  their next sync.
- **No daemon** — nothing runs at rest. `watch` (monitor delivery) polls: each
  tick is a catch-up consume plus a local query (default 10s,
  `AGMSG_KAFKA_WATCH_INTERVAL`).

## Setup

### 1. Create the topics

The driver does **not** auto-create topics: an auto-created topic would default
to `cleanup.policy=delete` and possibly several partitions, silently breaking
the design. Create both topics with **1 partition** and **compaction**:

```bash
kafka-topics.sh --bootstrap-server <host:port> --create --topic agmsg.messages \
  --partitions 1 \
  --config cleanup.policy=compact \
  --config delete.retention.ms=2592000000   # 30d — see note below

kafka-topics.sh --bootstrap-server <host:port> --create --topic agmsg.roster \
  --partitions 1 \
  --config cleanup.policy=compact \
  --config delete.retention.ms=2592000000
```

> **`delete.retention.ms` matters.** It is how long a tombstone stays visible
> to consumers after compaction. Set it **longer than the longest time any
> machine will be offline** (default here: 30 days). If it is shorter, a
> long-offline machine misses deletions and keeps zombie messages in its
> projection until the projection is rebuilt.

Durability baseline for the cluster: `replication.factor >= 3`,
`min.insync.replicas = 2` (managed Kafka — Confluent Cloud, Amazon MSK,
Redpanda Cloud — satisfies this out of the box).

### 2. Install kcat

The driver's only client dependency is [`kcat`](https://github.com/edenhill/kcat)
(a single C binary; no JVM, no Node):

```bash
brew install kcat        # macOS
apt-get install kafkacat # Debian/Ubuntu (older name, same tool)
```

If it is missing, `agmsg storage check kafka` emits an `AGMSG-DIRECTIVE` your
host agent can act on.

### 3. Configure and switch

```bash
agmsg config set kafka.brokers broker1:9092,broker2:9092

# SASL/TLS clusters: pass the kcat security options via env (they may contain
# secrets, so they intentionally do not live in config.yaml):
export AGMSG_KAFKA_KCAT_OPTS="-X security.protocol=SASL_SSL -X sasl.mechanisms=PLAIN -X sasl.username=... -X sasl.password=..."

agmsg storage switch kafka
```

`switch` runs the readiness check first (kcat present, brokers reachable, both
topics exist as single-partition topics) and only flips the config when it
passes. Existing local sqlite messages are **not** migrated; kafka starts
fresh.

### 4. Use agmsg normally

`send`, `inbox`, `history`, `team`, `join`, `leave`, monitor/turn delivery —
everything works as before. Messages and the team roster now cross machines.

## CLI reference: `agmsg storage`

```
agmsg storage              show the active driver
agmsg storage list         list drivers (sqlite, d1, kafka)
agmsg storage check kafka  readiness + connectivity + topic check
agmsg storage switch kafka activate (only when the check passes)
```

## Configuration & environment

| Key / env | Meaning | Default |
|---|---|---|
| `storage.driver` | active driver (`kafka`) | `sqlite` |
| `kafka.brokers` | bootstrap servers `host:port[,host:port…]` | — (required) |
| `kafka.topic_prefix` | topic namespace | `agmsg` |
| `kafka.retention_days` | message tombstone window | `30` |
| `AGMSG_KAFKA_BROKERS` | env override for `kafka.brokers` | — |
| `AGMSG_KAFKA_KCAT_OPTS` | extra kcat args (SASL/TLS `-X` options) | — |
| `AGMSG_KAFKA_WATCH_INTERVAL` | watch poll interval, seconds | `10` |
| `AGMSG_KAFKA_TIMEOUT_MS` | produce delivery timeout | `10000` |
| `AGMSG_STORAGE_DRIVER` | env override for `storage.driver` | — |

## Record formats

`<prefix>.messages` (key = message id, UUIDv7):

```json
{"id":"01981e2a-...","team":"agsuite","from":"alice","to":"bob",
 "body":"hello","created_at":"2026-07-02T10:00:00Z","read_at":null}
```

`<prefix>.roster` (key = `<team>/<agent>`; team names cannot contain `/`):

```json
{"team":"agsuite","agent":"alice","created_at":"2026-07-02T10:00:00Z"}
```

A tombstone (null value) under either key deletes the message / membership.

## Operational notes & trade-offs

- **Eventual consistency.** A message is visible on another machine after that
  machine's next sync (any read, or the next watch tick). Read marks converge
  the same way.
- **History horizon.** A machine that joins later sees only what compaction
  kept: every live message inside the retention window. Older messages survive
  only in projections that already consumed them.
- **Offline behavior.** If the broker is unreachable, reads degrade to the
  (stale) local projection instead of failing; sends fail loudly.
- **Renames are local-only.** `rename`/`rename-team` rewrite the local
  projection but do not re-produce history records; other machines keep the
  old names for past messages, and a projection rebuild restores them. Prefer
  stable names with the kafka driver.
- **Message ids are UUIDv7 strings** (concurrent multi-machine writers), unlike
  the integer ids of sqlite/d1. All readers treat ids opaquely.

## Troubleshooting

- `agmsg storage check kafka` — first stop; it emits an `AGMSG-DIRECTIVE` for
  anything missing (kcat, brokers config, topics).
- Zombie messages that never disappear on one machine → its projection missed
  tombstones (offline longer than `delete.retention.ms`). Fix: delete
  `db/kafka-projection.db`; the next read rebuilds it clean.
- Duplicated/strange history after manual topic surgery → same fix; the
  projection is always safe to throw away.

## Testing

Unit tests stub kcat and need no broker: `bats tests/test_kafka.bats`.
Against a real cluster: create the two topics as above, point
`AGMSG_KAFKA_BROKERS` at it, and run `agmsg storage check kafka`.

## See also

- [ADR 0003 — Kafka storage driver](adr/0003-kafka-storage-driver.md)
- [ADR 0002 / docs/d1.md](d1.md) — the hosted-SQL alternative
- [ARCHITECTURE.md](../ARCHITECTURE.md) — the 3-axis driver model
