# ADR 0002: Cloudflare D1 as an opt-in cross-machine storage driver (SQL-dispatch)

**Status:** accepted
**Date:** 2026-06-22
**Deciders:** @y-arai
**Supersedes/Amends:** none (extends [ADR 0001](0001-storage-driver-pluginization.md))

## Context

ADR 0001 established a storage-driver model and a `driver-interface.md` spec whose
storage axis is a CRUD-shaped contract (`storage_insert_message`, `storage_unread`,
`storage_mark_read`, …) over an append-only **event log** with **UUIDv7** IDs. Its
§5 explicitly lists *cross-machine storage drivers (postgres, s3-jsonl)* as
allowed-but-deferred — "not blocked by this spec; can be added under the same
protocol when needed."

Two facts shape this decision:

1. **The driver framework in ADR 0001 was never implemented.** At the time of this
   ADR there is no `scripts/drivers/`, no `storage_*` functions, no event log, no
   config-driven driver loader. Storage is still inline `agmsg_sqlite` calls from
   the helper scripts. So "add D1 as a driver" cannot mean "implement against an
   existing framework" — the framework would have to be built first.

2. **The motivating need is cross-machine messaging.** The bundled sqlite driver
   shares a local file between same-machine agents; the goal here is for agents on
   different machines to share one team's messages. Cloudflare D1 is a hosted,
   SQLite-compatible database reachable over an HTTP REST API.

The hard constraint from ADR 0001 still holds: **the default install must remain
bash + sqlite3 only.** Anything more is opt-in.

## Decision

Add **D1 as an opt-in storage driver implemented as a SQL-execution dispatch**, not
as the CRUD/event-log interface in `driver-interface.md`.

1. **Dispatch at the SQL boundary, not the CRUD boundary.** `agmsg_sqlite` in
   `scripts/lib/storage.sh` branches on the active driver: `sqlite` runs the SQL
   against a local `sqlite3` (unchanged); `d1` sends the *same SQL* to the D1 REST
   API. D1 is SQLite-compatible, so call-site queries (`char(31)` concatenation,
   `strftime`, partial indexes, `AUTOINCREMENT`) run unchanged server-side. Call
   sites are not rewritten.

2. **Keep the legacy `messages` table; no event log.** The event log in ADR 0001
   was motivated by a JSONL+DuckDB driver needing append-only writes. D1 is
   SQLite — in-place `UPDATE read_at` is fine — so the event-log redesign buys
   nothing here and is not adopted for D1.

3. **Integer `AUTOINCREMENT` IDs, not UUIDv7.** D1 is a single shared database, so
   the server assigns monotonic IDs with better ordering guarantees than a
   distributed scheme would. UUIDv7 (ADR 0001 decision 4) is unnecessary for D1.

4. **HTTP via `curl`; JSON parsed with the bundled `sqlite3`.** No `wrangler`, no
   Node, no `jq`. The D1 JSON response is normalized back into the unit-separator
   (`char(31)`) rows the readers expect using `sqlite3`'s `json_extract`/`json_each`
   — a dependency the default install already has. Call sites concatenate fields
   into a single column in SQL, so every row projects to one column and JSON object
   key-order is never relied upon.

5. **Config in `config.yaml` via `config.sh`; token from env or config.**
   `storage.driver` selects the driver (`AGMSG_STORAGE_DRIVER` env overrides).
   `d1.account_id` / `d1.database_id` live in config. The API token resolves as
   **`CLOUDFLARE_API_TOKEN` env > `d1.api_token` config**. Env is preferred (a
   secret is safer out of a file), but Claude Code hooks/skills do not reliably
   inherit a shell-profile export — without the config fallback, d1 silently reads
   as "unconfigured" inside the agent runtime and messages never cross. (ADR 0001
   named `~/.agents/agmsg/config.json`; the real config is the pre-existing
   `db/config.yaml`, reused here.)

8. **Shared team roster, local registrations.** Messages already key on team/agent
   *names*, but team membership lived only in per-machine `teams/<team>/config.json`
   (which also holds machine-specific project paths), so teams/members did not cross
   machines. A `team_members(team, agent)` table in the store carries the shared
   roster: `join` upserts, `leave` deletes, `team` overlays roster agents not
   registered locally as `(remote)`. The registration detail (agent type +
   project path) and `whoami`/identity resolution stay local — they answer a
   machine-and-project-specific question. The roster is keyed by `(team, agent)`
   with no per-machine dimension; distinct machines are expected to use distinct
   agent names (the identity model already assumes this).

6. **`agmsg storage` CLI + structured check.** `show` / `list` / `switch <d>` /
   `check [d]`. `switch d1` runs a readiness + `SELECT 1` connectivity probe and
   only flips config on `ok`; on missing deps/config it emits an `AGMSG-DIRECTIVE`
   and leaves the current driver active (ADR 0001 failure semantics).

7. **`watch` polls D1 over HTTP** with a larger default interval (15s,
   `AGMSG_D1_WATCH_INTERVAL`) since each tick is an API request.

## Alternatives considered

- **Implement the full ADR 0001 storage_* CRUD interface + event log, then add D1
  under it.** Rejected for now as disproportionate: it is a large refactor whose
  primary justification (non-SQL backends like DuckDB) does not apply to a
  SQLite-compatible backend. The lean dispatch delivers cross-machine D1 with a
  ~100-line additive change and zero call-site rewrites.
- **Hard-replace sqlite with D1.** Rejected: violates ADR 0001's "default stays
  bash + sqlite3 only" and forces Cloudflare setup on every user.
- **`wrangler` CLI instead of REST/curl.** Rejected: adds a heavy Node dependency
  against agmsg's minimal-dependency philosophy.

## Consequences

### Positive
- Cross-machine messaging with a small, additive, opt-in change; sqlite users see
  no behavior change and no new dependency.
- No call-site SQL rewrites; `init-db.sh` became D1-capable for free through the
  dispatcher.

### Negative / trade-offs
- **Deviates from `driver-interface.md`.** The d1 (and sqlite) drivers do not
  implement the `storage_*` CRUD functions, the event log, or UUIDv7 described
  there and in `ARCHITECTURE.md`. Those remain the intended shape for a future
  *non-SQL* driver; this ADR records that SQL-compatible drivers take the dispatch
  shortcut instead. The spec/architecture docs are now partly aspirational.
- **No local→D1 migration.** Switching to d1 starts with an empty cloud database;
  existing local sqlite history is not copied. A `storage export`/`import` is left
  as future work.
- **Network latency & rate limits.** Every query is an HTTP round-trip; hook-based
  inbox checks and `watch` polling are slower than the local file and consume API
  quota.

### Neutral
- Message IDs are integer strings on both sqlite and d1; the readers treat them
  opaquely.

## References
- Extends: [ADR 0001](0001-storage-driver-pluginization.md)
- Spec: [`docs/spec/driver-interface.md`](../spec/driver-interface.md) §5 (cross-machine drivers)
- Cloudflare D1 REST API: `POST /accounts/{account_id}/d1/database/{database_id}/query`
