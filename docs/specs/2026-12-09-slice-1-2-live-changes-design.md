# Slice 1.2: live changes from Postgres to a file

Status: design, 2026-12-09. Waiting for approval.

From `docs/first-release.md`:

> **Delivers:** The engine follows one Postgres table through logical
> replication and writes each insert, update, and delete as a JSON line. This
> sets the first form of the source contract, the Arrow change format, and the
> destination contract. The table is named in configuration for now.
>
> **Done when:** Every change to the table appears in the file, in commit
> order, with its key.

## Intent

This is the first slice that reads a real Postgres. It proves the reading
path, and it fixes the first form of three shapes that every later slice
builds on:

- **The source contract:** how a source hands over changes in commit order,
  and how it learns which changes are safely stored.
- **The Arrow change format:** how changes travel inside the engine.
- **The destination contract:** what a destination receives (keyed upserts,
  deletes, truncates, and position markers), and how it reports what it has
  durably stored.

It also settles how slip-stream treats the source database. slip-stream reads
from it and checks it, and never changes it.

## Goals

- `slip-stream run` follows one table through logical replication until it is
  stopped. It appends every committed change to the `jsonl` file, in commit
  order, with the row's key.
- After a stop or a crash, a restart continues from where the file ends. Each
  change appears in the file exactly once.
- Each way the source can be set up wrong is caught at startup, before
  streaming begins, with its own clear message. Where the fix is SQL, the
  message gives it with the configured names filled in.
- A guide to setting up the source.

## Non-goals

- Copying rows that already exist. The file starts with changes after the
  slot's position. The snapshot is slice 1.4.
- The Postgres destination (slice 1.3). A config with a `postgres` destination
  still loads, but `run` refuses to start with it.
- Models. Model files are still found and listed, but not run, until slice 1.6.
- The full type mapping (slice 1.7).
- The local state store (slice 1.8). `state_dir` is not used yet.
- Lag reporting (slice 1.9). Commit times are recorded, which 1.9 needs.
- Throughput tuning, backpressure, and memory budgets (item 4).
- Reconnecting after a lost connection (slice 4.6). In this slice the process
  exits, and a restart resumes.
- Handling schema changes beyond what is described under "Reading changes"
  (slice 4.7).
- More than one table.

## Anti-goals

- A committed change is missing from the file, or appears twice, including
  across crashes.
- slip-stream creates, alters, or drops anything on the source.
- The slot is told a position is safe before the file durably holds it.
- After a restart, slip-stream stops on the same change every time and can
  only get past it if the slot is dropped. Startup checks exist to prevent
  this.
- A secret appears anywhere: stdout, stderr, an error message, or `Debug`
  output. This rule carries over from slice 1.1.
- Work at startup that grows with the size of the file.

## Decisions and approaches considered

### The slot and the publication are set up by whoever owns the source

Decided by the project owner.

The config names an existing replication slot and an existing publication.
slip-stream never creates or drops either one. If either is missing, slip-stream
stops at startup and prints the SQL to create it.

Considered:

- **A temporary slot**, which Postgres drops when the connection closes. It
  leaves nothing behind on the source, but a restart cannot resume. Rejected
  because resuming is essential in production.
- **slip-stream creates the slot if it is missing.** This would let slice 1.4
  take a snapshot that lines up exactly with the slot. Rejected to keep the
  model simple: the source's owner sets it up once, by following the guide.

Consequence for slice 1.4: the snapshot is always taken after the slot already
exists. Changes are then replayed from the slot's position. Because the
destination receives keyed upserts and deletes, it ends up correct, but some
rows briefly show older values while the replay catches up.

A slot holds WAL on the source until slip-stream confirms it. The guide covers
`max_slot_wal_keep_size`, the server-wide cap on how much WAL any one slot may
hold. A slot that exceeds the cap is invalidated permanently, and slip-stream
reports that at startup.

### Which tables are accepted

Decided by the project owner.

A table is accepted if it has a primary key, or a replica identity that names
a unique index. The key is made of the columns Postgres sends to identify a
row in updates and deletes:

| Replica identity | Key |
|---|---|
| `DEFAULT`, with a primary key | the primary key |
| `USING INDEX` | the index's columns |
| `FULL`, with a primary key | the primary key |
| `DEFAULT` without a primary key, `FULL` without a primary key, or `NOTHING` | refused |

A table set to `NOTHING` is refused even when it has a primary key, because
Postgres rejects updates and deletes on such a table once it is in a
publication.

Until slice 2.1, the large-value rule below narrows this. A table with columns
that can hold large values must be `FULL`, and `FULL` needs a primary key, so
until 2.1 such a table needs a primary key even if it has a replica identity
index. The project owner decided this after the design review. The other
option was to accept `FULL` with a unique index as the key, plus a config
setting to choose among several indexes. It was rejected because the setting
would be pointless after 2.1. For these tables, S9's message gives
`ALTER TABLE <table> ADD PRIMARY KEY USING INDEX <index>;` first. The index
already meets the requirements, so it is not rebuilt.

Tables without a key are common at real companies. Supporting them needs its
own design, probably insert-only with a generated key. It is recorded as a
known limit.

### Replication client: `pgwire-replication`

This is Claude's recommendation. The project owner asked for a recommendation
and took it.

`pgwire-replication` (0.5) handles the replication connection, TLS (including
`verify-full`), SCRAM, keepalives, and progress reports to the slot. It can run
plain SQL on the same connection before streaming starts, so the startup checks
need no second client. slip-stream decodes the `pgoutput` messages itself,
straight into Arrow.

Considered:

- **`pges-replication`.** It parses connection strings the way libpq does, and
  it decodes `pgoutput` into its own types. It cannot run SQL on its
  connection, so the checks would need `tokio-postgres` as well: two clients
  and two TLS setups. It is at version 0.2, was written for another project,
  and has no other visible users.
- **A fork of `rust-postgres` with replication added** (Materialize's, used by
  Supabase's ETL and by dbmazz). It would be a git dependency on someone
  else's fork.
- **Our own replication protocol on `postgres-protocol`.** It would mean owning
  TLS and authentication edge cases that existing crates already handle.
- **`tokio-postgres` alone.** It still cannot open a replication connection.

If `pgwire-replication` were ever abandoned, the code slip-stream owns (the
decoding into Arrow) would carry over to another transport.

### Connection strings: slip-stream keeps its own parser

This is Claude's call, following from the client choice. It reverses the note
"Carried into slice 1.2" in `first-release.md`.

That note planned to hand connection strings to the client library's parser.
`pgwire-replication` has no parser. `tokio-postgres`'s parser rejects
`sslmode=verify-ca`, `sslmode=verify-full`, and `sslrootcert`, so using it
would force weaker TLS on anyone who relies on certificate checks.

So slip-stream keeps the parser from slice 1.1 and builds the client's settings
from its result. The note's intent still holds: the summary shows exactly what
the client will use, and no error repeats a connection value. The 1.1 rule that
a URL must name a user, host, and database also stays. For a long-running
service, settings that are spelled out are clearer than defaults.

### The file shows what every destination receives

Claude's proposal, accepted by the project owner.

The file holds upserts, deletes, truncates, and position markers, not
Postgres's inserts and updates. Later, a model's output no longer matches
source operations one to one (for example, a row leaving a filter is a
delete). The file therefore shows the contract.

### Large values

Claude's proposal, accepted by the project owner.

Postgres leaves unchanged large ("TOASTed") values out of update messages.
Until slice 2.1 adds table mirrors, slip-stream has no copy to fill them in. If
slip-stream stopped when this happened, every restart would hit the same change
again, because the slot is kept. So the problem is caught at startup instead.
A table with any column that can hold a large value must be set to
`REPLICA IDENTITY FULL`, and slip-stream refuses it otherwise. With `FULL`,
Postgres includes the old row in full, and the missing value is taken from it.

A column can hold a large value when its type has variable length and its
storage is not `plain` (`pg_attribute.attlen = -1` and `attstorage <> 'p'`).
In practice this covers text, varchar, jsonb, bytea, arrays, and numeric, so
nearly every table needs `FULL` until slice 2.1.

## Configuration

A `postgres` source gains three required keys:

```toml
[source.app]
kind         = "postgres"
host         = "db.internal"
database     = "app"
user         = "replicator"
password_env = "APP_PG_PASSWORD"
table        = "public.orders"
publication  = "slip_stream"
slot         = "slip_stream_app"
```

| Key | Required | Meaning |
|---|---|---|
| `table` | yes | The table to follow, written `schema.table`, or `table` for schema `public`. Matched exactly against the catalog, with no case folding and no quoting. |
| `publication` | yes | An existing publication that includes the table. |
| `slot` | yes | An existing logical replication slot that uses `pgoutput`. |
| `sslmode` | no | Only in the form with `host`, `database`, and `user`. The URL forms take it as a URL parameter. One of `disable`, `prefer`, `require`, `verify-ca`, `verify-full`. The default is `prefer`, as in libpq. |
| `sslrootcert` | no | Same placement as `sslmode`. A PEM file of trusted root certificates, relative to the config file's folder, or `system` for the root certificates bundled with the TLS library (Mozilla's list, not the operating system's store). |

TLS settings follow libpq wherever `pgwire-replication` allows it. Where it
cannot match libpq, slip-stream refuses the setting rather than quietly doing
something else. These are Claude's calls, made after the design review:

- `require` with an `sslrootcert` checks the certificate chain, as in libpq.
  slip-stream passes it to the client as `verify-ca`.
- `verify-ca` and `verify-full` need an `sslrootcert`. libpq would fall back to
  `~/.postgresql/root.crt`, but slip-stream reads no file it isn't told about.
- `sslrootcert = system` is allowed only with `verify-full`, as in libpq. It is
  also what `sslmode` defaults to when `system` is given without one. The guide
  explains that `system` means the bundled roots.
- An `sslrootcert` with `disable` or `prefer` is refused, because it would have
  no clear meaning.

URL query parameters are now used, not just kept. A parameter slip-stream does
not act on is an error, because ignoring `sslmode=verify-full`, for example,
would silently weaken the connection. `sslmode` and `sslrootcert` are honored.
`password` and `sslpassword` keep their 1.1 rules. The builder may honor more
parameters, but only ones that `pgwire-replication` actually acts on.

New kinds of config mistake, numbered on from the 1.1 list. Each one has its
own message and its own test.

19. A `slot` that breaks Postgres's slot name rule: lowercase letters, digits,
    and underscores, at most 63 bytes.
20. A `publication` that is not lowercase letters, digits, and underscores, or
    is over 63 bytes. This is Claude's call. It avoids quoting the name inside
    the replication command, and any publication created with an unquoted name
    already fits.
21. A `table` that is not `table` or `schema.table`: an empty part, more than
    one dot, or a part over 63 bytes.
22. An `sslmode` that is not one of the five values, or an `sslrootcert` file
    that is missing or unreadable.
23. A URL parameter slip-stream does not act on. The message names the
    parameter and never its value.
24. A TLS combination refused above: `verify-ca` or `verify-full` without an
    `sslrootcert`, `sslrootcert = system` with a mode other than `verify-full`,
    or an `sslrootcert` with `disable` or `prefer`.

A missing `table`, `publication`, or `slot`, and wrong value types, are covered
by the existing 1.1 kinds.

## The source-setup guide

A new document, `docs/postgres-source-setup.md`. Slice 4.10's quick-start will
build on it. It covers:

- Setting `wal_level = logical`, which needs a restart.
- A role with the `REPLICATION` attribute. Managed providers use their own
  equivalent, which slice 4.10 covers. Grant `SELECT` on the table too, since
  slice 1.4 needs it.
- Checking that the table has a key, before adding it to a publication. A
  table without a key in a publication makes Postgres reject every update and
  delete on it, including the application's.
- `ALTER TABLE ... REPLICA IDENTITY FULL` for tables with large-value columns,
  and why it is needed until slice 2.1.
- `CREATE PUBLICATION ... FOR TABLE ...`, publishing all four operations, which
  is the default.
- `SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput');` as the
  last step. A slot holds history from the moment it is created. A slot made
  before its publication cannot be read on Postgres 14 to 17. A slot made
  before `REPLICA IDENTITY FULL` holds updates without their old rows.
- `max_slot_wal_keep_size`: what it caps, that it applies to every slot on the
  server, that it takes a reload rather than a restart, and that a slot
  exceeding it is invalidated, so slip-stream must start over with a new slot
  and a new file.
- How to see how much WAL a slot is holding, from `pg_replication_slots`.
- Retiring a pipeline: drop the slot (which stops it holding WAL) and the
  publication.

Facts in the guide are checked against the current Postgres documentation, not
written from memory.

## Startup

In order:

1. Load the config and print the summary, as in slice 1.1. Config mistakes
   stop here with exit code 1.
2. If the destination is not `jsonl`, stop: the Postgres destination arrives
   in slice 1.3.
3. Open the file and take an exclusive lock on it. If the file exists, check
   its header (see "The file").
4. Connect to the source and run the startup checks below over the same
   replication connection, before streaming starts. The connection pins
   `DateStyle=ISO`, `IntervalStyle=postgres`, `TimeZone=UTC`,
   `extra_float_digits=3`, and `bytea_output=hex` through the startup
   `options`, so the text form of values does not depend on server defaults.
5. Recover the file's tail (see "Resuming") and compare the file's position
   with the slot's.
6. Start replication from the slot with `pgoutput` protocol version 1. Whole
   transactions then arrive after they commit, in commit order.

### Startup checks

Each problem has its own message and its own test. Messages name the
configured slot, publication, and table, and never a secret.

The checks run in this order: server, table, publication, slot, file. The slot
comes last so that someone fixing problems one message at a time creates the
slot last, as the guide says. This order is Claude's call, made after the
design review.

| # | Problem | The message includes |
|---|---|---|
| S1 | Cannot connect: name lookup, refused, timeout, TLS failure, or a certificate check failure. | `user@host:port/database` and the reason |
| S2 | The server rejects authentication. | |
| S3 | The role cannot open a replication connection. | `ALTER ROLE ... WITH REPLICATION`, and a note that managed providers have their own equivalent |
| S4 | The server is older than Postgres 14. | the server's version |
| S5 | `wal_level` is not `logical`. | that it needs `wal_level = logical` and a restart |
| S6 | The table does not exist. | near names in that schema, when one is close |
| S7 | The table is not an ordinary table: a view, materialized view, foreign table, partitioned table, or partition. | what it is |
| S8 | The table has no key (see the table under "Which tables are accepted"). | `ALTER TABLE ... ADD PRIMARY KEY` or `ALTER TABLE ... REPLICA IDENTITY USING INDEX` |
| S9 | The table has columns that can hold large values and is not `REPLICA IDENTITY FULL`. | those columns; for a table without a primary key, `ALTER TABLE <table> ADD PRIMARY KEY USING INDEX <index>;` first; then `ALTER TABLE <table> REPLICA IDENTITY FULL;`; and that a slot created before this change must be recreated afterwards |
| S10 | The publication does not exist. | `CREATE PUBLICATION <publication> FOR TABLE <table>;`, and that a slot created before the publication must be recreated afterwards |
| S11 | The publication does not publish all of insert, update, delete, and truncate. | `ALTER PUBLICATION <publication> SET (publish = 'insert, update, delete, truncate');` |
| S12 | The publication does not include the table. | `ALTER PUBLICATION <publication> ADD TABLE <table>;` |
| S13 | The publication filters the table's rows or columns (Postgres 15 and later). | that the table must be published whole |
| S14 | The slot does not exist. | `SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput');` |
| S15 | The slot is physical, uses another plugin, or belongs to another database. | which of these |
| S16 | The slot is in use by another process. | that process's id |
| S17 | The slot has been invalidated. | that changes since are lost, that `max_slot_wal_keep_size` is the usual cause, and that the fix is a new slot and a new file |
| F1 | The file exists but is not a slip-stream change file. Nothing in it is changed. | |
| F2 | The file was written for another server, database, table, or slot. | which one differs |
| F3 | Another slip-stream process holds the file's lock. | |
| F4 | The slot's confirmed position is past the file's last marker, so changes in between are missing from the file. | both positions |
| F5 | The file cannot be created, opened, or written. | the path and the reason |
| F6 | The slot's confirmed position is behind the file, at a position this file never recorded. The slot was most likely replaced, for example after a restore. Continuing would skip changes. | both positions, and that the fix is a new file |
| F7 | The server's timeline differs from the file's, so a failover or a restore happened. The file may hold transactions the server no longer has. | both timelines, and that the fix is a new slot and a new file until slice 4.6 |

Recreating the slot, as S9 and S10 advise, loses nothing as long as
slip-stream has not written to the file yet.

F6 and F7 are Claude's calls, made after the design review. Without them, a
slot recreated after a restore or failover, with its position behind the
file's, would have its new changes skipped without any warning.

S13 is refused because the destination must be a copy of the whole table. The
snapshot in slice 1.4 reads the whole table, and a publication filter would
make live changes disagree with it. Models (1.6) and mirrors (2.1) do their own
filtering and trimming.

The checks use only `SELECT`s on catalog views and settings, plus the
replication commands `IDENTIFY_SYSTEM` and `START_REPLICATION`.

## Reading changes

The key columns are taken from the catalog at startup and stay fixed for the
run. Changes are tracked by the table's relation id, so other tables in a
shared publication are ignored.

| Postgres sends | The file gets |
|---|---|
| Insert | an upsert with the new row |
| Update, key unchanged | an upsert with the new row |
| Update, key changed | a delete of the old key, then an upsert with the new row |
| Delete | a delete with the key |
| Truncate including the table | a truncate |
| Commit | a commit marker |

- With `FULL`, Postgres sends the whole old row on every update. A key change
  is detected by comparing the old and new key columns. A value left out of
  the new row is taken from the old row.
- Without `FULL`, Postgres sends the old key only when it changed.
- An update that leaves out a value slip-stream has no copy of stops the
  process with an error explaining that the change cannot be recovered and how
  to start over. The startup check S9 prevents this. It can still happen if a
  large-value column is added to a table without `FULL` while slip-stream runs.
  This is a known limit.
- Column changes while running: when a Relation message shows non-key columns
  added, dropped, or retyped, later rows follow the new columns. A change that
  affects a key column stops the process with an error. Slice 4.7 defines
  proper handling.
- A row holds the columns Postgres sends. Generated columns are not sent
  unless the publication publishes them, which Postgres 18 allows.
- Rolled-back transactions never arrive. Logical messages and origin messages
  are ignored.
- Lines are written as changes arrive. A transaction is never held in memory
  whole.

## The file

```
{"slip_stream":"changes","version":1,"system_id":"7381234567890123456","timeline":1,"database":"app","table":"public.orders","slot":"slip_stream_app","slot_start":"0/16B0000"}
{"table":"public.orders","op":"upsert","key":{"id":42},"row":{"id":42,"customer_id":7,"total":"129.50","note":null}}
{"table":"public.orders","op":"delete","key":{"id":17}}
{"commit":"0/16B3748","committed_at":"2026-12-09T14:03:11.204517Z"}
{"table":"public.orders","op":"truncate"}
{"commit":"0/16B3A10","committed_at":"2026-12-09T14:03:12.000913Z"}
{"progress":"0/16C0000"}
```

- **Header.** The first line is written only when the file is created. It
  records:
  - the server's system identifier and timeline (from `IDENTIFY_SYSTEM`);
  - the database, the table, and the slot;
  - `slot_start`, the slot's confirmed position when the file was created.

  Positions only make sense for one server history and one slot, so a file is
  never continued against another one (F2, F6, F7). Adding
  a header is Claude's call: it lets slip-stream tell its own file from someone
  else's, so it never cuts lines from a file it did not write.
- **Change lines.** `key` holds the key columns in key order. `row` holds the
  row's columns in table order.
- **Values.** `smallint`, `integer`, and `bigint` are JSON numbers. `boolean`
  is `true` or `false`, and NULL is `null`. Every other value is a JSON string
  holding Postgres's text form, under the session settings pinned at startup.
- **Commit markers** end each transaction that touched the table. `commit` is
  the transaction's end position, which is the position slip-stream confirms
  to the slot. Positions use Postgres's `X/Y` form. `committed_at` is the commit
  time in UTC with microseconds.
- **Progress markers** record a position reached while the table was quiet
  (see below). They carry no changes.
- An existing file is appended to. It is never rewritten, except for cutting
  off its unfinished tail at startup.

## Confirming progress and resuming

- **Confirming.** A position is confirmed to the slot only after its marker
  line has been written and the file flushed to disk (`fsync`). How often to
  flush is the builder's call, within two limits: under steady load, a
  confirmation within about a second; when the stream goes quiet, a prompt
  flush.
- **Quiet periods.** While the table sees no changes, other activity on the
  server still moves the stream forward. If no transaction for the table has
  arrived for a while (the builder picks the interval, around 10 seconds), and
  the server reports a later position between transactions, slip-stream writes
  a progress marker, flushes, and confirms it. This keeps a quiet table's slot
  from holding WAL. Positions reported in the middle of a transaction are never
  used.
- **The invariant.** The slot's confirmed position is never past the file's
  last flushed marker. It is always either the header's `slot_start` or the
  position of one of the file's markers, because those are the only positions
  slip-stream ever confirms. Any other position means the slot is not the one
  this file was confirming (F4 or F6).
- **Recovering the tail.** Everything before the slot's confirmed position was
  flushed before it was confirmed. At startup, slip-stream reads backward from
  the end of the file only as far as the last marker at or before that
  position. It checks the lines after that point and cuts the file at the first
  line that does not parse, then back to the last marker before the cut. This
  removes a transaction cut short by a crash, and any damage after the last
  flush left by a power loss. A file with a header and no marker is cut back to
  the header. The work is proportional to the data written since the last
  confirmation, never to the file's size. The same backward read checks that
  the slot's position matches a marker exactly, or matches `slot_start`. The
  read is capped (the builder picks the cap). Not finding a match within the
  cap is F6, since a matching slot is never more than a few seconds behind.
- **Timeline.** The server's timeline must equal the header's. Otherwise
  slip-stream stops with F7.
- **The file's position** is its last marker after recovery, or none if it has
  no marker yet.
- **Gaps.** If the file has a position and the slot's confirmed position is
  past it, slip-stream stops with F4. If the file has no position yet, which
  means it is new, slip-stream starts at the slot's position.
- **Skipping.** Transactions whose end position is at or before the file's
  position are skipped entirely. The engine tells them apart by their begin
  position, as the source contract below describes. After a crash between the flush and the
  confirmation, the file can be ahead of the slot. That is expected, and the
  file's position can be confirmed right away.

## Stopping and failures

- `SIGINT` or `SIGTERM`: stop reading, flush, confirm the last marker, and exit
  0. Lines after the last marker are removed at the next start.
- A lost connection, a server error while streaming, a message slip-stream
  cannot decode, or a failed write or flush: log the error and exit 1. Nothing
  past the last flushed marker is confirmed. A restart resumes.
- On Postgres 14 to 17, a slot created before its publication fails while
  streaming with `publication "..." does not exist`. That error gets its own
  message: the slot was created before the publication and must be recreated.
  Recreating it loses nothing if the file has no markers yet. Otherwise the
  file must start over too.
- Exit codes: 0 after a clean stop, 1 for any error (config, source setup, or
  while running), 2 for a command-line usage error.

## Command line and output

`slip-stream run --config <path>` now runs until it is stopped. The summary
gains the table, publication, slot, and the source's `sslmode`. The exact
layout is the builder's call. For example:

```
loaded /srv/slip/pipeline.toml
  source       app  postgres  replicator@db.internal:5432/app  password from $APP_PG_PASSWORD  sslmode verify-full
  destination  out  jsonl     /srv/slip/out/changes.jsonl
  table        public.orders  publication slip_stream  slot slip_stream_app
  state dir    /srv/slip/state
  models       2 in /srv/slip/models: customers, orders
```

Log lines go to stderr. At minimum, they report:

- the connection and server version;
- that the checks passed;
- where streaming starts, either resuming after a position or starting at the
  slot's position;
- a clean stop and its position;
- errors.

Individual changes are not logged.

The example pipeline switches to a `jsonl` destination and gains `table`,
`publication`, and `slot`.

## Contracts: first forms

These are behavioral. Their shape in code is the builder's call, with one
condition: nothing outside the Postgres source may depend on Postgres, except
through an opaque, ordered position type.

### Source contract

- The engine asks the source for changes after a given position, or from the
  start of the source's stream when there is none. The source may still yield
  transactions at or before that position, and the engine skips them.
- In commit order, the source yields, for each transaction: its begin (commit
  time and a begin position), change batches for the tracked table, truncates,
  and its commit (end position). Between transactions it may also yield
  progress (a position).
- Positions follow three rules, which the engine's skipping depends on:
  - a transaction's begin position is at or after the previous transaction's
    end, and strictly before its own end (for Postgres, the start of the
    commit record);
  - end positions strictly increase;
  - after progress at a position, every transaction still to come has a begin
    position at or after it.
- The engine skips a transaction when its begin position is below the
  destination's position. The begin position is used because the engine has
  to decide before the transaction's changes arrive, and the end is only known
  at its commit. A source that gave the end position at the begin would have
  its last written transaction written again after every restart.
- The engine tells the source when a position is durable. The source treats
  nothing as consumed until then. On a clean stop, the engine asks the source
  to deliver its last confirmation before closing.
- The source owns its own startup checks.
- In code, the contract is the `Source` trait. Only the code that picks a
  source by its configured kind names a particular source.

### Arrow change format

- A change batch is an Arrow `RecordBatch` of changes to one table, in order,
  all from one transaction. A transaction may span several batches. A batch is
  capped by row count, so its memory does not depend on the transaction's size.
- Its columns are an operation column (upsert or delete) followed by the
  table's columns in table order, all nullable. In a delete, the non-key
  columns are null.
- The key columns, in key order, are marked in the schema.
- Types: `Int16`, `Int32`, and `Int64` for `smallint`, `integer`, and
  `bigint`; `Boolean` for `boolean`; `Utf8` holding the text form for
  everything else. Slice 1.7 widens this.
- A truncate is its own event, not a row.

### Destination contract

- At startup, the destination reports the last position it holds durably, or
  none.
- It receives, in order: change batches, truncates, and transaction ends with
  their positions. It may also receive progress positions.
- A flush makes everything received durable and returns the position now
  durable. The engine confirms that position to the source, and never anything
  later.
- The engine skips transactions at or before the destination's position, so in
  normal operation a destination sees each transaction once. The roadmap's rule
  still stands: delivery is at least once, and destinations must handle a
  transaction they have already applied.

## Testing

- **A throwaway Postgres.** The tests find the Postgres programs through
  `SLIP_STREAM_PG_BIN`, or else through `pg_config --bindir` on the `PATH`. Each
  test binary starts one server, with `wal_level = logical`, in a temporary
  folder on a free port, and stops it at the end. Tests use their own tables,
  publications, and slots, so they can run in parallel. If the Postgres
  programs cannot be found, the tests fail with a message naming
  `SLIP_STREAM_PG_BIN`. They are never skipped silently.
- **Two Postgres versions.** The suite runs against Postgres 14, the oldest
  supported and already installed through Homebrew, and against a current
  version (18 or later), which the project owner installs. Several behaviors
  differ between them:
  - 14 sends a begin and a commit even for transactions that touch no
    published table;
  - row and column filters exist only from 15;
  - the columns that report slot invalidation differ by version;
  - a missing publication is handled differently in 18.

  Catalog queries adapt to the server's version. S13 cannot occur on 14. This
  is Claude's call, made after the design review.
- **Checks that need a different server.** S4 (a server older than 14) is
  tested by a unit test of the version check. S5 (`wal_level` not `logical`)
  starts a second throwaway server with `wal_level = replica`.
- **Unit tests:**
  - decoding `pgoutput` messages from captured bytes;
  - turning changes into upserts and deletes;
  - recovering the file's tail: a partial line, a partial transaction, no
    marker, damage after the last flush, and a file that is not slip-stream's;
  - the new config mistakes.
- **End-to-end tests** run the binary against the throwaway server:
  - each kind of change, including a key-changing update and a truncate;
  - NULLs, and both typed and text values;
  - interleaved transactions arriving in commit order;
  - rolled-back transactions and changes to other published tables not
    appearing;
  - each startup check S1 to S17 and F1 to F7;
  - a slot created before its publication;
  - a clean stop and resume;
  - a quiet table's slot moving forward;
  - secrets never appearing in output.
- **The kill test.** A writer runs random inserts, updates, deletes, and the
  occasional truncate against the table, in transactions of varying size.
  slip-stream is killed with `SIGKILL` at random points and restarted several
  times. At the end:
  - replaying the file onto an empty map gives exactly the table's contents;
  - commit markers have strictly increasing positions, with none repeated.

  This is a small version of the slice 1.5 harness, enough to show this
  slice's "done when".

## Done when

Everything below holds on both Postgres 14 and the current version.

- Against a table under random changes, with slip-stream killed and restarted
  at random points, the file replays to exactly the table's contents. Every
  transaction's marker appears once, in commit order.
- Each startup problem above, and each new config mistake, has its own message
  and test. The fix is shown wherever it is SQL.
- No secret appears in any output, checked with known passwords.
- Following the setup guide on a fresh local Postgres gives a running pipeline.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` pass.

## Constraints

- Rust 1.100 stable, edition 2024, as in slice 1.1.
- New dependencies:
  - `pgwire-replication` 0.5, with its default features (`tls-rustls`,
    `scram`);
  - `tokio`;
  - the Arrow crates from arrow-rs, at the version the current DataFusion
    release uses, so slice 1.6 does not force a bump.

  The builder picks the crates for JSON, logging, and signal handling. Still
  not in this slice: `tokio-postgres` and DataFusion.
- slip-stream runs no SQL that changes the source.
- The secret rules from slice 1.1 hold. Errors from `pgwire-replication` and
  from the server may be shown, since neither repeats the password. Tests
  check this with a known password.
- Never call `std::env::set_var`, as in slice 1.1.

## Known limits after this slice

These go into `first-release.md`.

- Rows that existed before the slot's position never appear. The snapshot is
  slice 1.4.
- Tables with columns that can hold large values must be
  `REPLICA IDENTITY FULL` until slice 2.1, which also means they need a
  primary key. A replica identity index alone is not enough until then.
- Tables with neither a primary key nor a replica identity index are not
  supported. They are common and need their own design.
- Partitioned tables and partitions are not supported.
- A publication that filters the table's rows or columns is refused.
- A lost connection stops the process. Slice 4.6 adds reconnecting.
- A change to a key column while running stops the process (slice 4.7).
- A large-value column added to a table without `FULL` while running can stop
  the process on a change that cannot be recovered.
- After a failover or a restore of the source, a pipeline must start over with
  a new slot and a new file. Slice 4.6 defines how to continue.

## Left to the builder

- Module layout, types, error types, and the shape of the contracts in code.
- Arrow details: the operation column's type, how key columns are marked, and
  the batch size cap.
- Flush timing and the quiet-period interval, within the rules above.
- The logging crate and log format, and the layout of the new summary lines.
- How tests start Postgres, beyond the rules above.
- Which URL parameters to honor beyond `sslmode` and `sslrootcert`.
- The exact wording of messages, each pinned by a test.
- Whether a clean stop removes a partial transaction at once or leaves it for
  the next start.

## Changes to other documents

Made together with this design, in `docs/first-release.md`:

- **1.2:** the source is set up by its owner, slip-stream creates nothing on
  it, and the file resumes after restarts.
- **1.4:** the snapshot is taken after the slot exists. Rows briefly show older
  values while the replay catches up.
- **1.6 and 2.1:** "primary key" becomes "the table's key".
- **1.8:** the state store and kill-and-restart testing remain. The file
  already resumes from its own position from 1.2 onward.
- **4.10:** builds on the source-setup guide.
- **The large-values known limit:** now enforced at startup.
- **New known limits:** keyless tables, partitioned tables, and filtered
  publications.
- **The "Carried into slice 1.2" note:** replaced by a pointer to this design.
