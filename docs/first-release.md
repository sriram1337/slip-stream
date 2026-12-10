# slip-stream first release: slices

Status: draft, 2026-12-09. Not yet approved.

The first release is Postgres to Postgres with joins. It covers items 1 to 4
of `roadmap.md`. This document lists every slice needed to ship it.

Slices are taken one at a time, in the order listed. Each one is brainstormed,
planned, and implemented on its own. An entry says what the slice delivers and
how we know it is done. How it is built is decided in that slice's brainstorm.

"The harness" below means the comparison test harness from slice 1.5.

| Item | Slices |
|---|---|
| 1. One table, end to end | 9 |
| 2. Joins with on-disk state | 7 |
| 3. Backfill and model changes | 6 |
| 4. Ready to run for real | 11 |

## 1. One table, end to end

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 1.1 | Project skeleton and configuration | The Rust project and one binary. A configuration file names sources, destinations, and the state directory. Model files load from a directory. Secrets come from the environment. | The binary starts from a configuration file and reports the pipeline it loaded. Each kind of configuration mistake gets a clear message. |
| 1.2 | Live changes from Postgres to a file | The engine follows one Postgres table through logical replication and writes each insert, update, and delete as a JSON line. This sets the first form of the source contract, the Arrow change format, and the destination contract. The table is named in configuration for now. | Every change to the table appears in the file, in commit order, with its key. |
| 1.3 | Postgres destination | The engine creates the destination table and applies keyed upserts and deletes to a second Postgres. | Live changes to the source table show up in the destination table. Applying the same changes twice gives the same result. |
| 1.4 | Initial snapshot and handoff | Rows that already exist are copied first. Live changes then follow from exactly where the snapshot ended. | Starting against a table that is being written to gives a destination with no missing rows and no duplicates. |
| 1.5 | Comparison test harness | A repeatable test that runs random inserts, updates, and deletes against the source, then compares the destination with the source. | The harness passes for a whole-table copy. It fails when a change is deliberately dropped. |
| 1.6 | SQL models on one table | Model files replace the configured table list. A model selects columns, computes expressions, and filters with `WHERE` over one table. DataFusion parses and checks the SQL. The output key comes from the table's primary key. A pipeline can hold several models. | The harness passes for filtered and reshaped models, including rows that move into and out of a filter. Unsupported SQL is refused at startup with a message naming the model and the construct. |
| 1.7 | Postgres type coverage | A defined mapping from Postgres types to Arrow and back. Common types are covered fully. All other types travel as text and are restored at a Postgres destination. | A table with a column of every listed type arrives with identical values, including NULLs and extreme values. |
| 1.8 | Restart and crash recovery | A local state store (redb behind the storage interface) records the source position. The engine resumes from it after a restart. It confirms progress to the source only after the destination has the data. | The harness passes with the process killed at random points and restarted. |
| 1.9 | Lag measurement | Lag per model, measured from source commit to destination commit, reported in the logs. | Reported lag matches the lag the harness measures independently. |

Known limit until slice 2.1: Postgres leaves unchanged large values out of
update messages, and the engine has no local copy to fill them in yet. Tables
with large column values need `REPLICA IDENTITY FULL` until table mirrors
exist.

Carried into slice 1.2: when the Postgres client library arrives, connection
strings are handed to its parser instead of slip-stream's own URL parsing from
slice 1.1. slip-stream keeps only its secret rules: a `url` written in the
config file must not carry a password, and no connection value is ever printed.
The summary's `user@host:port/database` comes from the library's parsed result,
so it shows what the client will actually use. Load errors keep their line
numbers but use slip-stream's own message, not the library's error text, unless
that text is known never to repeat the value. The rule that a URL must name a
user, host, and database goes away, and the library's defaults apply.

## 2. Joins with on-disk state

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 2.1 | Table mirrors | Each source table a model reads is mirrored on disk, keyed by primary key and trimmed to the columns models use. The mirror is filled by the snapshot, kept current by live changes, and saved together with the source position. It supplies old row values, which removes the `REPLICA IDENTITY FULL` limit. | After random changes and random kills, each mirror equals its source table. Single-table models pass the harness with default replica identity. |
| 2.2 | Join-key indexes | Indexes over mirrors by join-key columns, with a key encoding that preserves order. An index is updated in the same commit as its mirror. | Looking up a join key returns exactly the matching rows after random changes and random kills. |
| 2.3 | Two-table inner join | A model can join two tables on equality. A change on either side finds its matches through the index and produces the right upserts and deletes. The output key is derived from both tables' keys. | The harness passes for inner joins with changes on both sides, including changed join keys and deletes. |
| 2.4 | Left joins | Left joins between two tables, including rows that move between matched and unmatched. | The harness passes for left joins, including the first match arriving and the last match leaving. |
| 2.5 | Joins across three or more tables | Chains and stars of inner and left joins in one model. The working assumption is that no intermediate join results are stored. | The harness passes for three-table and four-table models with changes on every table. |
| 2.6 | Models sharing mirrors | Several models over the same tables share one mirror per table and one index per join key. One source change updates every affected model. | Several overlapping models all pass the harness, and the state holds one mirror per table. |
| 2.7 | Scale check | A run with tables of several million rows, a configurable memory budget, and fixes for whatever the run exposes in snapshot loading and index building. | Joined models over tables of several million rows fill and then run within the memory budget. Fill rate and cost per change are recorded. |

## 3. Backfill and model changes

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 3.1 | Model catalog | The engine records the models it maintains and the state each one uses. At startup it compares the model files with that record and classifies each model as unchanged, new, changed, or removed. Unchanged models resume. The other cases stop with a clear message until their slices land. | A restart with unchanged models resumes with no rework. Each other case is detected and reported by model name. |
| 3.2 | Adding a model over mirrored tables | A new model fills its output from the local mirrors in small pieces between live changes, then goes live. The source is not read. | A model added under live load passes the harness. Existing models stay within the lag target while it fills. The source sees no snapshot. |
| 3.3 | Adding a model that needs a new table | The new table is snapshotted from the source and joined to the live stream while existing models keep running. | Same as 3.2, for a model that reads a table not yet mirrored. |
| 3.4 | Adding a model that needs new columns | When a model needs columns a mirror lacks, that one mirror is rebuilt from the source in the background and swapped in. | Same as 3.2, and existing models on that table run uninterrupted through the swap. |
| 3.5 | Removing a model | The engine stops maintaining a removed model and releases the mirrors and indexes only it used. What happens to its destination table is decided in this slice. | Unused state is gone from disk. The remaining models pass the harness. |
| 3.6 | Changing a model | Defined behavior when a model's SQL changes, including what happens to the destination table when its columns or key change. | A changed model converges to the result of its new SQL. Other models are unaffected. |

## 4. Ready to run for real

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 4.1 | Targets and benchmark | An agreed reference machine and peak change rate. A one-command benchmark that reports lag percentiles, memory, CPU, and disk. | The benchmark produces a baseline report for the release so far. |
| 4.2 | Low lag under light and heavy load | Changes are written immediately when the destination is idle and batched while a write is in flight. | Lag targets are met at light load and at the peak change rate on the reference machine. |
| 4.3 | Bounded memory and backpressure | Every buffer has a limit. The engine slows its reading when the destination falls behind. | With the destination slowed deliberately, memory stays within budget and the engine catches up afterwards. |
| 4.4 | Very large transactions | A source transaction that touches millions of rows is processed in pieces within the memory budget. | A single multi-million-row transaction is applied correctly within the memory budget. |
| 4.5 | Destination outages | When the destination is unreachable or returns errors, the engine pauses, retries, and resumes without losing or duplicating results. | The harness passes with the destination stopped for several minutes under load. |
| 4.6 | Source disconnects and replication slot trouble | The engine reconnects after a source restart. A lost or invalidated replication slot is detected and reported, with a defined way to rebuild. The amount of log the source is holding for the engine is reported. | The harness passes across a source restart. A dropped slot produces the defined behavior. |
| 4.7 | Source schema changes | Defined behavior for added, dropped, renamed, and retyped columns and tables. The working assumption is that changes touching no model are ignored and the rest stop the affected models with a clear error. | Each kind of schema change produces its defined behavior. |
| 4.8 | Metrics and health | A metrics endpoint with lag per model, change rates, state size, backfill progress, and replication slot lag. A health check. | The metrics agree with the benchmark's own measurements. |
| 4.9 | Model check command | A command that validates the configuration and every model against the live source without running the pipeline. It reports the state each model will need. | Every model error that would stop startup is reported by the check first. |
| 4.10 | Packaging and getting started | Release binaries, a container image, an example pipeline, and a quick-start guide that covers source setup on managed Postgres. | Following the guide on a clean machine gives a running pipeline against a managed Postgres. |
| 4.11 | Soak test and release | A 24-hour run with random changes, kills, and outages. | The run ends with no divergence and no memory growth, and the targets are still met. |

## Decisions waiting in slices

These need an answer from the project owner when the slice is brainstormed.

- **3.5:** what happens to a removed model's destination table.
- **3.6:** how a changed model is rebuilt, and whether readers see a gap while
  it rebuilds.
- **4.1:** the reference machine size and the peak change rate.
- **4.7:** how the engine behaves on each kind of source schema change.
