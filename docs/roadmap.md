# slip-stream roadmap

Status: draft from the first design session, 2026-12-09. Not yet approved.

## What this is

A streaming transformation engine. It reads changes from a source, applies SQL
transformations, and pushes the results to a destination as they arrive.

It is in the spirit of RisingWave and Materialize but is not a clone of them.
It runs as one process, needs no cluster, and is meant to be extremely
efficient on minimal resources.

The first use case is Postgres to Postgres: read changes from one Postgres,
transform them with joins, and keep tables in a second Postgres current. The
second Postgres powers search or analytics. Lag between source and destination
should be milliseconds ideally and low seconds at worst.

## How this roadmap is used

- Items are taken on one at a time, in order.
- Each item is split into slices. The slices for the first release are listed
  in `first-release.md`.
- Each slice is brainstormed, planned, and implemented on its own.
- Detailed design belongs in the slices, not in this document.

## Decisions so far

Decided in the first design session:

| Topic | Decision |
|---|---|
| Shape | A pipeline, not a database. Results are pushed onward. There is no query serving. |
| Transformation language | SQL. |
| How pipelines are defined | SQL files ("models") loaded at startup. Backfilling and adding new models must be supported. |
| First source and destination | Postgres to Postgres. |
| First transformations | Joins. Running totals and windows come later. |
| State | On disk and indexed for join lookups, because tables hold millions of rows. |
| State store | redb. |
| Destinations | Not locked to Postgres. Other destinations must be possible later. |
| Engine approach | DataFusion understands the SQL (parsing, type checking, column pruning) and evaluates expressions. Its execution engine is not used. Arrow is the data format in flight. Everything stateful is ours: incremental joins, on-disk state, reading sources, writing destinations, recovery, and backfill. |

Working assumptions. These are Claude's calls. Each is confirmed or revisited
in the slice that first depends on it.

- **Language:** Rust, which follows from redb and DataFusion.
- **Storage interface:** redb sits behind a narrow interface so another store
  (fjall) could replace it if real workloads call for it.
- **Table mirrors:** each source table is mirrored locally once, trimmed to the
  columns that models use, indexed by join key, and shared by every model.
- **Destination contract:** every model's output has a key. A destination
  receives keyed upserts and deletes with a position marker. Delivery is
  at-least-once and safe to replay. Destinations that cannot update in place
  receive the change log instead.
- **Source contract:** sources get the matching contract, so a non-Postgres
  source can be added later.
- **Adding a model:** add a SQL file and restart. Running models keep their
  state and are not rebuilt.
- **Derived copy:** the destination can always be rebuilt from the source.
- **Correctness testing:** compare the destination against the same query run
  directly on the source Postgres, under random inserts, updates, and deletes.

## Ground rules for every item

- One process and one binary. No cluster and no companion services.
- Work is proportional to the size of the change, never the size of the table.
- Memory stays bounded as tables grow. Table-sized state lives on disk.
- Unsupported SQL fails at startup with a clear message. It never runs with a
  different meaning. (Claude's addition.)
- No query load on the source in steady state. Only snapshots for backfill
  read from it. (Claude's addition.)

## First release: Postgres to Postgres with joins

Every slice for these four items is listed in `first-release.md`.

The order puts a thin end-to-end path first, so every later item is built and
tested against a real source and a real destination. The riskiest pieces
(incremental joins, then backfill) follow as soon as there is a harness to
verify them.

### 1. One table, end to end

**Outcome:** one process keeps a filtered, reshaped copy of a single Postgres
table current in a second Postgres.

**Includes:**

- Project setup and configuration.
- Reading Postgres: an initial snapshot, then live changes, with no gaps or
  duplicates in the result.
- SQL models limited to one table: column selection, expressions, and `WHERE`.
- The destination contract, a Postgres destination, and a JSON-lines file
  destination that proves the contract and helps debugging.
- Restart and crash recovery.
- Lag measurement.
- The test harness that compares the destination against the source.

**Leaves out:** joins, on-disk table state, and adding models later.

**Done when:** a table with a few million rows is copied and then stays in step
through inserts, updates, and deletes. Killing the process at any point and
restarting converges to the right result. Lag is measured and reported.

### 2. Joins with on-disk state

**Outcome:** models can join tables, and the result stays correct when a row on
any side changes.

**Includes:**

- Table mirrors and join-key indexes in redb, behind the storage interface.
- Inner and left joins on equality conditions.
- Two tables first, then three or more.
- Several models sharing the same mirrors.
- State and source position saved together, so a restart resumes exactly.

**Leaves out:** right and full joins, non-equality join conditions, and
grouping.

**Done when:** joined models over tables with millions of rows match the source
query under random changes on every side. Memory stays within a fixed budget
regardless of table size.

### 3. Backfill and model changes

**Outcome:** models can be added, changed, and removed on a pipeline that is
already running.

**Includes:**

- A new model fills from existing data and then goes live.
- When a new model needs a table or columns not yet mirrored, only that table
  is read from the source.
- Existing models keep their state and their lag while this happens.
- Defined behavior for a changed model and for a removed model.

**Leaves out:** adding models without a restart.

**Done when:** a model added under live load converges to the right result
while existing models stay within the lag target.

### 4. Ready to run for real

**Outcome:** lag and resource targets are met, and failures are handled
predictably.

**Includes:**

- Writing immediately when traffic is light and batching when it is heavy.
- Bounded memory and backpressure.
- Destination outages.
- A lost or far-behind replication slot.
- Very large source transactions.
- Source schema changes, which stop the affected models with a clear error.
- A metrics endpoint, and a command that checks models without running them.
- A benchmark on a reference machine.
- Packaging as a single binary and a container image.

**Done when:** the targets are met on the reference machine and the failure
tests pass.

**Targets:** lag is milliseconds ideally and low seconds at worst. The
reference machine size and the peak change rate are not set yet. Set them when
this item is sliced.

## After the first release

The order of these items is open.

| # | Item | Outcome | Origin |
|---|---|---|---|
| 5 | Grouping and running totals | `GROUP BY` with counts, sums, minimums, maximums, and averages that adjust as rows change. | Requested as a later addition. |
| 6 | Windows | Window functions and time windows, including late and out-of-order data. | Requested as a later addition. |
| 7 | A second real destination | Proof that the engine is not tied to Postgres. A search engine or an analytics store are the candidates. Which one is undecided. | Requested as a future need. |
| 8 | A second source | A non-Postgres source, toward "take any data." | From the original goal. |
| 9 | Models built on other models | A model can read another model's output. | Claude's suggestion. |
| 10 | Adding models without a restart | New SQL files are picked up while the process runs. | Claude's suggestion. |

## Not planned

- Acting as a database: serving queries or accepting ad hoc SQL.
- Running as a cluster, or spreading one pipeline across machines.
