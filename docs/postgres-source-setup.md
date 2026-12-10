# Setting up a Postgres source

slip-stream reads changes from Postgres through logical replication. It never
creates or changes anything on the source: no tables, publications, slots, or
settings. Whoever owns the database does the setup below, once, and slip-stream
checks it at startup and refuses to run on a mistake, with a message saying
what to fix.

Do the steps in this order. The slot comes last, and the order matters (see
step 6).

You need Postgres 14 or later.

## 1. Set `wal_level = logical`

In `postgresql.conf`:

```
wal_level = logical
```

Changing `wal_level` needs a server restart. A reload is not enough. Check it
afterwards:

```sql
SHOW wal_level;
```

On a managed provider, this is a setting or a parameter group. Ask your
provider's docs how to turn on logical replication.

## 2. Create a role

The role slip-stream connects as needs the `REPLICATION` attribute, which lets
it open a replication connection. It also needs `LOGIN` and a password:

```sql
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD '<password>';
```

Grant it `SELECT` on the table, and `USAGE` on the table's schema if it is not
`public`. slip-stream does not read rows yet, but the initial snapshot in
slice 1.4 will:

```sql
GRANT USAGE ON SCHEMA public TO replicator;
GRANT SELECT ON TABLE public.orders TO replicator;
```

`REPLICATION` is a highly privileged attribute. Use it only on the role
slip-stream uses. Managed providers have their own equivalent (a role
membership, for example) instead of the attribute. Slice 4.10 will cover
them.

Your `pg_hba.conf` must also let this role connect to the database from the
machine slip-stream runs on. One line for the database is enough, for
example:

```
host  app  replicator  10.0.0.5/32  scram-sha-256
```

slip-stream opens a logical replication connection, which Postgres matches
against the database name (or `all`), as it does a normal connection. A line
with `replication` in the database column matches only physical replication
connections. slip-stream does not need one, and it would let the role copy
the whole cluster, with `pg_basebackup` for example. Reload the server after
editing `pg_hba.conf` (`SELECT pg_reload_conf();`).

Put the password in an environment variable, never in the config file.

## 3. Check that the table has a key

slip-stream accepts a table that has a primary key, or a replica identity that
names a unique index. Check before you add the table to a publication:

```sql
SELECT c.relreplident, i.indisprimary
FROM pg_class c
LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
WHERE c.oid = 'public.orders'::regclass;
```

`relreplident` is `d` for the default, `i` for an index, `f` for full, and
`n` for nothing. A row with `d` and `indisprimary` true is fine.

A published table with no usable key makes Postgres reject every `UPDATE` and
`DELETE` on it, including the application's own. The error reaches the
application. So fix the key first:

```sql
ALTER TABLE public.orders ADD PRIMARY KEY (id);
```

If the table has no primary key but has a unique, non-partial, non-deferrable
index on `NOT NULL` columns, you can name it instead:

```sql
ALTER TABLE public.orders REPLICA IDENTITY USING INDEX orders_ref_key;
```

Dropping that index later leaves the table with no replica identity, and
updates and deletes on it fail. A table with no key at all is not supported yet.

## 4. Set `REPLICA IDENTITY FULL` for tables with large values

Postgres leaves a large, unchanged value (a TOASTed value) out of the update
messages it sends. slip-stream does not yet keep a copy of the table to fill it
in, so until slice 2.1 any table with a column that can hold a large value must
be `REPLICA IDENTITY FULL`. With `FULL`, Postgres sends the whole old row, and
slip-stream takes the missing value from it.

A column can hold a large value when its type has variable length and its
storage is not `plain`. That covers `text`, `varchar`, `jsonb`, `bytea`,
arrays, and `numeric`, so nearly every table needs this:

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

`FULL` needs a primary key in slip-stream, because it takes the key from it. If
your table uses `REPLICA IDENTITY USING INDEX`, turn that unique index into the
primary key first. The index already qualifies, so it is not rebuilt:

```sql
ALTER TABLE public.orders ADD PRIMARY KEY USING INDEX orders_ref_key;
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

`FULL` makes Postgres write more WAL for updates and deletes.

## 5. Create the publication

```sql
CREATE PUBLICATION slip_stream FOR TABLE public.orders;
```

By default a publication publishes all four operations: insert, update,
delete, and truncate. slip-stream needs all four, and refuses a publication
that leaves one out. On Postgres 15 and later, publish the whole table:
slip-stream refuses a publication with a row filter or a column list on it.

## 6. Create the slot, last

```sql
SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
```

Use `pgoutput`. Slot names are lowercase letters, digits, and underscores, up
to 63 bytes.

A slot holds history from the moment it is created, and only from then. That
is why it comes last:

- A slot made before the publication cannot stream the changes made in
  between. On Postgres 14 to 17, slip-stream stops with an error at the first
  of them, saying the publication does not exist for that change, and cannot
  get past it. Postgres 18 and later skip those changes, with a warning in the
  server log, and stream the ones after.
- Changes made before `REPLICA IDENTITY FULL` was set are not streamed
  correctly either: the slot holds updates without their old rows.

If you created things out of order, drop the slot and create it again:

```sql
SELECT pg_drop_replication_slot('slip_stream_app');
SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
```

Then start with a new output file. A file written from the old slot does not
match the new one.

A slot keeps WAL until slip-stream confirms it. If slip-stream is stopped for
a long time, the WAL piles up on the source's disk (see steps 7 and 8).

## 7. Limit how much WAL a slot can hold

A slot that nothing reads keeps every WAL file since its position, and the
source's disk can fill. `max_slot_wal_keep_size` caps that. It is available
from Postgres 13. In `postgresql.conf`:

```
max_slot_wal_keep_size = 10GB
```

This takes a reload, not a restart (`SELECT pg_reload_conf();`). Without a
unit the value is in megabytes. The default, `-1`, means no limit.

The cap applies to every slot on the server, not just slip-stream's, and each
slot is measured against it separately. It is not an instant cutoff: Postgres
applies it at each checkpoint, to the WAL files kept in `pg_wal`. A slot whose
`restart_lsn` has fallen more than that far behind the current WAL position by
then may lose WAL it still needs. When that happens the slot's `wal_status`
becomes `lost` and the slot cannot be used again. slip-stream then refuses to
start, because the changes since are lost. The fix is a new slot (step 6) and
a new output file. Pick a size you can afford on the disk, and long enough to
cover the longest time slip-stream might be stopped.

## 8. See how much WAL a slot is holding

```sql
SELECT slot_name,
       active,
       wal_status,
       safe_wal_size,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS held
FROM pg_replication_slots
WHERE slot_name = 'slip_stream_app';
```

- `held` is how far the slot's `restart_lsn` is behind the current WAL
  position: about how much WAL the slot is keeping, as a readable size such as
  `120 MB`.
- `wal_status` is `reserved` or `extended` while the WAL is kept, `unreserved`
  when some of it is about to be removed, and `lost` when the slot is no
  longer usable.
- `safe_wal_size` is how many more bytes can be written before the slot is in
  danger of `lost`. It is null when `max_slot_wal_keep_size` is `-1`, and for
  lost slots.

Watch `held` and `wal_status` on any slot that is stopped.

On a standby, `pg_current_wal_lsn()` fails because the server is in recovery.
Use `pg_last_wal_replay_lsn()` in its place there.

## The config

A minimal pipeline file, with the secret in the environment. `models_dir` must
hold at least one `.sql` file, for example `models/orders.sql` containing
`select id, ref, note from orders`. slip-stream follows the configured `table`
for now, but still requires the folder to be valid.

```toml
state_dir  = "./state"
models_dir = "./models"

[source.app]
kind         = "postgres"
host         = "db.internal"
database     = "app"
user         = "replicator"
password_env = "APP_PG_PASSWORD"
table        = "public.orders"
publication  = "slip_stream"
slot         = "slip_stream_app"

[destination.out]
kind = "jsonl"
path = "./changes.jsonl"
```

```
export APP_PG_PASSWORD='...'
slip-stream run --config pipeline.toml
```

`table` is `schema.table`, or `table` for the `public` schema. Names are
matched exactly, with no case folding or quoting. Publication and slot names
are lowercase letters, digits, and underscores.

Stop slip-stream with SIGTERM or Ctrl-C. It flushes the file and exits with
code 0. Starting it again resumes from where the file ends.

### TLS

Two optional keys, only in the form with `host`, `database`, and `user`. The
URL forms take them as URL parameters.

- `sslmode` is one of `disable`, `prefer`, `require`, `verify-ca`, and
  `verify-full`. The default is `prefer`, as in libpq.
- `sslrootcert` is a PEM file of trusted root certificates, relative to the
  config file's folder, or `system`.

`sslrootcert = system` does not mean the operating system's certificate store.
It means the root certificates bundled with slip-stream's TLS library, which
are Mozilla's list. A server certificate signed by a private or internal CA is
not trusted with `system`. Give a PEM file for it instead.

slip-stream refuses combinations it cannot honor the way libpq would, rather
than doing something quieter:

- `verify-ca` and `verify-full` need an `sslrootcert`. libpq would look for
  `~/.postgresql/root.crt`, but slip-stream reads no file it isn't told about.
- `require` with an `sslrootcert` checks the certificate chain, as in libpq.
- `sslrootcert = system` is allowed only with `verify-full`. Given without an
  `sslmode`, it means `verify-full`.
- An `sslrootcert` with `disable` or `prefer` is refused.
- A URL parameter slip-stream does not act on is an error.

Use `verify-full` for anything that crosses a network you do not control.

## Retiring a pipeline

When you stop a pipeline for good, drop its slot. A slot that nothing reads
keeps holding WAL until the disk fills. Then drop the publication, if nothing
else uses it:

```sql
SELECT pg_drop_replication_slot('slip_stream_app');
DROP PUBLICATION slip_stream;
```

Dropping a slot that slip-stream is still connected to fails. Stop slip-stream
first.
