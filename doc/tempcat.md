# In-memory temporary table catalog (tempcat)

`gp_enable_temp_memory_catalog` stores the metadata of temporary tables in
backend-private memory instead of the on-disk catalogs, so heavy create/drop
workloads do not bloat `pg_class`, `pg_attribute` and friends.

## Known limitations

**Catalog visibility.**  While the setting is on, plain queries on
`pg_catalog` and `information_schema` (including `\d` in psql and
SPI-based built-ins such as `pg_get_viewdef` or `col_description`) do not
see in-memory temporary tables: they bypass the internal catalog scan path
that merges in-memory rows.  The tables work normally for DML and DDL.
To introspect them, set `gp_enable_temp_memory_catalog = off` in the
session (allowed once the in-memory catalog is empty, i.e. after the
temporary tables are dropped).

**REPEATABLE READ.**  Reader gangs of a REPEATABLE READ (or serializable)
transaction do not pick up in-memory catalog rows published after the
transaction started, so a temporary table created inside such a
transaction would be invisible to the transaction's own later statements.
Creating temporary tables inside REPEATABLE READ transactions is
therefore rejected with an error while the setting is on; create them
outside the transaction (or at READ COMMITTED) instead.

**Parallel retrieve cursors.**  The retrieve connection does not carry the
in-memory catalog, so a cursor whose output type is a temporary composite
type cannot output its columns.  Use a permanent composite type for such
cursors.

**Functions over temporary composite types.**  The row type of an
in-memory temporary table exists only in the creating session, so no
permanent object may depend on it: `CREATE FUNCTION` with a parameter or
result of a temporary table's row type (and any other DDL recording a
dependency on that type) is rejected with "cannot create a permanent
object that depends on a temporary one".  7.x allowed such functions.
Use a permanent composite type (`CREATE TYPE`) for the signature.

**`CLUSTER`.**  Clustering a temporary table is rejected while the setting
is on.  The command itself is a rewrite of the tuple order and could be
supported by copying through the in-memory storage; for now the generic
rebuild path reads the on-disk heap, which is empty for an in-memory table,
so running it would silently lose the data.  Set the setting off or
recreate the table instead.

**`gp_partition_template`.**  Partition template rows of an in-memory
temporary partitioned table are written to disk and name in-memory
relation OIDs; other sessions see them as orphans referencing missing
relations.  A rework of partition template storage is planned upstream.

**AO segfile placement.**  The first insert into a temporary append-only
table lands in segfile 1 instead of the reserved segfile 0, so
`gp_toolkit.__gp_aoseg` reports a different `segno`. Truncation,
vacuum and compaction are unaffected.

## Session termination

A backend withdraws its dependency edges, OID reservations and frozen-xid
floor from the shared registry when it exits, and drops its temporary tables
through the regular temporary-schema cleanup; `pg_terminate_backend` takes
the same path. The segment backends of the session do the same as they exit.

**Coordinator backend crash.** The coordinator restarts in recovery and
rebuilds shared memory, so its registry starts empty; the other sessions
lose their temporary tables as they do with the setting off. The segment
backends of the crashed session drop their copies of its tables on exit.
Left on the coordinator are the session's `pg_temp_N` schema rows and the
local files of its tables: the files are removed at the next start of the
node, the schema rows stay, as after any session crash.

**Loss of a segment backend.** A session does not keep temporary tables
that a segment has lost: the gang-disconnect reset drops them all (warning
`Any temporary tables for this session have been dropped because the gang
was disconnected`) together with their registry entries, whether the
segment restarted after a crash or FTS failed over to its mirror. The
session continues with an empty catalog. The registry of that segment
holds nothing for the dropped tables and is filled again by the temporary
DDL dispatched to it afterwards; OID allocation is not affected, as it
happens on the coordinator.
