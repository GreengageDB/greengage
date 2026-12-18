# Arrow Flight SQL FDW

`gpcontrib/arrowflight` provides `flightsql_fdw`, an experimental Greengage foreign data wrapper for databases and
services that implement Apache Arrow Flight SQL.

The FDW uses the standard Flight SQL protocol:

- reads use `CommandStatementQuery`, `FlightInfo`, and `DoGet`;
- writes use `CommandStatementIngest`;
- transactional writes use the Flight SQL transaction API when the server advertises all required capabilities.

A foreign server connects to the Flight SQL endpoint exposed by the remote database or service.

## Why This Exists

Text-oriented exchange such as CSV formats typed values on the producer and parses them again on every Greengage
segment. Arrow Flight SQL transports typed columnar batches directly over gRPC. For suitable workloads this reduces
formatting work, network bytes, and CPU consumption while retaining parallel I/O on Greengage segments.

In the measured ARM64 workload described below, ClickHouse Flight SQL was
`1.89x` faster than `gpfdist` CSV for reads and `2.40x` faster for writes. Total CPU was about half for reads and `22%`
lower for writes. The synthetic server, which isolates protocol and FDW overhead from database execution, was faster
still. Greengage network traffic per row was about `25%` lower for reads and `28%` lower for writes.

## Architecture

### Read

The coordinator opens the remote statement once when execution starts. The returned `FlightInfo` contains opaque tickets
and optional endpoint locations. It is serialized into the dispatched plan, and query executors consume the assigned
endpoints directly.

```mermaid
sequenceDiagram
    participant C as Greengage coordinator
    participant S as Flight SQL server
    participant E0 as Segment 0 QE
    participant E1 as Segment 1 QE
    participant EN as Other QEs
    C ->> S: Execute(CommandStatementQuery)
    S -->> C: FlightInfo(schema, endpoints, opaque tickets)
    C -->> E0: Dispatch plan with FlightInfo
    C -->> E1: Dispatch plan with FlightInfo
    C -->> EN: Dispatch plan with FlightInfo
    E0 ->> S: DoGet(ticket 0, ticket N, ...)
    E1 ->> S: DoGet(ticket 1, ticket N+1, ...)
    EN ->> S: DoGet(assigned tickets)
    S -->> E0: RecordBatch stream
    S -->> E1: RecordBatch stream
    S -->> EN: RecordBatch stream
```

For `N` Greengage primary segments, endpoint `i` is assigned to segment
`i % N`.

- Fewer endpoints than segments are valid; some QEs receive no stream.
- More endpoints than segments are valid; a QE consumes several streams sequentially.
- Zero endpoints represent an empty result.

The endpoint count therefore bounds read parallelism. A server that returns one endpoint uses one QE for the remote
stream even though the foreign scan is planned on all segments. To use all `N` segments concurrently, the server must
return at least `N` independently consumable endpoints.

Greengage represents the source scan with a `Strewn` locus. Endpoint assignment balances Flight streams independently of
Greengage table distribution, so the planner adds Motion when a later operation requires a specific distribution.

The remote SQL selects columns required by the local plan and by pushed predicates.
Returning filter columns lets the FDW check their Arrow types and timezone metadata
against the foreign table definition, even when the SELECT list does not use them.
Every pushed predicate is also evaluated locally during normal scans; remote filtering
is an optimization and does not replace Greengage expression evaluation.
`EXPLAIN` shows the generated Flight SQL query without executing it.

Predicate pushdown is intentionally conservative because Flight SQL servers may use different SQL dialects. The FDW
pushes:

- `AND`, `OR`, and `NOT`;
- `=`, `<>`, `<`, `<=`, `>`, and `>=` for integers, date, and whole-second timestamp literals without time
  zone;
- `=` and `<>` for boolean, text, varchar, and enum values;
- `IS NULL` and `IS NOT NULL` on columns, bare boolean columns, boolean
  `IS UNKNOWN` null tests, and constant `IN`/`NOT IN` lists with at most 1000 non-null values.

Functions, expression casts, parameters, boolean `IS TRUE` tests, time and fractional-timestamp literals, string
ordering, `char`, timezone-dependent timestamps, and non-portable types remain local. Lists containing `NULL` also
remain local because `NOT IN` null semantics differ between SQL engines. Conjuncts are classified separately, so a
supported `id > 0` is still pushed when another `AND` conjunct uses an unsupported function. An `OR` is pushed only when
every branch is safe. Comparisons and `IN` lists involving `float4`, `float8`, or
`numeric` stay local: SQL engines can infer different types and precision for the
same numeric literal. This also avoids dependence on `extra_float_digits` when
formatting float constants. Set `predicate_pushdown=false` on a server or table
to keep all predicates in Greengage.

### Write

Rows reach QEs according to the Greengage plan. Each QE that receives rows opens one standard `CommandStatementIngest`
stream. The FDW has two explicit write-routing modes.

`origin`, the default, sends every stream to the foreign server's configured
`host` and `port`. A remote load balancer or distributed table is responsible for spreading those streams across service
nodes.

```mermaid
sequenceDiagram
    participant C as Greengage coordinator
    participant E0 as Segment 0 QE
    participant E1 as Segment 1 QE
    participant S as Flight SQL server
    C ->> S: GetSqlInfo(write capabilities)
    C -->> E0: Dispatch INSERT plan
    C -->> E1: Dispatch INSERT plan
    E0 ->> S: DoPut(CommandStatementIngest)
    E1 ->> S: DoPut(CommandStatementIngest)
    S -->> E0: Ingested row count
    S -->> E1: Ingested row count
```

`planned` is an opt-in MPP extension for services that advertise the
`greengage.flight.sql.mpp_ingest.v1.*` Flight actions. Before dispatch, the coordinator creates one query-scoped plan
and receives one direct route for each Greengage segment. Each active QE then sends its standard ingest command directly
to its assigned worker. The plan id and route token are carried in the command's backend-specific options; the Arrow
data stream remains standard Flight SQL.

```mermaid
sequenceDiagram
    participant C as Greengage coordinator
    participant P as Flight SQL control endpoint
    participant E0 as Segment 0 QE
    participant E1 as Segment 1 QE
    participant W0 as Flight SQL worker 0
    participant W1 as Flight SQL worker 1
    C ->> P: ListActions and GetSqlInfo
    C ->> P: DoAction(create MPP ingest plan)
    P -->> C: route 0 to W0, route 1 to W1
    C -->> E0: Dispatch plan and route 0
    C -->> E1: Dispatch plan and route 1
    E0 ->> W0: DoPut(CommandStatementIngest + route options)
    E1 ->> W1: DoPut(CommandStatementIngest + route options)
    W0 -->> E0: Ingested row count
    W1 -->> E1: Ingested row count
    C ->> P: DoAction(complete MPP ingest plan)
```

`planned` never falls back to `origin`. Missing actions, an invalid route count, a stale lease, a mismatched TLS mode,
or an unsupported transaction scope fails the statement. No Arrow rows are sent until capability discovery, transaction
setup when required, and plan validation have succeeded.

`write_transaction_mode` controls failure semantics:

- `auto_commit` is the default. Every QE ingest is independent. If one stream fails after another stream commits, the
  remote table can contain a partial result.
- `required` asks the server for its Flight SQL capabilities before data transfer. The coordinator begins one remote
  transaction per local transaction, reuses it for subsequent INSERTs through the same foreign server,
  passes its opaque transaction ID to every QE ingest, rolls it back on Greengage abort, and commits it
  during Greengage `PRE_COMMIT`. The statement fails before streaming if the server does not explicitly advertise bulk
  ingest and transaction support. Direct utility connections to segments are
  rejected because they have no coordinator-prepared transaction ID.

Only one foreign server can participate in `required` writes within a local transaction. A write through a second
server is rejected before its remote execution. Nested writes inside an existing remote transaction require the
server to support Flight SQL savepoints. If the first write occurs inside a local savepoint, rolling back that
savepoint rolls back the newly created remote transaction. Failure to roll back a remote savepoint prevents any
subsequent commit of that transaction. Reads currently execute outside the write transaction and do not see its
uncommitted rows.

With `write_routing_mode=planned`, `required` additionally requires the plan response to declare
`transaction_scope=cluster`. The service must guarantee that the transaction handle created at the control endpoint
is valid at every direct worker route; declaring this capability does not replace integration testing of the service.

This makes the remote QE streams all-or-nothing, but it is not an XA transaction between Greengage and the remote
database. A failure after the remote `PRE_COMMIT` succeeds but before the local commit completes can leave the two
systems inconsistent. Prepared distributed transactions are rejected. Do not use `auto_commit` where even remote-stream
atomicity is required.

The ClickHouse integration tests cover `origin` with `auto_commit`.
`required` and `planned` are tested against the development service, not a
third-party database implementing those capabilities. They require a separate
compatibility test with the intended production service.

#### Planned write service contract

A service supporting `write_routing_mode=planned` must list all three actions:

```text
greengage.flight.sql.mpp_ingest.v1.create
greengage.flight.sql.mpp_ingest.v1.complete
greengage.flight.sql.mpp_ingest.v1.abort
```

Their request and response messages are defined in
`src/proto/flightsql_mpp.proto`. The create response must contain one unique, unexpired route for every current
Greengage primary segment. For transactional ingest it must also declare cluster transaction scope.

Every QE sends the following backend-specific
`CommandStatementIngest.options` to its assigned worker:

```text
greengage.mpp.version
greengage.mpp.plan_id
greengage.mpp.route_token
greengage.mpp.segment_index
greengage.mpp.segment_count
greengage.mpp.client_operation_id
greengage.mpp.schema_fingerprint
```

The worker must validate the plan state, route token, segment identity, target, schema fingerprint, lease, and
transaction association before accepting rows. `complete` and `abort` must be idempotent. Greengage does not retry an
ingest stream after `ExecuteIngest` starts.

### Resource Cleanup

The PostgreSQL side is plain C: FDW callbacks, option parsing, SQL generation,
Datum conversion, interrupts, and ResourceOwner integration. The Flight C++
runtime does not include PostgreSQL headers. Its C ABI catches exceptions and
returns status/errors; PostgreSQL errors are raised only after the runtime has
returned. `make` checks the C++ objects for forbidden backend error and allocation
symbols. Read batches cross this boundary through the Arrow C Data Interface,
with their buffers owned by the registered runtime until the next batch or close.

Active readers and writers have cleanup state in a context that outlives portals.
ResourceOwner cleanup never dereferences a slot in query memory. Query errors,
cancellation, transaction abort, and subtransaction abort close the affected RPCs
and release their memory reservations. Parent cursors survive a rolled-back
savepoint. A QE cancels only its own streams, never the entire remote FlightInfo.
The coordinator retains ownership of each successful Execute result until
ExecutorEnd or abort, including failures while preparing a later scan. It sends
best-effort CancelFlightInfo with a shared one-second cleanup budget; servers
must still expire handles when cancellation is unsupported or cannot complete.
Local relation and column privileges are checked before dispatch preparation
performs remote work.

A signal-blocked worker performs network calls while the backend checks interrupt
flags. Cancellation reaches the gRPC context for discovery, DoGet (including the
initial schema), DoPut, capabilities, transactions, savepoints, and MPP actions.
A blocked reader also observes Greengage's query-finish signal, so distributed
LIMIT does not wait indefinitely for another batch. Cancellation does not require
the server to send a response.

Writer queue and completion waits wake when progress is available, with bounded
waits between PostgreSQL interrupt checks. UTF-8 views are borrowed only until
the row has been copied into Arrow builders. Outgoing gRPC slices retain both
their Arrow buffers and allocator; cleanup drains these references before
releasing the vmem reservation. Incoming IPC buffers are aligned for their data
types before validation and conversion.
Channel construction and worker creation both mask backend signals, so gRPC
helper threads cannot inherit PostgreSQL signal handlers with those signals enabled.

Capability discovery uses a per-backend cache of at most 16 entries, each at most
64 KiB, with a 30-second lifetime. Its key includes the effective database user,
encoding, connection options and credential file identities/timestamps. It holds
metadata, not authenticated clients or credential contents; each ingest still
opens an authenticated connection. Credential changes invalidate matching entries.
Failed capability responses never publish partially decoded values to the cache.

Positive `timeout_ms` sets the deadline for control and complete write RPCs.
With `timeout_ms <= 0`, control RPCs still have a 30-second default deadline; writes
remain without a deadline but can be cancelled. `read_timeout_ms` covers each
complete DoGet, including time spent consuming rows locally. Neither is an idle
timeout.

### Resource Limits

Two superuser settings apply independently in every backend:

| Setting | Default | Effect |
|---|---:|---|
| `arrowflight.max_active_resources` | `4` | Maximum simultaneously open streams and control operations. Exceeding it fails before creating another worker/channel. |
| `arrowflight.max_memory_mb` | `256` | Maximum reserved Flight memory in a backend. Reservations are also charged to Greengage's vmem tracker before runtime allocation. |

A read reserves 16 MiB plus six times its batch/plan budget; a write reserves
16 MiB plus ten times its batch budget (56 MiB with the default 4 MiB batch).
The writer's Arrow pool is limited to six times the batch budget: it covers the
queued and in-flight batches, builder capacity growth, and old/new buffers during
reallocation, including shrinking at batch completion. These reservations include working
space for transport and bounded Arrow allocators. Arrow buffers use a dedicated
pool that rejects allocations exceeding its budget, including temporary peaks
while growing buffers. Transport receive messages have a finite per-operation
limit and a 64 MiB absolute ceiling. A gRPC resource quota of four times the
receive limit plus 8 MiB bounds its transport buffers, including HTTP/2
lookahead. The HTTP/2 receive window is bounded to twice the receive limit
(at least 64 KiB), preventing adaptive prefetch from exceeding the quota.
The quota is covered by the reservation. Decoded batches are validated and
checked against `max_batch_bytes` before any Datum conversion.
A single oversized outgoing row also fails instead of bypassing the limit.
Writer sizing includes physical NULL slots, validity buffers and variable-width
offsets. Its queue is limited to both one batch budget in bytes and 64 batches,
including empty-column batches that consume no Arrow buffer bytes.
`max_batch_bytes=0` applies the default 4 MiB limit.

These are admission and buffer limits, not an exact accounting of process RSS:
C++ object metadata, allocator overhead, TLS state and thread stacks do not all
use the Arrow pool. The vmem charge is a reservation, not a measurement of those
allocations. Greengage 7.x uses the resource group's `memory_limit` to plan query
memory. It does not cap the FDW's C++ heap. Size per-backend settings together
with segment count, query concurrency and process/host limits. CPU control continues
to apply to the entire QE process and its threads.

Read rescans are not supported; a plan that requires rescan fails instead of replaying an already consumed stream.
Abort callbacks share a five-second budget for remote cleanup, even when `timeout_ms` has no deadline. A shorter
configured timeout still applies. Failed cleanup is reported as a warning; a disconnected server must eventually
expire abandoned transactions and ingest plans. Completed ingest plans are released from the local registry after
each statement.

## SQL Contract

Create the extension and one foreign server:

```sql
CREATE EXTENSION arrowflight;

CREATE SERVER analytics_flightsql
    FOREIGN DATA WRAPPER flightsql_fdw
    OPTIONS (
        mpp_execute 'all segments',
        host 'clickhouse.example.internal',
        port '9005',
        timeout_ms '60000',
        read_timeout_ms '600000'
        );
```

The extension declares `mpp_execute 'all segments'` as the FDW default, so foreign servers inherit segment execution
when the option is omitted. It is shown explicitly above to make the deployment contract visible. A server or table
override that selects coordinator execution is rejected because it would remove segment-parallel data transfer.

Create a foreign table for a remote object:

```sql
CREATE FOREIGN TABLE analytics_events (
    event_id bigint OPTIONS (column_name 'id'),
    label text,
    active boolean,
    created_at timestamptz
    )
    SERVER analytics_flightsql
    OPTIONS (
        catalog_name 'default',
        schema_name 'analytics',
        table_name 'events',
        rows '10000000'
        );
```

The same foreign table can be selected from and inserted into if the remote Flight SQL server supports both operations:

```sql
SELECT event_id, label
FROM analytics_events
WHERE active;

INSERT INTO analytics_events
SELECT id, label, active, created_at
FROM local_events;
```

The `rows` option is only a planner estimate. It does not limit the number of rows returned.

## Options

### Foreign Server

| Option                        |        Default | Description                                                                                                                                                           |
|-------------------------------|---------------:|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `host`                        |       required | Flight SQL host name or address.                                                                                                                                      |
| `port`                        |       required | Flight SQL port.                                                                                                                                                      |
| `mpp_execute`                 | `all segments` | Inherited from the FDW; any coordinator override is rejected.                                                                                                         |
| `tls`                         |        `false` | Use a TLS Flight connection.                                                                                                                                          |
| `tls_ca_file`                 |           none | PEM CA used to verify the server certificate.                                                                                                                         |
| `tls_client_cert_file`        |           none | PEM client certificate for mTLS. Must be paired with the client key.                                                                                                  |
| `tls_client_key_file`         |           none | PEM client private key for mTLS. Must be paired with the client certificate.                                                                                          |
| `auth_token_file`             |           none | File containing a Bearer token sent with Flight RPCs.                                                                                                                 |
| `endpoint_location_allowlist` |           none | Comma-separated exact `grpc+tcp://host:port` or `grpc+tls://host:port` locations allowed in `FlightInfo` and planned write routes. Without it, only the configured server location is allowed. |
| `timeout_ms`                  |           `-1` | Deadline in milliseconds for discovery/control RPCs and each complete write RPC. Does not limit read `DoGet` streams. `-1` or `0` uses a finite default for control RPCs and disables the write deadline. |
| `read_timeout_ms`             |           `-1` | Deadline for each complete `DoGet` stream, including schema retrieval and time spent consuming rows locally. `-1` or `0` disables it. Independent of `timeout_ms`. |
| `max_endpoints`               |        `10000` | Maximum endpoints accepted in one `FlightInfo`.                                                                                                                       |
| `max_plan_bytes`              |     `16777216` | Maximum serialized `FlightInfo` or MPP ingest plan size dispatched to QEs, at most 67108864.                                                                                            |
| `batch_rows`                  |         `8192` | Maximum rows per outgoing ingest batch.                                                                                                                               |
| `max_batch_bytes`             |      `4194304` | Hard incoming/outgoing batch byte limit, at most 67043328; `0` selects the 4 MiB default.                                                                                               |
| `ingest_row_count_check`      |        `exact` | `exact` verifies the server-reported row count; `off` skips the check.                                                                                                |
| `write_transaction_mode`      |  `auto_commit` | `auto_commit` or `required`.                                                                                                                                          |
| `write_routing_mode`          |       `origin` | `origin` sends every ingest to the configured server; `planned` requires the MPP ingest action extension and direct per-segment routes.                               |
| `predicate_pushdown`          |         `true` | Push the portable predicate subset into remote read SQL.                                                                                                              |

Connection and security options are server-only. TLS/auth file options require
`tls=true`; the client certificate and key must be configured together.

### Foreign Table

| Option                   |         Default | Description                                          |
|--------------------------|----------------:|------------------------------------------------------|
| `table_name`             |        required | Remote table name used by query and ingest commands. |
| `schema_name`            |            none | Remote schema name.                                  |
| `catalog_name`           |            none | Remote catalog name.                                 |
| `rows`                   |          `1000` | Planner row-count estimate.                          |
| `batch_rows`             |  server/default | Per-table ingest batch row limit.                    |
| `max_batch_bytes`        |  server/default | Per-table incoming/outgoing batch byte limit.                   |
| `ingest_row_count_check` |  server/default | Per-table row-count verification mode.               |
| `write_transaction_mode` |  server/default | Per-table transaction requirement.                   |
| `write_routing_mode`     | server/`origin` | Per-table write routing mode.                        |
| `predicate_pushdown`     |   server/`true` | Per-table override for remote predicate evaluation.  |

### Foreign Column

| Option        |           Default | Description                                                 |
|---------------|------------------:|-------------------------------------------------------------|
| `column_name` | local column name | Remote column name used in generated SQL and ingest fields. |

Foreign-table options identify the remote catalog, schema, table, and columns. The FDW quotes those identifiers when it
generates SQL, and obtains Flight tickets from the server's `FlightInfo`.

## Security

`flightsql_fdw` is a Flight SQL client. It protects client connections, but the remote server remains responsible for
validating credentials and authorizing queries and ingest operations.

The client supports:

- TLS with normal server certificate and hostname verification;
- a private CA from `tls_ca_file`;
- mTLS with a PEM client certificate and private key;
- a pre-issued Bearer token in the `Authorization` header of statement, endpoint, ingest, capability, transaction, and
  MPP action RPCs.

Plaintext is the default and is intended for isolated development environments. A production server should normally use
all four security files:

```sql
CREATE SERVER analytics_flightsql
    FOREIGN DATA WRAPPER flightsql_fdw
    OPTIONS (
        host 'flight-router.example.internal',
        port '9005',
        tls 'true',
        tls_ca_file '/etc/greengage/flightsql/ca.pem',
        tls_client_cert_file '/etc/greengage/flightsql/client.pem',
        tls_client_key_file '/etc/greengage/flightsql/client.key',
        auth_token_file '/etc/greengage/flightsql/token',
        endpoint_location_allowlist
        'grpc+tls://flight-worker-1.example.internal:9005,grpc+tls://flight-worker-2.example.internal:9005',
        timeout_ms '60000',
        read_timeout_ms '600000'
        );
```

The server location from `host` and `port` is always trusted. Every different location advertised in `FlightInfo` or
a planned write route must match `endpoint_location_allowlist` exactly. This prevents a remote server from redirecting
segment QEs, together with their
Bearer header and mTLS identity, to an unconfigured host. The allowlist transport must match `tls`: use
`grpc+tls` with TLS and `grpc+tcp` without it. Certificate SANs must cover the configured host and every allowlisted TLS
endpoint host.

Planned writes apply the same TLS, mTLS, and Bearer settings to the control endpoint and every direct worker route. The
plan is rejected if a route changes the configured TLS mode or is outside the allowlist. Certificates used by direct
workers must cover their advertised host names.

The credentials are one service identity shared by all users of the foreign server; the FDW does not implement
`USER MAPPING`, username/password authentication, Flight `Handshake`, OAuth/OIDC, or per-user tokens. The remote Flight
SQL server must enforce table and operation permissions for that service identity.

Store token and private-key files with service-user-only permissions. The same paths must exist on the coordinator and
every segment host: the coordinator opens statements and discovers capabilities, while QEs perform `DoGet` and ingest
calls. File contents are loaded when a client is created, so replacing a file affects new operations but not active
streams.
Credential paths must resolve to regular files; symlinks to regular files are
supported. FIFO/device paths are rejected without waiting for input. Bearer
tokens must contain printable ASCII after trailing line-ending removal, matching
gRPC's non-binary metadata format.

DDL stores credential file paths, while credential contents remain in those files and are omitted from FDW-generated
diagnostics. The serialized
`FlightInfo`, including opaque tickets, is dispatched from the coordinator to QEs for `DoGet`; diagnostics report only
ticket byte lengths. `EXPLAIN`
displays generated remote SQL, including pushed literal values, so access to plans and database logs should follow the
same policy as access to query text.

## Type Support

Unsupported local Greengage types are rejected during planning, before the FDW opens a remote statement or ingest
stream. On reads, the returned Arrow schema is validated before any row is decoded:

| Greengage type            | Arrow representation                               |
|---------------------------|----------------------------------------------------|
| `bool`                    | Boolean                                            |
| `int2`, `int4`, `int8`    | Int16, Int32, Int64                                |
| `float4`, `float8`        | Float32, Float64                                   |
| `numeric(p,s)`            | Decimal128; writes require `p <= 38`               |
| `text`, `varchar`, `char` | String/LargeString                                 |
| `bytea`                   | Binary/LargeBinary                                 |
| `date`                    | Date32/Date64                                      |
| `time`                    | Time32/Time64                                      |
| `timestamp`               | Timestamp without timezone                         |
| `timestamptz`             | Timestamp with an explicit timezone (epoch-based instant) |
| `uuid`                    | FixedSizeBinary(16), or String on read             |
| `interval`                | MonthDayNanoInterval, or String on read            |
| `money`                   | Int64 minor units                                  |
| `inet`, `cidr`            | FixedSizeBinary(18)                                |
| `macaddr`                 | FixedSizeBinary(6)                                 |
| enum                      | Dictionary with string values, or String on read   |
| `json`, `jsonb`           | UTF-8 String                                       |

Arrays, composites, maps, ranges, `timetz`, `bit`, `varbit`, and geospatial types are rejected deterministically.

Arrow strings are validated UTF-8 and are converted to/from the database encoding;
NUL bytes are rejected for every textual type. Invalid UTF-8, invalid offsets,
invalid enum values, nonzero CIDR host bits and missing timestamp timezone
metadata produce errors. Metadata-only Flight messages do not end a stream.

Read conversion preserves values exactly or fails: numeric, time, timestamp and
interval typmods may not discard precision; varchar and char may not truncate
an overlength input, including trailing spaces. When an interval arrives as an
Arrow string, fractional time fields are added before the microsecond precision
check. For example, `0.0000001 seconds` raises an error, `1.000001000 seconds`
retains its trailing microsecond, and `PT0.000000025M-0.0000005S` yields one
microsecond. Calendar months, days and elapsed time retain their separate
PostgreSQL interval components. Fractions of years must add up to whole calendar
months. A fractional month uses the PostgreSQL convention of 30 days. The
declared field range and precision, such as `interval day to second(3)`, must
also preserve all three components.

ISO interval fields accept decimal numbers, including decimal exponents.
Hexadecimal floating-point literals are rejected. The exact decoder supports
up to 16,383 fractional decimal places per number after removing trailing
zeros. Individual fields retain the input parser's signed 32-bit range. The
final months and days must each fit a signed 32-bit integer and elapsed
microseconds must fit a signed 64-bit integer.

Numeric writes rescale the actual input coefficient to the Arrow scale and reject fractional loss or
precision overflow, including composite-returning functions that bypass normal
SQL assignment coercion.

Decimal128 scale must be between -38 and 38.

Temporal infinities are not encoded by the native Arrow path. `date64` values
must be aligned to whole days; Arrow time values must be in `[00:00:00, 24:00:00)`.
Timestamp conversion must fit both Arrow `int64` microseconds and the finite
Greengage timestamp range. Nanoseconds that cannot be represented exactly in
microseconds fail. A timestamp without timezone metadata is never implicitly
interpreted as UTC for a `timestamptz` column.

## Build

With Arrow C++, Protobuf and gRPC C++ development packages available through
`pkg-config`:

```bash
pkg-config --exists arrow arrow-flight arrow-flight-sql protobuf grpc++
make -C gpcontrib/arrowflight USE_ARROW_FLIGHT=1
make -C gpcontrib/arrowflight install USE_ARROW_FLIGHT=1
make -C gpcontrib/arrowflight installcheck USE_ARROW_FLIGHT=1
```

The extension also builds without `USE_ARROW_FLIGHT=1` for SQL object and validator checks, but remote Flight I/O then
reports that Arrow Flight support is not linked.

To include the extension in the recursive `gpcontrib` build and regression targets, set the optional make variable:

```bash
make -C gpcontrib with_arrow_flight=yes
make -C gpcontrib install with_arrow_flight=yes
make -C gpcontrib installcheck with_arrow_flight=yes
```

### ARM64 Docker Build

The standard `ci/Dockerfile.ubuntu` follows the Greengage CI packaging path, which currently targets x86_64. For a
native Apple Silicon build, use the separate developer Dockerfile; it builds Greengage directly with
`configure`/`make`.

Build the ARM64 development image used by the integration tests:

```bash
docker buildx build --load \
  --platform linux/arm64 \
  --build-arg WITH_ARROW_FLIGHT_DEPS=true \
  --target dev \
  -f ci/Dockerfile.ubuntu.arm64-dev \
  -t greengage7-u22-arm64-dev:latest \
  .
```

Verify the architecture and Arrow C++ dependencies:

```bash
docker run --rm greengage7-u22-arm64-dev:latest \
  bash -lc '
    test "$(uname -m)" = aarch64
    pkg-config --exists arrow arrow-flight arrow-flight-sql protobuf grpc++
  '
```

The compose runners below use this image by default. They copy the current extension sources into its prepared build
tree, build and install the extension, create a three-segment cluster, and run `installcheck` before the integration
scenarios. Set `FLIGHTSQL_GG_BASE_IMAGE` only to use a different prepared ARM64 image.

## Integration Tests

The synthetic suite runs a three-segment Greengage cluster and standard Flight SQL servers with controlled endpoint
counts, transactions, injected failures, temporal edge cases, null-heavy batches, and cancellation. It also starts a
separate MPP control process and three worker processes. The planned-write tests prove direct segment-to-worker streams,
zero ingest payload at the control process, cluster-scoped commit and rollback, zero-row completion, and plan abort
after one worker fails. Top-level and savepoint rollbacks verify that a completed plan remains terminal while the
standard Flight SQL transaction removes its data. A worker failure inside a savepoint verifies that an unfinished plan
is aborted before its remote transaction is rolled back. An abandoned plan with a short lease verifies that the control
plane expires state without another client RPC.

Additional cases cover dropped and reordered columns, missing or duplicate result fields, repeated INSERTs in one
transaction, prepared INSERTs, nested savepoints, and PL/pgSQL exception recovery. Delayed rollback and abort responses
check the cleanup deadline; failed savepoint recovery must prevent commit. The route validation tests also reject
malformed and unapproved worker locations before any ingest stream opens.

The integration tests cover malformed offsets, invalid UTF-8, NUL bytes, exact
typmods, CIDR host bits, metadata-only messages, local predicate rechecks, and
distributed LIMIT with a stalled peer. LATIN1 tests verify conversion independently
of client encoding. Writer tests include composite numeric values and cancellation
before a server reads input and after it consumes input. Resource tests check
admission failures, vmem reservations on every QE, recovery after errors, and a
parent cursor surviving subtransaction rollback.

Writer ownership tests round-trip toasted text, Unicode, binary NUL, dropped
attributes, and alternating NULL values. Standalone tests also check scalar
capacity growth and overlapping wide batches under the production pool budget.

The same suite creates a temporary CA and verifies mTLS plus Bearer authentication for read, write, transaction, and
redirected endpoint calls. Negative cases cover plaintext, missing client certificate, untrusted CA, missing or wrong
token, and a location missing from the endpoint allowlist:

```bash
bash gpcontrib/arrowflight/tools/run_flightsql_synthetic_compose.sh
```

The ClickHouse suite runs three Greengage primary segments against a two-node ClickHouse cluster. It verifies one
statement discovery per query, opaque endpoint distribution, one million row reads, multi-QE ingest, remote shard
distribution, and deterministic rejection of unsupported transactional ingest:

```bash
bash gpcontrib/arrowflight/tools/run_flightsql_clickhouse_compose.sh
```

Both compose runners build the ARM64 Greengage test image from the current source tree. Set `FLIGHTSQL_KEEP_COMPOSE=1`
to retain the environment after a run.

The standalone transport and writer tests also support ASan and UBSan through
their `CXX` compiler override. When linking Ubuntu's unsanitized gRPC 1.30
packages, `GRPC_ASAN_SUPPRESSED` is required: those headers otherwise enlarge
`gpr_mu` under ASan and change the `ClientContext` ABI relative to the installed
library. This flag preserves that ABI; sanitizer instrumentation of the FDW
code remains enabled. Omit it when gRPC itself was built with ASan.

```bash
sanitizer_cxx="$(mktemp)"
cat > "${sanitizer_cxx}" <<'EOF'
#!/bin/sh
exec c++ -fsanitize=address,undefined -fno-omit-frame-pointer \
  -DGRPC_ASAN_SUPPRESSED "$@"
EOF
chmod +x "${sanitizer_cxx}"
ARROW_DEFAULT_MEMORY_POOL=system CXX="${sanitizer_cxx}" \
  bash gpcontrib/arrowflight/tools/run_flightsql_read_client_test.sh
ARROW_DEFAULT_MEMORY_POOL=system CXX="${sanitizer_cxx}" \
  bash gpcontrib/arrowflight/tools/run_flightsql_writer_test.sh
rm -f "${sanitizer_cxx}"
```

Use `ARROW_DEFAULT_MEMORY_POOL=system` for sanitizer runs so that allocations are
visible to ASan; ordinary runs use Arrow's configured default allocator, with
the same FDW allocation and reallocation-peak limits.

## Benchmark

The benchmark compares `flightsql_fdw` with `gpfdist` CSV on the same schema, row count, and checksum. It measures wall
time, rows/s, CPU seconds per logical GiB, sampled cgroup RAM, and network bytes. Flight SQL is measured against
ClickHouse, the single-process synthetic `origin` path, and the multi-process synthetic `planned` path. Planned resource
totals include one control process and all three workers; control network traffic is reported separately.

```bash
ARROWFLIGHT_PERF_ROWS_PER_SEGMENT=2000000 \
ARROWFLIGHT_PERF_WARMUPS=1 \
ARROWFLIGHT_PERF_REPEATS=3 \
ARROWFLIGHT_PERF_SAMPLE_INTERVAL=0.2 \
bash gpcontrib/arrowflight/tools/run_flightsql_benchmark.sh
```

Reference ARM64 benchmark environment:

- Apple M4 Max, OrbStack ARM64 VM, 16 vCPUs and 16 GiB RAM;
- Greengage with 3 primary segments and `optimizer=off`;
- two ClickHouse `26.4.4.38` nodes;
- 6,000,000 rows, 2,000,000 per Greengage segment;
- `batch_rows=8192`, one warmup, three measured runs.

The median results below predate the FDW resource limits and cancellation fixes.

| Workload | Method                                      |     Rows/s | Wall p50 s | Wall p95 s | Total CPU s | CPU s/GiB | GG net B/row |
|----------|---------------------------------------------|-----------:|-----------:|-----------:|------------:|----------:|-------------:|
| read     | `gpfdist` CSV                               |  3,273,140 |      1.833 |      1.835 |       4.693 |      9.85 |        85.42 |
| read     | `flightsql_fdw` + ClickHouse                |  5,897,172 |      1.017 |      1.024 |       2.423 |      5.09 |        64.39 |
| read     | `flightsql_fdw` + synthetic IPC             |  7,384,353 |      0.813 |      0.819 |       1.780 |      3.74 |        64.28 |
| write    | `gpfdist` CSV                               |  4,191,544 |      1.431 |      1.433 |       2.895 |      6.08 |        88.74 |
| write    | `flightsql_fdw` + ClickHouse                |  9,775,415 |      0.614 |      0.615 |       2.306 |      4.84 |        64.28 |
| write    | `flightsql_fdw` + synthetic IPC (`origin`)  | 14,410,448 |      0.416 |      0.417 |       1.071 |      2.25 |        64.28 |
| write    | `flightsql_fdw` + synthetic IPC (`planned`) | 14,690,646 |      0.408 |      0.412 |       1.157 |      2.43 |        64.28 |

The synthetic result isolates protocol and FDW overhead. ClickHouse additionally includes SQL execution,
distributed-table routing, and its Flight SQL result materialization. In this ClickHouse version, read-side remote
memory peaks higher than `gpfdist` because ClickHouse materializes result tables behind Flight tickets before `DoGet`.
The measured peak therefore includes that server-side materialization.

## Current Limitations

- The extension is experimental.
- Only segment-parallel execution is supported.
- Read parallelism is limited by the number of endpoints returned in
  `FlightInfo`; a single endpoint is consumed by a single QE.
- Projection and the portable predicate subset are pushed down. Functions, non-portable comparisons, aggregates, limits,
  and joins remain local.
- Read scans cannot be rescanned.
- Foreign-table writes support `INSERT`; `UPDATE`, `DELETE`, and `COPY` are not implemented.
- `write_routing_mode=origin` sends every ingest stream to the configured server. Direct per-segment worker routing
  requires a service that implements the versioned MPP ingest actions and validates the backend-specific route options.
- `write_routing_mode=planned` requires exactly one valid route per current Greengage primary segment. It does not
  silently fall back to `origin`.
- `auto_commit` writes can leave partial remote results after a multi-QE failure.
- `required` depends on standard transaction capabilities advertised and implemented by the remote Flight SQL server.
- `required` writes use one foreign server per local transaction; nested writes in an existing remote transaction
  require Flight SQL savepoints. Reads do not participate in the write transaction.
- `required` is atomic across remote QE streams, not across the final Greengage and remote commits; prepared/XA
  transactions are not supported.
- Flight RPC failures are not retried automatically. Rerunning an
  `auto_commit` write can duplicate rows unless the remote ingest is idempotent.
- Read and write streams have no deadline by default, but remain cancellable;
  control RPCs default to 30 seconds. Configure stream deadlines for the workload.
  `read_timeout_ms` covers an entire DoGet, including slow local consumption.
- Cancelling a read cancels its active RPC; stopping the remote computation
  still depends on the service's cancellation handling.
- Memory reservations and bounded Arrow/transport buffers do not constitute an exact
  process RSS limit; see Resource Limits above.
- IPv6 Flight SQL connection URLs are not supported.
- `json` and `jsonb` use UTF-8 text exchange. Arrays and other nested types are rejected.
- Source scans use a `Strewn` locus; plans requiring hash distribution include Motion.
- The planner uses the configured `rows` estimate and does not obtain remote cost or statistics estimates.
- Flight SQL server behavior and resource use vary by implementation.
