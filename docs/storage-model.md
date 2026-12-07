# Assquack Storage Model

Date: 2026-09-10

## Position

Assquack uses embedded DuckDB as its primary storage engine. The MVP write
target is a native `.duckdb` database file on a local writable filesystem path.
Bounded NDJSON fragments live beside the database as local working and diagnostic
evidence while DuckDB builds the typed asset table.

The primary database file is not an object-storage artifact. Do not use ABFSS,
ADLS, or another remote object-store path as the mutable primary location for a
`.duckdb` file. Object storage remains part of the storage architecture for
source reads, Parquet exports, run snapshots, recovery backups, and compatibility
with existing lake conventions.

## Database Path

The zero-configuration database path is relative to the process's current
working directory:

```text
<current-working-directory>/assquack.duckdb
```

`ASSQUACK_HOME` or direct `AssquackConfig` values override that default for
deployments and exceptional runtimes.

Asset authors should not choose database placement in the asset decorator for
the common case. Runtime and project configuration own placement through
`AssquackConfig`, environment variables, or a Hydra adapter.

Example configuration:

```yaml
assquack:
  home: ${oc.env:ASSQUACK_HOME,.}
  database_path: ${assquack.home}/assquack.duckdb
  duckdb:
    temp_directory: ${oc.env:DUCKDB_TEMP_DIRECTORY,${assquack.home}/tmp}
    extensions:
      - json
      - parquet
      - azure
      - postgres
  exports:
    base_uri: abfss://lake/exports/assquack
```

Asset use or explicit `config.attach()` creates this default without extra
configuration. Import alone creates no disk database unless `ASSQUACK_HOME` or
`ASSQUACK_DATABASE_PATH` is present; see [initialization](configuration.md#core-paths).
Deployments must provide writable paths for any configured database home and
DuckDB temp directory. Database placement comes from configuration. The resolved
database path contributes to request identity.

## Concurrency

Assquack attaches configured files to one actual DuckDB default connection using
public `attachment_name` catalogs. Asset tables, staging tables and metadata use
fully qualified catalog/schema/table references. Each publication transaction
writes one destination database, including its successful run and asset metadata.

A process-wide reentrant lock protects complete synchronous database operations,
including BEGIN through COMMIT or ROLLBACK. Source functions and generators run
outside it, so awaited child assets and concurrent async captures can progress.
Active runs are tracked by destination and run ID, preventing recovery from marking
another live capture abandoned. Capture completion order determines publication
order when two runs target the same table. The last successful publication replaces
the entire table, even when the runs belong to different assets. The lock prevents
overlapping database writes; it does not reserve a table for one asset. See
[multiple assets writing to the same table](developer-api.md#multiple-assets-writing-to-the-same-table)
for the effect on published data and retained fragments.

```mermaid
flowchart LR
  Sources[Async source capture] --> Fragments[Completed NDJSON]
  Fragments --> Lock[Shared connection lock]
  Lock --> Stage[Qualified staging table]
  Stage --> Transaction[One destination transaction]
  Transaction --> Published[Table and metadata committed]
```

No per-task connection or long-lived read-only transaction is created. Native
relations remain lazy and may see subsequent replacements; see
[query lifetime](developer-api.md#results-and-lifetime). The default connection and
its attachment file handles live for the process lifetime. This is a single-process
writer model, not support for alternating external writers between asset runs.
DuckDB enforces file ownership across processes. Direct concurrent multi-threaded
use of its global connection bypasses Assquack's coordination and is unsupported.

## Internal Schemas

Assquack reserves the `assquack_meta` schema for system metadata. The distinct
name avoids colliding with the `assquack` catalog that DuckDB derives from the
default `assquack.duckdb` filename. Assquack also reserves a staging schema for
run-local typed candidate tables, recommended as `assquack_stage`. User asset
tables should live in sanitized asset schemas and tables chosen from asset
metadata and bound arguments.

Reserved schema purposes:

```text
assquack_meta   system metadata tables
assquack_stage  typed candidate tables for active runs
<asset_schema>  durable user-facing asset tables and views
```

## System Tables

The MVP metadata catalog is stored inside the same DuckDB database file as the
asset tables. Bootstrap creates the `assquack_meta` schema and the following
tables.

```mermaid
erDiagram
  REQUESTS ||--o{ RUNS : executes
  RUNS ||--o{ EXPORTS : writes
  RUNS ||--o{ ASSETS : publishes
```

`requests` stores execution identities derived from the function, defaulted
arguments, resolved database/schema/table, asset name, operation name and mode.
`assets` registers each dataset's stable name and current publishing run. `runs` records attempts, destination, configuration and incoming/published
counts. `exports` records successful external writes against the publishing run.
There is no manifest table: `AssquackStore.manifest()` assembles an
`AssquackManifest` from these records. See [asset concepts](asset-concepts.md).

Export records retain their logical URI, resolved URI and destination fingerprint.
The fingerprint distinguishes exports made with different resolved settings without
storing captured authentication inputs. See
[export fingerprints](exports.md#why-destinations-need-fingerprints).

### Metadata DDL

The current schema is defined in [catalog.py](../src/assquack/_storage/catalog.py).
The following omits only the configured database qualifier:

```sql
CREATE TABLE IF NOT EXISTS assquack_meta.requests (
    request_id VARCHAR PRIMARY KEY,
    asset_name VARCHAR NOT NULL,
    operation_name VARCHAR NOT NULL,
    definition_signature VARCHAR,
    schema_name VARCHAR NOT NULL,
    table_name VARCHAR NOT NULL,
    materialization_mode VARCHAR NOT NULL,
    first_materialized_at TIMESTAMPTZ,
    last_materialized_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS assquack_meta.runs (
    run_id VARCHAR PRIMARY KEY,
    request_id VARCHAR NOT NULL,
    asset_name VARCHAR NOT NULL,
    operation_name VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    runtime TIMESTAMPTZ NOT NULL,
    materialized_at TIMESTAMPTZ,
    duration_ms BIGINT,
    incoming_row_count BIGINT,
    published_row_count BIGINT,
    error VARCHAR,
    fragments_owned BOOLEAN DEFAULT true,
    fragments_pruned BOOLEAN DEFAULT false,
    staging_pruned BOOLEAN DEFAULT false,
    config JSON,
    schema_name VARCHAR,
    table_name VARCHAR,
    export_status VARCHAR NOT NULL DEFAULT 'unstarted',
    outcome VARCHAR NOT NULL DEFAULT 'running',
    failed_stage VARCHAR,
    error_type VARCHAR,
    error_message VARCHAR
);

CREATE TABLE IF NOT EXISTS assquack_meta.exports (
    export_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL,
    request_id VARCHAR NOT NULL,
    alias VARCHAR,
    uri VARCHAR NOT NULL,
    resolved_uri VARCHAR NOT NULL,
    destination_fingerprint VARCHAR NOT NULL,
    format VARCHAR NOT NULL,
    role VARCHAR NOT NULL,
    row_count BIGINT,
    byte_count BIGINT,
    content_hash VARCHAR,
    options_json JSON,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS assquack_meta.assets (
    schema_name VARCHAR NOT NULL,
    table_name VARCHAR NOT NULL,
    run_id VARCHAR NOT NULL,
    asset_name VARCHAR NOT NULL,
    PRIMARY KEY (schema_name, table_name)
);
```

`runs.fragments_pruned` records successful fragment cleanup so already-cleaned
runs are not repeatedly selected. `runs.staging_pruned` records successful staging
cleanup and determines artifact query expiry. Queries use only retained staging,
even if diagnostic fragments remain. Original run metadata remains available.

### Run stages and current publications

`assquack_meta.runs.status` records publication as `running`, `success` or
`failed`. `outcome` describes the complete invocation. `export_status` is
`unstarted`, `running`, `success`, `failed` or `skipped`, so a run without exports
remains distinguishable from an export that failed or was never reached.
`failed_stage`, `error_type` and a bounded `error_message` identify caught errors.
Resolve, Materialize, Stage and Publish do not have individual status columns.

A successful publication stays `status=success` if a later export or final-state
save fails; cache and retention still use that publication. A final-state save
failure has `failed_stage=NULL`, because no stage operation failed. Recovery of a
hard-interrupted process records `InterruptedRun`; it can identify export from
`export_status=running`, but earlier interrupted stages are unknown (`NULL`).

`assquack_meta.assets` maps each physical schema/table to its current
run. Publish updates this row in the same transaction as table replacement and
success metadata. Cache lookup requires that publication to belong to the requested
request identity. This also works for empty tables and argument variants sharing a
table. Manual exports from an older asset handle record the current publication actually
read, rather than attaching new rows to its original invocation.

Cache-hit calls create an in-memory run but no new database row. New attempts retain
the existing MD5 request/runtime run ID. This refactor does not add invocation IDs to
asset handles or persist schema history. Existing prerelease databases with an
incompatible runs schema fail clearly; use a new database path. No automatic
migration or deletion of existing data is performed. The renamed tables and count columns require a fresh compatible database.

## Asset Tables

`assquack_meta.requests.first_materialized_at` and `last_materialized_at` are
nullable `TIMESTAMPTZ` publication dates. Both remain null until the first
successful publication. The first date stays fixed; the last advances on each
successful publication, using the same timestamp as `runs.materialized_at`.
Registration, cache hits, and failed attempts do not advance either date.
Run attempts and their status belong in `assquack_meta.runs`. An export failure
after publication does not undo the table or its publication dates.

Each request's `request_id` includes the function identity, bound arguments,
resolved database path, schema and table, asset name, operation name and write
mode. Explicit `name=` overrides the table-derived asset name.

Retention settings, memory limits, cache expiration, export destinations and
credentials do not contribute to request identity. It is used for cache checks
and run history; the maintained asset itself is identified by database, schema
and table.

The current table is the user-facing table queried by `AssquackAsset.query()`
and exported to Parquet when exports are enabled. For MVP `replace` mode,
materialization builds staging tables first, then swaps or replaces the current
table inside a DuckDB transaction.

Near-term modes can reuse the same table model:

- `append` adds rows with run metadata and may expose a current view;
- `merge` requires key columns and upserts into the current table;
- `snapshot` retains historical rows or per-run tables and exposes current or
  latest views.

## Local Fragments And Candidate Tables

Every fresh materialization writes JSON-shaped source rows to:

```text
<fragment-directory>/asset=<definition-name>/asset_id=<request-id>/run_id=<run-id>/fragment=<number>.ndjson
```

The fragment directory defaults beside the database. Hive-style path components
group request hashes under each definition name and identify each run. The
physical `asset_id=` segment keeps its existing spelling; no files are relocated.
Existing fragment directories are left untouched; new captures use this layout.
It is local ingestion storage and never resolves through the asset export alias
or `mad://` adapter. Fragments are completed through atomic rename before
DuckDB reads them, and `ingestion.fragment_target_mb` sets their byte-size target.
Whole records can exceed the target; records are never split between files.

DuckDB's native JSON reader scans the complete fragment set and builds a typed
candidate table in `assquack_stage`. The current asset table is updated only
after the candidate is ready to commit.

Inferred types are preserved, including `JSON` for heterogeneous columns.
Future explicit `VARIANT` payload retention is separate from this inference policy.
Retention defaults to one successful and three failed staging tables, and zero
successful and three failed fragment sets per destination table, shared across
request identities. All four counts are [configurable](configuration.md#fragment-retention). Each run
records `schema_name`, `table_name` and a nested `config` JSON snapshot in
`assquack_meta.runs`. Cleanup reads the original fragment directory from
`config.ingestion.fragment_directory`. Changing an asset's configuration does not
redirect cleanup of its earlier runs. Run-specific staging follows its own retention allowance.

The snapshot stores the selected configuration when the run starts. Home, database,
fragment and temporary storage paths are saved as absolute paths, including their
resolved defaults. Other fields retain their configured values. Ordinary model
serialization excludes private export runtime state. New configuration fields can
be saved inside this JSON without adding database columns.

Schema and table remain separate fields because they identify the destination
resolved from the asset declaration, not a configuration setting. Keeping them on
each run preserves its destination if the same asset later writes to another table.

Earlier runs recorded with this schema are included in cleanup. Older pre-release
databases lacking these fields fail the existing metadata compatibility check:
use a fresh database path. No migration or deletion of the old database occurs.
See [cleanup rules](materialization-lifecycle.md#fragment-retention-and-interrupted-runs).

## Reserved Metadata Columns

Assquack reserves `_qa_` column names for framework metadata. User asset tables
should include the relevant subset of these columns:

```text
_qa_run_id
_qa_loaded_at
_qa_source_uri
_qa_source_hash
_qa_payload
_qa_raw_json
```

Column meanings:

- `_qa_run_id`: materialization run that loaded the row;
- `_qa_loaded_at`: timestamp when Assquack loaded the row;
- `_qa_source_uri`: optional source URI or export/source reference;
- `_qa_source_hash`: optional hash for source or row provenance;
- `_qa_payload`: future optional semi-structured payload retention using `VARIANT`;
- `_qa_raw_json`: optional lossless text retention for explicit audit needs.

`_qa_payload` is an optional durable representation for unknown or volatile
nested payloads. DuckDB's native JSON reader and JSON functions use the local
fragments for schema inference; a whole-row `VARIANT` is not required in every
current table.

## Exports And Object Storage

ADLS and ABFSS paths are export and integration targets, not the mutable primary
database location. Use object storage for:

- current-state Parquet exports;
- run snapshot exports;
- recovery backups of local database files;
- source data reads;
- compatibility with existing datalake conventions.

`assquack_meta.exports` records each exported artifact with its run, asset, logical
URI, resolved URI, destination fingerprint, role, format, row count, optional byte count/hash, options,
and creation timestamp. DuckDB is the export writer, using its Azure extension
for `abfss://` targets. A replacement filesystem writer is outside the current
scope.

## Future Shared Storage

If Assquack needs shared multi-process or multi-host write semantics, the target
future architecture is DuckLake with a PostgreSQL catalog and ADLS-backed data
files. That model keeps DuckDB-compatible table access while moving shared
catalog coordination out of a single mutable `.duckdb` file.

The DuckDB Postgres extension remains useful for reading from or writing to
PostgreSQL sources and sinks. It should not be treated as storing a DuckDB
database inside PostgreSQL.

## Related Docs

- [Configuration](configuration.md): how the database path and DuckDB settings
  are resolved.
- [Developer API](developer-api.md): how declared asset names and paths seed
  identity without exposing storage placement.
- [Materialization Lifecycle](materialization-lifecycle.md): how local fragments
  become a candidate and then the current table.
- [Schema Inference](schema-inference.md): how schema evidence is stored and
  promoted.
- [Exports](exports.md): why object storage is an output surface, not the
  mutable source of truth.
- [Roadmap](roadmap.md): future shared-storage exploration.
