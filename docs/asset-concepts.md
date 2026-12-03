# Asset Concepts

Assquack separates the instructions for producing data from the dataset that is
maintained in DuckDB. A definition can be copied with different arguments; several
requests can still publish to the same asset table.

## Objects

| Object | Responsibility |
| --- | --- |
| `AssquackDefinition` | Producer function, original templates, bound arguments and fluent options. |
| `AssquackRequest` | Fully resolved inputs, selected config, request identity and destinations for one call. |
| `AssquackCallable` | Executes a definition through the existing five-stage pipeline. |
| `AssquackRun` | Invocation progress, cache decision, artifact, timings and failures. |
| `AssquackCollector` | Streams producer output through the existing fragment writer. |
| `AssquackArtifact` | Incoming data, its fragment evidence and transient staging reference. |
| `AssquackStore` | Database access, metadata, staging, publication and cleanup. |
| `AssquackManifest` | Current publishing run/request, table, publication time, total rows and recorded exports. |
| `AssquackAsset` | The maintained dataset, with query, existence and export access. |
| `AssquackConfig` | Nested settings selected for execution and saved as JSON for each fresh run. |

All ten objects are exported from `assquack`. There is no separate Result class,
resolved-asset object or query wrapper. Queries return native DuckDB relations.

```mermaid
flowchart LR
  Definition --> Callable
  Callable --> Request
  Request --> Run
  Run --> Collector
  Collector --> Artifact
  Artifact --> Store
  Store --> Asset
  Asset --> Manifest
  Config --> Request
```

## Definitions and Requests

`@asset(table, ...)` returns `AssquackDefinition`. Its `.with_arguments()`,
`.with_options()` and `.cache_first()` methods return independent definitions.
They keep original templates so later overrides can replace earlier bindings.
Argument values and config objects retain ordinary Python references.

```python
@asset("{customer}.orders_{region}")
def orders(customer: str, region: str):
    return [{"customer": customer, "region": region}]

acme = orders.with_arguments(customer="acme")
# orders.table is "{customer}.orders_{region}"; acme.table is "acme.orders_{region}".
published = await acme(region="west")
rows = await published.query("SELECT customer, region")
```

Declarations and derived copies neither execute nor register metadata. Calling a
definition creates a coroutine; resolution happens when it is awaited. The callable
uses `definition.request(args, kwargs, *, config=None)` to bind defaults, select
config and return a fully resolved `AssquackRequest`. The request itself does not
execute or open the database. Its `request_id` is the established hash of function,
resolved name and arguments. Repeated requests can share that hash but create
separate runs. Request values are not a serialization of arbitrary Python inputs.

`AssquackCallable(definition)` can also be called directly with the same arguments
and `assquack_config` override; await the returned coroutine. It delegates to the existing numbered pipeline;
progress belongs to each run, never the shared callable.

## Incoming Data and Artifacts

`AssquackArtifact(data=...)` supplies ordinary supported data or a stream. The
collector consumes an unpersisted input artifact once and releases its `data`
reference. Such input envelopes do not become separate persisted datasets for
each yielded page. The collector returns one completed aggregate artifact for the
whole run: six input pages may become three fragment files.

```python
from assquack import AssquackArtifact

@asset("main.orders")
def orders():
    yield AssquackArtifact([{"id": 1}])
    yield [{"id": 2}]

published = await orders()
incoming = published.incoming_artifact
rows = await incoming.query("SELECT id")
```

`incoming_artifact` is this invocation's provenance, not the current asset's
manifest. It is `None` on a cache hit. Its `run_id`, `directory`, `fragments`,
`incoming_row_count`, `complete`, `owned` and `staging_table` describe capture.
After capture, data is released and only file references remain. Failed capture
keeps completed-file references and the owned directory, but stays incomplete;
its total count is unknown. Partial files remain in that directory as evidence.

`await artifact.query(sql=None, params=None)` reads completed raw fragments using
DuckDB's existing JSON reader. It does not reconstruct data from the maintained
table or rely on retained staging. It returns raw fields, without adding the
publication metadata columns. An empty capture has no payload schema; its empty
relation exposes the `_qa_run_id` placeholder and supports `SELECT count(*)`.
A completed artifact can supply another producer without rerunning its source.

Fragments remain subject to retention. Holding an artifact does not keep its files
alive. Querying removed files produces the underlying storage error.

`AssquackCollector(store, request, run_id, artifact)` is the execution integration
interface. It creates and claims the run directory; the run must already be
registered. `await collector.collect(value)` returns the aggregate artifact.
Always call `collector.close()` in `finally` to close capture after success or
failure. Normal callers use a definition; the pipeline owns this lifetime.

## Store, Asset and Manifest

`AssquackStore(config)` attaches the configured database using the existing shared
connection and locks. `store.connection()` provides a locked operation;
`store.transaction()` belongs inside it. The pipeline retains its explicit
publication transaction around `store.publish(...)`, which replaces the table,
measures its final row count and records publication atomically. Existing schema
and publication helpers remain internal; no second storage implementation exists.
`manifest()`, `stage()` and `cleanup()` acquire the connection lock themselves.
Metadata-writing methods are execution helpers used inside `store.connection()`;
`publish()` additionally requires the explicit `store.transaction()` shown in the
pipeline.

`AssquackAsset(store, table, cached=False, incoming_artifact=None)` identifies a
maintained table. `table` is an internal typed `TableReference(schema, table,
catalog=None)`; normal execution constructs the handle. Its methods are:

- `await asset.query(sql=None, params=None)` returns a native relation.
- `asset.to_df()` explicitly fetches a pandas DataFrame.
- `asset.exists()` checks physical table availability, independently of request cache validity.
- `asset.export(destination)` writes the current table and records its current publishing run.
- `asset.manifest` or `store.manifest(table)` loads the current publication and only its exports.

The store returns `None` if there is no publication; `asset.manifest` raises
`LookupError` in that case. Manifest fields are `database_path`, `table`, `run_id`,
`request_id`, `definition_name`, `materialized_at`, `published_row_count` and
`exports`. Export records contain ID, logical/resolved URI, format, rows and time.
The asset's `run_id`, `request_id`, `definition_name` and `published_row_count`
properties read that current manifest. `cached` only records how the handle's
invocation completed.

Save a manifest object when you need the recorded state at a particular moment.
An older asset handle reads a newer publication if another request replaces its
table. Its original incoming artifact remains a separate handle to the original
raw evidence, for as long as retention keeps it.

## Data Zones and Counts

| Zone | Data | Lifetime |
| --- | --- | --- |
| Raw | Incoming NDJSON fragments | Per-table successful/failed run retention. |
| Staging | Typed incoming table in `assquack_stage` | Dropped after replace processing. |
| Publication | Maintained destination table | Latest successful publication. |

Incoming rows are counted by the existing writer. Published rows are measured
from the final table inside the publication transaction, never copied from the
incoming count. Runs store `incoming_row_count` and `published_row_count` separately;
measurements remain NULL until known, and a completed empty dataset records zero.

Append/merge and retained staged contributions remain future work. Their incoming
count would not describe the entire asset. This phase implements replace only.

## Metadata

`requests` stores request identities; `runs` stores attempts and saved config;
`assets` maps schema/table to the current run; `exports` records published outputs.
No extra tables exist for definitions, collectors or manifests. The existing
`asset_id=` fragment-directory segment still contains the request hash; files are
not relocated. See the [metadata DDL](storage-model.md#metadata-ddl).

This pre-release rename requires a fresh compatible database. Older databases and
files are not migrated or deleted.

## Related Docs

- [Developer API](developer-api.md): declarations, cache policy and query syntax.
- [Lifecycle](materialization-lifecycle.md): the preserved numbered pipeline.
- [Storage](storage-model.md): metadata, locks and fragment retention.
- [Configuration](configuration.md): selected config and saved JSON snapshots.
- [Implementation phase](epics/04-asset-model/01-object-boundaries.md): approved scope and validation.
