# Definitions, Execution, Artifacts and Published Assets

Status: **Complete**
Last updated: 2026-12-03
Epic: 04 Asset Model
Phase: 01
Related docs: [Retention change](../03-fragment-retention/01-table-scoped-retention.md), [Developer API](../../developer-api.md), [Storage Model](../../storage-model.md), [Lifecycle](../../materialization-lifecycle.md)

## Purpose

Separate the instructions for producing data, the execution of those instructions,
the data produced by a run, and the maintained dataset that callers query.

Previously, fragment retention applied separately to each asset identity, which
includes the arguments passed to the producer. Different arguments could create
many identities that all replaced the same published table. Each identity kept
its own successful and failed fragments, so fragment storage could keep growing
even though only one table was being maintained.

We changed retention to apply to the destination database, schema and table.
All identities writing to that table now share the configured allowance: by
default, fragments from one successful run and three failed runs. Retention is
therefore linked to the published dataset rather than to each argument-based
execution identity.

That decision prompted the question: what do we mean by an asset? We decided
that the asset is the final maintained dataset that callers query. The producer
function and its declared settings are its definition; arguments and resolved
settings describe a request; a run executes that request; and artifacts represent
the incoming data produced by the run. For replace, that incoming data becomes
the whole dataset. For future append and merge, it contributes to a dataset that
persists across runs.

The fragment-retention epic implements the retention change. This refactor makes
the object names and responsibilities reflect that distinction, drawing on
Maitland's original scope and MAD.Prefect's artifact collection model.

Implementation authorised on 2026-12-02 following scope review. Apply the object
boundaries below while preserving the existing pipeline structure, streaming
behaviour and storage functionality. Routine API and implementation details may
be settled by the doer and reviewer without further user confirmation.

## Implementation Constraints Confirmed in Review

- **Preserve the pipeline code structure.** Keep the existing clear, numbered
  resolve/materialize/stage/publish/export flow, transaction boundaries and
  cleanup structure. It may move into `AssquackCallable` or be called by it.
  Do not replace it with a new orchestration framework or substantially rewrite it.
- **Preserve the benchmarked ingestion process.** The collector gives existing
  streaming and fragment-writing behaviour an object boundary. Keep serialization,
  byte-based splitting, buffering, native DuckDB writing and incoming-row counting.
  Make only integration changes needed for the new object contracts.
- **Wrap and integrate storage, do not reinvent it.** `AssquackStore` incorporates
  existing storage modules and metadata operations with their current locking,
  transaction and export behaviour. The explicit metadata renames and final-table
  row measurement remain in scope; unrelated storage redesign does not.
- **Tie the artifact to the staging zone.** It represents the incoming dataset
  assembled for this run, with raw fragments as its backing evidence and a typed
  staging table once staged. For replace, staging is transient and dropped after
  publication; the maintained asset references the final table. Retained fragments
  remain available under their own policy.
- **Future staging retention is a separate extension.** For append and merge we
  envision retaining the staged contribution to inspect the most recent data
  applied to a larger dataset. Record that direction, but do not implement append,
  merge, staging history, retention counts for staging or rollback in this phase.
- **Review for correctness and human readability.** Cover realistic failures and
  preserve established protections. Do not add speculative fallback machinery,
  defensive wrappers or abstractions for implausible misuse.

## Complete Object Map

| Maitland's original concept | Responsibility | Previous implementation | Implemented object and responsibility |
| --- | --- | --- | --- |
| `AssquackAsset` | Reusable producer definition | `AssquackAsset` holds function, templates, options and bound arguments. | **`AssquackDefinition`** takes this role. The name describes instructions for producing data; **asset** is reserved for the maintained dataset. It retains original templates and fluent configuration methods. |
| `AssquackAssetCallable` | Execute the lifecycle | Asset `__call__()` delegates to `run_pipeline()`. | **`AssquackCallable`** owns pipeline coordination: request resolution, cache checks, collection, staging, publication, exports and cleanup. |
| `AssquackStore` | Database operations | Storage modules and `MetadataRepository`. | **`AssquackStore`** owns access to the configured database and incorporates metadata, transaction, staging and publication operations. Existing SQL helpers can remain internal implementation details. |
| `AssquackManifest` | Describe the latest published state | Information spread across asset, run, current-publication and export records. | **`AssquackManifest`** assembles the current table, publishing run, publication time, row count and recorded exports into a typed object. |
| `AssquackRun` | Track an execution attempt | `AssquackRun` and persisted run records. | **`AssquackRun`** tracks one invocation's progress, artifacts, cache decision, timings and failure details. |
| `AssquackResult` | Access published data | `AssquackResult` references the published table. | **`AssquackAsset`** references the maintained dataset and provides query/export access. Remove the separate `AssquackResult` class. |
| `AssquackConfig` | Configuration | `AssquackConfig` with nested settings. | **`AssquackConfig`** keeps the configuration contract, including ingestion retention settings and the saved per-run JSON snapshot. |
| Not a separately named component | Inputs for one invocation | `AssquackRequest`. | **`AssquackRequest`** holds the bound inputs, selected configuration and resolved execution settings. |
| Not a separately named component | Resolve identity and destinations | `ResolvedAsset`. | Fold its fields and resolution into **`AssquackRequest`**; remove `ResolvedAsset` as a separate concept. |
| MAD.Prefect reference: `DataArtifact` | Represent produced data | Producer values, fragment records and staging references have no common artifact object. | **`AssquackArtifact`** represents produced data and its stored representation. It may span multiple fragment files. |
| MAD.Prefect reference: `DataArtifactCollector` | Collect producer output | Output handling inside materialization and fragment writing. | **`AssquackCollector`** consumes output incrementally, accepts artifacts, wraps ordinary values and coordinates the existing fragment writer. |
| Not a separately named component | Identify a successful publication | `PublicationRecord` and `current_publications`. | Move the record's current-state responsibility into **`AssquackManifest`**, with dataset counts obtained from the published table. The database mapping is described below. |

Maitland's May documents proposed callable, store and manifest objects. The
available history does not establish a deliberate decision to reject them.
This phase introduces them as requested; it does not present their earlier absence
as an approved architecture decision. MAD.Prefect remains reference material,
not a runtime dependency.

## Object Boundaries

**Definition and request.** Preserve the existing partial formatting and deferred
execution behaviour. A definition holds the producer function, declared options
and original templates. `.with_arguments()` creates an independent derived
definition and formats whatever placeholders the available arguments allow.
**There are now two distinct definition objects: the original and the derived
copy.** They reference the same producer function, but the derived definition
has its own argument bindings and formatted options. Binding does not mutate
the original definition or replace it with a partially resolved state. Both
objects can coexist, execute independently and produce further derived definitions.
Unfilled placeholders remain available for later binding; original templates
remain intact so later overrides can be applied correctly.

For example, a factory can return a base definition targeting
`{customer}.orders_{region}`. Binding `customer="acme"` creates a second,
partially resolved definition targeting `acme.orders_{region}`. The first
definition still targets `{customer}.orders_{region}`. Neither declaring
the base definition nor deriving this copy executes the producer or registers
the request identity in the database.

When execution starts, bind the actual call arguments, apply defaults, select
configuration and finish resolution. `AssquackRequest` represents
those fully resolved inputs. Only after resolution succeeds does the resolve
stage register its identity in the database. That `request_id` is the identity
currently called `asset_id`; it is not the unique ID of an execution attempt.

Today's request object exists before final resolution and is then resolved into
`ResolvedAsset`. The refactor combines those responsibilities into the resolved
request contract. It must not remove early partial formatting, execute the
producer early, eagerly freeze configuration, or change argument-reference
behaviour. Definitions can remain partially resolved until they are executed.

**Callable and run.** The definition delegates execution to its callable. Calling
the asynchronous callable creates a coroutine to await; the request is data,
not an executor. The callable coordinates the pipeline, while the run holds its
changing state. Keep run state local to the invocation so simultaneous calls do
not overwrite state on a shared callable.

**Collector and artifact.** A producer can return or yield supported ordinary
values, or explicitly supply an artifact. The collector wraps ordinary output
and streams it through the existing ingestion path. An artifact provides a typed
handle to its data and, after persistence, its fragment locations. Do not make
one artifact synonymous with one fragment file: file splitting remains the
writer's responsibility. Track references and metadata without keeping all rows
or all producer batches in memory. Persistence must release consumed data when
it is no longer needed.

Artifact query access returns a native `DuckDBPyRelation`, using the store and
existing readers. Do not add an `AssquackArtifactQuery` class or wrap DuckDB query
results. An artifact's data is available only while its underlying storage is
retained; holding a Python handle does not exempt fragments from cleanup.

**Store and manifest.** The store is the database access object used by execution
and dataset handles. It owns transaction and metadata operations rather than
requiring the callable to coordinate a second public metadata repository. Reuse
the existing shared connection, locks, SQL helpers and publication strategies.
The manifest is a typed view of recorded state, not another source of truth or
an extra copy of the dataset. Loading a manifest includes export records associated
with the current publishing run, not unrelated old exports.

**Asset and publication.** The asset identifies the maintained table by database,
schema and table. Publication is the operation that successfully updates that
table and its metadata. The asset handle refers to the current table, not an
immutable historical version. Different requests can update the same asset.

## Public API

Keep `@asset` and its required table argument. It returns `AssquackDefinition`.
Keep `.with_arguments()`, `.with_options()` and `.cache_first()` on definitions;
their copies must remain independent as they are today. Awaiting a definition call
returns `AssquackAsset` through `AssquackCallable`.

```python
@asset("{customer}.orders")
async def orders(customer: str):
    yield [{"order_id": 1}]

definition = orders.with_arguments(customer="acme").cache_first()
published_asset = await definition()
relation = await published_asset.query("SELECT count(*)")
```

Move dataset operations `.query()`, `.to_df()`, `.exists()` and `.export()` to
`AssquackAsset`. Definitions no longer provide `.query()` or
`.exists()` convenience methods: resolve/execute the definition and then use the
returned asset. Asset existence means the published destination is available;
request cache validity is a separate check.

Provide manifest access through the asset and store. Export the named objects
consistently from the package, with typed interfaces. Final constructor and method
signatures must be documented alongside implementation, especially artifact
creation and persistence. Keep these interfaces small and explicit.

Update consumers and examples that import `AssquackResult` or use the old meaning
of `AssquackAsset`. Do not add compatibility aliases for those pre-release names.
Preserve supported producer input types and composition: definitions can be
executed as inputs, and published assets and artifacts can supply data without
silently reexecuting their producers.

## Data Flow and Retention

```text
Definition -> Callable -> resolved Request + Run
                               |
                            Producer
                               |
                            Collector
                               |
                     Artifacts / raw fragments
                               |
                      Store: staging table
                               |
                      Store: publish table
                               |
                       Asset + Manifest
```

| Zone | Representation | Retention in this phase |
| --- | --- | --- |
| Raw | NDJSON fragments representing producer output | Configurable successful/failed run counts per destination table; defaults remain one and three. |
| Staging | Typed incoming table in `assquack_stage` | Drop after processing; do not introduce historical staging retention. |
| Publication | Maintained table in its destination schema | Keep the latest successful published state. |

Replace remains the only implemented mode. Its incoming data becomes the whole
published dataset. Future append and merge would apply incoming artifacts to an
existing dataset, but implementing those modes, rollback, replay or snapshots is
outside this phase.

Keep the fragment-retention safeguards: active runs are protected, failed replacement does
not destroy the published table, cleanup failures are warnings, and file ownership
is checked before deletion. Keep the last-successful-publication-wins rule when
multiple definitions target the same table. This phase adds no exclusive table
ownership or multi-process writer support.

## Identity, Caching and Metadata

Use **request identity** for the existing function/name/argument-based identity.
Use **asset destination** for database/schema/table. Repeating a request creates
another run when execution is required; it does not create another maintained
dataset. Preserve existing identity calculation and cache behaviour rather than
silently changing what counts as equivalent input.

The callable checks request freshness and verifies that the matching run still
supplies the asset's current publication. Previous success alone is insufficient
if another request has replaced the table. Cache hits still create an in-memory
run object without adding a new persisted run row.

Objects do not each require a database table. The following is the implemented
metadata mapping; record the final DDL in the storage documentation:

| Previous metadata | Implemented mapping | Reason |
| --- | --- | --- |
| `assets`, keyed by argument-derived `asset_id` | **`requests`**, using `request_id` and clearly named definition/identity fields | These rows describe execution identities, not independently maintained datasets. They are not complete serialisations of arbitrary Python requests. |
| `current_publications`, keyed by schema/table | **`assets`**, retaining the current publishing `run_id` | This records maintained datasets; the containing database supplies the database boundary. |
| `runs` | **`runs`**, linked by `request_id`; retain destination and `config` JSON snapshot; distinguish incoming row count from published row count | Preserve execution history and the original configuration used for cleanup without treating incoming data as the whole asset. Document explicit incoming and published count column names in the implementation DDL. |
| `exports` | **`exports`**, retaining run links and renaming identity links consistently | Preserve exported-artifact records and associate them with the publishing run. |
| No dedicated manifest table | **No dedicated manifest table** | `AssquackManifest` reads asset, run and export records through the store. |
| No definition/callable/store/collector tables | **No tables for those objects** | They describe executable behaviour, not additional persisted facts. |

Reuse the current fragment-directory layout and identity values for this refactor;
do not relocate files as a side effect of renaming Python objects. The existing
`asset_id=` path segment remains a physical label for the request-derived hash.
Document that distinction rather than adding a filesystem migration.

This refactor changes metadata table/column names as well as public Python names.
It follows the pre-release policy of requiring a fresh compatible database rather
than adding migrations. Existing databases and files must not be deleted. The
fresh-database limitation already accepted for fragment retention still applies; this phase
does not solve compatibility for released downstream versions.

## Documentation and Implementation Plan

1. Preserve the reviewed scope and the implementation constraints below.
2. Add `docs/asset-concepts.md` as the developer-facing home for all object
   definitions, their relationships, the three data zones and metadata mapping.
   Link it from the documentation index, API, lifecycle and storage docs.
3. Introduce Definition, Request, Callable and Run boundaries, with tests for
   argument binding, templates, configuration timing, cache decisions and failures.
4. Introduce Store and Manifest using existing database operations and locking.
   Apply the reviewed metadata schema changes together.
5. Introduce Artifact and Collector around the current streaming ingestion path.
   Verify composition, multiple fragments, producer failure and resource cleanup.
6. Replace the old Result role with Asset, update exports/types/examples, and
   remove the old ResolvedAsset concept and duplicate execution paths.
7. Update developer docs and implementation status, then complete independent
   correctness and readability review. Avoid defensive machinery for implausible
   misuse; preserve the realistic protections already present.

Keep the committed retention fix separate from refactor commits in the
combined change. Implement on a separate branch based on the retention branch,
for later merging into that branch. Do not include benchmarks or the separate
external-consumption work. Do not commit or publish without a further request.

## Acceptance and Validation

- [x] All named objects have the responsibilities above, with no parallel pipeline.
- [x] Query methods return native DuckDB relations; no query-result wrapper.
- [x] Plain producer values and explicit artifacts work through the collector.
- [x] Collection streams incrementally; tests demonstrate writing before producer
      exhaustion and cleanup after failure without buffering the complete dataset.
- [x] Template resolution, fluent copies, cache hits/misses and async/nested calls
      preserve their existing contracts except for the reviewed public renames.
- [x] Manifest data identifies the current publishing run and its exports.
- [x] Artifact counts describe incoming data only; manifest counts are measured
      from the final published table within the publication transaction. Tests
      verify the source of each count, not just equality under replace mode.
- [x] Replace publication, inferred column types, exports and transaction safety
      remain covered by tests.
- [x] Fragment retention still groups by destination, uses saved config paths,
      honours zero/custom counts and protects active runs and caller-owned files.
- [x] Metadata inspection and documentation use the reviewed terminology.
- [x] Run pytest, Ruff, Pyright, documentation-link checks and `git diff --check`.
      Use synthetic local data and report existing failures separately.

## Related Docs

- [Original May scope](../../assquack-mvp-plan.md): historical component proposal;
  do not treat its older ingestion design as the current implementation contract.
- [Programmatic patterns](../../programmatic-patterns.md): current responsibility
  boundaries to revise as the refactor lands.
- [Configuration](../../configuration.md): config snapshots and retention settings.
- [MAD.Prefect reference](../../mad-prefect-reference.md): historical source for
  callable, artifact and collector behaviour.

## Implemented Objects and Their Responsibilities

These sections describe the implemented objects in detail. They define ownership
and behaviour; document final typed constructor and method signatures as part
of implementation and verify them in the independent review.

### AssquackDefinition

**Represents:** the reusable instructions for producing or updating a dataset.
It is called a definition because it describes the work; it is not the data
produced by that work.

**Contains:** the producer function reference, original name/table/export
templates, materialization mode, attached configuration, bound arguments and
cache options. A base definition and its independently derived definitions may
each have different amounts of partial formatting. Retain original templates
alongside the formatted values so later argument overrides remain correct.

Each derived definition is a separate `AssquackDefinition` instance, not a state
change on its parent. One base definition plus one `.with_arguments()` copy means
two definition objects. They share the producer function reference; binding the
copy leaves the parent's argument bindings and formatted options intact. This
does not require deep-copying argument values or shared configuration objects.

**Does:** supports `.with_arguments()`, `.with_options()` and `.cache_first()`;
creates independent configured copies and formats available placeholders before
execution; delegates calls to `AssquackCallable`.
It does not hold mutable progress or fragments from an execution. The planned
dataset query methods belong to the returned `AssquackAsset`.

### AssquackRequest

**Represents:** the fully resolved inputs and settings for one invocation, produced
during execution rather than when a definition is declared or partially bound.

**Contains:** the producer reference, bound/defaulted arguments, selected config,
resolved name and destination table, export declaration, mode, cache policy and
request identity. It absorbs the responsibilities currently split between
`AssquackRequest` and `ResolvedAsset`.

**Does:** brings together final argument binding and resolution when execution
begins, preserving the definition's earlier partial formatting. Register the
request identity only after resolution succeeds. The callable uses those resolved
inputs to check the cache and execute the producer. The request
does not execute the pipeline, own database connections or track progress.
Repeated equivalent requests can share an identity while producing distinct runs.
Arbitrary argument values remain ordinary Python references, not a new persisted
request format.

### AssquackCallable

**Represents:** the executor associated with a definition, following the role of
MAD.Prefect's `DataAssetCallable`. Preserve the existing numbered pipeline code
structure when moving it here or delegating to it.

**Does:** coordinates resolution, cache lookup, producer execution, collection,
staging, publication, exports and cleanup. It delegates storage to the store and
streaming ingestion to the collector. Calling it produces the coroutine that is
awaited; successful execution returns an `AssquackAsset`.

**Owns:** pipeline control flow and resource lifetime, not all the implementation
of each stage. Progress belongs on the invocation's `AssquackRun`, not shared
callable fields. A cache hit skips producer execution and publication as today.
Retain original error propagation and the distinction between publication success
and a later export failure.

### AssquackRun

**Represents:** one execution attempt and its outcome.

**Contains:** its request, identifiers, start time, stage progress, cache decision,
artifact references, timings, errors and export outcome. For fresh executions,
persist the run record and the selected config snapshot. Preserve current
cache-hit behaviour: an in-memory run exists, but no new database run row is added.

**Does:** records what happened and links diagnostics to the attempt. It does not
replace the callable as the executor. Incoming-data statistics and final asset
statistics must have distinct meanings and names; one ambiguous `row_count`
must not stand for both. A failure before a measurement leaves it unknown, not
an invented zero. The actual zero-row case remains valid.

### AssquackCollector

**Represents:** the component that consumes producer output and creates the run's
artifact through streaming capture. Reintroduce this explicit collector because
Assquack returned to fragment-based ingestion after the original May plan had
proposed writing raw evidence directly into DuckDB staging.

**Does:** accepts supported returns, sync/async yields and explicit artifacts;
wraps ordinary output; feeds data incrementally to the fragment writer; and
finishes the artifact when capture completes. Keep the existing handling of
nested definitions, published assets and DuckDB-native inputs. Reuse existing
normalization and writing code rather than adding a second ingestion pipeline.

**Owns:** collection order and producer-iterator cleanup. It must not accumulate
all pages, rows or batches before writing. The writer still controls byte-sized
fragment splitting. References to completed files are metadata, not buffered
copies of their contents. If collection fails, preserve owned fragment evidence
under the retention policy without describing the artifact as complete.

### AssquackArtifact

**Represents:** the incoming dataset in the staging zone, separately from the
maintained asset. Raw fragments back this dataset; staging combines and types it. A completed run artifact can refer to all of that run's fragment files.
Six yielded pages might produce three fragments; that does not require six
artifacts or three separate logical datasets.

**Contains:** producing-run linkage, data or streaming input while capture is in
progress, stored fragment references afterwards, completion state, ownership and
available incoming-data metadata. Do not require the whole dataset in Python
memory. An artifact's logical contents do not depend on fragment byte boundaries.

**Does:** provides access to the captured data for staging and composition, with
query methods returning native DuckDB relations. Persistence can delegate to the
collector/writer and store; it must not introduce another serializer. The staging
table is a typed representation of this incoming data, not the maintained asset.
Dropping staging does not delete retained raw fragments.

**Counting decision:** preserve the existing fragment-counting method in this
refactor. Changing the benchmarked fragment-writing or streaming process is not
part of this work. Do not preload producer output or execute the producer twice.
The count is known only when the relevant capture or staging work has completed.
Either way, it describes incoming rows, never the final asset's total row count.

The artifact carries its own metadata; it does not need a separate manifest.
Retention can remove its stored data after use. An artifact handle does not
promise indefinite availability or exemption from cleanup.

### AssquackStore

**Represents:** access to the configured DuckDB database and its persisted asset
state.

**Does:** owns connection access, schema/bootstrap operations, metadata reads and
writes, staging-table creation, publication transactions, manifest loading and
cleanup operations. Incorporate the current metadata repository behind this
object. Keep focused SQL/read/write helpers internal where they make the code
clearer; do not copy them into a second public storage API.

**Owns:** the atomic update of the maintained table and its publication metadata.
After applying the publication, measure the final table's row count inside the
same transaction and save that value with the successful publication. Do not
substitute the artifact count, even while replace is the only implemented mode.
Use the existing locking and DuckDB connection model. Export strategies retain
their existing format/authentication responsibilities; the store supplies access
to the published data and export records.

### AssquackManifest

**Represents:** recorded information about the overall maintained asset at its
latest successful publication. It is not a description of only the latest
incoming batch.

**Contains:** the destination database/schema/table, current publishing run and
request linkage, publication timestamp, total published row count and associated
export records. It takes over the current-state responsibility of
`PublicationRecord`. Load it through the store from the existing categories of
metadata rather than creating an independent source of truth.

**Critical count rule:** the asset row count comes from the final published table,
after the publication has been applied, within that publication transaction.
It must not come from fragments or staging. This requirement belongs to this
refactor, even though append and merge remain future work.

For example, if an append contributes 500 rows and the resulting asset contains
1,000,000 rows, the artifact reports 500 and the manifest reports 1,000,000.
For merge, incoming rows may update existing rows or insert new ones; their count
does not tell us the maintained table's size. Insert/update counts, if introduced
with those future modes, are separate measures. Row count is not byte size.

**Does:** supplies the recorded current-state information needed for cache
validation, inspection and asset access, including exports. Cache validation
still checks request identity, freshness and table availability. A failed
publication must not advance the manifest; an export failure after a successful
publication must not erase the committed asset state. Stored manifest statistics
describe the recorded publication, not automatic monitoring of external SQL edits.

### AssquackAsset

**Represents:** the maintained, queryable dataset in its destination table.
It replaces the public role currently held by `AssquackResult`.

**Contains:** its destination and access to the store and manifest. It can identify
the current publishing run without treating that run's incoming data as the whole
dataset. It is a handle to the current table, not an immutable historical copy.

**Does:** offers `.query()`, `.to_df()`, `.exists()` and `.export()`. Querying returns
a native DuckDB relation and does not execute the producer. Executing a definition
is the separate action that updates or retrieves the asset through cache policy.
The asset can supply published data to another producer without rematerialization.

For replace, incoming data becomes the complete dataset. Future append/merge
would incorporate incoming artifacts into this same maintained asset. No separate
`AssquackResult` query wrapper or public publication class is required.

### AssquackConfig

**Represents:** the configuration selected for execution and storage access.

**Contains:** the existing nested ingestion, schema, DuckDB and export settings,
along with database and local paths. Ingestion retains fragment byte targets and
successful/failed retention counts. Configuration objects can be attached to
definitions or selected through the existing call override/default rules.

**Does:** validates settings and provides the selected values to the request and
store. Each fresh run saves its ordinary configuration fields as a JSON snapshot,
with local storage paths resolved to absolute paths. Normal serialization omits
private export runtime state. Later cleanup reads the original fragment directory
from the saved snapshot, not today's configuration. This snapshot is not a copy
of the producer function, arguments or the database's live engine state.


## Final API Decisions

The [asset concepts guide](../../asset-concepts.md) documents constructors and
methods. Definitions create fully resolved requests at execution and delegate to
`AssquackCallable`; the existing numbered pipeline stays in place. `AssquackStore`
incorporates metadata and the established storage helpers. No parallel executor,
serializer or query wrapper was added.

The collector returns one aggregate artifact. Unpersisted artifacts supplied by a
producer are consumed input envelopes; their data references are released, rather
than assigning every input page the whole run's files. The returned asset exposes
that aggregate through `incoming_artifact` (None for cache hits). It describes
that invocation only, while `asset.manifest` always reads the current publication.
Artifact queries read raw fragments consistently after staging is dropped; they do
not promise the typed staging schema or indefinite availability.

Runs store `incoming_row_count` and `published_row_count` separately. The store
measures the final published table inside the existing publication transaction.
The metadata DDL is recorded in [Storage Model](../../storage-model.md#metadata-ddl).


## Validation Results

Completed on 2026-12-03 and reviewed for correctness and readability.

- Final offline suite: `poetry run pytest -q -p no:cacheprovider
  --basetemp=.tmp/asset-model/final-suite --tb=short`:
  **532 passed, 8 skipped, 5 failed**. The five failures match the previously
  reproduced baseline: two authentication tests expect `ExportError` but receive
  `RuntimeError`, two DuckDB tests require missing NumPy, and one requires missing
  pytz. The eight skips require optional pandas or PyArrow. No new failures remain.
- Pyright: **0 errors, 0 warnings**, using the Poetry environment's Python.
- Ruff lint passes; formatting check passes for all 61 changed/new Python files.
- Documentation links and `git diff --check` pass. Terminology scan findings
  remain limited to historical reference and explicitly downstream deployment text.
- The numbered pipeline and publication transaction were reviewed in place.
  The fragment writer's original methods match the pre-refactor AST; changes
  are limited to its metadata accessor and input dispatcher integration.
- New tests cover independent definitions and resolved requests, current manifests,
  retained incoming artifacts, streamed explicit inputs, failure evidence, physical
  table existence, current export records, and final-table counts that differ from
  incoming counts. Existing rollback and retention tests remain active.

This phase changes pre-release Python names and metadata schema. Older databases
remain untouched and require a fresh compatible database path; no migration or
compatibility alias was added. Append, merge and retained staging history remain
outside this phase. No commit or publication was made as part of implementation.
