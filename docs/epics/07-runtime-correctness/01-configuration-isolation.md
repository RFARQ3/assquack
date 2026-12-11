# Per-execution Configuration Isolation

Status: **Complete**
Last updated: 2026-12-11
Epic: 07 Runtime Correctness
Phase: 01
Related docs: [Configuration isolation](../../developer-api.md#configuration-isolation)

## Direction

Deep-copy the selected configuration once when resolving each execution's request.
The request, run and returned asset retain that private configuration. Later caller
changes apply to later executions, never earlier results. Argument values retain
normal Python references; this change does not restore argument-copying machinery.

This follows MAD.Prefect's independent options in `DataAsset.__init__`. Assquack
introduced configuration copying in `6945573` and removed it in `1b3e6d5` alongside
argument snapshots. The owner explicitly restored configuration isolation on
11 December 2026. Preserve it as required by the linked developer contract.

## Validation

Check selected-config precedence and changes before awaiting; nested settings
must be independent. Publish into two local databases using one changing caller
configuration, then prove the first result still queries and exports its original
rows and records the original database/publication. Preserve ordinary argument
reference tests and exercise export destinations with the full offline suite.

## Related Docs

- [Developer API](../../developer-api.md#configuration-isolation)
- [Configuration](../../configuration.md#attaching-configuration-to-assets)
- [Request stages history](../01-mvp/08-request-and-run-pipeline.md)

## Results

The focused suite passed 62 tests. The full offline suite passed 590 tests, with
eight optional pandas/Arrow cases skipped because those packages are absent.
Tests explicitly imported this checkout's source. Ruff lint/format, Pyright
(zero errors and warnings) and whitespace checks passed. Documentation checking
reported only the nine existing missing MAD.Prefect reference links.

Independent review found no correctness or cleanliness issues. It passed 42
focused tests and a separate public-API probe confirming the original database's
query rows, export rows, export metadata and manifest after caller configuration
changes. Await-time configuration selection and ordinary argument references
remain intact. The implementation adds one deep-copy operation and its explanatory
comment, with no argument-copying framework or extra connection checks.
