# Explicit opt-out for automatic exports

Status: **Complete**
Last updated: 2026-12-14
Epic: 07 Runtime Correctness
Phase: 04
Related docs: [Exports](../../exports.md#automatic-exports)

## Decision

Keep the [metadata refactor decision](../05-asset-metadata/01-metadata-and-identity.md)
to fail a declared export when its destination is missing. A forgotten environment
variable must never leave a successful job with missing output files. A warning
would still allow that job to succeed.

Use `exports=False` or `ASSQUACK_EXPORTS=false` to deliberately skip automatic
exports. Apply that choice to each request so the same asset can export again
when a destination is configured. Manual exports use their own destination.

## Validation

All 99 focused tests passed, including opt-out, missing configuration, cached
exports and manual exports. Ruff and Pyright passed. The documentation checker
reported only the nine existing references to the absent MAD.Prefect submodule.
