# Keep format specifications on unresolved template fields

Status: **Complete**
Last updated: 2026-12-14
Epic: 07 Runtime Correctness
Phase: 05
Related docs: [Developer API](../../developer-api.md)

## Decision

When an argument is missing, keep the entire named field, including its fixed format
specification. Apply the format when the caller supplies the value.

## Validation

All 34 asset contract and options tests passed, including the new test for
partial binding, date formatting and rebinding. Ruff and Pyright passed.
The link checker reported only the nine existing references to the absent
MAD.Prefect submodule.
