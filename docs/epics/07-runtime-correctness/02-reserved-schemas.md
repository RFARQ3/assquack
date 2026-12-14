# Reserved asset schemas

Status: **Complete**
Last updated: 2026-12-14
Epic: 07 Runtime Correctness
Phase: 02
Related docs: [Internal schemas](../../storage-model.md#internal-schemas)

## Decision

An asset targeting `assquack_meta.exports` replaced the export history before
manifest loading failed. The replacement had already committed, so the error
could not restore the records.

Reject both internal schemas in `resolve_table` once the final schema name is
known. This covers all present and future internal tables without restricting
queries or Assquack's own writes.

## Validation

All 28 focused tests passed. Independent review confirmed that literal and
templated destinations in either reserved schema fail before extraction, while
similarly named user schemas still work. Existing export records and staging
data remained readable. Ruff, Pyright and whitespace checks passed. The link
checker found only nine existing missing MAD.Prefect references.

## Related Docs

- [Developer API](../../developer-api.md)
- [Internal schemas](../../storage-model.md#internal-schemas)
