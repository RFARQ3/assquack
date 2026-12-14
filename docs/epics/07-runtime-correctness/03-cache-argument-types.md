# Cache identity for Python arguments

Status: **Complete**
Last updated: 2026-12-14
Epic: 07 Runtime Correctness
Phase: 03
Related docs: [Request identity](../../asset-identity.md#request-id)

## Decision

JSON converts tuples to arrays and dictionary keys to strings. A producer can
distinguish those inputs, so reusing the same publication can return wrong rows.
Encode the bound arguments with explicit container types before hashing. Keep
dictionary keys typed and sort entries independently of insertion order. This
changes request IDs and leaves asset IDs and the producer's arguments alone.

## Validation

The focused suite passed 56 tests. Changed list/tuple, integer/string key and
integer/enum inputs triggered new publications with the expected rows. Equivalent
positional and keyword calls and reordered dictionaries with mixed key types
reused the correct publication. Ruff, Pyright and whitespace checks passed.

## Related Docs

- [Request identity](../../asset-identity.md#request-id)
- [Shared argument mutation](../../potential-defects/shared-argument-mutation.md)
  describes a separate risk when the caller changes an input during execution.
