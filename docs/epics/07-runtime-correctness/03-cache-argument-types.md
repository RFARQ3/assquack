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
keys typed and sort entries for built-in dictionaries. Dictionary subclasses
use the existing type and representation fallback so different default factories
can produce distinct IDs. This changes request IDs and leaves asset IDs and
the producer's arguments alone.

## Validation

The tests confirm that switching from a list to a tuple, an integer key to a
string key or an integer to an enum triggers a new publication. Equivalent
positional and keyword calls and reordered built-in dictionaries with mixed
key types reuse the correct publication. The cache tests also distinguish a plain
dictionary from a `Counter` and `defaultdict(int)` from `defaultdict(str)`.
All 21 cache tests, Ruff, Pyright and whitespace checks passed.

## Related Docs

- [Request identity](../../asset-identity.md#request-id)
- [Shared argument mutation](../../potential-defects/shared-argument-mutation.md)
  describes a separate risk when the caller changes an input during execution.
