# Run ID collision from identical start timestamps

Status: **Potential defect; deferred**
Recorded: 2026-12-03
Reviewed baseline: `264b24f`

## Concern

Two executions of the same request with identical start timestamps calculate
the same run ID. Within the same database, the second fresh execution fails
when inserting its run record rather than proceeding as a distinct attempt.

## Evidence and limits

[AssquackRun.identify](../../src/assquack/_run.py) hashes the request ID and
the runtime timestamp with MD5. This is identical input producing an identical
ID, not a cryptographic hash collision.

[Existing run-identity tests](../../tests/test_run_identity.py) explicitly freeze
the clock and expect the second execution to raise a database constraint error.
They verify that the original run and fragment files are preserved and that the
second function call does not execute. These tests were read, not rerun for this
note. Occurrence under real scheduling has not been measured.

## Deferred follow-up

Assess whether timestamp uniqueness is adequate for supported execution patterns.
If needed, add a distinct per-execution component while preserving the request
association and protection against overwriting existing run evidence. No run-ID
algorithm change is authorised by this note; this concern does not block the
asset-model refactor.

## Related Docs

- [Potential defects](README.md)
- [Asset-model feedback](../reviews/2026-12-03-asset-model-feedback.md)
