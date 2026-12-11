# Shared argument mutation during execution

Status: **Confirmed cache-correctness bug; fix deferred**
Recorded: 2026-12-11
Reviewed baseline: `8b75bfe`, with the configuration-isolation fix staged

## Reproduced behaviour

Arguments retain ordinary Python references. Request identity is calculated
before producer execution, but another coroutine can mutate a nested argument
while the producer awaits. The published rows can then reflect different inputs
from those used to calculate the request identity.

An independent investigation reproduced this through the public API with
synthetic local data and asyncio events representing an ordinary wait for I/O:

1. Pass `OPTIONS = {"ids": [1, 2]}` to an asset using `**OPTIONS`.
2. Start execution and let the producer reach an await before reading `ids`.
   Assquack has already calculated the request identity for `[1, 2]`.
3. Another coroutine executes `OPTIONS["ids"].append(3)`, then lets the producer
   resume. The producer reads the shared list and publishes rows for `[1, 2, 3]`.
4. Call the same asset with caching and a fresh list containing `[1, 2]`.
   It incorrectly returns all three rows without executing the producer.
5. An uncached call with the fresh `[1, 2]` correctly produces only two rows.

The same failure was reproduced with bound arguments, mutable defaults and two
concurrent assets sharing a nested dictionary/list. No clock manipulation,
internal state changes, live services or manually edited database was involved.

Replacing a top-level dictionary entry after `**` unpacking did not change the
already-passed value. Mutation before execution began was reflected consistently
in identity and output. A synchronous producer that completed before another
coroutine could mutate its input was also unaffected in the tested case.

## Caller rule

**Do not mutate mutable argument objects while an asset execution is using them.**
This includes nested lists and dictionaries shared through global variables,
bound arguments or mutable defaults. Use independent argument data for work
that needs to change those values concurrently. Passing a dictionary with `**`
does not copy its nested values.

A producer deliberately transforming its own input is different: a deterministic
transformation can correctly map the original inputs to its output. The confirmed
failure here involved a separate coroutine changing shared inputs during a wait.

## Decision

The owner chose to document this issue and defer its fix. Configuration isolation
remains required and does not copy producer arguments. This record does not
authorize restoring argument-copying machinery.

Before proposing a fix, establish the copying boundary and supported treatment
of live resources such as generators and database connections. Measure memory
and runtime overhead for realistic argument sizes. A future fix should keep
identity and producer inputs consistent without silent fallback to shared
ordinary data. No copying implementation or performance benchmark was completed
as part of this investigation.

## Related Docs

- [Developer API](../developer-api.md#call-arguments-and-execution): argument semantics.
- [Configuration isolation](../developer-api.md#configuration-isolation): separate protection for execution settings.
- [Potential defects](README.md): deferred concerns and confirmed issues.
