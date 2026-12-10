"""Resolve, materialize, stage, publish, export and clean up one asset call."""

from __future__ import annotations

from contextlib import ExitStack

from assquack._artifact import AssquackArtifact
from assquack._asset import AssquackAsset
from assquack._pipeline.export import export
from assquack._pipeline.materialize import materialize
from assquack._pipeline.publish import publish
from assquack._pipeline.resolve import resolve
from assquack._pipeline.stage import stage
from assquack._request import AssquackRequest
from assquack._result import AssquackResult
from assquack._run import ACTIVE_RUNS, AssquackRun
from assquack._storage.database import CONNECTION_LOCK


async def run_pipeline(request: AssquackRequest) -> AssquackResult:
    """Record each stage, preserving committed data if a later step fails."""
    run = AssquackRun(request)
    resources = ExitStack()
    failure: BaseException | None = None
    try:
        # Resolve exports before source work, so missing configuration fails early.
        with run.stage("resolve"):
            resolve(run, resources)

        if run.cached is None:
            with run.stage("materialize"):
                await materialize(run)
        else:
            for name in ("materialize", "stage", "publish"):
                run.set_stage(name, "skipped")

        # No database lock spans producer awaits. Hold it through publication
        # and export so another call cannot replace the data being exported.
        with run.storage.connection():
            if run.cached is None:
                with run.stage("stage"):
                    stage(run)
                with run.stage("publish"), run.storage.transaction():
                    publish(run)
                    run.set_stage("publish", "success")
                run.log("Publication committed: rows=%d", run.published_row_count)

            with run.stage("export"):
                if run.export_targets:
                    export(run)
                else:
                    run.set_stage("export", "skipped")
                    run.log("Export skipped: no outputs configured")

            manifest = run.storage.manifest(run.request.table)
            assert manifest is not None
            result = AssquackResult(
                asset=AssquackAsset(
                    run.storage, run.request.table, manifest.asset_name
                ),
                manifest=manifest,
                incoming_artifact=run.artifact
                if run.cached is None
                else AssquackArtifact(cached=True),
            )
    except BaseException as error:
        failure = error
        raise
    finally:
        # Cleanup is part of completion, not best-effort background maintenance.
        # Keep the earlier exception if both execution and cleanup fail; each
        # stage's own error remains in the JSON diagnostics.
        try:
            for name, outcome in run.pipeline_status.items():
                if name != "cleanup" and outcome["status"] == "unstarted":
                    outcome["status"] = "skipped"
            with run.stage("cleanup"):
                try:
                    cleanup(run)
                except BaseException as pruning_error:
                    try:
                        resources.close()
                    except BaseException as release_error:
                        pruning_error.add_note(
                            f"Resource release also failed: {release_error}"
                        )
                    raise
                else:
                    resources.close()
        except BaseException as cleanup_error:
            if failure is None:
                raise
            failure.add_note(
                f"Cleanup also failed: {type(cleanup_error).__name__}: {cleanup_error}"
            )
        finally:
            if run.persisted and run.catalog is not None:
                with CONNECTION_LOCK:
                    ACTIVE_RUNS.discard((run.catalog, run.id))

    run.log(
        "Run completed in %d ms: cached=%s rows=%d publication=%s",
        run.duration_ms,
        run.cached is not None,
        run.published_row_count,
        manifest.run_id,
    )
    return result


def cleanup(run: AssquackRun) -> None:
    if run.store is not None and run.persisted:
        run.storage.cleanup(run.request.table, run.id)
