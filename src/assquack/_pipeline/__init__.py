"""Resolve, materialize, stage, publish and export one asset call."""

from __future__ import annotations

import logging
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

_LOGGER = logging.getLogger(__name__)


async def run_pipeline(request: AssquackRequest) -> AssquackResult:
    """Run each stage and record export progress, the outcome and any failure.

    The work helpers do not manage invocation outcomes. Publication and its success
    record commit together; a later export failure leaves that table available.
    """
    run = AssquackRun(request)
    resources = ExitStack()
    try:
        # 1. Register request identity, check the cache and prepare exports.
        with run.stage("resolve"):
            resolve(run, resources)

        # 2. Materialize the asset's data into NDJSON fragment files.
        if run.cached is None:
            with run.stage("materialize"):
                await materialize(run)

        # Hold the database lock through staging (3), publication (4) and export (5).
        with run.storage.connection():
            # 3. Stage the fragments using DuckDB's inferred columns and types.
            if run.cached is None:
                with run.stage("stage"):
                    stage(run)

            # 4. Publish the table and its success metadata in one transaction.
            if run.cached is None:
                with run.stage("publish"), run.storage.transaction():
                    publish(run)
                run.log("Publication committed: rows=%d", run.published_row_count)

            # 5. Export the publication, retaining each completed file's record.
            with run.stage("export"):
                if run.export_targets:
                    run.export_status = "running"
                    run.save_state()
                    export(run)
                    run.export_status = "success"
                else:
                    run.export_status = "skipped"
                    run.log("Export skipped: no outputs configured")
                run.save_state()

            # Record successful completion of the overall run.
            try:
                run.outcome = "success"
                run.save_state()
            except BaseException as error:
                run.fail(None, error)
                raise

            manifest = run.storage.manifest(run.request.table)
            assert manifest is not None
            return AssquackResult(
                asset=AssquackAsset(
                    run.storage, run.request.table, manifest.asset_name
                ),
                manifest=manifest,
                incoming_artifact=run.artifact
                if run.cached is None
                else AssquackArtifact(cached=True),
            )
    finally:
        cleanup(run)
        try:
            resources.close()
        except Exception:
            _LOGGER.warning(
                "Could not release export destination for run %s",
                run.run_id,
                exc_info=True,
            )
        if run.outcome == "success":
            run.log(
                "Run completed in %d ms: cached=%s rows=%d publication=%s",
                run.duration_ms,
                run.cached is not None,
                run.published_row_count,
                run.cached.run_id if run.cached else run.id,
            )


def cleanup(run: AssquackRun) -> None:
    """Apply staging and fragment retention after the run's outcome is known."""
    if run.store is None:
        return
    try:
        run.storage.cleanup(run.artifact, run.request.table)
    except Exception:
        _LOGGER.warning("Could not clean up run %s", run.run_id, exc_info=True)
    finally:
        if run.persisted and run.catalog is not None:
            with CONNECTION_LOCK:
                ACTIVE_RUNS.discard((run.catalog, run.id))
