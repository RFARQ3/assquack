from __future__ import annotations

import json
import logging
from contextlib import AbstractContextManager
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

if TYPE_CHECKING:
    from assquack._artifact import AssquackArtifact
    from assquack._run import AssquackRun

import duckdb

from assquack._config import AssquackConfig
from assquack._errors import AssetNameConflictError
from assquack._manifest import AssquackManifest, ExportRecord
from assquack._storage.database import database_catalog, database_operation, transaction
from assquack._storage.records import FragmentRunRecord, RequestRecord
from assquack._storage.sql import quote_identifier
from assquack._storage.tables import TableReference

_LOGGER = logging.getLogger(__name__)


class AssquackStore:
    """Domain-oriented access to the small metadata catalog used by the MVP."""

    def __init__(self, config: AssquackConfig) -> None:
        self.config = config
        with database_operation(config) as connection:
            self._connection = connection
            self.catalog = database_catalog(config)
        self._schema = f"{quote_identifier(self.catalog)}.assquack_meta"

    def connection(self) -> AbstractContextManager[duckdb.DuckDBPyConnection]:
        """Lock access to the existing shared DuckDB connection."""
        return database_operation(self.config)

    def transaction(self) -> AbstractContextManager[duckdb.DuckDBPyConnection]:
        """Use inside connection() to atomically publish table and metadata."""
        return transaction(self._connection)

    def stage(self, artifact: AssquackArtifact, run_id: str) -> None:
        from assquack._pipeline.stage import create_shaped_staging
        from assquack._storage.json_reader import JsonReadRecovery
        from assquack._storage.schemas import replace_schema_strategy

        assert artifact.staging_table is not None
        reader = JsonReadRecovery()
        with self.connection() as connection:
            projections = replace_schema_strategy(
                self.config.schema, connection, lambda: artifact.fragments, reader
            ).resolve()
            create_shaped_staging(
                connection,
                artifact.staging_table,
                artifact.fragments,
                projections,
                run_id,
                reader,
            )

    def publish(
        self,
        artifact: AssquackArtifact,
        target: TableReference,
        *,
        mode: str,
        run_id: str,
        duration_ms: int,
    ) -> int:
        """Publish and measure the table inside the caller's store.transaction()."""
        from assquack._pipeline.publish import publication_strategy

        assert artifact.staging_table is not None
        with self.connection() as connection:
            publication_strategy(mode).publish(
                connection,
                target=target,
                staging=artifact.staging_table,
            )
            # Measure the maintained table, not its incoming contribution.
            count = connection.execute(f"SELECT count(*) FROM {target.sql}").fetchone()
            assert count is not None
            published_row_count = int(count[0])
            self.mark_run_successful(
                run_id,
                duration_ms=duration_ms,
                published_row_count=published_row_count,
                incoming_row_count=artifact.row_count,
            )
            self.record_publication(target, run_id)
            return published_row_count

    def cleanup(self, artifact: AssquackArtifact, table: TableReference) -> None:
        from assquack._storage.retention import prune_fragments, prune_staging

        with self.connection():
            prune_staging(self, table, self.config.retention)
            prune_fragments(self, table, self.config.retention)

    def check_asset_name(self, table: TableReference, name: str) -> None:
        row = self._connection.execute(
            f"SELECT asset_name FROM {self._schema}.assets "
            "WHERE lower(schema_name) = lower(?) AND lower(table_name) = lower(?)",
            [table.schema_name, table.table_name],
        ).fetchone()
        if row is not None and row[0] != name:
            raise AssetNameConflictError(
                f"Table '{table.schema_name}.{table.table_name}' "
                "is registered as asset "
                f"{row[0]!r}, but this definition specifies {name!r}. "
                f"To name a different operation, use name={row[0]!r}, "
                f"operation_name={name!r}."
            )

    def artifact_expired(self, run_id: str) -> bool:
        row = self._connection.execute(
            f"SELECT staging_pruned FROM {self._schema}.runs WHERE run_id = ?",
            [run_id],
        ).fetchone()
        return bool(row and row[0])

    def mark_fragments_pruned(self, run_id: str) -> None:
        self._connection.execute(
            f"UPDATE {self._schema}.runs SET fragments_pruned = true WHERE run_id = ?",
            [run_id],
        )

    def prune_staging(
        self, table: TableReference, successful_runs: int, failed_runs: int
    ) -> None:
        # Only existing staging tables count; failures before staging consume no slot.
        rows = self._connection.execute(
            f"""
            SELECT run_id FROM (
                SELECT r.run_id, r.status, row_number() OVER (
                    PARTITION BY r.status
                    ORDER BY CASE WHEN r.status = 'success' THEN r.materialized_at
                                  ELSE r.runtime END DESC, r.runtime DESC, r.run_id DESC
                ) AS position
                FROM {self._schema}.runs r
                JOIN information_schema.tables t
                  ON t.table_catalog = ? AND t.table_schema = 'assquack_stage'
                 AND t.table_name = 'shaped_' || r.run_id
                WHERE lower(r.schema_name) = lower(?) AND lower(r.table_name) = lower(?)
                  AND r.status IN ('success', 'failed') AND r.outcome != 'running'
            ) WHERE (status = 'success' AND position > ?)
                 OR (status = 'failed' AND position > ?)
            """,
            [
                self.catalog,
                table.schema_name,
                table.table_name,
                successful_runs,
                failed_runs,
            ],
        ).fetchall()
        for (run_id,) in rows:
            staging = TableReference("assquack_stage", f"shaped_{run_id}", self.catalog)
            with self.transaction():
                self._connection.execute(f"DROP TABLE {staging.sql}")
                self._connection.execute(
                    f"UPDATE {self._schema}.runs SET staging_pruned = true "
                    "WHERE run_id = ?",
                    [run_id],
                )

    def save_request(self, asset: RequestRecord) -> None:
        self._connection.execute(
            f"""
            INSERT INTO {self._schema}.requests (
                request_id, asset_name, operation_name, definition_signature,
                schema_name, table_name,
                materialization_mode
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (request_id) DO UPDATE SET
                asset_name = excluded.asset_name,
                operation_name = excluded.operation_name,
                definition_signature = excluded.definition_signature,
                schema_name = excluded.schema_name,
                table_name = excluded.table_name,
                materialization_mode = excluded.materialization_mode
            """,
            [
                asset.request_id,
                asset.asset_name,
                asset.operation_name,
                asset.definition_signature,
                asset.schema_name,
                asset.table_name,
                asset.materialization_mode,
            ],
        )

    def start_run(
        self,
        run_id: str,
        request_id: str,
        runtime: datetime,
        table: TableReference,
        config: AssquackConfig,
    ) -> None:
        # Save plain configuration once; later cleanup must not depend on new
        # defaults, environment settings or the process's working directory.
        snapshot = config.model_dump(mode="json", by_alias=True)
        snapshot["home"] = str(config.home.absolute())
        snapshot["database_path"] = str(config.resolved_database_path.absolute())
        snapshot["ingestion"]["fragment_directory"] = str(
            config.resolved_fragment_directory.absolute()
        )
        snapshot["duckdb"]["temp_directory"] = str(
            config.resolved_temp_directory.absolute()
        )

        self._connection.execute(
            f"""
            INSERT INTO {self._schema}.runs (
                run_id, request_id, status, runtime, fragments_owned,
                schema_name, table_name, config, asset_name, operation_name
            ) SELECT ?, ?, 'running', ?, false, ?, ?, ?, asset_name, operation_name
              FROM {self._schema}.requests WHERE request_id = ?
            """,
            [
                run_id,
                request_id,
                runtime,
                table.schema_name,
                table.table_name,
                json.dumps(snapshot),
                request_id,
            ],
        )

    def save_run_state(self, run: AssquackRun) -> None:
        """Save invocation diagnostics without changing the publication status."""
        self._connection.execute(
            f"""
            UPDATE {self._schema}.runs SET
                export_status = ?, outcome = ?,
                failed_stage = ?, error_type = ?, error_message = ?, duration_ms = ?,
                incoming_row_count = ?
            WHERE run_id = ?
            """,
            [
                run.export_status,
                run.outcome,
                run.failed_stage,
                run.error_type,
                run.error_message,
                run.duration_ms,
                run.incoming_row_count,
                run.id,
            ],
        )

    def claim_run_fragments(self, run_id: str) -> None:
        """Record ownership only after exclusively creating the run directory."""

        self._connection.execute(
            f"UPDATE {self._schema}.runs SET fragments_owned = true WHERE run_id = ?",
            [run_id],
        )

    def manifest(self, table: TableReference) -> AssquackManifest | None:
        """Load the current publication and only its recorded exports."""
        with self.connection():
            row = self._connection.execute(
                f"""
                SELECT r.run_id, r.request_id, r.asset_name, r.operation_name,
                       CAST(r.materialized_at AS VARCHAR), r.published_row_count
                FROM {self._schema}.assets a
                JOIN {self._schema}.runs r ON r.run_id = a.run_id
                JOIN {self._schema}.requests q ON q.request_id = r.request_id
                WHERE lower(a.schema_name) = lower(?) AND lower(a.table_name) = lower(?)
                    AND r.status = 'success'
                """,
                [table.schema_name, table.table_name],
            ).fetchone()
            if row is None:
                return None
            exports = self._connection.execute(
                f"SELECT export_id, uri, resolved_uri, format, row_count, "
                f"CAST(created_at AS VARCHAR) FROM {self._schema}.exports "
                "WHERE run_id = ? ORDER BY created_at, export_id",
                [row[0]],
            ).fetchall()
        return AssquackManifest(
            self.config.resolved_database_path,
            TableReference(table.schema_name, table.table_name, self.catalog),
            row[0],
            row[1],
            row[2],
            row[3],
            datetime.fromisoformat(row[4]),
            row[5],
            tuple(
                ExportRecord(
                    item[0],
                    item[1],
                    item[2],
                    item[3],
                    item[4],
                    datetime.fromisoformat(item[5]),
                )
                for item in exports
            ),
        )

    def record_publication(self, table: TableReference, run_id: str) -> None:
        self._connection.execute(
            f"""
            INSERT INTO {self._schema}.assets
            SELECT lower(?), lower(?), ?, asset_name FROM {self._schema}.runs
            WHERE run_id = ?
            ON CONFLICT (schema_name, table_name) DO UPDATE SET run_id = excluded.run_id
            """,
            [table.schema_name, table.table_name, run_id, run_id],
        )

    def recover_interrupted_runs(
        self, table: TableReference, active_run_ids: tuple[str, ...] = ()
    ) -> None:
        """Mark abandoned attempts failed while holding the shared connection lock."""

        self._connection.execute(
            f"""
            UPDATE {self._schema}.runs
            SET status = CASE WHEN status = 'success'
                                  THEN 'success' ELSE 'failed' END,
                outcome = 'failed',
                export_status = CASE WHEN export_status = 'running'
                    THEN 'failed' ELSE export_status END,
                failed_stage = CASE WHEN export_status = 'running' THEN 'export' END,
                error_type = 'InterruptedRun',
                error_message = 'Interrupted before completion',
                error = CASE WHEN status = 'success' THEN error
                    ELSE 'Interrupted before publication completed' END
            WHERE lower(schema_name) = lower(?) AND lower(table_name) = lower(?)
                AND outcome = 'running'
                AND run_id NOT IN (SELECT unnest(?::VARCHAR[]))
            """,
            [table.schema_name, table.table_name, list(active_run_ids)],
        )

    def find_obsolete_fragment_runs(
        self,
        table: TableReference,
        successful_runs: int,
        failed_runs: int,
    ) -> list[FragmentRunRecord]:
        """Find older completed runs across all assets writing to this table."""

        # Active runs do not count towards retention, even after publication.
        rows = self._connection.execute(
            f"""
            SELECT run_id, request_id, asset_name,
                   config ->> '$.ingestion.fragment_directory' FROM (
                SELECT r.run_id, r.request_id, a.asset_name, r.config,
                       r.status, row_number() OVER (
                    PARTITION BY r.status
                    ORDER BY CASE WHEN r.status = 'success' THEN r.materialized_at
                                  ELSE r.runtime END DESC, r.runtime DESC, r.run_id DESC
                ) AS position
                FROM {self._schema}.runs r
                JOIN {self._schema}.requests a ON a.request_id = r.request_id
                WHERE lower(r.schema_name) = lower(?) AND lower(r.table_name) = lower(?)
                    AND r.status IN ('success', 'failed')
                    AND r.outcome != 'running' AND r.fragments_owned
                    AND NOT r.fragments_pruned
            )
            WHERE (status = 'success' AND position > ?)
                OR (status = 'failed' AND position > ?)
            """,
            [table.schema_name, table.table_name, successful_runs, failed_runs],
        ).fetchall()
        return [FragmentRunRecord(row[0], row[1], row[2], Path(row[3])) for row in rows]

    def has_export(
        self, run_id: str, resolved_uri: str, destination_fingerprint: str
    ) -> bool:
        row = self._connection.execute(
            f"""
            SELECT count(*)
            FROM {self._schema}.exports
            WHERE run_id = ? AND resolved_uri = ? AND destination_fingerprint = ?
            """,
            [run_id, resolved_uri, destination_fingerprint],
        ).fetchone()
        return bool(row and row[0])

    def mark_run_successful(
        self,
        run_id: str,
        *,
        duration_ms: int,
        published_row_count: int,
        incoming_row_count: int | None,
    ) -> None:
        self._connection.execute(
            f"""
            UPDATE {self._schema}.runs
            SET status = 'success',
                materialized_at = current_timestamp,
                duration_ms = ?,
                published_row_count = ?, incoming_row_count = ?,
                error = NULL
            WHERE run_id = ?
            """,
            [duration_ms, published_row_count, incoming_row_count, run_id],
        )

        # The main pipeline owns the transaction containing the table
        # replacement and both metadata updates. Use the run's exact timestamp.
        self._connection.execute(
            f"""
            UPDATE {self._schema}.requests AS a
            SET first_materialized_at = coalesce(
                    a.first_materialized_at, r.materialized_at
                ),
                last_materialized_at = r.materialized_at
            FROM {self._schema}.runs AS r
            WHERE r.run_id = ? AND a.request_id = r.request_id
            """,
            [run_id],
        )

    def mark_run_failed(self, run_id: str, error: str, duration_ms: int) -> None:
        """Fail an unpublished attempt without invalidating a committed table."""
        self._connection.execute(
            f"""
            UPDATE {self._schema}.runs
            SET status = 'failed', duration_ms = ?, error = ?
            WHERE run_id = ? AND status = 'running'
            """,
            [duration_ms, error[:4_000], run_id],
        )

    def record_export(
        self,
        *,
        run_id: str,
        request_id: str,
        alias: str | None,
        uri: str,
        resolved_uri: str,
        destination_fingerprint: str,
        row_count: int,
        format_name: str = "parquet",
        role: str = "default",
        options: dict[str, object] | None = None,
    ) -> None:
        self._connection.execute(
            f"""
            INSERT INTO {self._schema}.exports (
                export_id, run_id, request_id, alias, uri, resolved_uri,
                destination_fingerprint,
                format, role, row_count, options_json, created_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, current_timestamp
            )
            """,
            [
                str(uuid4()),
                run_id,
                request_id,
                alias,
                uri,
                resolved_uri,
                destination_fingerprint,
                format_name,
                role,
                row_count,
                json.dumps(options or {}),
            ],
        )
