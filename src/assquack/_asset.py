from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import duckdb

from assquack._config import AssquackConfig
from assquack._exports.destinations import ExportDestination
from assquack._manifest import AssquackManifest
from assquack._query import execute_query, query_dataframe
from assquack._storage.tables import TableReference, table_exists
from assquack._store import AssquackStore

if TYPE_CHECKING:
    from assquack._artifact import AssquackArtifact


@dataclass(frozen=True, slots=True)
class AssquackAsset:
    """Handle to the maintained table, not a frozen copy of one run's output."""

    store: AssquackStore
    table: TableReference
    cached: bool = False
    incoming_artifact: AssquackArtifact | None = None

    @property
    def config(self) -> AssquackConfig:
        return self.store.config

    @property
    def manifest(self) -> AssquackManifest:
        manifest = self.store.manifest(self.table)
        if manifest is None:
            raise LookupError("The table has no current Assquack publication.")
        return manifest

    @property
    def request_id(self) -> str:
        return self.manifest.request_id

    @property
    def definition_name(self) -> str:
        return self.manifest.definition_name

    @property
    def run_id(self) -> str:
        return self.manifest.run_id

    @property
    def published_row_count(self) -> int:
        return self.manifest.published_row_count

    async def query(
        self,
        sql: str | None = None,
        params: Sequence[object] | Mapping[str, object] | None = None,
    ) -> duckdb.DuckDBPyRelation:
        return execute_query(self.config, self.table, sql, params)

    def to_df(self) -> Any:
        return query_dataframe(self.config, self.table)

    def exists(self) -> bool:
        with self.store.connection() as connection:
            return table_exists(
                connection, replace(self.table, catalog_name=self.store.catalog)
            )

    def export(self, destination: str | ExportDestination) -> str | list[str]:
        from assquack._exports.operations import export_asset

        return export_asset(self, destination)
