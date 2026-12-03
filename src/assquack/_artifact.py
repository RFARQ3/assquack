from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb

from assquack._storage.fragment_writer import FragmentFile
from assquack._storage.json_reader import JsonReadRecovery, read_json_sql
from assquack._storage.tables import TableReference

if TYPE_CHECKING:
    from assquack._store import AssquackStore


@dataclass
class AssquackArtifact:
    """Incoming data backed by raw fragments; staging is a transient typed view."""

    data: object = None
    fragments: list[FragmentFile] = field(default_factory=list[FragmentFile])
    store: AssquackStore | None = None
    run_id: str | None = None
    directory: Path | None = None
    incoming_row_count: int | None = None
    complete: bool = False
    owned: bool = False
    staging_table: TableReference | None = None

    async def query(
        self,
        sql: str | None = None,
        params: Sequence[object] | Mapping[str, object] | None = None,
    ) -> duckdb.DuckDBPyRelation:
        if not self.complete or self.store is None:
            raise ValueError("Collect the artifact before querying its stored data.")
        with self.store.connection() as connection:
            if not self.fragments:
                return connection.sql(
                    "FROM (SELECT NULL::VARCHAR AS _qa_run_id WHERE false) "
                    + (sql or ""),
                    params=params,
                )
            paths = [fragment.path for fragment in self.fragments]
            return JsonReadRecovery().read(
                paths,
                lambda limit: connection.sql(
                    f"FROM {read_json_sql(paths, limit)} " + (sql or ""),
                    params=params,
                ),
            )
