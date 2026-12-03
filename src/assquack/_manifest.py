from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from assquack._storage.tables import TableReference


@dataclass(frozen=True, slots=True)
class AssquackExportRecord:
    export_id: str
    uri: str
    resolved_uri: str
    format: str
    row_count: int
    created_at: datetime


@dataclass(frozen=True, slots=True)
class AssquackManifest:
    """Recorded state of the current publication, including its exported files."""

    database_path: Path
    table: TableReference
    run_id: str
    request_id: str
    definition_name: str
    materialized_at: datetime
    published_row_count: int
    exports: tuple[AssquackExportRecord, ...] = ()
