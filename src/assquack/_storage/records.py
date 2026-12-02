from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True, slots=True)
class AssetRecord:
    asset_id: str
    asset_name: str
    asset_signature: str
    schema_name: str
    table_name: str
    materialization_mode: str


@dataclass(frozen=True, slots=True)
class PublicationRecord:
    run_id: str
    materialized_at: datetime
    row_count: int
    asset_id: str = ""


@dataclass(frozen=True, slots=True)
class FragmentRunRecord:
    run_id: str
    asset_id: str
    asset_name: str
    root: Path
