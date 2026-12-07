from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class RequestRecord:
    request_id: str
    asset_name: str
    operation_name: str
    definition_signature: str
    schema_name: str
    table_name: str
    materialization_mode: str


@dataclass(frozen=True, slots=True)
class FragmentRunRecord:
    run_id: str
    request_id: str
    asset_name: str
    root: Path
