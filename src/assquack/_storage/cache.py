from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import duckdb

from assquack._storage.metadata import MetadataRepository
from assquack._storage.records import PublicationRecord
from assquack._storage.tables import TableReference, table_exists

_LOGGER = logging.getLogger(__name__)


def find_cached_run(
    connection: duckdb.DuckDBPyConnection,
    metadata: MetadataRepository,
    *,
    asset_id: str,
    table: TableReference,
    expiration: timedelta | None = None,
) -> PublicationRecord | None:
    latest = metadata.find_current_publication(table)
    if latest is None:
        reason = "no current publication"
    elif latest.asset_id != asset_id:
        reason = "current publication belongs to another asset identity"
    elif not table_exists(connection, table):
        reason = "published table is missing"
    elif expiration is not None and _is_expired(latest, expiration):
        reason = "publication expired"
    else:
        return latest
    _LOGGER.debug("Cache miss: %s [asset=%s table=%s]", reason, asset_id, table.sql)
    return None


def _is_expired(run: PublicationRecord, expiration: timedelta) -> bool:
    if expiration < timedelta(0):
        raise ValueError("Cache expiration cannot be negative.")
    if expiration == timedelta(0):
        return True

    materialized_at = run.materialized_at
    if materialized_at.tzinfo is None:
        materialized_at = materialized_at.replace(tzinfo=UTC)
    return datetime.now(UTC) - materialized_at >= expiration


def asset_exists(
    connection: duckdb.DuckDBPyConnection,
    metadata: MetadataRepository,
    *,
    asset_id: str,
    table: TableReference,
) -> bool:
    return (
        find_cached_run(
            connection,
            metadata,
            asset_id=asset_id,
            table=table,
        )
        is not None
    )
