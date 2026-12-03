import asyncio
import hashlib
import importlib
import json

import duckdb
import pytest

from assquack import (
    AssquackArtifact,
    AssquackAsset,
    AssquackCallable,
    AssquackConfig,
    AssquackDefinition,
    AssquackManifest,
    AssquackStore,
    IngestionConfig,
    asset,
)
from assquack._storage.tables import TableReference
from database_helpers import inspect_database


def test_definition_copies_resolve_once_at_execution_without_registration(tmp_path):
    config = AssquackConfig(home=tmp_path)

    @asset("{customer}.orders_{region}", config=config)
    def orders(customer, region="west"):
        return [{"customer": customer, "region": region}]

    derived = orders.with_arguments(customer="acme")
    assert isinstance(orders, AssquackDefinition)
    assert derived is not orders and derived.fn is orders.fn
    assert orders.table == "{customer}.orders_west"
    assert derived.table == "acme.orders_west"
    assert not config.resolved_database_path.exists()
    request = derived.request((), {"region": "east"})
    assert request.table == TableReference("acme", "orders_east")
    identity = json.dumps(
        {
            "function": f"{orders.fn.__module__}.{orders.fn.__qualname__}",
            "name": "acme.orders_east",
            "arguments": {"customer": "acme", "region": "east"},
        },
        default=repr,
        sort_keys=True,
        separators=(",", ":"),
    )
    assert request.request_id == hashlib.sha256(identity.encode()).hexdigest()
    assert not config.resolved_database_path.exists()
    assert not hasattr(orders, "query") and not hasattr(orders, "exists")
    published = asyncio.run(AssquackCallable(derived)(region="east"))
    assert isinstance(published, AssquackAsset)
    assert isinstance(published.manifest, AssquackManifest)
    assert derived.table == "acme.orders_west"


def test_asset_manifest_is_current_but_incoming_artifact_is_original(tmp_path):
    config = AssquackConfig(
        home=tmp_path,
        ingestion=IngestionConfig(
            fragment_successful_runs_retained=2,
        ),
    )

    @asset("main.orders", config=config)
    def orders(value):
        return AssquackArtifact([{"value": value}])

    first = asyncio.run(orders(1))
    original = first.manifest
    incoming = first.incoming_artifact
    assert incoming is not None and incoming.complete and incoming.owned
    assert incoming.data is None and incoming.staging_table is None
    second = asyncio.run(orders(2))
    assert first.manifest == second.manifest
    assert first.run_id != original.run_id
    assert asyncio.run(first.query("SELECT value")).fetchall() == [(2,)]
    assert asyncio.run(incoming.query("SELECT value")).fetchall() == [(1,)]
    cached = asyncio.run(orders.cache_first()(2))
    assert cached.cached and cached.incoming_artifact is None
    with inspect_database(config) as connection:
        assert connection.execute(
            "SELECT count(*) FROM assquack_meta.runs"
        ).fetchone() == (2,)
        assert connection.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='assquack_stage'"
        ).fetchone() == (0,)


def test_collector_streams_artifacts_and_releases_input_data(tmp_path):
    config = AssquackConfig(
        home=tmp_path, ingestion=IngestionConfig(fragment_target_mb=0.000001)
    )
    pages = [AssquackArtifact([{"value": i}]) for i in range(3)]

    @asset("main.pages", config=config)
    def source():
        for index, page in enumerate(pages):
            if index:
                assert list(config.resolved_fragment_directory.rglob("*.ndjson"))
                assert pages[index - 1].data is None
            yield page

    result = asyncio.run(source())
    incoming = result.incoming_artifact
    assert incoming is not None and incoming.incoming_row_count == 3
    assert len(incoming.fragments) == 3
    assert all(page.data is None for page in pages)
    assert asyncio.run(incoming.query("SELECT sum(value)")).fetchall() == [(3,)]

    @asset("main.copy", config=config)
    def copied():
        return incoming

    assert asyncio.run(copied()).published_row_count == 3
    assert incoming.complete


def test_failed_collector_keeps_evidence_without_claiming_complete_count(
    tmp_path, monkeypatch
):
    pipeline = importlib.import_module("assquack._pipeline")
    cleanup = pipeline.cleanup
    attempts = []

    def observe(run):
        attempts.append(run)
        cleanup(run)

    monkeypatch.setattr(pipeline, "cleanup", observe)
    config = AssquackConfig(
        home=tmp_path, ingestion=IngestionConfig(fragment_target_mb=0.000001)
    )
    closed = []

    @asset("main.pages", config=config)
    def source():
        try:
            yield AssquackArtifact([{"value": 1}])
            raise RuntimeError("producer failed")
        finally:
            closed.append(True)

    with pytest.raises(RuntimeError, match="producer failed"):
        asyncio.run(source())
    incoming = attempts[0].artifact
    assert closed == [True]
    assert incoming.owned and not incoming.complete
    assert incoming.incoming_row_count is None
    assert incoming.fragments and incoming.directory.exists()
    with inspect_database(config) as connection:
        assert connection.execute(
            "SELECT incoming_row_count, published_row_count FROM assquack_meta.runs"
        ).fetchone() == (None, None)
    with pytest.raises(ValueError, match="Collect"):
        asyncio.run(incoming.query())


def test_manifest_measures_final_table_instead_of_incoming_count(tmp_path, monkeypatch):
    publication = importlib.import_module("assquack._pipeline.publish")

    class ExpandedPublication:
        def publish(self, connection, *, target, staging):
            connection.execute(
                f"CREATE TABLE {target.sql} AS SELECT * FROM {staging.sql} "
                f"UNION ALL SELECT * FROM {staging.sql}"
            )

    monkeypatch.setattr(publication, "_STRATEGIES", {"replace": ExpandedPublication})
    config = AssquackConfig(home=tmp_path)

    @asset("main.orders", config=config)
    def orders():
        return [{"value": 1}]

    result = asyncio.run(orders())
    assert result.incoming_artifact is not None
    assert result.incoming_artifact.incoming_row_count == 1
    assert result.manifest.published_row_count == 2
    with inspect_database(config) as connection:
        assert connection.execute(
            "SELECT incoming_row_count, published_row_count FROM assquack_meta.runs"
        ).fetchone() == (1, 2)


def test_manifest_exports_only_current_run_and_empty_artifact_queries(tmp_path):
    config = AssquackConfig(home=tmp_path)

    @asset("main.orders", config=config)
    def orders(count):
        return [{"value": i} for i in range(count)]

    old = asyncio.run(orders(1))
    old.export(str(tmp_path / "old.parquet"))
    assert len(old.manifest.exports) == 1
    current = asyncio.run(orders(0))
    assert current.manifest.exports == ()
    assert current.manifest.published_row_count == 0
    incoming = current.incoming_artifact
    assert incoming is not None and incoming.incoming_row_count == 0
    relation = asyncio.run(incoming.query("SELECT count(*)"))
    assert isinstance(relation, duckdb.DuckDBPyRelation)
    assert relation.fetchall() == [(0,)]
    old.export(str(tmp_path / "current.parquet"))
    assert len(current.manifest.exports) == 1
    assert current.manifest.exports[0].row_count == 0


def test_asset_exists_is_table_availability_not_request_cache(tmp_path):
    store = AssquackStore(AssquackConfig(home=tmp_path))
    handle = AssquackAsset(store, TableReference("main", "orders"))
    assert not handle.exists()
    with store.connection() as connection:
        connection.execute("CREATE TABLE orders AS SELECT 1 AS value")
    assert handle.exists()
    with pytest.raises(LookupError):
        _ = handle.manifest
