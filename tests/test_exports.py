import asyncio
from pathlib import Path

import pytest
from pydantic import ValidationError

from assquack import AssquackConfig, FileSystemDestination, asset
from assquack._errors import ExportError
from database_helpers import inspect_database


@pytest.mark.parametrize(
    ("export", "exports"), [(None, None), ("{missing}.parquet", False)]
)
def test_skipping_automatic_exports_allows_cache_and_manual_export(
    tmp_path: Path, export, exports
) -> None:
    @asset(table="main.groups", export=export)
    def groups():
        return [{"id": 1}]

    config = AssquackConfig(home=tmp_path, exports=exports)
    result = asyncio.run(groups(assquack_config=config))
    assert asyncio.run(groups.cache_first()(assquack_config=config)).cached
    with inspect_database(config) as db:
        assert db.execute("SELECT count(*) FROM assquack_meta.exports").fetchone() == (
            0,
        )
    assert result.asset.export("parquet") == str(
        tmp_path / "exports/main.groups.parquet"
    )


def test_opt_out_keeps_the_declaration_for_later_cached_runs(tmp_path: Path) -> None:
    @asset("main.orders", export="orders.parquet")
    def orders():
        return [{"id": 1}]

    cached_orders = orders.cache_first()
    asyncio.run(
        cached_orders(assquack_config=AssquackConfig(home=tmp_path, exports=False))
    )
    with pytest.raises(ExportError, match=r"config\.exports"):
        asyncio.run(
            cached_orders(assquack_config=AssquackConfig(home=tmp_path, exports=None))
        )

    config = AssquackConfig(home=tmp_path, exports=str(tmp_path))
    assert asyncio.run(cached_orders(assquack_config=config)).cached
    assert (tmp_path / "orders.parquet").exists()


def test_changed_destination_exports_cached_table_in_all_formats(
    tmp_path: Path,
) -> None:
    calls = 0

    @asset(table="main.orders", export="orders.parquet|csv|json")
    def orders():
        nonlocal calls
        calls += 1
        return [{"id": calls}]

    config = AssquackConfig(
        home=tmp_path,
        exports=FileSystemDestination(base_uri=str(tmp_path / "a")),
    )
    result = asyncio.run(orders.cache_first()(assquack_config=config))
    result_manifest = result.manifest
    assert calls == 1
    original_run_id = result_manifest.run_id
    original_request_id = result_manifest.request_id
    config.exports = FileSystemDestination(base_uri=str(tmp_path / "b"))
    result = asyncio.run(orders.cache_first()(assquack_config=config))
    result_manifest = result.manifest
    assert result.cached and calls == 1
    assert result_manifest.run_id == original_run_id
    assert result_manifest.request_id == original_request_id
    for folder in ("a", "b"):
        for suffix in ("parquet", "csv", "json"):
            assert (tmp_path / folder / f"orders.{suffix}").exists()
    assert asyncio.run(orders.cache_first()(assquack_config=config)).cached
    with inspect_database(config) as db:
        assert db.execute("SELECT count(*) FROM assquack_meta.exports").fetchone() == (
            6,
        )
        db.execute(
            "DELETE FROM assquack_meta.exports WHERE resolved_uri = ?",
            [str(tmp_path / "b/orders.csv")],
        )
    result = asyncio.run(orders.cache_first()(assquack_config=config))
    result_manifest = result.manifest
    assert result.cached and calls == 1
    with inspect_database(config) as db:
        assert db.execute("SELECT count(*) FROM assquack_meta.exports").fetchone() == (
            6,
        )
    assert result.asset.export("manual.parquet") == str(
        tmp_path / "exports/manual.parquet"
    )
    assert not (tmp_path / "a/manual.parquet").exists()
    assert not (tmp_path / "b/manual.parquet").exists()


def test_config_accepts_destination_instance_and_rejects_old_fields() -> None:
    destination = FileSystemDestination(base_uri="./out")
    assert AssquackConfig(exports=destination).exports is destination
    for field in (
        "enabled",
        "options",
        "snapshot_runs",
        "writer",
        "credential_provider",
    ):
        with pytest.raises(ValidationError):
            FileSystemDestination.model_validate({"base_uri": "./out", field: True})
