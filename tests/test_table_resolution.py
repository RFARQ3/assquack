import asyncio
import warnings

import pytest

from assquack import AssquackConfig, MissingAssetSchemaWarning, asset
from assquack._request import resolve_table as _resolve_table
from assquack._storage.tables import TableReference


def test_missing_schema_warns_and_uses_main() -> None:
    with pytest.warns(
        MissingAssetSchemaWarning,
        match="does not define a DuckDB schema; using 'main'",
    ):
        table = _resolve_table(
            "orders",
            asset_name="orders",
        )

    assert table == TableReference("main", "orders")


def test_qualified_table_uses_its_declared_schema_without_warning() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", MissingAssetSchemaWarning)
        table = _resolve_table(
            "bronze.orders",
            asset_name="orders",
        )

    assert table == TableReference("bronze", "orders")


@pytest.mark.parametrize(
    "schema", ["assquack_meta", "ASSQUACK_STAGE", "Assquack-Meta", "assquack-stage"]
)
def test_rejects_reserved_schema_after_template_expansion(tmp_path, schema):
    @asset("{schema}.orders", config=AssquackConfig(home=tmp_path))
    def orders(schema):
        pytest.fail("A reserved destination must fail before extraction")

    with pytest.raises(ValueError, match="reserved by Assquack"):
        asyncio.run(orders(schema))


def test_rejected_asset_preserves_export_history_and_staging_data(tmp_path):
    config = AssquackConfig(home=tmp_path)

    @asset("sales.orders", config=config)
    def orders():
        return [{"id": 42}]

    result = asyncio.run(orders())
    result.asset.export("parquet")
    history = result.asset.manifest.exports
    assert len(history) == 1

    @asset("assquack_meta.exports", config=config)
    def inventory():
        pytest.fail("An asset must never replace Assquack's export history")

    with pytest.raises(ValueError, match="assquack_meta"):
        asyncio.run(inventory())

    assert result.asset.manifest.exports == history
    staged = asyncio.run(result.incoming_artifact.query("SELECT id"))
    assert staged is not None
    assert staged.fetchall() == [(42,)]
