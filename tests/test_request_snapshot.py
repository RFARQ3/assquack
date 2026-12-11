"""Keep MAD.Prefect option isolation and ordinary Python argument references."""

import asyncio
from datetime import timedelta

import duckdb
import pytest

from assquack import AssquackConfig, FileSystemDestination, asset
from assquack._options import ExportSpec


def test_sibling_requests_keep_their_own_formatted_options():
    @asset(
        "bronze.{endpoint}",
        name="source_{endpoint}",
        export={"uri": "raw/{endpoint}.parquet", "format": "parquet"},
    )
    def source(endpoint: str):
        raise AssertionError("Creating requests must not execute the producer")

    orders = source.with_arguments(endpoint="orders")
    customers = source.with_arguments(endpoint="customers")
    first = orders.request((), {})
    second = customers.request((), {})
    overridden = orders.request((), {"endpoint": "returns"})

    assert first.table.table_name == "orders"
    assert first.asset_name == "source_orders"
    assert first.export == {
        "uri": "raw/orders.parquet",
        "format": "parquet",
    }
    assert second.export == {
        "uri": "raw/customers.parquet",
        "format": "parquet",
    }
    assert overridden.export == {
        "uri": "raw/returns.parquet",
        "format": "parquet",
    }
    assert orders.export == first.export
    assert customers.export == second.export
    assert source.table == "bronze.{endpoint}"
    assert source.export == {"uri": "raw/{endpoint}.parquet", "format": "parquet"}


def test_option_overrides_do_not_change_an_existing_request_or_base_templates():
    @asset(
        "bronze.{endpoint}",
        export="raw/{endpoint}.parquet",
        cache_expiration=timedelta(hours=1),
    )
    def source(endpoint: str):
        raise AssertionError("Creating requests must not execute the producer")

    first = source.request((), {"endpoint": "orders"})
    export: ExportSpec = {"uri": "processed/{endpoint}.csv", "format": "csv"}
    configured = source.with_options(
        table="silver.{endpoint}", export=export, cache_expiration=None
    )
    export["uri"] = "changed.csv"
    second = configured.request((), {"endpoint": "customers"})

    assert first.table.schema_name == "bronze"
    assert first.export == "raw/orders.parquet"
    assert first.use_cache
    assert first.cache_expiration == timedelta(hours=1)
    assert second.table.schema_name == "silver"
    assert second.export == {
        "uri": "processed/customers.csv",
        "format": "csv",
    }
    assert not second.use_cache
    assert source.export == "raw/{endpoint}.parquet"


def test_export_declaration_changes_do_not_rewrite_an_existing_request():
    export: ExportSpec = {"uri": "raw/{endpoint}.parquet", "format": "parquet"}

    @asset("bronze.{endpoint}", export=export)
    def source(endpoint: str):
        raise AssertionError("Creating requests must not execute the producer")

    request = source.request((), {"endpoint": "orders"})
    export["uri"] = "changed.csv"
    export["format"] = "csv"

    assert request.export == {
        "uri": "raw/orders.parquet",
        "format": "parquet",
    }
    assert (source.request((), {"endpoint": "customers"})).export == {
        "uri": "raw/customers.parquet",
        "format": "parquet",
    }


@pytest.mark.parametrize(
    "argument_source", ["positional", "keyword", "keyword_only", "bound", "default"]
)
def test_pending_call_uses_current_nested_arguments(tmp_path, argument_source):
    filters = {"ids": [1, 2]}

    @asset("bronze.orders")
    def source(filters=filters):
        assert filters is original_filters
        return [{"id": number} for number in filters["ids"]]

    @asset("bronze.orders")
    def keyword_source(*, filters):
        assert filters is original_filters
        return [{"id": number} for number in filters["ids"]]

    original_filters = filters
    config = AssquackConfig(home=tmp_path)
    if argument_source == "positional":
        pending = source(filters, assquack_config=config)
    elif argument_source == "keyword":
        pending = source(filters=filters, assquack_config=config)
    elif argument_source == "keyword_only":
        pending = keyword_source(filters=filters, assquack_config=config)
    elif argument_source == "bound":
        pending = source.with_arguments(filters=filters)(assquack_config=config)
    else:
        pending = source(assquack_config=config)

    filters["ids"].append(3)
    result = asyncio.run(pending)
    assert result.manifest.published_row_count == 3
    assert asyncio.run(result.asset.query("SELECT id ORDER BY id")).fetchall() == [
        (1,),
        (2,),
        (3,),
    ]


@pytest.mark.parametrize("config_source", ["default", "asset", "call"])
def test_request_copies_effective_config(tmp_path, config_source):
    attached = AssquackConfig(home=tmp_path / "attached")
    override = AssquackConfig(home=tmp_path / "override")

    @asset("main.orders", config=attached if config_source != "default" else None)
    def source():
        raise AssertionError("Binding configuration must not execute the producer")

    request = source.request(
        (), {}, config=override if config_source == "call" else None
    )
    if config_source == "default":
        assert request.config.home == AssquackConfig().home
    else:
        selected = override if config_source == "call" else attached
        assert request.config == selected
        assert request.config is not selected


def test_call_resolves_arguments_and_config_when_awaited(tmp_path):
    @asset("main.{selection[endpoint]}", export="{selection[endpoint]}.parquet")
    def source(selection):
        return [{"endpoint": selection["endpoint"]}]

    selection = {"endpoint": "orders"}
    config = AssquackConfig(home=tmp_path, exports=str(tmp_path / "first"))
    pending = source(selection, assquack_config=config)
    selection["endpoint"] = "customers"
    config.exports = FileSystemDestination(base_uri=str(tmp_path / "second"))
    expected = source.request((selection,), {}, config=config)
    result = asyncio.run(pending)
    result_manifest = result.manifest

    assert result.asset.table.table_name == "customers"
    assert result_manifest.request_id == expected.request_id
    assert result.asset.store.config.model_dump() == config.model_dump()
    assert result.asset.store.config is not config
    assert asyncio.run(result.asset.query()).fetchall()[0][2] == "customers"
    assert (tmp_path / "second/customers.parquet").is_file()
    assert not (tmp_path / "first").exists()


def test_request_configuration_copies_nested_settings(tmp_path):
    config = AssquackConfig(home=tmp_path, exports=str(tmp_path / "exports"))

    @asset("main.orders", config=config)
    def orders():
        return [{"id": 1}]

    request = orders.request((), {})
    config.duckdb.threads = 2
    config.ingestion.fragment_target_mb = 1
    config.retention.successful_fragment_runs = 4
    assert isinstance(config.exports, FileSystemDestination)
    config.exports.base_uri = str(tmp_path / "changed")

    assert request.config.duckdb.threads == 4
    assert request.config.ingestion.fragment_target_mb == 64
    assert request.config.retention.successful_fragment_runs == 0
    assert isinstance(request.config.exports, FileSystemDestination)
    assert request.config.exports.base_uri == str(tmp_path / "exports")


def test_returned_asset_keeps_its_database_after_caller_config_changes(tmp_path):
    config = AssquackConfig(
        home=tmp_path,
        database_path=tmp_path / "alpha.duckdb",
        attachment_name="alpha",
    )

    @asset("main.orders")
    def orders(customer):
        return [{"customer": customer}]

    alpha = asyncio.run(orders("ALPHA", assquack_config=config))
    config.database_path = tmp_path / "beta.duckdb"
    config.attachment_name = "beta"
    beta = asyncio.run(orders("BETA", assquack_config=config))

    assert asyncio.run(alpha.asset.query("SELECT customer")).fetchall() == [("ALPHA",)]
    assert asyncio.run(beta.asset.query("SELECT customer")).fetchall() == [("BETA",)]
    assert alpha.asset.manifest.database_path == tmp_path / "alpha.duckdb"
    assert beta.asset.manifest.database_path == tmp_path / "beta.duckdb"
    assert alpha.asset.exists()

    exported = tmp_path / "alpha.parquet"
    assert alpha.asset.export(str(exported)) == str(exported)
    assert duckdb.read_parquet(str(exported)).project("customer").fetchall() == [
        ("ALPHA",)
    ]
    assert duckdb.sql("SELECT run_id FROM alpha.assquack_meta.exports").fetchall() == [
        (alpha.run_id,)
    ]
    assert duckdb.sql("SELECT count(*) FROM beta.assquack_meta.exports").fetchone() == (
        0,
    )
