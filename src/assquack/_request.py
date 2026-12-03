from __future__ import annotations

import hashlib
import inspect
import json
import warnings
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from assquack._config import AssquackConfig
from assquack._errors import MissingAssetSchemaWarning
from assquack._options import AssetMode, ExportSpec, validate_options, validate_table
from assquack._storage.sql import sanitize_identifier
from assquack._storage.tables import TableReference
from assquack._templates import AssetTemplateFormatter


@dataclass(frozen=True, slots=True)
class AssquackRequest:
    """Fully resolved invocation inputs; argument values retain Python references."""

    fn: Callable[..., Any]
    arguments: tuple[Any, ...]
    keyword_arguments: Mapping[str, Any]
    config: AssquackConfig
    request_id: str
    definition_name: str
    definition_signature: str
    table: TableReference
    export: str | Mapping[str, str] | None
    mode: AssetMode
    use_cache: bool
    cache_expiration: timedelta | None

    def __post_init__(self) -> None:
        validate_options(self.table.table_name, self.mode, self.cache_expiration)


def resolve_request(
    *,
    fn: Callable[..., Any],
    arguments: tuple[Any, ...],
    keyword_arguments: Mapping[str, Any],
    table_template: str,
    name_template: str | None,
    export_template: str | ExportSpec | None,
    mode: AssetMode,
    config: AssquackConfig,
    use_cache: bool,
    cache_expiration: timedelta | None,
) -> AssquackRequest:
    """Resolve names, exports and identity before producer execution."""
    validate_options(table_template, mode, cache_expiration)
    signature = inspect.signature(fn)
    bound = signature.bind(*arguments, **keyword_arguments)
    formatter = AssetTemplateFormatter(bound.args, bound)
    name = formatter.format(name_template or table_template)
    table_name = formatter.format(table_template)
    export = export_template
    if isinstance(export, str):
        export = formatter.format(export)
    elif export is not None:
        export = {"uri": formatter.format(export["uri"]), "format": export["format"]}
    identity = json.dumps(
        {
            "function": f"{fn.__module__}.{fn.__qualname__}",
            "name": name,
            "arguments": bound.arguments,
        },
        default=repr,
        sort_keys=True,
        separators=(",", ":"),
    )
    return AssquackRequest(
        fn,
        arguments,
        keyword_arguments,
        config,
        hashlib.sha256(identity.encode()).hexdigest(),
        name,
        str(signature),
        resolve_table(table_name, name),
        export,
        mode,
        use_cache,
        cache_expiration,
    )


def resolve_table(table_name: str, definition_name: str) -> TableReference:
    validate_table(table_name)
    if "." in table_name:
        schema, table = table_name.split(".", maxsplit=1)
    else:
        warnings.warn(
            f"Asset {definition_name!r} does not define a DuckDB schema; using 'main'. "
            "Set table='schema.table' to define one explicitly.",
            MissingAssetSchemaWarning,
            stacklevel=3,
        )
        schema, table = "main", table_name
    return TableReference(sanitize_identifier(schema), sanitize_identifier(table))
