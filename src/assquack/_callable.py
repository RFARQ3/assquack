from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from assquack._asset import AssquackAsset
from assquack._config import AssquackConfig
from assquack._pipeline import run_pipeline

if TYPE_CHECKING:
    from assquack._definition import AssquackDefinition


@dataclass(frozen=True, slots=True)
class AssquackCallable:
    """Execute a definition using the shared, numbered materialization pipeline."""

    definition: AssquackDefinition[..., Any]

    async def __call__(
        self, *args: Any, assquack_config: AssquackConfig | None = None, **kwargs: Any
    ) -> AssquackAsset:
        request = self.definition.request(args, kwargs, config=assquack_config)
        return await run_pipeline(request)
