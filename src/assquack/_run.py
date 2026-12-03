from __future__ import annotations

import hashlib
import logging
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from time import perf_counter
from typing import TYPE_CHECKING, Literal

from assquack._artifact import AssquackArtifact
from assquack._config import AssquackConfig
from assquack._manifest import AssquackManifest
from assquack._request import AssquackRequest
from assquack._store import AssquackStore

if TYPE_CHECKING:
    from assquack._exports.destinations import ExportDestination
    from assquack._exports.models import ExportTarget

StageName = Literal["resolve", "materialize", "stage", "publish", "export"]
StageStatus = Literal["unstarted", "running", "success", "failed", "skipped"]
_LOGGER = logging.getLogger(__name__)
# Access while holding the shared database lock, including recovery.
ACTIVE_RUNS: set[tuple[str, str]] = set()


@dataclass
class AssquackRun:
    """Track one call from resolution through publication and exports.

    The request holds the call's inputs. This object holds changing execution
    state, including export progress and the reason a stage failed.
    """

    request: AssquackRequest
    runtime: datetime = field(default_factory=lambda: datetime.now(UTC))
    started: float = field(default_factory=perf_counter)
    run_id: str | None = None
    store: AssquackStore | None = None
    catalog: str | None = None
    persisted: bool = False
    cached: AssquackManifest | None = None
    artifact: AssquackArtifact = field(default_factory=AssquackArtifact)
    published_row_count: int | None = None
    export_targets: tuple[tuple[ExportDestination, ExportTarget], ...] = ()
    export_status: StageStatus = "unstarted"
    outcome: Literal["running", "success", "failed"] = "running"
    failed_stage: StageName | None = None
    error_type: str | None = None
    error_message: str | None = None

    @property
    def config(self) -> AssquackConfig:
        return self.request.config

    @property
    def storage(self) -> AssquackStore:
        assert self.store is not None
        return self.store

    @property
    def incoming_row_count(self) -> int | None:
        return self.artifact.incoming_row_count

    @property
    def id(self) -> str:
        assert self.run_id is not None
        return self.run_id

    @property
    def duration_ms(self) -> int:
        return int((perf_counter() - self.started) * 1000)

    def identify(self) -> None:
        self.run_id = hashlib.md5(
            f"{self.request.request_id}:{self.runtime.isoformat()}".encode()
        ).hexdigest()

    def save_state(self) -> None:
        """Save progress only after this call has created its own metadata row."""
        if self.persisted:
            with self.storage.connection():
                self.storage.save_run_state(self)

    def log(self, message: str, *args: object) -> None:
        """Keep invocation identifiers visible with ordinary application formatters."""
        _LOGGER.info(
            message + " [request=%s table=%s run=%s]",
            *args,
            self.request.request_id,
            self.request.table.sql,
            self.run_id or "unresolved",
        )

    @contextmanager
    def stage(self, name: StageName) -> Generator[None, None, None]:
        started = perf_counter()
        self.log("Stage %s started", name)
        try:
            yield
        except BaseException as error:
            self.fail(name, error)
            raise
        self.log(
            "Stage %s completed in %d ms", name, int((perf_counter() - started) * 1000)
        )

    def fail(self, stage: StageName | None, error: BaseException) -> None:
        """Record the failed stage without replacing the original exception."""
        if stage == "export":
            self.export_status = "failed"
        self.outcome = "failed"
        self.failed_stage = stage
        self.error_type = type(error).__name__
        self.error_message = str(error)[:4000]
        error.add_note(
            f"Assquack {stage or 'final state save'} failed "
            f"for run {self.run_id or '(not yet identified)'}"
        )
        _LOGGER.error(
            "%s failed after %d ms [request=%s table=%s run=%s error_type=%s]",
            stage or "Final state save",
            self.duration_ms,
            self.request.request_id,
            self.request.table.sql,
            self.run_id or "unresolved",
            self.error_type,
            exc_info=True,
        )
        try:
            if self.persisted:
                with self.storage.connection():
                    self.storage.mark_run_failed(self.id, str(error), self.duration_ms)
                    self.storage.save_run_state(self)
        except Exception:
            _LOGGER.warning(
                "Could not record failure for run %s", self.run_id, exc_info=True
            )
