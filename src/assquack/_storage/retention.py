from __future__ import annotations

import logging
import re
import stat
from pathlib import Path

from assquack._config import RetentionPolicy
from assquack._storage.fragment_writer import fragment_run_directory
from assquack._storage.tables import TableReference
from assquack._store import AssquackStore

_LOGGER = logging.getLogger(__name__)
_RUN_ID = re.compile(r"(?:[0-9a-f]{32}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})")
_FRAGMENT_FILE = re.compile(
    r"(?:_COMPLETE|fragment=\d{6,}\.(?:ndjson|partial)|"
    r"copy_\d{6,}_\d+\.partial)"
)


def prune_fragments(
    metadata: AssquackStore, table: TableReference, config: RetentionPolicy
) -> None:
    """Prune under the shared connection lock without changing a run's outcome."""

    try:
        obsolete = metadata.find_obsolete_fragment_runs(
            table,
            config.successful_fragment_runs,
            config.failed_fragment_runs,
        )
    except Exception:
        _LOGGER.warning(
            "Could not select obsolete fragments for %s", table.sql, exc_info=True
        )
        return

    for run in obsolete:
        try:
            _remove_run_directory(run.root, run.asset_name, run.request_id, run.run_id)
            metadata.mark_fragments_pruned(run.run_id)
        except Exception:
            _LOGGER.warning(
                "Could not prune fragments for run %s", run.run_id, exc_info=True
            )


def prune_staging(
    metadata: AssquackStore, table: TableReference, config: RetentionPolicy
) -> None:
    try:
        metadata.prune_staging(
            table, config.successful_staging_runs, config.failed_staging_runs
        )
    except Exception:
        _LOGGER.warning("Could not prune staging for %s", table.sql, exc_info=True)


def _reject_redirected_path(path: Path) -> None:
    # lstat checks the original spelling: resolve() alone would conceal links.
    for part in (*reversed(path.parents), path):
        info = part.lstat()
        if stat.S_ISLNK(info.st_mode) or (
            getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        ):
            raise ValueError(f"Refusing redirected fragment path: {part}")


def _remove_run_directory(
    root: Path, asset_name: str, request_id: str, run_id: str
) -> None:
    if re.fullmatch(r"[0-9a-f]{64}", request_id) is None:
        raise ValueError(f"Unsafe fragment asset identifier: {request_id!r}")
    if _RUN_ID.fullmatch(run_id) is None:
        raise ValueError(f"Unsafe fragment run identifier: {run_id!r}")
    if ".." in root.parts:
        raise ValueError(f"Unsafe fragment root: {root}")

    root = root.absolute()
    directory = fragment_run_directory(root, asset_name, request_id, run_id)
    try:
        _reject_redirected_path(directory)
    except FileNotFoundError:
        return
    if directory.resolve().parents[2] != root.resolve():
        raise ValueError(f"Fragment directory escapes configured root: {directory}")

    # Capture produces only flat files. Unknown content is retained for inspection;
    # never recurse into directories supplied by another process or application.
    files = list(directory.iterdir())
    for path in files:
        _reject_redirected_path(path)
        if not stat.S_ISREG(path.lstat().st_mode) or not _FRAGMENT_FILE.fullmatch(
            path.name
        ):
            raise ValueError(f"Unexpected content in fragment directory: {path}")
    for path in files:
        _reject_redirected_path(path)
        path.unlink()
    _reject_redirected_path(directory)
    directory.rmdir()
