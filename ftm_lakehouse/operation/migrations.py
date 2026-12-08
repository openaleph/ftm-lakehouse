"""Dataset migrations – one function per storage-layout change, applied once.

`MIGRATIONS` lists them oldest first; `MigrateOperation` runs the ones a
dataset has not seen and tags each by function name – the migration id.
Forward-only and idempotent.
"""

import re
from pathlib import Path
from typing import Callable

from anystore.logging import get_logger

from ftm_lakehouse.repository.artifacts import _move
from ftm_lakehouse.repository.base import DatasetRef
from ftm_lakehouse.repository.factories import get_artifacts, get_entities

log = get_logger(__name__)

Migration = Callable[[DatasetRef], None]
"""A migration: a function of the dataset address, run for its effect."""


def migrate_parquet_add_role(ref: DatasetRef) -> None:
    """Add the ``role`` column to a statement store that predates it –
    metadata-only (`evolve_schema`); old rows read ``role IS NULL`` ("no
    role"), so no re-merge is owed."""
    get_entities(*ref).statements.evolve_schema()


def migrate_parquet_table_properties(ref: DatasetRef) -> None:
    """Bound the Delta log of a statement store created without retention
    properties (`configure_table`): checkpoint, then drop the expired log."""
    get_entities(*ref).statements.configure_table()


LEGACY_DIFF_PREFIX = re.compile(r"^v\d+_(?=\d{8}T\d{12}Z\.)")
"""``v{version}_`` in front of a diff file's timestamp – the layout from
2026-01-31 to 2026-02-21."""


def migrate_legacy_diff_names(ref: DatasetRef) -> None:
    """Rename diff files of the ``v{version}_{ts}.*`` layout to ``{ts}.*`` –
    `list_diffs` reads every name in a series as a timestamp. Only the
    unscoped entities and documents series predate the rename. An existing
    target is left alone."""
    artifacts = get_artifacts(*ref)
    store = artifacts._store
    for series in (artifacts.entities.series, artifacts.documents.series):
        for key in list(store.iterate_keys(prefix=str(series))):
            name = Path(key).name
            prefix = LEGACY_DIFF_PREFIX.match(name)
            if prefix is None:
                continue
            target = str(series / name[prefix.end() :])
            if store.exists(target):
                log.warning("Diff file exists, not renaming", key=key, target=target)
                continue
            _move(store, key, target)
            log.info("Renamed legacy diff file", key=key, target=target)


MIGRATIONS: tuple[Migration, ...] = (
    migrate_parquet_add_role,
    migrate_parquet_table_properties,
    migrate_legacy_diff_names,
)
"""Every migration, oldest first – the order they are applied in."""
