"""Tests for the MigrateOperation (apply outstanding storage migrations)."""

from datetime import datetime, timezone

import pyarrow as pa
from deltalake import write_deltalake
from ftmq.util import make_entity
from rigour.time import utc_now

from ftm_lakehouse.core.conventions import path, tag
from ftm_lakehouse.logic.parquet import TABLE_CONFIGURATION
from ftm_lakehouse.model.statement import SHARDED_SCHEMA
from ftm_lakehouse.operation.maintenance import MigrateJob, MigrateOperation
from ftm_lakehouse.operation.migrations import MIGRATIONS, migrate_legacy_diff_names
from ftm_lakehouse.repository import EntityRepository
from ftm_lakehouse.repository.artifacts import ArtifactsRepository
from ftm_lakehouse.repository.base import DatasetRef
from ftm_lakehouse.storage.parquet import PARTITIONS

DATASET = "migrate_test"

PRE_ROLE_SCHEMA = pa.schema([f for f in SHARDED_SCHEMA if f.name != "role"])


def _write_pre_role_store(tmp_path) -> None:
    """Write a statement store the way it looked before ``role`` existed."""
    now = utc_now()
    row = {f.name: None for f in PRE_ROLE_SCHEMA}
    row.update(
        shard="0",
        id="stmt-1",
        entity_id="entity-1",
        dataset=DATASET,
        bucket="thing",
        origin="test",
        schema="Person",
        prop="name",
        prop_type="name",
        value="Jane",
        external=False,
        first_seen=now,
        last_seen=now,
        fragment="",
    )
    write_deltalake(
        str(tmp_path / path.STATEMENTS),
        pa.Table.from_pylist([row], schema=PRE_ROLE_SCHEMA),
        partition_by=PARTITIONS,
        mode="overwrite",
    )


def _columns(repo: EntityRepository) -> set[str]:
    return {f.name for f in repo.statements.deltatable.schema().to_arrow()}


def test_operation_migrate(tmp_path):
    """The role migration evolves a pre-role store in place: no file is
    rewritten, the old rows read back role-less, and writes work again. The
    table-properties migration bounds the log of a store created without them."""
    _write_pre_role_store(tmp_path)
    repo = EntityRepository(dataset=DATASET, uri=tmp_path)
    assert "role" not in _columns(repo)
    files_before = set(repo.statements.deltatable.file_uris())

    op = MigrateOperation(job=MigrateJob.make(dataset=DATASET), uri=tmp_path)
    assert op.get_target() == tag.OP_MIGRATE
    assert not op.is_fresh()
    result = op.run()
    assert result.done == len(MIGRATIONS) == 3
    assert result.pending == 0
    assert (tmp_path / f"tags/lakehouse/{tag.OP_MIGRATE}").exists()
    for migration in (
        "migrate_parquet_add_role",
        "migrate_parquet_table_properties",
        "migrate_legacy_diff_names",
    ):
        assert (tmp_path / f"tags/lakehouse/{tag.migration(migration)}").exists()
    config = repo.statements.deltatable.metadata().configuration
    assert {k: config.get(k) for k in TABLE_CONFIGURATION} == TABLE_CONFIGURATION

    # metadata-only: the column is there, the parquet files are untouched
    assert "role" in _columns(repo)
    assert set(repo.statements.deltatable.file_uris()) == files_before

    # the pre-role row reads back as role-less ...
    statements = list(repo.query_statements())
    assert len(statements) == 1
    assert statements[0].entity_id == "entity-1"
    assert statements[0].role is None

    # ... and the store takes writes again, role and all
    with repo.writer(origin="test", role="user:42") as writer:
        writer.add_entity(
            make_entity(
                {
                    "id": "entity-2",
                    "schema": "Person",
                    "properties": {"name": ["John"]},
                }
            )
        )
    repo.flush()
    repo.merge()
    roles = {s.entity_id: s.role for s in repo.query_statements() if s.prop == "name"}
    assert roles == {"entity-1": None, "entity-2": "user:42"}


def test_operation_migrate_is_fresh(tmp_path):
    """An applied migration is not re-run – unless forced, which is a no-op."""
    _write_pre_role_store(tmp_path)
    MigrateOperation(job=MigrateJob.make(dataset=DATASET), uri=tmp_path).run()

    op = MigrateOperation(job=MigrateJob.make(dataset=DATASET), uri=tmp_path)
    assert op.outstanding == ()
    assert op.is_fresh()
    assert op.run().done == 0

    forced = MigrateOperation(job=MigrateJob.make(dataset=DATASET), uri=tmp_path)
    assert forced.run(force=True).done == len(MIGRATIONS)
    repo = EntityRepository(dataset=DATASET, uri=tmp_path)
    assert "role" in _columns(repo)
    assert len(list(repo.query_statements())) == 1


def test_operation_migrate_current_store(tmp_path):
    """On a store written by the current code every migration is a no-op that
    still gets stamped, so it never runs again."""
    repo = EntityRepository(dataset=DATASET, uri=tmp_path)
    with repo.writer(origin="test") as writer:
        writer.add_entity(
            make_entity(
                {"id": "entity-1", "schema": "Person", "properties": {"name": ["Jane"]}}
            )
        )
    repo.flush()

    op = MigrateOperation(job=MigrateJob.make(dataset=DATASET), uri=tmp_path)
    assert op.run().done == len(MIGRATIONS)
    assert MigrateOperation(
        job=MigrateJob.make(dataset=DATASET), uri=tmp_path
    ).is_fresh()
    assert len(list(repo.query_statements())) == 2  # id + name


def test_migrate_legacy_diff_names(tmp_path):
    """Diff files of the ``v{version}_{ts}`` layout are renamed to ``{ts}`` and
    listed again; current and in-flight files stay as they are."""
    artifacts = ArtifactsRepository(DATASET, tmp_path)
    entities, documents = artifacts.entities, artifacts.documents
    ts = datetime(2026, 2, 4, 12, 29, 30, 493432, tzinfo=timezone.utc)
    current = datetime(2026, 3, 1, tzinfo=timezone.utc)
    legacy = {
        entities: "v1_20260204T122930493432Z.delta.json",
        documents: "v3_20260204T122930493432Z.diff.csv",
    }
    for artifact, name in legacy.items():
        series = tmp_path / str(artifact.series)
        series.mkdir(parents=True)
        (series / name).write_text(name)
        (tmp_path / str(artifact.series(current))).touch()
        (tmp_path / f"{artifact.series(current)}.tmp").touch()

    migrate_legacy_diff_names(DatasetRef(DATASET, str(tmp_path)))

    for artifact, name in legacy.items():
        assert not (tmp_path / str(artifact.series) / name).exists()
        assert (tmp_path / str(artifact.series(ts))).read_text() == name
        assert (tmp_path / f"{artifact.series(current)}.tmp").exists()
        assert artifact.list_diffs() == [
            (ts, artifact.series(ts)),
            (current, artifact.series(current)),
        ]

    # idempotent
    migrate_legacy_diff_names(DatasetRef(DATASET, str(tmp_path)))
    assert entities.list_diffs() == [
        (ts, entities.series(ts)),
        (current, entities.series(current)),
    ]


def test_merge_partition_predating_a_column(tmp_path):
    """A partition whose files all predate a column merges with that column
    NULL, as the store reads it."""
    _write_pre_role_store(tmp_path)
    repo = EntityRepository(dataset=DATASET, uri=tmp_path)
    repo.statements.evolve_schema()
    repo.statements.merge(force=True)
    statements = list(repo.query_statements())
    assert [(s.entity_id, s.role) for s in statements] == [("entity-1", None)]
