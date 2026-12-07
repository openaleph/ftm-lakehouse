# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Rules

1. Don’t assume. Don’t hide confusion. Surface tradeoffs.
2. Minimum code that solves the problem. Nothing speculative.
3. Touch only what you must. Clean up only your own mess.
4. Define success criteria. Loop until verified.

## Project Overview

`ftm-lakehouse` is a Python library providing data standard, archive storage, and retrieval for leaked data and document collections. It uses the FollowTheMoney data model for structured entity data and provides multi-tenant storage with support for local filesystems and S3-compatible object storage.

## Development Environment

**Important**: Always use the virtualenv at `.venv` when running commands. Either activate it or use `.venv/bin/` prefix:

```bash
# Option 1: Activate the virtual environment
source .venv/bin/activate

# Option 2: Use .venv/bin/ prefix directly (preferred for Claude)
.venv/bin/pytest -v
.venv/bin/python -m ftm_lakehouse

# Option 3: Use poetry run (if poetry is available)
poetry run <command>
```

## Common Commands

```bash
# Install dependencies (requires poetry)
poetry install --with dev --all-extras

# Full test suite: spins up the docker compose stack, runs two pytest passes
# (local+api variants, then docker variants against nginx), tears the stack down
make test

# Plain pytest – docker-variant fixtures auto-skip when the stack isn't running
poetry run pytest -v --capture=sys

# Run a single test file
poetry run pytest tests/test_unit_util.py -v

# Run a specific test
poetry run pytest tests/test_unit_util.py::test_function_name -v

# Docker compose stack (postgres + lakehouse + nginx on :8000)
make start
make stop

# Type checking
make typecheck

# Linting
make lint

# Pre-commit hooks (must be installed first)
poetry run pre-commit install
poetry run pre-commit run -a

# Run local API server (granian, port 5000, autoreload)
make api

# Build documentation (zensical, not plain mkdocs)
.venv/bin/zensical build

# Serve documentation locally
.venv/bin/zensical serve
```

## Documentation conventions

### Docstrings

Keep docstrings and docs short, only the essentials; the audience is developers. No reasoning essays. Inline comments only where the code would surprise otherwise. Docstrings carry `Args` / `Returns` only for public API documented in `docs/` (rendered via mkdocstrings, see `docs/reference/`); keep their `Example(s):` sections.

Use Google-style docstrings with the canonical section order so mkdocstrings / zensical renders them consistently:

```python
def merge(self, grace_period_days: int | None = None) -> int:
    """One-line summary, imperative voice.

    Longer description, multi-line if needed. Cross-link other things with
    mkdocs-autorefs: [`LakehouseStatement`][ftm_lakehouse.model.statement.LakehouseStatement],
    [`flush`][ParquetStore.flush].

    Args:
        grace_period_days: Override ``settings.grace_period_days``. Pass ``0``
            to drop tombstones immediately.

    Returns:
        Number of statements merged.

    Yields:
        (only for generators) ``LakehouseStatement``.

    Raises:
        RuntimeError: when the dataset write fence cannot be acquired.
    """
```

- Use ``Args``, ``Returns`` / ``Yields`` (only one, matching the function), ``Raises`` – in that order. ``Example:`` / ``Examples:`` / ``Attributes:`` are the other recognized sections; anything else (``Usage:``) is not a section and renders as loose text.
- Indent the body of each section by 4 spaces under the section header.
- Backtick code/identifiers in prose (``` ``foo`` ```). Sphinx roles (``:class:`` / ``:meth:`` / ``:data:``) are **not** interpreted – they render literally – so cross-link with mkdocs-autorefs instead: ``[`display`][identifier]``.
- ``scoped_crossrefs`` is on, so ``identifier`` may be the short form when its first component is resolvable in the module's own scope (``[`merge`][ParquetStore.merge]`` inside ``storage/parquet.py``); otherwise use the full dotted path (``[`append`][ftm_lakehouse.storage.parquet.ParquetStore.append]``).
- Only identifiers mkdocstrings actually renders can be linked – check ``site/objects.inv``. Private members, undocumented classes (``EntityBuffer``, ``BaseJournalWriter``, ``RowBuffer``) and external types (``ftmq.store.lake.LakeStatement``) get plain backticks; an unresolved link warns at build time and renders as raw markdown.
- ``.venv/bin/zensical build`` must end with "No issues found" (delete ``.cache`` first – it caches the collected docstrings).

### Dashes

Use the **en-dash** ``–`` (U+2013) for parenthetical asides and ranges. Do **not** use the em-dash ``—`` (U+2014). Plain ASCII hyphen-minus ``-`` is fine for compound words and CLI flag examples.

Apply the same rule to user-facing docstrings, markdown docs, and CLI help text.

### Markdown line wrapping

Do **not** hard-wrap prose in markdown files (`.md`). Each paragraph stays on a single logical line so diffs stay clean and editors / renderers handle wrapping. This applies to docs under `docs/`, top-level READMEs, and CLAUDE.md itself. Code blocks, tables, and list markers are unaffected.

## Architecture

The codebase follows a strict layered architecture with clear separation of concerns:

```
ftm_lakehouse/
├── lake.py              # Public convenience functions (get_lakehouse, get_entities, etc.)
├── catalog.py           # Dataset config lifecycle fns + slim Catalog
│
├── model/               # Layer 1: Pure data structures (Pydantic models)
├── storage/             # Layer 2: Single-purpose storage interfaces
├── repository/          # Layer 3: Domain-specific storage combinations
├── operation/           # Layer 4: Multi-step workflow operations
│
├── helpers/             # Domain-specific utilities
├── logic/               # Business logic
├── api/                 # FastAPI REST API
│
├── cli/                 # Typer CLI commands – sub-typer groups
│   ├── __init__.py      # Main app, callback, ls/datasets/configure, contexts,
│   │                    #   `sub_typer` group factory + shared `OPT_*` option
│   │                    #   constants + `write_config` helper shared with `make -c`
│   ├── io.py            # Shared bulk-import loops (`_bulk_import`,
│   │                    #   `_bulk_import_rows`) + `stream_export`
│   ├── maintenance.py   # `maintenance` group (optimize, shard, unlock)
│   │                    #   + top-level `make` / `export` shortcuts
│   ├── crawl.py         # top-level `crawl` command
│   ├── entities.py      # `entities` group (iterate, stream, import)
│   ├── statements.py    # `statements` group (iterate, stream, import, sql)
│   ├── archive.py       # `archive` group (get, ls, download)
│   └── zfs.py           # `zfs` group (init)
│
└── core/                # Cross-cutting concerns
    ├── settings.py      # Configuration (LAKEHOUSE_* env vars)
    ├── config.py        # Config loading utilities
    ├── api.py           # Outgoing lakehouse-api client + `no_api` guard
    ├── arrow.py         # Arrow IPC framing for the api wire
    ├── conventions/     # Path and tag conventions
    └── zfs.py           # ZFS tuning + zfs-agent package caller
```

### Layer Dependencies

Layers can only depend on layers below them:

- **Public API** (lake.py, catalog.py) → Repository, Operation, Core
- **Operation** → Repository, Core
- **Repository** → Storage, Core
- **Storage** → Model, Core

Below the layers sit two utility tiers with a strict rule:

- **`util.py`** – dependency-light primitives (name/path validation, checksums, templating) at the very bottom; importable from anywhere including `core/` and `model/`, and must not import FtM or any domain module.
- **`helpers/`** – FtM-domain building blocks (statement wire format, file/folder entity construction, model serialization); may import `util.py`, `core/` and external FtM libraries, never `model/` or higher layers.

### Key Components

- **Repositories are the dataset handle** – resolved through the LRU-cached factories (`repository/factories.py`), the single instantiation path shared by library callers, CLI, operations and the API server. Api mode is a construction-time pick, not per-call branching: for http uris the entities factory returns `ApiEntityRepository` (subclass overriding the api-capable methods under their public names), mirroring how `get_journal` picks `ApiJournalStore`. Direct `EntityRepository(name, http_uri)` construction raises – go through the factory:
  - `get_archive("name")`: Blobs by checksum, extracted text, raw data (ArchiveRepository)
  - `get_entities("name")`: Entity/statement operations (EntityRepository)
  - `get_documents("name")`: Document metadata (DocumentRepository)
  - Job runs are per job class – `repository.factories.get_jobs(name, JobClass)`
  - `repository.base.dataset_uri(name, uri)` canonicalizes AND validates the name – no caller-supplied name reaches path construction unchecked.
- **Config lifecycle** (`catalog.py` module fns): `ensure_dataset` (get-or-create), `update_dataset` (merge-write + versioned snapshot; calls `factories.clear_caches()` so newly fetched repos see fresh config – held instances keep their snapshot), `get_dataset_model` (fresh read), `get_dataset_index`, `dataset_exists`. Repositories snapshot `_model` (shards, compression) at construction; layout-affecting config must be set at creation – `shards` is the one exception, changeable after the fact by `ShardOperation`, which rewrites the store *before* writing the new count.
- **Catalog** (slim): `list_datasets()` + `dataset_uri(name)`; the API server keeps one as `app.state.lake`. There is no Dataset class – the former `Dataset`/`get_dataset` surface was removed pre-release.
- **API app** (`api/main.py`): lakehouse routes live under `/{dataset}/_api/...`; blob storage is served by mounting the whole putfs Starlette app at `/` when the lake URI is a local path (its catch-all `/{key:path}` sits behind the `_api` routes); any other backend raises `RuntimeError`. `ValueError` → 400, `DoesNotExist` → 404 via exception handlers.

### Data Flow

1. **Writing (journal-backed)**: Entities → `EntityBuffer` → SQL Journal (`JOURNAL_SCHEMA` – the parquet columns minus `shard`) → (via `flush`, as Arrow tables) → Parquet Store, which derives `shard` on append
2. **Writing (direct bulk)**: Entities → `EntityBuffer` (in-memory, keyed by `(id, origin, fragment, role)`) → `buffer.flush_table()` (one packed table per `bulk_size`) → `repo.write_stream` → Parquet Store. With `--unsafe` on the CLI import commands: payload dicts → `logic/entities/explode.py` (packed row dicts, no FtM object construction; parity-tested against the safe path incl. statement ids and namespace stripping) → `RowBuffer` (flushes a `JOURNAL_SCHEMA` table) → `repo.write_stream` → Parquet Store. `ParquetStore.write_stream` routes each table per `(shard, bucket, origin)` (`_by_partition`, a `take` copy per partition so a held part never pins its batch), holds the parts until one fills a file (`MERGE_CHUNK_BYTES`) or the held bytes exceed `LAKEHOUSE_WRITE_BUFFER`, then writes the largest partitions down to half the budget – one `write_deltalake` per bucket of up to `WRITE_FLUSH_PARTITIONS` partitions, a `part-*` file each, one commit per call – and checkpoints at the end. Commits are the cost (each lists the whole Delta log), files are not. `write_batches` (`append` per table, each durable before the next is pulled) stays the journal drain's write
3. **Querying**: every read runs over the files of one `(shard, bucket)` pair, taken from the Delta snapshot each process keeps (`_current_snapshot`, advanced with `update_incremental`, shared with appends under `_snapshot_lock`) – never `delta_scan`. `_scoped_sources` yields the pair's partitions as `(relation, clean)` each (`partition_source_sql`; *clean* = all active files named `merged-*`, `MERGED_PREFIX`, i.e. written by `merge`); `_cursor_over` registers temp `statement_raw` / `statement` views on a cursor (`register_partition`), `statement` being a `UNION ALL` of one query per partition – a plain `deleted_at IS NULL` scan (`live_rows_sql`) of a clean one, the dedupe query (`dedupe_rows_sql` = `_dedupe_sql`) of any other, sound because every dedupe key holds the partition columns – so reads are correct on any store, and a merged partition stays cheap beside a dirty neighbour. An id-pruned read puts every pair it can touch into one query. A sorted or sliced read does the same over every pair its prune leaves in; the raw-SQL CLI runs on `ParquetStore.cursor`, the whole table (`delta_scan`) registered the same way as `statement` (every physical row) and `statement_merged` (the live rows – a plain scan once the store is merged). The dedupe query routes rows into two isolated branches on `fragment`: non-fragment rows (`fragment = ''`) dedupe per `(statement id, role)`, fragment rows supersede per `(origin, entity_id, prop, fragment, role)` group (latest emission wins, ties survive together – see `docs/usage/entities.md#fragment-supersession`); `entity_id` sits in both window keys so an id lookup pushes below the windows. `role` sits in every window key including the `first_seen` fold, so a role's first assertion of content another role already wrote keeps its own date and stays diffable. Filters reach SQL by compiling an ftmq `Query` (node DSL – `M` meta / `P` property / `G` group / `C` context, not flat kwargs) through a lakehouse `SqlSource` (`make_source` in `storage/parquet.py`, over the live view) – keyed on `entity_id` (no physical `canonical_id`) with two partition prunes folded into every clause: schema→`bucket` and `entity_id`→`shard` (`make_prune_by_shard`); reads skip the `(shard, bucket)` pairs a prune excludes (`_prune_values`, ftmq's flat-AND soundness rule). `origin` and `role` are ordinary `Query` nodes like any other filter (`C(role="user:42")` – any `SHARDED_SCHEMA` column is `C`-filterable, checked at compile time). The HTTP query endpoints carry the whole query as a JSON dict (`Query.to_dict` / `from_dict`), with `flush_first` as the only sibling body field.
4. **Maintenance (async)**: nothing downstream needs a merged store – reads reconcile – so `merge` is an optimisation (a clean partition reads as a plain scan) and the disk reclaim (tombstones past grace and the rows they shadow go). `DatasetJobOperation.prepare()` runs before the freshness window opens (`Tags.touch` stamps the target with its *entry* time, so preparing inside the window would backdate the result); `MakeOperation.prepare` and `ExportOperation.prepare` flush the journal there – a `LIMIT 1` probe when it is empty – and both depend on `statements/last_updated`, the one content clock (appends and `delete_origin` move it, a merge does not), so a scheduled `make` converges and stays fresh across an optimize. `MakeOperation` never merges; the `make` CLI runs `optimize` first by default. `OptimizeOperation` (target `operations/optimize/last_run`) overrides `is_fresh()` with `ParquetStore.needs_merge` – any partition holding a file merge did not write – and runs the two storage primitives in order: `merge` (per-partition dedup + tombstone reap with grace, `merged-*` files per partition – one per `MERGE_CHUNK_BYTES` chunk, named to sort in `entity_id` order – `dataChange=false` commits in batches of `MERGE_COMMIT_BATCH`, a checkpoint at the end) and `vacuum` (drop the replaced files); `ParquetStore.shard` is the third, moving rows *between* partitions. Two lock files: the exclusive `.LOCK` is taken by the in-place rewrites (re-shard, `delete_origin`, schema changes, vacuum) and appends back off while it is held (`_await_unlocked`, no marker of their own); `merge` and the export sweep take `.LOCK-MERGE` instead (`merge_lock`), which the exclusive ops take too – so ingest keeps flowing through a merge (a merge removes exactly the files it read, an append only adds, Delta commits both, the read reconciles), and an optimize cannot vacuum files a running sweep still names. Appends run concurrently, Delta's optimistic concurrency serializing their commits. Table creation is one empty commit under the exclusive lock (`ParquetStore._ensure_table`). All waits bounded by `LAKEHOUSE_LOCK_MAX_RETRIES`; stale locks need `ftm-lakehouse maintenance unlock`. Exports assume an optimized store. `MigrateOperation` (`maintenance migrate [--all]`, run by `docker-entrypoint.sh` on container startup) is separate from the optimize trio: it applies the forward-only, idempotent functions registered in `operation/migrations.py`, oldest first, stamping one `migrations/<function name>` tag per migration – the function name is the migration id, and a half-finished run resumes at the first untagged one. `ParquetStore.evolve_schema` is the primitive behind the current entry: a metadata-only Delta commit adding the `SHARDED_SCHEMA` columns an older table lacks (no file rewritten, missing columns read NULL, nothing owed a re-merge). Additive only – a *removed* column needs a full rewrite.
5. **Exporting**: one sweep over the entity stream writes every artifact that is a function of it. `ExportOperation.export` sweeps each `(shard, bucket)` pair with `sweep_pair` – `statement_csv_select()` Arrow batches teed into the `pyarrow.CSVWriter` for `statements.csv` (in read order; the csv promises no ordering) *and* through `batch.to_pylist()` into ftmq's `aggregate_statement_payloads`, each batch read one ahead on a thread (`util.prefetch`) – and hands each `EntityPayload` to every artifact the run covers. Every partition of a pair (`SweepSource.partitions`, the `(relation, clean)` list a read registers) is read on its own and the rows merged with `heapq.merge`: a clean one (whose `merged-*` files `merge` writes in `entity_id` order and `_partitions` lists sorted by name) in file order, memory bounded by the batches in flight, any other sorted through the dedupe view – every dedupe key holds `origin`, so per partition is what the pair reads. The pair is never sorted as one `UNION ALL` relation – DuckDB (1.5.6, measured) failed to spill that sort over a clean pair. The partitions' queries run on cursors of one DuckDB instance, so they share the worker's memory limit and spill for each other (separate instances each fail on their own share). Artifacts are declared one class per artifact in `repository/artifacts.py` (`Artifact` / `DiffableArtifact` / `VersionedArtifact`), each carrying its key, mime type, dependencies, codec policy and `ExportKind`; `ArtifactsRepository` binds them to a dataset. The split everything rests on is `Artifact.tag` (codec-free – the freshness tag, and what a diff series is named after) vs `Artifact.key` (carries the dataset codec – what is on disk). An `Artifact` is stateless; everything true only during a run – open writers, diff window, counters – lives on an `ArtifactRun` (`EntitiesRun` / `DocumentsRun`), and `ExportSession` drives them as one loop, so the fan-out is one polymorphic `consume(payload)` rather than per-artifact branching. `EntityPayload.to_dict()` is memoised so several runs share one dict. Documents are written per scope in `DOCUMENT_ORIGINS` – every origin, plus `exports/documents.crawl.csv`, selected by *membership* (`payload.origins`), each document described whole. A document's `path` is not knowable during the sweep – it is the chain of its ancestors' names, and those come past as entities like any other, in no order – so the documents scopes are staged and written by one `ParentsRun`, the run of `parents.csv` (`ParentsArtifact`: `id,name,path` for every folder a document can sit in), which `streamed()` yields ahead of the scopes: `consume` stages each folder name once (`folders.staged.json`, for anything `is_parent_schema` admits, whatever the scope, so an origin-scoped csv still resolves through another origin's parents) and each document once (`documents.staged.json`, the row with its `parent` ids in place of a path plus the scopes it is in and its diff op in each – `DocumentsRun` keeps only a scope's diff state and writers), and `finish` resolves one `FolderTree` (memoised: each folder walked once), writes it as `parents.csv` and writes every scope from one read of the staged documents, ahead of the scopes' own `finish` (their DELs). Staging is local json-lines (`TMPDIR`), so the second pass is over the dataset's documents rather than every statement of the `document` bucket. `DocumentRepository` is the read side (`stream`). A run writes every artifact `ArtifactsRepository.streamed()` yields – all of them bar `index.json` – and `ExportKind` is what each one is called (`Artifact.kind` → `Artifact.name`, the keys of the result dict). `statistics.json` is streamed too – `StatisticsRun` folds the counts out of the same entities (`logic/entities/stats.py`, `StatsCollector` → ftmq's `compile_stats`) and writes them in `commit`; it replaced ftmq's `stats()` – six aggregate queries over every row of the reconciling view, 1.8x slower standalone, gone with the connection-level live view – and keeps the SQL path's semantics so published numbers don't move (`tests/test_logic_stats.py` keeps that path as its oracle): an entity counts in *every* group its schema belongs to (`Message` / `Event` / `Project` / `Trip` / `CallForTenders` are both a `Thing` and an `Interval`, so the group totals are not a partition of `entity_count`, and `Page` / `Mention` / `Similar` are in neither), `start` / `end` span every date-typed prop the FtM model does not mark `hidden`, as stored ISO strings (`_date_props`, read per schema – today that excludes exactly `processedAt`, the ingestion timestamp, which would otherwise pin `end` to the last crawl – the one number the sweep moved against the SQL path), and a country counts once per entity. The one thing a stream cannot reproduce is the SQL path's per-*statement* schema grouping. The pairs run through `export_partition` – in `LAKEHOUSE_WORKERS` spawned processes, or in-process (`util.process_map`, the builtin `map` for one): a pair reuses the whole fan-out with its writers pointed at a part directory (`Artifact.part`, threaded through `writer`/`diff_writer`/`run`/`runs` – never through `key`, which is identity), prepares and closes its session but never finishes or commits it, and returns its counts, the DEL candidates it met alive and its `StatsCollector`. The parent pins one snapshot and ships relation SQL (`sweep_sources` → `SweepSource`), so no worker replays the Delta log; it keeps `load_pending` (splitting candidates by `entity_shard` – by shard, not pair, since an id names its shard but not its bucket), the folder tree (ancestors sit in other pairs, so workers stage and the parent resolves), the statistics merge (`StatsCollector.merge`), the counts sum, the lock and every tag. Each finished pair's parts are appended to their files as its result comes in and deleted, so `TMPDIR` holds the pairs in flight rather than the whole export: an `Assembly` per file (`Artifact.assembly`, `DiffableArtifact.diff_assembly`) copies the already-encoded frames into a `{key}.tmp` beside the real key and, once every pair and the parent's part are in, `commit`s it with a move – a rename on a local store, so readers never see a half-written file and a failed run (`abort`) leaves the previous artifacts whole. Only then does `ExportSession.commit` record the diff states and write `statistics.json`, so a run that failed to move its files moves no diff window. The csv header is a part of its own (`statement_csv_header`), appended before the first pair with any statement. `index.json` (metadata, registers what the others wrote, so it runs last) is the only artifact left outside the sweep; both are `VersionedArtifact`s, never compressed. Compression is anystore's: one `compression=` on `Store.open`, the funnel every IO surface reaches the backend through, so nothing here sandwiches a codec. Part writers are lazy; `Artifact.assembly` is eager – an export is a whole picture of the store, so an empty sweep must replace a stale file with an empty one rather than leave it – while `diff_assembly` is lazy, since no changes legitimately means no file. Diff ops are `ADD` (`min(first_seen) >= since` – every statement is new), `MOD` (predates the window and changed in it, including a partial delete) and `DEL`; both bounds span *all* statements, `id` rows included, so `to_dict()["first_seen"]` (a non-BASE `min`) is deliberately not reused. Deletes are invisible to a live-view sweep, so the DEL candidates are loaded before it opens and each series claims the ids it meets alive – the remainder is its DEL set. That load is *one* `deleted_candidates_select` pass over `statement_raw` for every active series (`ExportSession.load_pending`), taken at the earliest window any of them needs: `deleted_at` is no partition column, so the pass is the whole store whatever the bound, and asking per series paid for it per series – three passes before the first row of a full export. Rows are filtered on `deleted_at IS NOT NULL` and candidacy is the `HAVING max(deleted_at) >= since`, so the per-entity aggregates (`origins`, `schemata`, `content_hash`) describe the entity rather than just its newest tombstones – a document deleted in two steps would otherwise have lost the `contentHash` row that identifies it. Each series then narrows in python (`DiffableRun.claims`): its own window, and for the document scopes the origin plus `DocumentsArtifact.is_document_schema` (the one spelling the live path shares). Each series keeps its own diff files, freshness tag and state; entity diffs are not origin-scoped. The first sweep of a series writes no diff file – it records the state the next diff is taken against, the full picture at that point being the export itself
6. **Files**: Source files → Archive (content-addressed by SHA256 checksum; `store` returns the checksum). A file's name, path and type live in its Document entity – `helpers/file.make_file_entities` builds it after the Folders of its path, as `crawl --make-entities` does (memorious' `lakehouse` store and investigraph's `fetch` pass their own entity id and FtM properties, which win over the file's) – and anything else a caller keeps goes beside the blob via `put_data`

### Storage Layers

- **JournalStore**: append-only write-ahead log, one keyless/index-free table per dataset carrying `JOURNAL_SCHEMA` (built by `model.statement.journal_table`, `NOT NULL` on `REQUIRED_COLUMNS`) – the parquet columns minus `shard`, so a flush is Arrow in, Arrow out, never a repack. There is deliberately no shard key in the journal: a journalled row routinely outlives the process that wrote it (a postgres journal is shared across runs and hosts), so a stored shard could encode a count that is no longer configured – `ParquetStore.append` derives it at drain time instead. `flush_batches()` rotates the journal (rename to a `journal_{ds}-seg-{ts}` segment + `CREATE TABLE` in one DDL transaction; the rename's exclusive lock drains in-flight writers, and blocked writers re-resolve into the new table; on postgres a 5s `lock_timeout` bounds the wait, since every new insert queues behind it – a rotation stuck behind a long transaction is retried `ROTATE_RETRIES` times, then the flush leaves the live rows for the next one and drains only the segments already rotated), then hands each segment over in whole tables of `LAKEHOUSE_JOURNAL_DRAIN_ROWS` rows (`Settings.journal_drain_rows`, read once per store into `drain_rows`) and `DROP`s it only once the consumer comes back for more – so a failed downstream write keeps its rows, and an abandoned drain leaves an orphan segment the next flush picks up. Segments stream out unordered – there is no `shard` column to sort on, and the `ORDER BY shard` this replaced was an un-indexed pass over the whole segment that had to finish before the first row could be handed over. The whole window is held under `flush_lock()` (postgres session advisory lock, released by the dying connection; an in-process lock on sqlite) – without it a second flush would drain the first one's segment. `flush_batches` / `iterate_entity` are `@no_api`: a journal is drained by the store that holds it, so there is no flush route and a repository in api mode delegates its whole flush to the server (`/entities/flush`). `count` / `iterate_entity` / `clear` span live + segments. Dedup is `merge`'s job: nothing upserts, so `(origin, id, fragment, role)` provenance survives. The dialect is a construction-time pick (`sql_journal` → `PostgresJournalStore` with ADBC Arrow row IO / `SqliteJournalStore`), mirroring how `get_journal` picks `ApiJournalStore` when `Settings.api_mode` is on (global `LAKEHOUSE_URI` starts with `http`) – production API deployments must set the env var. SQL engines use `NullPool` (except in-memory SQLite) so the unbounded `get_journal` cache doesn't accumulate engine connections; the postgres *write* path bypasses the engine and borrows from an ADBC pool keyed on the journal uri and shared process-wide – nothing about an ADBC connection is dataset-scoped, while `get_journal` caches a store per dataset forever, so a pool per store sized idle connections by the dataset count instead of by `LAKEHOUSE_JOURNAL_POOL_SIZE` (`0` to pool nothing) – a cold ADBC connection costs ~60ms and the journal opens one per writer. Checkouts are ping-validated, so a connection the server dropped is retired rather than handed to a writer, and check-in rolls back, so a failed insert's aborted transaction never reaches the next one.
- **ParquetStore**: Delta Lake parquet via ftmq's `LakeStore`, partitioned by `(shard, bucket, origin)`, at `{dataset_uri}/statements` or under `LAKEHOUSE_STATEMENTS_URI` (everything table-relative – staging included – follows `self.uri`; locks and tags use the dataset-rooted `_store` / `_tags`), created with log-bounding table properties (`TABLE_CONFIGURATION`: 1h `remove` retention in checkpoints, 1 day log retention – nothing time-travels; `configure_table` / the `migrate_parquet_table_properties` migration for older stores). `merge` loads one Delta snapshot per run and never `delta_scan`s: each dirty partition's files go to `merge_partition` (in-process, or a spawned `LAKEHOUSE_WORKERS` pool – a worker gets plain data, replays no log, writes files, commits nothing and logs nothing, returning its `took` for the parent to log), which reads the partition as `entity_id`-sorted streams (`_runs`: the last merge's files in file order on a DuckDB cursor, or sorted like `part-*` files under `force` (`MergeTask.presorted`); `part-*` files read in file order and sorted in Arrow `MERGE_RUN_BYTES` at a time into temporary parquet runs under `TMPDIR`, more than `MERGE_MAX_RUNS` of them first merged in rounds of that many through the chunker; batches hold about `MERGE_BATCH_BYTES` at the average row size of a sample, never more than `MERGE_BATCH_ROWS`, and one the sample underestimated is halved until it fits (`_fit`) – DuckDB hands batches over in large Arrow buffers (`arrow_large_buffer_size`), so it never hits its 2GiB string limit), cuts them into entity-closed chunks of `MERGE_DEDUPE_BYTES` (`logic/merge.py`, `entity_chunks` – every window key holds `entity_id`, so the verbatim `build_merge_sql` over each chunk, registered as an Arrow relation, gives the rows the whole partition would, sorted within and ascending across chunks) and has delta-rs write the result (`_write_merged`): every `MERGE_CHUNK_BYTES` chunk is one `write_deltalake` – as a single record batch, since delta-rs reorders the batches of a multi-batch write within the file – into a hidden staging table under `STAGING_DIR` (Delta's vacuum never lists it), whose file moves into the partition as `merged-<uuid>-<n>` – so merged files get the bucket's `writer_for_bucket` profile and delta-rs's full `add` stats, as appends do. Memory follows the constants, not the partition, and the phases overlap: measured end to end (2026-10-18, scaled runs), a worker peaks at ~2.5x the sum of `MERGE_RUN_BYTES` + `MERGE_DEDUPE_BYTES` + `MERGE_CHUNK_BYTES` – ~5GB at the shipped values – plus a batch of every run (`MERGE_MAX_RUNS` at most); DuckDB's limit is the worker's share of `LAKEHOUSE_DUCKDB_MEMORY_LIMIT` (`worker_duckdb_config`), and the write is the largest term (delta-rs holds its whole input, ~2.3x, deltalake 1.6.6). Row-sized batches were the trap: a 10k-row batch of 30KB rows is 300MB, times the runs. `_commit_merged` commits `add`/`remove` actions, the adds with the stats delta-rs logged, in batches of `MERGE_COMMIT_BATCH` via `create_write_transaction` (decoded table-relative paths – the log encodes them), and a run that committed writes a checkpoint. An entity's rows never split, so one entity larger than a chunk makes DuckDB spill for that chunk. Reads reconcile: `_cursor_over(sources)` builds the per-cursor `statement` view as a union of one query per partition – `live_rows_sql` (plain scan) for a *clean* one – all its active files named `merged-*` (`MERGED_PREFIX`), i.e. written by `merge` – and `dedupe_rows_sql` (`_dedupe_sql`, the same windows merge uses, `entity_id` in every key so lookups push below them) for any other; `needs_merge` / `merge` select dirty partitions from the same snapshot file list, so there are no per-partition tags. Merge commits carry `dataChange=false`. `_partitions` reads the snapshot's files per partition (cached per version), and reads skip `(shard, bucket)` pairs the query's prune excludes (`_prune_values`, ftmq's flat-AND soundness rule). Methods: `append` (derives the `shard` partition key from `entity_id` via `_with_shard` – the one place that happens – then writes, deliberately unsorted; nothing reads in physical order and `merge` rewrites every partition it touched anyway), `merge` (per-partition dedup + tombstone reap), `vacuum` (delete obsolete files and staging tables a crashed merge left). `pa.Table` is the currency end to end – what `statements_to_arrow` packs, what the journal drains, what `append` takes (in `JOURNAL_SCHEMA`, one column short of what it writes).
- **TagStore**: Key-value freshness tracking.
- **VersionStore**: Timestamped snapshots for config / index files.

### Statement currency

`ftm_lakehouse.model.statement.LakehouseStatement` is the canonical statement of the write path – ftmq's `LakeStatement` plus the two columns the lakehouse adds to the schema: `deleted_at` (tombstone marker) and `role` (who asserted the statement, as against `origin`'s where), so nothing has to carry a parallel tuple. It carries no `shard` at all – a statement is content plus provenance, and the partition it lands in is `ParquetStore.append`'s call. It flows out of `EntityBuffer` through `statements_to_arrow` – the one packer shared by the journal writer (one table per insert batch) and the direct bulk path (`flush_table()`, one table per drain), layered on ftmq's columnar `statements_to_table` plus the `deleted_at` column and the two lakehouse fill rules; the journal *drain* builds none at all – it streams Arrow tables into `write_batches`, the one append loop every packed path shares. Statement semantics stay local on purpose: ftmq's lake store partitions by dataset and deletes physically, so sharding and `deleted_at` are not modelled upstream. Statement ids are content-hashed under the *target* dataset at the buffer boundary: `EntityBuffer.add_statement` re-keys every incoming statement (ignoring carried-over ids) and `add_entity` re-derives the FtM BASE checksum over the re-keyed ids – so identical content collapses on merge regardless of the payload's `datasets` context or CSV round-trips; the unsafe explode path mirrors this exactly. `LakehouseStatement` inherits `fragment` from `LakeStatement`; the empty string is the "no fragment" sentinel everywhere – storage never holds NULL fragments. `role` is the opposite convention on purpose: nullable, outside `REQUIRED_COLUMNS`, NULL is "no role" (the `deleted_at` shape) and the empty string collapses to NULL so there is one representation. It is still row identity – `dedupe_key` is `(id, origin, fragment, role)` and `merge` keys both branches on it – which is sound with NULLs because DuckDB groups them together in a window `PARTITION BY`. `role` is *not* part of the content hash: identical content keeps one statement id whoever asserts it, so two roles produce two rows sharing an id. `read_csv_statements` lives in `model/statement.py` rather than `helpers/` because it has to build a `LakehouseStatement`, which `helpers/` may not import. The `fragment` column, its writer properties, and `LakeStatement` live upstream in ftmq (`ftmq.store.lake`); the supersession semantics (two-branch dedupe view + merge) stay in the lakehouse. The journal has no key at all – `fragment` is just one of its `JOURNAL_SCHEMA` columns, as in parquet.

### Tag-based Freshness

Operations use tags to track freshness and skip unnecessary work:

- `statements/last_updated` – the store's content moved: rows landed (a flush / append) or an origin was dropped. The one clock exports, statistics and diffs depend on; a merge rewrites files, not content, and leaves it alone
- `operations/optimize/last_run` – stamped for the record by `optimize`, which decides freshness from the store's dirty partitions (`needs_merge`), not from a tag
- `archive/last_updated` – File was archived
- Export targets double as their freshness tags (`exports/statements.csv`, `entities.ftm.json`, `exports/parents.csv`, `exports/documents.csv`, `exports/documents.{origin}.csv`, `exports/statistics.json`, `delta.json`, `index.json`). `delta.json` (`DeltaArtifact`, OpenSanctions' `{"versions": {ts: url}}` over the entities diff series) is written beside `index.json` and linked as its `delta_url`, only with a public prefix and at least one diff file. The run targets `operations/export/last_run` and stamps every artifact tag once the sweep has returned – so a crash part-way stamps nothing. They are the published record of when each artifact was written, and `DownloadArchiveOperation` keys its own freshness on one of them (`exports/documents.csv`)

### Sharding

Each dataset's parquet store is partitioned by `(shard, bucket, origin)`:

- `shard` = `hash(entity_id) % shards`, hex-padded. Per-dataset configuration (`shards` in `config.yml`, hardcoded default `0`; `shards <= 1` means a single shard `"0"`); there is deliberately no env override – every reader/writer resolves the count from the dataset's config (`DatasetHandle._model`). Derived in `ParquetStore.append` (`_with_shard`, hashing the *distinct* `entity_id`s via `dictionary_encode`) and nowhere else: every producer – journal drain, `EntityBuffer.flush_table`, the unsafe `RowBuffer`, the api bulk route – hands over rows with no shard key, so a partition is always picked against the count the writing store is configured for, never one a producer resolved earlier or elsewhere. Huge datasets should configure `8`+ at creation (`ensure_dataset(name, shards=8)`) – see `docs/architecture.md`. Fixed once the store is written; `ShardOperation` (`maintenance shard --shards n`) is the rewrite that changes it – one streamed `write_deltalake` per `(bucket, origin)` group (bucket/origin are invariant, only `shard` moves), read in `MERGE_BATCH_BYTES` batches (`_batch_rows` – DuckDB's default of a million rows a batch overflows Arrow's 2GiB string buffer on document rows), config written last, no dedupe or sort so every partition comes out dirty for the next merge. Journal writes aren't fenced – run it with writers stopped: rows journalled during the rewrite carry no shard key, but a flush landing between the rewrite and the config write still resolves the old count.
- `bucket` = coarse FtM schema group (`thing`, `interval`, `document`, `page`, `mention`).
- `origin` = caller-supplied source tag.

### ZFS Integration

When deployed on ZFS (`LAKEHOUSE_ON_ZFS=1`), the lakehouse auto-creates ZFS datasets with tuned properties per storage type. The transport (local subprocess vs. socket agent, chown, peer auth) is the external `zfs-agent` package (github.com/dataresearchcenter/zfs-agent, its own `ZFS_*` env + `zfs-agent` host command); the lakehouse only owns the tuning and the caller.

- **`core/zfs.py`**: `DatasetConfig` tuning + `ensure_zfs_dataset(pool, dataset, statements_pool=None)` calling `zfs_agent.zfs_create`. `archive` uses `zstd-9`; `statements` uses `compression=off` because parquet handles compression internally. With a `statements_pool` (`LAKEHOUSE_ZFS_STATEMENTS_POOL`, pairing `LAKEHOUSE_STATEMENTS_URI`) the statements child goes there under a parent of its own; a socket agent creates under one `--pool` only.
- **`cli/zfs.py`**: `ftm-lakehouse zfs init` (manual dataset creation). The agent daemon is the package's own `zfs-agent` command.
- **Settings**: `LAKEHOUSE_ON_ZFS`, `LAKEHOUSE_ZFS_POOL`, `LAKEHOUSE_ZFS_STATEMENTS_POOL` (on ZFS required with `LAKEHOUSE_STATEMENTS_URI` and vice versa – `Settings` model validator) only – socket/owner/peer-auth are the package's `ZFS_*` env.

### Configuration

Settings via environment variables with `LAKEHOUSE_` prefix:

- `LAKEHOUSE_URI`: Base storage path (default: `data`)
- `LAKEHOUSE_JOURNAL_URI`: Journal database URI (default: `sqlite:///:memory:`)
- `LAKEHOUSE_STATEMENTS_URI`: Root of every dataset's statements table, `{statements_uri}/{dataset}/statements` (unset: `{dataset_uri}/statements`) – e.g. statements on SSD, archive on HDD. Resolved in `ParquetStore.__init__`, the one place the table location is derived; locks, tags, config and exports stay on the dataset root. Applies whatever dataset uri a store is opened with; moves no data (docs: `deployment/configuration.md#separate-statements-storage`)
- `LAKEHOUSE_API_KEY` / `LAKEHOUSE_API_SECRET`: client-side auth headers attached to outgoing lakehouse-API requests (`core/api.py`); authenticate through the nginx proxy in the docker stack
- `LAKEHOUSE_GRACE_PERIOD_DAYS`: Tombstone grace period for `merge` (default: `30`)
- `LAKEHOUSE_MAX_BUFFER_ROWS`: Row cap on `EntityBuffer` before a flush is required; bulk-import paths raise `BufferFullError` past this point (default: `1_000_000`)
- `LAKEHOUSE_WRITE_BUFFER`: Arrow bytes a bulk import's `write_stream` holds across partitions before it writes the largest ones – a byte size; peak memory about twice it (default: `1GiB`)
- `LAKEHOUSE_JOURNAL_DRAIN_ROWS`: Rows per Arrow table a journal flush hands to the parquet store. One table becomes one parquet file per `(shard, bucket, origin)` it spans (plus a Delta commit per bucket), so this is the knob for how big ingest's files are – with 256 shards the default is ~4k rows a file. Bounded by memory: the table is held whole while it is written (default: `1_000_000`)
- `LAKEHOUSE_JOURNAL_POOL_SIZE`: Postgres journal connections kept warm between writers – one pool per journal uri per process, whatever the dataset count; `0` pools nothing. Bounds idle connections only – writers beyond it open their own rather than queueing (default: `5`)
- `LAKEHOUSE_LOCK_MAX_RETRIES`: Retry bound for every lock wait (`.LOCK` / `.LOCK-MERGE` acquisition, appends waiting out a held `.LOCK`); total wait ≈ N²/2 seconds (about a minute at the default), then `RuntimeError`. Stale locks need `maintenance unlock` (default: `10`)
- `LAKEHOUSE_DUCKDB_MEMORY_LIMIT`: Per-DuckDB-connection RAM ceiling; queries beyond it spill to disk. A byte size – `Settings` rejects a share like `80%`, as the merge and the export sweep split it between their workers (default: `8GB`)
- `LAKEHOUSE_WORKERS`: Processes the parallel maintenance paths fan partitions out to – `merge` and the export sweep share the knob; `1` (the minimum, validated in `Settings`) runs in-process (`util.process_map`). DuckDB threads and the memory limit are split between them; a merge worker's footprint follows the merge constants, not its partition. A sweep is bounded by the `(shard, bucket)` pair count (default: `1`)
- `LAKEHOUSE_DUCKDB_TEMP_DIRECTORY`: Spill-to-disk path for DuckDB – chiefly the sweep's per-partition sort (default: `{OS temp dir}/duckdb`; DuckDB's own default is `.tmp` relative to the working directory, so this is set explicitly. Empty falls back to that). `duckdb_config` warns once per process when it is on `tmpfs` / `ramfs` (`util.mount_fstype`) – a spill there stays in RAM
- `LAKEHOUSE_DUCKDB_EXTENSION_DIRECTORY`: Where DuckDB loads/auto-installs extensions; unset = `$HOME/.duckdb/extensions` (breaks without a writable `HOME` – the Docker image pre-installs `delta` into `/opt/duckdb/extensions` and sets this)
- `LAKEHOUSE_ON_ZFS`: Enable ZFS dataset creation (default: `false`)
- `LAKEHOUSE_ZFS_POOL`: ZFS pool path for dataset creation
- `LAKEHOUSE_ZFS_STATEMENTS_POOL`: ZFS pool path for the statements datasets, matching `LAKEHOUSE_STATEMENTS_URI`

API settings use `LAKEHOUSE_API_` prefix:

- `LAKEHOUSE_API_QUERY_MAX_IN_VALUES`: Max values per `in`/`not_in` filter in a query body (default: `10_000`)
- `LAKEHOUSE_API_QUERY_MAX_FILTER_KEYS`: Max filter leaves in a query body (default: `20`)

Full operator-facing list with explanations: `docs/deployment/configuration.md`.

### CLI

Main CLI entry point: `ftm-lakehouse` (typer-based)
- Uses `-d` flag for dataset name in most commands
- Sub-typer groups: `maintenance` (`flush` / `optimize` / `shard` / `migrate` / `unlock`, + top-level `configure` / `make` / `export` / `crawl` shortcuts), `entities`, `statements`, `archive`, `zfs`
- `configure -c <yml>` writes config only; `make -c` runs the same `write_config` helper first. Both merge (`exclude_unset=True`), so a partial yaml doesn't reset `shards` to the default
- `make` runs flush → optimize (merge + vacuum) → export, all on by default (`--no-flush` / `--no-exports` / `--no-optimize`, plus `--force-optimize` / `--force-exports`); `--no-exports` flushes only. `MakeOperation` itself only flushes and exports – reads reconcile un-merged rows – so the optimize is an optimisation the CLI runs first
- `DatasetContext` yields `(name, uri)` and ensures the dataset on entry; commands resolve repos via the factories
- Shared command options are `OPT_*` `Annotated` constants in `cli/__init__.py`; new sub-typer groups go through `sub_typer(name, help)`
- `statements sql` and `maintenance unlock` are local-only – they raise `RuntimeError` in api mode (raw SQL / lock-file manipulation deliberately have no api wire). `statements sql` exposes `statement` (physical rows) and `statement_merged` (live rows)
- `SKIP_CATALOG_COMMANDS = {"zfs"}` in `cli/__init__.py` bypasses catalog loading for commands that don't need it

## Testing

- **Claude: only run the tests for the parts you touched** (specific files / `-k` selections). Running the full suite and linting is handled by the user.
- Tests organized by type: `test_unit_*.py`, `test_integration_*.py`, `test_e2e_*.py`
- Test fixtures in `tests/fixtures/`
- Uses moto for S3 mocking, RangeHTTPServer for HTTP fixtures
- Fixtures auto-clear factory caches between tests to prevent cross-test pollution
- Repository / e2e fixtures are parametrized over `local` / `api` / `docker` variants. The `docker` variants run against the compose stack (`make start`) through nginx with api-key auth and only execute when `LAKEHOUSE_TEST_MODE=docker`; otherwise they auto-skip. `make test` orchestrates both passes. Docker tests use unique `e2e_<hex>` dataset names and can assert on-disk layout via the `./data` bind mount.
- The postgres journal (`PostgresJournalStore`, ADBC Arrow row IO) is only exercised when `PYTEST_POSTGRESQL_URI` points at a live server – its fixture variants auto-skip otherwise, so sqlite is what a plain run covers. Both drivers come from the `postgres` extra (`poetry install --all-extras`).
- pytest env defaults live in `[tool.pytest_env]` in `pyproject.toml` – TOML dict form (`KEY = {value = "x", skip_if_set = true}`), not the INI `D:` prefix

## Code Style

- Formatting: black, isort (profile=black)
- Pre-commit hooks enforce style
- Uses absolute imports (absolufy-imports)
- All imports at the top of the file, sorted by isort. Inline imports (inside functions / methods) are only acceptable when needed to break a circular import; if you reach for one, leave a comment explaining the cycle.
- `mypy --strict` carries a pre-existing error baseline (generics / dependency-bump mismatches across ~50 files); when changing code, check that your touched files add no new errors instead of trying to fix the baseline.
