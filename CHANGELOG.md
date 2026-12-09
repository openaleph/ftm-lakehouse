## v0.11.3 (2026-12-09)

### Fix

- **deps**: up all, anystore sentry

## v0.11.2 (2026-12-08)

### Fix

- changelog typos
- **migrations**: rename old diff files
- **api**: log errors better
- **ci**: tweak documentation build

## v0.11.1 (2026-12-07)

### Fix

- **ci**: annotated tag, docs url

## v0.11.0 (2026-12-07)

### Feat

- **op/export**: add OpenSanctions style delta file
- **docs**: add CHANGELOG.md
- **ci**: switch to commitizen, release workflow
- **artifacts**: add public open method
- **artifacts**: add public consume methods for diffs
- **model/file**: add to_entity method
- **file**: re-introduce file and entity id store alongside

### Fix

- **deps**: up all

## v0.10.3 (2026-11-27)

### Fix

- license identifier
- **core/api**: tolerate 405 on ensure for read-only lakehouse

## v0.10.2 (2026-11-25)

### Fix

- **parquet**: don't timeout flush lock on idle
- **journal**: retry lock time out rotation or leave it

## v0.10.1 (2026-11-04)

### Fix

- **storage/parquet**: streamline partition sweeps

## v0.10.0 (2026-10-29)

### Feat

- **helpers/file**: add make_file_entities for archived file entities
- **cli**: sql to csv
- improve merge, drop sql stats endpoints, cli use raw sql
- **storage/parquet**: merge in entity-closed chunks over sorted runs
- **logic/merge**: entity-closed chunking of sorted statement streams
- allow legacy sha1 document model
- **core/zfs**: LAKEHOUSE_ZFS_STATEMENTS_POOL for a separate statements pool
- **storage/parquet**: optional LAKEHOUSE_STATEMENTS_URI for parquet storage
- **cli**: use write_stream in cli bulk imports
- **storage/parquet**: add bulk write_stream method
- **logic/parquet**: warn when duckdb spill is ram

### Fix

- **storage/parquet**: re-sort merged files on optimize --force
- **storage/parquet**: avoid tag race condition during append
- **storage/parquet**: write large strings to delta-rs on append
- **storage/parquet**: use large arrow buffers for the export sweep
- **storage/parquet**: give merge workers their share of the global duckdb limit
- **storage/parquet**: halve oversized merge batches before the string cast
- **storage/parquet**: use large arrow buffers for reshard and merge reads
- **storage/parquet**: tweak merge, cap reshard memory
- **storage/parquet**: commit merges still running when one fails, unwind the cli on SIGTERM
- **repository/archive**: fix put_data / get_data prefix, validate and guard reserved paths
- **export**: record diff states and statistics only after the artifacts are moved
- **storage/parquet**: restore destroy (soft delete via _delta_log)
- **util**: kill process pool properly
- **tests**: adapt to latest moto
- **storage/parquet**: write merged files through delta-rs

### Refactor

- **repository/archive**: drop File model
- **logic/entities**: move unsafe aggregation upstream

### Perf

- merge in 2GiB chunks for ~250MB files

## v0.9.0 (2026-10-08)

### Feat

- **op/export**: process largest first
- **op/export**: stage documents once, one folder tree, parents.csv artifact
- **op/export**: log more documents
- **op/export**: append parts beside the artifacts as they finish, move into place at the end
- **storage/parquet**: sweep all through merge-sort
- **op/export**: use heapq.merge instead
- **op/export**: try a merge sort per shard/bucket
- **op/export**: sweep and export partitions in parallel processes
- **storage/parquet**: merge partitions in parallel processes
- **tests**: add stats logic test
- **op/export**: fold statistics into the sweep
- **storage/journal**: configure flush drain size
- **helpers/file**: cache guess_mimetype
- **op/export**: resolve document paths within sweep
- **op/export**: one shared delete-candidate scan
- **export**: log the folder tree and the delete-candidate scans
- **parquet**: progress bars for merge and the export sweep
- **docs**: reads reconcile, merge is compaction
- **parquet**: don't block appends during merge
- **parquet**: reconcile at read time, merge optional
- **parquet**: read and append through a cached delta snapshot
- **merge**: speed up [WIP]

### Fix

- **tests**: don't check journal count via api
- **api,entities**: same statement rows over the api, flush before streaming, deterministic entity dicts
- **storage/parquet**: set up storage on merge and re-shard connections
- **op/export**: show mb throughput
- **op/export**: log better
- **logic/entities**: set correct caption
- **storage/parquet**: commit finished partitions on mid merge failure
- **parquet**: duckdb isolated tmp spill and disable progress bar
- **parquet**: vacuum full
- **journal**: one ADBC pool per process
- **cli/statements**: don't replace globals in sql statement

### Refactor

- **journal,util**: bound journal rotation by lock_timeout, process_map unordered
- **settings**: validate memory and workers, tweak sort/slice, fail without postgres
- **api/journal**: drop unused routes
- **op/export**: adopt each pair as it finishes, break statistics ties by name
- **repository/entities**: expose statements, drop forwarders and redundant no_api guards
- **op/export**: one assembly list, no make_diff flag, fold WritingRun
- **storage,repos**: tighten and clean up
- **storage/parquet**: tighten indirections and clean up
- **repo/artifacts**: drop unused lookup surface, tighten
- **storage/parquet**: cache partitions snapshots, tighten up
- **repo**: drop unused deleted_ids / get_entity_ids raw-source reads
- **op/export**: reconcile export, in-process for 1 worker
- **model**: drop the swappable DatasetModel class hook
- **op/export**: Everything Everywhere All at Once
- **parquet**: drop merge slicing and the worker pool, checkpoint after merge
- **parquet**: drop compact
- **operation**: drop the merged-store orchestration, simplify
- **parquet**: one snapshot per process, drop dead read paths

### Perf

- **entities/aggregate**: fold first_seen, last_seen and last_change as running values
- **op/export**: fold sweeped entities column-wise

## v0.8.5 (2026-09-30)

### Fix

- **duckdb**: rely on ftmq UTC setting

## v0.8.4 (2026-09-29)

### Feat

- **deps**: putfs 0.5.0

### Fix

- **deps**: psycopg3

## v0.8.3 (2026-09-24)

## v0.8.2 (2026-09-14)

### Feat

- **make**: publish documentation
- **zfs**: increase recordsize for archive datasets

### Fix

- **tests**: adapt zfs unit test to new archive recordsize

## v0.8.1 (2026-09-09)

### Feat

- **helpers**: move util func to the right place

### Fix

- **tests**: assert new duckdb tmp setting
- **settings**: set duckdb tmp to os default
- **logic/aggregate**: speed up EntityPayload build
- **op/export**: parse ts in duckdb for speed up

## v0.8.0 (2026-09-08)

### Feat

- move LazyWriter and compression logic upstream
- refactor export sweep
- **logic**: add key primitives and refactor path conventions
- **repo/archive**: touch

### Fix

- **docs**: render cli with macro

## v0.7.1 (2026-09-02)

### Feat

- **repo/documents**: export crawl csv

## v0.7.0 (2026-09-01)

### Feat

- opt-out for ARCHIVE_UPDATED stamp and store file metadata
- **operations**: add MigrateOperation
- delete entity origin filter, delete entire origin

### Fix

- **op/crawl**: should skip for not store metadata

## v0.6.1 (2026-08-31)

### Fix

- **repo/documents**: only ask for what's needed
- **tests**: hack to not api fail on non local LAKEHOUSE_URI

## v0.6.0 (2026-08-31)

### Feat

- add role provenance

## v0.5.2 (2026-08-28)

### Feat

- **docs**: use mkdocs autorefs everywhere
- **journal**: drop shard logic

### Fix

- **repo/base**: cache ensure to avoid repetitive api.ensure() calls

## v0.5.1 (2026-08-25)

### Fix

- **journal**: buffer size count drift

## v0.5.0 (2026-08-24)

### Feat

- **journal**: adbc connection pool
- **parquet**: add re-sharding logic and operation
- **cli/maintenance**: add flush command for all
- **cli/maintenance**: add flush command
- **storage/journal**: increase drain batch size
- **core/arrow**: compress ipc payload
- **core/api**: add retries
- **repo/entities**: don't check expensive journal count on merge
- **cli**: add -q/--rql query for entities iterate
- **repo/entities**: drop redundant query caller
- **repo/entities**: don't auto-flush
- **tests**: pin export artifacts mimes
- **config**: drop jinja2 dependency
- use anystore.make_checksum directly
- **repo/factories**: collapse
- **op/export**: apply_resource loop
- **repo/entities**: clean layer boundaries of _statements
- **repo/entities**: subclass api properly without decorator guards
- **docs**: reference ftmq query documentation
- **op/repo**: don't build repos eagerly
- convert local to_iso into upstream helper
- **docs**: update
- **storage/parquet**: tighten up redundancy
- **op/export**: inline make_resource helper
- **cli**: streamline redundancy
- cleanup unused re-exports
- **op/export**: clean up unused kwargs pass through
- update docs
- **op/merge**: don't pass through custom grace period
- **parquet**: pass through shard pruning
- use ftmq.Query for diff, solve ts microseconds mess
- **api**: wire ftmq.Query via json dicts
- drop origin param, use ftmq.Query
- **api**: ensure zfs dataset
- **merge**: range-sliced to avoid duckdb OOM
- **repo/entities**: pass through fragment
- **cli**: restructure crawl, maintenance, configure
- **documents**: only include existing contentHash
- **repo**: re-add get_tags shorthand
- **api**: render README.md
- **zfs**: apply external zfs-agent package
- put statements to root
- add exports compression
- **tests**: cleanup imports
- **model/file**: allow override id
- **cli**: optimize by default for make --full
- **cli**: optionally --optimize at make --full
- **query**: fold in entity_ids properly
- drop mappings entirely
- **statements**: distinct origins for same stmt id
- **import**: concurrent write fence + --unsafe bulk import fast path
- **flush**: write fence more granular
- assume optimized store, tweak a lot
- assume optimized store, tweak a lot
- **zfs**: don't create intermediate dataset
- **parquet**: log more
- **bulk**: don't re-batch for batched input
- **parquet**: add fragment superseding logic
- **docs**: adapt to refactor
- **api**: drop putfs
- **parquet**: revert utc patching due to upstream fixes

### Fix

- **op/crawl**: guard optional aiohttp import
- **io**: decrease chunk sizes for efficiency
- **cli/maintenance**: drop redundant log print
- **repo/entities**: remove unnecessary ensure_parent call
- **journal/sql**: guard type check for psql
- **diff,freshness**: whole-entity diffs, require a canonical store
- **parquet**: fold fragment first_seen per statement id
- **parquet**: stamp partition freshness inside the append fence
- **catalog**: cleanup ensure_zfs logic
- **docs**: broken refs
- duplicate definition
- pack statement naming and inefficient roundtrip
- **cli**: guard api mode
- **storage/parquet**: multi partition query
- **op/factories**: drop removed parameter
- **repo/entities**: pass through flush_first for statements query
- **cli**: adapt last_seen roundtrip
- **repo/base**: _api or None
- **storage/parquet**: destroy via api call
- **api/zfs**: ensure better
- **repo/entities**: pass through fragment to add_many
- adapt latest ftmq
- **tests**: adapt renamed cli group
- **op/optimize**: flush journal before
- **model/file**: allow integer ids
- **archive**: patch File via pydantic
- **catalog**: instantiate correct uri
- **docker**: remove unnecessary ENTRYPOINT
- **op/export**: omit unnecessary ensure_parent call
- **build**: configure duckdb extensions dir for docker
- **cli/make**: dataset config more elegant
- **cli/make**: dataset config
- **api**: harden zfs create / name check
- **compose**: tweak api location routing
- **op/export**: create compressed resource urls
- **cli**: decompress streams
- **helpers/file**: add dataset to last folder
- **cli/io**: pass through buffer size
- **journal/psql**: fix flush query
- **make**: drop env var, fix build cmd
- utc everywhere
- **lock**: prevent lock exhaustion

### Refactor

- **write-path**: collapse the journal -> parquet write cycle
- make journal fast and write resilient
- drop Dataset class
- simplify export ops and factories
- ➕ putfs for local, parquet raw vs dedupe

## v0.4.0 (2026-05-13)

### Feat

- **core/paths**: Compute entity id shard prefix

### Fix

- case typo
- **logic/buffer**: Properly namespace and ensure entity
- **repo/entities**: Fix entities json export
- **op/export**: Fix target csv uri
- **ops**: Make crawl local, properly repo api stores

### Refactor

- Cli interface
- **op/optimize**: Split into maintenance ops
- **repo/entities**: Adapt to sharded parquet store
- **storage/parquet**: Use sharding, merge later
- **journal**: Use shard as sort column
- Rework unsafe aggregation

### Perf

- **logic/parquet**: Lazy autoload delta extension
- **zfs**: Don't re-compress parquet data
- **cli/entities**: Import entities directly into parquet
- **storage/parquet**: Append per bucket
- **journal**: Simplify table columns; Intro shards
- **repo/entities**: Stream from csv for entities export
- **parquet**: Try to make disk spill work via parquet
- **parquet**: Try to make disk spill work
- **parquet**: Configure spill to disk, optimize translog

## v0.3.0 (2026-03-15)

### BREAKING CHANGE

- sha1 -> sha256

### Feat

- **core**: Add archive url resolver
- Add zfs integration via socket
- **api**: Add routes for EntityRepository, share deps
- Use sidecar metadata table for soft delete and last_seen
- **api**: Add operation router
- ApiJournalStore
- **storage/parquet**: Add soft deletion
- **operation/download**: Add archive download

### Fix

- **parquet/diff**: Self.heal old diffs
- **op/export**: Always inject statistics
- **logic/entities**: Fall back to common ancestor schema merge
- **zfs**: Fix ownership for entities/ path
- **zfs**: Create intermediary folders
- **storage/journal**: Fix potential race condition during flush
- **journal**: Use unit separator instead of null byte
- **operation/recreate**: Fix backend store usage
- **op/make**: Properly pass through dataset model

### Refactor

- **logic**: Use shared EntityBuffer
- **parquet**: Get diff from translog, not CDF
- Journal, api, tweaks, aggregate unsafe
- Full public api, parameterized tests for different backends
- **store/parquet**: Move pure helpers to logic
- **cli**: Split into submodules
- Refactor operation factories, add MakeOperation

### Perf

- **entities**: Flush journal occasionally
- **exports/diff**: Batch entity_id IN query
- **operation/crawl**: Pre-compute checksum if local

## v0.2.0 (2026-02-02)

### BREAKING CHANGE

- data -> blob

### Feat

- **archive**: Add to_uri for blobs
- **documents**: Add public_url if configured
- DocumentsRepository
- **storage/parquet**: Query statements directly
- Operations shorthands

### Fix

- **archive**: Seek back after checksum compute
- **operations/export**: Fix config/index creation
- **storage/parquet**: Ensure duckdb config during init
- **factories**: Fix get_versions settings
- **repo/entities**: Ensure initial tags
- **tags**: Fix freshness check for missing dependencies
- **storage/tags**: Fix __repr__ f-string for python 3.11

### Refactor

- Simplify storage layer
- Re-do http api
- **api**: Use glob-based auth for JWT
- **tests**: Cleanup e2e_workflows redundancy as well
- Clean up test redundancy
- Introduce documents and entity diffs, many refactor
- **operations**: Simplify index op and its dependencies
- **archive**: Loose couple blobs and file metadata
- Properly through uri override to factories and operations
- get_lake -> get_lakehouse

### Perf

- **archive**: Write better
- **lake**: Cache initial get_lakehouse

## v0.1.2 (2026-01-19)

### Feat

- OptimizeOperation
- **model**: Crud actions
- **model/file**: Automatically store extra data during init
- **decorators**: Add @touch to set tags on actions

### Fix

- **storage/blob**: Specify open mode for read/write

### Refactor

- Refactor public usage layer
- Version store for ops
- make exports -> ExportOperations
- MappingOperation
- logic.crawl -> CrawlOperation
- DatasetJobs service -> JobRepository
- DatasetMappings -> MappingRepository
- versioned decorator -> VersionStore
- DatasetEntities service -> EntityRepository
- DatasetArchive service -> ArchiveRepository
- Create agnostic storage layer
- move conventions to core, update file utils

### Perf

- **archive**: Don't store existing checksums again

## v0.1.1 (2025-12-05)

## v0.1.0 (2025-12-05)

### BREAKING CHANGE

- Rely on global CACHE env var instead of --use-cache

### Fix

- **sync/memorious**: Tweak strip prefix func
- **settings**: Fix api description loading from README.md
- **sync/aleph**: Respect existing source url in metadata

### Refactor

- yolo again but now mvp
- Refactor versioning path pattern
- ftm-lakehouse

## v0.0.4 (2025-01-16)

### BREAKING CHANGE

- **dataset**: Change .leakrfc/info -> .leakrfc/meta

### Feat

- **cli**: Get version diff
- **documents**: Iterate through changed keys
- **aleph**: Update collection metadata
- **make**: Compute dataset stats and more processing options
- **cli**: ls: Option to show checksums
- **crawl**: Add include/exclude glob patterns
- **model**: Add Document

### Fix

- **aleph/entities**: Return timestamp for cached call
- **sync/aleph**: Fix get_tasks for entity resources
- **sync/aleph**: Fix things
- **cli**: Configure log level properly

### Refactor

- yolo

## v0.0.3 (2024-11-06)

### Fix

- Don't get locked inside a lock

## v0.0.2 (2024-11-06)

### Fix

- stuff

## v0.0.1rc1 (2024-11-03)

## v0.0.00 (2024-11-03)

### Feat

- **sync/memorious**: file key functions
- **sync/aleph**: Add optionally different foreign_id parameter

### Fix

- **sync/aleph**: Fix tmp download uri

### Refactor

- Cache
- yolo

### Perf

- **sync/aleph**: Cache parent folders
- **make**: Adapt anystore exclude_prefix feature
