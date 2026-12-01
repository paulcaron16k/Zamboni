# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

`make` with no target prints every entry point, each labelled with the CI job it
corresponds to, plus which dev stack is currently up. Prefer the make targets —
`make ci` is every CI check that needs no containers, and `make test-spark` /
`test-trino` / `test-local` refuse the wrong stack instead of skipping against it.
The raw commands below are what those targets run.

Environment — always `uv`, never bare `pip`/`python`. `uv sync` resolves from
`uv.lock` alone; CI runs `uv sync --frozen`, so a dependency edit that forgot to
re-lock cannot reach `main`.

```bash
uv sync                                          # build .venv from uv.lock (dev group included)
uv run pre-commit install
uv run pytest                                    # full suite, no Docker (test_dev_stack.py skips)
uv run pytest --ignore=tests/test_dev_stack.py   # what CI's `test` job runs
uv run pytest tests/test_orphans.py::test_name   # one test
uv run pytest -m spark                           # live Spark tests (need the dev stack up)
uv run ruff check src tests scripts examples
uv run ruff format --check src tests scripts examples
uv run mypy                                      # config declares its own file set; no arguments
uv run mypy --platform win32                     # native Windows' only check (#236); CI runs both
uv run pre-commit run --all-files
```

Dev stack, needed for anything touching storage, credentials or an engine:

```bash
cd dev-stack && cp .env.sample .env
docker compose up -d --wait                      # Lakekeeper + Postgres + MinIO
docker compose --profile trino up -d trino       # add Trino; `--profile spark` for Spark Connect
uv run bootstrap.py                              # create the warehouse
ZAMBONI_REQUIRE_DEV_STACK=1 uv run pytest tests/test_dev_stack.py -v
```

`ZAMBONI_REQUIRE_DEV_STACK=1` turns "cannot reach the stack" from a skip into a
failure. Set it whenever you mean to prove the stack was exercised — the
fixtures skip on a closed port, so a green run without it can mean nothing ran.

Regenerate the PEP 723 executables after any `uv lock` / `uv sync --upgrade`;
CI fails if `bin/` is stale:

```bash
uv run scripts/build-executable.py               # writes bin/zamboni and bin/zamboni-demo
./bin/zamboni doctor                             # also works from outside the repo
uv run zamboni-demo next-day                     # five-day HIMS demo on a local SQLite catalog
```

Probe work against unreleased PyIceberg (see "Capability probes" below):

```bash
uv pip install -e ../iceberg-python              # then use .venv/bin, NOT uv run --
.venv/bin/zamboni doctor && .venv/bin/python -m pytest   # uv run re-syncs and undoes it
uv sync                                          # back to the pinned line
```

## Architecture

One package under `src/`: `zamboni`, with the demo as `zamboni.demo` (the
`zamboni-demo` narrative, a separate console script). The distribution is
`iceberg-zamboni`; the import is `zamboni`.

**`CatalogSession` (`session.py`)** owns both halves of a run — the PyIceberg
catalog that reads metadata and commits, and the DuckDB connection used to sort
and spill. DuckDB never attaches the Iceberg catalog; data reaches it as an
Arrow stream from PyIceberg's scan, which is why the local SQL catalog and a
Lakekeeper REST catalog behave identically.

**`table-config.json` (`tableconfig.py`)** is the authored surface: declarative
layout and retention per table. A table block writes only what differs from
`defaults`: every key is inherited by presence at every depth (`_merge`; lists and
`ordering` replace whole), and each block keeps what it wrote in `TableSettings.block`. It never describes actions — the tool derives the work. `catalog_import.py`
generates one from a Meltano/Singer catalog.

**The maintainer seam (`maintainers/`)** is the central abstraction. Six
operations (`Operation`: compact, expire, remove-orphans,
remove-dangling-deletes, rewrite-manifests, apply-properties) × three engines
(`local`, `trino`, `spark`), joined by a registry (`register`/`get`/`available`,
built-ins imported by `_load_builtins()`). Engines are compared by *declaration*,
not prose: `MaintainerCapabilities` must declare every operation (construction
fails otherwise), `Support` is three-valued, and a non-FULL `OperationSupport`
must carry a `limitations` string. `LayoutFeature` covers the layout capabilities
that are settings rather than verbs (zorder, sort, partition-evolution,
target-file-size) so `zamboni table-config summary` can derive its warnings
instead of hardcoding them. Ask the declarations (`engines_lacking`,
`capabilities().can(...)`) rather than writing a second copy of the fact.

Trino and Spark maintainers keep **statement generation pure and separate from
execution**, so every emitted `ALTER TABLE … EXECUTE` / `CALL` is asserted
without a server or a JVM. `local.py` translates and delegates to the operation
modules below; its distinguishing property is not a capability but a guarantee —
everything previews, and the reclaim operations abort rather than delete.

**`maintenance.maintain()`** is the one run loop, shared by the CLI and by
library callers, so an integrator never re-derives `RUNBOOK_ORDER`, the
`fulfilled_by` skip, or which exceptions are refusals. It returns a
`MaintenanceReport` whose `exit_code` is the *worst* outcome and is the same
number the CLI exits with. `RUNBOOK_ORDER` is duplicated as strings in
`settings.DEFAULT_OPERATIONS` — keep them in step; the gaps between operations
are load-bearing (docs/runbook-dev.md §1).

**Compaction pipeline:** `profile.py` (read manifests directly, not
`Table.inspect`, because the committer needs the real `DataFile` objects) →
`planner.py` (group live files by `(spec_id, partition)`) → `backends/`
(`duckdb_arrow.py`: PyIceberg scan reads, DuckDB sorts/z-orders, PyIceberg's
`_dataframe_to_data_files` writes) → `committer.py` (an Iceberg `replace`
snapshot via `_ReplaceFiles`). `compactor.py` is the entry point; `zorder.py`
builds Morton order as DuckDB SQL because no layer below has any notion of it.

**Sibling operations**, each its own module and each explaining what PyIceberg
will not do: `expire.py` (the spec's retention algorithm plus file deletion),
`orphans.py`, `deletes.py`, `manifests.py`, `evolution.py`, `properties.py`.
`reachable.py` is the single referenced-file set both reclaim verbs subtract
from — six categories, because Iceberg points at files from six places. A
category omitted there is live data destroyed; treat it as the most
safety-critical module in the repo.

**Deciding whether to work at all (`health.py`)** is the cheapest tier of a
three-rung cost ladder, and the numbers are why it exists: one `load_table`
answers "is this table due" in 20–38 ms, against ~400 ms to `profile_table` and
~2,035 ms for a full orphan scan. `TableHealth` names, in `unseen`, the four
signals it *cannot* answer from metadata — "no problems found" and "no problems
visible from here" are different claims. `maintenance_watermark` reads the
`zamboni.operation` stamp Zamboni writes into every snapshot it commits, so
maintenance history lives in the table and no sidecar store can be lost. That
module also owns the **stamp vocabulary**: three values, one per committing
operation, each equal to its `Operation` enum value. Declared there rather than
imported from `maintainers` because `maintainers/__init__` loads the built-in
engines at import time and would cycle; a test checks the agreement instead.
Snapshots written before ZMBNI-135 carry `"compaction"` for what is now
`"compact"`, so nothing may compare the stamp to a literal.

**Telemetry is a seam, not a sprinkling (`metrics.py`, `reporters.py`,
`otel.py`).** One report type is the currency and every destination is a
transform over it — Iceberg's own `MetricsReporter.report(MetricsReport)`.
`metrics.py` builds a `CommitReport` **from the snapshot summary**, as Java's
`CommitMetricsResult.from` does, not from our own result objects: nine of the
twenty-four counters are *renamed* between the summary property and the metric
name, so the mapping is a declared table with upstream named. Operations that
commit no snapshot get a `NoCommitReport` — all six can, since the write-driven
three commit nothing when they find nothing to do. Nothing is emitted unless a
reporter is configured, and **a reporter can never fail a run**: every call is
wrapped, because a run that did its work and then exited non-zero over a metrics
endpoint teaches an operator to distrust the exit code. `otel.py` is imported
only when an OTel reporter is constructed, which is what keeps the base
`opentelemetry-api` dependency free at runtime.

**`runtime.py`** is *when*, for every deployment that is not cron: one
`MaintenanceRuntime` owns an asyncio loop running the scheduler, the event feeds,
the pressure checks and the take-and-run loop over `scheduler.CandidateQueue` and
`pool.WorkerPool`. Its control surface (`offer`, `update_fleet`, `state`,
`request_stop`) is the only part another thread may touch; each call is handed to
the loop with `call_soon_threadsafe`. `service.py` is `zamboni serve` assembled
from it — a `reload.FileFleetProvider`, the capability check, signals, and the
state file and run log as two `observe.Observer`s. What the runtime does is told
to observers on its loop, and one that raises is logged and ignored;
`observe.handed_off` moves a slow one to its own thread. `state()` carries the
whole state file's content: the per-warehouse record (sweeps, last result,
pressure) is kept by `runstate.Ledger`, so the state file is `state()` plus
serve's pid, fleet path and `--yes`, and `tests/fixtures/serve/state-golden.json`
holds it to the byte. A table runs only while the runtime holds its claim
(`claims.py`): acquired before it starts, renewed by `Claimer`, and a claim that
cannot be renewed by two-thirds of its lease SIGKILLs that table's worker
(`WorkerPool.kill_table`) before another replica could take it. `serve` uses a
`LocalClaimStore`; a shared store must pass `conformance.claim_store_conformance`,
which `tests/claims_postgres.py` runs against §6.1's SQL read from the design doc.
A worker receives the pickled `WorkItem` plus a `pool.WorkerContext` and runs
`WorkerConfig.entry`; the default, `pool.run_table`, runs the CLI's own
`maintenance` line in-process, and an entry must pass
`conformance.entry_conformance`. `WorkItem.commit` is consent: only the pool
sets it, from `WorkerConfig.commit`. A pressure check goes to
`WorkerConfig.health_entry` instead (default `pool.run_health`, the CLI's
`health`), which returns the record `health.check_tables` builds and must pass
`conformance.health_entry_conformance`.
The pool enforces §7.1: `WorkerConfig.table_timeout` (per reason) and
`stall_timeout` SIGKILL a worker; any exit outside `pool.SOUND_EXITS` (0, 2,
3, 4) retires it; a worker exits with its parent and runs niced with a high
`oom_score_adj`. Failing outside `SOUND_EXITS` in a row quarantines a table
(`quarantine.py`, gated in `CandidateQueue.offer`; `manual` overrides). A
runtime loop that raises stops the runtime and `run` re-raises it.
The queue is taken by class (§3.4, `REASON_CLASS`): high before medium before
low, ageing one class per `priority_age_step`, and the low class oldest
watermark first. The watermark comes from `maintained_at` in the records the
workers return (`runtime.LastMaintained`); the runtime's process never loads
a table. `pool.WorkerSlots` keeps `reserved_high_slots` workers for work that
is high by its reasons, not by ageing, and pressure checks count against the
same slots. `serve` reserves none: it reads no request source, so it has no high-class work.
Another process asks for work through a `requests.RequestSource` (§9.2): each
request is offered as `manual` or `reclaim` and acknowledged with its outcome,
and a source must pass `conformance.request_source_conformance`, which
`tests/requests_postgres.py` runs against §9.2's SQL read from the design doc.
Nothing in the runtime decides whether a table needs work; that is still
`maintain()`'s due-check, run in each worker.
docs/maintenance-runtime.md is the design and §12 the stories still to build.

**`runlog.py`** is the other end of `maintenance --json`: it reads a series of
run summaries back and aggregates them per warehouse, behind `zamboni runs`. It
is deliberately tolerant — a log written by a cron line on a machine nobody
watches will contain a half-written record, and refusing to read the series over
one bad line makes the tool useless exactly when it is needed.

**`probecache.py`** caches `capabilities.detect()` keyed on a hash of the
*installed bytes* — version plus `direct_url.json` plus `RECORD` — never on a
version number, because the maintenance fork and stock PyIceberg both declare
`0.12.0` and answer `added_files_honour_spec` differently. An editable install
never caches.

**`settings.py`** resolves the operator config: flag > `ZAMBONI_*` env var >
`./zamboni.yml` > `$ZAMBONI_ROOT/zamboni.yml` > built-in default. A flag with a
`ZAMBONI_*` fallback is declared with `cli._env_argument` and filled by
`cli._settle` after `.env` loads — never `default=os.environ.get(...)`, which is
read before `.env` exists (#252); `tests/test_env_flags.py` refuses one. `zamboni.yml`
is normally committable with credentials in `.env`, but it **may** hold them
(`credential`, `token`, `storage.*`) — a Kubernetes Secret mounts as a file, and
splitting one deployment's config across two mechanisms buys nothing. A profile
containing any key in `SECRET_PROFILE_KEYS` becomes a credential file and gets
`.env`'s mode rule via `check_profile_permissions`: group- or other-readable is
a hard error. `ENGINE_SETTINGS` and `STORAGE_SETTINGS` are allow-lists so a typo
fails at load instead of silently doing nothing; the engine blocks still have no
password key, because neither maintainer accepts one.

**`cli.py`** is argparse, grouped by how much a verb changes: read-only
(`doctor`, `engines`, `describe`, `plan`, `validate-config`, `from-catalog`,
`table-config …`), then the mutating verbs plus `maintenance`.

## Invariants that constrain edits

- **Without `--yes`, nothing is committed.** Every mutating verb previews and
  says so unconditionally, including on a no-op run. Where an engine cannot
  preview an operation, the rule is kept by *refusing* (`check_consent` raises
  `PreviewUnavailable`) — never by executing, and never by printing a dry-run
  notice over an engine that is about to delete.
- **Exit codes are a contract**: 0 success, 2 usage/config/consent, 3 the table
  is *blocked* (a refusal, not a failure), 4 a safety check aborted and nothing
  was deleted. Exit 4 also stops the rest of *that table*, because everything
  after it reads state we just said we distrust. Five shapes of
  not-a-failure — disabled, not due (inside a window's minimum interval),
  unsupported, fulfilled by another operation, unchanged since the last
  maintenance — all exit 0 and ran nothing (`maintenance._run`).
- **Capability probes, not version checks.** `capabilities.py` asks the
  *installed* PyIceberg what it can do — signatures, source inspection, and one
  behavioural probe that actually performs an overwrite on a transformed
  partition. Never replace a probe with a version comparison, and never make one
  name-based: `_build_delete_files_partition_predicate` exists on the build that
  corrupts data, so its name proves nothing. Each probe's unknown-answer default
  is chosen per probe for the safe direction and says so in a comment.
- **Format versions:** V1 refused, V2 full, V3 metadata-only. Equality deletes
  block compaction.
- Private PyIceberg APIs in use are inventoried in
  `docs/pyiceberg-private-api.md` — read it before editing `committer.py`,
  `evolution.py`, `deletes.py`, `manifests.py` or `capabilities.py`. They are
  guarded by `committer.assert_supported_pyiceberg()`, called from three places:
  `_ReplaceFiles.__init__`, `ReplaceCommitter.commit` (which picks the *stock*
  producer for `snapshot_operation="overwrite"` and on a build with native
  REPLACE summaries) and `TableCompactor.execute`. All three are needed —
  guarding only the producer class leaves the paths that do not use it, which is
  the bug ZMBNI-37 fixed and then briefly reintroduced. Any operation that can
  raise it must also **declare** it in `maintainers/local.py`, or `engines`
  advertises support the run then refuses.
  `pyiceberg` is `>=0.12,<0.13` and resolved from the **maintenance fork** via
  `[tool.uv.sources]` — see `MAINTENANCE-FORK.md` on that branch. The wheel
  publishes only the range, so an install that does not redirect the source gets
  stock PyIceberg. `capabilities.added_files_honour_spec` probes for the
  difference behaviourally, and `MultiSpecReplaceFiles` carries a **fallback**
  that runs only when it answers false -- so every consumer gets partition
  evolution, and on the fork the override is dead code. The probe is what stops
  the two implementations drifting: the fallback disables itself the moment the
  library gains the behaviour, so it can never mask a fixed library the way
  `_surviving_manifests` masked ZMBNI-58. It is exercised by forcing the probe
  false in `tests/test_evolution.py`, because this repo's own CI never takes it.
  The old `<0.12` cap is gone: 0.12.0 shipped and
  `test_upsert_on_a_transformed_partition_replaces_rather_than_duplicates`
  passes on it.
- Removed files are passed as the `DataFile` objects read from the manifests,
  never reconstructed — `_OverwriteFiles._existing_manifests` matches by
  identity.

## Conventions (CONTRIBUTING.md is the full text; these are the ones that bite)

1. **Verify a claim before making it.** Any comment, docstring, commit message
   or doc asserting behaviour means someone ran it and looked. Where a number
   appears, the comment says how it was obtained; where a behaviour is
   attributed upstream, it names the function. "assumed", "not verified",
   "unknown" are acceptable words — an unchecked assertion is not, and is
   grounds for rejecting a change.
2. **Tests assert the property, not the implementation.** Assert the call shape,
   not a megabyte figure. Derive the expectation from the declarations rather
   than comparing to a literal string. Make the negative case fail loudly.
3. **Docs are checked mechanically.** `tests/test_docs.py` enforces that cited
   tests exist, relative links resolve, every documented config sample loads
   against the current schema, every `CompactionConfig` field is mentioned in the
   user guide, no doc carries a credential-shaped literal, and every GitHub
   Action is pinned to a SHA that dependabot watches. It also validates the
   `FR-` references in every doc against `plan.md`, and the hash of the frozen
   `docs/tasks_historical.md`. If you add a checkable claim, add the check.
4. **Workarounds explain themselves in place** — the message match in
   `capabilities._rewrite_sees_concurrent_deletes`, the `fs.s3.impl` mapping in the compose file. Several things here look like
   removable dead code and are not. If you remove something as dead, the commit
   message says how you established that.
5. Every file under `src/` and `scripts/` carries `# SPDX-License-Identifier:
   Apache-2.0` (pre-commit hook, deliberately not the full ASF header).
6. **A changed default is a breaking change** for this tool: a lowered
   `older_than_days` deletes files on the next nightly run with no signature
   moved. Those need a `BREAKING` or `SAFETY` changelog entry — see
   docs/releasing.md.
7. Commit messages are long and explain *why*: what was wrong, how it was found,
   what was rejected, what it cost. Reference the GitHub issue (`#123`, or the
   equivalent `ZMBNI-123` key form); filing one with `gh agile story` is part of a
   change that has none. Epics and stories are issues on project #23 —
   `docs/tasks_historical.md` is the markdown backlog they replaced, frozen and
   hash-pinned, with an id map in its header for the `ZMBNI-` ids in older commits.
8. The ruff rev in `.pre-commit-config.yaml` must equal the ruff version in
   `uv.lock` — CI checks it. Bump both together.
9. **Every issue create or update — filing, starting, closing — follows
   CONTRIBUTING.md "Issue Management".** Use `gh agile`, and read the section
   before the first one in a session: the commands report success whether or
   not anything changed.

## Docs worth reading before changing behaviour

`docs/user_guide.md` (the user-facing reference: four ways to run it, the
engine-capability table, secrets, memory numbers) · `docs/design.md` (why
maintenance is necessary and how the pieces fit) · `docs/engine-comparison.md`
(where the seam is and why) · `docs/runbook.md` and `docs/runbook-dev.md`
(operator triage; running each step by hand) · `docs/releasing.md` (what a
release may change) · `docs/plan.md` (requirements, test-enforced) ·
`docs/tasks_historical.md` (why 125 delivered stories were done the way they
were).
