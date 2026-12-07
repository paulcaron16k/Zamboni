# Changelog

Notable changes to Zamboni. Format follows [Keep a Changelog][kac]; versioning
follows [semantic versioning][semver] with the 0.x caveat and the tool-specific
definition of "breaking" set out in [docs/releasing.md](docs/releasing.md).

Two categories beyond the usual set, because this tool deletes files:

- **BREAKING** — a change to a verb, a flag, an exit code, a config key, or **a
  default that decides what gets deleted**. The last of these can change what a
  nightly run removes with no signature moved, so it is called out here or
  nowhere.
- **SAFETY** — an operation newly refused because it was found to be unsafe.
  Ships in a patch release even though it can break a working pipeline; the
  entry names the operation and why.

[kac]: https://keepachangelog.com/en/1.1.0/
[semver]: https://semver.org/spec/v2.0.0.html

---

## [Unreleased]

### BREAKING

- **`remove-dangling-deletes` now removes dangling delete files that share a
  delete manifest with one that still applies** (#9). It used to drop whole
  delete manifests only, and reported those files as `stuck`; it now splits
  such a manifest, rewriting the delete files that still apply into a new
  delete manifest with their sequence numbers unchanged. So a nightly run
  unreferences delete files it used to keep, and the next expiry and orphan
  removal free their bytes. Nothing it keeps is lost: after the commit it
  checks that every delete file it did not mean to remove is still live, and
  raises `DanglingDeleteError` naming any that is not. `stuck` stays in
  `--json`, now always 0, beside a new `manifests_rewritten` counter.
  `zamboni engines` declares the operation FULL on the local engine and on
  Spark, which runs the same removal.

- **A catalog URI with credentials in it is refused** (#211). A `uri` like
  `https://user:password@catalog/catalog` in `zamboni.yml`, `ZAMBONI_URI`
  (including from `.env`) or `--uri` now stops the run with exit 2 before
  anything connects, and so does passing one to
  `CatalogSession.for_lakekeeper`. It never authenticated: PyIceberg's REST
  client sends no URL userinfo (measured on 0.12.0 and on the maintenance
  fork). Its only effects were printing the password in `repr(Profile)` and
  keeping it outside the `.env` mode check. The setups this breaks are those
  that authenticated with `credential` or `token` *and* also had userinfo in
  the URI. **What to do:** delete the userinfo from the URI, and put the
  credential in `credential` / `token` in `zamboni.yml`, or `ZAMBONI_CREDENTIAL` /
  `ZAMBONI_TOKEN` in `.env`. The fleet file's `uri` and NATS URLs have refused
  this since 0.6.0 (ZMBNI-194).

### SAFETY

- **A rewrite is refused when a delete for one of its files landed while it
  ran** (#318). Compaction and partition evolution commit rewritten data files
  at a sequence number above any delete committed meanwhile, so such a delete
  stops applying to them and the rows it removed come back. PyIceberg's commit validation missed it in two cases:
  - a delete followed by any other commit, because it compared with the
    branch head's sequence number rather than the rewrite's starting one;
  - a global equality delete, because its delete index matched one only
    against data files of its own spec.

  Reproduced on the dev stack, where Spark read a deleted row again. Fixed
  in the maintenance fork (`maintenance/2026-11-30`, now pinned). On stock
  PyIceberg and older fork tags, `_ReplaceFiles` runs its own check, gated on
  a new probe, `rewrite sees concurrent deletes`. Such a run now exits 3 where
  it used to commit. On those builds every commit goes through `_ReplaceFiles`,
  including with `snapshot_operation="overwrite"`.

- **`remove-dangling-deletes` no longer removes an equality delete that still
  applies after partition evolution** (#306). An equality delete written under
  an unpartitioned spec is global: it applies to data files of every spec,
  including those written before the table's partitioning was removed or
  changed. The dangling check took its answer from PyIceberg's
  `DeleteFileIndex`, which treats every delete as a position delete and so
  matched it only against data files of its own spec. On a table whose only
  data predated the evolution, it called the delete dangling, and removing it
  **brought the deleted rows back**: on the dev stack Spark read
  `[0, 1, 2, 4, 5]` before the removal and `[0, 1, 2, 3, 4, 5]` after. Affected:
  the local engine's `remove-dangling-deletes` (and the `maintenance` line
  that runs it) on a v2 table with equality deletes, written by a CDC writer such
  as Flink, after partition evolution. Trino does not run this operation and
  Spark's is its own; neither was affected. No action is needed beyond upgrading;
  a row resurrected by an earlier run is not restored by this fix.

  Equality deletes are now decided by the spec's rules, in a new
  `deletes.DeleteIndex` that the compaction planner's per-file delete count
  (`LiveFile.deletes`) also reads. Besides the scope fix, an equality delete now
  applies only to data with a *strictly lower* sequence number, as the spec
  says. One at the same sequence number as every data file it could touch is
  now dangling and removed. That is the file a Spark compaction leaves on a
  table whose only spec is unpartitioned, and the reason #305 can rely on this
  operation. Position deletes and deletion vectors are unchanged.

### Added

- **The local engine compacts a table carrying equality deletes** (#11). This
  needs the maintenance fork from `maintenance/2026-11-30.2`, now pinned, whose
  scan applies them by the spec's rules:
  - strictly lower sequence numbers only;
  - a delete under an unpartitioned spec applies to every spec;
  - null matches null and NaN matches NaN.

  Compaction writes the surviving rows, and `remove-dangling-deletes` then
  clears the delete files on every table shape measured. So the local engine
  declares `clears_equality_deletes: all`, and `zamboni serve`'s pressure check
  offers it such tables.

  The `equality deletes readable` probe is now behavioural. It reads a table
  back rather than grepping for the planner's refusal, which could not tell a
  build that applies the deletes from one that skips them. Stock PyIceberg
  still refuses them, and there the table is still blocked (exit 3).

  A large global delete costs memory on every file it applies to; the user
  guide gives the measured numbers. `dangling_delete_policy="block"` now also
  refuses a table carrying only equality deletes.

- **`zamboni health --engine`, and new keys in its `--json` record** (#300,
  #301).
  - The engine is resolved like every other verb's: the flag, then `engine:`
    in `zamboni.yml`, then `ZAMBONI_ENGINE`.
  - The record gains `engine`, beside `tables`. Each table's entry gains
    `partition_specs` and `partitioned` (also on `TableHealth`), and, when an
    engine is named, `equality_deletes_eligible`. That last one is what the
    pressure check reads; it is per table because Spark's answer depends on
    the partitioning.
  - `zamboni.health.check_tables` and `health_record` take the same `engine`
    argument, for an application's own health entry.
  - Entry conformance checks that `equality_deletes_eligible`, if present, is a
    boolean.
  - `zamboni.testing.write_equality_deletes` commits an equality delete file,
    which no PyIceberg line can, so the Trino and Spark engines can be tested
    on such a table. On a partitioned table it takes the partition to write
    into, and refuses to write without one.

### Changed

- **On Trino and Spark, `zamboni serve`'s pressure check now offers tables
  carrying equality deletes** (#300, #301, #305). It skipped
  every such table because "compaction refuses equality deletes", which is
  true of the local engine only. Measured on the dev stack:
  - Trino 483's `OPTIMIZE` applies equality deletes, rewrites only the
    surviving rows, and removes the delete files.
  - Spark 4.1.3's `rewrite_data_files` (Iceberg 1.11.0) applies them, and the
    `remove-dangling-deletes` option Zamboni sends removes the delete files,
    on partitioned tables and on tables whose spec has evolved. On a table
    whose only spec is unpartitioned it keeps them:
    `RemoveDanglingDeletesSparkAction` skips such a table, and nothing else
    in Spark removed them, not even a further compaction that committed
    nothing or an `INSERT`. They are left at the rewritten files' sequence
    number, where they apply to nothing, and Zamboni's own
    `remove-dangling-deletes`, which now runs after Spark's compaction (below),
    removes them.

  So the check now asks the deployment's engine, the one `zamboni.yml` or
  `ZAMBONI_ENGINE` names, about each table. Each engine declares two new
  facts, `MaintainerCapabilities.compacts_equality_deletes` and
  `clears_equality_deletes` (an `EqualityDeleteClearing`: none, all, or all
  unless the table's only spec is unpartitioned), and an equality-delete
  table is offered only where both hold for it. Spark declares all where the
  installed PyIceberg can run Zamboni's removal, and all-unless-unpartitioned
  where it cannot. `zamboni engines` prints the answer per engine.

  **A Trino or Spark `serve` deployment now compacts these tables between
  schedules**, typically CDC and upsert tables, where before only the
  schedule reached them. To keep the old behaviour, set `pressure: false`
  for the warehouse.

  Unchanged: the local engine skips these tables, and so does a record from an
  application's own health entry that does not set the new key. A table
  whose config disables `remove_dangling_deletes` keeps its delete files on
  either engine and is offered again at each check. Nothing changes in what
  Zamboni sends Spark. Rejected: sending
  `use-starting-sequence-number=false` did not clear the unpartitioned case,
  and with it a rewrite failed outright when an equality delete was committed
  while it ran, which the default absorbs. Also rejected: a second Spark
  `rewrite_data_files` with `rewrite-all`, which does clear the file in its
  own commit but rewrites the whole table again to remove one metadata entry.

- **Spark's `remove-dangling-deletes` is Zamboni's own removal, through
  PyIceberg** (#305). It was declared fulfilled by compaction: Spark has no
  standalone procedure, and the `remove-dangling-deletes` option on
  `rewrite_data_files` does the work as it rewrites. So `maintenance` skipped
  it as `already done by compact`, and `zamboni remove-dangling-deletes
  --engine spark` ran a compaction. Spark's removal skips a table whose only
  partition spec is unpartitioned, though, so the operation now runs the local
  engine's removal against the same catalog, after compaction. What changes:
  - `maintenance` on Spark runs it after compaction, with one extra manifest
    read per table, rather than reporting `already done by compact`.
    Compaction still sends Spark's option, which drops dangling deletes per
    file where Spark does.
  - `zamboni remove-dangling-deletes --engine spark` is metadata only and no
    longer rewrites data. It previews without `--yes`, where it used to refuse.
  - It is declared as the local engine's is, from the same PyIceberg probes,
    including the whole-delete-manifest limitation (on every build since #310).
  - `SparkMaintainer.statement_for` raises for it, since no SQL runs.
  No built-in engine now declares `OperationSupport.fulfilled_by`; the field
  and the skip remain for registered engines.

- **Compaction rewrites files for their deletes, not only for their size**
  (#288). A partition left with one or two data files and a pile of position
  deletes -- keys that moved away by upsert -- was skipped on every run as
  `single candidate file` or `N candidate file(s) < min_input_files`, so the
  deletes were never applied and every reader merged them. A data file is now
  a candidate, whatever its size, when deletes naming it alone remove at least
  `delete_ratio_threshold` of its rows (**default 0.3**), or when at least
  `delete_file_threshold` delete files apply to it (**default 10**), and its
  partition is rewritten whatever `min_input_files` says. Both are new
  `table-config.json` keys, `CompactionConfig` fields and `compact` flags
  (`--delete-ratio-threshold`, `--delete-file-threshold`). The rules are
  Iceberg Java's `delete-ratio-threshold` and `delete-file-threshold`, and so
  is the ratio's default, which Spark's `rewrite_data_files` has applied since
  Iceberg 1.8.0. The count's default is not: Java leaves it off, but the ratio
  cannot weigh partition-scoped deletes, so with it off those were still never
  compacted. Zamboni now sends `delete-file-threshold` to Spark too.

  **This changes which partitions an existing config compacts.** A table
  with a data file that 10 or more delete files apply to, or whose file-scoped
  deletes (deletion vectors, or Spark's file-granularity position deletes)
  remove 30% or more of it, will see that file rewritten on the next run --
  including files already at the target size -- and remove-dangling-deletes
  then drops the applied deletes. Nothing is deleted that a reader still sees.
  On Spark the count changes the selection too, since it is now sent. To keep
  the old selection, set `delete_ratio_threshold` to `1` (only files deleted
  in full) and `delete_file_threshold` to `null`.

### Fixed

- **A rewrite is no longer refused, now and then, with "Missing required
  files to delete" for files that are live** (#313). Compaction and partition
  evolution commit through an overwrite whose delete planning judges the
  table's manifests on PyIceberg's thread pool. It uses one manifest
  evaluator per partition spec, which on 0.12.0 keeps the manifest it is
  judging on itself. A thread switch at the wrong moment judged one
  manifest by another's partition bounds, and skipped one that held a file
  being replaced.
  - **What it did.** The commit was refused and its work thrown away. No
    snapshot was written, so nothing in the table changed and nothing was
    lost.
  - **When.** Only with more than one manifest, and only when a manifest
    holding a replaced file was judged alongside one that held none. On a
    partitioned table that is when only some partitions are compacted.
    Zamboni's suite hit it once (2026-11-25), and
    apache/iceberg-python#4031 reports about 1 in 700 overwrites on
    production tables.
  - **Fix.** The maintenance fork carries upstream's approved but unmerged
    fix, apache/iceberg-python#4064, in `maintenance/2026-12-07`, now
    pinned. On stock PyIceberg and older fork tags, `_ReplaceFiles` judges
    each manifest on its own copy of the evaluator, gated on a new probe,
    `manifest evaluator reentrant`. On those builds every commit goes
    through `_ReplaceFiles`, including with `snapshot_operation="overwrite"`.

- **`remove-dangling-deletes` records a removed delete file in a delete
  manifest, under the snapshot that removed it** (#315). The entry recording
  the removal sat in a manifest labelled `data`, which the spec reserves for
  data files, and carried the id of the snapshot that had added the file.
  Zamboni's own expiry and orphan removal read neither; what other engines'
  incremental readers and expiry made of it was not measured. Tables that
  had a delete file removed keep such a manifest in their history until
  those snapshots expire. A new probe, `rewrites keep manifest content`,
  decides whether PyIceberg writes these entries correctly itself: true on
  the maintenance fork from `maintenance/2026-11-29`, which this release
  pins; false on stock 0.12.0, where Zamboni writes them with its own
  delete-manifest writer, moved from `zamboni.testing` into
  `zamboni.deletes`.
- **The README's probe table is what `zamboni doctor` reports** (#312). It
  said there were eight probes, on "a checkout of this repository"; `doctor`
  prints twelve, four were missing, and the labels did not match doctor's.
  It now has one row per probe under doctor's own label, with the answers on
  the maintenance fork and on stock PyIceberg 0.12.0 side by side, measured
  on both. `tests/test_docs.py` holds the rows to `capabilities.PROBE_LABELS`,
  which `doctor` prints from, and checks the column for the build it runs on,
  so CI checks both. design.md's "structurally" and "seven probes" were
  corrected the same way.
- **`zamboni engines` no longer claims `remove-dangling-deletes` rewrites a
  partially dangling delete manifest** (#310). On a PyIceberg that can write a
  delete manifest -- the maintenance fork -- the operation was declared FULL,
  "rewrites a partially dangling delete manifest rather than leaving it
  alone". Nothing did: such a manifest's dangling files were retained, and the
  commit refuses a partial rewrite. It is now PARTIAL on every build, on the
  local engine and on Spark (#305), with the reason this build gives: stock
  PyIceberg cannot write a delete manifest, and on the fork Zamboni does not
  split one yet (#9). What the operation removes is unchanged. The pressure
  check reads only whether it can run, so it offers the same tables.
- **A string value whose truncated upper bound ends in U+D7FF no longer fails
  a write or a compaction** (#303). When a file's largest value in a string
  column is longer than the metrics truncation length (16 by default) and the
  last code point of its truncated prefix that is not U+10FFFF is U+D7FF,
  PyIceberg 0.12 rounded the upper bound up to U+D800, which it then could not
  serialize, so every compaction of that file group failed. The bound now steps
  over the surrogate block to U+E000, through a mirror of the fork's fix
  installed by `CatalogSession`; it stands down on a PyIceberg that already
  does this. Stored probe answers are re-probed once (cache schema 5). The
  development pin moves to the fork's tag `maintenance/2026-11-23`.
- **The sdist contains only what rebuilds the wheel** (#212). It was the
  working tree minus `.gitignore`, so a local `uv build` shipped untracked
  files -- `todo.txt` and `.claude/settings.local.json` among them. It is now
  an allow-list: the package, the demo inputs, `README.md`, `LICENSE` and
  `CHANGELOG.md`. Published sdists were not affected, since the release builds
  from a clean checkout of the tag. Tests, docs and examples are no longer in
  the sdist; a clone of the tag has them.

- **An invalid compaction flag is a usage error** (#295). A value
  `CompactionConfig` rejects -- `--min-input-files 0`,
  `--delete-ratio-threshold 1.5`, `--sort-by` with `--sort-by-table-order` --
  ended `plan`, `describe` and `compact` in a traceback and exit 1, after the
  catalog was opened. Every verb that takes these flags, `maintenance`
  included, now exits 2 before connecting, with a message naming the flag.
- **`compact --streaming-writes` works without a table config** (#295). With
  no `--table-config` the flag was parsed and then never read, so the run
  bin-packed locally as if it had not been given. It has been ignored that way
  since the flag was added.
- **Compaction's dangling-delete count is the number remove-dangling-deletes
  then finds** (#289). `N delete file(s) now dangling` counted every position
  delete file in the table, read before anything was rewritten, so a delete
  still applying to a partition the run skipped was reported as dangling, and
  the next phase disagreed (`6 delete file(s), 0 dangling`). It now asks the
  same question remove-dangling-deletes does, through the same function. On a
  preview it is what the planned rewrite would leave dangling, and
  `dangling_delete_files` in `--json` changes the same way.

- **Partition evolution no longer waits for a write that a quiet table never
  makes** (#217). A partition becomes old enough to condense on a date, but
  maintenance skipped compaction, which runs evolution, whenever nothing had
  been written since its last stamp. On a table whose writes had stopped,
  partitions that aged afterwards kept their day layout for good. Every
  snapshot maintenance commits now records the first day a waiting partition
  ages, as `zamboni.evolution.release-at`; from that day compaction runs
  without a write, and `zamboni health` reports the table due. The skip still
  holds before that day. Stamps written by earlier versions carry no date and
  are read exactly as before, so upgrading forces no runs.

- **Partition evolution now finishes a window however its files arrive** (#290).
  An aged window holding a single fine-grained file was skipped as "fewer than 2
  files to merge" and kept that file under the day spec for good -- the state a
  source that stops one day into a month leaves behind. A late file
  in a window already evolved was skipped too, and two late files became a
  second month file beside the first. Evolution now rewrites every aged window,
  folding in the coarse-spec files already there that are below the target
  file size; a full-size one is left alone, so one late row rewrites at most a
  target's worth of data. The first run after upgrading rewrites each such
  window once.

## [0.8.1] - 2026-11-16

### Added

- **`table-config.json` can say how a table is written** (#281). Two optional
  sections, in `defaults` and in any table block, as an additive change to
  version 2: `version` stays 2 and every existing file loads unchanged.
  - **`write`** holds `write_mode` (`copy-on-write` or `merge-on-read`, one
    value for Iceberg's three `write.*.mode` properties), `identifier_fields`,
    `append_only` and `full_refresh`.
  - **`columns`** maps a column name to its declared type, for writers that
    coerce values to it.

  Both inherit by presence like every other key. Zamboni validates both and
  does not act on either yet, so the writer that loads a table and the
  maintainer that compacts it can read one document. Not `BREAKING`: no
  default changes, and nothing is deleted differently.

### Fixed

- **`check_each_request_reaches_one_replica` names a sharing source for
  sharing, however slow the runner** (#284). It stopped reading once the
  acknowledgements numbered the requests, counting duplicates, so a source that
  hands one request to several replicas could reach the count before the last
  wave was submitted, and fail `delivery` ("10 of 40 requests never handled",
  seen on macOS CI) instead of `one replica per request`. It now stops on
  distinct requests acknowledged. A conforming source acknowledges each
  request once, so its result is unchanged.
- **The release workflow runs the suite under CI's environment** (#282).
  `release.yml`'s `verify` job lacked `PYTHONWARNDEFAULTENCODING=1`, which
  `ci.yml` sets, so `test_ci_runs_the_suite_with_encoding_warnings_on` failed
  only after the `v0.8.0` tag was pushed, and nothing was built or published.
  The release now mirrors ci.yml's top-level `env`, and a test fails if the
  two differ.

## [0.8.0] - 2026-11-12

> **Tagged, never published** (#282). The `v0.8.0` release workflow failed
> before building, so 0.8.0 is not on PyPI and has no GitHub release. Its
> changes below first ship in **0.8.1**. The tag is left where it is rather
> than moved, because a pushed tag is the record of what was released.

**The maintenance runtime is new, and provisional.** `zamboni serve`'s
scheduler, queue and worker pool are now a library runtime that cron, `serve`
and an embedding application share (docs/maintenance-runtime.md). Its public
surface is provisional in this release: `zamboni.runtime`
(`MaintenanceRuntime`, `RuntimeSettings`, `FleetProvider`, `StaticFleet`,
`start_in_thread`), `zamboni.claims` (`ClaimStore`, `Claim`),
`zamboni.requests` (`RequestSource`, `Request`), `zamboni.observe` (the
`Observer` events), `zamboni.pool`'s worker contract (`WorkerConfig`,
`WorkerContext`, worker and health entries), `WindowSchedule`, `Firing`,
`MinimumInterval`, and the `zamboni.conformance` suites. The first consumer's
adoption is what proves them: they become stable in the release after this one,
and any change before then is called out as `BREAKING` (§12). The command
line, exit codes, `table-config.json` and the destructive defaults are covered
by docs/releasing.md exactly as before. The reference Lakehouse App
(`examples/lakehouse-app/`, not in the wheel) shows the runtime embedded as
§9 says, and CI runs it end to end.

Security review (docs/releasing.md §3a) before tagging: see the release
commit.

### BREAKING

- **A table config's `ordering.mode: "none"` now compacts in the table's
  declared sort order** (#209). On the local engine it used to mean
  unordered, so every compaction undid the clustering a writer did by that
  order. Now a table that declares an order is compacted in it, and its files
  are stamped with that order's id. Spark's binpack already wrote each task's
  rows in the declared order, but every output file still spanned the whole
  range. It now uses the `sort` strategy, so output files hold disjoint
  ranges. A table with no declared order is
  compacted unordered, as before. `sort` and `zorder` still win. On the local
  engine, a declared order with a `bucket` or `truncate` field is left out with
  a warning, where `--sort-by-table-order` refuses it. Trino is unchanged,
  because `optimize` always applied the declared order. The CLI without
  `--table-config` is unchanged too. `CompactionConfig` gains
  `sort_by_declared_order_if_any`, which `config_from_table_settings` sets for
  `none`. To keep the old behaviour for a table, remove its declared order;
  there is no `ordering` setting that asks for unordered.

- **`storage.gcs.default_location` and `GCSSettings.default_location` are
  removed** (#263). They set the location of buckets PyIceberg creates, and
  Zamboni never creates a bucket on any store; provisioning them is a DevOps
  task. The profile key was accepted but never passed on, so it already did
  nothing. A profile carrying it now fails at load and says so. A library
  caller passing `default_location=` gets a `TypeError`, and one constructing
  `GCSSettings` positionally loses a field before `extra`.
- **A boolean `ZAMBONI_*` variable must say true or false** (#263):
  `1`/`true`/`yes` or `0`/`false`/`no`, in any case. Anything else exits 2
  naming the variable, where it used to be read as false. That covers
  `ZAMBONI_SSL_INSECURE` and the new `ZAMBONI_S3_PATH_STYLE_ACCESS`. A
  misspelt `ZAMBONI_SSL_INSECURE=ture` used to mean "verify" without a word;
  it now stops the run, so a deployment carrying one fails until it is fixed.
- **`zamboni serve` now limits how long a table may run, and backs off a table
  that keeps failing** (#170, R7). A table still running after its reason's
  `table_timeout` is SIGKILLed: 6 h for `schedule`, `manual` and `reclaim`, 1 h
  for `event`, 2 h for `pressure`. So is one with no progress report for
  `stall_timeout`, 1 h. Both are reported as failures, `timed out ...` or
  `stalled ...`. Before, nothing limited a table, and a hung one held its
  worker until `serve` stopped. A table that fails 3 times in a row (outside
  exits 0, 2, 3 and 4) is quarantined: offers other than `manual` are refused
  for 1 h, doubling with each further failure up to 24 h. A deployment with a
  table that legitimately runs longer than its limit must raise it on
  `WorkerConfig.table_timeout`. Killing a table is safe: it commits nothing it
  had not already committed. Provisional, with the rest of the runtime.

### Added

- **The reference Lakehouse App's maintenance tier** (#171, epic #161), in
  [examples/lakehouse-app/](examples/lakehouse-app/README.md). Not shipped in
  the wheel: an application that embeds the runtime as
  [docs/maintenance-runtime.md](docs/maintenance-runtime.md) §9 says one must,
  run in CI so the contract is proven by something that runs. Its fleet comes
  from a warehouse registry in PostgreSQL, each change pushed through
  `update_fleet()`; its claim store, worker entries and request table each
  pass their `zamboni.conformance` suite against the dev stack's PostgreSQL.
  `ruff` and `mypy` now cover `examples/` too.
- **The reference Lakehouse App's web tier** (#172, epic #161):
  `python -m lakehouse_app.web`, a deliberately minimal dashboard that never
  imports `zamboni.runtime`. It registers warehouses and edits their schedules
  in the registry, writes "run now" as a request row and follows the run from
  waiting to finished, and shows the maintenance replicas, running tables,
  quarantine and run history from the rows the maintenance tier writes. When
  no replica has ticked for three scheduler sleeps, every page still renders,
  under "maintenance unavailable since ...".
- **The reference Lakehouse App's deployment** (#173, epic #161): one image
  for both tiers (`examples/lakehouse-app/Dockerfile`, Zamboni from this tree
  and its lock), a compose file that adds them to the dev stack, and two
  Kubernetes Deployments. The maintenance tier writes `zamboni serve`'s state
  file when `LAKEHOUSE_STATE_FILE` is set, so serve's probes work unchanged;
  its grace period is derived from the longest `TABLE_TIMEOUTS` limit, and
  each probe's timeout sits over the time measured in the image.
- **The reference Lakehouse App, end to end** (#174, completing epic #161):
  `tests/test_lakehouse_app_e2e.py` runs the app's compose stack on the dev
  stack and kills and degrades it -- two maintenance replicas sharing claims,
  "run now" starting on the reserved slot during a sweep, a worker SIGKILLed
  mid-table, the whole maintenance tier SIGKILLed under a running web tier --
  asserting what docs/maintenance-runtime.md §7.1 and §9 say happens. In CI's
  dev-stack job, and as `make test-lakehouse-app`.
- **Requests from another process** (#168, R9 of
  [docs/maintenance-runtime.md](docs/maintenance-runtime.md) §9.2). A web tier
  asks for "run now" or "drop with reclaim" by writing a row; the maintenance
  tier reads it through a `zamboni.requests.RequestSource`, passed as
  `MaintenanceRuntime(requests=[...])`. Each request is offered as it arrives
  (`manual` or `reclaim`, never debounced) and acknowledged with what became of
  it -- `offered`, `refused` (quarantined, or naming no table) or `unmapped`
  (a warehouse or table the fleet does not manage, never retried) -- for the
  row to record. A runtime that is stopping gives a request back unmarked. Each
  source's counters are in `state().events`. `LocalRequests` is an in-memory
  request table for one process.
  `zamboni.conformance.request_source_conformance` is the suite a source must
  pass: each request to one replica at a time, acknowledged once, and never
  lost to a nak or a replica that stopped. The PostgreSQL request table and
  state rows in §9.2 pass it, now exercised against PostgreSQL with two
  runtimes reading one table. **The reference `take` now locks one request
  per transaction, not 50**: a replica stopping partway through a batch
  rolled back the marks of requests it had already offered, and another
  replica offered them again. Provisional, with the rest of the runtime.
- **The maintenance runtime takes work by priority** (#165, R8 of
  [docs/maintenance-runtime.md](docs/maintenance-runtime.md) §3.4). A free
  worker takes `manual` and `reclaim` first, then `event` and `pressure`, then
  the schedule's sweep, oldest-maintained table first. An entry waiting
  `RuntimeSettings.priority_age_step` (2 h) rises one class, so a busy event
  stream cannot starve the sweep. `RuntimeSettings.reserved_high_slots` (1,
  capped at the worker count less one) keeps workers for `manual` and
  `reclaim` only, so an application's "run now" starts while every other
  worker is on the sweep. Pressure checks now count against the same workers
  rather than beside them. `zamboni serve` reserves none, since nothing in it
  offers that work yet. What a `serve` deployment sees is the new order: an
  event or pressure offer runs ahead of a queued sweep, and the sweep runs the
  tables maintained longest ago first.
  `CandidateQueue.get` is gone (`changed()` replaces it), and `run_workers`
  takes a `WorkerSlots`. Provisional, with the rest of the runtime.
- **`maintained_at` in `maintenance --json` and `health --json`** (#165): per
  table, when Zamboni last committed to it, or `null` for never;
  `MaintenanceReport.maintained_at` for a library caller. It costs a second
  metadata load only on a table where a stamping operation ran with `--yes`.
- **`zamboni serve --spill-budget-bytes N`**, or `ZAMBONI_SPILL_BUDGET_BYTES`
  (#205): the spill disk for the whole pod, divided equally between the
  workers as each one's `--max-temp-directory-bytes`, as memory already is.
  docs/devops.md §8 no longer has the operator divide the volume's `sizeLimit`
  by the worker count, or pin `--workers` so that count cannot change under
  the cap. `serve` refuses to start (exit 2) with a budget too small to give
  each worker a byte, or with a per-worker `ZAMBONI_MAX_TEMP_DIRECTORY_BYTES`
  beside it, which the budget would silently override. Without a budget,
  nothing changes. `WorkerContext.max_temp_directory_bytes` carries the share
  to an application's own entry; pressure checks get none, since they do not
  spill.
- **`--s3-path-style-access` / `--no-s3-path-style-access`**, or
  `ZAMBONI_S3_PATH_STYLE_ACCESS` (#263). Default on, as before: the bucket in
  the path. Off addresses the bucket as a host name, for a store that requires
  that.
- **The rest of docs/maintenance-runtime.md §7.1** (#170, R7):
  - A worker whose entry raised, or that exited outside 0, 2, 3 and 4, is
    retired rather than trusted with the next table.
  - A worker exits as soon as the runtime's process dies, so it never
    maintains a table whose claim nobody renews.
  - Workers run at `nice` 10 and `oom_score_adj` 900, so the kernel's OOM
    killer picks one of them rather than the runtime. Both are new
    `WorkerConfig` fields, and both only ever raise what a worker inherited.
  - `state()` and `serve`'s state file show each quarantined table, and
    observers get two new events, `quarantined` and `released`.
  - `OfferReceipt.quarantined` names the tables an offer was refused for.
  - `serve`'s capability check runs in a spawned process, never in the
    process hosting the runtime.
- **Pressure checks can build their catalog session the application's way**
  (#233). `WorkerConfig.health_entry` is to a pressure check what `entry` is
  to a table: a `module:function` taking the `PressureCheck` and returning
  the health record. The default, `zamboni.pool:run_health`, runs `zamboni
  health` as before. `zamboni.health.check_tables(catalog, tables,
  warehouse=...)` builds that record from any catalog — the CLI's `health` is
  now assembled from the same pieces — and `zamboni.conformance` gains
  `health_entry_conformance`. A health entry that raises or returns no record
  is a failed check, never "no table over". Provisional, with the rest of the
  runtime.
- **`zamboni serve --reserved-memory-bytes N --reserved-cpus N`** (#234), or
  `ZAMBONI_RESERVED_MEMORY_BYTES` and `ZAMBONI_RESERVED_CPUS`: memory and CPUs
  `serve` keeps back from the cgroup's limits before sizing its worker pool,
  for a container that runs something beside it. Default 0, so an existing
  `serve` plans the same pool. `serve` logs what it kept; a negative or
  malformed value is a usage error, exit 2. The variables are read after
  `.env` is loaded, so a value there arrives — which most `ZAMBONI_*` flag
  defaults do not yet manage (#252).
- **`maintain(progress=...)`: a long run says it is still working** (#232). A
  callable told a one-line note as each operation starts on each table and, on
  the local engine, as each compaction rewrite group starts — `observer` hears
  an operation only once it is over. An exception from it is logged once and
  never stops or fails the run. `zamboni serve`'s default worker entry now
  passes these notes to the runtime, which counts them in
  `ItemResult.progress_reports`; R7's stall timeout (#170) is to read them.
  `entry_conformance` gains a fifth check, that an entry reports at every
  operation (§7 rule 6). Provisional, with the rest of the runtime.
- **Worker entries: an application builds its own catalog session** (#169, R5
  of [docs/maintenance-runtime.md](docs/maintenance-runtime.md) §7). A worker
  now receives the pickled `WorkItem` and a `WorkerContext` (DuckDB threads and
  memory limit, scratch directory, profile and env paths, `progress(note)`)
  instead of a command line. It runs `WorkerConfig.entry`, a `module:function`
  returning the run record. The default, `zamboni.pool:run_table`, runs the same
  `zamboni maintenance <table>` line as before, so `serve` behaves as it did.
  `WorkItem.commit` is the runtime's consent, stamped by the pool on every item
  it sends. `zamboni.conformance.entry_conformance` checks an entry: importable
  in a spawned worker, previews without `commit`, returns a run record, leaks
  no secret. `plan_pool` and `size_pool` take `reserved_memory_bytes` and
  `reserved_cpus`, kept for the host process before the pool is sized.
  Provisional, with the rest of the runtime. An entry written for the old
  `WorkerConfig.entry` signature — an argv in, an exit code out — now fails
  every table with exit 1, a `TypeError` for its one argument.
- **Window schedules: "maintain me overnight, in my time zone"** (#164, R3 of
  [docs/maintenance-runtime.md](docs/maintenance-runtime.md) §4.2). A fleet
  warehouse may have `schedule: {window: {timezone, start_hour, end_hour,
  min_interval_hours}}` instead of a cron string. It fires when the window
  opens, and a table no worker has started by the time it closes waits for the
  next one. Daylight saving resolves a skipped hour forward and a repeated hour
  to its first occurrence. Spread is forward only. A window already open when
  `serve` starts fires at once. A table Zamboni maintained within
  `min_interval_hours` (default: the window's length) is reported `not due`,
  except for the operations an event merged into the run asked for.
  `maintain(min_interval=MinimumInterval(...))` and `zamboni maintenance
  --min-interval-hours H [--due-anyway OPS]` are the same check outside the
  service. `WindowSchedule`, `Firing` and `MinimumInterval` are exported;
  provisional, with the rest of the runtime.
- **`tzdata` is a dependency** (2.8 MB, pure data), so a window's zone resolves
  on an image with no zone database of its own.

- **`zamboni.runtime.MaintenanceRuntime`: the scheduler, event feeds, pressure
  checks, queue and worker pool of `zamboni serve`, as a library** (#162, R1 of
  [docs/maintenance-runtime.md](docs/maintenance-runtime.md)). An application
  can run the same runtime `serve` runs, on a thread of its own with
  `start_in_thread`, and drive it from any thread through `offer()`,
  `update_fleet()`, `state()` and `request_stop()`. `offer()` returns an
  `OfferReceipt` saying, per table, whether it was queued, merged into work
  already queued or running, or not in the warehouse's table config.
  `RuntimeHandle.stop(grace=…)` lets the tables in flight finish and returns
  `True`, or kills their workers once the grace has passed and returns `False`.
  `StaticFleet` is the fleet source for an application that pushes each fleet
  change itself. **Provisional**: this is new public API and may change before
  the release after this one. `zamboni serve`
  is now built on it and behaves as before, with one log line reworded: a
  second stop request logs `stop forced: killing in-flight workers`.
- **Two more reasons, and deadlines, for `MaintenanceRuntime.offer()`** (#163,
  R2). `manual` runs every operation, like a schedule; `reclaim` runs `expire`
  and `remove-orphans`. `offer(..., not_after=)` sets a deadline (time-zone
  aware, or the offer is refused): a table no worker has started by then is
  dropped and reported with exit 0 and `dropped="deadline"` rather than started
  late. Two offers for one table now run the **union** of their operations,
  under the later deadline or none. Provisional, with the rest of the runtime.
- **Observers, and a `state()` that carries everything the `serve` state file
  does** (#166, R6). `MaintenanceRuntime(observers=[…])` takes any object with
  some of `zamboni.observe.Observer`'s methods — `phase_changed`, `ticked`,
  `fired`, `offered`, `started`, `finished`, `fleet_changed`, `refused`,
  `pressure_checked` — and calls them on the runtime's loop. One that raises is
  logged and ignored; `handed_off(observer)` runs a slow one on its own thread,
  in order. `state()` now also returns the last error, the last refused fleet,
  each event source's counters and connection, and per warehouse the last
  firing, result, sweep and pressure check (`zamboni.runstate`). `zamboni
  serve`'s state file and run log are now two such observers. Provisional,
  with the rest of the runtime.
- **Per-table claims** (#167, R4). A table runs only while its runtime holds
  its claim in a `zamboni.claims.ClaimStore`, so runtimes sharing one store
  never maintain the same table at once — orphan removal on one could otherwise
  delete a compaction's uncommitted files on another.
  `MaintenanceRuntime(claims=…, settings=RuntimeSettings(claim_lease=…,
  claim_renew_every=…))`; the default is a `LocalClaimStore` of the runtime's
  own, which is what `zamboni serve` uses, so `serve` is still one replica. A
  table held elsewhere is dropped with exit 0 and `dropped="claimed
  elsewhere"`; a store that cannot answer fails it unstarted. A claim not
  renewed by two-thirds of its lease SIGKILLs that table's worker.
  `zamboni.conformance.claim_store_conformance` is the suite a store must pass;
  the PostgreSQL schema in docs/maintenance-runtime.md §6.1 passes it. The
  observer method `started` now also receives the table's claim. Provisional,
  with the rest of the runtime.

### Changed

- **`zamboni serve` re-runs a table when a schedule fires while an event-driven
  run of it is in flight** (#163). The schedule's offer used to be dropped
  because the table was busy, so `expire` and `remove-orphans`, which an
  event-driven run does not do, waited for the next firing. A table is now
  re-run afterwards whenever an offer asks for an operation the run in flight
  is not doing; a tick during a scheduled run, and a pressure check during any
  run, are still dropped.
- **The `serve` state file's `last_sweep` gains `dropped`**: the tables a firing asked
  for that were never started because their deadline passed. Always 0 until a
  schedule carries a window (R3); a table dropped this way is written to the run
  log as a run that did no work, with exit 0.
- **The `serve` state file is rewritten as things happen** (#166). It was
  written at each scheduler tick, up to a minute apart, so `busy` and the
  event-source counters could be that old; it is now also written when a
  schedule fires and when a table starts, from the runtime's `state()`. Its
  format is unchanged, checked byte for byte against a file the previous code
  wrote. Event-source status keeps being written while a stopping service
  drains, rather than ending at the stop request.
- **Every text file Zamboni reads or writes is UTF-8, whatever the locale**
  (#236). Fleet and table-config files, the profile, the state file, the run
  log, the pid file and the probe cache were opened in the locale's encoding,
  which on Windows is a code page rather than UTF-8. On Linux and macOS with a
  UTF-8 locale -- and under the C locale, which Python coerces to UTF-8 --
  nothing changes. A host whose locale is some other encoding (for example
  `ISO-8859-1`) now reads these files as UTF-8: a file there that holds
  non-ASCII text in that encoding must be re-saved as UTF-8.
- **Native Windows is checked statically** (#236), though still neither tested
  nor claimed. CI runs `mypy --platform win32`, and ruff's `PTH` and
  `PLW1514` rules; the suite runs with `PYTHONWARNDEFAULTENCODING=1` and fails
  on an `EncodingWarning` from Zamboni's code. The POSIX-only pieces are
  guarded, each with a stated Windows behaviour: `config-reload` refuses (no
  SIGHUP; `serve` polls), the `.env`/profile mode rule is skipped with a
  warning (Windows reports every file as group- and other-readable), `serve`'s
  stop signals and single-instance lock use `signal.signal` and `msvcrt`, and
  host RAM comes from psutil instead of `os.sysconf`. The user guide's
  "Where it runs" states the support level per platform.

### Fixed

- **A new worker's startup no longer counts against its first table's limits**
  (#272). The pool started a table's `table_timeout` and `stall_timeout` when
  it sent the job, and its comment said a new worker's spawn and imports were
  excluded. They were not. `send` returns once the job is buffered, and the
  worker imports its entry before reading it, which took 0.2 s on an idle
  4-CPU machine and 1.1–1.4 s with 16 busy processes on it. With the default
  limits that is noise. With the tests' 1-second limits on a loaded machine,
  it killed the worker before its entry ran, which is why three tests in
  `tests/test_worker_failures.py` flaked. Both clocks now start when the worker
  acknowledges the job. Before that, a new `WorkerConfig.startup_timeout`
  (default 5 min) is the only limit. A worker past it is killed and treated as
  one that died before receiving the table (#268): the table goes once to a
  new worker, and a second hang is the table's failure, reported as
  `worker did not start within …`.
- **A table whose worker died before receiving it is sent to a new worker**
  (#268). The pool replaced a worker that died between tables only when
  `is_alive()` said so, and on Linux a SIGKILLed worker whose other threads
  are still exiting -- the parent-death watcher, DuckDB's -- answers True
  until it can be reaped. A worker OOM-killed while idle, in that window, had
  the next table sent into its dying pipe, and that table was reported as
  `worker died (killed by signal 9)` and counted toward quarantine. A worker
  now acknowledges each table when it receives it; one that dies before
  acknowledging never had the table, which goes once more to a new worker. A
  worker that dies at startup no longer costs a table either. Only once: a
  second death is the table's failure, as is any death after the
  acknowledgement, and a table killed on purpose (a lost claim, a forced
  stop) is never resent.
- **A runtime loop that raises stops the runtime** (#170). `MaintenanceRuntime.run`
  gathered its loops, so when one raised the others kept running: a scheduler
  firing into a queue no worker took from, with the pool closed under it. Now
  the failure is logged and kept as `last_error`, the runtime stops as on any
  stop (tables in flight finish), and `run` re-raises it. The exception is a
  failed workers loop: nothing waits on its tables any more, so their workers
  are killed.
- **`storage.s3.path_style_access: false` in `zamboni.yml` is honoured**
  (#263). The profile accepted the key and never passed it on, so S3 was
  always addressed path-style. Profile values must now be true or false; any
  other value fails at load.
- **A `ZAMBONI_*` setting in `.env` now reaches its flag** (#252). Twenty
  flags, from `--trino-host` to `--max-temp-directory-bytes`, read their
  variable as an argparse default. That default is evaluated when the parser is
  built, before `.env` is loaded, so a value set only in `.env` was dropped
  without a word; the process environment worked. Each such flag now declares
  its variable, and every variable is read once `.env` is in place. Precedence
  is flag > process environment > `.env` > profile > built-in default. A value
  a flag would refuse exits 2 and names the variable, and so does a bad
  `ZAMBONI_CREDENTIAL_USE`. An empty value (`VAR=`) counts as unset, so
  `ZAMBONI_SSL_INSECURE=` no longer means "verify" over a profile that says
  `insecure: true`.
- **`storage.s3.region` in `zamboni.yml` is used.** `--s3-region` defaulted to
  `us-east-1` on the flag itself, so the profile's region was never read; with
  no flag, variable or profile value, it is still `us-east-1`. Found while
  fixing #252.
- **Against a remote-signing catalog, object-store requests no longer wait for
  each other's signatures** (#250). PyIceberg's `S3V4RestSigner` signs with a
  blocking HTTP call, and aiobotocore runs it inline on fsspec's one event-loop
  thread, which carries every S3 request in the process. Measured against a
  local stand-in whose sign endpoint takes 50 ms, one table per thread: about
  8 GETs a second whether 1, 8 or 20 threads issued them, on stock 0.12.0 with
  `zamboni.signer` and on the fork alike. The signer now runs on a daemon
  thread per call, at most ten at once, and the loop serves other requests
  meanwhile: 48–50 GETs a second with 8 threads and 67–71 with 20, on the fork
  and through `zamboni.signer` alike. A batch of requests waits on the loop
  rather than starting a thread each. A signing error still fails its request;
  an interrupt inside a signer fails only that request; a sign endpoint that
  never answers no longer keeps the process from exiting. Within one table this is the scan's read-ahead and PyIceberg's executor
  queueing behind one another; not measured end to end in Zamboni.
- **Tables signed through a remote-signing catalog share connections** (#250).
  Lakekeeper vends each table its own sign endpoint, so each table had its own
  S3 client, with its own connection pool, and its own signer, with its own
  HTTP session: two sockets per table held, 21 for 10 tables and 101 for 50,
  and new connections for each table a `serve` worker or a CLI run moved on to.
  Clients and signers stay per table, so each request is still signed through
  its own endpoint, but they now draw on one object-store connection pool,
  sized at botocore's per-client default plus PyIceberg's executor workers, and
  one signing session: 3 sockets for 10 or 50 tables. The pool relies on
  private aiobotocore names; where one is missing a warning is logged and each
  table keeps its own pool, as before. Checked on aiobotocore 3.5.0 and 3.9. A new probe, `s3_signing_overlaps`
  (shown by `zamboni doctor`), checks that a waiting signer leaves the loop
  free, and `zamboni.signer` stands down only where that and
  `s3_signer_registered_once` both hold, so fork tags before #250 get the
  mirror. Stored probe answers are re-probed once (cache schema 4). A client's
  sessions are read again under aiobotocore's `_sessions_lock`, so a request
  queued behind the client's close fails, as with stock aiobotocore, instead
  of opening a session nothing would close (#260). The fork carries all three
  fixes (`bug/s3_signer_blocks_event_loop`,
  `bug/signed_s3_filesystems_share_no_connections`,
  `bug/shared_pool_session_reads_sessions_before_lock`); the development pin
  moves to its tag `maintenance/2026-11-02`.
- **A remote-signing catalog no longer leaks three sockets per table in a
  long-lived process** (#246). The S3 signer fix (#51) kept each signed
  filesystem in fsspec's instance cache until exit. With it stayed the S3
  client, the signer, and through the signer the catalog's auth manager and
  HTTP session. A new catalog meant a new entry for every table it loaded, and
  a `serve` worker builds one catalog per table, for up to 50 tables before it
  is recycled. Measured with a keep-alive stand-in for the catalog, signer and
  store: 30 catalogs left 93 sockets open. Filesystems are now shared only
  while a table holds one and released after, and the same 30 catalogs,
  or 300, settle to one socket. A token refresh never grew the cache; the
  auth manager refreshes in place. The maintenance fork had the same leak and
  carries the same fix; the development pin moves to its tag
  `maintenance/2026-10-28.2`, which also brings in the fork's upsert conflict
  check (ELT-1271), a path Zamboni does not take.
- **The S3 signer fix decides whether to stand down by what PyIceberg does,
  not by a name it carries** (#245). `zamboni.signer` replaces PyIceberg's S3
  filesystem factory on builds that swap the request signer on a shared client
  (#51), and stood down wherever `pyiceberg.io.fsspec` had a function called
  `_signed_s3_filesystem`. A build carrying that name without a working fix
  would have kept the unsigned-request `403`s. A new behavioural probe,
  `s3_signer_registered_once` (shown by `zamboni doctor`), builds two
  filesystems with different sign endpoints, presigns through each without
  sending anything, and checks that each is signed by its own signer, also
  after s3fs recreates the client. If it cannot tell, the fix installs.
  Stored probe answers are re-probed once (cache schema 3).
- **`zamboni-demo`'s simulated merge-on-read deletes commit on the current
  maintenance fork** (#240). `zamboni.testing`, which the demo and the tests
  use to register position delete files, committed them through PyIceberg's
  append producer. The fork refuses that since `1a47312b` (`ValueError: An
  append cannot add POSITION_DELETES files`), as Java's `AppendFiles` does,
  because an incremental reader treats an append as pure growth and never
  applies its deletes. It commits through `_OverwriteFiles` now, still
  labelled `delete` and still into a delete manifest; the table it builds is
  unchanged. Not reachable from the maintenance verbs, which never write
  delete files.
- **On stock PyIceberg 0.12.0, a compaction no longer loses to an unrelated
  concurrent append** (#239). ZMBNI-79 moved "a rewrite ignores an append it
  never touched" into the maintenance fork and removed Zamboni's own guard, so
  a `pip install` -- which resolves stock PyIceberg -- refused any compaction
  whose commit raced an append to *any* partition, as `ValidationException:
  Added data files were found matching the filter`, exit 3. No data was at
  risk; the work was thrown away. `_ReplaceFiles._validate_concurrency` now
  carries the fork's behaviour as a fallback, gated on a new behavioural probe
  (`rewrite_ignores_unrelated_append`, shown by `zamboni doctor`) so it stands
  down wherever the library already behaves. A writer that replaced or
  deleted one of the compaction's own files is still refused on every build.
  `snapshot_operation="overwrite"` uses PyIceberg's stock producer and does not
  get the fallback.
- **`zamboni serve` and `config-reload` work on macOS** (#235). The service's
  startup, readiness and liveness probes tested `/proc/<pid>`, and
  `config-reload` read `/proc/<pid>/cmdline`; macOS has no `/proc`, so every
  probe said "not running" and every reload was refused. Both now ask
  [psutil](https://pypi.org/project/psutil/), a new base dependency (580 KB,
  no dependencies of its own, wheels for glibc and musl Linux, macOS and
  Windows). `config-reload` also refuses a zamboni process that started more
  than 2 s after the pid file was written -- the number reused by a *second*
  zamboni, which the command-line check alone let through -- and reports a
  process owned by another user as a refusal (exit 2) instead of a traceback.
  The pid file is unchanged: one pid on one line, and the file's mtime is the
  write time. CI now runs the suite on macOS too (`test-macos`).

## [0.7.0] - 2026-10-18

### BREAKING

- **`table-config.json` now holds the newest partitions by default** (#216).
  `skip_partitions_newer_than_windows` was documented, and defaulted in the CLI
  and library, as `1`, but a table-config that left the key out parsed it as
  `null`, so no partition was held. After upgrading, compaction stops rewriting
  each temporal table's open window and the one before it (today and yesterday on
  a day-partitioned table) until they leave the hold, and a loader writing into
  them stops paying for rewritten files. To keep the old behaviour, set
  `"skip_partitions_newer_than_windows": null` in `defaults` or in a table's
  block. Unpartitioned tables, and tables partitioned only on `identity`,
  `bucket` or `truncate`, are unaffected.
- **`defaults.min_input_files` now reaches every table** (#216). It was
  compared against the built-in `2` per table and ignored whenever a table had a
  block of its own, which in a config is every table. A fleet that set it now
  gets that threshold: partitions below it are skipped, and above it compacted.
- **Every `table-config.json` key is inherited from `defaults` by presence, at
  every depth** (#216, #220). A key a table's block contains wins whatever its
  value -- `null`, `false`, `[]` or the built-in value; a key it leaves out comes
  from `defaults`, then from the built-in. Objects merge key by key; lists, and
  `ordering`, replace whole. Before, the sizing keys and every section were
  compared with the built-in, so: setting one `retention` key dropped the rest of
  `defaults.retention`; `"partition": []` and `"ordering": {"mode": "none"}` could
  not override `defaults`; a table's `null` could not override a `defaults`
  value; `defaults.min_input_files` reached no table with a block of its own; and
  a `defaults` block that mentioned anything lost the built-in day-to-month
  evolution rule. See `docs/table-config.md#inheritance`.

  **What a nightly run deletes can change.** A table whose block set any
  `retention` key used to take the *built-in* value for every retention key it
  left out -- including the other operations' (a table setting only
  `expire_snapshots.min_snapshots_to_keep` got a 3-day `remove_orphan_files`
  age, not `defaults`' 14). It now takes `defaults.retention`'s. Where
  `defaults.retention` is shorter than the built-in, such a table now expires
  snapshots and removes orphan files sooner; where longer, later. Before
  upgrading, run `zamboni table-config summary` and look at each retention value
  marked `(defaults)`.

  **What to do:** a block that spells out a section now overrides `defaults`
  with every key it writes. Files from earlier `zamboni from-catalog` and
  `table-config generate` runs wrote every table's `retention` and
  `partition_evolution` in full, so each table would stop following
  `defaults.retention` -- regenerate them. `generate` now writes each table as
  its partition alone. Validation runs on each table's merged settings rather
  than on its block alone.

  Library: a `TableSettings` built in code has no record of what was left out,
  so it counts as setting every key; build a sparse block with
  `TableSettings.from_dict({...})`. `TableConfig.source_of()` says which block a
  value came from, and `zamboni table-config summary` marks every value with it
  (it now also prints each table's compaction settings).

### Added

- **`maintain(should_stop=…)` stops a run part way and returns what it
  completed** (#201, asked for in ELT-605). The callable is asked before each
  table, before each operation and, on the local engine, between compaction's
  rewrite groups; never inside a commit. A stopped run's report carries every
  completed outcome plus `report.stopped` (`Stopped`: the reason, and each table
  and operation never started; also under `"stopped"` in `as_dict()`). A stop
  does not change `exit_code`, and work never started is not counted.
  Compaction stopped between groups commits the groups it already rewrote, marked
  unfinished so the next run compacts the rest; its result gains
  `groups_not_reached`. Once compaction has committed on a table, a stop waits
  for that table's `remove-dangling-deletes` and `rewrite-manifests`, which
  clean up after it. See the user guide, "Stopping a run part way".
- **An exception from `maintain(observer=…)` now stops the run instead of
  escaping it** (#201). Raising from the observer was the only way to stop a run,
  and it discarded every outcome collected so far. It still stops the run, is
  logged, and the report is returned with `stopped.reason` naming the exception.
  A caller that relied on the exception propagating no longer sees it.
  `TableCompactor.execute` gains a `should_stop` keyword, which `maintain()`
  passes: a subclass overriding `execute` must accept it.

### Fixed

- **A partition held by `skip_partitions_newer_than_windows` could be left
  uncompacted forever** (ZMBNI-196; every release since the skip shipped in
  #108). `maintenance` skips `compact`, `rewrite-manifests` and
  `remove-dangling-deletes` when nothing has been written since the newest
  `zamboni.operation` stamp, and it read that stamp as "compaction finished". A
  hold is released by the clock, not by a write. So once compaction held a
  partition and any later commit stamped the table (normally
  `rewrite-manifests`, which runs afterwards), every later run skipped the
  partition until someone wrote again. On a table whose writes had stopped, that
  was never. Each commit in a run where compaction did not finish now carries
  `zamboni.compact.incomplete`, naming what was left: held partitions, groups a
  `partial_progress` run never reached, or a refusal or failure. `compact` is
  not skipped while the newest stamp carries it, `--only-changed-partitions`
  considers every partition, and `zamboni health` reports the table due. Stamps
  written by earlier releases read as finished, as before. Reading them
  otherwise would re-plan every quiet table on every run, because a run with
  nothing to do commits nothing that could replace the old stamp. The other two
  operations skip exactly as before, except in a run whose compaction commits:
  `remove-dangling-deletes` and `rewrite-manifests` then run after it rather than
  being skipped by a check made before it wrote (#201).

## [0.6.1] - 2026-10-16

### Fixed

- **A plain `pip install iceberg-zamboni` could not compact** (ZMBNI-213; 0.5.1
  and 0.6.0 behave the same). Two of the safety probes build a table on a
  SQLite catalog to observe what the installed PyIceberg does, and that needs
  SQLAlchemy, which only the `sql` extra installed. Without it the probes could
  not run, and a build that cannot be observed is assumed unsafe. So
  `zamboni doctor` reported `usable: False`, and compact, rewrite-manifests and
  remove-dangling-deletes refused with exit 3. The reason given never mentioned
  the extra, and the README's quickstart installs with no extras. SQLAlchemy is
  now a base dependency, through `pyiceberg[sql-sqlite]`. A no-extras install
  grows from 322 MB to 352 MB (measured). The `sql` extra still exists and
  installs the same thing, so existing install lines are unaffected.

  **One cost: Zamboni no longer installs into an Airflow 2 interpreter.**
  Airflow 2.10.5 requires `sqlalchemy<2.0` and PyIceberg's SQL catalog requires
  2.x, so an in-process `@task` install that resolved against a REST catalog
  before now fails to resolve. Run it as a `BashOperator` from its own venv
  instead, which docs/user_guide.md already preferred. Airflow 3
  (`apache-airflow-core` 3.3.2, `sqlalchemy>=2.0.50`) is unaffected.

  When a probe cannot run, for whatever reason, `doctor` now says why, for
  example "sqlalchemy is not installed". It no longer reports that the build
  "prunes manifests … incorrectly" when nothing was observed. Such an answer is
  also no longer cached. The cache key covers only PyIceberg and Zamboni, so a
  stored "unknown, assume unsafe" outlived installing the missing module, and
  compaction kept refusing until one of those two packages changed.

## [0.6.0] - 2026-10-16

### Added

- **The refusals an operation raises are public** (ZMBNI-199, asked for by IWS
  as ELT-604). `maintain()` turns each into an exit code, but a caller driving
  `get_maintainer()` or `SnapshotExpirer` / `OrphanCleaner` directly met
  `ExpiryAborted` and `OrphanCleanupAborted` raw and had to import them from
  `zamboni.expire` and `zamboni.orphans`. Both are now exported, under a new
  exported base, `MaintenanceAborted`: catch it for exit 4, a safety check that
  refused with nothing deleted. They remain `RuntimeError`s, so existing
  handlers still catch them. `WorkspaceUnavailable` and
  `StorageCredentialsRequired`, which `maintain()` reports as exit 2, are
  exported too. A test reads `maintain()`'s exception handling from the source
  and fails if any Zamboni exception it maps to an exit code is not public.

- **A cap on DuckDB's spill** (ZMBNI-186; IWS ELT-1041):
  `--max-temp-directory-bytes`, `ZAMBONI_MAX_TEMP_DIRECTORY_BYTES`, and
  `CompactionConfig.max_temp_directory_bytes`. DuckDB limits its spill to 90% of
  the free disk it can see. On Kubernetes that is the node's disk, not the spill
  `emptyDir`'s `sizeLimit`, so one large sorted rewrite could get the pod
  evicted, along with every table in flight and, in IWS, the API the pod also
  serves. With the cap, that rewrite raises the new, exported
  `SpillLimitExceeded`, which `maintain()` reports as exit 3. Nothing is
  committed for the group, and the next table runs. Unset by default, so nothing
  changes until you set it. The cap is per worker process; docs/devops.md §8
  says how to size it. Deliberately not a table-config key: it belongs to the
  pod, not the table.

- **`CatalogSession.from_catalog` takes `storage=` and `credential_use=`**
  (ZMBNI-200, asked for by IWS). An integrator with its own catalog *and* its
  own object-store credentials could not use `from_catalog`, so it built the
  dataclass around a bare `duckdb.connect()`. That connection never received
  `SET threads`, so it took a thread per core, beside whatever else the process
  serves, and the session's `threads=4` described a connection nobody had
  configured. `for_lakekeeper` and `for_local` now build through
  `from_catalog`, so it is the one place a session's connection is set up. A
  test checks that each constructor's `table()` behaves as the `storage` and
  `credential_use` fields say. The `CatalogSession` docstring says that direct
  construction configures nothing. IWS can drop its hand-built connection.

- **The event feed** behind `zamboni serve`'s write-completed path (ZMBNI-124),
  in `zamboni.events.feed`: an `EventSource` protocol for any transport, and an
  `EventFeed` that parses, maps by warehouse name, deduplicates on
  `(warehouse, table, snapshot_id)`, debounces per table (5 min quiet, 30 min
  cap) and offers with `reason=event`. Every handled message is acknowledged
  once; a malformed one is not redelivered. The service's state file counts each
  source's messages, and readiness fails while a configured source is
  disconnected -- liveness never does. Imports no engine module and no
  transport, so a transport and the forthcoming maintenance runtime reuse it.

- **NATS for `zamboni serve`** (ZMBNI-124): a `nats:` block in `zamboni.yml`, or
  `ZAMBONI_NATS_*` per key (env.sample lists them), makes the service consume
  `write.completed` events and bring a written table's write-driven maintenance
  forward. Needs the new **`nats` extra** (nats-py); without it a `nats:` block is
  exit 2 at start, and without a block nothing changes. `jetstream: auto` uses
  JetStream when the account has it (durable pull consumer, at-least-once) and
  core NATS otherwise (at-most-once). With no stream capturing the subject, one
  is created: `zamboni_<subject>`, kept 7 days. A broker that is down or goes
  away is retried forever: the schedule keeps running, liveness holds, readiness
  fails within a second. A password or token under `nats:` makes the profile a
  credential file (`chmod 600`). A server URL carrying credentials
  (`nats://user:pw@host`, or `user:pw@host`, which nats-py reads the same way)
  is refused, exit 2: a URL is what gets logged and shown, and the mode rule
  cannot see a secret inside one (ZMBNI-194, found by the release's security
  review). The library surface is `zamboni.events.nats`.
  See docs/devops.md §8, "Events from NATS".

- **Each release is also a GitHub release, carrying the wheel, the sdist and
  the JSON Schemas** (ZMBNI-183). The distributions are the files uploaded to
  PyPI, which stays the install path. `src/zamboni/zamboni-write-completed_spec.json`
  and `src/zamboni/zamboni-table-config_spec.json` are fetchable from the
  repository at any tag and attached to every release, so a producer that may
  not depend on this package can vendor the contract it is tested against.
  Moving or renaming either file is now a breaking change (docs/releasing.md
  §1). This is the first release with a GitHub release at all; its notes are
  the tag message.

- **Delete pressure for `zamboni serve`** (ZMBNI-175): every 15 minutes the
  service checks each warehouse's merge-on-read tables and offers any over a
  threshold with reason `pressure`, which runs `compact` and
  `remove-dangling-deletes` between schedules. **On by default** at 10 delete
  files, 0.10 delete files per data file, or 0.15 position-deleted rows per
  row -- chosen starting values, not measurements. Set or switch them off with
  a `pressure:` block in the fleet file, fleet-wide or per warehouse, per key.
  A table with equality deletes is never offered, since compaction refuses it.
  `service-status` shows each warehouse's last check. See docs/devops.md §8,
  "Delete pressure".

- **`zamboni health --table-config FILE`** checks every table the config lists
  when no table is named, and **`--json PATH`** appends one record per check
  with each table's signals, or the error for a table it could not read. One
  unreadable table does not stop the rest; it makes the exit code 1. The
  pressure check runs exactly this in a worker.

- **`zamboni serve --metrics otel`** reports the `write.completed` consumer
  through OpenTelemetry (ZMBNI-181): `messaging.client.consumed.messages` and
  `messaging.process.duration` from the messaging semantic conventions, each
  with `zamboni.event.outcome` (pending, coalesced, duplicate, unmapped,
  rejected, error), and `zamboni.events.offered`. Configured and exported as
  `maintenance --metrics otel` is. Reports the consumer, not table runs. Without
  the flag the service imports no OpenTelemetry module. The `messaging.*` names
  are still Development upstream and may move. The feed's telemetry is a
  `FeedObserver` it is handed, so `zamboni.events.feed` stays telemetry-free.

- **NATS in the dev stack**, JetStream enabled, on port 4232. Existing
  `dev-stack/.env` files need `NATS_PORT` and `NATS_VERSION` from `.env.sample`.
  The stack's Lakekeeper publishes its own events there too, on
  `lakekeeper.events`, and now waits for NATS to be healthy: it will not start
  without it.

- **What the docs say about Lakekeeper's own events is checked** (ZMBNI-182),
  against its v0.13.1 source and live events, with a captured `updateTable`
  kept as a test fixture so an upgrade that changes them fails a test. Every
  claim held: structured-mode CloudEvents 1.0, a camelCase `updateTable` per
  committed request, a fresh UUIDv7 id, at-most-once. The docs now also say
  where the loss is, measured with `scripts/lakekeeper-event-loss.py`: none
  with NATS up, buffered through a short outage, dropped past ~3,048 events
  of outage -- and, on core NATS, everything published while a consumer is
  not connected. docs/event-driven-maintenance.md §5.

- **`maintenance --operations OP[,OP...]`** runs only those operations, of the
  ones the profile enables -- it narrows, never widens, so a run can never
  re-enable an operation DevOps switched off. The runbook order is kept. An
  unknown name is a usage error (exit 2). `zamboni serve` uses it: a table
  offered because of a write (ZMBNI-124) runs only `compact`,
  `rewrite-manifests` and `remove-dangling-deletes`, and the schedule still
  runs everything. A write reported while its table is being maintained re-runs
  that table once when it finishes.

- **The `write.completed` contract, version 1.0** (ZMBNI-123):
  [docs/write-completed.md](docs/write-completed.md), and its JSON Schema as
  `zamboni.get_write_completed_spec()`. What an Iceberg writer emits once per
  table when it has finished with it for a run -- CloudEvents 1.0,
  structured-mode JSON, `type: writeCompleted`, a deterministic `id`, and a
  payload identifying the table by warehouse name, namespace (a list) and table.
  `zamboni.events` parses and validates it and maps it to a managed table.
  Versioned `major.minor`; a minor version only adds optional fields, and a
  consumer ignores fields it does not know. The schema is generated from the
  code, and tests keep the schema, the parser and the document in agreement.
  Nothing consumes events yet; that is ZMBNI-124.

- **The fleet file** — `zamboni.fleet.FleetConfig`, the configuration the
  forthcoming `zamboni serve` reads (ZMBNI-118): warehouses, a cron schedule
  each, and each warehouse's `table-config.json` either by path or inline. YAML
  or JSON. Nothing reads it yet; it lands first so the scheduler has a validated
  object to be built against.

  Keys are allow-listed, a credential is refused by name (the file is defined as
  holding none) and inside a warehouse's `uri` (ZMBNI-194), and validation runs on construction so a fleet built in code is
  held to the same rules as one loaded from disk. **An empty fleet is refused**,
  because the file is generated and a generator that fails open would otherwise
  stop every warehouse's maintenance on reload. Schedules are crontab(5)
  five-field expressions evaluated in **UTC**; one that can never fire, such as
  `0 0 30 2 *`, is refused.

- **The scheduler and candidate queue** behind the forthcoming `zamboni serve`
  (ZMBNI-120), in `zamboni.scheduler`. Internal: not exported, and nothing runs
  it yet. A per-warehouse cron tick offers every table to a queue that
  coalesces per table and refuses one already in flight; whether a table needs
  work is still decided only by `maintain()`'s due-check, so no scheduling path
  can bypass it. A reason it does not declare is refused where it enters and
  again where a worker's command line is built, rather than read as "every
  operation", which would have included `expire` and `remove-orphans`
  (ZMBNI-195, found by the release's security review).

- **`zamboni serve`** — maintain a fleet from a fleet file on its own schedule,
  with no crontab (ZMBNI-122, completing phase 4 of event-driven maintenance).
  Per-warehouse cron schedules, spread by default; a bounded pool of worker
  processes sized from the cgroup; the fleet file reloaded on change or SIGHUP.
  Each table runs what `zamboni maintenance <table>` would. **Previews unless
  `--yes`**, as everywhere else. SIGTERM stops intake and lets tables in flight
  finish; a second SIGTERM stops them too. `--json` writes per-table run records
  `zamboni runs` reads. Single replica: there is no claim protocol, and the
  documented manifest says `replicas: 1` and `strategy: Recreate`.

- **`zamboni service-status [--probe liveness|readiness|startup]`** — the
  service's state file, or an exit 0/1 answer for a Kubernetes exec probe.
  Liveness checks only that the scheduler loop ticked. It answers in ~0.2 s,
  inside Kubernetes' 1 s exec-probe default; devops.md §8 still sets
  `timeoutSeconds: 10` as margin.

- `config-reload`'s `--pid-file` now defaults to the path `serve` writes,
  `$ZAMBONI_ROOT/run/serve.pid`.

- **`--duckdb-memory-limit-bytes`** on every catalog-connected verb: DuckDB's
  memory limit for the run (ZMBNI-147). Unset, DuckDB keeps its own default
  exactly as before — 80% of what it detects, which is the process's own cgroup
  limit if it has one and host RAM if the limit is only on a parent cgroup
  (measured, DuckDB 1.5.5; see the user guide's memory section). The worker
  pool now sets it per worker from the same plan that sizes the pool, so N
  workers no longer each plan for most of the machine.

- **`zamboni config-reload --pid-file PATH`** — send SIGHUP to a running
  `zamboni serve` so it reloads its fleet file now (ZMBNI-119). Exit 2, and no
  signal sent, when the pid file is missing, stale, or names a process that is
  not zamboni. The reload itself (`zamboni.reload`, internal) polls the fleet
  file and its table configs every 30 s, adopts a change only once it has
  settled across two polls, and keeps the running config when the new file is
  invalid.

- **`--threads`** on every catalog-connected verb: DuckDB's thread count for
  the run, default 4 as before. The service sets it per worker so N workers
  share the CPUs instead of each assuming the machine.

- **The worker pool** behind the forthcoming `zamboni serve` (ZMBNI-121), in
  `zamboni.pool`. Internal: not exported, and nothing runs it yet. Long-lived
  spawned workers each run `zamboni maintenance <table>` in-process, so a worker
  dying loses one table, not the pool. Sized from the cgroup's CPU quota and
  memory limit rather than `os.cpu_count()`.

- **Scheduled firings are spread across a window by default** (ZMBNI-144). A
  firing moves by up to ±`RANDOM_PCT` (5%) of the gap to the next, capped at
  ±`RANDOM_LIMIT_MINUTES` (30): a daily 02:00 lands between 01:30 and 02:30,
  with a fresh offset each night. `random: false` in the fleet file, fleet-wide
  or per warehouse, or `CronSchedule(expression, random=False)`, fires on the
  exact minute. Nothing has shipped that fired on the exact minute, so this
  changes no existing schedule. `devops.md` §1 shows the crontab equivalent.

- **Compaction can restrict itself to the partitions that changed since the last
  maintenance** — `--only-changed-partitions`, or
  `CompactionConfig(only_changed_partitions=True)`. **Off by default**: the
  saving is real but unmeasured on a production fleet, and a default that
  narrows what gets compacted surfaces months later as a table nobody noticed
  going unmaintained.

  It composes with `skip_partitions_newer_than_windows` rather than replacing
  it: changed-since-watermark selects, the recency floor subtracts, and a
  partition that is both changed and still hot is correctly left alone.

  The set comes from metadata, never a data file. Where the table sets
  `write.summary.partition-limit` the partition paths are read straight out of
  the snapshot summaries and no manifest is opened; otherwise it reads the
  manifests *added by* the snapshots since the watermark — a small subset, not
  a whole-table walk. PyIceberg's default for that property is `0`, so the cheap
  path is real but opt-in.

  **Where the set cannot be derived, every candidate is considered as before** —
  an unpartitioned table, one never maintained, a watermark that aged out, or
  any metadata trouble. Unknown is not the empty set.

  **Compaction only, as a correctness rule.** `remove-orphans` subtracts a
  reachable set from a storage listing and §6.6's completeness invariant needs
  that listing whole; `expire` answers to the clock rather than to writes. Both
  now say so in the code. (ZMBNI-125, ZMBNI-126)

- **`zamboni health`, and the API behind it: is this table due for maintenance,
  and why.** `table_health()` and `maintenance_watermark()` read a table's
  layout signals and its last-maintenance mark from **one metadata load** — no
  manifests, no storage listing. Measured on the dev stack: 20–38 ms against
  ~400 ms to profile and ~2,035 ms for a full orphan scan, and 0.018 ms once the
  table is loaded. Cheap enough to ask about every table in a fleet before doing
  any work, which is the point.

  The watermark comes from the `zamboni.operation` stamp Zamboni already writes
  into every snapshot it commits, so maintenance history lives **in the table** —
  no sidecar store to lose on a redeploy, and a fleet can be maintained tomorrow
  by a different host than maintained it today.

  **It says what it cannot see.** Three of the six signals in the runbook need
  the manifests and one needs a storage listing, so `TableHealth.unseen` names
  them and which tier answers them — "no problems found" and "no problems
  visible from here" are different claims. Metadata also supplies two signals the
  runbook did not have, snapshots retained and metadata-log entries, both expiry
  pressure; they are now runbook rows.

  `--exit-code` makes the verb exit 0 when due and 1 when not, for scripting.
  Opt-in, following `git diff --exit-code` and for its reason: a diagnostic that
  exits non-zero by default fails a CI job for reporting good news.
  (ZMBNI-113, ZMBNI-114, ZMBNI-115)

- **Every run reports how much of it had anything to act on.**
  `MaintenanceReport.counters` carries `considered`, `skipped`, `maintained`,
  `failed` and `skip_rate`, they reconcile, and `zamboni maintenance` prints the
  line unconditionally — including on a run where nothing was skipped, because a
  number that only appears on the nights something happened cannot be compared
  with anything.

  The unit is one **operation on one table**, not one table. A per-table count of
  "did nothing" would read zero forever: `expire` and `remove-orphans` answer to
  the clock and `apply-properties` to the config file, so all three run on every
  table every time. A blocked or aborted operation counts as `failed`, never as
  `skipped`, so a broken table cannot inflate the figure. `report.warehouse`
  labels the aggregate for a fleet collecting counters from many runs.
  (ZMBNI-117)

- **The run's figures can leave the machine: `maintenance --json PATH`, and
  `zamboni runs` to read them back.** One JSON object per run, appended, with
  the counters, the per-operation outcomes, the exit code, the start and end
  times in UTC and the three versions that produced it. `zamboni runs
  /var/log/zamboni` aggregates a directory of them into the fleet view, broken
  down per warehouse.

  Phase 2 made every run report its economics; nothing carried that number off
  the box. `MaintenanceReport.as_dict()` reached a *library* caller, so the
  deployment DevOps actually uses — cron calling the CLI — could only be
  collected by regexing sentences that `describe()` declares unstable. That is
  why the phase-2 gate had no way to be answered.

  **A telemetry fault is not a maintenance fault**: a bad path or a full disk is
  reported on stderr and the exit code stays the maintenance exit code. A run
  that did its work and exits non-zero over a missing log directory teaches an
  operator to distrust the exit code. `zamboni runs` likewise exits 0 whatever
  it finds, because a report that exits non-zero for telling you bad news gets
  wrapped in `|| true`; the exception is finding no logs at all, which is exit 2
  because a path matching nothing is usually a typo. Unreadable records — the
  night the box rebooted mid-write — are counted and reported, never raised on.
  (ZMBNI-133)

- **OpenTelemetry, and `maintenance --metrics` to reach any of it from a cron
  line.** `--metrics log|catalog|otel`, repeatable; default none.
  `zamboni.otel.OTelReporter` mirrors Iceberg's counter names under `iceberg.`
  with hyphens turned to underscores, because there is no OpenTelemetry
  semantic convention for Iceberg. Where OTel has a rule it wins: durations are
  seconds in a histogram, units are UCUM in the unit field and never in the name
  (`By`, not `bytes`).

  **`opentelemetry-api` is now a base dependency, and the SDK is not.** With no
  SDK configured every instrument is a proxy and every add is a no-op, which is
  what OTel prescribes for a library and means an integrator who has configured
  an SDK gets Zamboni's telemetry with no adapter. `iceberg-zamboni[otel]` adds
  an SDK and an OTLP exporter for a deployment that has none, and with it the
  CLI configures the SDK from OpenTelemetry's own `OTEL_*` variables -- set in
  the process environment, not `.env` -- and flushes when the run ends, so a
  cron run exports. Without that step an installed SDK configured nothing and
  `--metrics otel` discarded everything (ZMBNI-188, found before release). An
  unreachable collector delays the exit by up to `OTEL_EXPORTER_OTLP_TIMEOUT`
  and never changes the exit code.

  This is a deliberate exception to the rule stated beside the `cloud` extra —
  a dependency belongs in the base install when its absence stops the tool doing
  its job — and it was measured before being taken: 304 KB of pure Python, **no
  new transitive dependency**, and 0.19 µs per counter add with no SDK. The
  34–50 ms import is not paid either: `opentelemetry` is imported by
  `zamboni.otel`, and nothing imports that module unless an OTel reporter is
  constructed. `OTelReporter` is deliberately absent from `zamboni.__all__` for
  the same reason. (ZMBNI-129)

- **`ReclaimReport` is `NoCommitReport`** (and `reclaim_report` /
  `reclaim_metrics` are `no_commit_report` / `no_commit_metrics`). The type was
  named for the three operations that never commit a snapshot, but it carries
  **any** operation that committed nothing — and the other three qualify
  whenever they find nothing to do, so a `remove-dangling-deletes` run on a
  table with none produced one. A name describing three of six cases reads fine
  until somebody filters on it; the wire `report-type` was
  `zamboni-reclaim-report` and is now `zamboni-no-commit-report`, and the OTel
  duration histogram is `zamboni.operation.duration`.

  Renamed rather than documented around because it is unreleased, so there is no
  compatibility promise in the way. (ZMBNI-136)

- **A reporter seam, copying Iceberg's own: one method, `report(MetricsReport)`.**
  `maintain(..., reporter=…)` emits an Iceberg `CommitReport` per snapshot
  committed and a `NoCommitReport` for the three operations that commit none.
  `NoopReporter` is the default, so telemetry is opt-in and a deployment that
  wants none pays for none.

  Destinations: `RestMetricsReporter` posts to the catalog's metrics endpoint —
  what Java does by default, so a Lakekeeper already receiving commit metrics
  from Java Spark jobs starts receiving them from Zamboni in the same shape —
  plus `LoggingReporter` (one JSON line, for a cron box with a log shipper),
  `CollectingReporter` (for an embedded integrator with its own pipeline) and
  `MultiReporter`. `reporter_for(catalog)` picks what suits a catalog.

  **A reporter can never fail a run.** Anything one raises is logged and
  swallowed and the exit code stays the maintenance exit code; one failing
  reporter does not cost you the others. A catalog answering 404/405/501
  disables the REST reporter for the rest of the run rather than warning once
  per table across a fleet — metrics reporting is optional in the REST spec.

  Uses `RestCatalog._session`, now inventoried in
  [docs/pyiceberg-private-api.md](docs/pyiceberg-private-api.md) §2.6: PyIceberg
  has no metrics endpoint at all, so there is no public way to make an
  authenticated request to a catalog it is already talking to. The whole class
  deletes when upstream implements it. (ZMBNI-128)

- **Iceberg's own `CommitReport`, built from the snapshots Zamboni commits.**
  `commit_reports(result, snapshots)` returns one per snapshot, using the counter
  names `CommitMetricsResult` defines — unprefixed, because they are Iceberg's.
  `CounterResult` and `TimerResult` are the spec's primitives, and
  `no_commit_metrics()` expresses `expire` / `remove-orphans` / `apply-properties`
  in them, since those commit no snapshot and Iceberg defines no report for them.

  Nothing is emitted anywhere yet: this is the report *currency*, and where the
  reports go is the reporter seam. PyIceberg implements none of Iceberg's metrics
  standard (verified against 0.12.0; upstream `iceberg-python#847`), so a Java
  Spark job reports commit metrics through Lakekeeper by default and everything
  on this stack is silent.

  **Built from the snapshot summary, as Java does**, rather than from Zamboni's
  own counters — otherwise the numbers would agree with Iceberg's only by
  coincidence. PyIceberg writes Java's summary keys, so the mapping is total, but
  **nine of the twenty-four counters are renamed** on the way to a metric name
  (`deleted-data-files` → `removed-data-files`, three `-size` → `-size-bytes`,
  and four that swap "position" for "positional"). The manifest counters are the
  one real gap: Java fills them from summary properties PyIceberg does not write,
  so Zamboni's rewriter supplies its own.

  `operation` carries Iceberg's snapshot operation, not Zamboni's verb, which
  goes in the report's free-form `metadata`. One Zamboni operation can be several
  Iceberg commits — compaction commits one snapshot per rewrite group — so
  `total-duration` is attached only when there was exactly one, and `attempts` is
  never set, because PyIceberg retries internally without surfacing a count and a
  hardcoded `1` would be a measurement nobody took. (ZMBNI-127)

- **The production feedback loop is written down and owned** — a design section
  in [docs/event-driven-maintenance.md](docs/event-driven-maintenance.md) for
  how a figure gets from a run back to a decision under each of the three
  deployment models, and [docs/devops.md](docs/devops.md) §7 for the monthly
  review that acts on it: owner, cadence, procedure, and a log with its first
  (clearly-labelled, non-production) baseline row.

  It also carries the decision record the event-driven initiative is waiting on,
  including the thing easiest to get wrong about it: phases 1–2 already capture
  the whole "no input at all" saving without event plumbing, so a large skip
  share is **not** on its own an argument for building more. Nothing enforces
  the cadence — that was a deliberate choice, and §7 says so where a reader will
  see it. (ZMBNI-134)

- **`versions()`**, the three versions `version_banner()` prints, as a mapping.
  Which operations Zamboni even attempts is decided by probing the installed
  PyIceberg, so a figure that moved between two nights may be a library change
  rather than a workload change; a series of runs cannot tell those apart
  without it. One source, two renderings.

### Fixed

- **A column name containing `"` could inject SQL into a sorted or z-ordered
  rewrite** (ZMBNI-206; found by the 0.6.0 release security review, and present
  in every earlier release). The DuckDB backend quoted column names without
  escaping them. That covers the table's declared sort order, `ordering.sort` in
  table-config.json, and `ordering.zorder`. Iceberg allows any column name, so
  someone who could rename a table's columns, or write its table-config entry,
  could add an expression to the query that rewrites it. DuckDB can read local
  files, so the result could be written into the table. Every name is now
  escaped, as the Trino and Spark engines already did. A z-order column with
  `{` or `}` in its name, which crashed the rewrite or silently ordered by the
  wrong thing, now works too. `sort_expression` is unchanged: it is SQL by
  design, and only an operator can set it.

- **A `zamboni.yml` that was not valid YAML could print a credential in the
  error** (ZMBNI-207; found by the 0.6.0 release security review, and present in
  earlier releases). PyYAML's message quotes the line it stopped at. A profile
  may hold credentials, so `credential: "client:...` with no closing quote put
  the secret on stderr. PyYAML's own description also names some content: an
  undefined alias, as in `token: *...`, an unknown tag, or a duplicate anchor.
  The error now gives the line and column, where an unclosed construct began,
  and PyYAML's description with anything quoted replaced by `'...'`. It is no
  longer chained to PyYAML's exception, so a traceback does not carry the
  original. The fleet file's error, new in this release, does the same. A fleet
  file holds no credentials by contract, but under `serve` that message also
  goes to the state file and the error log.

- **After one sorted rewrite spilled to disk, every later sorted rewrite on the
  same session failed** (found writing ZMBNI-186). Once a connection has
  spilled, DuckDB 1.5.5 refuses any `SET temp_directory`, even to the path it
  already has. The DuckDB backend set it before every sorted rewrite, and
  `maintain()` does not catch DuckDB's `NotImplementedException`. So in a run
  over many tables, which shares one session, the first table to spill ended
  the run at the next table that sorted. The directory is now set only when it
  changes. Moving it after a spill is refused as `WorkspaceUnavailable` (exit
  2), naming both paths.

- **A rewrite group that failed partway through its output left the chunks it
  had already written behind** (ZMBNI-186). The committer removes what a
  finished group wrote, but a group that raises never returns its files. The
  streaming path now removes its own.

- **The unwritable-spill-directory message told operators to set
  `temp_directory` in zamboni.yml**, a key the profile does not have. It now
  says to pass `--temp-directory`, set `TMPDIR`, or set
  `CompactionConfig.temp_directory`.

- **On Lakekeeper, a table written since its last maintenance could be skipped
  as unchanged, or compacted only in part** (ZMBNI-192). The maintenance
  watermark and the changed-partition set read a snapshot's position in
  `metadata.snapshots` as commit order. The spec gives that list no order, and
  Lakekeeper returns it in a different one on every load: a table maintained two
  writes ago read as anything from 0 to 7 writes behind over 50 loads, and at 0
  the run reported `nothing written since` and did nothing. With
  `only_changed_partitions`, the partitions taken as changed were a
  random part of the table's history. Both now order by sequence number, which
  each commit increments from format v2. The SQL catalog happens to keep append
  order, which is why no unit test caught it. Expiry and orphan removal look
  snapshots up by id, so no data was at risk.

- **A `zamboni serve` worker that died during startup broke its slot for good**
  (ZMBNI-155). The parent saw `ConnectionResetError` rather than `EOFError` -- the
  worker exited with its first job unread -- and only `EOFError` was handled, so
  the slot kept a dead process and every later table sent to it failed. Any
  failure on a worker's pipe is now that worker dying: the table reports `died`
  and the next one gets a new worker. A worker found dead *between* tables is
  replaced before the next table is sent, so that table runs instead of failing.
  `WorkerConfig(workdir=...)` now accepts a string, and refuses a non-path at
  construction rather than at the first table.

- **A compaction preview reported nothing to do when there was work pending**
  (ZMBNI-138). `compact` without `--yes`, and every `maintenance` and `serve`
  preview, printed `rewrote 0 file(s) ... across no groups` for a table with a
  group ready to compact -- the same line a table with nothing to do prints, at
  the moment an operator decides whether to commit. The plan was computed and
  then discarded. A preview now reports it, in the future tense as
  `rewrite-manifests` and `expire` already did: `would rewrite 8 file(s)
  (N bytes) across 2 compaction group(s)`. In `as_dict()` the keys are
  unchanged; on a preview `data_files_rewritten`, `bytes_rewritten` and
  `groups_*` now carry the plan, and `data_files_added` / `bytes_added` stay 0,
  since a rewrite's output is known only once written. Telemetry is unaffected:
  metrics already skip previews.

- **`RunCounters` was documented as public and exported from nowhere**, so a
  reader following the user guide got an `ImportError` from a documented name.
  Now in `zamboni.__all__`, and `test_the_public_surface_table_names_only_public_objects`
  checks the guide's surface table against it so the two cannot drift again.

### Changed

- **`import zamboni` no longer imports the engine** (ZMBNI-154). The package's
  public names load on first use (PEP 562): `from zamboni import X`, `zamboni.X`
  and `zamboni.__all__` behave as before, and so does `zamboni.<submodule>`. The
  `zamboni` console script now starts in `zamboni.entry`, which answers
  `service-status`, `config-reload` and `--version` without PyIceberg, DuckDB or
  Arrow and hands every other command to `zamboni.cli` unchanged. Measured with
  `/usr/bin/time`, three runs each: `service-status --probe liveness` went from
  1.4-1.5 s to 0.18 s; `import zamboni` alone takes ~60 ms. `CredentialUse` now
  lives in `zamboni.settings` and is re-exported from `zamboni.session`, so both
  import paths give the same enum.

- **Compaction now stamps snapshots `zamboni.operation: "compact"`**, not
  `"compaction"`. The other two committing operations already wrote their
  `Operation` enum value exactly, so a consumer grouping snapshots by that key
  got three values, one of which was not in the enum that named the other two --
  and `zamboni health` printed "last maintenance compaction" beside "last
  maintenance rewrite-manifests".

  All three now come from one place, and a test checks each against the enum so
  a fourth committing operation cannot invent a fourth spelling.

  **Snapshots written by an earlier Zamboni keep the old word and still read
  correctly.** Nothing compares the stamp to a literal — `maintenance_watermark`
  reports whatever it finds — so the watermark, the ZMBNI-116 skip and the
  `CommitReport` metadata all keep working on a table maintained before this
  release; they simply say "compaction" for those snapshots.
  `health.LEGACY_COMPACT_STAMP` names the old value for anyone grouping a long
  history. (ZMBNI-135)

- **The write-driven operations are skipped on a table nothing has written to.**
  `compact`, `rewrite-manifests` and `remove-dangling-deletes` have no input when
  no snapshot has landed since maintenance last ran, so they report "nothing to
  do" and exit 0 — a fourth shape of not-a-failure beside disabled, unsupported
  and fulfilled. One metadata load per table decides it, and **any doubt runs the
  table**: an unreadable watermark means the operations decide for themselves,
  exactly as before.

  The other three are deliberately untouched, and that is correctness rather than
  caution. A table nobody writes still ages past its retention window, so
  skipping `expire` on "no writes" would leave low-traffic tables accumulating
  snapshots forever — the unbounded metadata growth this tool exists to prevent.
  `remove-orphans` has the same shape, and `apply-properties` answers to a config
  file the watermark cannot see. (ZMBNI-116)

## [0.5.1] - 2026-09-25

### Changed

- **The dev stack and its client moved to Spark 4.1.3**, from 4.0.4. The `spark`
  extra is untouched at `>=4.0,<5` — it is a client for a cluster someone else
  operates, and their Iceberg runtime is their choice — so this affects
  contributors and CI, not installs.

  What made 4.1 adoptable was Iceberg, not Spark: 1.11.0, already pinned here,
  now publishes `iceberg-spark-runtime-4.1_2.13`. **4.2 remains unadoptable** for
  the same reason — Iceberg publishes no 4.2 runtime — so ZMBNI-45's watch will
  keep reporting `pyspark-client` 4.2.0 above our cap, correctly.

  Four versions move as a set: Spark 4.1.3 ships Hadoop 3.4.2 where 4.0.4 shipped
  3.4.1, and `hadoop-project` 3.4.2 declares AWS SDK 2.29.52 where 3.4.1 declared
  2.24.6. A mismatched pair fails at class-load with a `NoSuchMethod` inside the
  S3A client, so both were read off the image and the pom rather than assumed to
  have moved together. (ZMBNI-45)

- **`remove-orphans` now says the inventory-report path was declined rather than
  pending.** Its `limitations` string on the local and Spark engines pointed at a
  historical id as though that were the open ticket. An inventory-report file
  list was considered and declined — not on safety, which
  [design.md §6.6a](docs/design.md) works through in full, but on cost: measured
  on one table, the listing is ~50 ms against ~2,035 ms to compute the reachable
  set, so an inventory optimises 2% of the operation. (ZMBNI-94)

### Added

- **An Azure connection string is a fourth credential shape.**
  `ZAMBONI_AZURE_CONNECTION_STRING`, `storage.azure.connection_string` in
  `zamboni.yml`, and `AzureSettings(connection_string=...)`, mapped to
  `adls.connection-string` which is what `adlfs` and PyIceberg read.

  It is the form `target-iceberg` and `tap-any-file` already expose, so the
  ecosystem shares one Azure credential vocabulary (ELT-1016). Unlike the other
  three it is self-contained — account and credential in one value — so it needs
  no account name beside it, and the validation that used to demand one was
  relaxed accordingly.

  It counts as a secret everywhere secrets are counted: redacted in `__repr__`,
  and in `SECRET_PROFILE_KEYS`, so a profile carrying one is held to `.env`'s
  mode rule. It carries the account key inline, which makes it the most complete
  credential of the four rather than the least. (ZMBNI-104)

## [0.5.0] - 2026-09-22

The release security review (docs/releasing.md §3a) found one item: `Profile`
gained secret fields this cycle and its generated dataclass repr printed them in
full. Fixed below, with a test. The other seven items passed, and there is no
dependency delta at all — `pyproject.toml` and `uv.lock` are unchanged since
0.4.0 apart from the version itself.

### BREAKING

- **DuckDB now spills to the system temp directory, not to `.tmp` under the
  working directory.** Previously `temp_directory` was left unset by default,
  which meant DuckDB's own default — `.tmp`, *relative to the current working
  directory*. After upgrading, a run writes its spill files somewhere different;
  an operator who granted write access to the working directory specifically, or
  who sized a volume for it, needs to know. The new default honours `TMPDIR`.
  Setting `temp_directory` explicitly is unchanged and still wins.

  It is a `BREAKING` line under the rule that a changed default which decides
  where a nightly run writes is public surface, not an implementation detail.

### Fixed

- **`Profile` printed its credentials.** It held nothing secret until
  `credential`, `token` and `storage` were added this cycle, at which point the
  generated dataclass repr rendered all three in full — and a repr reaches a
  traceback with locals, a `logger.debug("%s", profile)`, `pytest --showlocals`
  and any error aggregator, so nothing had to log it deliberately for it to
  leak. The same defect `S3Settings` had, found by the release checklist rather
  than by a test; there is now also a test, deriving what to redact from
  `SECRET_PROFILE_KEYS` so a future secret is covered without anyone
  remembering. Non-secret fields still print, because "which warehouse, which
  provider" is what a repr is read for.

- **A run with no usable storage credentials ended in a traceback, not a
  refusal.** `StorageCredentialsRequired` was raised before anything ran — which
  was the point — but `maintain()` did not catch it, so a fleet run against a
  remote-signing catalog with no credentials configured failed with a traceback
  from the first table instead of one clear reason per table. It now joins
  `WorkspaceUnavailable` and the other config refusals at **exit 2**, which is
  the shape ZMBNI-76 established. The same applies to the two new refusals:
  credentials for the wrong store, and a cloud backend that is not installed.

- **A build observed losing rows could still be declared safe.**
  `manifest_pruning_is_safe` read `derives_delete_predicate or not
  prunes_manifests_by_predicate`, and the structural half short-circuited the
  behavioural one — so "this build shows no sign of pruning" granted safety with
  nothing measured. What decides that is the string `manifest_evaluator` grepped
  out of `_OverwriteFiles._existing_manifests`, and on 0.12 it matches a **local
  variable name inside the function body**. An upstream rename — a refactor
  changing no behaviour — was enough to skip the measurement and declare a
  pruning build safe. That is the ZMBNI-1109 class one level cheaper to trigger.

  The measurement is authoritative now: the overwrite runs whatever the source
  looks like, and the structural answer is consulted only when nothing could be
  observed, where it can withdraw safety but never grant it unexamined. Its
  original justification was cost — "does not prune → no cost, this is 0.11.1,
  which is every current user" — and both halves have expired: the floor is
  `>=0.12`, every supported build prunes, and since ZMBNI-88 the probe is paid
  once per install. (ZMBNI-38)

- **`delete_manifests_writable` believed a parameter name.** It returned True
  merely because `write_manifest` had grown a `content` parameter. A parameter
  that exists but does not mean what we assume would engage ZMBNI-9's rewrite
  path and stamp a delete manifest `content: data`, after which a reader treats
  position deletes as **rows** — silent corruption, and the only structural
  probe whose wrong answer was silent rather than loud. It now writes a manifest
  holding a position-delete entry and reads the label back off
  `to_manifest_file()`, which is where the label actually lives. Measured at
  **3 ms**, against the ~200 ms the story estimated: that assumed a table, and
  no table is needed. (ZMBNI-38)

- **A container with a read-only root filesystem failed partway through a
  rewrite instead of refusing up front.** DuckDB creates its spill directory
  lazily, only when a rewrite actually exceeds the memory budget — and `CHUNKED`
  is chosen precisely when a group will not fit — so the failure struck the
  *largest* tables, deep inside the backend, after the read was done.
  Reproduced before fixing:

  ```
  temp_directory setting : '.tmp'
  spill                  : IOException: Failed to create directory ".tmp": Permission denied
  ```

  The location is now resolved and checked at the top of `execute()` for any
  memory mode that can spill, with a refusal naming `temp_directory`,
  `--temp-directory`, `TMPDIR` and the Kubernetes `emptyDir` fix. `zamboni
  doctor` reports the resolved path and whether it is writable, so the check can
  be run before deploying. `maintain()` maps it to **exit 2** beside the other
  configuration refusals, so one misconfigured deployment does not end a fleet
  run with a traceback. (ZMBNI-90)


### Added

- **TLS transport security for the catalog connection**: `--ssl-ca-bundle`
  (`ZAMBONI_SSL_CA_BUNDLE`) trusts a private CA or self-signed certificate, and
  `--ssl-insecure` / `--no-ssl-insecure` (`ZAMBONI_SSL_INSECURE`) skips
  verification as a development escape hatch. An on-prem HTTPS Lakekeeper behind
  a private CA can now be maintained, which matches what target-iceberg and IWS
  already expose (ELT-1014 / ELT-1016).

  The mapping is narrower than it looks: `RestCatalog` has no verify boolean, so
  both settings land on one property — `ssl.cabundle`, which `requests` assigns
  straight to `session.verify`, taking a path (trust) or the bool `False`
  (skip). `insecure` wins if both are given. **Catalog leg only**: the storage
  FileIO takes no TLS property, so the object store's trust comes from the
  container trust store or `AWS_CA_BUNDLE`.

  `lakekeeper_properties()` is split out of `for_lakekeeper` so the mapping is
  testable without a live catalog. Both settings also take an `ssl:` block in
  `zamboni.yml`, with the ordinary flag > environment > profile precedence; a CA
  bundle is a path to a public certificate, so that block does not make the
  profile a credential file. (ZMBNI-100)

- **`zamboni.yml` may hold secrets**, with the ordinary precedence: a flag, then
  a `ZAMBONI_*` variable, then the profile. `credential`, `token` and a
  `storage:` block (`s3` / `gcs` / `azure`) are now accepted there.

  The rule that made them illegal assumed the profile is committed — the common
  case, and not the only one. A Kubernetes Secret mounts as a *file*, so a
  profile projected from one is exactly as protected as an environment variable,
  and splitting a single deployment's configuration across two mechanisms buys
  nothing. Forcing the split also pushes the other way: an operator who cannot
  put a credential where the rest of the configuration lives moves the rest of
  the configuration to where the credential is, and `.env` becomes the profile.

  **A profile holding a secret is treated as a credential file**: it gets the
  same mode rule `.env` has always had, and readable by group or other is a hard
  error rather than a warning — a warning on a nightly cron job is a line in a
  log nobody opens. A profile with no secrets is unaffected and stays
  world-readable. `storage.s3.access_key_id` does not count as a secret, for the
  same reason `--s3-access-key-id` is still a flag; `storage.gcs.token` does,
  even when it holds `google_default`, because deciding per value would make a
  file a credential file on one day and not the next.

  Nothing existing changes: the environment still wins, so a deployment that
  injects secrets properly is unaffected by anything the profile says. The
  engine blocks still have no password key — not because the file may not hold
  one, but because neither maintainer accepts one.

- **Storage credentials for GCS and Azure, not only S3.** `CredentialUse` is how
  Zamboni reclaims storage from a warehouse whose catalog remote-signs — and
  until now the only credentials it could be given were S3's, so a GCS or Azure
  Blob warehouse had no way to reclaim at all. That is not a corner: IWS
  provisions every warehouse with `sts-enabled: false`, so the own-credentials
  path is not a fallback there but the only path, and ExperienceFlow's IWS
  deployments run in GCP and Azure.

  `GCSSettings` and `AzureSettings` join `S3Settings`, which is unchanged
  because it is public API. Set `ZAMBONI_GCS_TOKEN` or
  `ZAMBONI_AZURE_ACCOUNT_NAME` (with one of key, SAS token, or client secret);
  S3 keeps its existing flags. Ceph RGW and other S3-compatible stores need
  nothing new — they differ only in `endpoint`.

  **GCS is routed through `gcsfs`, deliberately diverging from PyIceberg**, whose
  `SCHEMA_TO_FILE_IO` maps `gs` to `PyArrowFileIO` only. Both read
  `gcs.oauth2.token`, but pyarrow takes it as a bearer token with an expiry —
  useless to a deployment holding a service-account key file, and a token that
  expires part-way through a run. `gcsfs` reads the same property as a key-file
  path, as `google_default` (Application Default Credentials, which GKE Workload
  Identity provides and which needs no secret in the environment), or as a raw
  token. Azure follows PyIceberg's own preference and is not a divergence.

  **Credentials for the wrong store are refused up front.** The table's location
  scheme decides which provider fits; handing S3 credentials to a `gs://` table
  would otherwise fail at the first read, or worse return an empty listing,
  which orphan removal reads as "everything is unreferenced". (ZMBNI-97)

- **Every capability probe now has an independent cross-check.**
  `operation_is_injectable`, `replace_summary_supported` and
  `streaming_write_supported` were asserted only to be real booleans and to
  appear in `doctor` output — neither asks whether the value is *right*, so a
  probe that silently flipped passed both. Each is now re-derived by a different
  route: constructing a producer with `operation=` for real, reading what
  `update_snapshot_summaries` accepts, and handing `_dataframe_to_data_files` an
  actual `RecordBatchReader`. That last one matters most, because the streaming
  compaction tests *skip* when the probe is False — a wrongly-False probe made
  them pass by not running. Verified by flipping each probe and confirming the
  matching cross-check fails. (ZMBNI-38, ZMBNI-14)

- **Probe results are remembered on disk, keyed to a hash of the installed
  build.** `zamboni doctor` and every run call `capabilities.detect()`, which
  costs ~0.6s because two of its probes create a table and commit to it. That
  was already cached per process, which is enough for a run over a hundred
  tables and useless to an operator whose cron line invokes the CLI per table —
  where it was the dominant cost of a no-op run.

  Keyed on **content, not on a version**: the fork and stock PyIceberg both
  declare `0.12.0` and disagree about `added_files_honour_spec`, so the key is a
  hash over each distribution's version, its `direct_url.json` and its `RECORD`,
  whose per-file hashes move whenever a shipped file does. Measured on a real
  venv: installing the fork over stock changed the key and re-probed, and
  installing stock back again restored the original answers from its own entry
  without probing.

  **An editable install of either PyIceberg or Zamboni disables it entirely.**
  An editable `RECORD` lists 15 entries rather than the installed files, and the
  tree underneath moves with `git checkout` — the exact scenario that closed
  ZMBNI-39 as not planned. Nothing here can fail a run: an unwritable
  filesystem, an unreadable entry or a build that cannot be keyed all mean
  probe, which costs the half second and nothing else. `zamboni doctor` reports
  which happened, and `ZAMBONI_NO_PROBE_CACHE=1` turns it off. (ZMBNI-88)

- **A `consumer` CI job, running what a normal install gets.** Every other job
  resolves PyIceberg from the maintenance fork via `[tool.uv.sources]`, which is
  right for developing against unreleased fixes and is not what anyone downstream
  has — that directive does not reach wheel metadata, so `pip install
  iceberg-zamboni` resolves PyIceberg from PyPI.

  ZMBNI-83 makes that build work by carrying a probe-gated fallback, which on
  every other leg is **dead code**. This job builds the wheel, `pip install`s it
  into a clean venv, asserts the build really is stock, and runs the suite
  against it.

  It found three tests that only held on the fork, which is the point of having
  it: two capability guards that hard-asserted the fork, and an evolution
  parametrisation that forced a probe True on a library that cannot honour it —
  a configuration that cannot exist, and which produced a silently wrong result
  rather than an error. The guards are now build-aware in both directions, so a
  leg that resolved the wrong PyIceberg fails instead of agreeing with whatever
  it found. (ZMBNI-40)


## [0.4.0] - 2026-09-17

### BREAKING


- **`ReplaceCommitter.commit` no longer takes `expected_snapshot_id`.** It backed a
  table-level conflict check that has been deleted (below). The parameter is gone
  rather than ignored: a library caller passing it gets a `TypeError` and reads
  this entry, where a silently accepted no-op would have taken away a guard they
  believed they had. `ReplaceCommitter` is public API; nothing else in its surface
  changed. (ZMBNI-79)

### SAFETY


- **`table-config.json` now type-checks every value, and a `null` is refused
  where it used to be swallowed.** The case this is filed under SAFETY for:
  `{"remove_orphan_files": {"enabled": null}}` **loaded, and silently disabled
  reclamation.** `dict.get("enabled", True)` returns `None` when the key is
  present with a null — the default only applies when the key is *absent* — and
  `None` is falsy, so a run reported "disabled in the config" for a config that
  never said so. That is precisely the "silently reclaiming far less than
  expected" outcome `Retention.validate` warns about, reached by a typo, in a
  tool whose job includes deleting files.

  Two more shapes of the same root cause — values were never checked as they were
  read. A `null` where a *block* belongs escaped as a bare `TypeError: 'NoneType'
  object is not iterable` from `_reject_unknown`, which called `set(raw)` on
  whatever it was handed; measured across all fourteen nested blocks, **thirteen
  crashed.** And a wrong-typed scalar reached arithmetic inside `validate()`:
  `min_input_files: "day"` raised `TypeError: '<' not supported`. Neither is a
  `TableConfigError`, which is the type the CLI maps to exit 2 and the user guide
  documents as *the* config failure — so both were broken promises, surfacing as
  a traceback with no path.

  Every value now goes through one checked accessor that names the key, the path
  and what it found: `namespaces.a.tables.b.min_input_files: expected a number,
  found a string`. `bool` is rejected where a number is wanted, since it is an
  `int` subclass and `min_input_files: true` would otherwise read as `1`.

  **What still accepts `null`, unchanged:** the settings documented as "leave
  whatever is there" — the `expire_snapshots` windows, the `metadata` properties,
  `target_file_size_bytes`, `description` — and the four list-valued keys the
  loader coalesces to empty (`namespaces`, `partition`,
  `partition_evolution.rules`, `ordering.sort`). Narrowing those would break
  configs that work, and the shipped JSON Schema declares exactly those keys
  nullable; a sweep over every field position asserts the schema and the loader
  agree about `null` everywhere, which is what found all of this.

  **This narrows accepted config values, which the BREAKING definition above
  names.** Filed under SAFETY because it ships in a patch release for the reason
  SAFETY exists: a configuration that silently disabled an operation is worse
  than one that is refused. If you have a `null` in a `table-config.json`, the
  run now tells you where — and if it was on an `enabled` flag, that operation
  was not running.
- **Every operation that commits through the private snapshot producers now
  refuses an unsupported PyIceberg build.** `assert_supported_pyiceberg()` had
  one caller, so five of the six mutating operations never consulted it — and
  two of those, `rewrite-manifests` and `remove-dangling-deletes`, commit through
  `_ReplaceFiles` subclasses, which is the machinery the guard exists to protect.
  On a build that prunes manifests by predicate without deriving the predicate
  correctly, the manifest holding a replaced file is kept verbatim and its rows
  are counted twice; compaction refused such a build and those two proceeded.

  The guard now runs in `_ReplaceFiles.__init__` **and** in
  `ReplaceCommitter.commit`, which is where the producer class is chosen at
  runtime — `snapshot_operation="overwrite"` and any build with native REPLACE
  summaries both select the stock `_OverwriteFiles`, so guarding the subclass
  alone would have left those paths open. `expire`, `apply-properties` and
  `remove-orphans` deliberately do not consult it, for reasons recorded on the
  function.

  `rewrite-manifests` and `remove-dangling-deletes` now **declare** the same gate
  compaction does, so `zamboni engines` stops advertising support that the run
  refuses, and the refusal is exit 3 with a reason rather than an uncaught
  exception — which previously would have aborted an entire fleet run.

  **Latent rather than exploited**: on 0.11.1, the only version the `<0.12` cap
  admits, `prunes_manifests_by_predicate` is false and the guard never fires. The
  exposure would have arrived with the cap being lifted.

### Security


- **Every GitHub Action is pinned to a commit SHA**, with the release in a
  trailing comment. They were pinned to movable refs, so each job ran whatever
  `v4` or `release/v1` pointed at that morning — including the `release.yml`
  job holding an OIDC credential that can publish to PyPI. `.github/dependabot.yml`
  proposes monthly bumps so the pins do not rot, and two tests keep both halves
  honest. Raised by the 0.3.0 security review; ZMBNI-1817.

### Added


- **`as_dict()` on every operation result**, alongside `describe()`. Until now the
  only machine-readable thing a run produced was an exit code: everything about
  *what changed* was English prose, so an integrator exporting per-operation
  counters had to regex sentences that [docs/releasing.md](docs/releasing.md)
  explicitly does not cover — meaning a wording improvement was a breaking change
  by accident, in the one direction the contract could not describe.

  `Outcome` and `MaintenanceReport` carry it too, so a whole run serialises in one
  call. Keys are stable identifiers, JSON-serialisable, and never contain a
  PyIceberg object — `DanglingReport.removable` and `RewritePlan.replaced` hold
  `DataFile`/`ManifestFile` and are reported as counts, so upstream's internal
  representation does not become something this package owns.

  **The keys are now a covered surface**: removing or renaming one is breaking,
  adding one is not, and `describe()`'s wording remains explicitly uncovered.
  Trino reports no counters and so has none — absent rather than zero, because
  inventing `files_rewritten: 0` would be a false measurement dressed as a uniform
  schema. Raised by the first production integrator.
- **`remove-orphans` and `expire` now reclaim storage on Zamboni's own object-store
  credentials, governed by `ZAMBONI_CREDENTIAL_USE`.** A warehouse whose catalog
  remote-signs instead of vending credentials could not reclaim anything: Lakekeeper's
  signer refuses `ListObjectsV2`, `HeadObject` and multi-object `DELETE`, so `expire`
  committed and freed nothing while `remove-orphans` failed outright. Reads and writes
  worked throughout, which is why the warehouse looked healthy until you tried to free a
  byte.

  The warehouse system owns its object store; the catalog is a service in front of it, and
  remote signing exists to constrain external readers rather than the maintenance job. So
  given bucket credentials, Zamboni now uses them and the signing policy no longer applies
  to it — which is what Spark has always done via `spark.hadoop.fs.s3a.*` on the Spark
  server.

  | `ZAMBONI_CREDENTIAL_USE` | Behaviour |
  |---|---|
  | `always` *(default)* | Zamboni's credentials for every operation, when configured |
  | `reclaim-only` | `expire` and `remove-orphans` only; reads stay on the catalog's |
  | `never` | The catalog governs Zamboni as it governs any client |

  Under the first two, **a signing catalog with no credentials configured is refused before
  anything runs**, naming the table and what to set — rather than a reclaim pass that lists
  what it can and deletes what it managed to sign.

  Not a change for a credential-vending (`sts-enabled: true`) warehouse: there is nothing to
  override, and nothing is refused. Not a way around a deliberate boundary either — it needs
  credentials someone has to grant. The safety invariants are untouched: owning the storage
  changes who authenticates, not what may be deleted.

  Implemented by replacing the table's `FileIO`, because PyIceberg has no supported
  precedence for client-supplied storage credentials — passing `s3.access-key-id` and
  `s3.endpoint` to a signing catalog is measurably a no-op, and silently so. Tracked as
  ZMBNI-56 with the measurements, and the override is deleted when upstream gains one.
- **A JSON Schema for `table-config.json`, shipped in the wheel and served by
  `zamboni.get_table_config_spec()`.** Anything that *writes* these files — a
  Meltano catalog conversion, a UI, a service modelling its own warehouses — had
  nothing machine-readable to check its output against, and had to pull a copy
  from GitHub or guess a path inside the installed package.

  **Generated from the dataclasses in `zamboni.tableconfig`, not hand-written.**
  A hand-written schema would make three descriptions of one format —
  `docs/table-config.md`, `tableconfig.py`, and the schema — and two of them
  would drift. `scripts/build-table-config-schema.py` regenerates it and a test
  fails when the committed file falls behind, the same arrangement as `bin/`.

  It is a **shape** check: keys, types, enumerations, and
  `additionalProperties: false` everywhere, matching the loader's own refusal of
  unknown keys. Cross-field rules cannot be expressed in JSON Schema —
  `ordering.mode: "sort"` requiring a non-empty `sort` list, evolution having to
  move to a coarser granularity — so `TableConfig.load()` stays the authority and
  a document can satisfy the schema and still be refused. The reverse never
  happens, and a test pins it by comparing the schema's keys against the key set
  the loader's own error message declares.

  The schema declares its dialect with `$schema` (draft 2020-12) and pins the
  format's `version` to `SPEC_VERSION`, so a schema from an older wheel rejects a
  newer file loudly rather than half-accepting it. `jsonschema` is a test-only
  dependency: the API hands back a dict and lets the caller pick a validator
  rather than making every install carry one.

- **`azure`, `gcs` and `cloud` extras.** Azure was the gap: `abfs`/`abfss` *prefer*
  `FsspecFileIO`, and PyIceberg's fallback to `PyArrowFileIO` cannot save it —
  `_infer_file_io_from_scheme` falls through only on a `ModuleNotFoundError` at
  construction, and `FsspecFileIO({})` constructs fine without `adlfs`, so the
  failure is deferred to first use.

  **GCS needs no extra** and never did: `gs` maps to `PyArrowFileIO` only, so
  fsspec is never chosen for it and pyarrow's `GcsFileSystem` does the work. The
  `gcs` extra exists for the narrow case where a catalog overrides `py-io-impl`.
  `cloud` pulls all three, for an image built before the tenant's cloud is known;
  it is deliberately not the default, because one deployment uses one cloud.
- **Partition evolution now works on a stock PyIceberg install**, not only on one
  redirected to the maintenance fork. `[tool.uv.sources]` is a uv workspace
  directive and does not reach wheel metadata, so `pip install iceberg-zamboni`
  resolves PyIceberg from PyPI — and until now that build had the feature
  *withdrawn*, because the library writes every added data file under the table's
  default partition spec.

  `MultiSpecReplaceFiles` carries the behaviour again as a **fallback**, and the
  behavioural probe `added_files_honour_spec` decides: where the library already
  does it, every override delegates to `super()` and the class is a name. So the
  complexity is absorbed here rather than pushed onto consumers, and no consumer
  has to redirect a source to get the full feature set.

  Two copies of one behaviour is the arrangement that hid ZMBNI-58 for months, so
  the guard against a repeat is structural rather than a comment: the fallback
  runs *only* when the probe says the library will not, so it disables itself the
  moment the library gains the behaviour and can never mask a fixed one. Because
  that makes it dead code on this repository's own CI,
  `test_evolution_condenses_days_into_a_month` is parametrised to force the probe
  false and drive the whole evolution path through the fallback — verified by
  instrumentation to enter both branches, once each. (ZMBNI-16)

- **A monthly version watch, in place of a nightly test run.** Every `<` bound in
  `pyproject.toml` is a decision with an expiry date -- `pyiceberg<0.12` is a
  data-corruption workaround, the dev group's `pyspark-client<4.1` is matched to
  the dev stack's server -- and nothing announced when one went stale.
  Dependabot cannot: its `uv` ecosystem updates `uv.lock` and not
  `pyproject.toml`, so with `<4.1` written down the most it can offer is a 4.0.x
  patch. `scripts/version_watch.py` asks PyPI about every cap the file declares,
  ignores pre-releases and fully yanked versions, and keeps one issue current.
  Seconds, no containers, no matrix. It found `pyspark-client` 4.2.0 on its first
  run.

  A nightly re-run of the suite was considered and rejected: every input to the
  tests is pinned -- `uv.lock`, exact image tags, pinned Maven jars, SHA-pinned
  actions -- so against an unchanged commit it re-proves the tick that commit
  already has.

### Changed


- **Compaction now leaves the partition a loader is still writing alone**, by
  default. `skip_partitions_newer_than_windows` defaults to `1`, which on a
  day-partitioned table holds **today and yesterday** — two partitions, because a
  loader extracting yesterday's data at 02:00 writes it into *yesterday's*
  partition, not today's.

  **DevOps should know this before deploying**: on time-partitioned tables, the
  most recent one or two partitions stop being compacted until their window
  closes. Nothing is deleted and no data changes; only how soon recent data is
  compacted. Set `0` to hold only the open window, or `null` to restore the
  previous behaviour. Tables partitioned on `identity`, `bucket` or `truncate`
  are unaffected — the floor is scoped to `hour`/`day`/`month`/`year`.

  The reason is the *writer's* cost. A copy-on-write upsert rewrites the whole
  data file holding a matched row, so compacting an active partition makes every
  later update more expensive in proportion to how well it was compacted.
  Measured, one upserted row: 3,542 bytes rewritten against 10 small files,
  26,126 once compacted into one — 7.4x, and the ratio is roughly the number of
  files merged, so nearer 64x at production file sizes. (ZMBNI-78)
- **PyIceberg is now `>=0.12,<0.13`, resolved from a maintenance fork.** Partition
  evolution needs a library that writes an added data file under *its own*
  partition spec rather than the table default. Stock PyIceberg does not: a
  partition `Record` has the arity of the spec that produced it, so an evolved
  file written into a manifest declared under another spec raises
  `IndexError: list index out of range` from inside the Avro writer, four frames
  down and naming nothing.

  That behaviour moved **out of Zamboni and into the library** — 241 lines of
  private-API override deleted from `evolution.py` — and lives on
  `feature/maintenance` in our PyIceberg fork, pinned by commit.

  **What this means for an install.** The wheel publishes only the range;
  `[tool.uv.sources]` is a uv workspace directive and does not reach wheel
  metadata, so `pip install iceberg-zamboni` gets stock PyIceberg. Rather than
  fail obscurely there, `capabilities.detect()` gained a behavioural probe —
  `added_files_honour_spec` — and a build without the behaviour has **partition
  evolution withdrawn as a layout feature**, with the reason stated. The six
  operations are unaffected and still run.

  A consumer that wants evolution redirects the source itself:

  ```toml
  dependencies = ["iceberg-zamboni", "pyiceberg"]

  [tool.uv.sources]
  pyiceberg = { git = "https://github.com/paulcaron16k/iceberg-python.git", rev = "<sha>" }
  ```

  `pyiceberg` has to be a *direct* dependency there — uv applies `tool.uv.sources`
  to the declaring project's own dependencies, and a redirect aimed only at a
  transitive one is silently ignored.
- **`pyiceberg-core` is a declared dependency.** 0.12 moved it out of the
  `[pyarrow]` extra while `transforms.pyarrow_transform` still needs it for six
  transforms — bucket, day, month, year, hour, truncate — so relying on that extra
  installs a build that cannot write a partitioned table at all.

- **PyIceberg's streaming writer is now opt-in (`streaming_writes`), not
  automatic.** It was selected whenever the build supported it and the rewrite was
  unpartitioned. Measured across 20/40/80 input files, compaction working set
  only: the streaming writer is **12–25% faster and uses 55–60% more memory**
  (551MB against 347MB at the largest size). Both are bounded, so neither breaks
  the bounded-memory guarantee — but `CHUNKED` is chosen precisely when a group
  will not fit the memory budget, so spending more memory there is the wrong
  default. Set `streaming_writes = true`, or `--streaming-writes`, where there is
  headroom and wall-clock matters.

  `zamboni engines` now reports the writer as *available* rather than in use: the
  probe says the build has one, which since this change no longer means a run
  will take that path. (ZMBNI-16)
- **Compaction no longer refuses because *something else* committed.** The
  pre-commit check compared the **table's** snapshot id against the one planning
  saw, so any commit anywhere — an append to a partition compaction never
  planned — ended the rewrite. Measured on a live catalog against an appending
  writer: **0 of 42 compactions succeeded**, every one having already rewritten
  its files.

  The check is redundant as well as coarse. PyIceberg 0.12 validates the right
  thing per file: `_validate_data_files_exist` refuses when a file this operation
  is deleting no longer exists, which is exactly the lost update the old check
  guarded against. Proven adversarially rather than argued — with the old check
  gone, a writer that rewrites a file in the removal set is still refused, the
  rows are not duplicated, and its update survives.

  A second, matching narrowing landed in the maintenance fork: serializable
  isolation ran `_validate_added_data_files` with a `None` filter for any
  operation without a predicate, and a `None` filter matches everything — so a
  file rewrite conflicted with *every* concurrent append. Java's `RewriteFiles`
  draws the line the same way this now does.

  Together: **0 → 31 of 32 successful compactions** against a writer committing
  continuously into another partition, and 27 of 32 into the *same* partition.
  The few remaining are the raw compare-and-swap after PyIceberg exhausts its
  retries — a real lost race, reported as the clean exit-3 refusal added in
  ZMBNI-76 rather than as a failure.

  `rewrite-manifests` and `remove-dangling-deletes` **keep** their equivalent
  checks, with the reason recorded at each: the redundancy argument depends on
  the producer populating `_deleted_data_files`, which rewriting manifests does
  not do at all, and which `remove-dangling-deletes` does only with *delete*
  files whose handling by that validator has not been measured. (ZMBNI-79)
- **A table being written to no longer ends the whole fleet run.** Losing a commit
  race to a live writer is a normal Iceberg outcome, and Zamboni already detected
  it correctly — `ReplaceCommitter.commit` re-reads the table and refuses rather
  than losing an update. But `maintain()` did not catch the refusal, so the
  exception propagated: the run stopped at the first busy table, every later table
  went unmaintained, and the caller got a traceback instead of the exit-code
  contract.

  Three exceptions now map to **exit 3**, the documented *"the table is blocked —
  a refusal, not a failure"* code, because the conflict surfaces at three depths
  and a fleet run cannot be asked to care which: our `ConcurrentModification`,
  PyIceberg's `ValidationException` from `_validate_concurrency` (which its own
  retry loop does not retry), and `CommitFailedException` once
  `commit.retry.num-retries` is exhausted.

  Found by testing rather than review, against a live Lakekeeper with an upsert
  writer committing every 50 ms: 67 compaction runs gave 60 successes, 3
  `ConcurrentModification` and 4 `ValidationException`. **Nothing was corrupted in
  any of them** — detection worked every time, and the defect was only ever in
  what happened next. (ZMBNI-76)
- **The docs said PyIceberg 0.11.x was fully supported, five days after it stopped
  being installable.** ZMBNI-59 moved the floor to `>=0.12,<0.13`; the README still
  carried a section headed "Why PyIceberg is capped at `<0.12`" telling readers the
  pin was `>=0.11.1,<0.12` and that "0.11.x is fully supported" — a promise
  `uv sync` could not keep. `docs/roadmap.md` still listed the support-window
  question as open after it had been answered by events.

  Both rewritten, along with the probe table (six probes, listed against a "main"
  that has since released — now eight, reported from `zamboni doctor`), the
  `doctor` sample output, and the V3 blocker, whose claim about 0.11.1's
  serialiser was re-checked on 0.12: still true, and now cited to the
  `NotImplementedError` it actually raises.
  `test_no_doc_states_a_pyiceberg_range_the_project_does_not_declare` makes the
  next such drift a build failure. (ZMBNI-18)
- **The dev stack's object storage is Silo (`pgsty/silo`), a maintained fork of
  MinIO.** Between 2026-09-09 and 2026-09-12 the `minio/minio` and `minio/mc`
  Docker Hub repositories stopped resolving — an anonymous `docker pull` answers
  `repository does not exist`, and the Hub v2 API 404s — which took out the
  `dev-stack` and `spark` CI jobs on every branch and any developer's
  `docker compose up`. MinIO has ended community distribution.

  The quay.io mirror was tried first and **rejected**: its last community
  release is `RELEASE.2025-09-07`, a year old, and everything pushed there since
  is a customer hotfix build on a 2024/2025 base. It resolves today but can
  never carry a security fix. Silo is the same lineage under maintenance — S3
  API, `MINIO_*` variables, `RELEASE.<timestamp>Z` tags and on-disk format
  unchanged, only its own delivery surfaces renamed.

  **Nothing in the stack's interface moves**: the service is still `minio`, the
  endpoint still `http://minio:9000`, and the credentials still `MINIO_ROOT_*`.
  `MINIO_VERSION` in `dev-stack/.env.sample` becomes `SILO_VERSION` — the only
  rename a developer with an existing `.env` has to make. (ZMBNI-67)
- **`MultiSpecReplaceFiles` now builds the delete predicate its base class
  requires.** Overriding `_OverwriteFiles._manifests` takes on that method's
  ordering, and ours called `_deleted_entries()` without the
  `_build_delete_files_partition_predicate()` that precedes it upstream.

  **No effect on the shipped 0.11.1 line**, where `_deleted_entries` walks every
  manifest and filters by identity, consulting no predicate — which is why this
  survived unnoticed. From PyIceberg 0.12 it gates each manifest on an evaluator
  built from `partition_filters`, defaulting to a projection of `self._predicate`,
  itself defaulting to `AlwaysFalse()`: with no predicate built, every manifest is
  skipped and nothing is found to delete. Silently, before
  apache/iceberg-python#3818 — the replaced files stayed live and rows duplicated
  — and as a `ValidationException` since.

  Measured: 19 test failures on PyIceberg 0.12.0 and on upstream `main`
  (`9299bdb8`) become 1, the remainder being an unrelated packaging assertion.
  This is what stood between us and adopting 0.12.
- **`apply-properties` no longer fails a run when the config declares no metadata
  properties.** `MetadataSettings` defaults both `previous_versions_max` and
  `delete_after_commit` to `None`, and its own documentation defines that as
  "leave the table property alone" — so declaring neither is a supported choice.
  The local engine read it that way and reported a clean no-op; **Trino and Spark
  raised `EngineConfigProblem`** for the identical config, and the difference was
  declared nowhere a caller could see it: Trino's `capabilities()` reports
  `apply-properties` as supported, so `check_engine_supports` had nothing to
  refuse and the operation was requested anyway.

  The consequence was worse than a wrong exit code. `apply-properties` is second
  in `RUNBOOK_ORDER`, immediately after compaction, and `MaintenanceReport.exit_code`
  is the *worst* outcome — so a committing fleet run compacted the table, then
  reported the table failed. Exit 2 means "usage/config", sending an operator to
  fix a configuration that was never wrong. Reported by the first production
  integrator, whose maintenance policy has no metadata settings at all, so this
  was every run of every table.

  All three engines now return the same result for that input — literally the same
  `ApplyResult`, so `as_dict()` is byte-identical across engines and a dashboard
  keyed on `changed` keeps its row. Neither engine opens a connection when there
  is nothing to run.

  **Why this is not BREAKING, though an exit code changed.** The definition above
  names exit codes deliberately, so the exemption is stated rather than assumed:
  the affected exit code is only ever produced by a run that did no work and had
  nothing to do, and it reported failure for a correct configuration. Nothing that
  worked stops working, and no pipeline can be relying on a spurious failure.
  Newly *refusing* an operation is the direction that breaks a pipeline, which is
  what the asymmetric fifth row of the covered surface in
  [docs/releasing.md](docs/releasing.md) is about.

- **The demo is `zamboni.demo`, not a top-level `himsdemo`.** Installing
  `iceberg-zamboni` put an unnamespaced `himsdemo` package on the import path --
  a name that says nothing about where it came from, and one any other
  distribution could collide with silently. The same objection that renamed the
  `demo` console script to `zamboni-demo`, and for the same reason; this was the
  case that was missed. Raised by someone installing the package.

  **Migration:** `import himsdemo.x` becomes `import zamboni.demo.x`. The
  `zamboni-demo` command is unchanged, and so is everything under `zamboni`. The
  demo's CSV fixtures move with it, to `zamboni/demo/data/` inside the wheel.

  **Deliberately not filed as `BREAKING`.** An import path moving is not one of
  the five things this file defines that term for -- a verb, a flag, an exit
  code, a config key, or a default that decides what gets deleted -- and
  [docs/releasing.md](docs/releasing.md) says of `src/zamboni/demo` that "the
  demo is a teaching aid that ships in the same wheel. It has no stability
  contract at all." Filing it as breaking would also commit the next release to a
  minor bump for a change the contract says carries no promise. It is called out
  here in full anyway, because "no stability contract" is a reason not to bump a
  version and not a reason to let someone's import break in silence.

  A separate `iceberg-zamboni-demo` distribution behind a `demo` extra was
  considered and rejected: a second distribution buys its own release cadence,
  version synchronisation and CI leg, which is disproportionate to a 212KB
  payload and a naming problem. The one argument for it -- that those 212KB stop
  shipping to people who never run the demo -- is recorded in #24 for if the
  fixtures grow.

- **Epics and stories are GitHub issues, not rows in a markdown file.** Ids came
  from us before -- `ZMBNI-1xx` per epic, assigned by hand -- and now they come
  from GitHub, tracked on project #23 with the `gh agile` extension.
  `docs/tasks.md` is `docs/tasks_historical.md`: frozen, hash-pinned by a test,
  and carrying a map from every migrated id to the issue it became, because 147
  commit messages cite those ids and cannot be rewritten. Four of its five tests
  are gone -- three are now covered by GitHub or by `gh agile validate`, and the
  story-count check died with the hand-written totals it existed to police. The
  fifth, FR traceability, was broadened to every document instead.
- **The PyPI development status is Beta**, not Alpha. Alpha understated where
  this is: the scope is delivered, every operation is verified against a live
  Lakekeeper and MinIO plus real Trino and Spark servers, and CI runs green on
  three Pythons. It is deliberately not Production/Stable -- that waits on the
  same two things `1.0.0` does, a maintenance cycle against a warehouse we did
  not build and a second user on the config schema. Takes effect on the next
  release; PyPI metadata cannot be edited in place.
- **CI tests every Python `pyproject.toml` claims**, not only the endpoints.
  The matrix was 3.11 and 3.13 -- the floor and the development pin -- while the
  classifiers promised 3.12 as well. Endpoints catch a 3.12-only *construct*,
  which fails on the 3.11 leg, but not a 3.12-only runtime difference, which
  passes both and breaks for whoever is on 3.12. The legs run in parallel, so
  the third costs no wall-clock. 507 tests pass there, so the claim was true --
  it simply had no evidence behind it.

- **What "Spark works" means is now stated per connection path.** The security
  review flagged `spark-lib`'s `pyspark>=3.5` floor as looser than the Connect
  client's `>=4.0`. Investigating inverted the conclusion: Spark 3.5 carries an
  *extended* LTS to **November 2027**, Iceberg still publishes
  `iceberg-spark-runtime-3.5` at 1.11.0, and `pyspark-client` did not exist
  before 4.0 -- so `spark-lib` with `--spark-master` is the **only** way to
  drive a Spark 3.5 cluster. Raising the floor would have removed that for no
  gain in verification, since CI covers Connect against 4.0.4 and the classic
  path is untested at every version.

  So the floor stays and the claim got fixed instead. README and
  [docs/user_guide.md](docs/user_guide.md) now carry a verified/best-effort
  table per path, and every Spark run logs the version it reached and how it
  connected -- once per run -- so a failure on an untested combination names
  the combination. ZMBNI-1818.

### Removed


- **`docs/upstream-0.12-upsert-regression.md`**, which both this file and the
  README linked. Its reproduction is now
  `test_upsert_on_a_transformed_partition_replaces_rather_than_duplicates`, which
  fails on a build exhibiting the bug and passes on one that does not — the
  question the document was answering in prose. The upstream issue
  ([#3758](https://github.com/apache/iceberg-python/issues/3758)) and its fix
  ([#3780](https://github.com/apache/iceberg-python/pull/3780), merged) remain the
  source of detail, and every reference now points at one of those or at the test.

  Two things the document carried that prose was the wrong home for are now
  assertions instead: the partition spec being *required* to reproduce is
  `test_the_upsert_defect_needs_a_partition_spec`, and which transforms are
  affected is measured per transform in the test's own docstring rather than
  characterised — an earlier draft said "any non-identity transform", and
  `truncate` is non-identity and correct.

### Fixed


- **The README claimed object stores nobody had run against.** It told an operator
  that IT provides the store "(MinIO on real disk, AWS S3, GCS)" and that the `s3`
  extra covers "S3, MinIO or GCS". Neither GCS nor AWS S3 proper has been run
  against — `docs/live-verification.md` records Lakekeeper + MinIO, now Silo — and
  the `s3` extra is not what makes a bucket work, since `s3` and `gs` both prefer
  `PyArrowFileIO`.

  Replaced with a **Verified against** table naming each store's real status,
  including the ones verified elsewhere (Garage, in ExperienceFlow's end-to-end
  ELT testing) and the ones simply not run against. `test_every_extra_the_readme_names_exists`
  now ties the install table to `pyproject.toml` in both directions. (ZMBNI-85)
- **`target_file_size_bytes` was ignored on the streaming write path.** PyIceberg's
  writer bin-packs a `RecordBatchReader` by the table property
  `write.target-file-size-bytes`, falling back to its own 512MB default — so the
  configured value was honoured when an unpartitioned chunked rewrite bin-packed
  locally and silently ignored when it delegated. One config key, two meanings,
  decided by whether a table happened to be partitioned. A 16MB target produced
  **1 output file one way and 14 the other** from identical input. The resolved
  target now travels with the metadata handed to the writer. (ZMBNI-16)

## [0.3.0] - 2026-08-13

What the first publication exposed: two defects only a real install could show,
and an extras list that had accumulated one entry doing nothing and two named the
wrong way round. A minor rather than a patch because of the third of those --
`spark` now means something different, and a version number is the only warning
anyone gets.

### Security

- **Pre-release security review run against `v0.2.0..HEAD`** — the first under
  [docs/releasing.md §3a](docs/releasing.md), now step 0 of the release
  checklist. All eight checks clean: no secret reaches a log, `repr`, exception
  or the process table; the credential-literal guard was mutation-verified; no
  destructive default moved; the reclaim invariants still abort (70 tests); every
  engine identifier is quoted; **zero** packages added, removed or version-changed
  in `uv.lock`; the wheel and sdist carry no `.env`, catalog, warehouse or data
  file; and the release workflow still publishes from OIDC with no stored secret.
  Two observations recorded rather than fixed, neither a blocker: GitHub Actions
  are pinned to movable tags rather than commit SHAs (ZMBNI-1817), and `spark-lib`
  still floors at `pyspark>=3.5` where the Connect client requires `>=4.0`.

### BREAKING

- **`spark` is now the Spark Connect *client*; the embedded library is
  `spark-lib`.** `spark` used to install `pyspark` -- 472MB and a JDK -- while
  the client hid behind `spark-connect`, a name nobody guessed. That was
  backwards: driving a Spark you already have is the common case, and it is what
  `trino` means for Trino, so the two engines now read the same way.

  **If you install `iceberg-zamboni[spark]`** and used a *local* session
  (`--spark-master local[*]`), switch to `iceberg-zamboni[spark-lib]`. If you
  used `--spark-remote`, you now get a 13MB install instead of a 472MB one and
  need no JDK.
  **If you install `iceberg-zamboni[spark-connect]`**, that extra is gone;
  use `spark`. ZMBNI-1816.

- **The `bucket` extra is removed.** It installed nothing: `pyiceberg[pyarrow]`
  is a hard dependency and already requires `pyiceberg-core`, so `[bucket]` only
  restated that with a looser floor. `pip install "iceberg-zamboni[bucket]"` now
  warns that the extra is unknown and installs exactly what it installed before.
  **Nothing to do** -- bucket-partitioned tables work with a plain install, and
  did before. Removing it rather than keeping an inert alias, because an extra
  that exists and does nothing reads as a warning about a problem that does not
  exist. ZMBNI-1815.

### Fixed

- **The demo told new users to run a command that does not exist.** Every "run X
  next" hint said `./bin/zamboni-demo` -- right in a checkout, a dead path for
  anyone who ran `pipx install iceberg-zamboni`, where the command is bare
  `zamboni-demo`. `invocation()` now keys off the same signal as
  `default_inputs()` and `default_root()`, and an AST guard fails the build if
  the literal comes back. ZMBNI-1811.

- **The PyPI page had no links.** `[project.urls]` was missing entirely, so the
  published page carried no Homepage, Repository, Changelog or Issues link. That
  is worse here than usual: the docs are deliberately not shipped in the wheel
  and are meant to be reached by link. PyPI metadata cannot be edited in place,
  which is what makes this a release rather than a commit. ZMBNI-1812.

### Changed

- **The PyIceberg 0.12 position is stated without drama.** 0.11.x is fully
  supported; each 0.12 release candidate is tested as it appears; issues found
  are reported upstream and fixed, and the supported range widens when a release
  passes. The README section is now a one-row table naming the open issue
  ([#3758](https://github.com/apache/iceberg-python/issues/3758)) and its fix
  ([#3780](https://github.com/apache/iceberg-python/pull/3780)) -- those are the
  source of detail, so there is no second copy here to keep current.
  ZMBNI-1814.

- **The README said Spark was "declared but not yet implemented".** It has been
  implemented and verified against Spark 4.0.4 since 0.2.0. Spark now leads the
  engine section with its own install line, ahead of Trino, because it is the
  more complete of the two -- it Z-orders and Trino does not.

## [0.2.0] - 2026-08-12

**Three engines, a public repository, and a name on PyPI.** 0.1.0 was one
maintainer over PyIceberg; this release adds Trino and Spark behind the same six
verbs and the same `table-config.json`, makes `maintenance` a single command an
application or a cron line can call, and publishes the result as
`iceberg-zamboni`.

The BREAKING section is longer than a 0.x release would like. Most of it is the
cost of those two facts: a distribution rename, a config file that had to grow a
namespace level once one warehouse was not the only shape, and secrets that had
to stop being command-line flags before anyone's process table was the place
they lived. Each entry names what to change.

### Published

- **The repository is public: [github.com/paulcaron16k/Zamboni](https://github.com/paulcaron16k/Zamboni).**
  Created private, pushed, CI verified green, then flipped — nothing was visible
  until it was known to build.

- **CI has now run, and the first run was green.** All six jobs, including
  `dev-stack` (a real Lakekeeper, Postgres and MinIO plus the demo end to end)
  and `spark` (a built Spark Connect server with the Iceberg runtime). The CI
  badge is in the README for the first time, because now it reports a result
  rather than making a claim.

### Added

- **`zamboni maintenance`** — one command that runs the six operations in the
  runbook order over every configured table, exiting with the worst code any of
  them produced. This is the DevOps entry point: with `./zamboni.yml` and
  `./.env` present, a cron line is a `cd` and a command. `--status` reports file
  counts and bytes before and after.
- **`--profile` and `--env`** — non-secret configuration in `zamboni.yml`,
  credentials in `.env`, both discovered in the working directory. Templates are
  committed as `zamboni.yml.sample` and `env.sample`. Unknown profile keys are
  refused rather than ignored.
- **`zamboni warehouses`** — the catalog's warehouses, one per line, as input to
  a crontab generator. Zamboni does not schedule anything, and
  [docs/devops.md](docs/devops.md) explains why that boundary is deliberate.
- **[docs/devops.md](docs/devops.md)** — the cron line, the multi-tenant layout
  (`$ZAMBONI_ROOT/configs/{warehouse}/table-config.json`), and why per-warehouse
  invocation beats one loop over the fleet.
- **A maintainer interface, and `--engine`.** The six operations are Iceberg's,
  not Zamboni's; Trino and Spark implement most of them already. `LocalMaintainer`
  is the PyIceberg engine, extracted with no behaviour change. `TrinoMaintainer`
  and `SparkMaintainer` are not implemented, but their declared capabilities are
  real — `zamboni engines` reports what each would refuse, and why, before either
  is written.
- **`zamboni engines`** — per-engine, per-operation support, previewability and
  limitations.
- **`--engine spark`** — all six operations over the Iceberg Spark procedures,
  including Z-order, which Trino cannot do. Needs the optional `zamboni[spark]`
  extra (a JVM and ~300MB). Verified against a live Spark 3.5.9 driving
  Lakekeeper and MinIO.

  Three things behave differently from Trino and are declared rather than
  smoothed over: `older_than` is a **typed literal timestamp computed on the
  client**, because a `CALL` argument cannot be an expression — so a fast clock
  expires more than intended; `remove_orphan_files` refuses any interval under
  24 hours, and refuses exactly 1 day too, since the timestamp is evaluated
  moments after it is computed; and it **lists with Hadoop FileSystem rather
  than Iceberg FileIO**, so it needs its own `spark.hadoop.fs.s3a.*`
  credentials even though every other operation runs on the catalog's vended
  ones.

  The timestamp carries an **explicit `+00:00` offset**. A bare wall-clock is
  read in `spark.sql.session.timeZone`, not UTC — measured against a live
  session in `America/New_York`, every expiry cut four hours deeper than asked,
  and a 1-day orphan guard fell under Spark's 24-hour floor. Setting the
  operator's session timezone would have been the wrong fix; the offset makes
  the literal unambiguous without touching their session.

- **`--engine trino`** — five of the six operations, over `ALTER TABLE … EXECUTE`.
  Needs the optional `zamboni[trino]` extra. Configure with `--trino-host`,
  `--trino-port`, `--trino-user`, `--trino-catalog` and `--trino-version`, or the
  matching `ZAMBONI_TRINO_*` variables. `remove-dangling-deletes` is refused:
  Trino has no equivalent.

  Two things translate rather than pass through, both found by running against a
  real Trino rather than by reading its documentation. Metadata retention uses
  Trino's `max_previous_versions` and `delete_after_commit_enabled`, because the
  Iceberg property names are refused outright — even through `extra_properties`.
  And `retain_last` (our `min_snapshots_to_keep`) only exists from **Trino 479**,
  so it is gated on `--trino-version` and its loss is reported rather than
  silent.

- **`--spark-remote`, `--spark-master` and `--spark-catalog`** — Spark had no
  CLI flags at all: the maintainer read `remote`, `master` and `catalog` from
  options that nothing on the command line ever populated, so `--engine spark`
  was reachable and unconfigurable, and `--trino-catalog` was silently
  configuring Spark. Engine options are now built per engine.

- **`zamboni[spark-connect]`** — the Spark engine over Spark Connect. This is
  `pyspark-client`, ~1.5MB of pure Python against pyspark's 434MB, and it starts
  no JVM, so the machine's Java version stops mattering. Mutually exclusive with
  `zamboni[spark]`: both provide the `pyspark` package. Needs a Spark 4 server.

  With Connect the Iceberg extensions and the S3 credentials `remove-orphans`
  lists with belong to whoever operates the server — `spark.hadoop.*` is read
  when that server builds its Hadoop configuration, so Zamboni cannot supply
  them at call time and `zamboni doctor` cannot check them.

- **A Spark Connect server in the dev stack**, in its own `spark` profile
  alongside Trino's, plus a CI job that runs six live tests against it. The
  Spark maintainer's automated coverage was previously the SQL strings it
  generated and nothing else, which is how a timezone defect reached review.
  Its session timezone is deliberately not UTC, because a UTC server cannot
  distinguish a correct timestamp literal from one missing its offset.

- **[docs/user_guide.md](docs/user_guide.md)** — four ways to run Zamboni, for
  two audiences. A capability table that leads with Z-order, because that is the
  row a small deployment should choose an engine on and the one where the
  obvious choice (Trino) is the wrong one. Secrets posture, a multi-warehouse
  SaaS loop, and transient-engine scripts for Trino and Spark.

- **A public API.** `zamboni.__all__` was compaction-only, so an application
  that wanted to expire snapshots had to import `zamboni.expire` — a private
  path. It now exports the maintainer interface, the config types and the local
  operation classes, and states the compatibility promise on the list itself.

- **`zamboni table-config generate|validate|summary`** — `generate` writes a
  config describing the catalog *as it is today*, so the first run against it
  changes nothing but file sizes. `summary` answers what `validate` does not:
  what the file would *do*, marking every value that came from a default,
  naming what an unset knob resolves to instead of printing `None`, and
  flagging the settings that silently do nothing on the wrong engine.
  `validate-config` remains as an alias.

- **[docs/runbook-dev.md](docs/runbook-dev.md)** — the developer half of the
  runbook: running each step by hand, the six-verb order and why each position
  matters, cadence arithmetic, sizing the orphan guard, the dev stack.
  [docs/runbook.md](docs/runbook.md) is now what an operator opens when a cycle
  has failed — exit codes first, getting a stack trace out of cron, table
  status, a health check, and common failures.

- **`LayoutFeature` and `MaintainerCapabilities.layout`** — Z-order, sort,
  partition evolution and output-size control are layout *settings* rather than
  verbs, so `OperationSupport` had nowhere to record them and they existed only
  as prose inside `compact`'s limitations. Each engine now declares them, and
  `zamboni engines` prints them. `zamboni table-config summary` derives its "not
  available on: trino" warnings from those declarations instead of a hardcoded
  string that would have gone stale the day Trino gained Z-order.

### Changed

- **`MemoryMode.CHUNKED` now bounds peak memory**, which it has always claimed
  to and never did. Compaction reads **one data file at a time** instead of
  handing PyIceberg the whole task list. That mattered because
  `ArrowScan.to_record_batches` materialises each data file into a list before
  yielding any of it, and drives that with `executor.map`, which submits every
  task at once and returns results in order — so files that finished early sat
  in memory waiting for the consumer, and peak grew with the group.

  Measured end to end with file size held at ~28MB while the group grew 4×:

  | Group | before | after |
  |---|---|---|
  | 224 MB | +822 MB | **+541 MB** |
  | 447 MB | +1088 MB | **+527 MB** |
  | 894 MB | +1111 MB | **+577 MB** |

  Flat is the point: peak is now set by the largest data *file*, so a partition
  larger than RAM compacts. It applies to the CHUNKED path only, because it
  costs time.

  That cost was then measured against object storage rather than local files,
  since the parallelism being given up is what hides network latency — MinIO
  through Lakekeeper with vended credentials, 228MB in 96 files, with a proxy
  injecting per-request RTT: 1.12× at 0ms, 1.26× at 10ms, 1.39× at 30ms. All of
  it was serialised round trips, which is what the read-ahead window below gives
  back.

- **`read_ahead_bytes` (64MiB) and `max_read_ahead_files` (8)** — a bounded
  window of files in flight, so CHUNKED is no longer slower than reading
  everything at once:

  | RTT | one file at a time | windowed | unbounded |
  |---|---|---|---|
  | 10 ms | 20.8 s | **15.3 s** | 15.9 s |
  | 30 ms | 36.2 s | **25.8 s** | 26.3 s |

  The window is sized in **bytes rather than files**, so it adapts: many small
  files get real concurrency — the case with the most round trips to hide —
  while a few large ones fall back towards one at a time, the case where memory
  binds. Peak stays bounded by the window rather than the group (692/840/784MB
  as a 28MB-file group quadrupled, against 822/1088/1111MB unbounded), at about
  70% of the unbounded peak rather than the 60% strictly-serial reads managed.
  Set `read_ahead_bytes=0` to restore those.

  A group cap would also have bounded memory and was **rejected**: clustering
  quality is a function of how many rows the sort can see at once, so N
  sub-groups would produce N overlapping ranges and silently degrade every
  Z-ordered table. Bounding the read avoids that — DuckDB still receives the
  whole group and spills its sort to disk.

- **`memory_budget_bytes` default lowered from 1GiB to 256MiB.** This is the
  size above which `AUTO` chooses CHUNKED. The old value predates CHUNKED
  bounding anything: crossing it bought nothing, so it was set high to avoid a
  slower path for no benefit. `IN_MEMORY` on a 1GiB group measures ~2.3GiB of
  peak growth, which is more than a small host has. Raise it if you have memory
  to spare and would rather have the speed.

- **`--read-ahead-bytes` and `--max-read-ahead-files`** — the two settings
  added above, now reachable from the command line. They shipped as dataclass
  fields wired into the backend with no flag, so an operator could not use them.

- **A complete controls reference** in [docs/user_guide.md](docs/user_guide.md):
  all four places a setting can live and which owns what, plus two worked
  configurations — general data, and day-partitioned event data with day→month
  evolution. Both are loaded by the test suite, so they cannot rot against the
  schema.

- **[SECURITY.md](SECURITY.md) and [CONTRIBUTING.md](CONTRIBUTING.md).** The
  security policy treats data loss as its first category and says plainly that a
  report does not need to be attacker-triggerable to count — a logic error that
  makes a live file look unreferenced fires without anyone trying. The
  contributing guide writes down the conventions that were previously visible
  only by reading commits.

- **An SPDX tag on every source file.** `# SPDX-License-Identifier: Apache-2.0`,
  one line, with a pre-commit hook that fails on a file without it. Chosen over
  the full Apache header (520 lines, 4.5% of the codebase, 76% of the smallest
  module) and over nothing at all: the tag gives the machine-readable provenance
  that survives a file being copied out, at a fifteenth of the cost.

- **A `Secrets` section covering all four deployment shapes** — cron, the Python
  API, a subprocess, and Airflow — in
  [docs/user_guide.md](docs/user_guide.md). They leak in different places, and
  the guide previously covered only cron.

- **The README is written for someone who has not decided yet.** It opens with an
  install line, a **Status** block (0.x, one author, CI written and never
  executed, the PyIceberg cap) and a what-it-is-and-is-not list, instead of
  opening with the evidence that nothing else does this. No CI badge: a badge
  that has never run is a claim.

- **`trino:` and `spark:` blocks in `zamboni.yml`.** A host, a port, a user name
  and a catalog name are not secrets, and that file is defined as everything
  which is not one — but the profile refused those keys, so they could only come
  from a flag or `.env`. Keys are allow-listed per engine and there is
  deliberately none for a password.

- **Spark settings in `env.sample`**, which documented five `ZAMBONI_TRINO_*`
  variables and no Spark equivalent.

- **`maintain()` — the CLI's `maintenance` run, callable from Python.**

  ```python
  from zamboni import CatalogSession, maintain

  report = maintain(session, table_config="table-config.json", commit=True)
  raise SystemExit(report.exit_code)
  ```

  The loop lived only in `cli.py`, and the user guide told integrators to write
  their own — so the operation order, the `fulfilled_by` skip, which exceptions
  are refusals rather than failures, and when to stop after a safety abort all
  existed twice. Now one implementation, with the CLI as a printing adapter over
  it. `report.exit_code` is the number `zamboni maintenance` would have exited
  with, and a test pins that. `commit=False` is the default, matching the rule
  that nothing commits without `--yes`.

### Fixed

- **`bin/zamboni` and `bin/demo` were broken by the distribution rename.** They
  embed the project as a path dependency, and uv refused it: *"Package metadata
  name `iceberg-zamboni` does not match given name `zamboni`"*. Testing the wheel
  had not caught it, because the wheel is not what `bin/` builds.
  `scripts/build-executable.py` duplicated `[project.scripts]` and hardcoded the
  distribution name in `[tool.uv.sources]`; both now come from
  `pyproject.toml`. `bin/demo` is consequently **`bin/zamboni-demo`**, matching
  the console script a `pip install` puts on your PATH.

- **`zamboni-demo` shipped as a command that could not run.** It resolved the
  demo's input data relative to the source tree, so an installed copy died on an
  unhandled `FileNotFoundError` pointing inside `site-packages`, and no data was
  in the wheel to find. The 17 input files (212 KB) now ship, and reads are
  separated from writes so nothing is ever written into `site-packages` — the
  demo writes to `./zamboni-demo/` when run from an install, and keeps using
  `data/healthims/` in a checkout. `pipx install "iceberg-zamboni[sql]" &&
  zamboni-demo next-day` now works with no clone.

- **Manifest-pruning safety is decided by behaviour, not by a private symbol
  name.** The probe asked whether
  `_SnapshotProducer._build_delete_files_partition_predicate` existed. That
  method is present on PyIceberg `0.12.0rc1`, **which corrupts data**, and on
  the builds that fix it — its behaviour changed while its name did not, so no
  name-based check could tell them apart. Zamboni now runs the smallest
  operation that would go wrong (two rows in a day-partitioned table, replace
  one, count) and looks at the result. `0.11.1` does not prune and short-circuits
  at 3ms; a build that does prune pays ~1.7s once per process. `zamboni doctor`
  reports whether the answer was observed or assumed.

  This also unblocks PyIceberg 0.12: the unmodified suite passes against it —
  496 tests plus 31 against live Lakekeeper, MinIO, Trino and Spark — where
  before, 83 failed for this one reason.

- **`.env` is now looked for under `$ZAMBONI_ROOT`**, after `--env` and
  `./.env` — the same order the profile already used. `docs/devops.md` puts the
  fleet-wide `.env` there, so the documented multi-tenant layout worked only
  when the cron line's `cd` made the working directory and `$ZAMBONI_ROOT` the
  same place; from anywhere else the symptom was a run with no credentials
  rather than an error. A foreign `.env` in the working directory no longer
  masks the fleet's, and finding none remains legal.

- **Spark addressed a nested namespace as one dotted identifier**, which it
  rejects. Verified against live servers: Spark needs one quoted part per level
  (`` `ice`.`a`.`b`.`events` ``) and refuses a dot inside a part; **Trino needs
  exactly the opposite** (`"ice"."a.b"."events"`) and refuses the per-level form
  with "Too many dots in table name". Trino's existing code was correct and is
  unchanged. Two engines, mutually incompatible spellings of the same table.

- **`docs/devops.md` documented an `--all-warehouses` flag that does not exist**,
  including what its `--help` said. The claim is removed rather than the flag
  added — every argument in that section is an argument against a loop inside
  Zamboni.

- **The README's first code sample carried a credential-shaped literal.** A
  document telling operators to keep secrets out of files and command lines
  cannot open with one pasted into a code block — anyone copying the sample
  inherited the habit. Samples read from the environment now, and
  `test_no_document_carries_a_credential_shaped_literal` fails on a regression.

- **The CI section claimed four jobs when there are five**, and read as though
  it were green. It now says plainly that it has never executed.

- **`S3Settings` printed its secret access key in `repr()`.** A frozen dataclass
  prints every field, so the key would appear in any traceback rendered with
  locals, any `logger.debug("%s", settings)`, and any error aggregator. Nothing
  in this package logs it, which is why it had gone unnoticed. Redacted; the key
  *id* is kept, since that is what identifies a wrong credential.

- **Secrets passed as flags are now warned about.** `--token`, `--credential`
  and `--s3-secret-access-key` put a value on the command line, where any local
  user can read it from `ps` or `/proc/<pid>/cmdline` — confirmed by reading one
  back — and where shell history keeps it. A warning rather than a refusal,
  because an interactive one-off is a legitimate use.

- **A group- or world-readable `.env` is now warned about.** The guide has always
  said `chmod 600`; nothing checked.

- **`--memory-budget-bytes` ignored the default it was supposed to have.** The
  flag hardcoded `1 << 30` while `CompactionConfig` said 256MiB, so the
  threshold lowered in this release reached Python callers and **not the CLI** —
  every command-line run kept the old 1GiB behaviour. CLI defaults now come from
  the dataclass instead of being repeated as literals.

- **Z-order was unreachable from the CLI on any engine but the local one.**
  `table-config.json` ordering was translated into a compaction config only on
  the local path, so `--engine spark --table-config …` silently compacted
  without the ordering the file asked for. The translation now happens for every
  engine.

### BREAKING

- **The distribution is now `iceberg-zamboni`.** The import is still `zamboni`
  and the repository is still `Zamboni`; only the PyPI name changes, because
  `zamboni` there is a dormant registration by an unrelated project. Install
  with `pip install "iceberg-zamboni[s3,sql]"`.

- **The `demo` console script is now `zamboni-demo`.** Installing the package
  put a bare `demo` on the user's PATH, which no library should claim globally —
  and the collision would have been silent, with whichever package installed
  last winning. `./bin/demo` inside the repository is unchanged.

- **`table-config.json` is version 2: warehouse -> namespace -> table.** The file
  now has the shape every data engineer already has — an Iceberg warehouse is a
  Postgres/Snowflake **database**, a namespace is a **schema** — instead of a
  dotted key whose split had to be guessed:

  ```json
  {"version": 2, "warehouse": "acme",
   "namespaces": {"analytics": {"tables": {"events": {}}}}}
  ```

  `warehouse` is required and **asserts** rather than selects: `--warehouse`/`--db`
  or the per-customer directory chooses, and a file naming a different one stops
  the run. Table names may not contain a dot. A dot in a *namespace* means
  nesting, unambiguously. Version 1 files are refused with a message naming the
  shape rather than a generic unknown-key error; there is no migration, because
  nothing has shipped against it.

- **`--catalog` is not a flag**, and will not be: it already means the engine's
  catalog in `--trino-catalog`/`--spark-catalog`, and a Singer catalog file in
  `from-catalog`. Use `--warehouse`, or its alias **`--db`**.

- **`table-config generate` and `from-catalog` require `--warehouse`/`--db`.**
  Without it they could emit a file that fails its own validation.

- **`--token`, `--credential` and `--s3-secret-access-key` are removed.** A
  value on a command line is readable by every local user from `ps` or
  `/proc/<pid>/cmdline` — confirmed by reading one back — and shell history
  keeps it. Set `ZAMBONI_TOKEN`, `ZAMBONI_CREDENTIAL` or
  `ZAMBONI_S3_SECRET_ACCESS_KEY` instead. The flags still parse, only to exit 2
  naming the variable, so a script that used them says what to change rather
  than `unrecognized arguments`. `--s3-access-key-id` is kept: a key id is an
  identifier, not a secret.

- **A `.env` readable by group or other now stops the run.** It was a warning in
  the same release; a warning on a nightly cron job is a line in a log nobody
  opens. `chmod 600` — or `0400`, which also passes, since the check is for
  group and other access rather than an exact mode.

- **Only `ZAMBONI_*` entries are read from a `.env`.** Such a file is very often
  shared with docker compose or a framework, and loading all of it meant Zamboni
  silently altering the environment of everything downstream. A discovered file
  with no `ZAMBONI_*` entries is now treated as not ours and ignored entirely;
  the same file named with `--env` is an error, because there you meant it.

### SAFETY

- **Spark identifiers containing a backtick could target a different table.**
  The plain string a Spark procedure takes was derived by stripping every
  backtick off the quoted form, but `quote()` doubles an embedded backtick to
  escape it — so ``we`ird.ta-ble`` reached `remove_orphan_files` and
  `expire_snapshots` as `weird.ta-ble`, a different table, with no error. Found
  by an independent review before any release carried it. The plain form is now
  built from the original name and never by unquoting.

- **Spark compaction ignored the dangling-delete settings.** The
  `remove-dangling-deletes` option was hard-coded `true`, so an operator who
  disabled that removal in `table-config.json`, or set `dangling_delete_policy:
  block` specifically so compaction would refuse rather than touch delete files,
  got them deleted anyway and silently. It now follows the config, and the
  coupling is declared in `zamboni engines` so the side effect is discoverable
  from `compact` rather than only from the operation it rides on.

- **PyIceberg is now capped at `<0.12`.** 0.12 corrupts data on a partitioned
  `upsert`: it leaves the row it replaced *and* duplicates one it never touched,
  with no error. Reproduced in 25 lines and filed upstream as
  [apache/iceberg-python#3758](https://github.com/apache/iceberg-python/issues/3758).
  The previous `>=0.11.1` had an open upper bound, so the day 0.12 published,
  any `uv lock --upgrade` would have pulled it in without anyone touching this
  code. The cap lifts when 0.12 is released *and* the regression is fixed.

- **The equality-delete capability probe could report a false positive.** It
  inspected `DataScan._plan_files_local` for PyIceberg's refusal string. That
  method holds the guard inline in 0.11.1, but newer PyIceberg extracted the
  planner and left it a five-line delegation — so the probe found nothing and
  reported equality deletes as *readable* while the refusal was alive one call
  deeper. On the probe whose job is stopping compaction from resurrecting
  deleted rows. It now searches the whole `pyiceberg.table` module, and a test
  fails if it is ever narrowed back.

- **Partition evolution no longer relies on upstream manifest pruning.** Newer
  PyIceberg appends a manifest its partition-predicate evaluator does not match
  *verbatim*, entries being deleted included — which duplicated rows on a
  multi-spec commit. `_surviving_manifests()` matches entries directly instead.
  Correct on 0.11.1 and on 0.12; no behaviour change on the released line.

- **Orphan removal now refuses when another table shares this table's location.**
  Previously it deleted that table's files. `0.1.0` scoped the sweep to the
  table's own roots, which prevents a warehouse-wide sweep but does not prevent a
  second table living *inside* those roots — its files are then unreferenced here
  and live there, and were deleted once past the age guard.

  **This needs no misconfiguration.** A default location is derived from the table
  name *at creation time*; `rename_table` rewrites the catalog entry and moves no
  files; creating the freed name derives the same location again. In the
  reproduction, renaming `db.orders` to `db.orders_v2` and re-creating
  `db.orders` left two live tables in one directory, and maintaining the new one
  deleted all nine files of the old one, including its current metadata — the
  table became unreadable.

  **If you have run `remove-orphans` on a warehouse where any two tables share or
  nest locations, check those tables before upgrading is any comfort:** the data
  is already gone, and `expire` is unaffected (it never lists storage). Catalogs
  that derive locations from a table UUID rather than its name — Lakekeeper does —
  cannot produce the rename collision, though an explicit `location` or a
  `write.data.path` pointing into another table still can.

  The check costs one metadata read per table in the catalog and runs before the
  listing. A catalog that cannot be enumerated now aborts the run rather than
  proceeding blind. ZMBNI-507, design.md §6.6 invariant 4, FR-7.18.

## [0.1.0] - 2026-08-03

The initial implementation. It has no released predecessor, so nothing here is
described as a change *from* anything.

**Why 0.1.0 and not 1.0.0.** The scope is delivered and every operation has been
verified against a live Lakekeeper and MinIO, so a 1.0 would have been defensible.
It is deliberately not that, for one reason and two specifics. The reason is
asymmetry: 0.x costs nothing and can be followed by 1.0.0 at any time, whereas a
promise cannot be withdrawn — and the first genuine correction to a destructive
default would then have to be either 2.0.0 or a quiet slip into a minor release,
which would make [docs/releasing.md](docs/releasing.md) untrue. The specifics are
that CI has never executed (this repository has no remote — ZMBNI-905), so the
honest claim is "every check passes on one machine, one Python, one live
Lakekeeper"; and that the `table-config.json` schema and the defaults deciding
what gets deleted have had exactly one author and one five-day dataset. 1.0.0
follows a green CI run and a maintenance cycle against a warehouse we did not
build.

### Added

**Compaction.** Rewrites small data files into target-sized ones per
`(spec_id, partition)`, committing the whole run in a single `replace` snapshot —
matching Iceberg's own `partial-progress.enabled=false` default. `--partial-progress`
commits per group instead. Peak memory is approximately one output file
regardless of table size, via DuckDB spill.

**Merge-on-read correctness.** Preserves live rows rather than physical rows, so
compaction never resurrects a row a position delete had removed.

**Ordering.** The table's declared sort order, and multi-key Z-order via Morton
encoding expressed as DuckDB SQL. `sort_order_id` is stamped only when the output
genuinely satisfies the order.

**Partition evolution.** Condenses aged fine-grained partitions — days into
months — by adding a coarse spec without making it the default, so new data keeps
landing daily. Compound specs evolve when exactly one field matches the rule's
granularity; two fields of the same granularity are refused, because
`older_than_days` measures from a window end and two fields give two answers.

**Storage reclamation.** Snapshot expiry implementing the spec's five-step
retention algorithm, including `max-ref-age-ms`, then deleting the file-set
difference — PyIceberg's `expire_snapshots()` implements almost none of the
algorithm and deletes no files. Orphan-file removal with a 3-day mtime guard,
list-before-reachable ordering, and invariants that abort rather than delete when
its own view of storage looks untrustworthy.

**Metadata hygiene.** Dangling-delete removal, manifest regrouping by partition
so predicates prune, and `metadata.json` retention via the Iceberg
`write.metadata.*` properties.

**Configuration.** `table-config.json` covering partitioning, evolution,
ordering, sizing and retention, with unknown keys rejected and contradictions
refused at load. `from-catalog` derives a starting config from a Meltano/Singer
catalog.

**CLI.** Eleven verbs. Five never touch a table; the six that mutate follow one
rule with no exceptions — **without `--yes`, nothing is committed** — and each
says on stdout that it is previewing. `--version` reports zamboni, PyIceberg and
Python, because the first alone does not identify behaviour.

**Dev stack.** Lakekeeper, Lakekeeper UI, Postgres and MinIO on shifted ports, so
it coexists with an existing deployment. Every operation has been verified
against it and against a live Lakekeeper 0.13.1 + MinIO — see
[docs/live-verification.md](docs/live-verification.md).

**Operator runbook.** [docs/runbook.md](docs/runbook.md): the six-verb order and
why each position matters, cadence derived from the retention windows, how to
size the orphan guard by measurement, and recovery per failure mode.

### Refused by design

Not limitations discovered late — each is a deliberate refusal with a stated
reason, and each exits non-zero rather than doing something surprising:

- **Format version 1** is blocked.
- **Format version 3** is blocked for row rewriting, because row lineage
  (`_row_id`, `_last_updated_sequence_number`) cannot survive a scan-and-rewrite.
  Metadata-only operations stay allowed.
- **Equality deletes** are blocked where the installed PyIceberg cannot read them.
- **Unsafe PyIceberg builds** are refused by structural capability probes rather
  than version comparison.
