"""Days-to-months partition evolution.

The hazard this module guards is quiet: committing month-partitioned files
through PyIceberg's stock producer writes them into a manifest declared under
the table's *day* spec. Reads still work -- a partition tuple is only consulted
when pruning -- so the corruption surfaces later, as wrong results from a
predicate. Every test here therefore checks manifest/file spec agreement, not
just row counts.
"""

from __future__ import annotations

import datetime as dt

import pyarrow as pa
import pytest
from pyiceberg.manifest import ManifestEntryStatus
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import IntegerType, NestedField, StringType, TimestampType

from zamboni import CompactionConfig, TableCompactor
from zamboni.evolution import plan_evolution
from zamboni.profile import profile_table
from zamboni.tableconfig import EvolutionRule, PartitionEvolution, TableConfig, TableSettings

TS_SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=False),
    NestedField(2, "ts", TimestampType(), required=False),
)
TS_ARROW = pa.schema([pa.field("id", pa.int32()), pa.field("ts", pa.timestamp("us"))])

DAY_SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day")
)


@pytest.fixture
def daily(session):
    """Day-partitioned: 8 old days (Jan 2026) and 2 recent days."""
    tbl = session.catalog.create_table(
        "db.daily", schema=TS_SCHEMA, partition_spec=DAY_SPEC, properties={"format-version": "2"}
    )
    today = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    for d in range(1, 9):
        tbl.append(pa.table({"id": [d], "ts": [dt.datetime(2026, 1, d)]}, schema=TS_ARROW))
    for offset in (1, 2):
        tbl.append(
            pa.table(
                {"id": [100 + offset], "ts": [today - dt.timedelta(days=offset)]},
                schema=TS_ARROW,
            )
        )
    return session.catalog.load_table("db.daily")


def settings(enabled: bool = True, older_than_days: int = 90) -> TableSettings:
    return TableSettings(
        partition_evolution=PartitionEvolution(
            enabled=enabled,
            rules=(
                EvolutionRule(
                    from_transform="day", to_transform="month", older_than_days=older_than_days
                ),
            ),
        )
    )


def manifest_spec_agreement(tbl) -> list[tuple[int, int]]:
    """(manifest spec id, file spec id) for every live data file.

    A mismatch is the corruption this feature can silently produce.
    """
    from pyiceberg.manifest import DataFileContent

    tbl.refresh()
    pairs = []
    for manifest in tbl.current_snapshot().manifests(io=tbl.io):
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=True):
            if entry.data_file.content == DataFileContent.DATA:
                pairs.append((manifest.partition_spec_id, entry.data_file.spec_id))
    return pairs


def test_plan_selects_only_aged_partitions(session, daily):
    profile = profile_table(daily)
    plan = plan_evolution(daily, settings(), profile.live_files)

    assert len(plan.groups) == 1
    group = plan.groups[0]
    assert group.label.endswith("2026-01")
    # The two recent days must be left alone.
    assert len(group.files) == 8


def test_disabled_evolution_plans_nothing(session, daily):
    plan = plan_evolution(daily, settings(enabled=False), profile_table(daily).live_files)
    assert plan.is_empty
    assert any("enabled is false" in reason for _, reason in plan.skipped)


def test_retention_window_protects_recent_data(session, daily):
    # A 20-year window means nothing has aged out yet.
    plan = plan_evolution(
        daily, settings(older_than_days=365 * 20), profile_table(daily).live_files
    )
    assert plan.is_empty


@pytest.mark.parametrize("library_honours_spec", [True, False], ids=["library", "fallback"])
def test_evolution_condenses_days_into_a_month(session, daily, monkeypatch, library_honours_spec):
    """Both ways of writing an added file under its own spec, through one assertion set.

    The behaviour lives in the maintenance fork's library, and
    `MultiSpecReplaceFiles` carries a fallback for a build without it -- a
    `pip install iceberg-zamboni` off PyPI resolves stock PyIceberg, because
    `[tool.uv.sources]` does not reach wheel metadata.

    Parametrised because on this repository's own CI the probe is **true**, so
    the fallback is dead code here and would never be exercised by an ordinary
    run. A fallback nobody runs is a fallback nobody can rely on; forcing the
    probe false runs the real committer through it.
    """
    from dataclasses import replace as _replace

    from zamboni import evolution as _evolution
    from zamboni.capabilities import detect as _detect

    if library_honours_spec and not _detect().added_files_honour_spec:
        # Forcing the probe True on a library that does not do it is not a
        # configuration that can exist: the override steps aside and the commit
        # writes an evolved file under the wrong spec. Skipping proves the probe
        # is load-bearing rather than decorative -- the same reason
        # `test_unpartitioned_chunked_output_is_correct_either_way` skips its
        # streaming half on a build with no streaming writer.
        pytest.skip("installed PyIceberg does not honour an added file's own spec")

    probes = _replace(_detect(), added_files_honour_spec=library_honours_spec)
    monkeypatch.setattr(_evolution, "detect", lambda: probes)

    before_ids = sorted(daily.scan().to_arrow()["id"].to_pylist())
    config = TableConfig(warehouse="w", defaults=settings())

    result = TableCompactor.from_table_config(
        session, "db.daily", config, base=CompactionConfig()
    ).execute()

    assert result.evolved, "no evolution group ran"
    tbl = session.table("db.daily")
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == before_ids

    after = profile_table(tbl)
    # 8 daily files became 1 monthly file; the 2 recent days are untouched.
    assert len(after.live_files) == 3

    specs = {f.spec_id for f in after.live_files}
    assert len(specs) == 2, f"expected day and month specs to coexist, got {specs}"


def test_new_data_still_lands_in_the_daily_spec(session, daily):
    config = TableConfig(warehouse="w", defaults=settings())
    TableCompactor.from_table_config(session, "db.daily", config).execute()

    tbl = session.table("db.daily")
    default_spec = tbl.spec()
    assert len(default_spec.fields) == 1
    assert str(default_spec.fields[0].transform) == "day", (
        "evolution must add the month spec without making it the default, or new "
        "writes would lose day-level pruning"
    )


def test_manifest_spec_matches_file_spec(session, daily):
    """The corruption check: a month file must live in a month-spec manifest."""
    config = TableConfig(warehouse="w", defaults=settings())
    TableCompactor.from_table_config(session, "db.daily", config).execute()

    pairs = manifest_spec_agreement(session.table("db.daily"))
    mismatched = [(m, f) for m, f in pairs if m != f]
    assert not mismatched, (
        f"manifest spec id disagrees with file spec id for {len(mismatched)} file(s): "
        f"{mismatched}. Month-partitioned files were written into a day-spec manifest."
    )


def test_partition_values_survive_a_round_trip(session, daily):
    """Predicates must still prune correctly after evolution."""
    config = TableConfig(warehouse="w", defaults=settings())
    TableCompactor.from_table_config(session, "db.daily", config).execute()

    tbl = session.table("db.daily")
    jan = tbl.scan(
        row_filter="ts >= '2026-01-01T00:00:00' and ts < '2026-02-01T00:00:00'"
    ).to_arrow()
    assert sorted(jan["id"].to_pylist()) == list(range(1, 9))


def test_new_partition_field_gets_a_fresh_id(session, daily):
    """Partition field ids must be unique across specs.

    A manifest's partition struct uses partition field ids as its struct field
    ids, so reusing the day field's id for the month field leaves one id
    meaning two different things -- the exact v1 defect the spec introduced
    `last-partition-id` to prevent ("partition fields with the same ID may
    contain different data types").
    """
    config = TableConfig(warehouse="w", defaults=settings())
    TableCompactor.from_table_config(session, "db.daily", config).execute()

    tbl = session.table("db.daily")
    seen: dict[int, str] = {}
    for spec_id, spec in tbl.metadata.specs().items():
        for pf in spec.fields:
            clash = seen.get(pf.field_id)
            assert clash is None, (
                f"partition field id {pf.field_id} is used by both {clash!r} and "
                f"{pf.name!r} (spec {spec_id})"
            )
            seen[pf.field_id] = pf.name

    assert len(seen) == 2, f"expected a day field and a distinct month field, got {seen}"
    assert tbl.metadata.last_partition_id == max(seen)


def test_snapshot_summary_labels_use_each_file_s_own_spec(session, capsys):
    """Added files must be summarised under the spec they were written with.

    PyIceberg's `_summary` passes the table default for every added file while
    using each file's own spec for removed ones. Left alone, a month file's
    partition value is rendered through the day spec -- a garbage date under
    the wrong field name, written permanently into snapshot metadata.
    """
    tbl = session.catalog.create_table(
        "db.summarised",
        schema=TS_SCHEMA,
        partition_spec=DAY_SPEC,
        # Partition summaries are off by default; this is what exposes it.
        properties={"format-version": "2", "write.summary.partition-limit": "10"},
    )
    for d in range(1, 6):
        tbl.append(pa.table({"id": [d], "ts": [dt.datetime(2026, 1, d)]}, schema=TS_ARROW))

    config = TableConfig(warehouse="w", defaults=settings())
    TableCompactor.from_table_config(session, "db.summarised", config).execute()

    summary = session.table("db.summarised").current_snapshot().summary
    labels = [k for k in summary.additional_properties if k.startswith("partitions.")]

    added = [k for k in labels if "ts_month" in k]
    assert added == ["partitions.ts_month=2026-01"], (
        f"the added month file should be labelled under the month spec, got {labels}"
    )
    # Removed day files legitimately keep the day spec; what must not appear is
    # a month value rendered as a day.
    assert not any(k.startswith("partitions.ts_day=19") for k in labels), (
        f"a month partition value was rendered through the day spec: {labels}"
    )


def test_evolution_honours_the_overwrite_escape_hatch(session):
    """`snapshot_operation="overwrite"` must reach an evolved table too.

    MultiSpecReplaceFiles hardcoded REPLACE in its summary, so any evolved table
    silently produced a replace snapshot however it was configured -- defeating
    the option that exists for anyone unwilling to depend on the relabelling
    subclass at all. Latent until an atomic commit routed every table through
    that producer.
    """
    import datetime as dt

    tbl = session.catalog.create_table(
        "db.evolved_overwrite",
        schema=TS_SCHEMA,
        partition_spec=DAY_SPEC,
        properties={"format-version": "2"},
    )
    for d in range(1, 5):
        tbl.append(pa.table({"id": [d], "ts": [dt.datetime(2026, 1, d)]}, schema=TS_ARROW))

    config = TableConfig(
        warehouse="w",
        defaults=TableSettings(
            partition_evolution=PartitionEvolution(
                enabled=True, rules=(EvolutionRule("day", "month", 90),)
            )
        ),
    )
    result = TableCompactor.from_table_config(
        session,
        "db.evolved_overwrite",
        config,
        base=CompactionConfig(snapshot_operation="overwrite"),
    ).execute()
    assert result.evolved, "nothing evolved; the fixture no longer exercises this"

    snapshot = session.table("db.evolved_overwrite").current_snapshot()
    assert snapshot.summary.operation.value == "overwrite"


def test_an_atomic_commit_records_every_evolved_group(session):
    """One snapshot covering several evolved groups must name them all.

    Per-group commits each carried their own `zamboni.evolution` label; a single
    commit that kept only one would lose the record of what it did.
    """
    import datetime as dt

    tbl = session.catalog.create_table(
        "db.evolved_many",
        schema=TS_SCHEMA,
        partition_spec=DAY_SPEC,
        properties={"format-version": "2"},
    )
    # Two distinct months, so evolution produces two groups.
    for month, day in ((1, 3), (1, 4), (2, 5), (2, 6)):
        tbl.append(pa.table({"id": [day], "ts": [dt.datetime(2026, month, day)]}, schema=TS_ARROW))

    config = TableConfig(
        warehouse="w",
        defaults=TableSettings(
            partition_evolution=PartitionEvolution(
                enabled=True, rules=(EvolutionRule("day", "month", 90),)
            )
        ),
    )
    result = TableCompactor.from_table_config(
        session, "db.evolved_many", config, base=CompactionConfig()
    ).execute()

    assert len(result.evolved) == 2, f"expected two month groups, got {result.evolved}"
    assert len({g.snapshot_id for g in result.evolved}) == 1, "not a single commit"

    label = session.table("db.evolved_many").current_snapshot().summary["zamboni.evolution"]
    assert "2026-01" in label and "2026-02" in label, label


# -- compound partition specs --------------------------------------------

COMPOUND_SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=False),
    NestedField(2, "ts", TimestampType(), required=False),
    NestedField(3, "region", StringType(), required=False),
)
COMPOUND_ARROW = pa.schema(
    [
        pa.field("id", pa.int32()),
        pa.field("ts", pa.timestamp("us")),
        pa.field("region", pa.string()),
    ]
)
COMPOUND_SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="ts_day"),
    PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="region"),
)

EVOLVE_CONFIG = TableConfig(
    warehouse="w",
    defaults=TableSettings(
        partition_evolution=PartitionEvolution(
            enabled=True, rules=(EvolutionRule("day", "month", 90),)
        )
    ),
)


@pytest.fixture
def compound(session):
    """[ts:day, region:identity] with two old days in each of two regions."""
    tbl = session.catalog.create_table(
        "db.compound",
        schema=COMPOUND_SCHEMA,
        partition_spec=COMPOUND_SPEC,
        properties={"format-version": "2"},
    )
    for day in (3, 4):
        for region in ("eu", "us"):
            tbl.append(
                pa.table(
                    {
                        "id": [day],
                        "ts": [dt.datetime(2026, 1, day)],
                        "region": [region],
                    },
                    schema=COMPOUND_ARROW,
                )
            )
    return session.catalog.load_table("db.compound")


def test_a_compound_spec_needs_one_new_spec_not_one_per_combination(compound):
    """The reasoning the old skip rested on was wrong.

    Condensing one field does not require a spec per combination of the others.
    The combinations are partition *values*, which each file carries under a
    single shared spec -- so two regions and one month need exactly one new spec.
    """
    plan = plan_evolution(
        compound, EVOLVE_CONFIG.for_table("db.compound"), profile_table(compound).live_files
    )

    assert len(plan.required_specs) == 1, plan.required_specs
    spec = next(iter(plan.required_specs.values()))
    assert [str(f.transform) for f in spec.fields] == ["month", "identity"], (
        "the aged field must coarsen and the other carry through unchanged"
    )
    assert [f.source_id for f in spec.fields] == [2, 3]


def test_the_carried_field_keeps_its_field_id_and_the_aged_one_gets_a_fresh_one(compound):
    """A changed field must not reuse an id; an unchanged one must not change it.

    A manifest's partition struct uses partition field ids as struct field ids,
    so a reused id would leave one id meaning two things -- and a gratuitously
    renumbered one would break pruning on data already written.
    """
    plan = plan_evolution(
        compound, EVOLVE_CONFIG.for_table("db.compound"), profile_table(compound).live_files
    )
    spec = next(iter(plan.required_specs.values()))

    aged, carried = spec.fields
    assert carried.field_id == 1001, "the untouched field was renumbered"
    assert aged.field_id not in (1000, 1001), f"the aged field reused id {aged.field_id}"


def test_files_are_grouped_by_the_whole_output_partition(compound):
    """Two regions in one month are two output partitions, not one group."""
    plan = plan_evolution(
        compound, EVOLVE_CONFIG.for_table("db.compound"), profile_table(compound).live_files
    )

    assert len(plan.groups) == 2, [g.label for g in plan.groups]
    for group in plan.groups:
        regions = {f.partition[1] for f in group.files}
        assert len(regions) == 1, f"{group.label} mixes regions {regions}"
    labels = sorted(g.label for g in plan.groups)
    assert "region=eu" in labels[0] and "region=us" in labels[1], labels


def test_a_compound_spec_evolves_end_to_end(session, compound):
    """Rows preserved, manifests agreeing with their files, region kept."""
    before = sorted(compound.scan().to_arrow()["id"].to_pylist())
    regions_before = sorted(compound.scan().to_arrow()["region"].to_pylist())

    result = TableCompactor.from_table_config(
        session, "db.compound", EVOLVE_CONFIG, base=CompactionConfig()
    ).execute()
    assert len(result.evolved) == 2, result.evolved

    tbl = session.table("db.compound")
    arrow = tbl.scan().to_arrow()
    assert sorted(arrow["id"].to_pylist()) == before
    assert sorted(arrow["region"].to_pylist()) == regions_before

    # Two output files, one per region, each under the month spec.
    live = profile_table(tbl).live_files
    assert len(live) == 2, [f.path for f in live]
    specs = tbl.metadata.specs()
    for f in live:
        assert [str(x.transform) for x in specs[f.spec_id].fields] == ["month", "identity"]

    # The check this module exists for: every manifest's spec matches its files.
    for manifest in tbl.current_snapshot().manifests(io=tbl.io):
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=True):
            assert manifest.partition_spec_id == entry.data_file.spec_id, (
                f"{manifest.manifest_path} declares spec {manifest.partition_spec_id} "
                f"but holds a file of spec {entry.data_file.spec_id}"
            )


def test_two_fields_of_the_same_granularity_are_still_refused(session):
    """The genuinely ambiguous case, which stays skipped.

    `older_than_days` is measured from a window end. Two day fields give two
    answers, so ageing by either would be a guess about which column dates the
    row.
    """
    schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "created_at", TimestampType(), required=False),
        NestedField(3, "updated_at", TimestampType(), required=False),
    )
    arrow = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("created_at", pa.timestamp("us")),
            pa.field("updated_at", pa.timestamp("us")),
        ]
    )
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="created_day"),
        PartitionField(source_id=3, field_id=1001, transform=DayTransform(), name="updated_day"),
    )
    tbl = session.catalog.create_table(
        "db.two_days", schema=schema, partition_spec=spec, properties={"format-version": "2"}
    )
    for day in (3, 4):
        tbl.append(
            pa.table(
                {
                    "id": [day],
                    "created_at": [dt.datetime(2026, 1, day)],
                    "updated_at": [dt.datetime(2026, 1, day)],
                },
                schema=arrow,
            )
        )
    tbl = session.catalog.load_table("db.two_days")

    plan = plan_evolution(
        tbl, EVOLVE_CONFIG.for_table("db.two_days"), profile_table(tbl).live_files
    )

    assert plan.groups == []
    reasons = [r for _, r in plan.skipped]
    assert any("ambiguous" in r for r in reasons), reasons
    assert any("created_day, updated_day" in r for r in reasons), reasons


# -- the base class's planning step (ZMBNI-58) ----------------------------


def test_the_delete_predicate_is_built_before_entries_are_planned(session, daily):
    """Overriding `_manifests` takes on the ordering of the method it replaces.

    `_OverwriteFiles._manifests` calls `_build_delete_files_partition_predicate()`
    immediately before `_deleted_entries()` (snapshot.py:265 on 0.12.0). Ours did
    not, and from 0.12 that means every manifest is skipped and **nothing is found
    to delete**: `_deleted_entries` gates on `manifest_evaluators[spec_id]`, built
    from `partition_filters`, which defaults to a projection of `self._predicate`
    -- and that defaults to `AlwaysFalse()`.

    **This asserts the call, not the effect, and that is deliberate.** On 0.11.1
    the effect is unobservable: `_deleted_entries` there walks every manifest and
    filters on `entry.data_file in self._deleted_data_files`, consulting no
    predicate at all -- verified by reading it, and by running an evolution with
    the defect present and finding all 8 files correctly marked DELETED. So a
    behavioural test passes on the pinned line whether the bug is there or not,
    and would have caught nothing. `test_evolution_condenses_days_into_a_month`
    is that behavioural cover, and it does fail on 0.12 without the fix.

    Skipped rather than faked where the base class has no such step: 0.11.1 has
    neither the method nor `partition_filters`, so there is no contract to honour
    and nothing to assert.
    """
    from zamboni.evolution import MultiSpecReplaceFiles

    if not hasattr(MultiSpecReplaceFiles, "_build_delete_files_partition_predicate"):
        pytest.skip("this PyIceberg has no delete-predicate planning step to honour")

    planned: list[str] = []
    original = MultiSpecReplaceFiles._build_delete_files_partition_predicate

    def record(self):
        planned.append("predicate")
        return original(self)

    def record_entries(self):
        assert planned, (
            "_deleted_entries() ran before the delete predicate was built; from "
            "PyIceberg 0.12 it will find nothing and the replaced files stay live"
        )
        return MultiSpecReplaceFiles.__mro__[1]._deleted_entries(self)

    config = TableConfig(warehouse="w", defaults=settings())
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(MultiSpecReplaceFiles, "_build_delete_files_partition_predicate", record)
        mp.setattr(MultiSpecReplaceFiles, "_deleted_entries", record_entries)
        TableCompactor.from_table_config(
            session, "db.daily", config, base=CompactionConfig()
        ).execute()

    assert planned, "the delete predicate was never built"


def test_every_file_we_replace_is_marked_deleted(session, daily):
    """The property the missing call broke, stated directly.

    A replace that does not mark its inputs deleted leaves them live beside their
    replacements, which is row duplication. Passes on 0.11.1 with or without the
    fix -- see above for why -- and fails on 0.12 without it, where the same
    omission raises `ValidationException: Missing required files to delete`.
    """
    doomed = {f.data_file.file_path for f in profile_table(daily).live_files}
    config = TableConfig(warehouse="w", defaults=settings())

    result = TableCompactor.from_table_config(
        session, "db.daily", config, base=CompactionConfig()
    ).execute()
    assert result.evolved, "no evolution group ran, so nothing was replaced"

    tbl = session.table("db.daily")
    snapshot = tbl.current_snapshot()
    deleted = {
        entry.data_file.file_path
        for manifest in snapshot.manifests(io=tbl.io)
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=False)
        if entry.status == ManifestEntryStatus.DELETED
    }
    live = {f.data_file.file_path for f in profile_table(tbl).live_files}

    replaced = doomed - live
    assert replaced, "the fixture evolved nothing, so this proves nothing"
    assert replaced <= deleted, (
        f"{len(replaced - deleted)} replaced file(s) were never marked deleted, so "
        "they stay live beside their replacements"
    )


# -- one manifest judged by another's bounds (#313) ----------------------------


@pytest.mark.parametrize("path", ["library", "fallback"])
def test_a_manifest_is_judged_by_its_own_bounds_while_another_is_judged(
    session, daily, monkeypatch, path
):
    """#313: a rewrite finds every file it replaces, whatever the pool interleaves.

    `_OverwriteFiles._deleted_entries` judges the parent snapshot's manifests on
    the `ExecutorFactory` pool through **one** evaluator per spec, and on 0.12.0
    `_ManifestEvalVisitor.eval` stores the manifest's partition summaries on
    that instance before visiting the predicate. A thread switch between the
    store and the first leaf judges manifest A by manifest B's bounds. When A
    holds a file being replaced and B does not, A is skipped and
    `_validate_required_deletes` raises "Missing required files to delete" --
    the failure #313 saw once in a loaded `make ci`, and
    apache/iceberg-python#4031 reports in about 1 in 700 production overwrites.

    The switch is made, not waited for, and made the same way every run. At the
    first leaf of a January manifest's judgment (its file is being replaced),
    a recent day's manifest (its file is not) is judged through the evaluator
    the producer handed `_deleted_entries` -- what another pool thread does.
    The pool is one worker for that call, so no third judgment can land between
    the two and decide the outcome by scheduling. A first version raced two
    real threads, and other January judgments landing after B's made the
    negative case pass in 5 of 8 runs.

    "library" is the build's own evaluator, with `_ReplaceFiles`' copy stood
    down, and skips where the probe says the build shares one. "fallback"
    forces the probe false, so only `_ReplaceFiles._build_manifest_evaluator`
    stands between the interleaving and the refusal -- on the fork, where the
    probe holds, the only run that exercises it. Each fails without its fix:
    "library" on a build without apache/iceberg-python#4064, "fallback" with
    the override removed.
    """
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import replace

    from pyiceberg.expressions import visitors
    from pyiceberg.table.update.snapshot import _OverwriteFiles
    from pyiceberg.utils.concurrent import ExecutorFactory

    import zamboni.capabilities as capabilities_module

    reentrant = path == "library"
    if reentrant and not capabilities_module.detect().manifest_evaluator_reentrant:
        pytest.skip("this build shares one evaluator between threads: the fallback's case")
    forced = replace(capabilities_module.detect(), manifest_evaluator_reentrant=reentrant)
    monkeypatch.setattr(capabilities_module, "detect", lambda: forced)

    january_ends = (dt.date(2026, 2, 1) - dt.date(1970, 1, 1)).days

    def is_january(summaries) -> bool:
        lower = summaries[0].lower_bound
        return int.from_bytes(lower, "little", signed=True) < january_ends

    recent = next(
        m for m in daily.current_snapshot().manifests(io=daily.io) if not is_january(m.partitions)
    )
    handed_out: list = []
    inner: list[bool] = []
    original_equal = visitors._ManifestEvalVisitor.visit_equal
    original_entries = _OverwriteFiles._deleted_entries

    def visit_equal(self, term, literal):
        if handed_out and not inner and is_january(self.partition_fields):
            inner.append(False)  # claimed first: the inner judgment has leaves too
            inner[0] = handed_out[-1](recent)
        return original_equal(self, term, literal)

    def deleted_entries(self):
        build = self._build_manifest_evaluator

        def recording(spec_id):
            handed_out.append(build(spec_id))
            return handed_out[-1]

        self._build_manifest_evaluator = recording
        with ThreadPoolExecutor(max_workers=1) as one, pytest.MonkeyPatch.context() as mp:
            mp.setattr(ExecutorFactory, "get_or_create", staticmethod(lambda: one))
            try:
                return original_entries(self)
            finally:
                del self._build_manifest_evaluator

    doomed = {f.data_file.file_path for f in profile_table(daily).live_files}
    config = TableConfig(warehouse="w", defaults=settings())
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(visitors._ManifestEvalVisitor, "visit_equal", visit_equal)
        mp.setattr(_OverwriteFiles, "_deleted_entries", deleted_entries)
        result = TableCompactor.from_table_config(
            session, "db.daily", config, base=CompactionConfig()
        ).execute()

    assert inner == [False], "no recent day's manifest was judged inside a January one"
    assert result.evolved, "no evolution group ran"
    live = {f.data_file.file_path for f in profile_table(session.table("db.daily")).live_files}
    assert len(doomed - live) == 8, "the eight January day files were not all replaced"


@pytest.mark.parametrize("reentrant", [True, False], ids=["reentrant", "shared"])
def test_the_overwrite_label_takes_our_producer_where_the_library_shares_an_evaluator(
    session, daily, monkeypatch, reentrant
):
    """`snapshot_operation="overwrite"` takes the stock producer, which has no
    copy of the evaluator -- so not on a build that shares one (#313). Every
    other reason to take ours is forced away, so this probe alone decides."""
    from dataclasses import replace

    import zamboni.capabilities as capabilities_module
    from zamboni.committer import ReplaceCommitter, _ReplaceFiles

    forced = replace(
        capabilities_module.detect(),
        rewrite_sees_concurrent_deletes=True,
        manifest_evaluator_reentrant=reentrant,
    )
    monkeypatch.setattr(capabilities_module, "detect", lambda: forced)
    built: list[type] = []
    original_init = _ReplaceFiles.__init__

    def recording_init(self, *args, **kwargs):
        built.append(type(self))
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(_ReplaceFiles, "__init__", recording_init)
    (kept, *_) = [f.data_file for f in profile_table(daily).live_files]

    ReplaceCommitter(snapshot_operation="overwrite").commit(daily, removed=[kept], added=[kept])

    assert built == ([] if reentrant else [_ReplaceFiles])


# -- a coarsened month converges, however its files arrive (#290) -------------


def _evolve(session, identifier: str = "db.daily", **base) -> object:
    config = TableConfig(warehouse="w", defaults=settings())
    return TableCompactor.from_table_config(
        session, identifier, config, base=CompactionConfig(**base)
    ).execute()


def _january(tbl) -> dict[str, int]:
    """January's live files, counted by the transform of the spec each sits under."""
    specs = tbl.metadata.specs()
    counts: dict[str, int] = {}
    for live in profile_table(tbl).live_files:
        spec = specs[live.spec_id]
        transform = str(spec.fields[0].transform)
        value = live.partition[0]
        month = value if transform == "month" else None
        if transform == "day":
            day = dt.date(1970, 1, 1) + dt.timedelta(days=value)
            month = (day.year - 1970) * 12 + day.month - 1 if day.year == 2026 else None
        if month == (2026 - 1970) * 12:  # January 2026
            counts[transform] = counts.get(transform, 0) + 1
    return counts


def _late_january_row(tbl, row_id: int, day: int) -> None:
    tbl.append(pa.table({"id": [row_id], "ts": [dt.datetime(2026, 1, day)]}, schema=TS_ARROW))


@pytest.mark.parametrize("library_honours_spec", [True, False], ids=["library", "fallback"])
@pytest.mark.parametrize("late_files", [1, 2], ids=["one-late-file", "two-late-files"])
def test_late_day_files_fold_into_their_coarsened_month(
    session, daily, monkeypatch, late_files, library_honours_spec
):
    """A late arrival ends in the month's one month-spec file, not beside it.

    Before #290 one late file was skipped as "fewer than 2 files to merge" and
    stayed under the day spec indefinitely, and two became a *second* month
    file: evolution grouped only files under the current spec, so it never saw
    the month file it had already written.

    Through both committers, as `test_evolution_condenses_days_into_a_month`
    is: this is the first group whose *removed* files span two specs, and the
    fallback writes its own delete manifests.
    """
    from dataclasses import replace as _replace

    from zamboni import evolution as _evolution
    from zamboni.capabilities import detect as _detect

    if library_honours_spec and not _detect().added_files_honour_spec:
        pytest.skip("installed PyIceberg does not honour an added file's own spec")
    probes = _replace(_detect(), added_files_honour_spec=library_honours_spec)
    monkeypatch.setattr(_evolution, "detect", lambda: probes)

    _evolve(session)
    assert _january(session.table("db.daily")) == {"month": 1}, "the fixture did not coarsen"

    tbl = session.table("db.daily")
    for n in range(late_files):
        _late_january_row(tbl, 200 + n, 10 + n)
        tbl = session.table("db.daily")
    expected = sorted(tbl.scan().to_arrow()["id"].to_pylist())

    result = _evolve(session)

    assert result.evolved, f"nothing evolved; skipped: {result.skipped}"
    tbl = session.table("db.daily")
    assert _january(tbl) == {"month": 1}
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == expected
    assert all(m == f for m, f in manifest_spec_agreement(tbl))


def test_a_month_left_with_one_aged_day_file_still_moves_to_the_month_spec(session):
    """The source that stopped: its last month holds one day file and nothing else.

    No later write will give it a second file, so skipping a single file kept
    that month under the day spec for good. Rewriting it alone is one file
    rewritten once.
    """
    tbl = session.catalog.create_table(
        "db.stopped", schema=TS_SCHEMA, partition_spec=DAY_SPEC, properties={"format-version": "2"}
    )
    _late_january_row(tbl, 1, 3)

    result = _evolve(session, "db.stopped")

    assert result.evolved, f"nothing evolved; skipped: {result.skipped}"
    tbl = session.table("db.stopped")
    assert _january(tbl) == {"month": 1}
    assert tbl.scan().to_arrow()["id"].to_pylist() == [1]
    assert all(m == f for m, f in manifest_spec_agreement(tbl))


def test_a_late_file_folds_only_month_files_below_the_target_size(session, daily):
    """A full-size month file is left alone; the late file still leaves the day spec.

    Folding every month file would rewrite a whole large month for one late
    row. A file at or above the target is one compaction would not touch
    either, so it is not an input here.
    """
    _evolve(session)
    tbl = session.table("db.daily")
    _late_january_row(tbl, 200, 10)
    tbl = session.table("db.daily")
    live = profile_table(tbl).live_files
    month_file = next(f for f in live if f.spec_id != tbl.spec().spec_id)

    small_target = plan_evolution(
        tbl, settings(), live, target_file_size_bytes=month_file.size_bytes
    )
    large_target = plan_evolution(
        tbl, settings(), live, target_file_size_bytes=month_file.size_bytes + 1
    )

    [alone] = small_target.groups
    assert month_file.path not in {f.path for f in alone.files}
    assert len(alone.files) == 1, "the late day file is still rewritten under the month spec"
    [folded] = large_target.groups
    assert month_file.path in {f.path for f in folded.files}
    assert len(folded.files) == 2
