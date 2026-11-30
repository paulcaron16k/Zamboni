"""Blockers, guards, and the failure paths that must not corrupt a table."""

from __future__ import annotations

import pyarrow as pa
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import IdentityTransform

from zamboni import CompactionConfig, MemoryMode, TableCompactor
from zamboni.committer import (
    ConcurrentModification,
    ReplaceCommitter,
    assert_supported_pyiceberg,
)
from zamboni.compactor import CompactionBlocked
from zamboni.profile import Finding, Severity, TableProfile, profile_table

from .conftest import SCHEMA, batch, library_honours_spec_expected


def test_pyiceberg_internals_are_as_expected():
    """The private-API contract this package leans on.

    If this fails after a PyIceberg upgrade, read the guard's docstring before
    changing anything -- it explains which behaviour changed and why it matters.
    """
    assert_supported_pyiceberg()  # raises UnsupportedPyIceberg if not


def test_format_version_1_is_blocked(session):
    tbl = session.catalog.create_table("db.v1", schema=SCHEMA, properties={"format-version": "1"})
    for i in range(3):
        tbl.append(batch(i * 10, 10))

    profile = profile_table(tbl)
    assert any(f.code == "format-version-1" for f in profile.blockers)

    with pytest.raises(CompactionBlocked, match="format-version-1"):
        TableCompactor(session, "db.v1", CompactionConfig()).execute()


def test_blockers_and_warnings_are_separated():
    profile = TableProfile(
        identifier="db.t",
        format_version=2,
        snapshot_id=1,
        live_files=[],
        position_delete_files=0,
        equality_delete_files=0,
        spec_ids=set(),
        default_spec_id=0,
        sort_order_id=None,
        findings=[
            Finding(Severity.BLOCKER, "equality-deletes", "..."),
            Finding(Severity.WARNING, "dangling-delete-files", "..."),
        ],
    )
    assert [f.code for f in profile.blockers] == ["equality-deletes"]
    assert [f.code for f in profile.warnings] == ["dangling-delete-files"]


def test_a_concurrent_commit_touching_our_files_is_still_refused(session, unpartitioned):
    """The safety property that survived deleting the table-level guard (ZMBNI-79).

    Compaction reads rows at plan time and writes them into new files. If a
    concurrent commit has since replaced one of the files being removed, adding
    the new files anyway would resurrect the stale rows and lose the other
    writer's update. That must still be refused -- now by PyIceberg's
    `_validate_data_files_exist`, which checks per file rather than asking
    whether the table moved.

    Asserted against the installed build rather than assumed: if a future
    PyIceberg stopped validating, this fails instead of silently committing.
    """
    from pyiceberg.exceptions import ValidationException

    tbl = session.table("db.unpartitioned")
    doomed = _any_live_data_file(tbl)
    replacement = _any_live_data_file(tbl)

    # Someone else replaces the very file we are about to remove.
    other = session.table("db.unpartitioned")
    with other.transaction() as txn, txn.update_snapshot().overwrite() as update:
        update.delete_data_file(doomed)

    tbl = session.table("db.unpartitioned")
    with pytest.raises((ValidationException, ConcurrentModification)):
        ReplaceCommitter().commit(tbl, removed=[doomed], added=[replacement])


def test_an_unrelated_concurrent_commit_no_longer_refuses_the_rewrite(session, unpartitioned):
    """The behaviour change: a commit touching none of our files must not refuse us.

    The old guard compared the table's snapshot id, so any commit anywhere --
    including an append to a partition compaction never planned -- ended the
    rewrite. On a live catalog that refused 39 of 42 compactions against
    partitions the writer never went near.
    """
    tbl = session.table("db.unpartitioned")
    keep = _any_live_data_file(tbl)

    tbl.append(batch(999, 5))  # someone else commits, touching nothing of ours

    tbl = session.table("db.unpartitioned")
    # Removes nothing; adds a file. Nothing we depend on has changed.
    outcome = ReplaceCommitter().commit(tbl, removed=[], added=[keep])
    assert outcome.snapshot_id is not None, "an unrelated commit must not refuse the rewrite"


def test_a_rewrite_commits_over_an_append_that_landed_while_it_ran(session, partitioned):
    """The case the test above does not reach: the append lands *during* the rewrite (#239).

    Above, the table is reloaded after the other commit, so nothing concurrent
    is inside the commit window and nothing is validated. Here the handle is
    the one the rewrite planned from, so the commit fails its ref check,
    PyIceberg refreshes and retries, and validates against the append.

    Stock PyIceberg 0.12.0 refused that as "Added data files were found
    matching the filter" -- for an append to a partition the rewrite never
    touched -- and Zamboni reported exit 3. ZMBNI-79 fixed it in the fork
    only; `_ReplaceFiles._validate_concurrency` carries the fallback.
    """
    planned = session.table("db.partitioned")
    doomed = next(
        f.data_file for f in profile_table(planned).live_files if f.data_file.partition[0] == "a"
    )
    rows_before = planned.scan().to_arrow().num_rows

    session.table("db.partitioned").append(batch(9000, 5, "b"))  # another writer, partition b

    outcome = ReplaceCommitter().commit(planned, removed=[doomed], added=[doomed])

    assert outcome.snapshot_id is not None
    after = session.table("db.partitioned").scan().to_arrow()
    assert after.num_rows == rows_before + 5, "the other writer's rows survive, none duplicated"
    assert sorted(after["id"].to_pylist())[-5:] == list(range(9000, 9005))


@pytest.mark.parametrize("library_behaves", [True, False], ids=["library", "fallback"])
def test_both_validation_paths_pass_an_unrelated_append_and_refuse_a_touched_file(
    session, partitioned, monkeypatch, library_behaves
):
    """Each path, on whichever build is installed (#239).

    Forcing the probe is the only way this repository's CI runs the fallback:
    it resolves the fork, where the probe says the library behaves. The
    rewrite commits over an append it never touched -- except on the library
    path of stock 0.12.0, which is the defect and is asserted as such -- and
    is refused by a writer that replaced one of its files on every path: the
    fallback skips exactly one validator, and this checks it skipped no other.
    """
    from dataclasses import replace

    from pyiceberg.exceptions import ValidationException

    import zamboni.capabilities as capabilities_module

    forced = replace(capabilities_module.detect(), rewrite_ignores_unrelated_append=library_behaves)
    monkeypatch.setattr(capabilities_module, "detect", lambda: forced)

    a_files = [
        f.data_file
        for f in profile_table(partitioned).live_files
        if f.data_file.partition[0] == "a"
    ]

    planned = session.table("db.partitioned")
    session.table("db.partitioned").append(batch(9000, 5, "b"))
    if library_behaves and not library_honours_spec_expected():
        # Stock 0.12.0's own validation, the defect itself. If this stops
        # raising, stock has gained the fix and the fallback can retire.
        with pytest.raises(ValidationException, match="Added data files"):
            ReplaceCommitter().commit(planned, removed=[a_files[0]], added=[a_files[0]])
    else:
        commit = ReplaceCommitter().commit(planned, removed=[a_files[0]], added=[a_files[0]])
        assert commit.snapshot_id is not None

    planned = session.table("db.partitioned")
    other = session.table("db.partitioned")
    with other.transaction() as txn, txn.update_snapshot().overwrite() as update:
        update.delete_data_file(a_files[1])
    with pytest.raises((ValidationException, ConcurrentModification)):
        ReplaceCommitter().commit(planned, removed=[a_files[1]], added=[a_files[1]])


def test_row_count_mismatch_aborts_before_commit(session, unpartitioned, monkeypatch):
    """A rewrite that loses rows must never reach the table."""
    from zamboni.backends.duckdb_arrow import DuckDBArrowBackend

    original = DuckDBArrowBackend._read_table

    def lossy(self, tasks, ctx):
        return original(self, tasks, ctx).slice(0, 5)

    monkeypatch.setattr(DuckDBArrowBackend, "_read_table", lossy)

    before = profile_table(unpartitioned).snapshot_id
    with pytest.raises(RuntimeError, match="nothing was committed"):
        TableCompactor(
            session,
            "db.unpartitioned",
            CompactionConfig(memory_mode=MemoryMode.IN_MEMORY),
        ).execute()

    assert profile_table(session.table("db.unpartitioned")).snapshot_id == before


def test_copy_on_write_delete_then_compact_preserves_survivors(session, unpartitioned):
    """CoW deletes are materialised into the data files before we ever see them."""
    from pyiceberg.expressions import LessThan

    unpartitioned.delete(LessThan("id", 20))
    tbl = session.table("db.unpartitioned")
    expected = sorted(tbl.scan().to_arrow()["id"].to_pylist())

    TableCompactor(session, "db.unpartitioned", CompactionConfig()).execute()

    tbl = session.table("db.unpartitioned")
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == expected
    assert all(i >= 20 for i in expected)


def test_empty_table_is_a_no_op(session):
    tbl = session.catalog.create_table(
        "db.empty", schema=SCHEMA, properties={"format-version": "2"}
    )
    assert tbl.current_snapshot() is None

    result = TableCompactor(session, "db.empty", CompactionConfig()).execute()
    assert result.rewritten_data_files == 0
    assert session.table("db.empty").current_snapshot() is None


def test_overwrite_operation_fallback(session, unpartitioned):
    """The escape hatch for anyone unwilling to subclass PyIceberg internals."""
    TableCompactor(
        session, "db.unpartitioned", CompactionConfig(snapshot_operation="overwrite")
    ).execute()

    snapshot = session.table("db.unpartitioned").current_snapshot()
    assert snapshot.summary.operation.value == "overwrite"


def _any_live_data_file(tbl):
    return profile_table(tbl).live_files[0].data_file


def test_every_replace_producer_consults_the_guard(monkeypatch):
    """The property, not today's five call sites (ZMBNI-37).

    `assert_supported_pyiceberg()` refuses a PyIceberg whose
    `_OverwriteFiles._existing_manifests` prunes by predicate without deriving
    that predicate correctly -- on such a build the manifest holding a replaced
    file is kept verbatim and its rows are counted twice.

    It used to have one caller, `TableCompactor.execute`. Five of the six
    mutating operations never reached it, and two of them -- `rewrite-manifests`
    and `remove-dangling-deletes` -- commit through subclasses of
    `_ReplaceFiles`, which is the machinery the guard exists to protect.
    Compaction refused on such a build and those two proceeded.

    Enumerating `__subclasses__()` rather than listing the operations is what
    makes this survive a seventh one: a new producer is covered by existing, and
    a subclass that overrides `__init__` without calling `super()` fails here
    rather than silently opting out.
    """
    import inspect

    from zamboni import committer
    from zamboni.committer import UnsupportedPyIceberg, _ReplaceFiles

    def refuse() -> None:
        raise UnsupportedPyIceberg("simulated unusable build")

    monkeypatch.setattr(committer, "assert_supported_pyiceberg", refuse)

    def descendants(cls) -> list[type]:
        """Every subclass, not just the direct ones.

        `type.__subclasses__()` returns direct children only, so a *grandchild*
        overriding `__init__` without calling `super()` bypassed the guard while
        this test passed. Found in review, reproduced with a subclass of
        `_RewriteManifests`.
        """
        found = []
        for sub in cls.__subclasses__():
            found.append(sub)
            found.extend(descendants(sub))
        return found

    # Import every module that defines one, so the walk cannot report complete
    # coverage of a set that is short because something was never imported.
    from zamboni import deletes, evolution, manifests  # noqa: F401

    producers = [_ReplaceFiles, *descendants(_ReplaceFiles)]
    expected = {"_ReplaceFiles", "MultiSpecReplaceFiles", "_RewriteManifests", "_RemoveDeleteFiles"}
    assert {p.__name__ for p in producers} >= expected, (
        f"expected {sorted(expected)}, found {sorted(p.__name__ for p in producers)}. "
        "A producer moved, or its module is no longer imported"
    )

    for producer in producers:
        # Required arguments are read off each producer rather than listed:
        # `_RewriteManifests` takes `bins` and `kept` and binds them before
        # delegating upwards, so a hardcoded call would raise TypeError and
        # never reach the guard -- passing the test for the wrong reason.
        kwargs = {
            name: None
            for name, param in inspect.signature(producer.__init__).parameters.items()
            if param.default is inspect.Parameter.empty
            and param.kind
            in (inspect.Parameter.KEYWORD_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            and name != "self"
        }
        kwargs.setdefault("operation", None)
        kwargs.setdefault("transaction", None)
        kwargs.setdefault("io", None)

        with pytest.raises(UnsupportedPyIceberg):
            # The values never matter: the guard runs before `super().__init__`,
            # so construction cannot get far enough to need a real transaction.
            producer(**kwargs)


def test_the_committer_refuses_even_when_it_picks_the_stock_producer(monkeypatch):
    """The hole that guarding `_ReplaceFiles` alone left open (ZMBNI-37).

    `ReplaceCommitter.commit` chooses its producer at runtime, and two of the
    three choices are *not* `_ReplaceFiles`:

    * `snapshot_operation="overwrite"`, a documented `CompactionConfig` option,
      selects the stock `_OverwriteFiles`;
    * so does any build whose `replace_summary_supported` is true -- a future
      PyIceberg, which is exactly the kind most likely to carry the pruning
      defect the guard exists for.

    So the first version of this fix made coverage a property of a class that is
    itself a runtime choice. `ReplaceCommitter` is public API too, so a library
    caller reaches `commit()` without going through `TableCompactor.execute`.
    """
    from zamboni import committer
    from zamboni.committer import ReplaceCommitter, UnsupportedPyIceberg

    def refuse() -> None:
        raise UnsupportedPyIceberg("simulated unusable build")

    monkeypatch.setattr(committer, "assert_supported_pyiceberg", refuse)

    for snapshot_operation in ("replace", "overwrite"):
        with pytest.raises(UnsupportedPyIceberg):
            # `added`/`removed` are non-empty so the early return for a no-op
            # commit cannot be what raises -- and the guard runs before it anyway.
            ReplaceCommitter(snapshot_operation=snapshot_operation).commit(
                None, removed=[object()], added=[object()]
            )


def test_upsert_on_a_transformed_partition_replaces_rather_than_duplicates(session):
    """The upstream regression the `<0.12` cap exists for, as a test (ZMBNI-19).

    Early PyIceberg 0.12 release candidates corrupt a partitioned `upsert`: the
    row that should have been replaced survives *beside* its replacement,
    silently, and a later `upsert` then fails with `Target table has duplicate
    rows, aborting upsert` -- a guard that is itself correct, detecting corruption
    0.12 created. Filed as apache/iceberg-python#3758, fixed by #3780.

    **Which transforms are affected, measured per transform** rather than
    characterised. On a regressed build:

    ==========================  =========================================
    `identity(k)`               correct
    `truncate(k, 2)`            correct
    `bucket(k, 4)`              **raises** `TypeError: Cannot convert
                                LongLiteral into string`
    `day` / `month` / `year`    **silently wrong**
    ==========================  =========================================

    So it is neither "partitioned" in general nor "any non-identity transform" --
    `truncate` is non-identity and correct. The class is transforms whose
    partition value has a **different type from its source column**, because the
    faulty predicate compares the source column against the transformed value:
    `EqualTo(Reference('ts'), LongLiteral(20455))` puts a timestamp beside a day
    ordinal. `truncate` preserves the type, so the comparison happens to hold;
    the temporal transforms produce an int from a timestamp and compare wrongly;
    `bucket` produces an int from a string, which is not comparable at all, so it
    crashes instead of corrupting. All six are correct on 0.11.1 and on 0.12.0rc2.

    This replaces a document that described the same thing in prose. It is a
    *tripwire*, not a trivial pass: 0.11.1 is the correct build, so it passes
    today and exists to fail the moment the cap is lifted onto a build that
    regressed. Upstream carries its own regression test as of `d0ee9d86` (#3780),
    `test_upsert_on_table_partitioned_by_transform`, which is what makes deleting
    the prose safe rather than merely tidy.

    Zamboni does not call `upsert`; ingestion does. The reproduction uses no
    Zamboni code, and lives here because this is where the reason for a
    dependency bound belongs.
    """
    import datetime as dt

    import pyarrow as pa
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import DayTransform
    from pyiceberg.types import IntegerType, NestedField, StringType, TimestampType

    table = session.catalog.create_table(
        "db.upsert_regression",
        schema=Schema(
            NestedField(1, "k", StringType(), required=False),
            NestedField(2, "v", IntegerType(), required=False),
            NestedField(3, "ts", TimestampType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="ts_day")
        ),
        properties={"format-version": "2"},
    )

    arrow = pa.schema(
        [
            pa.field("k", pa.string()),
            pa.field("v", pa.int32()),
            pa.field("ts", pa.timestamp("us")),
        ]
    )
    when = dt.datetime(2026, 1, 6, 12)

    def rows(pairs: list[tuple[str, int]]) -> pa.Table:
        return pa.table(
            {
                "k": [k for k, _ in pairs],
                "v": pa.array([v for _, v in pairs], type=pa.int32()),
                "ts": [when] * len(pairs),
            },
            schema=arrow,
        )

    table.append(rows([("a", 1), ("b", 1)]))
    table.refresh()

    # Asserted, not assumed. The defect needs one manifest holding both a
    # replaced row *and* a survivor -- the survivor is what forces the rewrite
    # that reaches the faulty predicate. Split these across two files and the
    # whole manifest is dropped, the faulty path is never entered, and this test
    # passes on a build that corrupts data. Verified: a variant appending the two
    # rows separately passes on a regressed build.
    assert len(table.inspect.files()) == 1, (
        "both rows must share one data file, or the upsert drops the manifest "
        "whole and never reaches the path this test exists to check"
    )

    result = table.upsert(rows([("a", 2)]), join_cols=["k"])
    table.refresh()

    assert (result.rows_updated, result.rows_inserted) == (1, 0), (
        f"expected one row updated and none inserted, got {result}"
    )

    # One scan, read once: comparing columns from two independent scans would
    # compare two different reads.
    arrived = table.scan().to_arrow()
    got = sorted(
        zip(arrived["k"].to_pylist(), arrived["v"].to_pylist(), strict=True),
    )
    assert got == [("a", 2), ("b", 1)], (
        f"upsert on a day-partitioned table returned {got}. Expected the replaced "
        "row to be gone: this is apache/iceberg-python#3758, and a build "
        "exhibiting it must not be inside the pyiceberg bound in pyproject.toml"
    )


def test_the_upsert_defect_needs_a_partition_spec(session):
    """The negative control the deleted document carried as prose (ZMBNI-19).

    "The partition spec is required to reproduce; the same script on an
    unpartitioned table is correct on both versions." That sentence justified the
    whole framing -- the defect is about comparing a source column against a
    *transformed* partition value, so with no partition there is nothing to
    compare wrongly. Confirmed on a regressed build: unpartitioned is correct
    there too.

    Kept as an assertion rather than a sentence because it is the control that
    makes the sibling test meaningful. If both passed on a regressed build, the
    sibling would be proving nothing about partitioning; if this one ever starts
    failing, the defect is not what either test says it is.
    """
    import datetime as dt

    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, NestedField, StringType, TimestampType

    table = session.catalog.create_table(
        "db.upsert_unpartitioned",
        schema=Schema(
            NestedField(1, "k", StringType(), required=False),
            NestedField(2, "v", IntegerType(), required=False),
            NestedField(3, "ts", TimestampType(), required=False),
        ),
        properties={"format-version": "2"},
    )
    arrow = pa.schema(
        [
            pa.field("k", pa.string()),
            pa.field("v", pa.int32()),
            pa.field("ts", pa.timestamp("us")),
        ]
    )
    when = dt.datetime(2026, 1, 6, 12)

    def rows(pairs: list[tuple[str, int]]) -> pa.Table:
        return pa.table(
            {
                "k": [k for k, _ in pairs],
                "v": pa.array([v for _, v in pairs], type=pa.int32()),
                "ts": [when] * len(pairs),
            },
            schema=arrow,
        )

    table.append(rows([("a", 1), ("b", 1)]))
    table.refresh()
    assert len(table.inspect.files()) == 1, "the control needs the same one-file shape"

    table.upsert(rows([("a", 2)]), join_cols=["k"])
    table.refresh()

    arrived = table.scan().to_arrow()
    got = sorted(zip(arrived["k"].to_pylist(), arrived["v"].to_pylist(), strict=True))
    assert got == [("a", 2), ("b", 1)], (
        f"unpartitioned upsert returned {got}; the defect in #3758 is specific to a "
        "partition spec, so this must hold on every build"
    )


# -- a delete that lands while a rewrite runs (#318) -----------------------

#: How the delete that lands during the rewrite is written, and whether the
#: rewrite must be refused. "elsewhere" deletes from the partition the rewrite
#: does not touch, so refusing it would be an over-refusal.
CONCURRENT_DELETES = {
    "position": True,
    "equality_partition": True,
    "equality_global": True,
    "equality_elsewhere": False,
}


def _a_delete_lands_while_a_rewrite_runs(session, kind: str):
    """A rewrite of partition b's file is planned; then a delete and an append land.

    The append makes the delete older than the branch head, which is what hid
    every kind from the library's check. For "equality_global" the table first
    drops its partitioning, so the delete is written under an unpartitioned
    spec and applies to the old spec's files too. Returns the handle the
    rewrite planned from and the file it removes.
    """
    from zamboni.testing import write_equality_deletes, write_position_deletes

    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category")
    )
    tbl = session.catalog.create_table(
        "db.c318", schema=SCHEMA, partition_spec=spec, properties={"format-version": "2"}
    )
    tbl.append(pa.concat_tables([batch(0, 4, "a"), batch(100, 4, "b")]))
    if kind == "equality_global":
        with tbl.update_spec() as update:
            update.remove_field("category")

    planned = session.table("db.c318")
    (doomed,) = [t.file for t in planned.scan().plan_files() if t.file.partition[0] == "b"]

    other = session.table("db.c318")
    if kind == "position":
        write_position_deletes(other, {doomed.file_path: [0]})
    elif kind == "equality_partition":
        write_equality_deletes(other, {"id": [100]}, partition={"category": "b"})
    elif kind == "equality_elsewhere":
        write_equality_deletes(other, {"id": [0]}, partition={"category": "a"})
    else:
        write_equality_deletes(other, {"id": [100]})
    session.table("db.c318").append(batch(900, 1, "a"))
    return planned, doomed


def _force(monkeypatch, **probes) -> None:
    from dataclasses import replace

    import zamboni.capabilities as capabilities_module

    forced = replace(capabilities_module.detect(), **probes)
    monkeypatch.setattr(capabilities_module, "detect", lambda: forced)


@pytest.mark.parametrize("kind", sorted(CONCURRENT_DELETES))
@pytest.mark.parametrize("path", ["library", "fallback"])
def test_a_rewrite_is_refused_when_a_delete_for_its_files_landed_meanwhile(
    session, monkeypatch, path, kind
):
    """Committed over such a delete, the rewritten rows are at a sequence number
    the delete no longer reaches, and the rows it removed come back (#318).

    "library" stands Zamboni's check down and needs a build whose own
    validation sees the delete; a build that does not skips. "fallback" stubs
    the library's validator out, so only `_refuse_deletes_added_meanwhile` can
    refuse -- on the fork the library would refuse first and the check would
    prove nothing. Both must also let through a delete the rewrite's file does
    not carry.
    """
    from pyiceberg.exceptions import ValidationException

    from zamboni.capabilities import detect

    if path == "library":
        if not detect().rewrite_sees_concurrent_deletes:
            pytest.skip("this build's own validation misses the delete: the fallback's case")
        _force(monkeypatch, rewrite_sees_concurrent_deletes=True)
    else:
        import pyiceberg.table.update.validate as validate

        monkeypatch.setattr(
            validate, "_validate_no_new_deletes_for_data_files", lambda *a, **k: None
        )
        _force(monkeypatch, rewrite_sees_concurrent_deletes=False)

    planned, doomed = _a_delete_lands_while_a_rewrite_runs(session, kind)
    head = session.table("db.c318").metadata.current_snapshot_id

    if CONCURRENT_DELETES[kind]:
        with pytest.raises(ValidationException, match="found new delete for replace data file"):
            ReplaceCommitter().commit(planned, removed=[doomed], added=[doomed])
        assert session.table("db.c318").metadata.current_snapshot_id == head, "nothing committed"
    else:
        outcome = ReplaceCommitter().commit(planned, removed=[doomed], added=[doomed])
        assert outcome.snapshot_id != head


def test_the_overwrite_label_still_gets_the_check_where_the_library_misses_deletes(
    session, monkeypatch
):
    """`snapshot_operation="overwrite"` takes the stock producer -- but not past a
    concurrent delete on a build that misses one, where the check is in ours."""
    import pyiceberg.table.update.validate as validate
    from pyiceberg.exceptions import ValidationException
    from pyiceberg.table.snapshots import Operation

    monkeypatch.setattr(validate, "_validate_no_new_deletes_for_data_files", lambda *a, **k: None)
    _force(monkeypatch, rewrite_sees_concurrent_deletes=False)
    planned, doomed = _a_delete_lands_while_a_rewrite_runs(session, "equality_global")

    with pytest.raises(ValidationException, match="found new delete for replace data file"):
        ReplaceCommitter(snapshot_operation="overwrite").commit(
            planned, removed=[doomed], added=[doomed]
        )

    _force(monkeypatch, rewrite_sees_concurrent_deletes=False)
    tbl = session.table("db.c318")
    # Read from the manifests: a scan refuses the table's equality delete.
    (live,) = [f.data_file for f in profile_table(tbl).live_files if f.data_file.spec_id == 1]
    outcome = ReplaceCommitter(snapshot_operation="overwrite").commit(
        tbl, removed=[live], added=[live]
    )
    snapshot = session.table("db.c318").snapshot_by_id(outcome.snapshot_id)
    assert snapshot.summary.operation == Operation.OVERWRITE, "the asked-for label is kept"
