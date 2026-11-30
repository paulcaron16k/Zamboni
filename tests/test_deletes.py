"""Dangling delete-file removal.

The operation is metadata-only, which makes it easy to get subtly wrong: an
untracked removal reads fine until an incremental consumer disagrees with the
snapshot summary. The tests that matter are the ones checking what the *new
snapshot* says, not just what a scan returns.
"""

from __future__ import annotations

import pytest
from pyiceberg.manifest import DataFileContent, ManifestContent
from pyiceberg.typedef import Record

from zamboni import CompactionConfig, TableCompactor
from zamboni.deletes import (
    DanglingDeleteCleaner,
    DanglingDeleteError,
    find_dangling,
)
from zamboni.profile import profile_table


def delete_files(tbl) -> list:
    """Live delete files, straight off the current snapshot's manifests."""
    snapshot = tbl.current_snapshot()
    found = []
    for manifest in snapshot.manifests(io=tbl.io):
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=True):
            if entry.data_file.content != DataFileContent.DATA:
                found.append(entry.data_file)
    return found


def live_ids(tbl) -> list[int]:
    tbl.refresh()
    return sorted(tbl.scan().to_arrow()["id"].to_pylist())


# -- detection -----------------------------------------------------------


def test_a_delete_that_still_applies_is_not_dangling(mor_table):
    """The most important negative: nothing has been compacted yet."""
    report = find_dangling(mor_table.table)

    assert report.delete_files == 1
    assert report.dangling_files == 0
    assert report.removable == []


def test_a_table_with_no_deletes_reports_nothing(unpartitioned):
    report = find_dangling(unpartitioned)
    assert report.delete_files == 0
    assert report.removable == []
    assert "no delete files" in report.describe()


def test_compaction_makes_the_delete_dangling(session, mor_table):
    """Compaction applies the deletes and supersedes the data file they name.

    That is exactly when a delete file stops applying -- and until now, exactly
    when it became permanently referenced dead weight.
    """
    assert find_dangling(mor_table.table).dangling_files == 0

    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")

    report = find_dangling(tbl)
    assert report.delete_files == 1
    assert report.dangling_files == 1
    assert len(report.removable) == 1


# -- removal -------------------------------------------------------------


def test_removal_drops_the_delete_file_from_the_table(session, mor_table):
    before = live_ids(mor_table.table)
    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")
    assert delete_files(tbl), "nothing to remove; the fixture changed"

    result = DanglingDeleteCleaner().run(tbl)

    assert result.removed == 1
    tbl = session.table("db.mor")
    assert delete_files(tbl) == []
    assert profile_table(tbl).position_delete_files == 0
    assert live_ids(tbl) == before, "removing a dangling delete changed the data"


def test_removal_is_recorded_in_the_snapshot_summary(session, mor_table):
    """Upstream's ``_deleted_entries`` filters to DATA, so without the override
    the file would vanish from the manifest list with no snapshot saying so."""
    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")

    DanglingDeleteCleaner().run(tbl)

    summary = session.table("db.mor").current_snapshot().summary
    # The two counters mean different things: one delete *file* was removed, and
    # it carried three delete *rows*. Conflating them is an easy way to write a
    # summary that quietly disagrees with the manifests.
    assert summary["removed-delete-files"] == "1"
    assert summary["removed-position-deletes"] == "3"
    assert summary.operation.value == "replace"
    assert summary["zamboni.operation"] == "remove-dangling-deletes"


#: Which code writes the manifest recording a delete file's removal (#315):
#: the library, Zamboni with the library's writer, or Zamboni with its own.
#: Each forces the probes to say so; a forced True needs the build to have it.
REMOVAL_WRITERS = {
    "library": {"rewrites_keep_manifest_content": True, "delete_manifests_writable": True},
    "fallback-library-writer": {
        "rewrites_keep_manifest_content": False,
        "delete_manifests_writable": True,
    },
    "fallback-own-writer": {
        "rewrites_keep_manifest_content": False,
        "delete_manifests_writable": False,
    },
}


@pytest.mark.parametrize("path", REMOVAL_WRITERS)
def test_a_removed_delete_file_is_recorded_in_a_delete_manifest_under_the_removing_snapshot(
    session, mor_table, monkeypatch, path
):
    """The DELETED entry for a delete file is in a delete manifest, stamped with the removal.

    The spec keeps delete files out of data manifests, and gives a DELETED
    entry the id of the snapshot that deleted it. Before #315 both were wrong:
    the entry sat in a manifest labelled ``data``, under the snapshot that had
    added the file. Read back from the manifest list *and* the avro header,
    since a reader may trust either.
    """
    from dataclasses import replace

    from pyiceberg.avro.file import AvroFile
    from pyiceberg.manifest import ManifestEntry, ManifestEntryStatus

    from zamboni import deletes
    from zamboni.capabilities import detect

    forced = REMOVAL_WRITERS[path]
    actual = detect()
    for probe, value in forced.items():
        if value and not getattr(actual, probe):
            pytest.skip(f"this build answers {probe} false, so the {path} path cannot run on it")
    monkeypatch.setattr(deletes, "detect", lambda: replace(actual, **forced))

    # Instrumentation, so a parametrisation that quietly took another path fails.
    taken = []
    real_writer = deletes._delete_manifest_writer
    monkeypatch.setattr(
        deletes,
        "_delete_manifest_writer",
        lambda producer, spec: taken.append(type(w := real_writer(producer, spec)).__name__) or w,
    )

    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")
    (removed,) = delete_files(tbl)
    before = live_ids(tbl)

    result = DanglingDeleteCleaner().run(tbl)

    expected_writer = {
        "library": [],
        "fallback-library-writer": ["ManifestWriterV2"],
        "fallback-own-writer": ["_DeleteManifestWriter"],
    }[path]
    assert taken == expected_writer

    tbl = session.table("db.mor")
    snapshot = tbl.current_snapshot()
    assert snapshot.snapshot_id == result.snapshot_id
    recorded = []
    for manifest in snapshot.manifests(io=tbl.io):
        entries = manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=False)
        holds = {e.data_file.content == DataFileContent.DATA for e in entries}
        assert holds == {manifest.content == ManifestContent.DATA}, (
            f"{manifest.manifest_path} is labelled {manifest.content.name} but holds other files"
        )
        for entry in entries:
            if entry.status == ManifestEntryStatus.DELETED and entry.data_file == removed:
                with AvroFile[ManifestEntry](tbl.io.new_input(manifest.manifest_path)) as avro:
                    header = avro.header.meta["content"]
                recorded.append((manifest.content, header, entry.snapshot_id))
    assert recorded == [(ManifestContent.DELETES, "deletes", snapshot.snapshot_id)]
    assert live_ids(tbl) == before


def test_removal_leaves_the_file_on_disk_for_time_travel(session, mor_table):
    """Metadata only -- older snapshots still reference it, as with compaction."""
    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")
    path = delete_files(tbl)[0].file_path

    DanglingDeleteCleaner().run(tbl)

    assert tbl.io.new_input(path).exists(), "a metadata-only operation deleted a file"


def test_dry_run_changes_nothing(session, mor_table):
    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")
    before = tbl.current_snapshot().snapshot_id

    result = DanglingDeleteCleaner(dry_run=True).run(tbl)

    assert result.dry_run and result.removed == 1
    tbl = session.table("db.mor")
    assert tbl.current_snapshot().snapshot_id == before
    assert delete_files(tbl), "a dry run removed the delete file"


def test_a_delete_that_still_applies_is_never_removed(session, mor_table):
    """The safety property: removing a live delete resurrects deleted rows."""
    tbl = mor_table.table
    before = live_ids(tbl)
    assert len(before) == 37

    result = DanglingDeleteCleaner().run(tbl)

    assert result.removed == 0
    tbl = session.table("db.mor")
    assert live_ids(tbl) == before
    assert set(mor_table.deleted_ids).isdisjoint(live_ids(tbl))


def test_running_twice_is_a_no_op(session, mor_table):
    TableCompactor(session, "db.mor", CompactionConfig()).execute()
    tbl = session.table("db.mor")
    DanglingDeleteCleaner().run(tbl)
    snapshot = session.table("db.mor").current_snapshot().snapshot_id

    result = DanglingDeleteCleaner().run(session.table("db.mor"))

    assert result.removed == 0
    assert session.table("db.mor").current_snapshot().snapshot_id == snapshot


# -- splitting a partially dangling delete manifest (#9) -----------------


def _partially_dangling(session, partitioned):
    """One delete manifest holding a delete that applies and one that does not.

    A position delete in each of two partitions lands in one delete manifest;
    then partition b's data is deleted, so b's delete applies to nothing while
    a's still applies. Returns the table, the delete that must stay, and the
    one that must go.
    """
    from zamboni.testing import write_position_deletes

    by_partition: dict = {}
    for task in partitioned.scan().plan_files():
        by_partition.setdefault(task.file.partition[0], task.file.file_path)
    assert sorted(by_partition) == ["a", "b"], "the fixture no longer has partitions a and b"
    assert write_position_deletes(partitioned, {p: [0] for p in by_partition.values()}) == 2
    partitioned.delete("category == 'b'")

    tbl = session.table("db.partitioned")
    delete_manifests = [
        m
        for m in tbl.current_snapshot().manifests(io=tbl.io)
        if m.content == ManifestContent.DELETES
    ]
    assert len(delete_manifests) == 1, "expected both delete files in one delete manifest"
    (kept,) = (f for f in delete_files(tbl) if f.partition[0] == "a")
    (gone,) = (f for f in delete_files(tbl) if f.partition[0] == "b")
    return tbl, kept, gone


def _force_removal_path(monkeypatch, path) -> list[str]:
    """Force the probes to choose ``path``, and record the writers it uses.

    Skips a forced True the build cannot honour. The list it returns names the
    class of every writer ``_delete_manifest_writer`` hands out, so a test can
    tell which code ran instead of trusting its parametrisation.
    """
    from dataclasses import replace

    from zamboni import deletes
    from zamboni.capabilities import detect

    forced = REMOVAL_WRITERS[path]
    actual = detect()
    for probe, value in forced.items():
        if value and not getattr(actual, probe):
            pytest.skip(f"this build answers {probe} false, so the {path} path cannot run on it")
    monkeypatch.setattr(deletes, "detect", lambda: replace(actual, **forced))

    taken: list[str] = []
    real_writer = deletes._delete_manifest_writer
    monkeypatch.setattr(
        deletes,
        "_delete_manifest_writer",
        lambda producer, spec: taken.append(type(w := real_writer(producer, spec)).__name__) or w,
    )
    return taken


def test_a_partially_dangling_manifest_is_planned_as_a_split(session, partitioned):
    """The dangling file is removable, and its manifest is rewritten, not dropped."""
    tbl, _, gone = _partially_dangling(session, partitioned)

    report = find_dangling(tbl)

    assert (report.delete_files, report.dangling_files) == (2, 1)
    assert report.removable == [gone]
    assert (len(report.manifests_dropped), len(report.manifests_rewritten)) == (0, 1)
    assert report.stuck == []
    assert "0 manifest(s) dropped whole, 1 rewritten" in report.describe()


@pytest.mark.parametrize("path", REMOVAL_WRITERS)
def test_a_split_keeps_the_delete_that_still_applies(session, partitioned, monkeypatch, path):
    """The whole hazard of #9: the surviving delete must stay a delete, unchanged.

    Rewritten into a manifest labelled ``data``, a reader takes its position
    deletes for rows; with a new sequence number, it applies to different
    data. So the survivor is read back from the new snapshot: in a delete
    manifest by the manifest list and the avro header, EXISTING, with the
    sequence numbers and adding snapshot it had. The rows a scan returns must
    not change, and the removed file is recorded as removed by this snapshot.
    """
    from pyiceberg.avro.file import AvroFile
    from pyiceberg.manifest import ManifestEntry, ManifestEntryStatus

    taken = _force_removal_path(monkeypatch, path)
    tbl, kept, gone = _partially_dangling(session, partitioned)
    (before,) = (
        e
        for m in tbl.current_snapshot().manifests(io=tbl.io)
        for e in m.fetch_manifest_entry(io=tbl.io, discard_deleted=True)
        if e.data_file == kept
    )
    rows_before = live_ids(tbl)

    result = DanglingDeleteCleaner(dry_run=False).run(tbl)

    # The fallback writes two delete manifests -- the rewrite and the removal
    # record -- and the library path none.
    assert (
        taken
        == {
            "library": [],
            "fallback-library-writer": ["ManifestWriterV2"] * 2,
            "fallback-own-writer": ["_DeleteManifestWriter"] * 2,
        }[path]
    )
    assert result.removed == 1
    after = session.table("db.partitioned")
    snapshot = after.current_snapshot()
    survivors, removals = [], []
    for manifest in snapshot.manifests(io=after.io):
        entries = manifest.fetch_manifest_entry(io=after.io, discard_deleted=False)
        holds = {e.data_file.content == DataFileContent.DATA for e in entries}
        assert holds == {manifest.content == ManifestContent.DATA}, (
            f"{manifest.manifest_path} is labelled {manifest.content.name} but holds other files"
        )
        with AvroFile[ManifestEntry](after.io.new_input(manifest.manifest_path)) as avro:
            header = avro.header.meta["content"]
        for entry in entries:
            if entry.data_file == kept and entry.status != ManifestEntryStatus.DELETED:
                survivors.append((manifest.content, header, entry))
            if entry.data_file == gone and entry.status == ManifestEntryStatus.DELETED:
                removals.append((manifest.content, header, entry.snapshot_id))

    assert len(survivors) == 1, "the delete that still applies is not referenced exactly once"
    content, header, entry = survivors[0]
    assert (content, header) == (ManifestContent.DELETES, "deletes")
    assert entry.status == ManifestEntryStatus.EXISTING
    assert (entry.sequence_number, entry.file_sequence_number, entry.snapshot_id) == (
        before.sequence_number,
        before.file_sequence_number,
        before.snapshot_id,
    )
    assert removals == [(ManifestContent.DELETES, "deletes", snapshot.snapshot_id)]
    assert delete_files(after) == [kept]
    assert live_ids(after) == rows_before
    assert snapshot.summary["removed-delete-files"] == "1"


@pytest.mark.parametrize("path", REMOVAL_WRITERS)
def test_the_declaration_matches_what_removal_does_to_a_partially_dangling_manifest(
    session, partitioned, monkeypatch, path
):
    """#310: the declaration is checked against the operation, not its own text.

    Run the removal on a real partially dangling manifest and look. FULL
    promises the dangling file goes and the live one stays; anything less must
    be declared as less. Run on each path, with the probes forced as the
    declaration then sees them, because which code splits differs by path
    while the declaration does not.
    """
    from zamboni import deletes
    from zamboni.maintainers import Support
    from zamboni.maintainers.local import dangling_delete_support

    _force_removal_path(monkeypatch, path)
    tbl, kept, _ = _partially_dangling(session, partitioned)
    rows_before = live_ids(tbl)

    DanglingDeleteCleaner(dry_run=False).run(tbl)
    after = session.table("db.partitioned")
    split = delete_files(after) == [kept]

    support = dangling_delete_support(deletes.detect())
    assert (support.support is Support.FULL) == split, (
        f"declared {support.support.name}, but the removal "
        f"{'split' if split else 'did not split'} the manifest"
    )
    assert live_ids(after) == rows_before


def test_a_lost_survivor_is_caught_after_the_commit(session, partitioned, monkeypatch):
    """Dropping the delete that still applies brings its rows back, so it is checked.

    A rewrite that loses the survivor -- here, one that drops every partly
    emptied manifest -- commits a table whose removed file is gone, which is
    all the check of removed files can see. The check of what remains is what
    catches it.
    """
    from zamboni import deletes

    tbl, kept, _ = _partially_dangling(session, partitioned)

    def drops_partial_manifests(self):
        snapshot = self._transaction.table_metadata.snapshot_by_name(name=self._target_branch)
        return [
            m
            for m in snapshot.manifests(io=self._io)
            if not any(
                e.data_file in self._deleted_data_files
                for e in m.fetch_manifest_entry(io=self._io, discard_deleted=True)
            )
        ]

    monkeypatch.setattr(deletes._RemoveDeleteFiles, "_existing_manifests", drops_partial_manifests)

    with pytest.raises(DanglingDeleteError, match="the rows they delete are back"):
        DanglingDeleteCleaner(dry_run=False).run(tbl)
    assert kept.file_path not in deletes._live_delete_paths(session.table("db.partitioned"))


def test_simulated_deletes_are_committed_as_a_delete_not_an_append(partitioned):
    """An append means "only data added"; a reader would never apply its deletes (#240).

    The helper committed through `_FastAppendFiles`, which the maintenance fork
    refuses for delete files since 1a47312b, as Java's `AppendFiles` does. It
    is an `_OverwriteFiles` now, declaring `delete` because only deletes are
    added -- asserted on the producer as well as the label, since the label
    was already `delete` while the producer was the append one.
    """
    from pyiceberg.table.snapshots import Operation
    from pyiceberg.table.update.snapshot import _FastAppendFiles, _OverwriteFiles

    from zamboni import testing

    assert issubclass(testing._CommitDeleteFiles, _OverwriteFiles)
    assert not issubclass(testing._CommitDeleteFiles, _FastAppendFiles)

    target = next(task.file.file_path for task in partitioned.scan().plan_files())
    testing.add_position_deletes(partitioned, target, [0])
    assert partitioned.current_snapshot().summary.operation == Operation.DELETE


def test_delete_files_land_in_a_delete_manifest(mor_table):
    """The simulation has to be faithful at the manifest level too.

    Appending through PyIceberg's own producer puts delete files in a manifest
    labelled ``content: data``. PyIceberg and DuckDB both dispatch on the
    entry's content and cope, so nothing here would have failed -- an engine
    that prunes on manifest content would silently apply no deletes at all.
    """
    tbl = mor_table.table
    contents = {m.content for m in tbl.current_snapshot().manifests(io=tbl.io)}
    assert ManifestContent.DELETES in contents

    for manifest in tbl.current_snapshot().manifests(io=tbl.io):
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=True):
            is_delete = entry.data_file.content != DataFileContent.DATA
            assert is_delete == (manifest.content == ManifestContent.DELETES), (
                f"{manifest.manifest_path} content={manifest.content} holds "
                f"a file with content={entry.data_file.content}"
            )


# -- the equality-delete simulator (#300, #301) ----------------------------------


def test_an_equality_delete_is_written_into_the_partition_it_names(partitioned):
    """An equality delete applies only within its partition, so the file must
    carry the partition's tuple; one that did not would delete nothing."""
    from zamboni.testing import write_equality_deletes

    written = write_equality_deletes(partitioned, {"id": [500]}, partition={"category": "b"})

    assert written.content == DataFileContent.EQUALITY_DELETES
    assert written.partition == Record("b")
    assert partitioned.current_snapshot().summary["total-equality-deletes"] == "1"


@pytest.mark.parametrize("partition", [None, {}, {"id": 1}, {"category": "b", "id": 1}])
def test_a_partitioned_table_refuses_an_equality_delete_without_its_partition(
    partitioned, partition
):
    from zamboni.testing import write_equality_deletes

    with pytest.raises(ValueError, match=r"partition must name exactly .*\['category'\]"):
        write_equality_deletes(partitioned, {"id": [500]}, partition=partition)


def test_an_unpartitioned_table_refuses_a_partition(unpartitioned):
    from zamboni.testing import write_equality_deletes

    with pytest.raises(ValueError, match=r"partition must name exactly .*\[\]"):
        write_equality_deletes(unpartitioned, {"id": [1]}, partition={"category": "a"})


# -- which delete files a data file pulls in (#306) ------------------------------

#: Spec 0 partitioned, spec 1 unpartitioned, spec 2 partitioned differently:
#: the three specs a table can have accumulated by evolution.
UNPARTITIONED_SPECS = frozenset({1})
DATA_KEYS = [(0, Record("a")), (1, Record()), (2, Record("a"))]
DELETE_KEYS = [(0, Record("a")), (0, Record("b")), (1, Record()), (2, Record("a"))]
KINDS = [DataFileContent.POSITION_DELETES, DataFileContent.EQUALITY_DELETES]
DELETE_SEQ = 5


def spec_says_it_applies(kind, delete_key, data_key, data_seq) -> bool:
    """The Iceberg spec's "Scan Planning" rules, written out on their own.

    A position delete applies to data in its own spec and partition at or
    below its sequence number. An equality delete applies strictly below its
    sequence number, within its own spec and partition -- or to every data file
    when its spec is unpartitioned.
    """
    if kind == DataFileContent.POSITION_DELETES:
        return delete_key == data_key and data_seq <= DELETE_SEQ
    in_scope = delete_key[0] in UNPARTITIONED_SPECS or delete_key == data_key
    return in_scope and data_seq < DELETE_SEQ


def _entry(content, key, seq, path):
    from pyiceberg.manifest import DataFile, FileFormat, ManifestEntry, ManifestEntryStatus

    data_file = DataFile.from_args(
        content=content,
        file_path=path,
        file_format=FileFormat.PARQUET,
        partition=key[1],
        file_size_in_bytes=1,
        record_count=1,
        equality_ids=[1] if content == DataFileContent.EQUALITY_DELETES else None,
    )
    data_file.spec_id = key[0]
    return ManifestEntry.from_args(
        status=ManifestEntryStatus.ADDED, sequence_number=seq, data_file=data_file
    )


@pytest.mark.parametrize("kind", KINDS, ids=lambda k: k.name.lower())
@pytest.mark.parametrize("delete_key", DELETE_KEYS, ids=lambda k: f"delete{k[0]}{tuple(k[1])}")
@pytest.mark.parametrize("data_key", DATA_KEYS, ids=lambda k: f"data{k[0]}{tuple(k[1])}")
@pytest.mark.parametrize("data_seq", [DELETE_SEQ - 1, DELETE_SEQ, DELETE_SEQ + 1])
def test_a_delete_applies_as_the_spec_says(kind, delete_key, data_key, data_seq):
    from zamboni.deletes import DeleteIndex

    delete = _entry(kind, delete_key, DELETE_SEQ, "s3://w/delete.parquet")
    data = _entry(DataFileContent.DATA, data_key, data_seq, "s3://w/data.parquet")
    index = DeleteIndex(unpartitioned_specs=UNPARTITIONED_SPECS)
    index.add(delete)

    applied = index.for_data_file(data)

    assert (delete.data_file in applied) == spec_says_it_applies(
        kind, delete_key, data_key, data_seq
    )


def test_a_global_equality_delete_survives_partition_evolution(session, partitioned):
    """#306: written under the unpartitioned spec evolution left, an equality
    delete applies to the files written under the old one too. Before the fix
    it was called dangling and removed, and Spark then read the row again
    (test_dangling_removal_keeps_a_global_equality_delete is the live half)."""
    from zamboni.testing import write_equality_deletes

    with partitioned.update_spec() as update:
        update.remove_field("category")
    partitioned.refresh()
    write_equality_deletes(partitioned, {"id": [500]})

    report = find_dangling(partitioned)
    assert report.delete_files == 1
    assert report.dangling_files == 0, "a live global equality delete was called dangling"

    result = DanglingDeleteCleaner(dry_run=False).run(partitioned)
    assert result.removed == 0
    assert len(delete_files(session.table("db.partitioned"))) == 1


def test_a_partition_scoped_equality_delete_with_no_data_left_in_its_partition_is_dangling(
    partitioned,
):
    """The other side of the rule: scoped to "b", the delete is dangling once
    no data file in "b" is older than it -- here, once "b" is overwritten."""
    from pyiceberg.expressions import EqualTo

    from zamboni.testing import write_equality_deletes

    write_equality_deletes(partitioned, {"id": [500]}, partition={"category": "b"})
    partitioned.delete(EqualTo("category", "b"))

    report = find_dangling(partitioned)
    assert (report.delete_files, report.dangling_files) == (1, 1)
