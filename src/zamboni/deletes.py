# SPDX-License-Identifier: Apache-2.0
"""Remove delete files that no longer apply to any live data file.

Compaction applies deletes as it rewrites: the surviving rows are written
without the deleted ones, and the new data files carry a higher sequence
number, so the old delete files stop applying. They stay *referenced* though --
:class:`~pyiceberg.table.update.snapshot._OverwriteFiles` cannot remove them --
and the profiler has been reporting that as ``dangling-delete-files`` ever since
merge-on-read support landed. This module is what finally clears them.

Two upstream facts shape the design, both verified against 0.11.1 and main:

1. ``_OverwriteFiles._deleted_entries`` filters entries to
   ``DataFileContent.DATA``, so passing a delete file to ``delete_data_file``
   drops it from the rewritten manifest without recording a DELETED entry.
   :class:`_RemoveDeleteFiles` overrides that.

2. Those removal entries are written by ``_SnapshotProducer._manifests``,
   which on stock 0.12.0 and on fork tags before ``maintenance/2026-11-29``
   groups them by spec alone and writes each group as a *data* manifest. So a
   delete file's removal was recorded in a data manifest, and until #315 under
   the snapshot that added it rather than the one that removed it.
   :class:`_RemoveDeleteFiles` writes them into a delete manifest itself
   unless ``rewrites_keep_manifest_content`` says the library already does.

3. A partly emptied manifest is rewritten by
   ``_OverwriteFiles._existing_manifests``. On stock 0.12.0 that asks
   ``new_manifest_writer(spec)`` for the default content, DATA, and
   ``ManifestWriterV2.content()`` returns DATA unconditionally anyway, so a
   delete manifest rewritten there claims to hold data files, and a reader
   treats its position deletes as rows. The maintenance fork from
   ``maintenance/2026-11-29`` keeps the manifest's content (#315, probed as
   ``rewrites_keep_manifest_content``). Where it does not,
   :meth:`_RemoveDeleteFiles._existing_manifests` rewrites the manifest
   itself, through the same writer as point 2.

Hence a partially dangling delete manifest is **split** (#9): its dangling
files are removed, and the files that still apply are rewritten into a new
delete manifest as EXISTING entries, keeping their sequence numbers and the
snapshot that added them -- a delete applies by sequence number, so a rewrite
that changed one would change which rows it deletes. After the commit,
:class:`DanglingDeleteCleaner` checks that every delete file it did not mean to
remove is still live, since losing one brings its deleted rows back.

Whether a position delete still applies is not decided here. That question is
answered by ``pyiceberg.table.delete_file_index``, which is the same code the
scan planner uses. Equality deletes are the exception, decided here by the
spec's rules in :class:`DeleteIndex`: that index treats them as position
deletes, and in one case that called a live delete dangling (#306).
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Mapping, Set
from dataclasses import dataclass, field

from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
    ManifestWriter,
    ManifestWriterV2,
    write_manifest,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation
from pyiceberg.typedef import Record

from .capabilities import detect
from .committer import ConcurrentModification, _ReplaceFiles
from .health import OPERATION_STAMP, REMOVE_DANGLING_DELETES_STAMP
from .units import human_bytes

logger = logging.getLogger(__name__)

DELETE_CONTENT = (DataFileContent.POSITION_DELETES, DataFileContent.EQUALITY_DELETES)


class DanglingDeleteError(RuntimeError):
    """The removal could not be performed safely."""


class _DeleteManifestWriter(ManifestWriterV2):
    """A manifest writer that labels what it writes as delete files.

    Stock 0.12.0's ``ManifestWriterV2`` hardcodes ``content()`` to ``DATA`` and
    writes ``content: data`` into the avro metadata. Both have to change
    together -- the manifest-list entry and the file itself must agree, or a
    reader that trusts one over the other sees a different table. Used only
    where ``delete_manifests_writable`` is false: see
    :func:`_delete_manifest_writer`.
    """

    def content(self) -> ManifestContent:
        return ManifestContent.DELETES

    @property
    def _meta(self) -> dict[str, str]:
        return {**super()._meta, "content": "deletes"}


def _delete_manifest_writer(producer: _ReplaceFiles, spec: PartitionSpec) -> ManifestWriter:
    """A writer for one delete manifest of ``producer``'s snapshot.

    The library's own where ``delete_manifests_writable`` held -- asked for
    through ``write_manifest``, the function that probe wrote with -- and
    :class:`_DeleteManifestWriter` otherwise, so every build can record a
    delete file's removal where the spec puts it. Format version 2 only: V1
    has no delete files, and neither writer here writes V3.
    """
    metadata = producer._transaction.table_metadata
    if metadata.format_version != 2:
        raise DanglingDeleteError(
            f"cannot write a delete manifest for format version {metadata.format_version}"
        )
    schema = metadata.schema()
    output = producer.new_manifest_output()
    if detect().delete_manifests_writable:
        return write_manifest(
            format_version=2,
            spec=spec,
            schema=schema,
            output_file=output,
            snapshot_id=producer._snapshot_id,
            avro_compression=producer._compression,
            content=ManifestContent.DELETES,
        )
    return _DeleteManifestWriter(
        spec=spec,
        schema=schema,
        output_file=output,
        snapshot_id=producer._snapshot_id,
        avro_compression=producer._compression,
    )


class _RemoveDeleteFiles(_ReplaceFiles):
    """A replace producer that can also remove *delete* files.

    The stock ``_deleted_entries`` records only ``DataFileContent.DATA``, which
    would leave the removal untracked: the file vanishes from the manifest list
    but no snapshot says it was removed, so incremental readers never learn and
    the summary totals are wrong.

    Recording them is not enough on its own: the library writes those entries,
    and rewrites a partly emptied manifest, as data manifests unless it labels
    manifests by what they hold, which the ``rewrites_keep_manifest_content``
    probe establishes. Where it does not, :meth:`_manifests` holds the delete
    files' entries back from it and writes them itself (#315), and
    :meth:`_existing_manifests` rewrites the delete manifests itself (#9).
    Where it does, both overrides stand down, so the two cannot drift apart.
    """

    #: Collects the delete files' removal entries while :meth:`_manifests`
    #: holds them back from the library; ``None`` the rest of the time.
    _held_back: list[ManifestEntry] | None = None

    def _deleted_entries(self) -> list[ManifestEntry]:
        if self._parent_snapshot_id is None:
            return []
        previous = self._transaction.table_metadata.snapshot_by_id(self._parent_snapshot_id)
        if previous is None:  # pragma: no cover - cannot remove from an empty table
            raise ValueError(f"Could not find the previous snapshot: {self._parent_snapshot_id}")

        entries = []
        for manifest in previous.manifests(self._io):
            for entry in manifest.fetch_manifest_entry(self._io, discard_deleted=True):
                # The one change from upstream: no content filter. Data files
                # and delete files alike are recorded as removed.
                if entry.data_file in self._deleted_data_files:
                    entries.append(
                        ManifestEntry.from_args(
                            status=ManifestEntryStatus.DELETED,
                            # The snapshot that removes it, as the spec defines a
                            # DELETED entry's id and upstream writes it. Copying
                            # the entry's own id recorded the snapshot that added
                            # the file instead (#315).
                            snapshot_id=self._snapshot_id,
                            sequence_number=entry.sequence_number,
                            file_sequence_number=entry.file_sequence_number,
                            data_file=entry.data_file,
                        )
                    )
        if self._held_back is None:
            return entries
        self._held_back.extend(e for e in entries if e.data_file.content != DataFileContent.DATA)
        return [e for e in entries if e.data_file.content == DataFileContent.DATA]

    def _manifests(self) -> list[ManifestFile]:
        """The library's manifests, with delete files' removals in delete manifests.

        Stands down where the library already writes them there. Otherwise the
        library writes everything else, and the entries it would have written
        into a data manifest are written here, one delete manifest per spec.
        The library calls :meth:`_deleted_entries` once, from inside its own
        ``_manifests``, so collecting them during that call misses none.
        """
        if detect().rewrites_keep_manifest_content:
            return super()._manifests()

        self._held_back = []
        try:
            manifests = super()._manifests()
            held_back = self._held_back
        finally:
            self._held_back = None

        by_spec: dict[int, list[ManifestEntry]] = defaultdict(list)
        for entry in held_back:
            by_spec[entry.data_file.spec_id].append(entry)
        for spec_id, entries in sorted(by_spec.items()):
            with _delete_manifest_writer(self, self.spec(spec_id)) as writer:
                for entry in entries:
                    writer.add_entry(entry)
            manifests.append(writer.to_manifest_file())
        return manifests

    def _existing_manifests(self) -> list[ManifestFile]:
        """The parent's manifests, less the removed files, each keeping its content.

        Stands down where the library already rewrites a manifest with the
        content it was written with. Otherwise this is upstream's loop with one
        change, the writer: a delete manifest is rewritten through
        :func:`_delete_manifest_writer`, never ``new_manifest_writer(spec)``,
        whose default content is DATA. Upstream's partition pruning is left
        out, which reads every manifest rather than skipping some and decides
        nothing: an entry is removed by identity with ``_deleted_data_files``.
        """
        if detect().rewrites_keep_manifest_content:
            return super()._existing_manifests()

        snapshot = self._transaction.table_metadata.snapshot_by_name(name=self._target_branch)
        if snapshot is None:
            return []
        kept: list[ManifestFile] = []
        for manifest in snapshot.manifests(io=self._io):
            live = manifest.fetch_manifest_entry(io=self._io, discard_deleted=True)
            survivors = [e for e in live if e.data_file not in self._deleted_data_files]
            if len(survivors) == len(live):
                kept.append(manifest)
                continue
            if not survivors:
                continue
            spec = self.spec(manifest.partition_spec_id)
            writer = (
                self.new_manifest_writer(spec)
                if manifest.content == ManifestContent.DATA
                else _delete_manifest_writer(self, spec)
            )
            with writer:
                for entry in survivors:
                    writer.add_entry(
                        ManifestEntry.from_args(
                            status=ManifestEntryStatus.EXISTING,
                            snapshot_id=entry.snapshot_id,
                            sequence_number=entry.sequence_number,
                            file_sequence_number=entry.file_sequence_number,
                            data_file=entry.data_file,
                        )
                    )
            kept.append(writer.to_manifest_file())
        return kept


@dataclass(frozen=True)
class DeleteManifest:
    """A delete manifest, and how much of it is dangling."""

    path: str
    live: tuple[DataFile, ...]
    dangling: tuple[DataFile, ...]

    @property
    def fully_dangling(self) -> bool:
        return bool(self.dangling) and len(self.dangling) == len(self.live)


@dataclass
class DanglingReport:
    identifier: str
    delete_files: int = 0
    dangling_files: int = 0
    removable: list[DataFile] = field(default_factory=list)
    #: Delete manifests every live entry of which is dangling: dropped whole.
    manifests_dropped: list[str] = field(default_factory=list)
    #: Delete manifests holding dangling files and files that still apply:
    #: rewritten around the latter (#9).
    manifests_rewritten: list[str] = field(default_factory=list)
    #: Dangling but retained. Empty since #9 splits a partially dangling
    #: manifest; kept so ``--json`` keeps its ``stuck`` counter, which a
    #: consumer may alert on.
    stuck: list[DataFile] = field(default_factory=list)

    @property
    def removable_bytes(self) -> int:
        return sum(f.file_size_in_bytes for f in self.removable)

    def describe(self) -> str:
        if not self.delete_files:
            return f"{self.identifier}: no delete files"
        lines = [
            f"{self.identifier}: {self.delete_files} delete file(s), {self.dangling_files} dangling"
        ]
        if self.removable:
            lines.append(
                f"  {len(self.removable)} removable ({human_bytes(self.removable_bytes)}): "
                f"{len(self.manifests_dropped)} manifest(s) dropped whole, "
                f"{len(self.manifests_rewritten)} rewritten around the delete files that "
                "still apply"
            )
        return "\n".join(lines)


class DeleteIndex:
    """Which delete files a scan would apply to each data file.

    Position deletes and deletion vectors go through PyIceberg's
    ``DeleteFileIndex``, the index its scan planner builds. Equality deletes do
    not, because that index treats every delete as a position delete (its
    docstring: "Indexes position delete files"), and the spec's "Scan Planning"
    section gives equality deletes two rules it gets wrong:

    * An equality delete applies to a data file whose data sequence number is
      *strictly lower* than its own. The index also applies it at an equal one,
      which keeps a file that could go -- the file a Spark compaction leaves on
      an unpartitioned table (#305).
    * An equality delete whose spec is unpartitioned is *global*: it applies to
      data files of every spec. The index matches it only against its own
      spec, so after partition evolution it called a live delete dangling, and
      removing it brought deleted rows back (#306).

    Otherwise an equality delete applies within its own spec and partition, as
    a position delete does. Neither path prunes by column bounds, so both can
    only over-apply -- which keeps a delete file, never removes a live one.

    Add every delete before asking: a manifest listing need not put delete
    manifests first.
    """

    def __init__(self, *, unpartitioned_specs: Set[int]) -> None:
        from pyiceberg.table.delete_file_index import DeleteFileIndex

        self._unpartitioned_specs = unpartitioned_specs
        self._positional = DeleteFileIndex()
        self._global_equality: list[tuple[int, DataFile]] = []
        self._scoped_equality: dict[tuple[int, Record], list[tuple[int, DataFile]]] = defaultdict(
            list
        )

    @classmethod
    def for_table(cls, tbl: Table) -> DeleteIndex:
        return cls(
            unpartitioned_specs={
                spec_id for spec_id, spec in tbl.specs().items() if spec.is_unpartitioned()
            }
        )

    def add(self, entry: ManifestEntry) -> None:
        delete = entry.data_file
        seq = entry.sequence_number or 0
        if delete.content != DataFileContent.EQUALITY_DELETES:
            self._positional.add_delete_file(entry, delete.partition)
        elif delete.spec_id in self._unpartitioned_specs:
            self._global_equality.append((seq, delete))
        else:
            self._scoped_equality[(delete.spec_id, delete.partition)].append((seq, delete))

    def for_data_file(self, entry: ManifestEntry) -> set[DataFile]:
        data = entry.data_file
        seq = entry.sequence_number or 0
        applied: set[DataFile] = set()
        if not self._positional.is_empty():
            applied |= self._positional.for_data_file(seq, data, data.partition)
        for delete_seq, delete in (
            *self._global_equality,
            *self._scoped_equality.get((data.spec_id, data.partition), ()),
        ):
            if seq < delete_seq:
                applied.add(delete)
        return applied


def find_dangling(tbl: Table, *, assuming_rewritten: Set[str] = frozenset()) -> DanglingReport:
    """Delete files the current snapshot references but no live data file needs.

    Which delete files a data file pulls in is :class:`DeleteIndex`: position
    deletes through PyIceberg's own ``DeleteFileIndex``, equality deletes by the
    spec's rules, which that index does not know (#306).

    ``assuming_rewritten`` answers the same question for the table a rewrite of
    those data files (by path) would leave, which is how a compaction preview
    says what it would leave dangling (#289). Their replacements need no delete
    file this snapshot references: a rewrite commits them at a sequence number
    above every existing delete's, and a delete applies only to data files at or
    below its own (position) or below it (equality). So they are left out of
    the live set rather than replaced in it.
    """
    identifier = ".".join(tbl.name())
    report = DanglingReport(identifier=identifier)

    snapshot = tbl.current_snapshot()
    if snapshot is None:
        return report

    per_manifest: dict[str, list[DataFile]] = defaultdict(list)
    delete_entries: list[ManifestEntry] = []
    data_entries: list[ManifestEntry] = []

    for manifest in snapshot.manifests(io=tbl.io):
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=True):
            if entry.data_file.content in DELETE_CONTENT:
                delete_entries.append(entry)
                per_manifest[manifest.manifest_path].append(entry.data_file)
                report.delete_files += 1
            elif entry.data_file.content == DataFileContent.DATA:
                data_entries.append(entry)

    if not report.delete_files:
        return report

    index = DeleteIndex.for_table(tbl)
    for entry in delete_entries:
        index.add(entry)
    # Every delete file some live data file would pull in.
    applied: set[DataFile] = set()
    for entry in data_entries:
        if entry.data_file.file_path not in assuming_rewritten:
            applied |= index.for_data_file(entry)

    for path, delete_files in per_manifest.items():
        dangling = tuple(f for f in delete_files if f not in applied)
        report.dangling_files += len(dangling)
        # Not `manifest`: that name is the ManifestFile from the loop above, and
        # rebinding it to a different type here reads as the same thing.
        grouped = DeleteManifest(path=path, live=tuple(delete_files), dangling=dangling)
        if not grouped.dangling:
            continue
        report.removable.extend(dangling)
        if grouped.fully_dangling:
            report.manifests_dropped.append(path)
        else:
            report.manifests_rewritten.append(path)

    return report


def _live_delete_paths(tbl: Table) -> set[str]:
    """Paths of the delete files the current snapshot references.

    Decided by each entry's content, as :func:`find_dangling` does, not by its
    manifest's label: a delete file another writer filed in a data manifest
    still applies.
    """
    snapshot = tbl.current_snapshot()
    if snapshot is None:
        return set()
    return {
        entry.data_file.file_path
        for manifest in snapshot.manifests(io=tbl.io)
        for entry in manifest.fetch_manifest_entry(io=tbl.io, discard_deleted=True)
        if entry.data_file.content in DELETE_CONTENT
    }


@dataclass
class DeleteCleanupResult:
    report: DanglingReport
    removed: int = 0
    removed_bytes: int = 0
    snapshot_id: int | None = None
    dry_run: bool = False

    def describe(self) -> str:
        verb = "would remove" if self.dry_run else "removed"
        lines = [self.report.describe()]
        if self.removed:
            lines.append(
                f"  {verb} {self.removed} delete file(s) ({human_bytes(self.removed_bytes)})"
            )
        return "\n".join(lines)

    def as_dict(self) -> dict[str, object]:
        """Counters only. See :class:`~zamboni.maintainers.Reportable`.

        `report.removable` and `report.stuck` are `list[DataFile]` -- PyIceberg
        objects, deliberately reported as counts. `stuck` counted dangling files
        sharing a manifest with a delete file that still applies; since #9
        splits such a manifest it is always 0, and stays in the output so a
        consumer alerting on it keeps a counter to read.
        """
        return {
            "operation": "remove-dangling-deletes",
            "table": self.report.identifier,
            "delete_files": self.report.delete_files,
            "dangling_files": self.report.dangling_files,
            "removable": len(self.report.removable),
            "removable_bytes": self.report.removable_bytes,
            "stuck": len(self.report.stuck),
            "manifests_dropped": len(self.report.manifests_dropped),
            "manifests_rewritten": len(self.report.manifests_rewritten),
            "files_removed": self.removed,
            "bytes_removed": self.removed_bytes,
            "snapshot_id": self.snapshot_id,
            "dry_run": self.dry_run,
        }


class DanglingDeleteCleaner:
    """Drops delete files that apply to nothing.

    Metadata only: the delete files stay on disk, still referenced by older
    snapshots, exactly as compaction's superseded data files do. Snapshot expiry
    and orphan removal are what free the bytes.
    """

    def __init__(self, *, dry_run: bool = False, stamp: Mapping[str, str] | None = None) -> None:
        """
        Args:
            stamp: Further snapshot properties, written beside this operation's
                own -- which win on a clash, so nothing passed here can relabel
                the commit.
        """
        self._dry_run = dry_run
        self._stamp = dict(stamp or {})

    def run(self, tbl: Table) -> DeleteCleanupResult:
        report = find_dangling(tbl)
        result = DeleteCleanupResult(report=report, dry_run=self._dry_run)
        if not report.removable:
            return result

        result.removed = len(report.removable)
        result.removed_bytes = report.removable_bytes
        if self._dry_run:
            return result

        # Kept, where compaction's equivalent was deleted in ZMBNI-79. This
        # producer does populate `_deleted_data_files`, so upstream's
        # `_validate_data_files_exist` does run -- but what it hands it are
        # *delete* files routed through `delete_data_file` (see this module's
        # header), and whether that validator finds them has not been measured.
        # Compaction's removal was backed by an adversarial test on a live
        # catalog; this one would need its own before the same argument applies.
        snapshot = tbl.current_snapshot()
        expected = snapshot.snapshot_id if snapshot else None
        live_before = _live_delete_paths(tbl)

        tbl.refresh()
        current = tbl.current_snapshot()
        if (current.snapshot_id if current else None) != expected:
            raise ConcurrentModification(
                "table snapshot changed between planning and removing dangling deletes"
            )

        properties = {
            **self._stamp,
            OPERATION_STAMP: REMOVE_DANGLING_DELETES_STAMP,
            "zamboni.removed-delete-files": str(len(report.removable)),
        }
        with tbl.transaction() as txn:
            producer = _RemoveDeleteFiles(
                operation=Operation.REPLACE,
                transaction=txn,
                io=tbl.io,
                branch="main",
                snapshot_properties=properties,
            )
            with producer as update:
                for data_file in report.removable:
                    update.delete_data_file(data_file)

        tbl.refresh()
        new_snapshot = tbl.current_snapshot()
        result.snapshot_id = new_snapshot.snapshot_id if new_snapshot else None

        # The point of the operation, asserted rather than assumed: none of the
        # removed files may still be referenced by the new snapshot, and every
        # other delete file must be. A split manifest is rewritten, so a survivor
        # lost there would bring the rows it deletes back -- the worse failure,
        # and the one a check of the removed files alone would never see.
        removed_paths = {f.file_path for f in report.removable}
        live_after = _live_delete_paths(tbl)
        if live_after & removed_paths:
            raise DanglingDeleteError(
                f"{report.identifier}: {len(live_after & removed_paths)} delete file(s) are "
                "still referenced after the commit"
            )
        if lost := (live_before - removed_paths) - live_after:
            raise DanglingDeleteError(
                f"{report.identifier}: {len(lost)} delete file(s) that still apply are no "
                f"longer referenced after the commit, so the rows they delete are back: "
                f"{', '.join(sorted(lost))}"
            )
        return result
