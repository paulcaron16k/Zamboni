# SPDX-License-Identifier: Apache-2.0
"""Commit a compaction as an Iceberg ``replace`` snapshot.

``replace`` is the spec's operation for "data and delete files were added and
removed without changing table data; i.e., compaction" (see the
:class:`~pyiceberg.table.snapshots.Operation` docstring). It is not cosmetic:
incremental and CDC readers use the operation to decide whether a snapshot
changed any rows, so labelling a compaction ``overwrite`` makes them re-process
data that did not change.

PyIceberg cannot emit one on its own. ``UpdateSnapshot.overwrite()`` hardcodes
``Operation.OVERWRITE``, and -- more awkwardly -- ``update_snapshot_summaries``
rejects anything outside ``{APPEND, OVERWRITE, DELETE}``, in 0.11.1 and in
current main alike. So :class:`_ReplaceFiles` lets PyIceberg compute the summary
totals as an overwrite and relabels the finished summary. ``_operation`` is read
in exactly one place (summary construction) and the snapshot's operation is
taken from the summary, so the relabel is the whole change.

Set ``CompactionConfig.snapshot_operation = "overwrite"`` to avoid the subclass
at the cost of the less precise label -- except on a build whose commit
validation misses a concurrent delete (``rewrite_sees_concurrent_deletes``
false), where every commit takes it, because its check is what stops a rewrite
bringing deleted rows back (#318); and on one that shares a manifest evaluator
between threads (``manifest_evaluator_reentrant`` false), where only it keeps a
rewrite from being refused for files it can see (#313).
"""

from __future__ import annotations

import copy
import logging
from collections.abc import Callable
from dataclasses import dataclass

from pyiceberg.manifest import DataFile, ManifestFile
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation, Summary
from pyiceberg.table.update.snapshot import _OverwriteFiles
from pyiceberg.typedef import EMPTY_DICT

from .health import COMPACT_STAMP, OPERATION_STAMP

logger = logging.getLogger(__name__)


class _ReplaceFiles(_OverwriteFiles):
    """An overwrite producer that labels its snapshot ``replace``."""

    def __init__(self, *args, **kwargs) -> None:
        """Refuse a build whose internals would corrupt this commit.

        **The guard lives here, at the producer, rather than at each verb.** It
        used to be called in exactly one place -- ``TableCompactor.execute`` --
        while five of the six mutating operations reached
        ``_OverwriteFiles._existing_manifests`` without ever consulting it. Two
        of those five, ``rewrite-manifests`` and ``remove-dangling-deletes``,
        commit through subclasses of *this class*: on a build that prunes
        manifests by predicate without deriving the predicate correctly, the
        manifest holding a replaced file is kept verbatim and its rows are
        counted twice. Compaction refused and they proceeded (ZMBNI-37).

        Guarding the constructor covers every operation that commits through a
        producer *subclass*, and ``test_every_replace_producer_consults_the_guard``
        walks the subclass tree recursively so a grandchild circumventing
        ``super().__init__`` fails rather than slipping through.

        **It is not sufficient on its own**, which the first version of this fix
        got wrong: :meth:`ReplaceCommitter.commit` chooses its producer at
        runtime and two of the three choices are the stock ``_OverwriteFiles``.
        That method carries its own call; see it for which paths.

        This line cannot refuse a *preview*: every caller builds its producer
        after its own ``if dry_run: return``, so nothing that merely reports
        reaches here. ``TableCompactor.execute`` keeps a separate, earlier call
        which *does* precede its dry-run check -- so ``execute(dry_run=True)``
        refuses on an unusable build, deliberately: there is no point previewing
        a rewrite that cannot be committed, and refusing before the work beats
        refusing after it.
        """
        assert_supported_pyiceberg()
        super().__init__(*args, **kwargs)

    def _summary(self, snapshot_properties: dict[str, str] = EMPTY_DICT) -> Summary:
        # Built as OVERWRITE because `update_snapshot_summaries` rejects REPLACE,
        # then relabelled. The label restored afterwards is **whatever was asked
        # for**, not a hardcoded REPLACE: the committer sets `_operation` to
        # OVERWRITE for `snapshot_operation="overwrite"`, the escape hatch for
        # anyone unwilling to depend on a private producer subclass, and forcing
        # REPLACE here silently ignored it.
        #
        # `MultiSpecReplaceFiles._summary` used to correct this from the
        # subclass. That override is gone -- its per-spec half now lives in the
        # library -- so the fix belongs where the hardcoding was.
        wanted = self._operation
        self._operation = Operation.OVERWRITE
        try:
            summary = super()._summary(snapshot_properties)
        finally:
            self._operation = wanted
        # Summary is a frozen pydantic model, so rebuild rather than mutate.
        return Summary(operation=wanted, **summary.additional_properties)

    def _build_manifest_evaluator(self, spec_id: int) -> Callable[[ManifestFile], bool]:
        """Judge each manifest on its own copy of the evaluator, where the library shares one.

        **A fallback, gated on a behavioural probe** (#313). The library builds
        one evaluator per spec and ``_OverwriteFiles._deleted_entries`` calls it
        from the ``ExecutorFactory`` pool; on 0.12.0 its ``eval`` keeps the
        manifest's partition summaries on that one instance, so a thread switch
        judges a manifest by another's bounds. When it skips the manifest that
        holds a replaced file, the commit is refused with "Missing required
        files to delete" -- a refusal, never a wrong commit, but the whole
        rewrite is thrown away. apache/iceberg-python#4031 reports about 1 in
        700 overwrites on tables with many manifests.

        Where ``capabilities.manifest_evaluator_reentrant`` holds (the fork from
        ``maintenance/2026-12-07``, which carries #4064's fix), this is
        ``super()``. Otherwise each call evaluates on a shallow copy of the
        library's visitor, which is #4064's fix applied from outside: the bound
        predicate stays shared and read-only, and the summaries ``eval`` stores
        land on the copy. Built through ``super()``, so any change to how the
        library binds the predicate is inherited rather than re-implemented.
        """
        evaluate = super()._build_manifest_evaluator(spec_id)
        from .capabilities import detect

        if detect().manifest_evaluator_reentrant:
            return evaluate
        shared = evaluate.__self__  # type: ignore[attr-defined]

        def evaluate_alone(manifest: ManifestFile) -> bool:
            return copy.copy(shared).eval(manifest)

        return evaluate_alone

    def _validate_concurrency(self) -> None:
        """Ignore a concurrent append the rewrite never touched, where the library will not.

        **A fallback, gated on a behavioural probe** -- the pattern
        :class:`~zamboni.evolution.MultiSpecReplaceFiles` set. The behaviour
        lives in the maintenance fork (ZMBNI-79, ``40d7af89``): there
        ``_SnapshotProducer._validate_concurrency`` runs
        ``_validate_added_data_files`` only when the operation has a
        conflict-detection filter. Stock 0.12.0 runs it with ``None``, which
        that validator reads as "match everything", so an append to *any*
        partition that lands while a rewrite is in flight refuses it with
        "Added data files were found matching the filter" -- exit 3, for a
        conflict that does not exist (#239). Compaction deletes named files and
        adds equivalent ones; it asserts nothing about rows it did not read.
        Java's ``RewriteFiles`` draws the same line.

        Where ``capabilities.rewrite_ignores_unrelated_append`` says the
        library already behaves -- the fork, or a release that takes the fix --
        this is ``super()``, so it cannot mask a library that has been fixed or
        drift from one that changes. Likewise whenever ``_predicate`` is set,
        where the fork's method and stock's are the same.

        Otherwise it is the fork's method with ``_predicate`` empty, which every
        commit here has: file deletes only, never ``delete_by_predicate``. Its
        first two blocks are then skipped -- the first by the fix, the second
        because it needs a predicate -- leaving the window checks and the two
        validators that guard the files being removed: each must still exist,
        and none may have gained a delete. Those are what refuse a writer that
        touched our files (``test_a_concurrent_commit_touching_our_files_is_still_refused``).

        **A second fallback, gated on its own probe, runs after either** (#318):
        where ``capabilities.rewrite_sees_concurrent_deletes`` is false,
        :meth:`_refuse_deletes_added_meanwhile` does what the library's
        ``_validate_no_new_deletes_for_data_files`` should. It only refuses, so
        running it after the library's check can add a refusal and never remove
        one.
        """
        from pyiceberg.expressions import AlwaysFalse

        from .capabilities import detect

        caps = detect()
        if caps.rewrite_ignores_unrelated_append or self._predicate != AlwaysFalse():
            super()._validate_concurrency()
        else:
            self._validate_as_the_fork_does()
        if not caps.rewrite_sees_concurrent_deletes:
            self._refuse_deletes_added_meanwhile()

    def _validate_as_the_fork_does(self) -> None:
        """The fork's ``_validate_concurrency`` with ``_predicate`` empty (#239)."""
        from pyiceberg.table.update.validate import (
            _validate_data_files_exist,
            _validate_no_new_deletes_for_data_files,
        )

        window = self._commit_window
        if window is None or window.is_empty() or window.head is None:
            return
        if self._deleted_data_files:
            table = self._transaction._table
            _validate_data_files_exist(table, window.head, self._deleted_data_files, window.base)
            _validate_no_new_deletes_for_data_files(
                table, window.head, None, self._deleted_data_files, window.base
            )

    def _refuse_deletes_added_meanwhile(self) -> None:
        """Refuse when a delete committed during the rewrite applies to a file it removes.

        **A fallback, gated on a behavioural probe** -- the pattern of the
        method above. The rewritten files are committed at a sequence number
        above any delete that landed meanwhile, so such a delete stops applying
        to the rows they carry, and the rows it removed come back. The library
        is meant to refuse that, and on stock 0.12.0 and fork tags before
        ``maintenance/2026-11-30`` misses two cases (#318):

        * ``_validate_no_new_deletes_for_data_files`` compares each new delete
          with the sequence number of the branch *head*, not of the snapshot
          the rewrite began from. A delete followed by any other commit is
          older than the head, so it was not applied, and the rewrite
          committed over it -- a position delete as much as an equality one.
        * ``DeleteFileIndex`` files an equality delete as a position delete
          under its own spec and partition, so a *global* one (written under
          an unpartitioned spec) is never matched against a data file of
          another spec.

        Where ``capabilities.rewrite_sees_concurrent_deletes`` says the library
        refuses both, this is not called, so it cannot drift from a fixed
        library. Otherwise it walks the commits since the rewrite began --
        every manifest each one added, whatever the manifest is labelled, since
        stock files an added delete in a ``data`` manifest -- and asks
        :class:`zamboni.deletes.DeleteIndex`, the index that already applies the
        spec's rules for equality deletes (#306), which of them apply to a
        removed data file as of that starting snapshot. Raises PyIceberg's
        ``ValidationException``, so the run exits 3 exactly as the library's own
        refusal does (``maintenance._run``).

        Delete files this producer removes are not checked: a delete never
        applies to a delete file.
        """
        from pyiceberg.exceptions import ValidationException
        from pyiceberg.manifest import (
            DataFileContent,
            ManifestEntry,
            ManifestEntryStatus,
        )
        from pyiceberg.table.snapshots import ancestors_between_ids

        from .deletes import DeleteIndex

        window = self._commit_window
        if window is None or window.is_empty() or window.head is None:
            return
        removed = [f for f in self._deleted_data_files if f.content == DataFileContent.DATA]
        if not removed:
            return

        metadata = self._transaction._table.metadata
        index = DeleteIndex(
            unpartitioned_specs={
                spec_id for spec_id, spec in metadata.specs().items() if spec.is_unpartitioned()
            }
        )
        base_id = window.base.snapshot_id if window.base is not None else None
        for snapshot in ancestors_between_ids(base_id, window.head.snapshot_id, metadata):
            for manifest in snapshot.manifests(self._io):
                if manifest.added_snapshot_id != snapshot.snapshot_id:
                    continue
                for entry in manifest.fetch_manifest_entry(self._io, discard_deleted=True):
                    if (
                        entry.status == ManifestEntryStatus.ADDED
                        and entry.snapshot_id == snapshot.snapshot_id
                        and entry.data_file.content != DataFileContent.DATA
                    ):
                        index.add(entry)

        starting = (window.base.sequence_number or 0) if window.base is not None else 0
        for data_file in removed:
            as_planned = ManifestEntry.from_args(
                status=ManifestEntryStatus.EXISTING,
                sequence_number=starting,
                data_file=data_file,
            )
            if applied := index.for_data_file(as_planned):
                raise ValidationException(
                    f"Cannot commit, found new delete for replace data file {data_file.file_path}: "
                    f"{sorted(d.file_path for d in applied)} landed while the rewrite ran, and "
                    "would stop applying to the rows it rewrites (#318)"
                )


class ConcurrentModification(RuntimeError):
    """The table moved on between planning and committing."""


class UnsupportedPyIceberg(RuntimeError):
    """The installed PyIceberg build cannot be driven safely."""


@dataclass(frozen=True)
class CommitOutcome:
    snapshot_id: int | None
    added_files: int
    removed_files: int
    added_bytes: int
    removed_bytes: int


class ReplaceCommitter:
    def __init__(
        self,
        *,
        branch: str = "main",
        snapshot_operation: str = "replace",
        snapshot_properties: dict[str, str] | None = None,
        producer_cls: type[_OverwriteFiles] | None = None,
    ) -> None:
        if snapshot_operation not in ("replace", "overwrite"):
            raise ValueError(
                f"snapshot_operation must be 'replace' or 'overwrite', got {snapshot_operation!r}"
            )
        self._branch = branch
        self._snapshot_operation = snapshot_operation
        self._snapshot_properties = snapshot_properties or {}
        #: Overridden by partition evolution, whose added files span more than
        #: one partition spec and so cannot share a single added manifest.
        self._producer_cls = producer_cls

    def commit(
        self,
        tbl: Table,
        *,
        removed: list[DataFile],
        added: list[DataFile],
    ) -> CommitOutcome:
        """Swap ``removed`` for ``added`` in a single replace snapshot.

        Guarded here as well as in :meth:`_ReplaceFiles.__init__`, because the
        producer class is chosen at **runtime** and two of the three choices are
        not ``_ReplaceFiles``: ``snapshot_operation="overwrite"``, a documented
        option, selects the stock ``_OverwriteFiles`` (where the build sees
        concurrent deletes, #318), and so does a build whose
        ``replace_summary_supported`` is true -- a *future* PyIceberg, which is
        exactly the kind most likely to carry the pruning defect the guard exists
        for. ``ReplaceCommitter`` is exported from :mod:`zamboni`, so a library
        caller reaches this without passing through
        :meth:`~zamboni.compactor.TableCompactor.execute` either.

        Guarding the producer alone made coverage a property of a class that is
        itself a runtime choice; the property has to be "every commit path".

        The guard runs **after** the empty-commit early return, deliberately: a
        call with nothing to add or remove produces no snapshot, so there is
        nothing for an unusable build to corrupt, and refusing it would fail a
        fleet run that simply had no work for a table.

        **This no longer checks the table's snapshot id**, and did until
        ZMBNI-79. That check refused whenever the table had moved *at all*,
        which is coarser than the loss it was guarding against: compaction
        replaces named files, so a commit touching none of them cannot cause a
        lost update. ``_validate_data_files_exist`` checks the right thing --
        that every file this producer deletes still exists -- and does it per
        file. That is all the maintenance fork validates for a rewrite; stock
        0.12.0 also refuses any append that lands meanwhile, in any partition,
        which :meth:`_ReplaceFiles._validate_concurrency` stands in for there
        (#239, ``test_a_rewrite_commits_over_an_append_that_landed_while_it_ran``).
        Proven adversarially by
        ``test_a_concurrent_commit_touching_our_files_is_still_refused``: with
        the old guard gone, a writer that rewrites a file in the removal set is
        still refused, the rows are not duplicated and its update survives.

        Keeping both was rejected. The old check is not a second opinion, it is
        a broader one: on a live catalog it refused 39 of 42 compactions that
        were touching partitions the writer never went near, so it cost the
        whole rewrite every time and protected nothing extra.
        """
        if not added and not removed:
            return CommitOutcome(tbl.metadata.current_snapshot_id, 0, 0, 0, 0)

        assert_supported_pyiceberg()

        properties = {
            OPERATION_STAMP: COMPACT_STAMP,
            "zamboni.removed-data-files": str(len(removed)),
            "zamboni.added-data-files": str(len(added)),
            **self._snapshot_properties,
        }

        from .capabilities import detect

        want_replace = self._snapshot_operation == "replace"
        caps = detect()
        # The stock producer only where it needs neither fallback: a PyIceberg
        # that accepts REPLACE in update_snapshot_summaries *and* lets a rewrite
        # past an unrelated append (#239). `snapshot_operation="overwrite"`
        # takes the stock producer regardless -- it is the escape hatch from
        # private subclasses, and so from both fallbacks.
        #
        # Except where the library misses a concurrent delete (#318): then
        # every commit takes `_ReplaceFiles`, "overwrite" included, because its
        # check is the only thing standing between the rewrite and deleted rows
        # coming back. `_summary` restores whichever label was asked for.
        #
        # And where the library shares one manifest evaluator between threads
        # (#313): the stock producer would then refuse a rewrite, now and then,
        # for files it can see, and only `_ReplaceFiles` judges each manifest
        # on its own copy.
        needs_subclass = (
            not caps.rewrite_sees_concurrent_deletes or not caps.manifest_evaluator_reentrant
        ) or (
            want_replace
            and not (caps.replace_summary_supported and caps.rewrite_ignores_unrelated_append)
        )
        producer_cls = self._producer_cls or (_ReplaceFiles if needs_subclass else _OverwriteFiles)
        operation = Operation.REPLACE if want_replace else Operation.OVERWRITE

        with tbl.transaction() as txn:
            producer = producer_cls(
                operation=operation,
                transaction=txn,
                io=tbl.io,
                branch=self._branch,
                snapshot_properties=properties,
            )
            with producer as update:
                for data_file in removed:
                    update.delete_data_file(data_file)
                for data_file in added:
                    update.append_data_file(data_file)

        tbl.refresh()
        new_snapshot = tbl.current_snapshot()
        return CommitOutcome(
            snapshot_id=new_snapshot.snapshot_id if new_snapshot else None,
            added_files=len(added),
            removed_files=len(removed),
            added_bytes=sum(f.file_size_in_bytes for f in added),
            removed_bytes=sum(f.file_size_in_bytes for f in removed),
        )


def cleanup_orphans(tbl: Table, data_files: list[DataFile]) -> int:
    """Delete files written for a rewrite that was never committed.

    Best effort: a failure to delete leaves an orphan, which is a storage cost
    rather than a correctness problem.
    """
    deleted = 0
    for data_file in data_files:
        try:
            tbl.io.delete(data_file.file_path)
            deleted += 1
        except Exception as exc:  # pragma: no cover - best effort
            logger.warning(
                "could not delete orphaned rewrite output %s: %s", data_file.file_path, exc
            )
    return deleted


def assert_supported_pyiceberg() -> None:
    """Refuse to run on a PyIceberg build whose internals would corrupt a table.

    The checks themselves live in :mod:`zamboni.capabilities`, which probes the
    installed build structurally rather than comparing version numbers.

    **Who calls this, and who deliberately does not.** It is invoked from
    :meth:`_ReplaceFiles.__init__`, so every operation that commits through the
    private snapshot producers is covered by construction, plus once at the top
    of :meth:`~zamboni.compactor.TableCompactor.execute` to refuse before an
    expensive rewrite rather than after it.

    The three mutating operations that do **not** consult it, each for a stated
    reason rather than by omission (ZMBNI-37):

    * ``expire`` commits through PyIceberg's own ``ExpireSnapshots``, which
      removes snapshot entries from metadata. It never rewrites a manifest, so
      the pruning defect this guard exists for cannot reach it.
    * ``apply-properties`` commits a plain ``Table.transaction()`` that sets
      table properties. No manifests, no data files.
    * ``remove-orphans`` produces no snapshot at all -- it calls
      ``FileIO.delete`` on files the reachable set does not contain. Its own
      safety fence is the five invariants in design.md §6.6, which are about
      what may be deleted rather than about which PyIceberg is installed.

    If any of those three gains a manifest rewrite, it needs the guard, and
    ``test_every_replace_producer_consults_the_guard`` will not notice -- it
    watches producers, not verbs.
    """
    from .capabilities import detect

    caps = detect()
    if (reason := caps.unsupported_reason()) is not None:
        raise UnsupportedPyIceberg(f"pyiceberg {caps.version}: {reason}")
