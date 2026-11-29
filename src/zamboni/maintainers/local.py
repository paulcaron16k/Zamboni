# SPDX-License-Identifier: Apache-2.0
"""The PyIceberg + DuckDB maintainer: what Zamboni was before it had a seam.

Extracted with no behaviour change. The 331 tests that already covered these
operations through the CLI are the regression net for that claim, which is why
this file translates and delegates rather than reimplementing anything.

Its distinguishing property is not a capability but a *guarantee*: everything
here previews, and the two reclaim operations abort rather than delete when
their own view of the world looks wrong. No procedure-based engine can offer
that, because the checks live in the caller.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..capabilities import detect
from ..health import COMPACT_INCOMPLETE, EVOLUTION_RELEASE
from . import (
    EngineConfigProblem,
    EqualityDeleteClearing,
    LayoutFeature,
    Maintainer,
    MaintainerCapabilities,
    MaintenanceRequest,
    Operation,
    OperationSupport,
    Reportable,
    Support,
    register,
)

if TYPE_CHECKING:
    from ..session import CatalogSession


PREVIEWS_EVERYTHING = ("previews without committing; without --yes nothing is written",)

RECLAIM_INVARIANTS = (
    *PREVIEWS_EVERYTHING,
    "aborts rather than deletes when a referenced file is missing from the listing",
    "aborts when another table shares this table's location",
    "never deletes the current metadata pointer",
    "lists storage before computing reachability, so a concurrent commit survives",
)


@register
class LocalMaintainer(Maintainer):
    name = "local"

    @classmethod
    def capabilities(cls) -> MaintainerCapabilities:
        """Derived from the installed PyIceberg, not hardcoded.

        Three of these claims are properties of the *library*, not of this
        package: whether a delete manifest can be written, whether equality
        deletes can be read, whether the writer bin-packs a stream. They were
        written out as constants here, which made ``zamboni engines`` a static
        assertion about a dynamic thing -- wrong on any install whose probes
        differ, in the one place whose purpose is refusing to overstate
        capability (ZMBNI-1107).

        This is also the reason there is no ``local-0.12`` maintainer. The probes
        are the version mechanism; a version-named engine would be the version
        comparison ``capabilities.py`` exists to avoid. See docs/roadmap.md RM-1.
        """
        probes = detect()
        return MaintainerCapabilities(
            engine=cls.name,
            # The only engine with partition evolution, and one of two that can
            # Z-order. Worth stating plainly: "no cluster" is not the same as
            # "less capable" on layout.
            # Every layout feature except, on a build that cannot honour an
            # added file's own partition spec, evolution itself. Withdrawn
            # rather than left to fail at commit time: a run that evolves on
            # such a build writes the new file into a manifest declared under
            # the old spec and the Avro writer raises from four frames down,
            # naming nothing. Probe-driven, so a build that gains the behaviour
            # -- ours does, see docs/pyiceberg-private-api.md -- gets the
            # feature back without a version comparison anywhere.
            # No longer gated on `added_files_honour_spec`: where the library
            # does not write added files under their own spec,
            # `MultiSpecReplaceFiles` does it instead, so the feature is
            # available on every supported build rather than only on the fork.
            layout=frozenset(LayoutFeature),
            # The probe, and the same one `_compact_support` and the compaction
            # blocker in profile.py read, so the three cannot disagree.
            compacts_equality_deletes=probes.equality_deletes_readable,
            # Not measured: no PyIceberg line reads equality deletes yet
            # (ZMBNI-705), so no local compaction of such a table has ever run
            # to show whether it removes their files. False is the direction
            # that costs a missed pressure offer rather than one repeated at
            # every check; measure it when the probe first answers true.
            clears_equality_deletes=EqualityDeleteClearing.NONE,
            operations={
                Operation.COMPACT: cls._compact_support(probes),
                Operation.EXPIRE: OperationSupport(
                    Operation.EXPIRE,
                    Support.FULL,
                    can_preview=True,
                    invariants=(
                        *PREVIEWS_EVERYTHING,
                        "implements the spec's five-step retention, including max-ref-age-ms",
                        "deletes the set difference, so it never lists storage",
                    ),
                ),
                Operation.REMOVE_ORPHANS: OperationSupport(
                    Operation.REMOVE_ORPHANS,
                    Support.PARTIAL,
                    can_preview=True,
                    # Not probe-derived: this is a property of the *warehouse*
                    # and of how it is configured, not of the library.
                    #
                    # It used to say a remote-signing warehouse refused the
                    # listing outright, which is no longer the whole truth:
                    # Zamboni lists on its own object-store credentials when it
                    # has them (ZMBNI-30, `CredentialUse`), and a signing
                    # catalog cannot stop that because it is not the storage
                    # owner. What remains is that it needs *a* listing, so a
                    # signing warehouse with no credentials configured refuses.
                    # An inventory-report file list was considered as the way to
                    # need no listing at all and declined -- not on safety, which
                    # design.md 6.6a works through, but on economics: the listing
                    # is ~2% of the operation and the reachable set is the rest
                    # (ZMBNI-94).
                    limitations=(
                        (
                            "needs a bucket listing, so a remote-signing warehouse refuses "
                            "unless Zamboni has the object store's own credentials "
                            "(ZAMBONI_S3_ACCESS_KEY_ID, ZAMBONI_GCS_TOKEN or "
                            "ZAMBONI_AZURE_ACCOUNT_NAME for the store the table is in; see "
                            "ZAMBONI_CREDENTIAL_USE). An inventory-report file list was "
                            "considered and declined -- see design.md 6.6a (ZMBNI-94)"
                        ),
                    ),
                    invariants=RECLAIM_INVARIANTS,
                ),
                Operation.REMOVE_DANGLING_DELETES: dangling_delete_support(probes),
                Operation.REWRITE_MANIFESTS: cls._producer_gated(
                    Operation.REWRITE_MANIFESTS,
                    probes,
                    OperationSupport(
                        Operation.REWRITE_MANIFESTS,
                        Support.FULL,
                        can_preview=True,
                        invariants=(
                            *PREVIEWS_EVERYTHING,
                            "preserves sequence numbers and snapshot ids exactly",
                        ),
                    ),
                ),
                Operation.APPLY_PROPERTIES: OperationSupport(
                    Operation.APPLY_PROPERTIES,
                    Support.FULL,
                    can_preview=True,
                    invariants=(
                        *PREVIEWS_EVERYTHING,
                        "leaves an undeclared property alone rather than resetting it",
                    ),
                ),
            },
        )

    @staticmethod
    def _producer_gated(operation: Operation, probes, usable: OperationSupport) -> OperationSupport:
        """Declare what an unusable PyIceberg does to an operation that commits.

        `rewrite-manifests` and `remove-dangling-deletes` commit through
        `_ReplaceFiles` subclasses, so `assert_supported_pyiceberg()` refuses them
        on a build whose manifest pruning would double-count rows. Before
        ZMBNI-37 they did not consult the guard at all; adding it without
        declaring it would have been worse than either -- `zamboni engines` would
        advertise FULL support, the preview would print "re-run with --yes", and
        `--yes` would then raise.

        That is the second-source-of-truth failure this package keeps
        re-learning: the capability is now enforced in `committer.py` and must be
        *declared* here, or the declaration and the behaviour disagree. See
        `MaintainerCapabilities` -- ask the declarations, do not write a second
        copy of the fact.
        """
        if reason := probes.unsupported_reason():
            return OperationSupport(
                operation,
                Support.UNSUPPORTED,
                can_preview=False,
                limitations=(f"this PyIceberg build cannot be used: {reason}",),
            )
        return usable

    @staticmethod
    def _compact_support(probes) -> OperationSupport:
        """Compaction is the operation the probes actually gate.

        An unusable build is UNSUPPORTED rather than PARTIAL: ``unsupported_reason``
        is the check that stops a rewrite which would double-count rows, and
        declaring that as a caveat on a working operation would understate it.
        """
        invariants = [
            *PREVIEWS_EVERYTHING,
            "commits the whole run in one snapshot unless --partial-progress",
            "aborts on a row-count mismatch before committing",
            "refuses a PyIceberg build that would corrupt the table",
        ]
        if probes.streaming_write_supported:
            # "can", not "does": since ZMBNI-16 the streaming writer is opt-in
            # (`streaming_writes`), so the probe says it is available, not that
            # it is in use. Declaring it as an invariant would have `engines`
            # promise behaviour a default run does not have.
            invariants.append(
                "can delegate bin-packing to PyIceberg's streaming writer (streaming_writes)"
            )

        if reason := probes.unsupported_reason():
            return OperationSupport(
                Operation.COMPACT,
                Support.UNSUPPORTED,
                can_preview=False,
                limitations=(f"this PyIceberg build cannot be used: {reason}",),
            )
        if not probes.equality_deletes_readable:
            return OperationSupport(
                Operation.COMPACT,
                Support.PARTIAL,
                can_preview=True,
                limitations=(
                    (
                        f"PyIceberg {probes.version} cannot read equality deletes, so a "
                        "table carrying them is refused rather than compacted without "
                        "them -- doing otherwise would resurrect deleted rows"
                    ),
                ),
                invariants=tuple(invariants),
            )
        return OperationSupport(
            Operation.COMPACT,
            Support.FULL,
            can_preview=True,
            invariants=tuple(invariants),
        )

    def execute(
        self,
        operation: Operation,
        table: str,
        *,
        request: MaintenanceRequest,
        dry_run: bool,
    ) -> Reportable:
        self.check_supported(operation)
        runner = {
            Operation.COMPACT: self._compact,
            Operation.EXPIRE: self._expire,
            Operation.REMOVE_ORPHANS: self._remove_orphans,
            Operation.REMOVE_DANGLING_DELETES: self._remove_dangling_deletes,
            Operation.REWRITE_MANIFESTS: self._rewrite_manifests,
            Operation.APPLY_PROPERTIES: self._apply_properties,
        }[operation]
        return runner(table, request, dry_run)

    # -- one method per operation, holding what the CLI handler used to ------

    def _compact(self, table: str, request: MaintenanceRequest, dry_run: bool) -> Reportable:
        from ..compactor import TableCompactor

        if request.compaction is None:
            # An assert here vanished under -O and, worse, surfaced as a
            # traceback rather than a message a cron log could act on.
            raise EngineConfigProblem(
                "compact needs a compaction config, and the request carried none. "
                "This is a caller bug: build the request with _request_for()."
            )
        if request.table_config is None:
            compactor = TableCompactor(self._session, table, request.compaction)
        else:
            # The file owns layout; the operational config still owns how the
            # run executes. Same split as the CLI had before the extraction.
            compactor = TableCompactor.from_table_config(
                self._session, table, request.table_config, base=request.compaction
            )
        return compactor.execute(
            dry_run=dry_run, should_stop=request.should_stop, progress=request.progress
        )

    def _expire(self, table: str, request: MaintenanceRequest, dry_run: bool) -> Reportable:
        from ..expire import RetentionPolicy, SnapshotExpirer

        settings = request.retention.expire_snapshots
        # Reclaiming: expiry commits through the catalog but *deletes* through
        # storage, which is the half a signing catalog refuses -- "commits but
        # frees nothing" is exactly this operation on a signing warehouse.
        tbl = self._session.table(table, reclaiming=True)
        policy = RetentionPolicy.resolve(
            dict(tbl.properties),
            max_snapshot_age_days=(
                request.max_snapshot_age_days
                if request.max_snapshot_age_days is not None
                else settings.max_snapshot_age_days
            ),
            min_snapshots_to_keep=(
                request.min_snapshots_to_keep
                if request.min_snapshots_to_keep is not None
                else settings.min_snapshots_to_keep
            ),
            max_ref_age_days=settings.max_ref_age_days,
        )
        return SnapshotExpirer(policy, dry_run=dry_run).run(tbl)

    def _remove_orphans(self, table: str, request: MaintenanceRequest, dry_run: bool) -> Reportable:
        from ..orphans import OrphanCleaner

        settings = request.retention.remove_orphan_files
        older_than = (
            request.older_than_days
            if request.older_than_days is not None
            else settings.older_than_days
        )
        cleaner = OrphanCleaner(older_than_days=older_than, dry_run=dry_run)
        # Reclaiming: this one both LISTs and DELETEs, so it is the operation a
        # signing catalog refuses outright rather than merely leaving ineffective.
        return cleaner.run(self._session.table(table, reclaiming=True))

    def _remove_dangling_deletes(
        self, table: str, request: MaintenanceRequest, dry_run: bool
    ) -> Reportable:
        return remove_dangling_deletes(self._session, table, request, dry_run=dry_run)

    def _rewrite_manifests(
        self, table: str, request: MaintenanceRequest, dry_run: bool
    ) -> Reportable:
        from ..manifests import ManifestRewriter

        settings = request.retention.rewrite_manifests
        minimum = (
            request.min_input_manifests
            if request.min_input_manifests is not None
            else settings.min_input_manifests
        )
        return ManifestRewriter(
            min_input_manifests=minimum, dry_run=dry_run, stamp=_left_by_compaction(request)
        ).run(self._session.table(table))

    def _apply_properties(
        self, table: str, request: MaintenanceRequest, dry_run: bool
    ) -> Reportable:
        from ..properties import apply_metadata_properties

        return apply_metadata_properties(
            self._session.table(table), request.retention.metadata, dry_run=dry_run
        )


def dangling_delete_support(probes) -> OperationSupport:
    """Zamboni's own dangling-delete removal, as this PyIceberg build allows it.

    Declared once for every engine that runs it: the local one, and Spark,
    which runs it after its own compaction (#305).

    PARTIAL on every usable build: a delete file goes only with its whole
    manifest, because nothing here splits a partially dangling one (#9).
    ``find_dangling`` reports such files as ``stuck``, and
    ``_RemoveDeleteFiles._existing_manifests`` refuses a partial rewrite.
    The probe chooses only which reason the limitation gives:

    - Where ``delete_manifests_writable`` is false (stock 0.12.0),
      ``ManifestWriterV2.content()`` returns DATA unconditionally, so no
      delete manifest can be written at all.
    - Where it is true (the maintenance fork, #240), one can be written, but
      Zamboni does not split one yet. PyIceberg's own path for a partly
      emptied manifest, ``_OverwriteFiles._existing_manifests``, rewrote it
      as a data manifest on fork tags before ``maintenance/2026-11-29``; from
      then it keeps the content (#315, ``rewrites_keep_manifest_content``),
      which #9 can build on.

    Before #310 this declared FULL on a writable build, claiming a rewrite
    nothing performed. FULL waits for #9's code that splits a manifest,
    which will need the probe to be true.
    ``test_the_declaration_matches_what_removal_does_to_a_partially_dangling_manifest``
    checks this declaration against what the removal does.
    """
    if reason := probes.unsupported_reason():
        # Commits through `_RemoveDeleteFiles`, a `_ReplaceFiles` subclass,
        # so the same gate as compaction applies. See `_producer_gated`.
        return OperationSupport(
            Operation.REMOVE_DANGLING_DELETES,
            Support.UNSUPPORTED,
            can_preview=False,
            limitations=(f"this PyIceberg build cannot be used: {reason}",),
        )
    if probes.delete_manifests_writable:
        why = (
            f"PyIceberg {probes.version} can write a delete manifest, but Zamboni "
            "does not split one yet (#9)"
        )
    else:
        why = (
            "ManifestWriterV2.content() returns DATA unconditionally in PyIceberg "
            f"{probes.version}, so it cannot write a delete manifest (#9)"
        )
    return OperationSupport(
        Operation.REMOVE_DANGLING_DELETES,
        Support.PARTIAL,
        can_preview=True,
        limitations=(
            (
                "drops whole delete manifests only; a partially dangling manifest is "
                f"left alone: {why}"
            ),
        ),
        invariants=PREVIEWS_EVERYTHING,
    )


def remove_dangling_deletes(
    session: CatalogSession, table: str, request: MaintenanceRequest, *, dry_run: bool
) -> Reportable:
    """Zamboni's dangling-delete removal, through PyIceberg, for any engine.

    The local engine's only implementation of the operation, and Spark's since
    #305: Spark's own removal skips a table whose only spec is unpartitioned.
    """
    from ..deletes import DanglingDeleteCleaner

    return DanglingDeleteCleaner(dry_run=dry_run, stamp=_left_by_compaction(request)).run(
        session.table(table)
    )


def _left_by_compaction(request: MaintenanceRequest) -> dict[str, str]:
    """The marker this run's later commits carry when compaction did not finish.

    Every stamp the run writes says so, not only compaction's own: the next run
    reads the *newest* stamp, which is normally one of these (ZMBNI-196).
    """
    unfinished = request.compaction_unfinished
    stamp = {COMPACT_INCOMPLETE: unfinished} if unfinished else {}
    if request.evolution_release_at is not None:
        stamp[EVOLUTION_RELEASE] = request.evolution_release_at
    return stamp
