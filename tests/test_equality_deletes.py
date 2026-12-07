"""Local compaction of a table carrying equality deletes (#11).

The library half -- planning and applying equality deletes on read -- is the
maintenance fork's (``maintenance/2026-11-30.2``) and is tested there. What is
Zamboni's: that compaction refuses such a table until the installed build reads
them, and once it does, rewrites it with the deleted rows gone and the delete
files cleared by the maintenance line, as the local engine's declaration says.
"""

from __future__ import annotations

import math

import pyarrow as pa
import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, IntegerType, NestedField, StringType

from zamboni import maintain
from zamboni.capabilities import detect
from zamboni.health import table_health
from zamboni.maintainers import Operation
from zamboni.tableconfig import TableConfig
from zamboni.testing import write_equality_deletes

SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=False),
    NestedField(2, "category", StringType(), required=False),
    NestedField(3, "score", DoubleType(), required=False),
)
ARROW = pa.schema(
    [
        pa.field("id", pa.int32()),
        pa.field("category", pa.string()),
        pa.field("score", pa.float64()),
    ]
)
SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category")
)
#: Both odd, so both in category "b", as in test_dev_stack.py's Spark tests.
DELETED = {3, 7}

needs_readable = pytest.mark.skipif(
    not detect().equality_deletes_readable,
    reason="this PyIceberg build cannot read equality deletes; the refusal is tested instead",
)


def _table(session, shape: str):
    """Six files of ids 0..11, in one of three partitionings, and the partition
    a delete of DELETED names. "evolved" drops its partition field before the
    last three appends, so the delete is written under an unpartitioned spec
    and is global."""
    tbl = session.catalog.create_table(
        "db.eq",
        schema=SCHEMA,
        partition_spec=PartitionSpec() if shape == "unpartitioned" else SPEC,
        properties={"format-version": "2"},
    )
    for i in range(6):
        if shape == "evolved" and i == 3:
            with tbl.update_spec() as update:
                update.remove_field("category")
            tbl.refresh()
        tbl.append(
            pa.table(
                {
                    "id": [i * 2, i * 2 + 1],
                    "category": ["a", "b"],
                    "score": [float(i * 2), float(i * 2 + 1)],
                },
                schema=ARROW,
            )
        )
    return tbl, ({"category": "b"} if shape == "partitioned" else None)


def _config(session) -> TableConfig:
    # delete_file_threshold 1 so files are chosen for their deletes, not only
    # their size, as in the Spark tests.
    return TableConfig.from_dict(
        {
            "version": 2,
            "warehouse": "local",
            "namespaces": {"db": {"tables": {"eq": {"delete_file_threshold": 1}}}},
        }
    )


def _physical_rows(tbl) -> int:
    """What the live data files hold, before any delete is applied."""
    return sum(f["record_count"] for f in tbl.inspect.files().to_pylist() if f["content"] == 0)


@pytest.mark.skipif(
    detect().equality_deletes_readable,
    reason="this PyIceberg build reads equality deletes, so nothing is refused",
)
def test_compaction_is_refused_where_equality_deletes_cannot_be_read(session):
    tbl, partition = _table(session, "partitioned")
    write_equality_deletes(tbl, {"id": sorted(DELETED)}, partition=partition)

    report = maintain(
        session, table_config=_config(session), operations=[Operation.COMPACT], commit=True
    )

    assert report.exit_code == 3, "refused rather than resurrect the deleted rows"
    assert "equality delete" in report.outcomes[0].describe()


@needs_readable
@pytest.mark.parametrize("shape", ["unpartitioned", "partitioned", "evolved"])
def test_the_local_maintenance_line_applies_and_clears_equality_deletes(session, shape):
    """Compaction applies the deletes as it rewrites; `remove-dangling-deletes`,
    which runs after it, then finds every delete file applying to nothing and
    removes it. The declaration says so, and this holds it to that per shape,
    as test_spark_maintenance_clears_equality_deletes does for Spark."""
    from zamboni.maintainers import offers_equality_deletes_to_pressure
    from zamboni.maintainers.local import LocalMaintainer

    tbl, partition = _table(session, shape)
    write_equality_deletes(tbl, {"id": sorted(DELETED)}, partition=partition)
    survivors = sorted(set(range(12)) - DELETED)
    assert sorted(session.table("db.eq").scan().to_arrow()["id"].to_pylist()) == survivors

    report = maintain(
        session,
        table_config=_config(session),
        operations=[Operation.COMPACT, Operation.REMOVE_DANGLING_DELETES],
        commit=True,
    )

    assert [(o.operation, o.exit_code) for o in report.outcomes] == [
        (Operation.COMPACT, 0),
        (Operation.REMOVE_DANGLING_DELETES, 0),
    ], [o.describe() for o in report.outcomes]
    after = session.table("db.eq")
    assert _physical_rows(after) == len(survivors), "the rewritten files hold deleted rows"
    assert sorted(after.scan().to_arrow()["id"].to_pylist()) == survivors

    health = table_health(after)
    cleared = LocalMaintainer.capabilities().clears_equality_deletes.applies_to(
        partition_specs=health.partition_specs, partitioned=health.partitioned
    )
    assert cleared, f"{shape}: the local engine no longer declares that it clears this table"
    assert (health.delete_files, health.equality_deletes) == (0, 0), (
        f"{shape}: equality delete files outlived the maintenance line"
    )
    assert offers_equality_deletes_to_pressure(
        "local", partition_specs=health.partition_specs, partitioned=health.partitioned
    )


@needs_readable
def test_null_and_nan_keys_are_deleted_by_a_compaction(session):
    """The read rules that differ from a join's, carried through a rewrite."""
    tbl = session.catalog.create_table("db.eq", schema=SCHEMA, properties={"format-version": "2"})
    tbl.append(
        pa.table(
            {
                "id": [1, None, 3, 4],
                "category": ["a"] * 4,
                "score": [1.0, 2.0, math.nan, 4.0],
            },
            schema=ARROW,
        )
    )
    tbl.append(pa.table({"id": [5], "category": ["a"], "score": [5.0]}, schema=ARROW))
    write_equality_deletes(tbl, {"id": [None]})
    write_equality_deletes(tbl, {"score": [math.nan]})

    report = maintain(
        session, table_config=_config(session), operations=[Operation.COMPACT], commit=True
    )

    assert report.exit_code == 0, [o.describe() for o in report.outcomes]
    after = session.table("db.eq")
    assert _physical_rows(after) == 3
    assert sorted(after.scan().to_arrow()["id"].to_pylist()) == [1, 4, 5]


def test_the_probe_is_false_where_deletes_are_planned_but_not_applied(monkeypatch):
    """apache/iceberg-python#3285's shape: equality deletes indexed, skipped on
    read. The grep this probe replaced said "readable" on such a build; the
    probe must not."""
    from zamboni import capabilities

    if not detect().equality_deletes_readable:
        pytest.skip("this build refuses in planning, which the probe already answers False to")
    import pyiceberg.io.pyarrow as pyarrow_io

    monkeypatch.setattr(pyarrow_io, "_apply_equality_deletes", lambda batches, *args: iter(batches))

    assert capabilities._equality_deletes_readable() is False


@needs_readable
def test_the_block_policy_refuses_a_table_carrying_only_equality_deletes(session):
    """`dangling_delete_policy="block"` refuses when the source files carry
    deletes. It used to key on position deletes alone, which was every delete
    a compactable table could carry until the local engine read equality ones."""
    from zamboni import CompactionConfig, TableCompactor
    from zamboni.compactor import CompactionBlocked

    tbl, partition = _table(session, "partitioned")
    write_equality_deletes(tbl, {"id": sorted(DELETED)}, partition=partition)

    with pytest.raises(CompactionBlocked, match="dangling-delete-files"):
        TableCompactor(session, "db.eq", CompactionConfig(dangling_delete_policy="block")).execute()
