"""The dev stack, and the demo running on it.

Every test here **skips** when the stack is not reachable, so `pytest` stays
Docker-free by default. Bring it up with:

    cd dev-stack && docker compose up -d && uv run bootstrap.py

The point of these tests is not that Lakekeeper works -- that is Lakekeeper's
business. It is that the *stack is configured such that Zamboni can do its job*,
which is a narrower and more easily broken thing. Storage reclamation needs
`ListObjectsV2`, `HeadObject` and `DeleteObject`, and a Lakekeeper warehouse can
be configured to refuse all three; that configuration reads as perfectly healthy
until you try to free a byte. So the assertions below are mostly about
credentials and permissions rather than about round-tripping data.
"""

from __future__ import annotations

import contextlib
import itertools
import os
import uuid
from pathlib import Path

import pyarrow as pa
import pytest
import requests
from dotenv import dotenv_values
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import IntegerType, NestedField, StringType

from zamboni import CatalogSession, CompactionConfig, TableCompactor
from zamboni.deletes import DanglingDeleteCleaner
from zamboni.expire import RetentionPolicy, SnapshotExpirer
from zamboni.manifests import ManifestRewriter
from zamboni.orphans import OrphanCleaner, list_storage, storage_roots
from zamboni.reachable import reachable_files

#: Set in CI. Without it a stack that never came up makes every test here skip,
#: and a suite of skips is indistinguishable from a suite of passes -- which is
#: precisely the failure mode these tests exist to catch elsewhere.
REQUIRE = "ZAMBONI_REQUIRE_DEV_STACK"

DEV_STACK = Path(__file__).resolve().parent.parent / "dev-stack"
ENV_FILE = DEV_STACK / ".env"
SAMPLE_FILE = DEV_STACK / ".env.sample"

SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=False),
    NestedField(2, "category", StringType(), required=False),
)
ARROW = pa.schema(
    [pa.field("id", pa.int32(), nullable=True), pa.field("category", pa.string(), nullable=True)]
)
SPEC = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category")
)


# -- reachability ---------------------------------------------------------


def unavailable(reason: str):
    """Skip locally, fail in CI."""
    if os.environ.get(REQUIRE):
        pytest.fail(f"{REQUIRE} is set but the dev stack is unusable: {reason}")
    pytest.skip(reason)


#: Overrides for pointing the whole module at a deployment other than the dev
#: stack. `scripts/verify-live.py` sets these; nothing else does. Keeping one
#: implementation and two entry points is the point -- the alternative was a
#: second script reimplementing every operation, and this codebase has already
#: had a bug reintroduced by exactly that kind of duplicate.
OVERRIDES = {
    "LAKEKEEPER_PORT": "ZAMBONI_VERIFY_PORT",
    "WAREHOUSE_NAME": "ZAMBONI_VERIFY_WAREHOUSE",
    "S3_GATEWAY": "ZAMBONI_VERIFY_S3_HOST",
    "MINIO_PORT": "ZAMBONI_VERIFY_S3_PORT",
    "MINIO_CONSOLE_PORT": "ZAMBONI_VERIFY_S3_CONSOLE_PORT",
}


def stack_env() -> dict[str, str] | None:
    values = {k: v for k, v in dotenv_values(ENV_FILE).items() if v} if ENV_FILE.exists() else {}
    for key, var in OVERRIDES.items():
        if override := os.environ.get(var):
            values[key] = override
    # A target given entirely by environment needs no .env at all, which is what
    # lets these tests run against a deployment this repo did not create.
    required = ("LAKEKEEPER_PORT", "WAREHOUSE_NAME")
    return values if all(values.get(k) for k in required) else None


def stack_up(env: dict[str, str]) -> bool:
    try:
        r = requests.get(f"http://localhost:{env['LAKEKEEPER_PORT']}/management/v1/info", timeout=3)
        return r.ok and r.json().get("bootstrapped", False)
    except Exception:
        return False


@pytest.fixture(scope="module")
def env() -> dict[str, str]:
    values = stack_env()
    if values is None:
        unavailable(f"no {ENV_FILE}; copy .env.sample to run the dev-stack tests")
    if not stack_up(values):
        unavailable(
            "dev stack not reachable or not bootstrapped -- "
            "cd dev-stack && docker compose up -d && uv run bootstrap.py"
        )
    return values


@pytest.fixture(scope="module")
def warehouse(env) -> dict:
    r = requests.get(
        f"http://localhost:{env['LAKEKEEPER_PORT']}/management/v1/warehouse", timeout=10
    )
    r.raise_for_status()
    for w in r.json().get("warehouses", []):
        if w["name"] == env["WAREHOUSE_NAME"]:
            return w
    unavailable(f"warehouse {env['WAREHOUSE_NAME']} not found -- run dev-stack/bootstrap.py")


@pytest.fixture
def session(env) -> CatalogSession:
    s = CatalogSession.for_lakekeeper(
        uri=f"http://localhost:{env['LAKEKEEPER_PORT']}/catalog",
        warehouse=env["WAREHOUSE_NAME"],
    )
    yield s
    s.close()


def _drop_namespace(session, namespace: str) -> None:
    """Remove a namespace and everything in it, reporting what it cannot."""
    with contextlib.suppress(NoSuchNamespaceError):
        for table in session.catalog.list_tables(namespace):
            with contextlib.suppress(NoSuchTableError):
                session.catalog.drop_table(table)
    try:
        session.catalog.drop_namespace(namespace)
    except NoSuchNamespaceError:
        pass
    except Exception as exc:  # pragma: no cover - reported, not swallowed
        pytest.fail(f"left namespace {namespace} behind in the target warehouse: {exc}")


@pytest.fixture
def table(session, request):
    """A partitioned table in a namespace unique to this test run.

    Cleanup is registered with `addfinalizer` immediately after the namespace
    exists, *before* the appends that may fail. A yield fixture only tears down
    if it reaches its yield, so when setup raised -- which it does against a
    warehouse that refuses writes, exactly the case worth diagnosing -- the
    namespace leaked into somebody else's catalog. Five of them, before this.
    """
    namespace = f"zt_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))

    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, partition_spec=SPEC, properties={"format-version": "2"}
    )
    for i in range(4):
        tbl.append(
            pa.table(
                {
                    "id": pa.array([i * 2, i * 2 + 1], type=pa.int32()),
                    "category": pa.array(["a", "b"], type=pa.string()),
                },
                schema=ARROW,
            )
        )
    return identifier


# -- the stack itself -----------------------------------------------------


def test_env_sample_and_env_declare_the_same_keys():
    """Drift here is the classic dev-stack failure: .env.sample stops being
    a usable template and a new checkout comes up misconfigured."""
    if not ENV_FILE.exists():
        unavailable(f"no {ENV_FILE}")
    sample = set(dotenv_values(SAMPLE_FILE))
    actual = set(dotenv_values(ENV_FILE))
    assert sample == actual, (
        f"only in .env.sample: {sorted(sample - actual)}; only in .env: {sorted(actual - sample)}"
    )


def test_the_ui_is_served_by_lakekeeper_itself(env):
    """There is no separate UI image; Lakekeeper serves it at /ui/."""
    r = requests.get(f"http://localhost:{env['LAKEKEEPER_PORT']}/ui/", timeout=10)
    assert r.ok
    assert "<!doctype html" in r.text[:200].lower()


#: Queues Lakekeeper OSS is known to ship, none of which does table maintenance.
#: `tabular_expiration` is easy to misread: it expires soft-deleted *tables* after
#: a delay (`default_tabular_expiration_delay_seconds`, 7 days), not snapshots.
KNOWN_QUEUES = {
    "tabular_expiration",
    "tabular_purge",
    "task_log_cleanup",
    "soft_deletion",  # the name latest-main uses
}


def test_lakekeeper_ships_no_maintenance_queues(env):
    """The premise of this whole project, asserted against the running server.

    Checked as an allow-list rather than by searching for words like "compact".
    A substring test passes for any queue whose name we did not think of, which
    makes it read as verification while proving very little -- and the claim
    being defended is about data-file compaction, snapshot expiry and orphan
    removal specifically.
    """
    r = requests.get(f"http://localhost:{env['LAKEKEEPER_PORT']}/management/v1/info", timeout=10)
    queues = set(r.json().get("queues", []))
    assert queues, "no queues reported; the info endpoint changed shape"

    unexpected = queues - KNOWN_QUEUES
    assert not unexpected, (
        f"Lakekeeper grew queue(s) we have not assessed: {sorted(unexpected)}. "
        "If any of them compacts data files, expires snapshots or removes orphans, "
        "the justification in docs/design.md needs revisiting."
    )


def test_the_warehouse_vends_credentials_rather_than_signing(warehouse):
    """The single setting that decides whether storage can be reclaimed.

    A warehouse with `sts-enabled: false` makes Lakekeeper remote-sign each
    request, and its signer refuses ListObjectsV2, HeadObject and multi-object
    DELETE -- so compaction fails and nothing can be freed. Note that
    `remote-signing-enabled` may *also* be true; STS takes precedence. It is the
    presence of STS that matters, not the absence of signing.
    """
    profile = warehouse["storage-profile"]
    assert profile["sts-enabled"] is True, (
        "this warehouse cannot reclaim storage. Recreate it with sts-enabled: "
        "see dev-stack/bootstrap.py and docs/live-verification.md"
    )
    assert profile["flavor"] == "s3-compat", "MinIO needs flavor s3-compat for STS"


def test_the_advertised_endpoint_is_reachable_from_the_host(env, warehouse):
    """Lakekeeper advertises one endpoint to every client, and per-table storage
    properties beat anything the client configures -- so an in-cluster hostname
    like `http://minio:9000` is unusable from a laptop and no flag can fix it.
    The dev stack advertises the compose gateway, which both sides can reach."""
    endpoint = warehouse["storage-profile"]["endpoint"].rstrip("/")
    assert env["S3_GATEWAY"] in endpoint, (
        f"endpoint {endpoint} is not the compose gateway; host clients will fail"
    )
    r = requests.get(f"{endpoint}/minio/health/live", timeout=10)
    assert r.ok, f"{endpoint} is not reachable from the host"


def test_vended_credentials_include_a_session_token(session, table):
    """What STS actually delivers, and why LIST/DELETE work.

    With STS on, Lakekeeper returns temporary credentials per table and does not
    configure a signer at all -- so the client gets PyArrowFileIO holding real
    keys. Without it, `py-io-impl` is forced to FsspecFileIO with an
    `S3V4RestSigner` and the reclaim operations cannot run.
    """
    tbl = session.table(table)
    assert type(tbl.io).__name__ == "PyArrowFileIO", (
        f"got {type(tbl.io).__name__}; the warehouse is probably remote-signing"
    )
    assert "s3.session-token" in tbl.io.properties, "no vended session token"
    assert "s3.signer" not in tbl.io.properties


# -- the permissions the reclaim operations need --------------------------


def test_bucket_listing_works(session, table):
    """Orphan removal needs `ListObjectsV2`, and nothing else does."""
    tbl = session.table(table)
    found = list_storage(tbl, storage_roots(tbl))
    assert found, "listing returned nothing; orphan removal cannot compute a complement"

    referenced = reachable_files(tbl).paths
    assert referenced <= set(found), (
        f"{len(referenced - set(found))} referenced file(s) missing from the listing"
    )


def test_object_deletion_works(session, table):
    """Expiry deletes files directly. A signer that refuses DELETE turns this
    into a silent no-op that still reports success."""
    TableCompactor(session, table, CompactionConfig()).execute()

    result = SnapshotExpirer(RetentionPolicy(max_snapshot_age_ms=0, min_snapshots_to_keep=1)).run(
        session.table(table)
    )

    assert result.deleted_files > 0, "expiry deleted nothing"
    assert result.failed_deletes == 0, (
        f"{result.failed_deletes} deletion(s) refused -- check the signing configuration"
    )


# -- the whole lifecycle, against the real stack --------------------------


def test_metadata_properties_can_be_applied(session, table):
    """The one operation verify-live.py checked and these tests did not.

    It writes table properties rather than data, so it exercises a different
    commit path from every other operation here -- and against a REST catalog
    that path is the server's, not PyIceberg's.
    """
    from zamboni.properties import PROP_PREVIOUS_VERSIONS_MAX, apply_metadata_properties
    from zamboni.tableconfig import MetadataSettings

    result = apply_metadata_properties(
        session.table(table), MetadataSettings(previous_versions_max=2)
    )
    assert [c.key for c in result.changes] == [PROP_PREVIOUS_VERSIONS_MAX]
    assert session.table(table).properties[PROP_PREVIOUS_VERSIONS_MAX] == "2"


def test_every_operation_runs_and_preserves_the_data(session, table):
    tbl = session.table(table)
    before = sorted(tbl.scan().to_arrow()["id"].to_pylist())
    assert len(before) == 8

    compacted = TableCompactor(session, table, CompactionConfig()).execute()
    assert compacted.rewritten_data_files == 8

    DanglingDeleteCleaner().run(session.table(table))
    ManifestRewriter().run(session.table(table))
    SnapshotExpirer(RetentionPolicy(max_snapshot_age_ms=0, min_snapshots_to_keep=1)).run(
        session.table(table)
    )
    orphans = OrphanCleaner(older_than_days=0).run(session.table(table))
    assert orphans.failed == 0, f"{orphans.failed} orphan deletion(s) refused"

    tbl = session.table(table)
    assert sorted(tbl.scan().to_arrow()["id"].to_pylist()) == before
    assert len(tbl.current_snapshot().manifests(io=tbl.io)) < 4


# -- the demo on the stack ------------------------------------------------


@pytest.fixture
def demo_env(env, monkeypatch, tmp_path):
    """Point the demo at the dev stack, in a namespace it can safely clear.

    Skipped against any other target. Unlike every other test here, the demo
    uses a *fixed* namespace (`healthims`) and clears it -- safe on a stack this
    repo created, not safe on a warehouse that might already have one.
    """
    if os.environ.get("ZAMBONI_VERIFY_WAREHOUSE"):
        pytest.skip(
            "the demo writes a fixed `healthims` namespace and clears it, so it only "
            "runs against this repo's own dev stack, not an external target"
        )
    import shutil

    from zamboni.demo.state import TOTAL_DAYS

    source = Path(__file__).resolve().parent.parent / "data" / "healthims"
    root = tmp_path / "healthims"
    root.mkdir()
    for name in ("table_schema.json", "table-config.json"):
        shutil.copy(source / name, root / name)
    for day in range(1, TOTAL_DAYS + 1):
        shutil.copytree(source / f"day{day}", root / f"day{day}")

    monkeypatch.setenv("ZAMBONI_URI", f"http://localhost:{env['LAKEKEEPER_PORT']}/catalog")
    monkeypatch.setenv("ZAMBONI_WAREHOUSE", env["WAREHOUSE_NAME"])
    monkeypatch.delenv("ZAMBONI_DEMO_CATALOG", raising=False)
    return root


def test_the_demo_runs_on_the_dev_stack(demo_env, capsys):
    """The demo's own tables, on Lakekeeper and MinIO rather than SQLite.

    One day rather than five: this exercises the catalog switch and the full
    maintenance triad, and the five-day progression is already covered locally.
    """
    from zamboni.demo.catalogs import NAMESPACE
    from zamboni.demo.cli import main

    def run(*argv):
        return main(["--root", str(demo_env), "--catalog", "lakekeeper", *argv])

    assert run("clear") == 0
    assert run("next-day") == 0
    capsys.readouterr()

    session = CatalogSession.for_lakekeeper(
        uri=os.environ["ZAMBONI_URI"], warehouse=os.environ["ZAMBONI_WAREHOUSE"]
    )
    try:
        before = {
            name: session.table(f"{NAMESPACE}.{name}").scan().count()
            for name in ("hims_employees", "hims_discharge", "hims_events")
        }
        assert before["hims_events"] == 107, before
        files_before = len(
            session.table(f"{NAMESPACE}.hims_events")
            .current_snapshot()
            .manifests(io=session.table(f"{NAMESPACE}.hims_events").io)
        )
        assert files_before == 11, f"expected 11 hourly commits, got {files_before}"
    finally:
        session.close()

    assert run("maintenance", "--reclaim-now") == 0
    out = capsys.readouterr().out
    assert "expired" in out and "rewrote" in out

    session = CatalogSession.for_lakekeeper(
        uri=os.environ["ZAMBONI_URI"], warehouse=os.environ["ZAMBONI_WAREHOUSE"]
    )
    try:
        after = {
            name: session.table(f"{NAMESPACE}.{name}").scan().count()
            for name in ("hims_employees", "hims_discharge", "hims_events")
        }
        assert after == before, "maintenance on the dev stack changed the data"
        events = session.table(f"{NAMESPACE}.hims_events")
        assert len(events.current_snapshot().manifests(io=events.io)) == 1
    finally:
        session.close()

    assert run("clear") == 0


def test_the_demo_defaults_to_sqlite_with_no_stack(tmp_path, monkeypatch):
    """`./bin/zamboni-demo` must keep working with nothing running and nothing set."""
    from zamboni.demo import catalogs
    from zamboni.demo.state import DemoState

    monkeypatch.delenv("ZAMBONI_DEMO_CATALOG", raising=False)
    assert catalogs.resolve_backend(None) == "sqlite"
    catalog = catalogs.build("sqlite", DemoState(root=tmp_path))
    assert not catalog.is_remote


def test_selecting_lakekeeper_without_config_explains_itself(tmp_path, monkeypatch):
    from zamboni.demo import catalogs
    from zamboni.demo.state import DemoState

    monkeypatch.delenv("ZAMBONI_URI", raising=False)
    monkeypatch.delenv("ZAMBONI_WAREHOUSE", raising=False)

    with pytest.raises(catalogs.CatalogUnavailable, match="docker compose up"):
        catalogs.build("lakekeeper", DemoState(root=tmp_path))


# -- Trino (ZMBNI-14) -----------------------------------------------------
#
# Optional: Trino is in its own compose profile and does not start with the rest
# of the stack. These skip when its port is closed, even under
# ZAMBONI_REQUIRE_DEV_STACK -- requiring a JVM for every dev-stack run would
# make the common case slower to serve the rarer one.


def trino_up(env: dict[str, str]) -> bool:
    port = env.get("TRINO_PORT")
    if not port:
        return False
    try:
        return requests.get(f"http://localhost:{port}/v1/info", timeout=3).ok
    except Exception:
        return False


@pytest.fixture(scope="module")
def trino_env(env: dict[str, str]) -> dict[str, str]:
    if not trino_up(env):
        pytest.skip(
            "Trino not running -- cd dev-stack && docker compose --profile trino up -d trino"
        )
    return env


@pytest.fixture
def trino_table(trino_env, session, request):
    """A table with six data files, in a namespace unique to this run.

    Same addfinalizer-before-the-appends discipline as the `table` fixture, and
    for the same reason recorded there.
    """
    namespace = f"zt14_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))

    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, properties={"format-version": "2"}
    )
    for i in range(6):
        tbl.append(
            pa.table(
                {
                    "id": pa.array([i * 2, i * 2 + 1], type=pa.int32()),
                    "category": pa.array(["a", "b"], type=pa.string()),
                },
                schema=ARROW,
            )
        )
    return identifier


def maintainer(trino_env, session):
    from zamboni.maintainers.trino import TrinoMaintainer

    return TrinoMaintainer(
        session,
        {
            "host": "localhost",
            "port": trino_env["TRINO_PORT"],
            "catalog": "iceberg",
            "version": trino_env.get("TRINO_VERSION"),
        },
    )


def live_request():
    from zamboni.maintainers import MaintenanceRequest
    from zamboni.tableconfig import (
        ExpireSnapshotsSettings,
        MetadataSettings,
        RemoveOrphanFilesSettings,
        Retention,
    )

    # 7 days for both, because Trino refuses anything below its configured
    # min-retention floor -- which is the point of the config-translation check
    # in test_maintainers.py, exercised here against the server that enforces it.
    return MaintenanceRequest(
        retention=Retention(
            expire_snapshots=ExpireSnapshotsSettings(
                enabled=True, max_snapshot_age_days=7, min_snapshots_to_keep=2
            ),
            remove_orphan_files=RemoveOrphanFilesSettings(enabled=True, older_than_days=7),
            metadata=MetadataSettings(previous_versions_max=3, delete_after_commit=True),
        )
    )


@pytest.mark.trino
@pytest.mark.parametrize(
    "operation_name",
    ["compact", "rewrite-manifests", "apply-properties", "expire", "remove-orphans"],
)
def test_trino_accepts_every_statement_we_generate(trino_env, session, trino_table, operation_name):
    """The claim the unit tests cannot make.

    They assert we emit the SQL we intended; only a server can say whether it is
    accepted. Two defects were found exactly here and nowhere else: the Iceberg
    metadata property names are refused by Trino outright, and `retain_last` did
    not exist before Trino 479.
    """
    from zamboni.maintainers import Operation

    operation = Operation(operation_name)
    result = maintainer(trino_env, session).execute(
        operation, trino_table, request=live_request(), dry_run=False
    )

    assert operation.value in result.describe()


@pytest.mark.trino
def test_trino_compaction_actually_compacts(trino_env, session, trino_table):
    """Not just accepted -- effective."""
    from zamboni.maintainers import Operation

    before = len(session.table(trino_table).inspect.files().to_pylist())
    assert before == 6

    maintainer(trino_env, session).execute(
        Operation.COMPACT, trino_table, request=live_request(), dry_run=False
    )

    tbl = session.table(trino_table)
    assert len(tbl.inspect.files().to_pylist()) == 1
    assert tbl.scan().to_arrow().num_rows == 12, "compaction changed the data"


#: Rows the equality-delete tests remove from the six-file fixture's ids 0..11.
EQUALITY_DELETED = {3, 7}


def physically_live(session, identifier) -> list[int]:
    """Each live data file's own record count -- what is in the files, not what
    a reader shows after applying deletes. PyIceberg cannot scan a table that
    still carries equality deletes, but it can list its files."""
    files = session.table(identifier).inspect.files().to_pylist()
    return [f["record_count"] for f in files if f["content"] == 0]


def equality_delete_signals(session, identifier) -> tuple[int | None, int | None]:
    """What a pressure check reads afterwards: the summary's delete-file and
    equality-delete counts, through the same `table_health` the check uses."""
    from zamboni.health import table_health

    health = table_health(session.table(identifier))
    return health.delete_files, health.equality_deletes


@pytest.mark.trino
def test_trino_compaction_applies_equality_deletes(trino_env, session, trino_table):
    """#300: Trino's `compacts_equality_deletes` and `clears_equality_deletes`
    rest on this.

    Three things, because each alone proves less than it looks: the engine
    reads the deleted rows as gone before and after (no resurrection); the
    rewritten data file physically holds only the survivors, so the deletes
    were applied by the rewrite rather than still masking it; and the table
    reports no delete files after, so a pressure check sees it relieved.
    """
    from zamboni.maintainers import Operation
    from zamboni.testing import write_equality_deletes

    write_equality_deletes(session.table(trino_table), {"id": sorted(EQUALITY_DELETED)})
    engine = maintainer(trino_env, session)
    namespace, name = trino_table.split(".")

    def ids() -> list[int]:
        with engine.connect() as connection:
            cursor = connection.cursor()
            cursor.execute(f'SELECT id FROM "iceberg"."{namespace}"."{name}"')
            return sorted(row[0] for row in cursor.fetchall())

    survivors = sorted(set(range(12)) - EQUALITY_DELETED)
    assert ids() == survivors, "Trino does not read the simulated delete: this proves nothing"

    engine.execute(Operation.COMPACT, trino_table, request=live_request(), dry_run=False)

    assert ids() == survivors, "compaction resurrected deleted rows"
    assert physically_live(session, trino_table) == [len(survivors)]
    assert equality_delete_signals(session, trino_table) == (0, 0), (
        "the delete files outlived the rewrite: clears_equality_deletes is wrong for Trino"
    )


@pytest.mark.trino
def test_trino_clears_equality_deletes_on_a_one_file_table(trino_env, session, request):
    """The shape trinodb/trino#25952 reports OPTIMIZE leaving delete files
    behind on: a data file alone in its partition, which OPTIMIZE may skip.
    A small CDC table is often exactly one file, and a delete file left there
    would have a pressure check offer it at every interval. Not reproduced on
    the dev stack's Trino: the file is rewritten and the delete file goes."""
    from zamboni.maintainers import Operation
    from zamboni.testing import write_equality_deletes

    namespace = f"zt300_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, properties={"format-version": "2"}
    )
    tbl.append(
        pa.table(
            {
                "id": pa.array(range(6), type=pa.int32()),
                "category": pa.array(["a"] * 6, type=pa.string()),
            },
            schema=ARROW,
        )
    )
    write_equality_deletes(session.table(identifier), {"id": [1, 2]})

    maintainer(trino_env, session).execute(
        Operation.COMPACT, identifier, request=live_request(), dry_run=False
    )

    assert physically_live(session, identifier) == [4], "the one file was not rewritten"
    assert equality_delete_signals(session, identifier) == (0, 0)


@pytest.mark.trino
def test_trino_enforces_the_retention_floor_we_validate_against(trino_env, session, trino_table):
    """Pins the premise of TrinoMaintainer.validate(). If a deployment lowers
    the floor this fails, which is the right outcome: the guidance would then be
    wrong for that deployment."""
    from trino.exceptions import TrinoUserError

    from zamboni.maintainers.trino import qualified

    target = qualified(trino_table, catalog="iceberg")
    statement = f"ALTER TABLE {target} EXECUTE expire_snapshots(retention_threshold => '1d')"

    with pytest.raises(TrinoUserError, match="minimum retention"):
        maintainer(trino_env, session).connect().cursor().execute(statement)


# -- Spark over Spark Connect (ZMBNI-913) ---------------------------------
#
# Same opt-in posture as Trino: its own compose profile, skipped when the port
# is closed even under ZAMBONI_REQUIRE_DEV_STACK.
#
# Connect rather than a standalone master, and that choice is what makes these
# tests cheap enough to have at all. The client is `pyspark-client`, ~1.5MB of
# pure Python against pyspark's ~434MB, and it starts no JVM -- so "run the
# Spark tests" costs a gRPC connection here and a container there, instead of a
# JVM in the pytest process and a Java version this project has to pin.


def spark_up(env: dict[str, str]) -> bool:
    """A TCP connect, not an HTTP GET: Connect speaks gRPC on this port."""
    import socket

    port = env.get("SPARK_CONNECT_PORT")
    if not port:
        return False
    try:
        with socket.create_connection(("localhost", int(port)), timeout=3):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def spark_env(env: dict[str, str]) -> dict[str, str]:
    if not spark_up(env):
        pytest.skip(
            "Spark Connect not running -- cd dev-stack && "
            "docker compose --profile spark up -d --wait spark"
        )
    pytest.importorskip("pyspark", reason="install zamboni[spark]")
    return env


@pytest.fixture
def spark_table(spark_env, session, request):
    """Six data files, in a namespace unique to this run."""
    namespace = f"zs913_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))

    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, properties={"format-version": "2"}
    )
    for i in range(6):
        tbl.append(
            pa.table(
                {
                    "id": pa.array([i * 2, i * 2 + 1], type=pa.int32()),
                    "category": pa.array(["a", "b"], type=pa.string()),
                },
                schema=ARROW,
            )
        )
    return identifier


def spark_maintainer(spark_env, session):
    from zamboni.maintainers.spark import SparkMaintainer

    return SparkMaintainer(
        session,
        {"remote": f"sc://localhost:{spark_env['SPARK_CONNECT_PORT']}", "catalog": "iceberg"},
    )


def spark_request(**overrides):
    from zamboni.maintainers import MaintenanceRequest
    from zamboni.tableconfig import (
        ExpireSnapshotsSettings,
        MetadataSettings,
        RemoveOrphanFilesSettings,
        Retention,
    )

    # 7 days for both. Spark's own floor is 24 hours for remove_orphan_files and
    # nothing for expire, but the point here is not to probe the floors -- that
    # is `validate()`'s job and test_maintainers.py's -- it is to run what a
    # sane config produces.
    return MaintenanceRequest(
        retention=Retention(
            expire_snapshots=ExpireSnapshotsSettings(
                enabled=True, max_snapshot_age_days=7, min_snapshots_to_keep=2
            ),
            remove_orphan_files=RemoveOrphanFilesSettings(enabled=True, older_than_days=7),
            metadata=MetadataSettings(previous_versions_max=3, delete_after_commit=True),
        ),
        **overrides,
    )


@pytest.mark.parametrize(
    "operation_name",
    [
        "compact",
        "rewrite-manifests",
        "apply-properties",
        "expire",
        "remove-orphans",
        # Not remove-dangling-deletes: since #305 it runs no SQL, and
        # test_spark_maintenance_clears_equality_deletes runs it on Spark.
    ],
)
@pytest.mark.spark
def test_spark_accepts_every_statement_we_generate(spark_env, session, spark_table, operation_name):
    """The claim the unit tests cannot make.

    They assert we emit the SQL we intended; only a server says whether it is
    accepted. Every argument-shape defect in this maintainer was found here and
    could not have been found anywhere else: `date_sub(...)` rejected by the
    parser, a bare string rejected by the type checker, and the 24-hour floor.
    """
    from zamboni.maintainers import Operation

    operation = Operation(operation_name)
    result = spark_maintainer(spark_env, session).execute(
        operation, spark_table, request=spark_request(), dry_run=False
    )

    assert operation.value in result.describe()


@pytest.mark.spark
def test_spark_compaction_actually_compacts(spark_env, session, spark_table):
    """Not just accepted -- effective."""
    from zamboni.maintainers import Operation

    assert len(session.table(spark_table).inspect.files().to_pylist()) == 6

    spark_maintainer(spark_env, session).execute(
        Operation.COMPACT, spark_table, request=spark_request(), dry_run=False
    )

    tbl = session.table(spark_table)
    assert len(tbl.inspect.files().to_pylist()) == 1
    assert tbl.scan().to_arrow().num_rows == 12, "compaction changed the data"


def _spark_equality_delete_table(session, request, shape: str) -> tuple[str, dict | None]:
    """spark_table's six files, in one of three partitionings, and the
    partition an equality delete of EQUALITY_DELETED (both odd, so both
    category "b") must name. "evolved" starts partitioned and drops the field
    before its last three appends: two specs, the current one unpartitioned."""
    namespace = f"zs301_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier,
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
                    "id": pa.array([i * 2, i * 2 + 1], type=pa.int32()),
                    "category": pa.array(["a", "b"], type=pa.string()),
                },
                schema=ARROW,
            )
        )
    return identifier, ({"category": "b"} if shape == "partitioned" else None)


@pytest.mark.spark
@pytest.mark.parametrize("shape", ["unpartitioned", "partitioned", "evolved"])
def test_spark_compaction_applies_equality_deletes(spark_env, session, request, shape):
    """#300 and #301: Spark's half of test_trino_compaction_applies_equality_deletes.

    Spark applies the deletes on every table. Whether their file goes too
    depends on the table: `remove-dangling-deletes` drops it, except that
    Iceberg's `RemoveDanglingDeletesSparkAction` skips a table whose only spec
    is unpartitioned, and nothing else in Spark removed it there. That is
    compaction alone, pinned per shape: since #305 Zamboni's own removal clears
    the rest, and test_spark_maintenance_clears_equality_deletes holds the
    declaration to the two together. A Spark that starts clearing the
    unpartitioned case itself fails here, and the extra step can go.

    In "evolved" the delete is written under the current, unpartitioned spec,
    which makes it global: Spark applies it to the files written under the
    old partitioned spec too, so 3 goes as well as 7.

    `delete_file_threshold=1` so the files are chosen for their deletes and
    not only for their size: Iceberg's default threshold is Integer.MAX_VALUE.
    """
    from zamboni.config import CompactionConfig
    from zamboni.maintainers import Operation
    from zamboni.testing import write_equality_deletes

    identifier, partition = _spark_equality_delete_table(session, request, shape)
    write_equality_deletes(
        session.table(identifier), {"id": sorted(EQUALITY_DELETED)}, partition=partition
    )
    engine = spark_maintainer(spark_env, session)
    spark = engine.connect()

    def ids() -> list[int]:
        return sorted(row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect())

    survivors = sorted(set(range(12)) - EQUALITY_DELETED)
    assert ids() == survivors, "Spark does not read the simulated delete: this proves nothing"

    request_ = spark_request(compaction=CompactionConfig(delete_file_threshold=1))
    engine.execute(Operation.COMPACT, identifier, request=request_, dry_run=False)

    assert ids() == survivors, "compaction resurrected deleted rows"
    assert sum(physically_live(session, identifier)) == len(survivors), (
        "the rewritten files still hold deleted rows: the deletes were not applied"
    )
    expected = (1, len(EQUALITY_DELETED)) if shape == "unpartitioned" else (0, 0)
    assert equality_delete_signals(session, identifier) == expected, (
        f"{shape}: Spark's compaction no longer does what #301 measured"
    )


@pytest.mark.spark
@pytest.mark.parametrize("shape", ["unpartitioned", "partitioned", "evolved"])
def test_spark_maintenance_clears_equality_deletes(spark_env, session, request, shape):
    """#305: what a pressure check offers Spark, it relieves. Spark's
    `clears_equality_deletes` is a claim about the whole maintenance line --
    compaction, then Zamboni's own `remove-dangling-deletes` for what Spark's
    left -- so this runs that line through `maintain()` and takes its
    expectation from the declaration and the table's own partitioning, as a
    pressure check does.

    `delete_file_threshold` 1 for the reason given in
    test_spark_compaction_applies_equality_deletes.
    """
    from zamboni import maintain
    from zamboni.health import table_health
    from zamboni.maintainers import Operation
    from zamboni.maintainers.spark import SparkMaintainer
    from zamboni.tableconfig import TableConfig
    from zamboni.testing import write_equality_deletes

    identifier, partition = _spark_equality_delete_table(session, request, shape)
    write_equality_deletes(
        session.table(identifier), {"id": sorted(EQUALITY_DELETED)}, partition=partition
    )
    namespace, name = identifier.split(".")
    config = TableConfig.from_dict(
        {
            "version": 2,
            "warehouse": spark_env["WAREHOUSE_NAME"],
            "namespaces": {namespace: {"tables": {name: {"delete_file_threshold": 1}}}},
        }
    )

    report = maintain(
        session,
        table_config=config,
        engine="spark",
        engine_options={
            "remote": f"sc://localhost:{spark_env['SPARK_CONNECT_PORT']}",
            "catalog": "iceberg",
        },
        operations=[Operation.COMPACT, Operation.REMOVE_DANGLING_DELETES],
        commit=True,
    )

    assert [(o.operation, o.exit_code) for o in report.outcomes] == [
        (Operation.COMPACT, 0),
        (Operation.REMOVE_DANGLING_DELETES, 0),
    ], [o.detail for o in report.outcomes]
    health = table_health(session.table(identifier))
    cleared = SparkMaintainer.capabilities().clears_equality_deletes.applies_to(
        partition_specs=health.partition_specs, partitioned=health.partitioned
    )
    expected = (0, 0) if cleared else (1, len(EQUALITY_DELETED))
    assert equality_delete_signals(session, identifier) == expected, (
        f"{shape}: Spark's clears_equality_deletes no longer matches what its maintenance does"
    )
    spark = spark_maintainer(spark_env, session).connect()
    spark.sql(f"REFRESH TABLE iceberg.{identifier}")
    assert sorted(
        row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect()
    ) == sorted(set(range(12)) - EQUALITY_DELETED), "maintenance changed what Spark reads"


@pytest.mark.spark
def test_dangling_removal_keeps_a_global_equality_delete(spark_env, session, request):
    """#306: an equality delete written under the unpartitioned spec that
    partition evolution left is global, so it applies to files written under
    the old spec. Zamboni's removal used to call it dangling -- it matched a
    delete only against its own spec -- and Spark then read the deleted row
    again: [0, 1, 2, 4, 5] before, [0, 1, 2, 3, 4, 5] after, measured on
    `main` at e8fc17c."""
    from zamboni.deletes import DanglingDeleteCleaner
    from zamboni.testing import write_equality_deletes

    namespace = f"zs306_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, partition_spec=SPEC, properties={"format-version": "2"}
    )
    for i in range(3):
        tbl.append(
            pa.table(
                {
                    "id": pa.array([i * 2, i * 2 + 1], type=pa.int32()),
                    "category": pa.array(["a", "b"], type=pa.string()),
                },
                schema=ARROW,
            )
        )
    with tbl.update_spec() as update:
        update.remove_field("category")
    tbl.refresh()
    write_equality_deletes(tbl, {"id": [3]})

    spark = spark_maintainer(spark_env, session).connect()

    def ids() -> list[int]:
        spark.sql(f"REFRESH TABLE iceberg.{identifier}")
        return sorted(row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect())

    assert ids() == [0, 1, 2, 4, 5], "Spark does not apply the delete globally: this proves nothing"

    result = DanglingDeleteCleaner(dry_run=False).run(session.table(identifier))

    assert result.removed == 0
    assert ids() == [0, 1, 2, 4, 5], "removing dangling deletes brought a deleted row back"


@pytest.mark.spark
def test_dangling_removal_clears_the_equality_delete_spark_compaction_leaves(
    spark_env, session, request
):
    """#306, for #305: on a table whose only spec is unpartitioned, a Spark
    compaction leaves the equality delete at the rewritten files' sequence
    number, where it applies to nothing (strictly lower only). Zamboni's
    removal now calls it dangling; Spark reads the same rows afterwards."""
    from zamboni.config import CompactionConfig
    from zamboni.deletes import DanglingDeleteCleaner
    from zamboni.maintainers import Operation
    from zamboni.testing import write_equality_deletes

    identifier, _ = _spark_equality_delete_table(session, request, "unpartitioned")
    write_equality_deletes(session.table(identifier), {"id": sorted(EQUALITY_DELETED)})
    engine = spark_maintainer(spark_env, session)
    spark = engine.connect()

    def ids() -> list[int]:
        spark.sql(f"REFRESH TABLE iceberg.{identifier}")
        return sorted(row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect())

    engine.execute(
        Operation.COMPACT,
        identifier,
        request=spark_request(compaction=CompactionConfig(delete_file_threshold=1)),
        dry_run=False,
    )
    survivors = sorted(set(range(12)) - EQUALITY_DELETED)
    assert equality_delete_signals(session, identifier) == (1, len(EQUALITY_DELETED)), (
        "Spark cleared it itself: this test no longer exercises the leftover"
    )

    result = DanglingDeleteCleaner(dry_run=False).run(session.table(identifier))

    assert result.removed == 1
    assert equality_delete_signals(session, identifier) == (0, 0)
    assert ids() == survivors, "removing the leftover delete changed what Spark reads"


@pytest.mark.spark
def test_spark_reads_a_dangling_delete_removal_as_a_removed_delete_file(
    spark_env, session, request
):
    """#315: what Java reads back from the manifests Zamboni's removal writes.

    The entry recording a removed delete file must be read as a removed
    *delete* file, under the snapshot that removed it -- through Spark's
    ``manifests`` table, which reports the manifest list, and its ``entries``
    table, which reads the manifest files themselves.
    """
    from zamboni import CompactionConfig, TableCompactor
    from zamboni.deletes import DanglingDeleteCleaner
    from zamboni.testing import add_position_deletes

    namespace = f"zs315_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, properties={"format-version": "2"}
    )
    for start in (0, 6):
        tbl.append(
            pa.table(
                {
                    "id": pa.array(range(start, start + 6), type=pa.int32()),
                    "category": pa.array(["a"] * 6, type=pa.string()),
                },
                schema=ARROW,
            )
        )
    tbl.refresh()
    target = sorted(task.file.file_path for task in tbl.scan().plan_files())[0]
    add_position_deletes(tbl, target, [0, 1])
    TableCompactor(session, identifier, CompactionConfig()).execute()

    spark = spark_maintainer(spark_env, session).connect()

    def ids() -> list[int]:
        spark.sql(f"REFRESH TABLE iceberg.{identifier}")
        return sorted(row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect())

    before = ids()
    assert len(before) == 10, "the position delete did not apply: this proves nothing"

    result = DanglingDeleteCleaner(dry_run=False).run(session.table(identifier))
    assert result.removed == 1

    assert ids() == before, "removing a dangling delete changed what Spark reads"
    added = spark.sql(
        "SELECT content, deleted_data_files_count, deleted_delete_files_count "
        f"FROM iceberg.{identifier}.manifests WHERE added_snapshot_id = {result.snapshot_id}"
    ).collect()
    assert [tuple(row) for row in added] == [(1, 0, 1)], (
        "Spark does not see one delete manifest recording one removed delete file"
    )
    removed = spark.sql(
        "SELECT snapshot_id, data_file.content "
        f"FROM iceberg.{identifier}.entries WHERE status = 2 AND data_file.content != 0"
    ).collect()
    assert [tuple(row) for row in removed] == [(result.snapshot_id, 1)], (
        "Spark does not read the removal as a position-delete file removed by this snapshot"
    )


@pytest.mark.spark
@pytest.mark.parametrize("shape", ["unpartitioned", "partitioned", "evolved"])
def test_spark_reads_what_local_maintenance_left_of_an_equality_delete_table(
    spark_env, session, request, shape
):
    """#11: the local engine's half of test_spark_maintenance_clears_equality_deletes.

    The same table and delete, maintained by the local engine -- compaction,
    then remove-dangling-deletes -- and read back by Spark, which has applied
    equality deletes all along. The rows are what Spark read before; the files
    hold no deleted row; and no delete file is left, as the local engine's
    `clears_equality_deletes` declares.
    """
    from zamboni import maintain
    from zamboni.capabilities import detect
    from zamboni.maintainers import Operation
    from zamboni.tableconfig import TableConfig
    from zamboni.testing import write_equality_deletes

    if not detect().equality_deletes_readable:
        pytest.skip(
            "this PyIceberg build cannot read equality deletes, so the local engine refuses"
        )
    identifier, partition = _spark_equality_delete_table(session, request, shape)
    write_equality_deletes(
        session.table(identifier), {"id": sorted(EQUALITY_DELETED)}, partition=partition
    )
    spark = spark_maintainer(spark_env, session).connect()

    def ids() -> list[int]:
        spark.sql(f"REFRESH TABLE iceberg.{identifier}").collect()
        return sorted(row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect())

    survivors = sorted(set(range(12)) - EQUALITY_DELETED)
    assert ids() == survivors, "Spark does not read the simulated delete: this proves nothing"

    namespace, name = identifier.split(".")
    config = TableConfig.from_dict(
        {
            "version": 2,
            "warehouse": spark_env["WAREHOUSE_NAME"],
            "namespaces": {namespace: {"tables": {name: {"delete_file_threshold": 1}}}},
        }
    )
    report = maintain(
        session,
        table_config=config,
        operations=[Operation.COMPACT, Operation.REMOVE_DANGLING_DELETES],
        commit=True,
    )

    assert [(o.operation, o.exit_code) for o in report.outcomes] == [
        (Operation.COMPACT, 0),
        (Operation.REMOVE_DANGLING_DELETES, 0),
    ], [o.describe() for o in report.outcomes]
    assert ids() == survivors, "local maintenance changed what Spark reads"
    assert sum(physically_live(session, identifier)) == len(survivors), (
        "the rewritten files still hold deleted rows"
    )
    assert equality_delete_signals(session, identifier) == (0, 0), (
        f"{shape}: delete files outlived the local maintenance line"
    )


@pytest.mark.spark
@pytest.mark.parametrize("path", ["library", "fallback"])
def test_spark_keeps_a_row_deleted_while_a_rewrite_ran(
    spark_env, session, request, monkeypatch, path
):
    """#318, as found: a global equality delete lands while a rewrite runs.

    The table drops its partitioning, a handle plans a rewrite of partition
    b's file, a global equality delete of id 3 commits, then an unrelated
    append. Committed, the rewrite carried id 3 at a sequence number the delete
    does not reach, and Spark read it again. It must be refused, and Spark must
    still not read it. "library" is the build's own validation with Zamboni's
    check stood down; "fallback" stubs that validation out, so only
    `_refuse_deletes_added_meanwhile` can refuse.
    """
    from dataclasses import replace

    from pyiceberg.exceptions import ValidationException

    import zamboni.capabilities as capabilities_module
    from zamboni.committer import ReplaceCommitter
    from zamboni.testing import write_equality_deletes

    if path == "library":
        if not capabilities_module.detect().rewrite_sees_concurrent_deletes:
            pytest.skip("this build's own validation misses the delete: the fallback's case")
        forced = replace(capabilities_module.detect(), rewrite_sees_concurrent_deletes=True)
    else:
        import pyiceberg.table.update.validate as validate

        monkeypatch.setattr(
            validate, "_validate_no_new_deletes_for_data_files", lambda *a, **k: None
        )
        forced = replace(capabilities_module.detect(), rewrite_sees_concurrent_deletes=False)
    monkeypatch.setattr(capabilities_module, "detect", lambda: forced)

    namespace = f"zs318_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, partition_spec=SPEC, properties={"format-version": "2"}
    )
    for i in range(2):
        tbl.append(
            pa.table(
                {
                    "id": pa.array([i * 4 + k for k in range(4)], type=pa.int32()),
                    "category": pa.array(["a", "b", "a", "b"], type=pa.string()),
                },
                schema=ARROW,
            )
        )
    with tbl.update_spec() as update:
        update.remove_field("category")

    planned = session.table(identifier)
    doomed = [t.file for t in planned.scan().plan_files() if t.file.partition[0] == "b"]
    write_equality_deletes(session.table(identifier), {"id": [3]})
    session.table(identifier).append(
        pa.table(
            {"id": pa.array([100], type=pa.int32()), "category": pa.array(["a"])}, schema=ARROW
        )
    )

    spark = spark_maintainer(spark_env, session).connect()

    def ids() -> list[int]:
        spark.sql(f"REFRESH TABLE iceberg.{identifier}").collect()
        return sorted(row[0] for row in spark.sql(f"SELECT id FROM iceberg.{identifier}").collect())

    expected = [0, 1, 2, 4, 5, 6, 7, 100]
    assert ids() == expected, "Spark does not apply the delete: this proves nothing"

    with pytest.raises(ValidationException, match="found new delete for replace data file"):
        ReplaceCommitter().commit(planned, removed=doomed, added=doomed)

    assert ids() == expected, "the deleted row is back"


@pytest.mark.spark
@pytest.mark.parametrize("writer", ["library", "zamboni"])
def test_spark_reads_a_split_delete_manifest(spark_env, session, request, monkeypatch, writer):
    """#9: Spark reads the delete manifest a split leaves exactly as before.

    One delete manifest holds a position delete per partition; partition b's
    data is then deleted, so b's delete dangles while a's still applies. After
    the split Spark must read the same rows, see a's delete as the one live
    delete file, and find every manifest the removal added labelled as deletes.

    Twice: as the build does it, and with both probes forced false, which is
    stock PyIceberg's path -- Zamboni's own rewrite through its own writer.
    """
    from dataclasses import replace

    from zamboni import deletes
    from zamboni.capabilities import detect
    from zamboni.deletes import DanglingDeleteCleaner
    from zamboni.testing import write_position_deletes

    if writer == "zamboni":
        forced = replace(
            detect(), delete_manifests_writable=False, rewrites_keep_manifest_content=False
        )
        monkeypatch.setattr(deletes, "detect", lambda: forced)
    elif not detect().rewrites_keep_manifest_content:
        pytest.skip("this build does not rewrite a delete manifest as one itself")

    namespace = f"zs9_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    identifier = f"{namespace}.events"
    tbl = session.catalog.create_table(
        identifier, schema=SCHEMA, partition_spec=SPEC, properties={"format-version": "2"}
    )
    tbl.append(
        pa.table(
            {
                "id": pa.array(range(8), type=pa.int32()),
                "category": pa.array(["a"] * 4 + ["b"] * 4, type=pa.string()),
            },
            schema=ARROW,
        )
    )
    tbl.refresh()
    by_partition = {task.file.partition[0]: task.file.file_path for task in tbl.scan().plan_files()}
    assert sorted(by_partition) == ["a", "b"]
    assert write_position_deletes(tbl, {path: [0] for path in by_partition.values()}) == 2
    tbl.refresh()
    tbl.delete("category == 'b'")

    spark = spark_maintainer(spark_env, session).connect()

    def ids() -> list[int | None]:
        # None sorts last rather than failing the sort: a delete file read as
        # data comes back as rows with no id, and that is the failure to report.
        spark.sql(f"REFRESH TABLE iceberg.{identifier}")
        rows = spark.sql(f"SELECT id FROM iceberg.{identifier}").collect()
        return sorted((row[0] for row in rows), key=lambda v: (v is None, v or 0))

    before = ids()
    assert len(before) == 3, "a's position delete did not apply: this proves nothing"

    result = DanglingDeleteCleaner(dry_run=False).run(session.table(identifier))
    assert (result.removed, len(result.report.manifests_rewritten)) == (1, 1)

    assert ids() == before, "splitting the delete manifest changed what Spark reads"
    live = spark.sql(
        "SELECT data_file.file_path, data_file.content "
        f"FROM iceberg.{identifier}.entries WHERE status != 2 AND data_file.content != 0"
    ).collect()
    assert [row[1] for row in live] == [1], "Spark does not see exactly one live position delete"
    assert by_partition["a"] not in {row[0] for row in live}, "a data file read as a delete"
    added = spark.sql(
        "SELECT content, existing_delete_files_count, deleted_delete_files_count "
        f"FROM iceberg.{identifier}.manifests WHERE added_snapshot_id = {result.snapshot_id}"
    ).collect()
    assert {row[0] for row in added} == {1}, "the removal added a manifest Spark reads as data"
    assert (sum(row[1] for row in added), sum(row[2] for row in added)) == (1, 1)


@pytest.mark.spark
def test_zorder_is_accepted_by_the_server(spark_env, session, spark_table):
    """The one thing Spark does that Trino cannot, so nothing else can cover it.

    `sort_order => 'zorder(id, category)'` is a string Spark parses itself; a
    unit test can only assert we wrote it.
    """
    from zamboni.config import CompactionConfig
    from zamboni.maintainers import Operation

    request = spark_request(compaction=CompactionConfig(zorder_columns=("id", "category")))
    result = spark_maintainer(spark_env, session).execute(
        Operation.COMPACT, spark_table, request=request, dry_run=False
    )

    assert "zorder(id, category)" in result.statement
    assert session.table(spark_table).scan().to_arrow().num_rows == 12


def _declared_order_run(
    engine: str, env, session, request, *, declared: bool, per_file: int = 2, **block
):
    """Six appends to a table declaring ``id DESC`` (or nothing), each holding
    every sixth id, compacted through ``maintain()`` with a table config that
    sets no ordering (#209). The ids it reads back, the live files, and the
    declared order's id."""
    from pyiceberg.table.sorting import NullOrder, SortDirection, SortField, SortOrder

    from zamboni import maintain
    from zamboni.maintainers import Operation
    from zamboni.tableconfig import TableConfig

    namespace = f"zo209_{uuid.uuid4().hex[:8]}"
    session.catalog.create_namespace(namespace)
    request.addfinalizer(lambda: _drop_namespace(session, namespace))
    order = (
        SortOrder(
            SortField(
                source_id=1,
                transform=IdentityTransform(),
                direction=SortDirection.DESC,
                null_order=NullOrder.NULLS_LAST,
            )
        )
        if declared
        else SortOrder()
    )
    tbl = session.catalog.create_table(
        f"{namespace}.events", schema=SCHEMA, sort_order=order, properties={"format-version": "2"}
    )
    for i in range(6):
        tbl.append(
            pa.table(
                {
                    "id": pa.array(range(i, 6 * per_file, 6), type=pa.int32()),
                    "category": pa.array(["a"] * per_file, type=pa.string()),
                },
                schema=ARROW,
            )
        )
    options = (
        {
            "host": "localhost",
            "port": env["TRINO_PORT"],
            "catalog": "iceberg",
            "version": env.get("TRINO_VERSION"),
        }
        if engine == "trino"
        else {"remote": f"sc://localhost:{env['SPARK_CONNECT_PORT']}", "catalog": "iceberg"}
    )
    config = TableConfig.from_dict(
        {
            "version": 2,
            "warehouse": env["WAREHOUSE_NAME"],
            "namespaces": {
                namespace: {"tables": {"events": {"ordering": {"mode": "none"}, **block}}}
            },
        }
    )
    report = maintain(
        session,
        table_config=config,
        engine=engine,
        engine_options=options,
        operations=[Operation.COMPACT],
        commit=True,
    )
    (outcome,) = report.outcomes
    assert outcome.exit_code == 0, outcome.detail

    after = session.table(f"{namespace}.events")
    return (
        after.scan().to_arrow()["id"].to_pylist(),
        after.inspect.files().to_pylist(),
        after.sort_order().order_id,
    )


@pytest.mark.parametrize(
    "engine",
    [
        pytest.param("trino", marks=pytest.mark.trino),
        pytest.param("spark", marks=pytest.mark.spark),
    ],
)
def test_mode_none_compacts_in_the_declared_order(engine, env, session, request):
    """#209 on the server engines: ordered by the declared order and stamped
    with its id, through the same table config the local engine reads."""
    if not (trino_up if engine == "trino" else spark_up)(env):
        pytest.skip(f"{engine} not running")
    if engine == "spark":
        pytest.importorskip("pyspark", reason="install zamboni[spark]")

    ids, files, declared = _declared_order_run(engine, env, session, request, declared=True)

    assert len(files) == 1, "nothing was compacted"
    assert ids == list(range(11, -1, -1))
    assert declared != 0
    assert {f["sort_order_id"] for f in files} == {declared}


@pytest.mark.spark
def test_on_spark_mode_none_clusters_across_files_not_only_within_them(env, session, request):
    """What the `sort` strategy adds on Spark. Its binpack already writes each
    task's rows in the declared order and stamps the id -- measured: 6 files of
    every sixth id, a 4000-byte target, gave 12 files each spanning the whole
    range -- so the order inside one file cannot tell the two apart. Sorted,
    the same input gave 18 files over disjoint ranges: a filter on `id` reads
    one of them, not all."""
    if not spark_up(env):
        pytest.skip("spark not running")
    pytest.importorskip("pyspark", reason="install zamboni[spark]")

    _, files, declared = _declared_order_run(
        "spark", env, session, request, declared=True, per_file=2000, target_file_size_bytes=4000
    )

    assert len(files) > 1
    assert {f["sort_order_id"] for f in files} == {declared}
    ranges = sorted(
        (
            int.from_bytes(dict(f["lower_bounds"])[1], "little", signed=True),
            int.from_bytes(dict(f["upper_bounds"])[1], "little", signed=True),
        )
        for f in files
    )
    overlapping = [(a, b) for a, b in itertools.pairwise(ranges) if b[0] <= a[1]]
    assert not overlapping, f"{len(overlapping)} of {len(ranges)} files overlap: {overlapping[:3]}"


@pytest.mark.parametrize(
    "engine",
    [
        pytest.param("trino", marks=pytest.mark.trino),
        pytest.param("spark", marks=pytest.mark.spark),
    ],
)
def test_mode_none_without_a_declared_order_stays_binpack(engine, env, session, request):
    """No error: Spark's `sort` strategy refuses an unsorted table, so the
    maintainer must not ask for it."""
    if not (trino_up if engine == "trino" else spark_up)(env):
        pytest.skip(f"{engine} not running")
    if engine == "spark":
        pytest.importorskip("pyspark", reason="install zamboni[spark]")

    ids, files, declared = _declared_order_run(engine, env, session, request, declared=False)

    assert len(files) == 1, "nothing was compacted"
    assert sorted(ids) == list(range(12))
    assert declared == 0
    assert {f["sort_order_id"] for f in files} <= {None, 0}


@pytest.mark.spark
def test_only_remove_orphans_previews(spark_env, session, spark_table):
    """`can_preview` is per operation because of this asymmetry; here the server
    agrees rather than us asserting it about ourselves."""
    from zamboni.maintainers import Operation, PreviewUnavailable

    maintainer = spark_maintainer(spark_env, session)

    result = maintainer.execute(
        Operation.REMOVE_ORPHANS, spark_table, request=spark_request(), dry_run=True
    )
    assert "dry_run => true" in result.statement

    with pytest.raises(PreviewUnavailable):
        maintainer.execute(Operation.COMPACT, spark_table, request=spark_request(), dry_run=True)


@pytest.mark.spark
def test_remove_orphans_reaches_storage_on_the_servers_own_credentials(
    spark_env, session, spark_table
):
    """The operation that fails alone when the S3A configuration is wrong.

    Every other operation reads and writes through Iceberg FileIO on
    Lakekeeper's vended STS credentials. `remove_orphan_files` lists through
    Hadoop's S3A filesystem, which knows nothing about Iceberg and needs its own
    static keys on the *server* -- a Connect client cannot supply them, because
    `spark.hadoop.*` is read when the server builds its Hadoop configuration.

    A dry run is enough: listing is the part that needs the credentials, and it
    happens before anything is deleted. If S3A is misconfigured this raises
    while the other five operations keep passing, which is exactly the confusing
    symptom the assertion exists to name.
    """
    from zamboni.maintainers import Operation

    result = spark_maintainer(spark_env, session).execute(
        Operation.REMOVE_ORPHANS, spark_table, request=spark_request(), dry_run=True
    )

    assert "remove_orphan_files" in result.statement
    assert session.table(spark_table).scan().to_arrow().num_rows == 12


@pytest.mark.spark
def test_the_expiry_timestamp_is_read_as_the_instant_we_meant(spark_env, session):
    """Why this stack's Spark session is deliberately **not** UTC.

    Zamboni computes `older_than` on the client and sends it as a typed literal.
    Spark reads a bare wall-clock in `spark.sql.session.timeZone`, so on a
    UTC server a literal missing its offset is indistinguishable from a correct
    one -- a UTC dev stack would certify the ZMBNI-1507 bug as working.

    Two assertions, and the second is the one that keeps the first honest: our
    literal must land on the intended instant, *and* the naive form must land on
    a different one. If someone sets this server to UTC, the second assertion
    fails and says why.
    """
    import datetime as dt

    from zamboni.maintainers.spark import _days_ago, _utc_now

    spark = spark_maintainer(spark_env, session).connect()
    zone = spark.conf.get("spark.sql.session.timeZone")
    assert zone != "UTC", (
        f"this server is on {zone}; a UTC session cannot tell a correct "
        "timestamp literal from one missing its offset"
    )

    expected = _utc_now() - dt.timedelta(days=7)
    literal = _days_ago(7)  # TIMESTAMP '... +00:00'
    naive = literal.replace("+00:00", "")

    ours, without_offset = spark.sql(
        f"SELECT unix_timestamp({literal}) AS a, unix_timestamp({naive}) AS b"
    ).collect()[0]

    assert abs(ours - expected.timestamp()) <= 1, "our literal is not the instant we computed"
    assert ours != without_offset, (
        "the offset made no difference, so this test cannot detect its loss"
    )


# -- reclaiming storage the catalog will not sign for (ZMBNI-30) ----------

SIGNING_WAREHOUSE = "zamboni-signed"


@pytest.fixture(scope="module")
def signing_warehouse(env) -> str:
    """A warehouse with `sts-enabled: false`, so Lakekeeper remote-signs.

    Skipped rather than created here: making a warehouse is `bootstrap.py`'s job
    and doing it from a test would leave one behind on a developer's stack.

        cd dev-stack && WAREHOUSE_NAME=zamboni-signed S3_STS_ENABLED=false \
            uv run bootstrap.py
    """
    r = requests.get(
        f"http://localhost:{env['LAKEKEEPER_PORT']}/management/v1/warehouse", timeout=10
    )
    r.raise_for_status()
    for w in r.json().get("warehouses", []):
        if w["name"] == SIGNING_WAREHOUSE:
            if w["storage-profile"].get("sts-enabled"):
                unavailable(f"{SIGNING_WAREHOUSE} has sts-enabled; it cannot test signing")
            return SIGNING_WAREHOUSE
    unavailable(
        f"no {SIGNING_WAREHOUSE} warehouse -- create it with "
        f"WAREHOUSE_NAME={SIGNING_WAREHOUSE} S3_STS_ENABLED=false uv run bootstrap.py"
    )


def signing_session(env, warehouse_name, *, credentials, mode):
    from zamboni.session import CredentialUse, S3Settings

    s3 = None
    if credentials:
        s3 = S3Settings(
            endpoint=f"http://localhost:{env['MINIO_PORT']}",
            access_key_id=env["MINIO_ROOT_USER"],
            secret_access_key=env["MINIO_ROOT_PASSWORD"],
        )
    return CatalogSession.for_lakekeeper(
        uri=f"http://localhost:{env['LAKEKEEPER_PORT']}/catalog",
        warehouse=warehouse_name,
        s3=s3,
        credential_use=CredentialUse(mode),
    )


@pytest.fixture
def signed_table(env, signing_warehouse):
    """A small table on the signing warehouse. Writes work there; reclaim does not."""
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField

    s = signing_session(env, signing_warehouse, credentials=True, mode="always")
    s.catalog.create_namespace_if_not_exists("db")
    name = "db.reclaim_probe"
    with contextlib.suppress(Exception):
        s.catalog.drop_table(name)
    tbl = s.catalog.create_table(
        name,
        schema=Schema(NestedField(1, "id", LongType(), required=False)),
        properties={"format-version": "2"},
    )
    tbl.append(pa.table({"id": pa.array([1, 2, 3], type=pa.int64())}))
    yield name
    with contextlib.suppress(Exception):
        s.catalog.drop_table(name)
    s.close()


def test_the_catalogs_signer_refuses_the_listing_orphan_removal_needs(env, signed_table):
    """The defect this setting exists for, proven against the real signer.

    Writes succeed on a signing warehouse -- only LIST, HEAD and multi-object
    DELETE are refused -- which is why the symptom is `expire` committing and
    freeing nothing rather than anything failing loudly.
    """
    from zamboni.orphans import list_storage, storage_roots

    s = signing_session(env, SIGNING_WAREHOUSE, credentials=True, mode="never")
    try:
        with pytest.raises(Exception) as caught:
            tbl = s.table(signed_table, reclaiming=True)
            list_storage(tbl, storage_roots(tbl))
        assert "sign" in str(caught.value).lower(), (
            f"expected the signer to refuse, got {caught.value!r}"
        )
    finally:
        s.close()


@pytest.mark.parametrize("mode", ["always", "reclaim-only"])
def test_zamboni_lists_that_storage_on_its_own_credentials(env, signed_table, mode):
    """The same call, on the same warehouse, with the storage owner's keys."""
    from zamboni.orphans import list_storage, storage_roots

    s = signing_session(env, SIGNING_WAREHOUSE, credentials=True, mode=mode)
    try:
        tbl = s.table(signed_table, reclaiming=True)
        keys = list_storage(tbl, storage_roots(tbl))
        assert keys, "the storage owner's credentials listed nothing"
        assert type(tbl.io).__name__ == "PyArrowFileIO"
    finally:
        s.close()


def test_reclaim_without_credentials_refuses_rather_than_half_running(env, signed_table):
    from zamboni.session import StorageCredentialsRequired

    s = signing_session(env, SIGNING_WAREHOUSE, credentials=False, mode="always")
    try:
        with pytest.raises(StorageCredentialsRequired, match="ZAMBONI_S3_ACCESS_KEY_ID"):
            s.table(signed_table, reclaiming=True)
    finally:
        s.close()


def test_the_safety_checks_are_still_in_force_on_our_own_credentials(env, signed_table):
    """Owning the storage changes who authenticates, not what is allowed to be
    deleted. A dry run must still delete nothing and still report."""
    from zamboni.orphans import OrphanCleaner

    s = signing_session(env, SIGNING_WAREHOUSE, credentials=True, mode="always")
    try:
        tbl = s.table(signed_table, reclaiming=True)
        before = set(_storage_keys(tbl))
        result = OrphanCleaner(older_than_days=3, dry_run=True).run(tbl)

        assert result.dry_run, "the result must say it was a preview"
        assert set(_storage_keys(s.table(signed_table, reclaiming=True))) == before, (
            "a dry run deleted something"
        )
        # The age guard is the check that matters here: everything was written
        # seconds ago, so nothing is old enough to be an orphan yet.
        assert result.deleted == 0, f"the age guard let {result.deleted} fresh file(s) through"
    finally:
        s.close()


def _storage_keys(tbl):
    from zamboni.orphans import list_storage, storage_roots

    return list_storage(tbl, storage_roots(tbl))


# -- Lakekeeper's own events (#182) ---------------------------------------

#: The subject the lakekeeper service publishes on (dev-stack/docker-compose.yaml).
LAKEKEEPER_SUBJECT = "lakekeeper.events"
#: tests/test_events.py's fixture, captured from this stack.
LAKEKEEPER_FIXTURE = (
    Path(__file__).resolve().parent / "fixtures" / "lakekeeper-0.13.1-updateTable.json"
)


@pytest.fixture
def lakekeeper_nats(env) -> str:
    if any(os.environ.get(var) for var in OVERRIDES.values()):
        pytest.skip("only the dev stack's Lakekeeper is configured to publish to its NATS")
    return f"nats://127.0.0.1:{env['NATS_PORT']}"


def test_lakekeeper_publishes_one_update_table_per_commit_in_the_captured_shape(
    session, lakekeeper_nats, request
):
    """What the event docs say about Lakekeeper's events, against live ones:
    structured-mode CloudEvents 1.0, a camelCase `updateTable` per commit
    carrying that commit's snapshot, and a fresh UUIDv7 id per event. The
    attribute set must equal the captured fixture's, so an upgrade that adds,
    drops or renames one fails here -- recapture the fixture and recheck the
    docs (docs/event-driven-maintenance.md §5) when it does."""
    import asyncio
    import json

    import nats
    import nats.errors

    namespace = f"zt_{uuid.uuid4().hex[:8]}"

    def write() -> list[int]:
        """Each commit's snapshot, in commit order -- read after each append,
        not from `metadata.snapshots`, which Lakekeeper returns in a different
        order on every load."""
        session.catalog.create_namespace(namespace)
        request.addfinalizer(lambda: _drop_namespace(session, namespace))
        tbl = session.catalog.create_table(f"{namespace}.events", schema=SCHEMA)
        committed = []
        for i in range(2):
            tbl.append(
                pa.table(
                    {"id": pa.array([i], type=pa.int32()), "category": pa.array(["a"])},
                    schema=ARROW,
                )
            )
            committed.append(tbl.metadata.current_snapshot_id)
        return committed

    async def capture() -> tuple[list[int], list[dict]]:
        client = await nats.connect(lakekeeper_nats)
        try:
            subscription = await client.subscribe(LAKEKEEPER_SUBJECT)
            await client.flush()
            snapshots = await asyncio.to_thread(write)
            events: list[dict] = []
            with contextlib.suppress(nats.errors.TimeoutError):
                while len(events) < 3:
                    doc = json.loads((await subscription.next_msg(timeout=5)).data)
                    if doc.get("namespace") == namespace:
                        events.append(doc)
            return snapshots, events
        finally:
            await client.close()

    snapshots, events = asyncio.run(capture())

    assert [e["type"] for e in events] == ["createTable", "updateTable", "updateTable"], (
        f"none at all on {LAKEKEEPER_SUBJECT} means Lakekeeper is not publishing there: "
        "check LAKEKEEPER__NATS_TOPIC on the lakekeeper service"
    )
    updates = events[1:]
    assert [
        u["snapshot"]["snapshot-id"]
        for e in updates
        for u in e["data"]["updates"]
        if u["action"] == "add-snapshot"
    ] == snapshots, (
        "one updateTable per commit, each carrying the snapshot it added, in commit order: "
        "commit_tables_inner awaits the event's enqueue before it responds, and one task "
        "drains that queue"
    )
    captured = json.loads(LAKEKEEPER_FIXTURE.read_text())
    for e in updates:
        assert set(e) == set(captured), "Lakekeeper's event attributes changed"
        assert (e["specversion"], e["datacontenttype"]) == ("1.0", "application/json")
        assert (e["num-events"], e["sequence-number"]) == (1, 0)
    ids = [uuid.UUID(e["id"]) for e in events]
    assert {i.version for i in ids} == {7}
    assert len(set(ids)) == len(ids)


# -- the watermark on a catalog that reorders snapshots (#192) -------------


def test_the_watermark_and_changed_set_hold_on_every_load(session, table):
    """Lakekeeper lists `metadata.snapshots` in a different order on every load.

    Read by position, this table -- compacted, then written twice -- was
    reported 0 to 7 writes behind over 50 loads, and at 0 a run skipped it as
    unchanged. The unit tests reorder the list by hand
    (tests/test_health.py, tests/test_changed.py); this is the catalog doing it.

    The first assertion is about Lakekeeper, not Zamboni: if a release starts
    keeping commit order, this test can no longer catch the bug, and says so
    rather than passing for the wrong reason.
    """
    from zamboni.changed import changed_partitions
    from zamboni.health import maintenance_watermark

    TableCompactor(session, table, CompactionConfig()).execute()
    for category in ("c", "d"):
        session.table(table).append(
            pa.table(
                {"id": pa.array([100], type=pa.int32()), "category": pa.array([category])},
                schema=ARROW,
            )
        )

    loads = [session.table(table) for _ in range(20)]

    orders = {tuple(s.snapshot_id for s in t.metadata.snapshots) for t in loads}
    assert len(orders) > 1, (
        "Lakekeeper listed the snapshots in one order on 20 loads, so this test no "
        "longer exercises a reordering catalog; tests/test_health.py still does"
    )
    for tbl in loads:
        mark = maintenance_watermark(tbl)
        assert (mark.maintained, mark.snapshots_since) == (True, 2), (
            "two appends since the compaction, whatever order the catalog listed them in"
        )
        changed = changed_partitions(tbl)
        assert changed.paths == frozenset({"category=c", "category=d"})
        assert changed.snapshots == 2


# -- the PostgreSQL reference claim store (#167) ----------------------------------
#
# docs/maintenance-runtime.md §6.1's schema and statements, read from the
# document, against the stack's own Postgres: the same conformance suite
# `LocalClaimStore` passes in tests/test_claims.py. Each test gets a schema of
# its own and drops it, so Lakekeeper's tables in the same database are never
# touched.


@pytest.fixture
def postgres_schemas():
    """``(conninfo, new_schema)``: the stack's Postgres, and a schema of the
    caller's own per call, dropped after the test."""
    from .claims_postgres import psycopg

    values = stack_env() or {}
    keys = ("POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")
    if not all(values.get(k) for k in keys):
        unavailable(f"no Postgres settings in {ENV_FILE}")
    conninfo = (
        f"host=localhost port={values['POSTGRES_PORT']} dbname={values['POSTGRES_DB']} "
        f"user={values['POSTGRES_USER']} password={values['POSTGRES_PASSWORD']} connect_timeout=3"
    )
    try:
        psycopg.connect(conninfo).close()
    except psycopg.OperationalError as exc:
        unavailable(f"the dev stack's Postgres is not reachable: {exc}")

    schemas: list[str] = []

    def new_schema(prefix: str) -> str:
        schema = f"{prefix}_{uuid.uuid4().hex[:12]}"
        with psycopg.connect(conninfo, autocommit=True) as conn:
            conn.execute(f"CREATE SCHEMA {schema}")
        schemas.append(schema)
        return schema

    try:
        yield conninfo, new_schema
    finally:
        with psycopg.connect(conninfo, autocommit=True) as conn:
            for schema in schemas:
                conn.execute(f"DROP SCHEMA {schema} CASCADE")


@pytest.fixture
def claim_store(postgres_schemas):
    from zamboni.conformance import ClaimStoreHarness

    from .claims_postgres import PostgresClaimStore

    conninfo, new_schema = postgres_schemas

    def make_store() -> PostgresClaimStore:
        store = PostgresClaimStore(conninfo, new_schema("zamboni_claims"))
        store.create_schema()
        return store

    return ClaimStoreHarness(make_store=make_store, now=lambda store: store.now())


def _claim_store_checks():
    from zamboni.conformance import CLAIM_STORE_CHECKS

    return CLAIM_STORE_CHECKS


@pytest.mark.parametrize("check", _claim_store_checks(), ids=lambda c: c.__name__)
def test_the_postgres_reference_claim_store_passes(claim_store, check):
    check(claim_store)


# -- the PostgreSQL reference request table and state rows (#168) ---------------------
#
# docs/maintenance-runtime.md §9.2's schemas and statements, read from the
# document by tests/requests_postgres.py: the request-source checks
# `LocalRequests` passes in tests/test_requests.py, then two runtimes reading
# one request table.


def _request_source_checks():
    from zamboni.conformance import REQUEST_SOURCE_CHECKS

    return REQUEST_SOURCE_CHECKS


@pytest.mark.parametrize("check", _request_source_checks(), ids=lambda c: c.__name__)
def test_the_postgres_request_table_passes(postgres_schemas, check):
    from zamboni.conformance import RequestSourceHarness

    from .requests_postgres import PostgresRequests

    conninfo, new_schema = postgres_schemas

    def make_table() -> PostgresRequests:
        table = PostgresRequests(conninfo, new_schema("zamboni_requests"))
        table.create_schema()
        return table

    check(RequestSourceHarness(make_table=make_table))


def test_two_replicas_offer_each_request_once(postgres_schemas, tmp_path):
    """§9.2 and §9.3 together: two runtimes, as two maintenance replicas, read
    one request table while a web tier writes to it. Every request is offered
    by exactly one of them and marked ``offered``; each runtime's observer
    writes the state rows a dashboard reads."""
    import time
    from datetime import timedelta

    from zamboni.observe import handed_off
    from zamboni.pool import ItemResult, PoolSize, WorkerConfig
    from zamboni.requests import OFFERED
    from zamboni.runtime import MaintenanceRuntime, StaticFleet, start_in_thread
    from zamboni.scheduler import MANUAL

    from .claims_postgres import psycopg
    from .requests_postgres import PostgresRequests, PostgresStateRows
    from .test_priorities import TABLES, wide_fleet
    from .test_runtime import QUIET

    conninfo, new_schema = postgres_schemas
    schema = new_schema("zamboni_app")
    table = PostgresRequests(conninfo, schema)
    table.create_schema()
    wanted = [f"raw.{t}" for t in TABLES[:40]]

    class Pool:
        def __init__(self, size, config) -> None:
            self.ran: list[str] = []

        async def run(self, item):
            self.ran.append(item.table)
            return ItemResult(item, 0, {"exit_code": 0, "table": item.table}, "", None, 0.0)

        def kill(self) -> None:
            pass

        async def close(self) -> None:
            pass

    offered: list[tuple[str, str]] = []
    pools: list[Pool] = []
    handles = []
    for n in range(2):

        class Offers:
            def offered(self, receipt, n=n) -> None:
                offered.extend((f"replica-{n}", t) for t in receipt.queued + receipt.coalesced)

        rows = PostgresStateRows(conninfo, schema)
        if n == 0:
            rows.create_schema()
        runtime = MaintenanceRuntime(
            fleet=StaticFleet(wide_fleet()),
            pool=PoolSize(1, 1, "test"),
            worker=WorkerConfig(workdir=tmp_path),
            clock=lambda: QUIET,
            requests=[table.source(f"replica-{n}")],
            observers=[Offers(), handed_off(rows, name=f"state rows {n}")],
            pool_factory=lambda size, config: pools.append(Pool(size, config)) or pools[-1],
        )
        rows.attach(runtime)
        handles.append(start_in_thread(runtime))
    try:
        ids = []
        for start in range(0, len(wanted), 10):  # a web tier, in waves
            ids += [table.submit("acme", [t], reason=MANUAL) for t in wanted[start : start + 10]]
            time.sleep(0.05)
        deadline = time.monotonic() + 60
        while not all(table.outcome(i) for i in ids):
            assert time.monotonic() < deadline, "requests left unhandled"
            time.sleep(0.05)
        while sum(len(p.ran) for p in pools) < len(wanted):
            assert time.monotonic() < deadline, "offered tables never ran"
            time.sleep(0.05)
    finally:
        for handle in handles:
            assert handle.stop(grace=timedelta(seconds=10))

    assert {table.outcome(i) for i in ids} == {OFFERED}
    assert sorted(t for _, t in offered) == sorted(wanted), "each request offered exactly once"
    assert {replica for replica, _ in offered} == {"replica-0", "replica-1"}, (
        "both replicas took requests, so they contended for the table"
    )
    assert sorted(t for p in pools for t in p.ran) == sorted(wanted)
    with psycopg.connect(conninfo, options=f"-c search_path={schema}") as conn:
        phases = dict(conn.execute("SELECT holder, phase FROM zamboni_runtime").fetchall())
        runs = conn.execute("SELECT table_identifier, record->>'table' FROM zamboni_run").fetchall()
    assert phases == {h.runtime.holder: "stopped" for h in handles}
    assert sorted(t for t, _ in runs) == sorted(wanted)
    assert all(t == recorded for t, recorded in runs), "the run record is stored as jsonb"
