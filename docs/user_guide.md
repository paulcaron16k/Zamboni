# User guide

Iceberg tables need maintenance. Writers create snapshots and never clean up
after themselves; streaming ingest leaves small files; failed jobs leave files
nothing references. None of that is a bug — it is the cost of the optimistic
concurrency that lets many writers share a table safely. Somebody has to sweep.

Zamboni sweeps. What makes it unusual is that it can do most of the job with
**no query engine at all**: no Trino, no Spark, no JVM, no cluster. It can also
drive Trino or Spark when you have one, through the same configuration file and
the same commands.

This guide covers four ways to run it. Pick one:

| You are | Read |
|---|---|
| Embedding maintenance in a Python service, probably across many customer warehouses | [Mode 1: the Python API](#mode-1-the-python-api) |
| One machine, a crontab, and tables you want to stop worrying about | [Mode 2: cron and the CLI](#mode-2-cron-and-the-cli) |
| Already running Trino, or willing to start one for the night | [Mode 3: Trino from cron](#mode-3-trino-from-cron) |
| Already running Spark, or you need Z-order at cluster scale | [Mode 4: Spark from cron](#mode-4-spark-from-cron) |

Before any of them, [Secrets](#secrets) — the four shapes leak in different
places, and getting it right in one does not get it right in another.

Two audiences run through all of it. **Administrators** operating production
warehouses will care about secrets handling, per-customer isolation, exit codes
and the memory ceiling. **Home gamers** — one warehouse, a NAS or a cheap VPS,
no cluster and no wish for one — want a single cron line that is safe to leave
alone. Both are first-class here; where the advice differs, it says so.

---

## Where it runs

| Platform | Support | What that rests on |
|---|---|---|
| **Linux** | Supported and tested | CI's `test` job, Python 3.11–3.13 |
| **macOS** | Supported and tested, `serve` included -- a Mac mini is a home-lab target | CI's `test-macos` job (#235) |
| **Windows under WSL** | Expected to work | WSL is Linux; not run by CI |
| **Native Windows** | Not claimed, not tested | Statically checked only (#236): `mypy --platform win32` in CI, paths through `pathlib`, every text file opened as UTF-8 |

What native Windows would do differently, by design rather than by test:
`zamboni config-reload` refuses (there is no SIGHUP; `serve` still reloads the
fleet file by polling); the mode-600 rule for `.env` and a secret-holding
profile is skipped with a warning, because Windows reports every file as
readable by group and other and access there is an ACL; and `serve`'s
single-instance lock uses `msvcrt` instead of `flock`.

## What each engine can actually do

The most important decision is which engine performs the work, and it is mostly
decided by one row of this table.

| Capability | `local` | `trino` | `spark` |
|---|---|---|---|
| **Z-order clustering** | **yes** | **no** | **yes** |
| Compaction (small files → target size) | yes | yes | yes |
| Sort by declared columns | yes | leading column only¹ | yes |
| Control output file size | yes | **no**² | yes |
| Partition evolution (day → month for old data) | **yes** | no | no |
| Snapshot expiry | yes | yes³ | yes³ |
| Orphan-file removal | yes⁴ | yes⁵ | yes⁵ ⁶ |
| Dangling-delete removal | yes⁷ | **no**⁸ | yes¹³ |
| Compact a table carrying equality deletes | yes¹¹ | yes | yes¹² |
| Manifest rewriting | yes | yes⁹ | yes |
| Metadata retention properties | yes | yes¹⁰ | yes |
| Preview before committing (no `--yes`) | **every operation** | none | orphans and dangling deletes |
| Needs a JVM | no | server-side | server-side |
| Needs a cluster | no | yes | yes |

¹ Trino sorts by identity transforms only, and stamps `sort_order_id=unsorted`
when it skips any. ² `file_size_threshold` chooses which files to merge; there
is no output-size control. ³ No `max_ref_age_days`, so the spec's retention step
2 is unavailable. ⁴ Needs a bucket listing, which a remote-signing warehouse
refuses. ⁵ Minimum retention floors apply: Trino's is configurable and defaults
to 7 days, Spark's 24 hours is hard-coded. ⁶ Lists through Hadoop S3A, so it
needs its own credentials — see [Mode 4](#mode-4-spark-from-cron). ⁷ Splits a partially
dangling delete manifest (#9); until then it dropped whole delete manifests only. ⁸ No procedure and no side effect achieves it; run this
one elsewhere. ⁹ No size control. ¹⁰ Translated to Trino's own property names.
¹¹ On the maintenance fork this repository pins, which applies them on read
(#11); compaction, then `remove-dangling-deletes`, clears their files on every
table (`test_the_local_maintenance_line_applies_and_clears_equality_deletes`).
Stock PyIceberg refuses them in scan planning, so there the table is refused
(exit 3) rather than compacted into one that resurrects deleted rows. ¹² Applies them, and removes the delete files
except on a table whose only partition spec is unpartitioned, where Iceberg's
dangling-delete removal skips the table. Zamboni's own `remove-dangling-deletes`,
which runs after compaction, removes them there (#305). `zamboni serve`'s
pressure check therefore offers such a table to Trino always, and to Spark
always where the installed PyIceberg can run that removal (#300, #301, #305),
and to the local engine wherever it reads equality deletes (¹¹, #11).
Measured on the dev stack (`test_trino_compaction_applies_equality_deletes`,
`test_spark_compaction_applies_equality_deletes`,
`test_spark_maintenance_clears_equality_deletes`). ¹³ Compaction drops
dangling deletes per file as it rewrites; the operation itself is Zamboni's
own removal through PyIceberg, run after it, as on the local engine⁷ (#305).

`zamboni engines` prints this from the code, with the reason attached to every
limitation. **When this table and that command disagree, the command is right** —
the table above is written by hand and the command is not:

```console
$ zamboni engines
  engine: trino
  compact                  partial      cannot preview
      - no Z-order. Verified against the connector source: zero occurrences of
        zorder/z-order/morton/interleave in all 474 files, and no open issue
        proposing it. Only the leading sort column gets file skipping, so a
        filter on any other column reads every file in every surviving partition
  ...
  layout: sort
  equality deletes: applied by compaction, which removes their files
```

That `layout:` line is what `zamboni table-config summary` consults when it
warns you that a Z-order you just configured will do nothing on the engine you
chose. Nothing about that warning is written twice.

### Reading the table if you are a home gamer

**Z-order is the row that matters, and `local` has it.** If your queries filter
on more than one column — `WHERE customer = ? AND day = ?` — Z-order is what
lets Iceberg skip files instead of reading the partition. A single-column sort
helps the first column and does nothing for the second. Trino, the engine you
might have assumed was the serious choice, cannot do this at all.

So the honest summary for a small deployment is: **run `local`.** You get every
operation, Z-order, partition evolution, and a preview of every single one
before it touches anything. You give up throughput, which you do not have a
cluster to spend anyway. The one thing to understand before trusting it
unattended is memory — see [the local engine's limits](#the-local-engines-limits).

### Reading the table if you are an administrator

`local` is not merely the fallback. It is the only engine with partition
evolution, the only one that previews every operation, and one of two with
Z-order. Its ceiling is memory, and that ceiling is measured below rather than
asserted.

Trino's gap is real and structural: no Z-order, no dangling-delete removal, no
output-size control. Spark is the most capable engine but the most expensive to
operate. A mixed deployment is legitimate and expected — compaction on Spark,
partition evolution on `local` — because every engine reads the same
`table-config.json`.

---

## The configuration file

All four modes share one file. `table-config.json` says what each table's
layout should be and what maintenance may do to it. It is the same idea as
ice-keeper's table properties, with one deliberate difference: it lives in a
file you can review, diff and put under version control, rather than in the
tables themselves.

Three commands manage it:

```bash
zamboni table-config generate -o table-config.json     # describe the catalog as it is today
zamboni table-config summary table-config.json         # what would this do, including defaults
zamboni table-config validate table-config.json        # does it parse and mean something
```

`generate` is deliberately **descriptive, not aspirational**: it writes out each
table's *current* partition spec with default retention, so the first run
against it changes nothing but file sizes. Edit it to say what you want, then
diff.

`summary` is the one to run before a cron job goes live. `validate` says the
file parses; `summary` says what it will *do*, and marks every value you did not
write:

```console
$ zamboni table-config summary table-config.json
acme.events
  layout     partition [ts:day], ordering zorder
             zorder columns customer_id, event_type  -- local and spark only; trino cannot do this
  expire     on, keep 7 day(s), minimum 2 snapshot(s)
  orphans    on, files older than 3 (default) day(s) -- this deletes storage; the guard is what
             stands between it and a live write
  dangling   on
  manifests  on
  metadata   keep 3 previous version(s), delete after commit True
  evolution  day->month after 90d  -- local engine only
```

Note what it tells you that the file does not: which values are defaults, that
the Z-order you configured will be silently skipped on Trino, and that
`evolution` only happens on `local`. The full schema is in
[table-config.md](table-config.md).

## Secrets

One page, because the four deployment shapes below leak in different places and
getting it right in one does not get it right in another.

**The rule everywhere:** non-secret configuration in `zamboni.yml`, credentials
supplied by whatever already manages secrets on that platform, and **never on a
command line**. Secrets must be environment variables or in a .env file.

```
zamboni.yml     catalog URI, warehouse, engine, which operations run   → commit this
.env            tokens, S3 keys                                        → chmod 600, never commit
```

### Secrets managers: none needed, and none built in

Zamboni has **no code** for Infisical, OpenBAO, HashiCorp Vault, External
Secrets Operator (ESO), or SOPS — no client, no dependency, no plugin. It does
not need any, because every one of those tools delivers secrets the two ways
Zamboni already reads them: as environment variables, or as a file.

| Your tool does this | Zamboni sees | Works today |
|---|---|---|
| `infisical run -- zamboni ...` | injected environment | yes |
| `sops exec-env secrets.enc.env 'zamboni ...'` | injected environment | yes |
| ESO syncs a Secret, pod takes it via `envFrom` | injected environment | yes |
| `bao agent` renders a template to `.env` | a dotenv file | yes — **see the mode below** |
| `bao kv get -field=token ... > .env` in a wrapper | a dotenv file | yes — same |

Nothing about that is a workaround. The `ZAMBONI_*` prefix is what makes it
safe: Zamboni reads only its own variables, so injecting a whole vault of them
into the process changes nothing else.

**The one thing that will bite you** is the file mode. A rendered `.env` must
not be readable by group or other, or the run stops:

```console
zamboni: error: /srv/zamboni/.env is readable by group or other (mode 640) and
holds credentials. Fix it and re-run:
    chmod 600 /srv/zamboni/.env
```

Template renderers do not default to 600. Vault and OpenBAO Agent take a `perms`
option in the `template` stanza — set it to `"0600"`. A shell wrapper should
`install -m 600 /dev/null "$f"` before writing, or `umask 077` first;
`sops -d > .env` inherits your umask and is usually 0644.

Injecting the environment avoids the question entirely, which is a reason to
prefer it where the tool offers both.

### There is no flag for a secret

**Anything on a command line is readable by every local user** — from `ps aux`,
from `/proc/<pid>/cmdline` — for as long as the process runs, and it stays in
your shell history afterwards. Verified, not assumed: a token passed that way
was read straight back out of `/proc`.

So `--token`, `--credential` and `--s3-secret-access-key` **were removed**. They
still parse, only to tell you where the value goes now:

```console
$ zamboni compact acme.events --token "$TOKEN"
zamboni compact: error: --token was removed: a secret on the command line is
readable by any local user from `ps` or /proc/<pid>/cmdline, and your shell
history keeps it. Set ZAMBONI_TOKEN in the environment or in a .env file
(mode 600) instead -- see docs/user_guide.md#secrets.
```

### An HTTPS catalog with a private CA

A catalog behind a certificate the system trust store does not know about —
an on-prem Lakekeeper with a private CA, or a self-signed certificate — needs
that CA named:

```bash
zamboni maintenance --ssl-ca-bundle /etc/ssl/certs/internal-ca.pem   # trust it
export ZAMBONI_SSL_CA_BUNDLE=/etc/ssl/certs/internal-ca.pem          # or in .env
```

Both may also live in the profile, where a CA bundle path arguably belongs —
it is a path to a *public* certificate, so this block does not make
`zamboni.yml` a credential file:

```yaml
ssl:
  ca_bundle: /etc/ssl/certs/internal-ca.pem
  insecure: false
```

Resolution is the ordinary one: a flag, then a `ZAMBONI_*` variable, then the
profile.

`--ssl-insecure` (`ZAMBONI_SSL_INSECURE=true`) skips verification instead. It is
a development escape hatch, not a deployment setting: it disables the check that
the catalog is who it says it is, on the connection that carries your catalog
token. `--no-ssl-insecure` turns it back off for a single run, so a deployment
that sets the variable can still be overridden from the command line.

Both apply to the **catalog connection only**. The object store is reached by
PyIceberg's FileIO, which takes no TLS setting of its own — its trust comes from
the container's trust store, or from `AWS_CA_BUNDLE` for the S3 path. If the
catalog verifies and the object store does not, that is where to look.

### Where a secret may live

Three places, and the ordinary precedence decides: a **flag**, then a
**`ZAMBONI_*` variable** (which `--env` / `.env` is loaded into), then
**`zamboni.yml`**.

The profile used to be defined as everything that is *not* a secret, and that
rule assumed it is committed — the common case, and not the only one. A
Kubernetes Secret mounts as a *file*, so a profile projected from one is exactly
as protected as an environment variable, and splitting a single deployment's
configuration across two mechanisms buys nothing. Forcing the split has a cost
too: an operator who cannot put a credential where the rest of the configuration
lives tends to move the rest of the configuration to where the credential is,
and `.env` quietly becomes the profile.

So a secret in `zamboni.yml` is allowed, and **the file is then treated as what
it has become**:

```yaml
uri: https://catalog.internal/catalog
warehouse: acme
credential: client-id:client-secret     # or `token:` for a bearer
storage:
  gcs:
    token: google_default               # or a key-file path
```

The moment any of those is present, the profile is a credential file and gets
the same mode rule `.env` has always had — readable by group or other is a
**hard error**, not a warning, for the same reason: a warning on a nightly cron
job is a line in a log nobody opens.

```
zamboni.yml holds credentials and is readable by group or other (mode 644).
Fix it and re-run:
    chmod 600 zamboni.yml
Or move the secret to .env or the environment, and keep this file committable.
```

A profile with no secrets in it is unaffected and stays world-readable, because
checking every profile would break every deployment that has one in order to
protect a file with nothing in it.

Two details worth knowing. `storage.s3.access_key_id` does **not** count as a
secret — a key id is an identifier, which is the same judgement that keeps
`--s3-access-key-id` as a flag. `storage.gcs.token` does count, even though it
usually holds a key-file path or `google_default`: deciding per value would make
a file a credential file on Tuesday and not on Wednesday, and being wrong the
safe way costs one `chmod`.

**Not in a URL.** A catalog `uri` with credentials written into it
(`https://user:password@catalog/...`) is refused at load, whether it comes
from `zamboni.yml`, `ZAMBONI_URI` or `--uri`, and so is the fleet file's
warehouse `uri` and a NATS server URL. A credential in a URL is outside the
mode rule, which matches key names, and gets printed wherever the URL is shown.
For the catalog it also never authenticated: PyIceberg's REST client does not
send URL userinfo. Use `credential` or `token` instead (#211).

### Removed flags

Every secret that once had a flag arrives through the environment instead:

| Instead of | Set |
|---|---|
| `--token` | `ZAMBONI_TOKEN` |
| `--credential` | `ZAMBONI_CREDENTIAL` |
| `--s3-secret-access-key` | `ZAMBONI_S3_SECRET_ACCESS_KEY` |

`--s3-access-key-id` is deliberately **kept**: a key id is an identifier, not a
secret, and removing it alongside would be applying the rule by rote rather than
for its reason.

The GCS and Azure credentials never had a flag to remove — they arrived after
this rule and were written to it, so they are environment-only from the start:

| Provider | Secret | Not a secret |
|---|---|---|
| GCS | `ZAMBONI_GCS_TOKEN`, when it holds a raw token | the same variable holding a key-file *path* or `google_default`, and `ZAMBONI_GCS_PROJECT_ID` / `ZAMBONI_GCS_SERVICE_HOST` |
| Azure | `ZAMBONI_AZURE_CONNECTION_STRING`, `ZAMBONI_AZURE_ACCOUNT_KEY`, `ZAMBONI_AZURE_SAS_TOKEN`, `ZAMBONI_AZURE_CLIENT_SECRET` | `ZAMBONI_AZURE_ACCOUNT_NAME`, `ZAMBONI_AZURE_CLIENT_ID`, `ZAMBONI_AZURE_TENANT_ID` |

`ZAMBONI_GCS_TOKEN` is the one variable that is a secret or not depending on its
value, which is why it is treated as one throughout: `GCSSettings.__repr__`
prints a path and `google_default` but redacts anything else. On GKE prefer
`google_default` — Workload Identity supplies the credential, so no secret
reaches the environment and nothing needs rotating.

### Every variable is prefixed `ZAMBONI_`

Without exception, and that is load-bearing rather than tidy. It makes "is this
variable ours?" answerable without a list, which is what lets the rules below
work.

### Reduce the number of secrets first

Before deciding how to store them, arrange to need fewer. With a
credential-vending catalog (Lakekeeper with `sts-enabled: true`), **the only
secret Zamboni needs is the catalog token** — S3 credentials are vended per
table, per run, and never stored. That is one revocable secret instead of a set
of long-lived object-store keys, and it is worth configuring deliberately.

The exception is Spark's `remove-orphans`, which lists through Hadoop S3A and
needs static keys **on the Spark server** — see
[Mode 4](#mode-4-spark-from-cron). Zamboni cannot supply them and cannot see
them.

### 1. Cron and the CLI → a `.env` file, mode 600

Cron gives a job almost no environment, which is exactly why the dotenv file
exists. A crontab is the wrong place: it is world-readable on many systems and
gets committed by accident.

```bash
install -m 600 /dev/null /srv/zamboni/.env
cat >> /srv/zamboni/.env <<'EOF'
ZAMBONI_TOKEN=...
EOF
```

On native Windows the mode cannot be checked and is not: restrict the file
with an ACL instead ([Where it runs](#where-it-runs)).

Zamboni looks for `--env`, then `./.env`, then `$ZAMBONI_ROOT/.env` -- the same
order as the profile, so the fleet-wide layout in
[devops.md](devops.md) works from any working directory. Finding none is fine: a
container or systemd unit injecting secrets properly needs no file at all.

Three rules apply to the one it finds:

**1. It must not be readable by group or other, or the run stops.**

```console
zamboni: error: /srv/zamboni/.env is readable by group or other (mode 644) and
holds credentials. Fix it and re-run:
    chmod 600 /srv/zamboni/.env
```

A hard error rather than a warning, deliberately: a warning on a nightly cron
job is a line in a log nobody opens. The check is "no group or other access",
so `0400` is fine — it is stricter, and refusing a read-only credential file for
being too safe would be an odd thing to do.

**2. Only `ZAMBONI_*` entries are read.** A `.env` in a working directory is
very often shared with docker compose, a framework, or another tool. Loading all
of it would mean Zamboni silently altering the environment of everything
downstream of it, so it reads its own keys and leaves the rest alone.

**3. A discovered file with no `ZAMBONI_*` entries is treated as not ours** and
ignored entirely, permissions included. It is somebody else's `.env` that
happens to share a directory; neither reading it nor complaining about its mode
is our business. Name that same file with `--env` and it is an error instead —
you meant *that* file, and it is the wrong one:

```console
zamboni: error: --env .env: no ZAMBONI_* variables. Every variable this tool
reads is prefixed ZAMBONI_; check the file, or drop the flag to use the
environment as it stands.
```

Real environment variables beat the file, deliberately: a systemd unit or
container that injects secrets properly should not be overridden by a stale
`.env` somebody left in the working directory. So `LoadCredential=` or
`EnvironmentFile=` under systemd works and needs no dotenv file at all.

### 2. In-app, calling the Python API → the caller passes them

Nothing is read from a file implicitly. `CatalogSession.for_lakekeeper` takes
`token=` / `credential=` as arguments, so the secret comes from wherever your
application already gets secrets — a vault client, a mounted file, the
environment — and Zamboni never decides.

```python
session = CatalogSession.for_lakekeeper(
    uri=settings.catalog_uri,
    warehouse=warehouse,
    token=vault.read(f"zamboni/{warehouse}").token,   # your secret manager
)
```

If your application already builds its own PyIceberg catalog, and holds its own
object-store credentials, wrap it with `from_catalog` and pass them as
`storage=`. It configures DuckDB exactly as `for_lakekeeper` does:

```python
session = CatalogSession.from_catalog(
    catalog,                                          # your configured catalog
    storage=S3Settings(endpoint=..., access_key_id=..., secret_access_key=...),
    threads=2,
    memory_limit_bytes=2 * 1024**3,
)
```

Don't construct `CatalogSession(...)` directly around a `duckdb.connect()` of
your own. The session does not configure a connection it is handed, so that
connection takes a thread per core and DuckDB's own memory default, whatever
the session's `threads` and `memory_limit_bytes` fields say.
`test_from_catalog_with_storage_still_configures_duckdb` reads both settings
back from DuckDB.

Two things worth knowing:

- **`S3Settings` redacts its secret in `repr()`.** A frozen dataclass otherwise
  prints every field, so the key would appear in any traceback rendered with
  locals, any `logger.debug("%s", settings)`, and any error aggregator. The key
  *id* is kept, because that is what you need when the answer is "wrong
  credentials".
- **Nothing in Zamboni logs a credential**, at any verbosity. If you wrap it in
  your own logging, do not log the session or the catalog properties —
  `as_properties()` necessarily contains the secret, because that is what gets
  sent.

For the multi-warehouse loop, keep one secret per warehouse rather than one
shared one — see [Mode 1](#mode-1-the-python-api). A shared token means a
compromise of any tenant's credentials is a compromise of all of them.

### 3. In-app, shelling out to the CLI → `env=`, never the argument list

If your application runs `zamboni` as a subprocess, pass credentials through the
child's environment. **Do not build them into the command.**

```python
import os, subprocess

# Right: the secret is in the environment, which /proc/<pid>/cmdline does not show.
subprocess.run(
    ["zamboni", "maintenance", "--warehouse", warehouse, "--yes"],
    env={
        **os.environ,
        "ZAMBONI_URI": catalog_uri,
        "ZAMBONI_TOKEN": token,
    },
    check=True,
)

# There is no --token to get wrong any more; it exits 2 and says to use the
# environment. Before it was removed, this was readable by every local user.
```

Prefer a list argument to `subprocess.run` over `shell=True`. With a shell, the
command string is what gets executed and quoting mistakes become injection.

Note that `/proc/<pid>/environ` is readable by the *process owner*, so this
protects against other users rather than against someone who is already you.
That is the boundary that matters here; if it is not, the answer is a secrets
manager the child fetches from itself, not a different flag.

### 4. Airflow → Connections or a secrets backend, injected as env

Do **not** template a secret into a `BashOperator` command. Templated values are
rendered into the task's command line and into the Airflow UI's rendered-fields
view, and they land in the task log.

```python
# Right: the secret stays in Airflow's secrets backend and arrives as env.
BashOperator(
    task_id="maintain_acme",
    bash_command="cd /srv/zamboni && zamboni maintenance --warehouse acme --yes",
    env={
        "ZAMBONI_URI": "{{ conn.zamboni_catalog.host }}",
        "ZAMBONI_TOKEN": "{{ conn.zamboni_catalog.password }}",
    },
    append_env=True,
)

# Wrong, and now impossible via --token, but equally wrong written as an inline
# export: the value is rendered into the command, so it appears in the UI's
# rendered-fields view and in the task log.
BashOperator(
    task_id="maintain_acme",
    bash_command="ZAMBONI_TOKEN={{ conn.zamboni_catalog.password }} zamboni maintenance --yes",
)
```

Airflow masks values it knows are secret in task logs, which helps and is not a
substitute: masking is a display filter, and a secret in a command line has
already been handed to the OS.

For the Python API in a `@task`, fetch inside the task rather than at DAG-parse
time — the scheduler parses DAG files continuously, and a secret fetched at
module scope is fetched by the scheduler on every parse.

```python
@task
def maintain(warehouse: str) -> None:
    from airflow.models import Connection
    conn = Connection.get_connection_from_secrets("zamboni_catalog")
    session = CatalogSession.for_lakekeeper(
        uri=conn.host, warehouse=warehouse, token=conn.password
    )
    ...
```

If you run Airflow on Kubernetes, a mounted secret volume read inside the task
is better still: it is rotatable without touching the DAG.

**A `@task` shares the worker's interpreter, so Zamboni's dependency ranges and
Airflow's have to intersect** — and Airflow pins tightly. The `BashOperator` form
above does not share an interpreter, which is the durable reason to prefer it:
one installation upgrades without asking the other's permission.

If you do want the in-process form, the dependency to check is **SQLAlchemy**,
which Airflow uses for its own metadata database. Since 0.6.1 every install of
Zamboni brings SQLAlchemy 2, through PyIceberg's SQL catalog, because the safety
probes need it (ZMBNI-213). Against PyPI's metadata, checked 2026-11-23:

| Airflow | Its SQLAlchemy requirement | In-process Zamboni |
|---|---|---|
| 3.x (`apache-airflow-core` 3.4.0) | `>=2.0.50,!=2.1.0` | Resolves |
| 2.x (`apache-airflow` 2.11.2, the last 2.x release) | `<2.0,>=1.4.36` | **Does not resolve.** Use the `BashOperator` form, with Zamboni in its own venv or `pipx` |

Airflow 2 is past end of life: Apache's
[supported-versions page](https://airflow.apache.org/docs/apache-airflow/stable/installation/supported-versions.html)
gives limited maintenance from 2025-10-22 and EOL on 2026-04-22. Zamboni will
not trade its safety probes for in-process Airflow 2 support. Removing
SQLAlchemy would mean committing through a hand-built catalog, which uses more
private PyIceberg API and is a less faithful probe. That idea was ZMBNI-214,
closed as not planned.

Whatever the versions, read the resolver's output before trusting an install
into a shared Airflow environment.

### What to check on any deployment

- No secret appears in `ps aux` while a run is in progress.
- `.env`, if used, is mode 600 and owned by the account that runs the job.
- The job's log contains no credential — run one cycle with `--verbose` and
  look.
- The catalog token is scoped to what maintenance needs, and is revocable
  without redeploying.
- Per-warehouse rather than shared, if you maintain more than one tenant.

---

## Mode 1: the Python API

For a service that maintains many warehouses — one per customer, say — and
wants to schedule, report and alert with its own code.

### The public surface

Everything in `zamboni.__all__` is supported and covered by the compatibility
promise in [releasing.md](releasing.md). Anything else you can reach is
internal and may move in a patch release. The entry points you need:

| Object | For |
|---|---|
| `CatalogSession` | connecting: `for_lakekeeper`, `for_local`, `from_catalog` |
| **`maintain(session, ...)`** | **the whole run — every operation, every table, one call. The CLI's `maintenance` verb is a printing adapter over it** |
| `MinimumInterval` | `maintain(min_interval=…)`: a table Zamboni maintained more recently than this reports every operation `not due` and runs nothing, except its `due_anyway` operations. The CLI's `--min-interval-hours` and `--due-anyway` |
| `MaintenanceReport` / `Outcome` | what it returns: per-operation results, `failures`, `counters`, and `exit_code` — the same number the CLI would exit with |
| `RunCounters` | how much of the run had anything to act on: `considered`, `skipped`, `maintained`, `failed`, `skip_rate` |
| `Stopped` | `report.stopped` on a run cut short by `should_stop` or a raising `observer`: the `reason`, and `not_run`, every (table, operation) never started. `None` when the run went to the end |
| `get_maintainer(name)` | one engine, when you need a single operation: `"local"`, `"trino"`, `"spark"` |
| `Operation` | the six operations, as an enum |
| `MaintenanceRequest` | engine-neutral inputs — retention plus overrides |
| `TableConfig` | loading and reading `table-config.json` |
| `get_table_config_spec()` | the JSON Schema for `table-config.json`, as a dict — for validating a file you generated, or driving editor completion. See [below](#validating-a-generated-table-configjson) |
| `get_write_completed_spec()` | the JSON Schema for the `write.completed` event a writer emits when it has finished with a table — for a producer's spec-diff test. See [write-completed.md](write-completed.md) |
| `commit_reports(result, snapshots)` / `CommitReport` | Iceberg's own `CommitReport` for each snapshot an operation committed, built from the snapshot summary using Iceberg's defined counter names |
| `MetricsReporter` / `NoopReporter` / `CollectingReporter` / `LoggingReporter` / `MultiReporter` / `RestMetricsReporter` | where reports go: one method, `report(MetricsReport)`, copying Iceberg's own seam. Pass one as `maintain(reporter=…)`; the default emits nothing |
| `reporter_for(catalog, extra)` | the reporter that suits a catalog — the metrics endpoint for a REST catalog, nothing to post to for a local one |
| `NoCommitReport` / `no_commit_report(result)` / `CounterResult` / `TimerResult` / `no_commit_metrics(result)` | Iceberg's metric primitives, and the report for an operation that committed no snapshot — `expire`, `remove-orphans` and `apply-properties` never do, and the other three do not when they find nothing to do |
| `FleetConfig` / `FleetWarehouse` / `CronSchedule` / `WindowSchedule` / `Firing` | the fleet file `zamboni serve` will read — warehouses, a schedule each (UTC cron, or a window in a named time zone), and their table config inline or by path. `FleetConfig.load(path)` for the file; construct it directly to hold the same state in code. Validated on construction, raising `FleetConfigError`. See [event-driven-maintenance.md §4](event-driven-maintenance.md#4-configuration) |
| `summarise_logs(paths)` / `FleetSummary` | reading a series of run summaries back — what the fleet did, per warehouse. Behind `zamboni runs`; see [devops.md](devops.md) |
| `available_engines()` | what this install can drive |
| `config_from_table_settings` | turning table-config layout into the compaction config `COMPACT` needs |
| `TableCompactor`, `SnapshotExpirer`, `OrphanCleaner`, … | the local engine's own classes, when you want its richer results |
| `MaintenanceAborted` / `ExpiryAborted` / `OrphanCleanupAborted` / `CompactionBlocked` / `SpillLimitExceeded` / `ConcurrentModification` / `UnsupportedPyIceberg` / `UnsupportedOperation` / `PreviewUnavailable` / `EngineConfigProblem` / `WorkspaceUnavailable` / `StorageCredentialsRequired` | what an operation raises when you drive it through `get_maintainer()` or a class above instead of `maintain()`, which turns each into an exit code. Catch `MaintenanceAborted` for exit 4 — a reclaim safety check refused and nothing was deleted; `ExpiryAborted` and `OrphanCleanupAborted` are its two kinds. `test_every_refusal_maintain_reports_is_public` keeps this list complete |

A maintainer is engine-neutral: the same four lines drive `local`, `trino` or
`spark`, and each raises `UnsupportedOperation` rather than pretending when
asked for something it cannot do.

```python
from zamboni import (
    CatalogSession, MaintenanceRequest, Operation, TableConfig,
    config_from_table_settings, get_maintainer,
)

session = CatalogSession.for_lakekeeper(uri=..., warehouse=...)
config = TableConfig.load("table-config.json")
maintainer = get_maintainer("local")(session, {})

settings = config.for_table("acme.events")
request = MaintenanceRequest(
    retention=settings.retention,
    # `compact` needs this; the reclaim operations do not. Leaving it out
    # raises rather than quietly compacting without the ordering you declared.
    compaction=config_from_table_settings(settings),
)
result = maintainer.execute(Operation.COMPACT, "acme.events", request=request, dry_run=False)
print(result.describe())
```

`MaintenanceRequest` is engine-neutral by design: it carries *intent* — the
retention windows and the layout you want — and each maintainer translates it
into its own vocabulary. The same request object drives all three engines.

### Validating a generated `table-config.json`

If your service *writes* `table-config.json` — from a Meltano catalog, a UI, or
its own model of the warehouse — validate it before it reaches a run.
`get_table_config_spec()` returns the JSON Schema, so you do not have to fetch it
from GitHub or guess a path inside the wheel:

```python
from jsonschema import Draft202012Validator  # any draft 2020-12 validator will do

from zamboni import TableConfig, get_table_config_spec

Draft202012Validator(get_table_config_spec()).validate(document)  # shape
TableConfig.from_dict(document).validate()                        # everything else
```

**Both, in that order, and the order is the point.** The schema is a *shape*
check: keys, types, enumerations, and `additionalProperties: false` everywhere,
matching the loader's own refusal of unknown keys so a typo cannot silently
change a table's layout. It reports every shape problem at once, with a JSON
path, which is what you want to hand back to whoever authored the document.

What it deliberately does not check is anything cross-field, because JSON Schema
cannot express it: that `ordering.mode: "sort"` needs a non-empty `sort` list,
that partition evolution must move to a *coarser* granularity, that
`remove_orphan_files` may not be enabled while `expire_snapshots` is not. Those
are `TableConfig.validate()`'s job, and it names the offending path. So a
document can satisfy the schema and still be refused — that is the designed
relationship, not a gap. The reverse never happens, and a test pins it.

The schema is generated from the dataclasses in `zamboni.tableconfig` rather than
maintained alongside them, so it cannot describe a format the loader does not
implement. It declares its dialect with `$schema` and pins the format's own
`version` to the revision your install understands — a schema from an older wheel
therefore rejects a newer file loudly instead of half-accepting it.

For a file already on disk, `zamboni validate-config` runs the authoritative
half — `TableConfig.load()` — and prints what the config means per table. It does
**not** run the schema, and does not need to: the loader is stricter. Reach for
the schema when you want the other two things it gives you, which the loader
cannot: every shape error at once with a JSON path, and editor completion against
the file your wheel shipped.

### Engine configuration

The second argument to a maintainer is its options dict. Each engine takes its
own keys, and passing another engine's keys is an error rather than a silent
no-op.

```python
# local: nothing. It is the process you are already in.
get_maintainer("local")(session, {})

# trino: an existing coordinator.
get_maintainer("trino")(session, {
    "host": "trino.internal", "port": "8080", "user": "zamboni",
    "catalog": "iceberg",
    "version": "483",        # gates retain_last, which needs Trino >= 479
})

# spark: a Spark Connect server. No JVM in this process.
get_maintainer("spark")(session, {
    "remote": "sc://spark.internal:15002",
    "catalog": "iceberg",
})
```

For Spark, install `iceberg-zamboni[spark]` (the Connect client: ~13MB, pure
Python) rather than `iceberg-zamboni[spark-lib]` (~472MB and a JDK). The two are
mutually exclusive: both provide the `pyspark` module.

### Iterating customer warehouses

The shape that matters in a SaaS deployment: one warehouse per customer, one
config per warehouse, and a failure in one customer must not stop the others.

`maintain()` is the whole run — the same loop `zamboni maintenance` executes,
including the operation order, the skip when one operation is fulfilled by
another, which exceptions are refusals rather than failures, and stopping a
table after a safety abort. You supply the session and the config:

```python
import logging
import os
from pathlib import Path

from zamboni import CatalogSession, maintain

log = logging.getLogger("maintenance")
ROOT = Path(os.environ.get("ZAMBONI_ROOT", Path.home() / ".zamboni"))


def maintain_warehouse(warehouse: str, engine: str = "local") -> int:
    """One customer. Returns its exit code; never raises for a table's failure."""
    session = CatalogSession.for_lakekeeper(
        uri=os.environ["ZAMBONI_URI"],
        warehouse=warehouse,
        token=os.environ[f"ZAMBONI_TOKEN_{warehouse.upper()}"],
    )
    try:
        report = maintain(
            session,
            table_config=ROOT / "configs" / warehouse / "table-config.json",
            warehouse=warehouse,       # asserts the config describes this one
            engine=engine,
            commit=True,
            observer=lambda o: log.info("%s %s", warehouse, o.describe()),
        )
        for failure in report.failures:
            log.error("%s %s", warehouse, failure.describe())
        return report.exit_code
    finally:
        session.close()


def main() -> int:
    codes = {
        path.name: maintain_warehouse(path.name)
        for path in sorted((ROOT / "configs").iterdir())
        if path.is_dir()
    }
    if failed := {w: c for w, c in codes.items() if c}:
        log.error("%d warehouse(s) failed: %s", len(failed), failed)
        return max(failed.values())
    return 0
```

Four things that used to be the caller's problem and are not any more:

- **The operation order.** Three of the five gaps between the six operations are
  load-bearing — [runbook-dev.md](runbook-dev.md) has the table. `maintain()`
  uses it by default; pass `operations=` only if you mean to differ.
- **`UnsupportedOperation` is a declaration, not a failure.** Trino cannot
  remove dangling deletes. That comes back as an outcome with exit code 0 and
  `skipped` set, so a nightly fleet run does not alert on it forever.
- **A safety abort stops that table.** Exit code 4 means a check refused and
  *nothing was deleted*; everything after it on the same table would be reading
  state we have just said we do not trust, so it is skipped and the other tables
  continue. Driving an operation directly, the same refusal arrives as
  `MaintenanceAborted`.
- **The worst exit code wins, not the last.** A run where compaction was blocked
  and everything after it succeeded still reports 3.

### Stopping a run part way

`maintain(should_stop=...)` takes a callable that answers "stop now?". It is
asked before each table, before each operation and, on the local engine,
between compaction's rewrite groups — never during a commit, so a stop never
leaves one half done. Trino and Spark run each operation as one statement, so
there it is asked between operations only. Once it answers true nothing more
starts, and `maintain()` returns the report:

```python
import time

deadline = time.monotonic() + 3600
report = maintain(session, table_config=path, commit=True,
                  should_stop=lambda: time.monotonic() > deadline)
if report.stopped:
    log.warning("%s: %s", warehouse, report.stopped.describe())
```

- **What completed is in the report**; `report.stopped.not_run` lists every
  (table, operation) never started. Nothing more is needed to resume: the next
  run starts them as usual.
- **Compaction stopped between groups commits what it already rewrote** —
  in the default mode, as one snapshot — and its outcome says how many groups it
  did not reach. The commit is marked unfinished, so the next run compacts the
  rest even if nothing has been written since.
- **Once compaction has committed on a table, a stop waits for that table's
  `remove-dangling-deletes` and `rewrite-manifests`** (and `apply-properties`,
  which runs between them). They clean up after the compaction; stopped before
  them, the next run would read compaction's commit as "nothing written since"
  and skip them, on a quiet table indefinitely.
- **A stop is not a failure.** It leaves `exit_code` alone, and work never
  started is not counted in `report.counters`.
- **An exception from `observer` stops the run the same way**, and is logged;
  `report.stopped.reason` names it. Up to 0.6.1 it propagated out of `maintain()`
  and the outcomes collected so far were lost. An exception from `should_stop`
  is read as "stop".

### Knowing a long run is still working

`maintain(progress=...)` takes a callable that is told a one-line note as each
operation *starts* on each table — `db.events: compact (1/6)`, skipped
operations included — and, on the local engine, as each compaction rewrite
group starts: `db.events: rewriting group 2/5: spec=0 partition=…`. `observer`
hears an operation only once it is over, so on a table whose compaction takes
an hour, `progress` is what tells a working run from a hung one; this is what
`zamboni serve`'s workers report to the runtime. Trino and Spark run each
operation as one statement, so there the notes are per operation only. **An
exception from `progress` never stops or fails the run**: it is logged once and
the run carries on.

`report.exit_code` is the number `zamboni maintenance` would have exited with —
`test_the_cli_and_the_api_agree_on_the_exit_code` pins that, because two paths
that disagree about an exit code are two paths one of which is lying to a cron
line.

**`report.counters` is how much of the run had anything to act on**, and it is
the number to size a schedule on. The unit is one operation on one table, not
one table: `expire` and `remove-orphans` answer to the clock and
`apply-properties` to the config file, so all three run on every table every
time and a per-table count of "did nothing" would read zero forever.

```python
c = report.counters
log.info("%s: %s", warehouse, c.describe())
# acme: 24 operation(s) on 4 table(s): 12 maintained, 12 skipped, 0 failed
#       -- 50% of the work had no input
```

`considered == skipped + maintained + failed`, so the three reconcile and can be
summed across a fleet; `skip_rate` is `None` rather than `0.0` for a run that
considered nothing, because an empty run has no rate and averaging a zero in
would understate the fleet. `report.warehouse` labels the aggregate, so counters
collected from many runs do not have to be matched back up by hand.

### Sending Iceberg-shaped metrics somewhere

`maintain(..., reporter=…)` emits an Iceberg `CommitReport` for every snapshot an
operation commits, and a `NoCommitReport` for the three that commit none. The
default is to emit nothing:

```python
from zamboni import LoggingReporter, maintain, reporter_for

report = maintain(
    session,
    table_config=...,
    commit=True,
    # the catalog's own metrics endpoint, plus a JSON line per report to the log
    reporter=reporter_for(session.catalog, [LoggingReporter()]),
)
```

From a cron line the same thing is `--metrics`, repeatable:

```bash
zamboni maintenance --warehouse acme --yes --metrics catalog --metrics log
```

`RESTMetricsReporter` is Java's default against a REST catalog, so a Lakekeeper
already receiving commit metrics from Java Spark jobs starts receiving them from
Zamboni in the same shape. A catalog that does not implement the endpoint
answers 404/405/501 and the reporter disables itself for the rest of the run —
metrics reporting is optional in the REST spec, and a fleet of five hundred
tables must not produce five hundred warnings about it.

#### OpenTelemetry

`--metrics otel`, or `from zamboni.otel import OTelReporter`. The base package
depends on `opentelemetry-api` only — **exporter-free, and a no-op unless an
application configures an SDK**, which is what OTel prescribes for a library.
So:

| | Dependency | Result |
|---|---|---|
| plain install | `opentelemetry-api` | instrumented, emits nothing on its own |
| embedded in an app with its own SDK | theirs | telemetry appears in their pipeline |
| standalone | `zamboni[otel]` → SDK + OTLP | the CLI configures the SDK from `OTEL_*` and exports over OTLP ([devops.md §6](devops.md)) |
| a run that does not ask for it | — | `opentelemetry` is never even imported |

Counters mirror Iceberg's defined names under `iceberg.`, hyphens to
underscores — `added-data-files` becomes `iceberg.added_data_files` — because
**there is no OpenTelemetry semantic convention for Iceberg**. Where OTel does
have a rule it wins: durations are seconds in a histogram, and units are UCUM in
the instrument's unit field and never in the name (`By`, not `bytes`).
Attributes are `iceberg.table`, `iceberg.operation` and `zamboni.operation` —
the last being the same string as the snapshot-summary stamp, so a metric joins
to the snapshot that produced it.

`OTelReporter` is deliberately **not** exported from the `zamboni` package:
importing it imports `opentelemetry`, and a run that wants no telemetry should
not pay even that. Import it from `zamboni.otel`.

**A reporter can never fail a run.** Anything one raises is logged and
swallowed; the exit code stays the maintenance exit code. It costs one extra
metadata load per *committing* operation, which is why it is opt-in: a
`CommitReport` is built from the snapshot's own summary, and the run loop does
not hold the table afterwards.

From the command line the same figures come out of `maintenance --json PATH`,
one JSON object per run, and `zamboni runs /var/log/zamboni` aggregates a series
of them into the fleet view. [devops.md](devops.md) is the operator procedure:
§6 for what each number means, §7 for the monthly review that acts on them.

Each run record also carries `maintained_at`: per table the run reached, when
Zamboni last committed to it, after the run, or `null` for a table never
maintained. A table whose watermark could not be read is left out. `health
--json` carries the same field per table. `MaintenanceReport.maintained_at` is
the same mapping for a library caller. The maintenance runtime orders its
scheduled sweep by it, oldest first
([maintenance-runtime.md](maintenance-runtime.md) §3.4).

A `skipped` operation is one that ran nothing and was right to: disabled in the
config, unsupported by the engine, fulfilled by another operation, or *unchanged
since the last maintenance* — nothing has written to the table, so the
write-driven operations have no input. A **blocked or aborted** operation also
ran nothing and is counted as `failed`, not `skipped`, so a broken table cannot
inflate the figure.

What the counters do not say is whether anything changed: compaction that reads
every manifest and rewrites nothing still counts as `maintained`. Use the
per-operation `result` for that.

**Per-customer sessions and per-customer secrets.** One session per warehouse,
closed in `finally` — a session holds a DuckDB connection and a catalog client.
One token per customer rather than a shared one, so a compromise of any tenant's
credentials is not a compromise of all of them.

**`warehouse=` is worth passing.** It checks the config file's own `warehouse`
key, so the mistake this layout invites — copying one customer's config into
another's directory — is an error before anything is touched.

If you need something `maintain()` does not express, the pieces are still
public: `get_maintainer(engine)(session, options)` gives you a maintainer, and
`MaintenanceRequest` carries the intent. `maintain()` is a shorthand for the
common case, not a wall around the rest.

For a preview run — the thing to do first, and after any config change — pass
`dry_run=True`. On `local` every operation previews. On the other engines,
check `maintainer.capabilities().can_preview(operation)` first, or catch
`PreviewUnavailable`.

---

## Mode 2: cron and the CLI

The home-gamer path, and a perfectly good administrator path for a single
warehouse. No cluster, no JVM, one command.

```bash
pip install "iceberg-zamboni[s3,sql]"
```

### Setup, once

```bash
cd /srv/zamboni
zamboni doctor                                     # is this PyIceberg build usable?
zamboni health db.events                           # is this table due, and why?
zamboni health --table-config table-config.json    # every table it lists (--json to record)
zamboni table-config generate -o table-config.json # describe the catalog as it is
$EDITOR table-config.json                          # say what you want instead
zamboni table-config summary table-config.json     # confirm what that means
```

Then preview everything. **Without `--yes`, nothing is committed** — every
mutating verb previews and says it is previewing. That is one rule with no
exceptions, and it is the reason this tool is safe to try.

```bash
zamboni maintenance --table-config table-config.json
```

### The cron line

```cron
47 2 * * * sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock /usr/local/bin/zamboni-nightly >> /var/log/zamboni/cron.log 2>&1
```

Nominally 03:17, started 30 minutes early with a random sleep of up to an
hour, so a fleet of these does not start in one minute; `flock -n` makes a run
that is still going from last night win over tonight's. Both are explained in
[devops.md §1](devops.md#spreading-the-load), with the systemd-timer
equivalent. Keep the line on one line — cron has no continuation character.

That points at a wrapper script rather than at `zamboni` directly, for exactly
two reasons: a dated log file (`date +%F` is a quoting trap inside a crontab)
and `2>&1`, because stderr is where a traceback goes. The wrapper must not loop
the verbs or the tables — `maintenance` owns that order and it is load-bearing.
[devops.md](devops.md) makes the fuller argument; [runbook.md](runbook.md)
covers reading the result when a cycle fails.

A plain cron line with `>> log 2>&1` is equally fine if you do not want the
dated file.

```bash
#!/usr/bin/env bash
# /usr/local/bin/zamboni-nightly
set -euo pipefail

cd /srv/zamboni
exec zamboni maintenance --table-config table-config.json --yes --verbose
```

`--yes` is what makes it commit. Leave it off for a week first: the preview
output tells you exactly what the real run would do, at no risk.

### Cadence

Compaction and expiry nightly is right for most tables. Orphan removal is the
expensive one — it lists your storage — and weekly is usually enough. The
`maintenance` verb runs all six in the correct order; if you want to split
them, `runbook.md` has the order and why each position matters.

There is no `--skip` flag. Which operations `maintenance` runs is a property of
the profile, so a split schedule uses two profiles rather than two flag sets:

```yaml
# nightly.yml -- everything except the storage listing
operations: [compact, apply-properties, remove-dangling-deletes, rewrite-manifests, expire]
```

```cron
47 2 * * 1-6 sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock zamboni --profile nightly.yml maintenance --yes
47 2 * * 0   sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock zamboni maintenance --yes
```

Or call the individual verbs, which is what `maintenance` does anyway:

```bash
zamboni compact acme.events --table-config table-config.json --yes
zamboni expire  acme.events --table-config table-config.json --yes
```

### Secrets

`.env` beside `zamboni.yml`, mode 600, and nothing in the crontab or the
wrapper. Zamboni warns if the file is group- or world-readable. The full
treatment — including why there is no `--token` flag at all — is in
[Secrets](#secrets).

---

## Mode 3: Trino from cron

Two very different situations share this mode, and the difference matters more
than the commands do.

**You have a corporate Trino.** It is not yours, it runs 24×7, and other
people's queries are on it. Zamboni just connects. The risk is that a
compaction lands on the same coordinator as somebody's dashboard at 09:00, so
schedule accordingly and talk to whoever owns it. Nothing needs starting or
stopping.

```cron
47 2 * * * sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock zamboni maintenance --table-config table-config.json --engine trino --trino-host trino.corp --trino-port 8080 --trino-user zamboni --trino-version 483 --yes
```

Set `--trino-version`. `retain_last` — our `min_snapshots_to_keep` — only
exists from Trino 479, and against an older server the setting cannot be
honoured. Told the version, Zamboni reports the loss; not told, it assumes the
older behaviour.

**You are starting a Trino for the night.** Transient Trino is a reasonable
trade: you get a real engine for the hour you need it and pay for nothing the
rest of the day. Remember what you are giving up — Trino cannot Z-order, cannot
remove dangling deletes, and cannot control output file size.

```bash
#!/usr/bin/env bash
# /usr/local/bin/zamboni-trino-nightly
#
# Start Trino, maintain, stop Trino. The trap is the point: a maintenance
# failure must still stop the container, or tomorrow's run finds the port taken
# and fails for a reason that has nothing to do with Iceberg.
set -euo pipefail

COMPOSE_DIR=/srv/zamboni/trino
LOG=/var/log/zamboni/trino-$(date +%F).log

cleanup() {
    echo "stopping trino" >&2
    docker compose -f "$COMPOSE_DIR/docker-compose.yaml" down --timeout 60 || true
}
trap cleanup EXIT INT TERM

docker compose -f "$COMPOSE_DIR/docker-compose.yaml" up -d --wait

# --wait returns when the container is healthy, which is *earlier* than Trino
# serving queries: the coordinator accepts connections before it can plan.
# Poll for a query that actually executes.
for attempt in $(seq 1 60); do
    if docker compose -f "$COMPOSE_DIR/docker-compose.yaml" exec -T trino \
           trino --execute "SELECT 1" >/dev/null 2>&1; then
        break
    fi
    [ "$attempt" = 60 ] && { echo "trino never became ready" >&2; exit 1; }
    sleep 5
done

cd /srv/zamboni
zamboni maintenance --table-config table-config.json \
    --engine trino --trino-host localhost --trino-port 8080 \
    --trino-user zamboni --trino-version 483 \
    --yes --verbose 2>&1 | tee -a "$LOG"
```

The `trap ... EXIT` is the part people leave out. Without it, a failure leaves
Trino running, and the next night's run fails on a bound port — a confusing
error a long way from its cause.

Trino needs its own catalog configuration, pointed at the same catalog Zamboni
uses. Enable vended credentials (`iceberg.rest-catalog.vended-credentials-enabled=true`,
which defaults to *false*) so Trino asks the catalog for per-table credentials
instead of holding its own S3 keys. A worked example is in
`dev-stack/trino/iceberg.properties`.

Because Trino cannot do everything, a realistic split is to run the operations
it is good at there, and the rest locally:

```bash
zamboni compact          --engine trino --table-config table-config.json --yes
zamboni expire           --engine trino --table-config table-config.json --yes
zamboni remove-dangling-deletes --table-config table-config.json --yes   # local: Trino cannot
```

---

## Mode 4: Spark from cron

The most capable engine, and the most work to operate. Choose it when you need
Z-order at a scale the local engine cannot hold in memory, or when you already
run Spark.

Use **Spark Connect**. The client is `pyspark-client` — about 13MB installed,
pure Python — and it starts no JVM, so the machine running cron needs no Java
at all. The alternative, a local `SparkSession`, starts a driver JVM in the cron
process and makes your Java version this tool's problem.

```bash
pip install "iceberg-zamboni[spark]"
```

**This is also the only path CI covers**, against Spark 4.0.4 with Iceberg 1.11,
on every push. The two classic paths — `--spark-master local[*]` and
`--spark-master spark://…` — are best effort: nothing in the maintainer is
Spark-4 only, and nothing tests them either. They need `iceberg-zamboni[spark-lib]`
(the embedded `pyspark`, ~472MB and a JDK) because `pyspark-client` cannot reach
a classic master.

**If your cluster is Spark 3.5**, Connect is not available to you — the client
did not exist before 4.0 — so `spark-lib` with `--spark-master` is the only
route, and its floor is 3.5 for exactly that reason. Iceberg still publishes
`iceberg-spark-runtime-3.5` at 1.11.0, and Spark 3.5.x has an extended LTS to
November 2027, so this is a supported combination upstream and an untested one
here. Every run logs the Spark version it reached, so what happened is in the
log rather than inferred.

```bash
#!/usr/bin/env bash
# /usr/local/bin/zamboni-spark-nightly
#
# Start a Spark Connect server, maintain, stop it.
set -euo pipefail

COMPOSE_DIR=/srv/zamboni/spark
REMOTE=sc://localhost:15002
LOG=/var/log/zamboni/spark-$(date +%F).log

cleanup() {
    echo "stopping spark" >&2
    docker compose -f "$COMPOSE_DIR/docker-compose.yaml" down --timeout 120 || true
}
trap cleanup EXIT INT TERM

docker compose -f "$COMPOSE_DIR/docker-compose.yaml" up -d --wait

# The gRPC port opens before the session can plan. Ask for something trivial
# through the client that will run the real work, so a mismatched client and
# server fails here rather than mid-compaction.
for attempt in $(seq 1 60); do
    if python -c "
from pyspark.sql import SparkSession
SparkSession.builder.remote('$REMOTE').getOrCreate().sql('SELECT 1').collect()
" >/dev/null 2>&1; then
        break
    fi
    [ "$attempt" = 60 ] && { echo "spark connect never became ready" >&2; exit 1; }
    sleep 5
done

cd /srv/zamboni
zamboni maintenance --table-config table-config.json \
    --engine spark --spark-remote "$REMOTE" --spark-catalog iceberg \
    --yes --verbose 2>&1 | tee -a "$LOG"
```

### The Spark configuration that catches everyone

Four settings on the **server**, not the client. With Connect,
`spark.sql.extensions` and `spark.hadoop.*` are read when the server builds its
context, so a client cannot supply them — which also means Zamboni cannot, and
whoever operates the server must have.

```
spark.sql.extensions           org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.iceberg      org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.iceberg.type rest
spark.sql.catalog.iceberg.uri  https://catalog.example.com/catalog
spark.sql.catalog.iceberg.header.X-Iceberg-Access-Delegation  vended-credentials
```

And then, **for orphan removal only**:

```
spark.hadoop.fs.s3.impl        org.apache.hadoop.fs.s3a.S3AFileSystem
spark.hadoop.fs.s3a.endpoint   https://s3.example.com
spark.hadoop.fs.s3a.access.key ...
spark.hadoop.fs.s3a.secret.key ...
```

This is the one place Spark needs static S3 credentials. Every other operation
reads and writes through Iceberg's FileIO on the catalog's vended credentials;
`remove_orphan_files` lists through Hadoop's S3A filesystem, which knows nothing
about Iceberg. Two consequences, both learned by running it rather than reading
about it:

- **Get it wrong and exactly one operation fails** while the other five pass.
  If `remove-orphans` alone is failing on Spark, this is why.
- **`s3://` is not `s3a://`.** Most catalogs advertise table locations with the
  `s3` scheme and hadoop-aws registers only `s3a`, so without the `fs.s3.impl`
  mapping above you get `UnsupportedFileSystemException: No FileSystem for
  scheme "s3"` from inside Iceberg's `FileSystemWalker`.

Set the server's `spark.sql.session.timeZone` if you care what it is, but you do
not need to make it UTC: Zamboni sends timestamps with an explicit `+00:00`
offset precisely so the server's zone cannot change what a retention window
means.

A complete working example — server, Iceberg runtime, S3A, and the `fs.s3.impl`
mapping — is `dev-stack/docker-compose.yaml` under the `spark` profile.

---

## The local engine's limits

The local engine does the work in the Python process that runs it, using DuckDB
and Arrow. That buys you Z-order, partition evolution and a preview of every
operation with no cluster at all. What it costs is memory, and the number below
is measured rather than estimated.

### Memory: bounded by your largest data file, not by the partition

The local engine streams the source as Arrow record batches rather than
materialising it, bin-packs those batches into output-sized slices, writes one
slice at a time, and pushes any `ORDER BY` into DuckDB so the sort spills to
disk. `MemoryMode.CHUNKED` exists for exactly this.

**For a while it did not work, and this guide said so.** Peak memory grew
linearly with the rewrite group and CHUNKED was indistinguishable from
`IN_MEMORY`. The cause was upstream, and is now worked around: handing PyIceberg
the whole task list made it materialise each data file into a list *and* submit
every task at once, so files that finished early sat in memory waiting for the
consumer. Reading one file per call fixes it.

| Group on disk | unbounded reads | **CHUNKED now** | IN_MEMORY |
|---|---|---|---|
| 224 MB | +822 MB | **+692 MB** | +721 MB |
| 447 MB | +1088 MB | **+840 MB** | +1512 MB |
| 894 MB | +1111 MB | **+784 MB** | +2009 MB |

The important column is the third, and the important property is that it is
**flat**. Quadruple the data and it does not move. So:

> **CHUNKED's peak is set by your largest data *file*, not by the group.** A
> partition larger than RAM compacts. An unpartitioned 100GB table compacts.

Smaller files cost less: the same ~675MB group peaks at +362MB in 7MB files
against +475MB in 28MB files. Most of what remains is one materialised file plus
Arrow's allocator retention and DuckDB's own footprint, not something that
scales with your table.

**`IN_MEMORY` is still linear** — 2.3× to 3.4× measured — which is what it is
for. It is faster, and on a group that fits it is the right choice.

**`AUTO`, the default, picks between them** at `memory_budget_bytes`, which is
**256 MiB**. Groups under that materialise; groups over it stream. That
threshold was 1 GiB until the bounded path started working: crossing it bought
nothing, so it was set high to avoid paying for a slower path. Now the trade is
real — `IN_MEMORY` on a 1 GiB group was measured at ~2.3 GiB of growth, more
than a small host has, while CHUNKED stays flat.

**DuckDB's own memory limit is a separate setting**, and it decides where a
sort spills. Left alone it is DuckDB's default — 80% of the memory DuckDB
detects. Measured with DuckDB 1.5.5 (2026-10-01): **819.1 MiB** under a 1 GiB
cgroup v2 limit on the process's own cgroup, but **24.9 GiB** of a 31.2 GiB
host when the same 1 GiB limit sat on a *parent* cgroup only — DuckDB reads its
own cgroup, not the tree, and a pod's limit can sit above the container's.
`--duckdb-memory-limit-bytes` sets it explicitly for one run. `zamboni serve`
sets it per worker from its pool plan, because several workers sharing one
limit would otherwise each plan for 80% of the whole.


### Memory: a large global equality delete

An equality delete is applied by value. Its keys are held in memory, then
matched against every file it applies to, so its cost grows with the number of
keys, not with the table. A *global* one, written under an unpartitioned spec,
applies to every file. Measured 2026-11-30 on the maintenance fork
(`maintenance/2026-11-30.2`), Python 3.13: a 2,000,000-row, 10-file unpartitioned
table, one compaction per process, two runs each. RSS growth is during the
compaction alone:

| Global delete keys | RSS growth | Arrow pool peak |
|---|---|---|
| none | 82-85 MiB | 94 MiB |
| 1,000 | 114-146 MiB | 104-107 MiB |
| 100,000 | 254 MiB | 122-127 MiB |
| 1,000,000 | 572-645 MiB | 526-533 MiB |

A delete scoped to one partition costs the same, but only for that partition's
files. The CHUNKED path reads one file per `ArrowScan`, so it re-reads a delete
file for each file it applies to: that costs reads, not memory.
### Who bin-packs a chunked rewrite (`streaming_writes`)

For an **unpartitioned** CHUNKED rewrite there are two ways to turn the record
batch stream into target-sized files: bin-pack here, or hand the reader to
PyIceberg's writer and let it do so. Zamboni bin-packs locally by default;
`streaming_writes = true` delegates instead.

The default was chosen by measuring, not assumed. Same table, same target,
compaction working set only (the build is excluded):

| input files | local bin-pack | streaming writer |
|---|---|---|
| 20 | 264 MB · 0.72 s | 410 MB · 0.54 s |
| 40 | 324 MB · 1.37 s | 520 MB · 1.09 s |
| 80 | 347 MB · 2.49 s | 551 MB · 2.20 s |

The streaming writer is consistently **12–25% faster and 55–60% hungrier**. Both
are bounded — peak plateaus rather than tracking table size, so neither breaks
the bounded-memory guarantee above — but CHUNKED is selected precisely when a
group will not fit the memory budget, and spending more memory *there* is the
wrong default. Turn it on where there is headroom and wall-clock matters.

It is ignored where it cannot apply: a **partitioned** rewrite always bin-packs
locally, because `_dataframe_to_data_files` refuses a `RecordBatchReader` on a
partitioned spec, and a build without the streaming writer has nothing to
delegate to. `zamboni engines` reports the writer as *available* rather than in
use, for the same reason.

The two do not pack identically — upstream fills a bin closer to the target than
the local packer does — but both treat `target_file_size_bytes` as the same
ceiling, which `test_both_write_paths_respect_target_file_size` pins. That was
not true until recently: PyIceberg bin-packs by the table property
`write.target-file-size-bytes` and defaulted to its own 512 MB, so the config
value was honoured locally and ignored when delegating. A 16 MB target produced
1 file one way and 14 the other before it was fixed.

**What CHUNKED costs in time: nothing worth planning around.** Bounding the
reads originally meant reading strictly one file at a time, which serialised the
round trips as well — measured 1.26× slower at 10 ms of latency and 1.39× at
30 ms. A **bounded read-ahead window** gives that back. Measured against the dev
stack's MinIO through Lakekeeper, 228 MB in 96 files, with a proxy injecting
per-request RTT:

| RTT to the bucket | one file at a time | **windowed (default)** | unbounded |
|---|---|---|---|
| 10 ms | 20.8 s | **15.3 s** | 15.9 s |
| 30 ms | 36.2 s | **25.8 s** | 26.3 s |

The window matches unbounded speed, because the entire cost was serialised round
trips and two files in flight is enough to hide them. It gives back some memory
to do it — about 70% of the unbounded peak rather than 60% — and it stays flat
as the group grows, which is the property that matters.

`read_ahead_bytes` (64 MiB) sizes that window **in bytes, not files**, so it
adapts: many small files get real concurrency, which is exactly the case with
the most round trips to hide, while a few large ones fall back towards one at a
time, which is exactly the case where memory binds. Set it to `0` to restore
strictly serial reads on a host where even one extra file in flight is too
much.

So the practical rule for the default configuration:

> **Budget ~1 GB for the local engine, plus a margin for your largest data
> file.** Raise `memory_budget_bytes` if you have RAM to spare and want the
> speed; there is no need to lower it.

Group size still matters — for how *long* a rewrite takes, for how much a failed
run wastes, and for `IN_MEMORY` if you choose it — so the rest of this section
still applies. It is no longer the thing that decides whether compaction runs at
all.

#### What a "group" is, and why it still matters

A **group** is the unit of one rewrite: the set of data files compaction reads
together, sorts together and replaces with new files in a single commit. The
planner builds them like this:

1. Take every live data file.
2. Drop the ones already at or above `target_file_size_bytes` — they need no
   rewriting. (Unless `rewrite_all` is set, which keeps them, or the file is
   *delete-heavy*: see 5.)
3. Bucket what remains by **(partition spec id, partition value)**.
4. Drop buckets whose partition window is still open, or closed too recently —
   see `skip_partitions_newer_than_windows` below.
5. Drop buckets with fewer than `min_input_files` files, and buckets of one —
   unless the bucket holds a delete-heavy file. A file is delete-heavy when its
   file-scoped deletes remove at least `delete_ratio_threshold` of its rows
   (0.3), or when at least `delete_file_threshold` delete files apply to it
   (10). Rewriting it applies the deletes, so readers stop merging them; the
   rules are Iceberg Java's, and
   [table-config.md](table-config.md#deletes) has the detail.
6. Every surviving bucket is one group.

### Leaving partitions that are still being written (`skip_partitions_newer_than_windows`)

**Defaults to `1`**, which on a day-partitioned table holds **today and
yesterday**. Set `0` to hold only the open window, or `null` to disable the
floor entirely. In `table-config.json`, a table's `null` overrides a value in
`defaults` ([inheritance](table-config.md#inheritance)). Up to 0.6.1 a
table-config that left the key out got no hold at all — only the CLI flag and
library default were `1` ([#216](https://github.com/paulcaron16k/Zamboni/issues/216)).

Why two partitions and not one: a loader that extracts *yesterday's* data at
02:00 writes it into **yesterday's** partition, not today's — the partition
value comes from the row's own timestamp, not from when it was written. So the
window that closed most recently is still receiving data, and holding only the
open one would compact the partition being actively filled.

**The reason is write amplification, and it is larger than it looks.** A
copy-on-write loader — PyIceberg's `upsert`, and so Meltano's `target-iceberg` —
rewrites the *whole data file* containing a matched row. Compacting the active
partition therefore makes every subsequent update more expensive, in proportion
to how well you compacted it. Measured, one upserted row into an active
partition:

| partition layout | files rewritten by the upsert | bytes |
|---|---|---|
| left alone (10 small files) | 1 | **3,542** |
| compacted into one file | 1 | **26,126** |

7.4x, and the ratio is roughly *the number of files merged* — so at a 512MB
target against ~8MB batch files it is nearer 64x. Compaction is not neutral on a
partition that is still being written; the better it compacts, the more it costs
the writer. That cost is paid on every batch until the partition closes.

**Counted in partition windows, not days**, because that is the only unit that
means the same thing at every granularity. "8 days" is incoherent on a
month-partitioned table, whose partitions are whole months; "1 window" is this
month and last. On an hourly table it is this hour and last. Raise it where data
arrives late — a tap that can be three days behind on a daily table wants `3`.

**Scoped to temporal partitions** (`hour`, `day`, `month`, `year` — Iceberg has
no `week` or `quarter`). A table partitioned on `identity`, `bucket` or
`truncate` has no window, so the floor does not apply to it rather than
blocking it: the floor is on by default, and refusing would silently stop
compacting every non-temporal table in a warehouse.

Where a spec carries **more than one** temporal field, the partition is held if
any of them is still inside the floor. If a row's `updated_at` window is
current, that partition is receiving writes whatever its `created_at` says.

**It does not, on its own, stop the commit from being refused.** Measured
against a live catalog with an append-only writer: with the floor set so that
only a 30-day-old partition was planned, compaction was *still* refused on every
attempt. The reason is that Zamboni's pre-commit check compares the **table's**
snapshot id, not the files it is replacing, so any commit anywhere in the table
trips it — even one touching a completely different partition. Making that check
file-aware is tracked separately; until then, treat this setting as a way to
stop rewriting data that is about to change, not as a way to win the race.

It is measured from the **end** of the partition window, the same as
`partition_evolution`'s `older_than_days` and through the same code. A
`day=2026-09-14` partition is not one day old the moment the 15th begins — rows
timestamped 23:59 are still arriving — so a floor of `1` still holds it.

**A held partition is compacted when the hold lifts, with no write needed.** The
hold is released by the clock, so the run that holds a partition says so on
every snapshot it commits: `zamboni.compact.incomplete` sits beside
`zamboni.operation`, naming what was left. The next run sees it and compacts
instead of skipping as "nothing written since". `zamboni health` reports such a
table as due. Up to 0.6.1 that skip read any stamp as "finished", so a
partition held on a table whose writes then stopped was never compacted
([#196](https://github.com/paulcaron16k/Zamboni/issues/196)). A held partition
with too few files to merge is not counted, because it would have nothing to do
when the hold lifts.

**Partition evolution works the same way** ([#217](https://github.com/paulcaron16k/Zamboni/issues/217)).
A partition waiting for its rule's `older_than_days` is released by the clock,
so every snapshot the run commits records the first day one crosses its cutoff,
as `zamboni.evolution.release-at`. From that day the next run compacts, and so
evolves, instead of skipping as "nothing written since". Before it, the skip
holds, so a quiet table is not re-planned every day for nothing. Up to 0.8.1
partitions that aged after a table's last write were never condensed.

A temporal field whose value is `null` — rows with no timestamp — has no window,
so that field does not hold the partition; another temporal field in the same
spec still can. A held partition is never silent: `zamboni plan` prints which
field held it and how many windows ago it closed.

This does not make contention impossible. A copy-on-write upsert can migrate a
row between partitions and so rewrite an *old* one, which is why a lost race is
still handled as a clean exit-3 refusal.

There is **no cap on how large a bucket may be**, so an unpartitioned table is
one group. That is no longer a memory problem, but it is still three other
things:

- **Duration.** One group is one unit of work with one commit at the end. A
  10-hour rewrite is 10 hours during which nothing is committed.
- **Cost of failure.** A run that fails commits nothing. The output files it
  wrote become orphans that the next `remove-orphans` sweeps once they pass the
  age guard — so a huge group that fails wastes the whole rewrite.
- **The orphan guard.** `older_than_days` must exceed your longest single write,
  and your longest single write is usually a compaction rather than ingest. A
  bigger group pushes that number up. See
  [runbook-dev.md](runbook-dev.md).
- **`IN_MEMORY` if you select it explicitly**, where the 2.3–3.4× ratio is
  still linear in the group.

`zamboni plan` prints the groups it would build, which is how you see all of
this before it happens:

```console
$ zamboni plan acme.events --table-config table-config.json
acme.events: 2 group(s), 8 file(s), target 134217728 bytes, snapshot 8239698985041148504
  group 0: spec=0 partition=(20671) files=4 bytes=3768 rows=2000
  group 1: spec=0 partition=(20672) files=4 bytes=3768 rows=2000
  skipped spec=0 partition=(20673): 1 candidate file(s) < min_input_files=2
```

(Partition values print as Iceberg stores them — `20671` is a day transform,
days since the epoch, not a date.)

#### How to reduce group size

Still worth doing for the reasons above, in order of how well they work:

**1. Partition the table, or partition it more finely.** The lever with no
downside. Day instead of month divides the largest group by ~30, and a table
partitioned by day with steady ingest has a bounded group size *forever*,
however large the table grows.

**2. Lower `target_file_size_bytes`.** Step 2 above excludes files already at or
above the target, so a smaller target excludes more of them and the group
shrinks. The cost is that you are asking for smaller output files, which is the
problem compaction exists to solve.

**3. Never set `rewrite_all` on a large partition.** It disables step 2
entirely, so every file joins the group including those already at target. It
exists for forcing a re-sort after a layout change.

**4. Raise `min_input_files`.** This does not shrink a group; it stops small
buckets being compacted at all. Useful for skipping pointless work, useless for
the partition that is actually too big — a common misreading.

**5. Move compaction to Spark.** A cluster spreads one group across executors,
which addresses duration rather than memory. Keep `local` for everything else:
expiry, orphans, manifests and properties are metadata operations costing
megabytes regardless of table size, and partition evolution only exists on
`local`. Both engines read the same `table-config.json`, so this is a
per-operation choice, not a migration.

#### Why the fix was the reader and not a group cap

Worth recording, because capping group size is the obvious fix and it is the
wrong one: **it would have quietly degraded every Z-ordered table.**

Z-order interleaves the bits of several columns so that rows near each other in
any of those dimensions land in the same file. The clustering is only as good as
the set of rows the sort can see at once. Sort a whole group and every row is
placed relative to every other — file statistics come out tight, and a query
filtering on any Z-ordered column skips most files. Split that group in half and
sort each half independently and you get two overlapping ranges instead of one
ordered sequence: statistics widen, fewer files skip, and the benefit degrades
roughly in proportion to the number of pieces.

So the two goals pull against each other:

| | wants |
|---|---|
| Bounded memory | the smallest possible group |
| Z-order quality | the largest possible group |

Bounding the *read* escapes the conflict entirely. DuckDB still receives the
whole group as one stream and spills its sort to disk, so the ordering sees
every row it would have seen — the memory bound and the clustering are no longer
competing for the same knob. `test_chunked_still_sorts_across_the_whole_group`
pins that: it forces several output files per partition and asserts the ordering
holds across all of them.

**Partitioning never had the conflict either**, which is why it is lever 1
above. Z-order applies within a partition anyway, since Iceberg already skips
whole partitions by predicate, so daily partitions cost nothing in clustering
quality. Splitting a single partition into arbitrary sub-groups would have cost
a great deal.

#### Practical guidance

- **Home gamers:** the defaults are now safe on a small host. ~1 GB of headroom
  runs the local engine on tables far larger than that. Partition by day or
  month anyway — it bounds how long a rewrite takes and how much a failed one
  wastes.
- **Administrators:** size against your largest *data file* plus about a
  gigabyte, not against the table. If you have RAM to spare and want the speed
  back, raise `memory_budget_bytes` so more groups take the materialising path.
- **Anyone:** if a run is killed by the OOM killer, the log ends mid-operation
  with no traceback. That signature — truncated log, no Python error — used to
  be this section. If you see it now, check whether `memory_mode` is pinned to
  `in_memory` or `rewrite_all` is set on a large partition.

### Compacting only what changed (`only_changed_partitions`)

The floor above subtracts partitions still being written. This one *selects*:
restrict compaction's candidates to the partitions a writer has touched since
maintenance last ran, so a large table of mostly-cold partitions is not rewalked
every night.

```bash
zamboni maintenance --warehouse acme --yes --only-changed-partitions
```

**Off by default, and that is deliberate.** The saving is real but unmeasured on
any production fleet, and a default that narrows what gets compacted is the kind
of change that surfaces months later as a table nobody noticed going
unmaintained.

The two compose rather than replace: changed-since-watermark selects the
candidates, the recency floor subtracts the ones still hot. **A partition that
is both changed and inside the floor is correctly left alone** — and the reason
reported is the floor's, because that is the more specific fact.

The set is derived from metadata, never from a data file, by one of two routes:

| Route | When | Cost |
|---|---|---|
| snapshot summaries | the table sets `write.summary.partition-limit` | no manifest is opened at all |
| manifests | otherwise | the manifests *added by* the snapshots since the watermark — a small subset, not the whole-table walk `describe` does |

Setting `write.summary.partition-limit` on an ingested table is worth doing:
PyIceberg's default is `0`, so without it the partition paths are simply not
recorded and the manifest route is the only one available.

**Where the changed set cannot be derived, every candidate is considered, exactly
as before.** That covers an unpartitioned table, a table never maintained, a
watermark that has aged out, a last run that left compaction work (a held
partition was written *before* that run, so the writes since cannot name it),
and any metadata this cannot read. Unknown is not
the empty set: it means "compact whatever you would have compacted anyway", and
being wrong in the other direction would leave a partition uncompacted.

**Compaction only.** `remove-orphans` and `expire` are never partition-targeted,
and both say so in the code. Orphan removal subtracts a reachable set from a
storage listing and [design.md §6.6](design.md)'s completeness invariant needs
that listing whole — it is the check that caught a real keying bug instead of
deleting every live file. Expiry answers to the clock, not to writes.

### Other things to know

- **The reachable-file set is proportional to file count.** Orphan removal and
  expiry build a set of every path the table references. Paths, not rows — but a
  table with millions of files will hold millions of strings. This is far
  cheaper than the compaction ceiling above and rarely the binding constraint.
- **It is single-machine and single-process.** No amount of configuration turns
  it into a cluster. Throughput is one host's disk and CPU.
- **Equality deletes block compaction on stock PyIceberg.** It cannot read them,
  so a table carrying them is refused rather than compacted into something that
  resurrects deleted rows — exit code 3, a refusal, not a failure. The
  maintenance fork this repository pins reads them (#11), and there they are
  applied. Merge-on-read tables written by Flink are the usual source. The Trino
  and Spark engines compact such tables on any build; see
  [what each engine can do](#what-each-engine-can-actually-do).
- **Orphan removal needs a bucket listing.** A remote-signing catalog refuses
  `ListObjectsV2`, so `remove-orphans` cannot run at all and `expire` will commit
  while freeing nothing. Check this *before* your first run; it looks perfectly
  healthy until you try to free a byte. See
  [live-verification.md](live-verification.md).
- **DuckDB spills sorts to disk**, so Zamboni needs a writable directory that is
  not the warehouse. It defaults to the system temp directory, which honours
  `TMPDIR` — so on Kubernetes an `emptyDir` mounted at `/tmp` is enough, with no
  configuration. Set `temp_directory` (or `--temp-directory`) to put it
  somewhere with more room if you Z-order large partitions; the sort itself is
  not held in memory.

  **Cap the spill on Kubernetes.** DuckDB limits its spill to 90% of the free
  disk *it can see*, which is the node's disk, not the `emptyDir`'s
  `sizeLimit`. A large sorted rewrite therefore spills past the limit, and the
  kubelet evicts the pod. Set `max_temp_directory_bytes` at or below the
  `sizeLimit`, minus room for anything else that writes there, and a rewrite
  that needs more raises `SpillLimitExceeded` for that table, with nothing
  committed. `test_a_rewrite_over_the_cap_is_refused_and_cleaned_up` runs one.

  **On a container with a read-only root filesystem, check this before your
  first run.** `zamboni doctor` reports the resolved location and whether it is
  writable. A rewrite that exceeds the memory budget streams through DuckDB and
  spills — and DuckDB creates that directory *lazily*, so an unwritable one
  fails on your largest tables, partway through a rewrite. Zamboni refuses up
  front instead, naming the setting, for any memory mode that can spill;
  `IN_MEMORY` never does and is not checked.

### What the local engine does *not* do badly

Worth stating plainly, because "no cluster" invites suspicion:

- It does not load whole tables to expire snapshots, rewrite manifests, remove
  dangling deletes or apply properties. Those are metadata operations and cost
  megabytes, not gigabytes, regardless of table size.
- It does not read data files to find orphans — it compares path sets.
- Its compaction reads and writes exactly one group at a time, and commits once
  at the end. A failure part-way commits nothing; the files it wrote become
  orphans that the next `remove-orphans` sweeps.

---

## Storage credentials: who talks to the object store

Skip this if your catalog vends credentials. It matters when it remote-signs instead.

Which one you have is worth checking rather than assuming. On Lakekeeper `sts-enabled`
is **required and has no default**, while `remote-signing-enabled` is optional and
**defaults to `true`** — so a warehouse created without mentioning either is a signing
warehouse, and one created with both is a vending warehouse, because STS is tried first
and signing is only the fallback. Apache Polaris has no signing mode at all: it vends
STS credentials scoped to the table locations *and the operations the principal is
authorised for*, so the thing to check there is that the principal may list and delete,
not just read and write. All four Lakekeeper combinations, with what each means for
maintenance, are in [dev-stack/README.md](../dev-stack/README.md), and
[reclaiming-storage.md](reclaiming-storage.md) is the operator page for the whole
question: what still works under a restrictive catalog, the settings for
Lakekeeper and Polaris, and the bucket permissions to ask for when neither is an
option.

**The two paths are not equivalent.** A credential-vending catalog hands over temporary
keys and a session token, and your client signs locally — every S3 verb works. A
*remote-signing* catalog hands over nothing: the client sends each request's details to
the catalog and gets an `Authorization` header back, and the catalog decides per request.
That is an excellent control for a BI tool, which never sees a key and can be cut off
instantly. It is the wrong control for maintenance, because the verbs a signing catalog
declines are the ones reclaiming storage is made of:

| | STS vending | Remote signing |
|---|---|---|
| `GET` / `PUT` — reading and writing files | works | works |
| `ListObjectsV2`, `HeadObject`, multi-object `DELETE` | works | **refused** |

So on a signing warehouse everything looks healthy until you try to free a byte: `expire`
commits and reclaims nothing, and `remove-orphans` cannot run at all.

**Zamboni's answer is to use the object store's own credentials.** The warehouse system
owns that storage; the catalog is a service in front of it. Give Zamboni read/write/list/
delete credentials for the bucket and it reclaims regardless of the catalog's signing
policy — the same thing Spark has always done, which needs `spark.hadoop.fs.s3a.*` on the
Spark server.

```bash
# .env, mode 600 -- or in zamboni.yml, see below
ZAMBONI_S3_ACCESS_KEY_ID=...          # S3, MinIO, Silo, Garage, Ceph RGW
ZAMBONI_S3_SECRET_ACCESS_KEY=...
ZAMBONI_GCS_TOKEN=...                 # GCS: a key-file path, or `google_default`
ZAMBONI_AZURE_ACCOUNT_NAME=...        # Azure: plus one credential, see below
```

Configure the provider the warehouse is actually in, and only that one. The
table's own location decides which credentials fit, and a mismatch is refused
before anything runs rather than failing at the first read. The full settings per
provider, and the bucket permissions to ask an administrator for, are in
[reclaiming-storage.md](reclaiming-storage.md).

**This is not a way around a boundary someone set on purpose.** It needs credentials that
can list and delete in the bucket, which somebody has to grant deliberately. It is the
answer to *"my catalog is configured for readers and I also need to reclaim storage"*, not
to *"the catalog said no"*.

`ZAMBONI_CREDENTIAL_USE` decides when they are used:

| Value | Behaviour |
|---|---|
| `always` *(default)* | Every operation uses Zamboni's credentials when they are configured. One credential path per run — one place to look when access fails |
| `reclaim-only` | Only `expire` and `remove-orphans` — the two the signer refuses. Reads and compaction keep going through the catalog, so its audit trail still sees them |
| `never` | The catalog governs Zamboni like any other client. Reclaim on a signing warehouse then refuses rather than half-working |

`reclaim-only` is safe rather than merely narrower: the reachable set is compared on
`bucket/key` keys, which do not depend on which endpoint or credential produced them, so
mixing the two paths within a run cannot make the comparison disagree. Choose it when you
want the catalog's audit trail to cover reads.

**Under `always` and `reclaim-only`, a signing catalog with no credentials configured is
refused before anything runs**, naming the table and what to set. The alternative — a
reclaim pass that lists what it can and deletes what it managed to sign — is the one
outcome this tool will not produce.

The safety invariants are unchanged whichever you pick. Owning the storage changes who
authenticates, not what may be deleted: the age guard, the reachable-set subtraction and
the abort-on-doubt behaviour all still apply.

## Every control, and where it lives

Settings live in three places, and which place is not arbitrary — it is the
distinction between *what the table should look like*, which analysts own and
which is the same on every engine, and *how a run executes*, which an operator
owns and which is specific to the machine doing the work.

| Where | Owns | Read by |
|---|---|---|
| `table-config.json` | layout and retention: partitioning, ordering, what may be deleted | every engine |
| `zamboni.yml` | which catalog, which engine, which operations, **how to reach Trino/Spark** | the CLI |
| CLI flags / `CompactionConfig` | how one run executes: memory, concurrency, commits | the local engine |
| `.env` | credentials, and nothing else | the CLI |

A flag always beats the file, so a one-off run overrides without an edit.

### `table-config.json` — layout and retention

Full schema in [table-config.md](table-config.md); `zamboni table-config
summary` prints what a given file actually means, including the defaults you did
not write.

| Setting | Default | What it does |
|---|---|---|
| `partition` | none | The partition spec. The single most consequential setting: it bounds rewrite duration, and it is what lets Iceberg skip whole partitions |
| `partition_evolution` | day→month after 90d | Rewrite aged partitions to a coarser transform. **`local` only** |
| `ordering.mode` | `none` | `sort` or `zorder`. **Z-order is `local` and `spark` only** |
| `ordering.sort` | — | Columns for a declared sort order |
| `ordering.zorder.columns` | — | Columns to interleave (`zorder_columns` in Python). Two to four is the useful range |
| `ordering.zorder.precision_bits` | 16 | Bits taken from each column before interleaving (`zorder_precision_bits`). More bits is finer clustering and a longer key |
| `retention.expire_snapshots.max_snapshot_age_days` | Iceberg's 5 | How far back time travel reaches. **Also how long a running query may hold a snapshot** |
| `retention.expire_snapshots.min_snapshots_to_keep` | Iceberg's 1 | Floor, regardless of age |
| `retention.remove_orphan_files.older_than_days` | 3 | **The one that can destroy data if set wrong.** Must exceed your longest single write — usually your own compaction, not ingest |
| `retention.remove_dangling_deletes.enabled` | on | Drop delete files that no longer apply |
| `retention.rewrite_manifests.enabled` | on | Regroup manifest entries so predicates prune |
| `retention.metadata.previous_versions_max` | unset | Trim the metadata log |
| `retention.metadata.delete_after_commit` | unset | Actually delete what the log drops |

### `zamboni.yml` — the profile

Seven keys, and unknown ones are refused rather than ignored. Template:
`zamboni.yml.sample`.

| Key | Default | What it does |
|---|---|---|
| `uri` | — | REST catalog endpoint |
| `warehouse` | — | Warehouse name |
| `engine` | `local` | `local`, `trino` or `spark` |
| `root` | `~/.zamboni` | Where per-warehouse configs live: `{root}/configs/{warehouse}/table-config.json` |
| `operations` | all six | Which operations `maintenance` runs, and in this order |
| `tables` | every table in the config | Restrict a run |
| `credential_use` | `always` | Whose object-store credentials reclaim uses — see [Storage credentials](#storage-credentials-who-talks-to-the-object-store). A policy, not a key, so it belongs here; the credentials themselves stay in `.env` |
| `trino:` / `spark:` | — | Engine connection settings: `host`, `port`, `user`, `catalog`, `version` for Trino; `remote`, `master`, `catalog` for Spark. Not secrets, so they belong here rather than in `.env`, and there is deliberately no key for a password |

### Run controls — flags, or `CompactionConfig` from Python

Every one of these is a flag *and* a field, with the same name and the same
default; `test_cli_defaults_match_the_dataclass` keeps them honest.

| Flag / field | Default | What it does |
|---|---|---|
| `--target-file-size-bytes` | from table properties, else 128 MiB | Output size, and the threshold above which a file is left alone |
| `--min-input-files` | 2 | Skip partitions with fewer candidates than this |
| `--delete-ratio-threshold` | 0.3 | Rewrite a file once deletes naming it alone remove this fraction of its rows, whatever its size or `--min-input-files` ([#288](table-config.md#deletes)) |
| `--delete-file-threshold` | 10 | The same, once this many delete files of any scope apply to it. `off` turns it off |
| `--rewrite-all` | off | Rewrite everything, including files already at target. **The most reliable way to run out of memory on a large partition** |
| `--memory-mode` | `auto` | `auto`, `in_memory`, `chunked` |
| `--memory-budget-bytes` | 256 MiB | Group size above which `auto` streams instead of materialising |
| `--read-ahead-bytes` | 64 MiB | How much of a group the streaming path may have in flight. `0` reads strictly one file at a time — bounded tightest, and slower against object storage because it serialises the round trips |
| `--max-read-ahead-files` | 8 | Ceiling on concurrent reads regardless of the byte window |
| `--temp-directory` | system | Where DuckDB spills sorts. Point it somewhere with room if you Z-order |
| `--max-temp-directory-bytes` | DuckDB's: 90% of the free disk it can see | Ceiling on that spill; also `ZAMBONI_MAX_TEMP_DIRECTORY_BYTES`. A rewrite that needs more fails its table with exit 3 (`SpillLimitExceeded`) instead of filling the disk. On Kubernetes, set it below the spill volume's `sizeLimit`. Under `zamboni serve`, give the pod's budget as `--spill-budget-bytes` instead, which is divided between the workers; see [devops.md §8](devops.md#kubernetes) |
| `--partial-progress` | off | Commit each group as it finishes. More commits, but a failure keeps the finished ones |
| `--branch` | `main` | Which branch to commit to |
| `--snapshot-operation` | `replace` | How the snapshot is labelled |
| `--dangling-delete-policy` | `report` | `block` refuses to compact rather than touch delete files |
| `--sort-by` | — | Arbitrary DuckDB `ORDER BY`. Output keeps `sort_order_id = None`, because the rows are ordered but not by any order the table declares |
| `--sort-by-table-order` | off | Order by the table's declared sort order, and stamp its id. Refuses a table that declares none. A table config's `ordering.mode: "none"` sets the soft form, `CompactionConfig.sort_by_declared_order_if_any`: the declared order where there is one, unordered where there is not ([table-config.md](table-config.md#mode-none-the-default)) |
| `--yes` | off | **Actually commit.** Without it every mutating verb previews |

---

## Two configurations worth copying

### 1. General data — dimension tables, reference data, anything without a time axis

Tables that are queried by key rather than by range, updated in batches, and not
naturally partitioned. Compaction is doing the classic small-files job.

```json
{
  "version": 2,
  "warehouse": "acme",
  "defaults": {
    "ordering": {
      "mode": "none"
    },
    "partition_evolution": {
      "enabled": false
    },
    "retention": {
      "expire_snapshots": {
        "enabled": true,
        "max_snapshot_age_days": 7,
        "min_snapshots_to_keep": 3
      },
      "remove_orphan_files": {
        "enabled": true,
        "older_than_days": 3
      },
      "remove_dangling_deletes": {
        "enabled": true
      },
      "rewrite_manifests": {
        "enabled": true
      },
      "metadata": {
        "previous_versions_max": 10,
        "delete_after_commit": true
      }
    }
  },
  "namespaces": {
    "acme": {
      "tables": {
        "customers": {
          "ordering": {
            "mode": "sort",
            "sort": [
              {
                "column": "customer_id"
              }
            ]
          }
        },
        "products": {}
      }
    }
  }
}
```

```cron
47 2 * * * sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock zamboni maintenance --yes --verbose >> /var/log/zamboni/cron.log 2>&1
```

Why these numbers:

- **`max_snapshot_age_days: 7`, `min_snapshots_to_keep: 3`.** A week of time
  travel and at least three snapshots regardless. The minimum is the useful
  half — it survives a quiet weekend where age alone would expire everything but
  the newest.
- **No partitioning, and that is fine here.** These tables do not have a
  time axis to partition on, and inventing one to satisfy the maintainer would
  make every query read every partition. The consequence is that the whole table
  is one rewrite group, which since ZMBNI-1906 is a duration question rather
  than a memory one.
- **`partition_evolution` off**, because there is nothing to evolve.
- **Sort, not Z-order, on `customers`.** One access pattern, one column, so a
  declared sort order is both sufficient and honest — it stamps a real
  `sort_order_id` that other engines can see.

### 2. Process and event data — day partitions, evolving to months

The shape this tool was built for: an append-only event stream, partitioned by
day, queried on a time range plus one or two other columns, where old partitions
are read rarely and should stop being thousands of small daily directories.

```json
{
  "version": 2,
  "warehouse": "acme",
  "namespaces": {
    "acme": {
      "tables": {
        "events": {
          "partition": [
            {
              "column": "event_ts",
              "transform": "day"
            }
          ],
          "partition_evolution": {
            "enabled": true,
            "rules": [
              {
                "from": "day",
                "to": "month",
                "older_than_days": 90
              }
            ]
          },
          "ordering": {
            "mode": "zorder",
            "zorder": {
              "columns": [
                "customer_id",
                "event_type"
              ]
            }
          },
          "retention": {
            "expire_snapshots": {
              "enabled": true,
              "max_snapshot_age_days": 3,
              "min_snapshots_to_keep": 2
            },
            "remove_orphan_files": {
              "enabled": true,
              "older_than_days": 3
            },
            "metadata": {
              "previous_versions_max": 5,
              "delete_after_commit": true
            }
          }
        }
      }
    }
  }
}
```

```cron
# Nightly: compaction and expiry. Orphan removal lists storage, so weekly.
47 2 * * 1-6 sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock zamboni --profile nightly.yml maintenance --yes
47 2 * * 0   sleep $(shuf -i 0-3600 -n 1); cd /srv/zamboni && flock -n /var/lock/zamboni.lock zamboni maintenance --yes
```

```yaml
# nightly.yml — everything except the storage listing
operations: [compact, apply-properties, remove-dangling-deletes, rewrite-manifests, expire]
```

Why these numbers:

- **Day partitions bound the rewrite.** One day's ingest is one group, so a
  compaction is one day's work however many years the table holds. This is the
  setting that decides how long a nightly run takes.
- **`day → month` after 90 days** is the reason partition evolution exists. A
  three-year daily table is ~1,095 partitions and ~1,095 metadata entries a
  planner walks; folding everything past a quarter into months takes that to
  ~36 plus a quarter of days. New data still lands in day partitions — evolution
  changes where *old* data lives, not where writes go. **`local` only**, so if
  you compact on Spark, run this operation on `local`.
- **Z-order on `customer_id, event_type`.** The partition predicate already
  handles time; Z-order handles the other two dimensions, which a single-column
  sort could not. **Not available on Trino** — `zamboni table-config summary`
  will tell you so.
- **`max_snapshot_age_days: 3`**, shorter than the general case, because
  append-only event tables accumulate snapshots fast and nobody time-travels a
  telemetry table to last Tuesday. Check it against your longest-running query
  first: expiry is what removes the snapshot a slow reader is holding.
- **`older_than_days: 3` for orphans** — Iceberg's default, and it must exceed
  your longest single write. Time your largest compaction before trusting it;
  the guidance is in [runbook-dev.md](runbook-dev.md).

Neither of these enables anything destructive that is off by default, and both
should be run without `--yes` for a week first. `zamboni table-config summary`
prints what either one would actually do — including the two warnings the event
config earns:

```console
$ zamboni table-config summary table-config.json
acme.events
  layout     partition [event_ts:day], ordering zorder
             zorder columns customer_id, event_type  -- not available on: trino
  expire     on, keep 3 day(s), minimum 2 snapshot(s)
  orphans    on, files older than 3 (default) day(s) -- this deletes storage; the
             guard is what stands between it and a live write
  dangling   on
  manifests  on
  metadata   keep 5 previous version(s), delete after commit True
  evolution  day->month after 90d  -- not available on: spark, trino
```

Both samples are checked by `test_the_documented_configurations_are_valid`, so
they load against the current schema rather than the one they were written for.

---

## When something goes wrong

That is [runbook.md](runbook.md): exit codes, how to read a failed cycle's logs,
and how to get a stack trace out of a cron job. The short version:

| Exit | Means |
|---|---|
| 0 | Success |
| 2 | Usage error — fix the invocation |
| 3 | The table is **blocked** (V1, equality deletes, unusable PyIceberg, or another writer committing to it). A refusal, not a failure |
| 4 | A **safety check aborted** the run. **Nothing was deleted.** Investigate before retrying |

Exit 4 is the interesting one and should never be worked around by narrowing
the scope.

For developers running each step by hand, see
[runbook-dev.md](runbook-dev.md).
