"""The docs cite tests by name as evidence. Keep those citations true.

A requirement table that names a test which no longer exists is worse than no
table at all -- it reads as verified coverage while proving nothing.

The citations live in plan.md (the requirements traceability) rather than
design.md (the rationale), so this checks every doc rather than one by name --
otherwise splitting a document silently disables the check.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
TESTS = Path(__file__).resolve().parent


def collected_test_names() -> set[str]:
    names = set()
    for path in TESTS.glob("test_*.py"):
        names |= set(re.findall(r"^def (test_[a-z0-9_]+)", path.read_text(), re.M))
    return names


def test_every_cited_test_exists():
    known = collected_test_names()
    cited_anywhere = set()
    for doc in [*all_docs(), *(ROOT / name for name in CITING_NON_DOCS)]:
        cited = set(re.findall(r"`(test_[a-z0-9_]+)`", doc.read_text()))
        cited_anywhere |= cited
        missing = sorted(cited - known)
        assert not missing, f"{doc.name} cites tests that do not exist: {missing}"

    assert cited_anywhere, "no doc cites any test; the requirement tables lost their evidence"


def test_the_requirements_table_still_carries_its_evidence():
    """plan.md is where the traceability lives; an empty one is a silent regression."""
    plan = (DOCS / "plan.md").read_text()
    cited = set(re.findall(r"`(test_[a-z0-9_]+)`", plan))
    assert len(cited) > 50, f"plan.md cites only {len(cited)} tests; expected the full matrix"


#: Root-level documents that link into docs/. SECURITY.md and CONTRIBUTING.md
#: joined the list when they were written: a contributor guide that names a test
#: which no longer exists, or points at a moved runbook, is worse than none --
#: it is the first thing an outside contributor reads.
ROOT_DOCS = ("README.md", "CHANGELOG.md", "SECURITY.md", "CONTRIBUTING.md", "ONBOARDING.md")

#: Files that are not documents but cite tests by name, so a rename must not rot
#: them silently. `pyproject.toml` justifies the `pyiceberg` bound by naming the
#: test that pins it, and `CLAUDE.md` does the same for the guard; both used to
#: point at a document instead, which `test_doc_links_resolve` covered. ZMBNI-19.
CITING_NON_DOCS = ("pyproject.toml", "CLAUDE.md")


#: The example apps' own documents (#161). They cite tests and link into
#: docs/, so they rot as the rest would.
EXAMPLE_DOCS = (ROOT / "examples" / "lakehouse-app" / "README.md",)


def all_docs() -> list[Path]:
    """Everything whose claims are checked: docs/*.md, the root documents and
    the examples' READMEs."""
    return (
        sorted(DOCS.glob("*.md"))
        + [path for path in (ROOT / name for name in ROOT_DOCS) if path.exists()]
        + [path for path in EXAMPLE_DOCS if path.exists()]
    )


def linking_docs() -> list[Path]:
    """The documents whose relative links are resolved.

    Globbing only docs/ left README.md and CHANGELOG.md unchecked, and both link
    into docs/ -- so the file most likely to be read first was the one file whose
    links nothing verified. Relative targets resolve against each file's own
    directory, which is why this returns paths rather than names.
    """
    return all_docs()


def without_code_blocks(text: str) -> str:
    """Markdown minus fenced code.

    A link checker that reads code blocks invents links: Python like
    ``evaluators[manifest.spec_id](manifest)`` matches the same pattern as
    ``[text](target)``. The false positive is the smaller problem -- the real
    risk is that noise trains someone to ignore this test, and it exists to
    catch a genuinely broken link.
    """
    return re.sub(r"^```.*?^```", "", text, flags=re.S | re.M)


def test_doc_links_resolve():
    checked = 0
    for doc in linking_docs():
        # Skip absolute URLs and mailto:; strip anchors, which are not paths.
        for target in re.findall(
            r"\]\((?!https?:|mailto:)([^)#]+)", without_code_blocks(doc.read_text())
        ):
            resolved = (doc.parent / target).resolve()
            assert resolved.exists(), f"{doc.name} links to missing {target}"
            checked += 1

    assert checked > 20, f"only {checked} relative links found; the pattern stopped matching"


# -- the frozen backlog, and the traceability that outlived it -----------

#: sha256 of `docs/tasks_historical.md` as it was frozen. See the test below for
#: why this is a pin rather than a prohibition.
HISTORICAL_SHA256 = "859979971c60fba83d679f1a511244bf3a0834f1a894e659f4751adf93867803"


def test_the_historical_backlog_is_frozen():
    """The archive may not drift, and repairing it must be a deliberate act.

    `docs/tasks_historical.md` stopped being a tracker when epics and stories
    moved to GitHub issues. What is left is a record of decisions, cited by 147
    commit messages, and a record that can be revised quietly is one nothing else
    should cite.

    A pin rather than a read-only rule, because two invariants meet in that file
    and both are wanted. It stays inside `linking_docs()` and the cited-test
    sweep, so a document it links to cannot be renamed without something failing
    -- but the repair is an edit to a file that is supposed to be immutable. The
    pin resolves that: fix the link, re-pin the hash in the same commit, and the
    edit is visible in review instead of being either forbidden or silent.

    Four tests were deleted when this arrived, and only one was a loss:

    * the status vocabulary and the state/date consistency are what
      `gh agile validate` and GitHub's own `closedAt` now check;
    * the story-count summary existed only because the totals were hand-written,
      and a board computes them -- there is nothing left to disagree with;
    * **epic completeness has no replacement.** `gh agile validate` checks
      story-has-epic, epic-has-stories, state-against-status, type labels and
      sprint invariants, and never that an epic's children are closed before the
      epic is. Filed as a gap; recorded here so the loss is not silent.
    """
    import hashlib

    path = DOCS / "tasks_historical.md"
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert digest == HISTORICAL_SHA256, (
        f"{path.name} has changed: {digest}\n"
        "It is the archive, not a tracker -- open work belongs in a GitHub issue. "
        "If the edit is a link repair, re-pin HISTORICAL_SHA256 in the same commit."
    )


def test_every_referenced_fr_exists_in_the_plan():
    """A document citing a requirement that does not exist is worse than one
    citing none: it reads as traceability.

    Every document rather than the backlog alone. The check used to read
    `tasks.md`, so it died with it -- and scoping it to one file was always the
    weaker version, since a `{Feature}_Plan_and_WBS.md` is exactly where an FR
    reference will be written from now on. Broadening it cost nothing: 186
    citations across four documents, none dangling.
    """
    plan = (DOCS / "plan.md").read_text()
    declared = set(re.findall(r"\| (FR-\d+\.\d+)", plan))
    assert declared, "no FR ids found in plan.md"

    cited: set[str] = set()
    for doc in all_docs():
        text = doc.read_text()
        # Ranges are written "FR-7.12-7.14" with an en dash. Matching only the
        # leading id would check one endpoint of each range and silently pass a
        # dangling upper bound, so expand them.
        # The upper bound may repeat the group ("FR-9.1-9.2") or not ("FR-9.1-2").
        # A greedy `(\d+)` after the dash swallows the group and turns 9.1-9.2
        # into 9.1..9.9, so the optional group prefix is consumed explicitly.
        for group, lo, hi in re.findall(r"FR-(\d+)\.(\d+)[\u2013-](?:\d+\.)?(\d+)", text):
            if int(hi) >= int(lo):
                cited |= {f"FR-{group}.{n}" for n in range(int(lo), int(hi) + 1)}
        cited |= set(re.findall(r"FR-\d+\.\d+", text))

    missing = sorted(cited - declared)
    assert not missing, f"documents cite requirements absent from plan.md: {missing}"
    assert len(cited) > 30, f"only {len(cited)} requirements cited; the ranges are not expanding"


# -- the guide's sample configurations must actually work -----------------


def config_samples() -> list[tuple[str, dict]]:
    """Whole-document config samples from the user guide.

    Scoped to user_guide.md rather than all of docs/ on purpose. table-config.md
    is the *specification*, and its json blocks are fragments -- a `retention`
    stanza on its own, a single rule -- which cannot be parsed as documents and
    should not be. The guide's blocks are things a reader will copy whole, so
    there an unparseable block is a defect rather than a style.
    """
    import json

    found = []
    for block in re.findall(r"```json\n(.*?)```", (DOCS / "user_guide.md").read_text(), re.S):
        try:
            parsed = json.loads(block)
        except json.JSONDecodeError as exc:
            raise AssertionError(
                f"user_guide.md has a ```json block that is not JSON: {exc}"
            ) from exc
        if isinstance(parsed, dict) and "namespaces" in parsed:
            found.append(("user_guide.md", parsed))
    return found


def test_the_documented_configurations_are_valid():
    """A sample config that does not parse is worse than no sample.

    The first draft of the event-data example used `from_transform`/
    `to_transform` -- the *Python attribute* names -- where the file wants
    `from`/`to`. The schema rejected it, which is what the schema is for, and
    this is what makes that rejection happen before a reader copies it.
    """
    from zamboni.tableconfig import TableConfig

    samples = config_samples()
    assert samples, "no sample configurations found; the extraction stopped matching"

    for name, raw in samples:
        try:
            TableConfig.from_dict(raw, source=name).validate()
        except Exception as exc:
            raise AssertionError(f"{name} documents a config that does not load: {exc}") from exc


def profile_samples() -> list[tuple[str, str]]:
    """Every ```yaml block in docs/ whose first line is ``# zamboni.yml`` -- the
    label is what makes a block a whole profile rather than a fragment."""
    found = []
    for path in sorted(DOCS.glob("*.md")):
        for block in re.findall(r"```yaml\n(.*?)```", path.read_text(), re.S):
            if block.startswith("# zamboni.yml\n"):
                found.append((path.name, block))
    return found


def test_the_documented_profiles_load(tmp_path, monkeypatch):
    """A `zamboni.yml` sample that `load_profile` refuses is a reader's first
    error. The `nats:` sample in devops.md §8 is what prompted it: a profile
    block's keys are an allow-list, so a misspelt one fails at load -- which is
    the point, and also why a sample must be proven against it."""
    from zamboni import settings

    for variable in settings.NATS_ENV.values():
        monkeypatch.delenv(variable, raising=False)
    samples = profile_samples()
    assert len(samples) >= 2, "the `# zamboni.yml` label stopped matching"
    for name, block in samples:
        path = tmp_path / "zamboni.yml"
        path.write_text(block)
        path.chmod(0o600)
        try:
            settings.load_profile(path)
        except settings.ProfileError as exc:
            raise AssertionError(
                f"{name} documents a zamboni.yml that does not load: {exc}"
            ) from exc


def test_the_guide_documents_every_run_control():
    """The reference table has to keep up with the dataclass.

    `read_ahead_bytes` and `max_read_ahead_files` shipped as fields with no CLI
    flag and no mention here, which is a setting an operator cannot find and
    could not have used if they had.
    """
    from dataclasses import fields

    from zamboni import CompactionConfig

    guide = (DOCS / "user_guide.md").read_text()
    # A field may appear under its own name, under its flag, or -- for the
    # layout settings that belong in table-config.json -- under the key a reader
    # would actually type. `sort_expression` is spelled `--sort-by` because the
    # flag names the intent while the field names the mechanism.
    aliases = {"sort_expression": "--sort-by"}

    undocumented = [
        f.name
        for f in fields(CompactionConfig)
        if f.name not in guide
        and f"--{f.name.replace('_', '-')}" not in guide
        and aliases.get(f.name, "\0") not in guide
    ]
    assert not undocumented, f"user_guide.md does not mention: {undocumented}"


def test_no_document_carries_a_credential_shaped_literal():
    """The README shipped `credential="spark:2OR3eRvYfSZzzZ16MlPd95jhLnOaLM52"`
    in its first code sample for the whole of 0.1.0.

    Whether or not that string was ever live is beside the point: a document
    that tells operators to keep secrets out of files and command lines cannot
    open with one pasted into a code block, and a reader copying the sample
    inherits the habit. Samples read from the environment now.

    The pattern is deliberately narrow -- a long high-entropy run after a
    credential-ish keyword -- because a broad one would match hashes, commit
    ids and base64 in the demo data, and a check that cries wolf gets deleted.
    """
    suspicious = re.compile(
        r"(?:credential|password|secret[_-]?key|token)\s*[=:]\s*[\"'][^\"'\s]{20,}[\"']",
        re.I,
    )
    offenders = []
    for doc in all_docs():
        for line in doc.read_text().splitlines():
            if "os.environ" in line or "getenv" in line or "{{" in line:
                continue  # reading one is the thing we are asking for
            if match := suspicious.search(line):
                offenders.append(f"{doc.name}: {match.group(0)[:60]}")

    assert not offenders, f"credential-shaped literals in documentation: {offenders}"


# -- supply chain ---------------------------------------------------------


def test_every_github_action_is_pinned_to_a_commit_sha():
    """A movable tag is code you have not reviewed running with your tokens.

    `actions/checkout@v4` is whatever `v4` points at when the job starts, and a
    tag can be moved. That matters most in `release.yml`, whose publish job holds
    an OIDC credential able to push to PyPI -- the highest-value secret this
    project has, and one that never appears in the repository to be stolen any
    other way. Found by the first pre-release security review (§3a item 8) and
    fixed in ZMBNI-1817.

    The trailing `# v4.4.0` is required, not decorative: it is what makes a
    Dependabot pull request legible, and what tells a reader which release the
    forty hex characters are.
    """
    uses = re.compile(r"^\s*-?\s*uses:\s*(\S+)(.*)$", re.M)
    sha_pinned = re.compile(r"^[^@]+@[0-9a-f]{40}$")
    version_comment = re.compile(r"#\s*v?\d+\.\d+")

    unpinned, uncommented = [], []
    for workflow in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        for spec, rest in uses.findall(workflow.read_text()):
            if spec.startswith("./"):
                continue  # a local composite action is this repository's own code
            if not sha_pinned.match(spec):
                unpinned.append(f"{workflow.name}: {spec}")
            elif not version_comment.search(rest):
                uncommented.append(f"{workflow.name}: {spec[:20]}…")

    assert not unpinned, (
        f"these actions are pinned to a movable ref: {unpinned}. Pin the commit SHA "
        "and put the release in a trailing comment"
    )
    assert not uncommented, (
        f"these SHAs have no version comment: {uncommented}. Without it nobody can "
        "tell what is pinned, and Dependabot's pull requests are unreadable"
    )


def test_dependabot_watches_the_actions_it_pins():
    """Pinning without a bump path is how a pin becomes an old vulnerability.

    A SHA never updates itself, so the same change that makes the workflows safe
    also makes them stale by default. This asserts the other half exists.
    """
    config = ROOT / ".github" / "dependabot.yml"
    assert config.is_file(), (
        "actions are SHA-pinned with nothing proposing updates, so they will "
        "silently rot; .github/dependabot.yml is what closes that loop"
    )
    assert "github-actions" in config.read_text()


#: The two places that name the non-obvious workarounds, as (file, section
#: heading). CLAUDE.md's convention 4 and CONTRIBUTING.md's longer treatment are
#: the same list at two lengths, and they went out of step: ZMBNI-59 deleted
#: `_surviving_manifests` and updated CLAUDE.md, leaving CONTRIBUTING.md
#: describing why it "exists" for a day.
WORKAROUND_LISTS = (
    ("CLAUDE.md", "**Workarounds explain themselves in place**"),
    ("CONTRIBUTING.md", "## Non-obvious workarounds carry their reason"),
)


def test_every_named_workaround_still_exists():
    """A doc naming a workaround that was deleted is the same defect inverted.

    The list exists to stop someone removing live code as dead. Once a name on
    it is gone, the entry sends the next reader looking for something that is
    not there -- and, worse, implies the surrounding code still needs guarding.
    Identifiers are matched against `src/` rather than the whole tree so that a
    mention in CHANGELOG.md or a historical doc does not satisfy the check.
    """
    source = "\n".join(p.read_text() for p in (ROOT / "src").rglob("*.py"))
    checked = 0
    for filename, heading in WORKAROUND_LISTS:
        text = (ROOT / filename).read_text()
        assert heading in text, f"{filename} lost the workaround list at {heading!r}"
        section = text.split(heading, 1)[1]
        # Bulleted entries lead with the identifier; stop at the next heading.
        section = re.split(r"\n#{2,3} ", section, maxsplit=1)[0]
        for name in re.findall(r"`(_[a-z][a-z0-9_]+)`", section):
            assert f"def {name}" in source or name in source, (
                f"{filename} names the workaround `{name}`, which no longer "
                f"appears anywhere under src/ -- delete the entry or restore it"
            )
            checked += 1
    assert checked >= 2, f"matched only {checked} workaround names; the regex stopped working"


#: Anything shaped like `pyiceberg[extra]>=X,<Y` in prose. The version policy is
#: stated in three places -- pyproject.toml, README.md and docs/roadmap.md -- and
#: they went out of step: ZMBNI-59 moved the floor to 0.12 while the README went
#: on promising that "0.11.x is fully supported", a line `uv sync` could no
#: longer produce.
PYICEBERG_RANGE = re.compile(r"pyiceberg(?:\[[a-z0-9,_-]+\])?(>=[0-9.]+,<[0-9.]+)")


def test_no_doc_states_a_pyiceberg_range_the_project_does_not_declare():
    """A README promising a range the build cannot install is a lie with a version number on it.

    Checks the *range*, not the extra: `[pyarrow]` and `[sql-sqlite]` are
    different dependencies carrying the same policy, and it is the policy that
    drifts. Any range found in a doc must be one pyproject.toml actually
    declares.
    """
    declared = set(PYICEBERG_RANGE.findall((ROOT / "pyproject.toml").read_text()))
    assert declared, "pyproject.toml declares no pyiceberg range; this check lost its anchor"

    found_anywhere = 0
    for doc in [*all_docs(), *(ROOT / name for name in ROOT_DOCS)]:
        if doc.name in ("tasks_historical.md", "CHANGELOG.md"):
            continue  # frozen archive, and a changelog records what *was* true
        for stated in PYICEBERG_RANGE.findall(doc.read_text()):
            found_anywhere += 1
            assert stated in declared, (
                f"{doc.name} states pyiceberg{stated}, which pyproject.toml does not "
                f"declare (it declares {sorted(declared)})"
            )
    assert found_anywhere, "no doc states the pyiceberg range; the policy lost its statement"


def test_every_extra_the_readme_names_exists():
    """The install table is a promise about `pip install iceberg-zamboni[...]`.

    A row naming an extra that was renamed or never added sends someone to a
    command that fails, and the failure looks like their mistake. Checked in
    both directions: an extra the README does not mention is one nobody can
    find, which is how `read_ahead_bytes` shipped unusable (see
    `test_the_guide_documents_every_run_control`).
    """
    import tomllib

    with (ROOT / "pyproject.toml").open("rb") as fh:
        declared = set(tomllib.load(fh)["project"]["optional-dependencies"])

    readme = (ROOT / "README.md").read_text()
    # Scoped to the extras table: other tables in this file also lead with a
    # code span (the CI jobs, for one), so matching document-wide would compare
    # job names against package extras.
    heading = "### Optional Package Extensions"
    assert heading in readme, f"README lost {heading!r}; this check has no table to read"
    section = readme.split(heading, 1)[1].split("\n### ", 1)[0]
    named = set(re.findall(r"^\| `([a-z][a-z0-9-]*)` \|", section, re.M))

    assert named, "the extras table has no rows; it lost its first column"
    assert not (named - declared), (
        f"README names extras pyproject.toml does not declare: {sorted(named - declared)}"
    )
    assert not (declared - named), (
        f"pyproject.toml declares extras the README does not name: {sorted(declared - named)}"
    )


def test_the_readme_probe_table_is_what_doctor_reports():
    """#312: the table said "eight probes" and "on a checkout of this
    repository" long after `doctor` printed twelve, and one answer was wrong.

    Rows are held to `PROBE_LABELS`, the labels `doctor` prints, in its order,
    in both directions. Answers depend on the installed build, so the column
    checked is the one for the build this run declares: the fork on a
    checkout, stock on CI's consumer job (`ZAMBONI_EXPECT_BUILD=stock`). Each
    column is compared with `detect()`, not with a literal.
    """
    from tests.conftest import library_honours_spec_expected
    from zamboni.capabilities import PROBE_LABELS, detect

    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    heading = "## Capability detection, not version checks"
    assert heading in readme, f"README lost {heading!r}; this check has no table to read"
    section = readme.split(f"\n{heading}\n", 1)[1].split("\n## ", 1)[0]
    rows = [
        [cell.strip() for cell in line.strip().strip("|").split("|")]
        for line in section.splitlines()
        if line.startswith("| `")
    ]
    assert rows, "the probe table has no rows; it lost its first column"

    assert [row[0].strip("`") for row in rows] == [label for label, _ in PROBE_LABELS], (
        "the README's probe rows are not doctor's labels, in doctor's order"
    )

    column = 2 if library_honours_spec_expected() else 3
    build = "fork" if column == 2 else "stock"
    caps = detect()
    documented = {row[0].strip("`"): row[column] for row in rows}
    wrong = {
        label: (documented[label], getattr(caps, name))
        for label, name in PROBE_LABELS
        if documented[label] != ("yes" if getattr(caps, name) else "no")
    }
    assert not wrong, f"the README's {build} column disagrees with this build: {wrong}"


def test_the_dev_stack_warehouse_is_the_combination_its_readme_claims():
    """dev-stack/README.md says this warehouse has STS *and* signing enabled.

    Not a restatement of the source: the claim rests on an absence. Lakekeeper's
    `remote-signing-enabled` defaults to `true`, so leaving it out of the storage
    profile turns it on, and the README's four-combination table places this
    stack in the both-enabled row on exactly that basis. Someone setting the
    field explicitly -- in either direction -- moves the stack to a different row
    and makes the table wrong, silently, because nothing about the stack
    misbehaves.
    """
    bootstrap = (ROOT / "dev-stack" / "bootstrap.py").read_text()
    profile = bootstrap[
        bootstrap.index('"storage-profile"') : bootstrap.index('"storage-credential"')
    ]

    assert '"sts-enabled"' in profile, (
        "the storage profile no longer sets sts-enabled, which is required and has no "
        "default -- dev-stack/README.md's matrix and bootstrap.py's own warning are both wrong now"
    )
    assert "remote-signing-enabled" not in profile, (
        "the storage profile now sets remote-signing-enabled explicitly, so this stack is "
        "no longer the 'both enabled, by Lakekeeper's default' row that dev-stack/README.md "
        "describes. Update the four-combination table to say which row it is now"
    )


def test_the_reclaim_page_names_every_credential_mode_and_no_invented_setting():
    """The operator page tells someone what to put in `.env`. It has to be current.

    Two ways it rots. A `ZAMBONI_*` variable could be renamed, leaving the page
    naming something that does nothing -- and the failure is silent, because an
    unrecognised variable is simply not read. A fourth `CredentialUse` mode could
    be added and left undocumented, which is worse than a wrong name: the page
    would read as a complete list of the choices when it is not.

    So the modes are derived from the enum rather than compared to a literal
    list, per CONTRIBUTING rule 2.
    """
    from zamboni.session import CredentialUse

    page = (DOCS / "reclaiming-storage.md").read_text()

    named = set(re.findall(r"`(ZAMBONI_[A-Z0-9_]+)`", page))
    source = " ".join(p.read_text() for p in (ROOT / "src").rglob("*.py"))
    unknown = {v for v in named if v not in source}
    assert not unknown, f"reclaiming-storage.md names settings that no longer exist: {unknown}"

    documented = set(re.findall(r"`(always|reclaim-only|never)`", page))
    assert documented == {mode.value for mode in CredentialUse}, (
        "reclaiming-storage.md presents the credential modes as a complete list; "
        f"it names {sorted(documented)} and CredentialUse has "
        f"{sorted(mode.value for mode in CredentialUse)}"
    )


#: Read by the code but deliberately absent from `env.sample`. Each entry needs
#: a reason, because the default is that an operator should be able to discover
#: every setting from the template.
_NOT_IN_ENV_SAMPLE = {
    # The demo picks its own catalog; `zamboni-demo` is a narrative, not a
    # deployment, and its settings would be noise in a production template.
    "ZAMBONI_DEMO_CATALOG",
}


def test_env_sample_declares_every_variable_the_code_reads():
    """The template is how an operator discovers what can be set.

    Two ways it goes wrong and neither is visible at runtime. A variable the code
    reads but the sample omits is simply undiscoverable -- nothing fails, the
    feature just never gets used. A variable the sample names but the code does
    not read is worse: it is *set*, it looks configured, and it does nothing.

    That second one was real. `env.sample` carried `ZAMBONI_OAUTH_SERVER_URI`
    while the code reads `ZAMBONI_OAUTH2_SERVER_URI`, so anyone who configured a
    token endpoint from the template got PyIceberg's guessed one instead -- the
    exact deprecation ELT-513 is about, arriving silently.
    """
    read = set()
    for path in (ROOT / "src").rglob("*.py"):
        read |= set(re.findall(r"ZAMBONI_[A-Z0-9_]+", path.read_text()))
    declared = set(re.findall(r"ZAMBONI_[A-Z0-9_]+", (ROOT / "env.sample").read_text()))

    undiscoverable = read - declared - _NOT_IN_ENV_SAMPLE
    assert not undiscoverable, (
        f"env.sample does not mention {sorted(undiscoverable)}, so nothing tells an "
        "operator these exist. Add them, or name them in _NOT_IN_ENV_SAMPLE with a reason"
    )

    inert = declared - read
    assert not inert, (
        f"env.sample names {sorted(inert)}, which nothing in src/ reads -- setting one "
        "looks like configuration and does nothing. Check the spelling against the code"
    )


def test_the_public_surface_table_names_only_public_objects():
    """The guide's surface table says "everything in `zamboni.__all__` is
    supported"; then it lists the objects. Nothing checked that the second half
    kept that promise, and it had already drifted -- `RunCounters` was added to
    the table by ZMBNI-117 and exported from nowhere, so a reader following the
    guide got an ImportError from a documented name.

    Reads the first column of the table under "### The public surface", which is
    the one whose preamble makes the claim.
    """
    import zamboni

    guide = (DOCS / "user_guide.md").read_text(encoding="utf-8")
    section = guide.split("### The public surface", 1)[1].split("\n## ", 1)[0]

    named: set[str] = set()
    for line in section.splitlines():
        if not line.startswith("|") or line.startswith("| ---") or "| Object |" in line:
            continue
        cell = line.split("|")[1]
        for match in re.findall(r"`([^`]+)`", cell):
            # `maintain(session, ...)` and `available_engines()` name the object
            # and show how it is called; `A / B` and `A, B, …` list several.
            for name in re.split(r"[/,]", match.split("(")[0]):
                name = name.strip().strip("*")
                if name and name != "…":
                    named.add(name)

    assert named, "the surface table was not found; has the heading changed?"
    missing = sorted(name for name in named if name not in zamboni.__all__)
    assert not missing, (
        "the guide documents these as public, but they are not in zamboni.__all__: "
        f"{missing}. Either export them or stop calling them supported."
    )


def cron_lines() -> list[tuple[str, str]]:
    """Every crontab entry in a ```cron block, skipping comments and blank lines.

    The frozen backlog is excluded: its hash is pinned, so it cannot be corrected
    and is not read as instructions.
    """
    found = []
    for doc in all_docs():
        if doc.name == "tasks_historical.md":
            continue
        for block in re.findall(r"```cron\n(.*?)```", doc.read_text(encoding="utf-8"), re.S):
            for line in block.splitlines():
                if line.strip() and not line.lstrip().startswith("#"):
                    found.append((doc.name, line))
    return found


def test_every_documented_crontab_line_spreads_the_load_and_guards_overlap():
    """A crontab example is copied whole, by many tenants, from one template --
    which is the job-storm case (ZMBNI-144). So every one shows the spread and
    the overlap guard devops.md §1 explains, rather than leaving the safe form
    to the one section that argues for it.

    And each is one line. Two examples ended a line with `\\`, which crontab(5)
    says it does not support ("There is no way to split a single command line
    onto multiple lines"). `%` is refused too: cron turns it into a newline.
    """
    lines = cron_lines()
    assert lines, "no ```cron blocks found; has the fence changed?"
    for doc, line in lines:
        assert not line.rstrip().endswith("\\"), f"{doc}: a crontab line cannot continue: {line}"
        assert "%" not in line, f"{doc}: cron turns % into a newline: {line}"
        if "zamboni" not in line:
            continue
        assert "sleep $(shuf -i " in line, f"{doc}: no randomised start (devops.md §1): {line}"
        assert "flock -n " in line, f"{doc}: no overlap guard (devops.md §1): {line}"
        assert line.index("sleep") < line.index("flock"), (
            f"{doc}: sleep before flock, so tonight's sleeping copy does not hold the lock: {line}"
        )


def _markdown_rows(doc: str, heading: str) -> list[list[str]]:
    """The body rows of every table under `heading`, up to the next heading."""
    text = (DOCS / doc).read_text(encoding="utf-8")
    section = text.split(f"\n{heading}\n", 1)[1].split("\n## ", 1)[0]
    return [
        [cell.strip() for cell in line.strip().strip("|").split("|")]
        for line in section.splitlines()
        if line.startswith("|") and not line.startswith("|---")
    ][1:]


def test_the_documented_sizing_defaults_are_the_code_defaults():
    """#216 was a default documented as 1 that the config path resolved to off.
    The table in table-config.md is where an operator reads the default, so it
    is checked against the value a table with no sizing keys actually gets --
    through `for_table`, not the dataclass, since the dataclass was right all
    along and the merge was not."""
    from zamboni.config import DEFAULT_TARGET_FILE_SIZE_BYTES
    from zamboni.tableconfig import TableConfig

    rows = _markdown_rows("table-config.md", "## Sizing")
    documented = {row[0].strip("`"): row[1] for row in rows if len(row) == 3}
    assert set(documented) == {
        "target_file_size_bytes",
        "min_input_files",
        "delete_ratio_threshold",
        "delete_file_threshold",
        "skip_partitions_newer_than_windows",
    }, "the Sizing table's rows changed; update this check with them"

    config = TableConfig.from_dict(
        {"version": 2, "warehouse": "acme", "namespaces": {"db": {"tables": {"t": {}}}}}
    )
    got = config.for_table("db.t")
    assert documented["min_input_files"] == str(got.min_input_files)
    assert documented["skip_partitions_newer_than_windows"] == str(
        got.skip_partitions_newer_than_windows
    )
    assert documented["delete_ratio_threshold"] == str(got.delete_ratio_threshold)
    assert documented["delete_file_threshold"] == str(got.delete_file_threshold)
    assert got.target_file_size_bytes is None
    assert documented["target_file_size_bytes"].endswith(
        f"else {DEFAULT_TARGET_FILE_SIZE_BYTES // 2**20} MiB"
    )


def test_the_documented_inheritance_examples_resolve_as_documented():
    """Each row of table-config.md's inheritance table is two config fragments
    and a claimed `path = value`. Run it, so the table cannot keep describing a
    merge that #216 and #220 replaced.

    The claim is read off the merged block (`for_table(...).as_block()`), in the
    file's own spelling, so `null` and `[]` compare as the doc writes them."""
    import json

    from zamboni.tableconfig import TableConfig

    def block(cell: str) -> dict:
        if cell == "nothing":
            return {}
        assert cell.startswith("`") and cell.endswith("`"), f"not a fragment: {cell!r}"
        return json.loads("{" + cell.strip("`") + "}")

    rows = _markdown_rows("table-config.md", "## Inheritance")
    assert len(rows) >= 8, "the inheritance table lost its rows, or the extraction stopped matching"
    for defaults_cell, table_cell, claim in rows:
        found = re.match(r"`([a-z_.]+) = (.+?)`", claim)
        assert found, f"no `path = value` in inheritance claim {claim!r}"
        path, expected = found.group(1).split("."), json.loads(found.group(2))
        config = TableConfig.from_dict(
            {
                "version": 2,
                "warehouse": "acme",
                "defaults": block(defaults_cell),
                "namespaces": {"db": {"tables": {"t": block(table_cell)}}},
            }
        )
        config.validate()
        got = config.for_table("db.t").as_block()
        for key in path:
            got = got[key]
        assert got == expected, f"inheritance row {defaults_cell} | {table_cell}: got {got!r}"


# -- gh agile spellings ----------------------------------------------------------

#: Every `gh agile` spelling gh-agile v0.4.0 retired (its docs/release-v0.4.0.md
#: table, AGILE-200), with what replaced it. Copied rather than read because that
#: repository is private and CI has no gh-agile installed. #228.
RETIRED_GH_AGILE = (
    (
        (
            r"gh agile (?:initiative|epic|story|task)\s+"
            r"(?!(?:create|list|view|reconcile)\b|-h\b|--help\b)"
        ),
        "`<level> create -t TITLE` (a title is never positional)",
    ),
    (r"gh agile (?:move|set|fix|plan|hooks|setup)\b", "`issue move|edit|reconcile`, or `init`"),
    (r"gh agile board show\b", "`board view`"),
    (r"gh agile board create --name\b", "`board create NAME`"),
    (
        r"gh agile project (?:create|owner|sprint-template|title-prefix)\b",
        "`init` or `project edit`",
    ),
    (r"gh agile key\b(?!\s+(?:list|add|delete)\b)", "`key list` / `key add K`"),
    (r"gh agile validate --id\b", "`issue view N`"),
    (
        r"gh agile export[^\n`]*?(?:--csv\b|--state\s|--grain both)",
        "`--format csv`, `--state-file`, `--grain issues,events`",
    ),
    (r"gh agile sync[^\n`]*?--query\b", "`sync --search`"),
    (r"gh agile issue edit[^\n`]*?--number\b", "`--value N`"),
    (r"gh agile[^\n`]*--add-assignee(?=[ \t]*(?:$|`|#|--|\)))", "`--add-assignee @me`"),
)


def gh_agile_documents() -> list[Path]:
    """The documents that teach `gh agile`, less the frozen backlog: its commands
    are history, and it is hash-pinned (`test_the_historical_backlog_is_frozen`)."""
    frozen = DOCS / "tasks_historical.md"
    return [p for p in all_docs() if p != frozen] + [ROOT / "CLAUDE.md"]


def retired_gh_agile_spellings(text: str) -> list[str]:
    found = []
    for pattern, replacement in RETIRED_GH_AGILE:
        for match in re.finditer(pattern, text, flags=re.M):
            line = text.count("\n", 0, match.start()) + 1
            found.append(f"line {line}: {match.group(0).strip()!r} -> {replacement}")
    return found


def test_no_document_spells_gh_agile_the_way_v0_4_0_retired():
    """gh-agile v0.4.0 reshaped its CLI on `gh`'s rules, and every old spelling
    now fails at argument parsing. CONTRIBUTING.md kept teaching them, which was
    found only when the documented `gh agile move N --status Done --close` was
    refused while closing #167. The release's hints naming each replacement go in
    the release after it, so the next reader would get a bare usage error. #228.
    """
    offenders = {
        doc.name: found
        for doc in gh_agile_documents()
        if (found := retired_gh_agile_spellings(doc.read_text()))
    }
    assert not offenders, f"retired gh agile spellings: {offenders}"


@pytest.mark.parametrize(
    "retired",
    [
        'gh agile story "What it is" --epic 3',
        'gh agile epic "Snapshot expiry" --key AGILE',
        "gh agile move 12 --status Done --close",
        'gh agile set --issue 12 --field Sprint --value "0005 W42-2026"',
        "gh agile hooks",
        "gh agile setup",
        "gh agile plan 12 --for 6w",
        "gh agile board show backlog",
        "gh agile board create --name Kanban",
        "gh agile project sprint-template --template 2-week",
        "`gh agile key` lists the keys",
        "gh agile validate --id 12",
        "gh agile export --csv",
        "gh agile export --grain both",
        "gh agile sync --query is:open",
        "gh agile issue edit 12 --field FR --number 3",
        "gh agile issue move 12 'In Progress' --add-assignee   # me",
    ],
)
def test_each_retired_spelling_is_recognised(retired):
    assert retired_gh_agile_spellings(retired), f"not caught: {retired}"


@pytest.mark.parametrize(
    "current",
    [
        'gh agile story create -t "What it is" --epic none',
        "gh agile epic list",
        "gh agile story --help",
        "gh agile issue move 12 'In Progress' --add-assignee @me",
        "gh agile issue close 12 --evidence -",
        "gh agile issue edit 12 --field Sprint --value @current",
        "gh agile board view backlog",
        "gh agile key list",
        "gh agile init",
        "gh agile export --format csv --state-file s.json",
        "gh agile sync --search is:open",
        "claims an unassigned issue even without `--add-assignee`; name another login",
    ],
)
def test_a_current_spelling_is_not_taken_for_a_retired_one(current):
    assert not retired_gh_agile_spellings(current), f"false positive: {current}"
