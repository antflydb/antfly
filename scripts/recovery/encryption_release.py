# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Join engine checks, migration drills and packaged statement authorization.

This runs under the release ladder. Historical writers have their own
release-specific fixtures. A selected-case report cannot satisfy this gate.
"""

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path

from . import drill_report
from . import encryption_qualification as contract
from . import local_transport as local
from . import operation_control
from . import quepaxa_enrollment as rolling
from . import quepaxa_qualification
from . import release_progress
from .authority import PinnedInventory, open_pinned
from .evidence import canonical_json_sha256, fresh_observation
from .generations import current_generations
from .zig_evidence import require_passes


_SCALE = re.compile(
    r"paged activation backend=(?P<backend>raft|quepaxa) ranges=(?P<ranges>[1-9][0-9]*) pages=(?P<pages>[1-9][0-9]*) "
    r"largest_page_bytes=(?P<largest_page_bytes>[1-9][0-9]*) "
    r"compact_bytes=(?P<compact_bytes>[1-9][0-9]*) "
    r"partial_snapshot_bytes=(?P<partial_snapshot_bytes>[1-9][0-9]*) "
    r"issuers=(?P<issuers>[1-9][0-9]*) "
    r"prepare_wire_bytes=(?P<prepare_wire_bytes>[1-9][0-9]*) "
    r"page_wire_bytes=(?P<page_wire_bytes>[1-9][0-9]*) "
    r"activation_wire_bytes=(?P<activation_wire_bytes>[1-9][0-9]*) "
    r"checkpoint_index=(?P<checkpoint_index>[1-9][0-9]*) "
    r"reopened_index=(?P<reopened_index>[1-9][0-9]*)"
)


def _activation_scale(line, backend):
    match = _SCALE.fullmatch(line)
    if not match or match["backend"] != backend:
        raise ValueError("malformed activation scale evidence")
    sizes = {
        key: int(value) for key, value in match.groupdict().items() if key != "backend"
    }
    # A checkpoint contains many pages. The frame cap applies separately
    # to PREPARE, each page and ACTIVATE, never to the whole checkpoint.
    limit = 4 << 20
    # This fixture checkpoints after all but the last full SWP1 page.
    # Each page holds 64 ML-DSA-87 public keys and signatures plus the
    # header defined in metadata/storage/statement_evidence.zig. A tiny
    # measurement cannot demonstrate cold recovery of the staged vector.
    full_page = 57 + 64 * (2592 + 4627)
    # This is the first SAP1 activation (no predecessor). Its header is
    # followed by one range, position, compact seal and prefix slot per
    # owner. An unmounted range still has a zero-filled prefix slot.
    compact_header = 4 + 32 + 32 + 5 * 8 + 4
    receipt = 168 + 2 * 8 + (64 + 32) + 32
    compact = compact_header + 4096 * receipt
    # afmd1, command tag and counted payload. PREPARE uses variable-size
    # JSON, but commits at least the 32-byte bounds of every range.
    frame = 5 + 1 + 4
    if not (
        sizes["ranges"] == 4096
        and sizes["pages"] == 64
        # Initialization, PREPARE, pages except the tail, one duplicate.
        and sizes["checkpoint_index"] == 2 + sizes["pages"]
        # Incomplete activation, stale and damaged tails with their
        # activation attempts, corrected tail, two activations and replay.
        and sizes["reopened_index"] == sizes["checkpoint_index"] + 9
        and sizes["issuers"] == 3
        and sizes["largest_page_bytes"] == full_page <= 512 << 10
        and (sizes["pages"] - 1) * full_page <= sizes["partial_snapshot_bytes"] < 2**64
        and frame + sizes["ranges"] * 32 <= sizes["prepare_wire_bytes"] <= limit
        and sizes["page_wire_bytes"] == frame + full_page <= limit
        and sizes["compact_bytes"] == compact
        and sizes["activation_wire_bytes"] == frame + compact <= limit
    ):
        raise ValueError("invalid activation scale evidence")
    return sizes


def engine_checks(lines):
    """Read the bounds and result from the same completed Zig test."""
    if contract.READER_TESTS.keys() != contract.CAPABILITIES.keys():
        raise ValueError("missing retained-reader backend")
    return _measured_checks(
        lines,
        (
            *contract.READER_TESTS.values(),
            *contract.STORAGE_TESTS,
            *contract.AUTHORIZATION_TESTS,
        ),
    )


def activation_checks(lines):
    """Check both proof fixtures in isolation. Cannot issue a release report."""
    return _measured_checks(lines, ())["activation_scale"]


def _measured_checks(lines, additional):
    # Both profiles measure their own frames in a separate, fixed-backend
    # cold recovery. A Raft measurement cannot attest a QuePaxa prefix.
    voters = {
        name for name, caps in contract.CAPABILITIES.items() if contract.VOTERS <= caps
    }
    profiles = {test: backend for backend, test in contract.PROOF_TESTS.items()}
    if set(profiles.values()) != voters:
        raise ValueError("missing activation scale backend")
    required = (*profiles, *additional)
    scale = {}
    pending = None

    def observe(name, line):
        nonlocal pending
        if name not in profiles:
            return
        backend = profiles[name]
        if line.startswith("paged activation "):
            if pending is not None:
                raise ValueError("duplicate activation scale evidence")
            pending = _activation_scale(line, backend)
        elif line == "OK":
            if pending is None:
                raise ValueError("missing activation scale evidence")
            # The isolated job invokes the target once. Combined component
            # logs can include a repeated successful build, but no later
            # measurement may silently replace its earlier checkpoint.
            if backend in scale and (not additional or scale[backend] != pending):
                raise ValueError("duplicate or conflicting activation scale evidence")
            scale[backend], pending = pending, None

    checks = require_passes(lines, required, observe=observe, exact_suite=profiles)
    return {"engine_checks": checks, "activation_scale": scale}


def require_matrix(report, scope, pins, cases, key=None):
    digests = {"antfly": pins["antfly"][1]}
    if scope == rolling.FOCUS:
        digests["hosted_catalog_recovery"] = pins["hosted_catalog_recovery"][1]
    drill_report.require_matrix(report, scope, digests, cases, key)


def _matches_receipt(row, expected):
    # JSON floats and booleans can compare equal to integer counts or statuses.
    return (
        isinstance(row, dict)
        and row == expected
        and all(type(row[key]) is type(value) for key, value in expected.items())
    )


def _require_volumes(report, cases, *, remounts=None):
    expected = {
        **local.volume_environment(),
        "verified_cases": len(cases),
    }
    # A mounted workspace is required even when no cold remount was attempted.
    if remounts != 0:
        expected["verified_remounts"] = len(cases) if remounts is None else remounts
    if not _matches_receipt(report.get("volume_recovery"), expected):
        raise ValueError(f"incomplete or mismatched volumes for {report['scope']}")


def _require_revocations(report, cases):
    # A passing node name alone cannot establish that the grant was revoked
    # after the owner finished its read. Use the same case-specific status
    # sequences as the JUnit verifier, including the active standby SQL fence.
    expected = {
        case: steps
        for case in cases
        if (steps := local.query_revocation_steps(case.split("::", 1)[1]))
    }
    observed = report.get("query_revocation")
    if not isinstance(observed, dict) or observed.keys() != expected.keys():
        raise ValueError("incomplete packaged revocation evidence")
    for case, steps in expected.items():
        rows = observed[case]
        if not isinstance(rows, dict) or rows.keys() != steps.keys():
            raise ValueError(f"incomplete packaged revocation checks for {case}")
        for step, allowed in steps.items():
            codes = rows[step]
            if (
                not isinstance(codes, list)
                or not all(type(code) is int for code in codes)
                or ":".join(map(str, codes)) not in allowed
            ):
                raise ValueError(
                    f"invalid packaged revocation outcome for {case}/{step}"
                )
    return observed


def _controller_takeover(report, pins):
    focus = contract.TAKEOVER_FOCUS
    require_matrix(
        report,
        f"local-loopback/{focus}",
        pins,
        contract.TAKEOVER_NODES,
        "replica_takeovers",
    )
    _require_volumes(report, contract.TAKEOVER_NODES)
    contract.validate_takeovers(report["replica_takeovers"])
    drill_report.require_fields(report, "replica_takeovers", "volume_recovery")


def _remote_reads(report, pins):
    focus = local.REMOTE_DOCUMENT_FOCUS
    voters = {
        backend
        for backend, capabilities in contract.CAPABILITIES.items()
        if contract.VOTERS <= capabilities
    }
    cases = {
        "test_remote_document_revocation.py::"
        f"test_remote_document_grant_revocation[{backend}]"
        for backend in voters
    }
    require_matrix(report, f"local-loopback/{focus}", pins, cases)
    checked = _require_revocations(report, cases)
    grants = report.get("remote_document_grants")
    if not isinstance(grants, dict) or grants.keys() != voters:
        raise ValueError("incomplete packaged remote voter evidence")
    for backend, surfaces in grants.items():
        if (
            not isinstance(surfaces, dict)
            or surfaces.keys() != local.REMOTE_DOCUMENT_STATUS.keys()
        ):
            raise ValueError(f"incomplete remote grant coverage for {backend}")
        for surface, row in surfaces.items():
            if not isinstance(row, dict) or not _matches_receipt(
                row,
                local.remote_document_receipt(
                    surface, row.get("key_withdrawal_status")
                ),
            ):
                raise ValueError(
                    f"invalid remote grant outcome for {backend}/{surface}"
                )
    required = {
        prefix + mode
        for mode in contract.MODES
        for prefix in ("remote-sql-", "remote-sql-same-key-")
    }
    if not all(required <= checked.get(case, {}).keys() for case in cases):
        raise ValueError("incomplete packaged retained SQL reads")
    drill_report.require_fields(report, "query_revocation", "remote_document_grants")


def _standby_promotion(report, pins):
    focus = local.STANDBY_FOCUS
    cases = local.expected_cases(local.FOCUSED[focus])
    require_matrix(report, f"local-loopback/{focus}", pins, cases)
    checked = _require_revocations(report, cases)
    _require_volumes(report, cases)

    # SQL is admitted before seeding. The active HA listener fences SQL
    # POST. Check retained pages and projections through cold promotion.
    statement = f"test_standby.py::{local.STANDBY_STATEMENT_CASE}"
    required = {
        name
        for mode in contract.MODES
        for name in (
            f"seed-sql-{mode}",
            f"streamed-{mode}-projection",
            f"streamed-retained-{mode}",
            f"cold-promoted-resume-{mode}",
        )
    }
    for role in ("primary", "promoted", "cold-promoted"):
        required.update((f"{role}-statement", f"{role}-digest-index"))
        for mode in contract.MODES:
            required.update(
                (
                    f"{role}-{mode}-projection",
                    f"{role}-retained-{mode}",
                    f"{role}-authorized-page-{mode}",
                    f"{role}-sql-guard-{mode}",
                )
            )
    if not required <= checked.get(statement, {}).keys():
        raise ValueError("incomplete standby projection or SQL fence evidence")
    drill_report.require_fields(report, "query_revocation", "volume_recovery")


def _migration(report, pins):
    require_matrix(
        report,
        f"local-loopback/{contract.FOCUS}",
        pins,
        contract.NODES,
        "encryption_migrations",
    )
    _require_volumes(report, contract.NODES)
    contract.validate_migrations(report["encryption_migrations"])
    drill_report.require_fields(report, "encryption_migrations", "volume_recovery")


def _enrollment(report, pins):
    require_matrix(report, rolling.FOCUS, pins, rolling.CASES, "quepaxa_enrollment")
    if report.get("complete") is not True:
        raise ValueError("incomplete rolling enrollment")
    rolling.validate_enrollments(report["quepaxa_enrollment"])
    drill_report.require_fields(report, "complete", "quepaxa_enrollment")


def _verifier_archive(report, pins):
    cases = local.expected_cases(local.VERIFIER_ARCHIVE)
    require_matrix(report, f"local-loopback/{local.VERIFIER_FOCUS}", pins, cases)
    if report.get("released_proofs") != local.released_proof_receipt():
        raise ValueError("invalid released proof fixture evidence")
    drill_report.require_fields(report, "released_proofs")


def _statement_pages(report, pins):
    require_matrix(report, f"local-loopback/{local.PAGE_FOCUS}", pins, local.PAGE_CASES)
    local.validate_statement_pages(report.get("statement_pages"), local.PAGE_CASES)
    drill_report.require_fields(report, "statement_pages")


def _catalog_rotation(report, pins):
    cases = {local.COMPACTED_CATALOG_CASE, quepaxa_qualification.REBUILD_CASE}
    require_matrix(
        report, f"local-loopback/{local.COMPACTED_CATALOG_FOCUS}", pins, cases
    )
    _require_volumes(report, cases, remounts=1)
    local.validate_catalog_snapshots(report)
    quepaxa_qualification.validate_catalog_rebuild(report)
    drill_report.require_fields(
        report,
        local.CATALOG_CASES[local.COMPACTED_CATALOG_CASE],
        local.CATALOG_SNAPSHOTS,
        quepaxa_qualification.CATALOG_REBUILD,
        "volume_recovery",
    )


def _voter_grants(report, pins):
    # Cover the original reader and the separately authorized control through
    # replacement and cold rejoin on both backends, for both storage modes.
    cases = local.VOTER_GRANT_CASES
    key = "voter_read_grants"
    require_matrix(
        report, f"local-loopback/{local.VOTER_GRANT_FOCUS}", pins, cases, key
    )
    _require_volumes(report, cases, remounts=0)
    images = set()
    for name, row in report[key].items():
        local.validate_voter_read_grants(name, row, images)
    drill_report.require_fields(report, "volume_recovery", key)


def _managed_grants(report, pins):
    cases = local.MANAGED_SQL_CASES
    key = "managed_sql_grants"
    require_matrix(
        report, f"local-loopback/{local.MANAGED_SQL_FOCUS}", pins, cases, key
    )
    _require_volumes(report, cases, remounts=0)
    for name, row in report[key].items():
        local.validate_managed_sql_grants(name.split("::", 1)[1], row)
    drill_report.require_fields(report, "volume_recovery", key)


def _derived_drill(focus, consensus):
    # The backend and full matrix come from the release contract, never the
    # submitted case names. A focused subset can still run independently.
    backend = consensus.lower()
    cases = local.expected_cases(local.derived_matrix(f"encrypted-{backend}"))
    fields = {"derived_storage", "query_revocation"}
    statements = {}
    if consensus == "QuePaxa":
        fields.add("quepaxa_statement_grants")
        statements = dict.fromkeys(
            local.QUEPAXA_STATEMENT_CASES, local.QUEPAXA_STATEMENT_GRANT
        )

    def verify(report, pins):
        require_matrix(
            report, f"local-loopback/{focus}", pins, cases, "derived_storage"
        )
        expected = local.DERIVED_STORAGE_RECEIPTS[consensus]
        if any(receipt != expected for receipt in report["derived_storage"].values()):
            raise ValueError(f"invalid packaged {consensus} derived storage evidence")
        _require_revocations(report, cases)
        if report.get("quepaxa_statement_grants", {}) != statements:
            raise ValueError(f"invalid packaged {consensus} derived grant evidence")
        drill_report.require_fields(report, *fields)

    return f"{backend}_derived_grants", focus, verify


def verify_storage_report(focus, report, digests):
    """Validate one complete native storage drill in either audit."""
    from . import local_cluster

    if focus not in (local.LOCAL_STORAGE_FOCUS, local.LOCAL_VOLUME_FOCUS):
        raise ValueError("unexpected local storage scope")
    cases = local.expected_cases(local.FOCUSED[focus])
    field = "local_storage_recovery"
    drill_report.require_matrix(
        report, f"local-loopback/{focus}", digests, cases, field
    )
    if focus == local.LOCAL_VOLUME_FOCUS:
        _require_volumes(report, cases, remounts=0)
        drill_report.require_fields(report, field, "volume_recovery")
    else:
        drill_report.require_fields(report, field)
    local_cluster.verify_run(report, local.LOCAL_STORAGE_CASES, digests["antfly"])


def _storage_drill(name, focus):
    def check(report, pins):
        verify_storage_report(focus, report, {"antfly": pins["antfly"][1]})

    return name, focus, check


# Run and replay share the same ordered checks. Validate each scope before
# admitting the next drill. No receipt can replace a missing or partial scope.
_DRILLS = (
    ("migration", contract.FOCUS, _migration),
    ("controller_takeover", contract.TAKEOVER_FOCUS, _controller_takeover),
    ("rolling_enrollment", rolling.FOCUS, _enrollment),
    ("remote_reads", local.REMOTE_DOCUMENT_FOCUS, _remote_reads),
    ("standby_promotion", local.STANDBY_FOCUS, _standby_promotion),
    ("verifier_archive", local.VERIFIER_FOCUS, _verifier_archive),
    ("statement_paging", local.PAGE_FOCUS, _statement_pages),
    ("catalog_rotation", local.COMPACTED_CATALOG_FOCUS, _catalog_rotation),
    ("voter_grants", local.VOTER_GRANT_FOCUS, _voter_grants),
    ("managed_grants", local.MANAGED_SQL_FOCUS, _managed_grants),
    _derived_drill(local.RAFT_DERIVED_FOCUS, "Raft"),
    _derived_drill(local.QUEPAXA_DERIVED_FOCUS, "QuePaxa"),
    _storage_drill("local_storage", local.LOCAL_STORAGE_FOCUS),
    _storage_drill("volume_replacement", local.LOCAL_VOLUME_FOCUS),
)
_SCOPE = "local-loopback/encryption-release"


def _component_lines(stream, candidate_sha256):
    """Require one final ladder binding for both live qualification and audit."""
    bound = False
    for line in stream:
        if line.lstrip().startswith(b"antfly-encryption-release"):
            if bound:
                raise ValueError("duplicate release candidate binding")
            match = re.fullmatch(
                rb"antfly-encryption-release candidate_sha256=([0-9a-f]{64})\n", line
            )
            if not match:
                raise ValueError("malformed release candidate binding")
            if match[1] != candidate_sha256.encode("ascii"):
                raise ValueError(
                    "inconsistent release inputs (candidate digest mismatch)"
                )
            bound = True
        elif bound:
            raise ValueError("release candidate binding must be final")
        else:
            yield line.decode(errors="replace")
    if not bound:
        raise ValueError("missing release candidate binding")


def _components(resolved_binary, component_log, driver):
    inputs = {
        "antfly": resolved_binary,
        "components": component_log.resolve(strict=True),
        # fingerprint hashes the resolved file. Keep observing the supplied
        # path too, in case a mount switches to a different generation.
        "hosted_catalog_recovery": driver.absolute(),
    }
    pins = {key: local.fingerprint(path) for key, path in inputs.items()}
    log = inputs["components"], pins["components"][0]
    with open_pinned((log,)) as (stream, _):
        engine = engine_checks(_component_lines(stream, pins["antfly"][1]))
    return inputs, pins, engine


def _drill_sources():
    """Inventory local Python entry points, fixtures and shared helpers.

    Include the module names as well as the files so adding a fixture
    also starts a new run. Ignore outputs, virtual environments and bytecode.
    """
    modules = Path(__file__).resolve().parent
    roots = {
        "recovery": modules,
        "scripts": modules.parent,
        "consensus": rolling.BENCH,
        "e2e": local.E2E,
    }
    # Include indirect imports such as the catalog fixture used by the
    # stopped-voter inventory helper. Keep the import paths in the bundle
    # and pin every required file even on a host with a partial checkout.
    sources = {
        f"scripts/{name}": modules.parent / name
        for name in (
            "fixtures/quepaxa_catalog.py",
            "test_collect_quepaxa_catalog_inventory.py",
            "test_collect_quepaxa_data_inventory.py",
            "test_managed_lifecycle.py",
            "test_quepaxa_journals.py",
            "test_verify_gcs_native_copies.py",
        )
    }
    for area, root in roots.items():
        operation_control.check()
        for path in root.iterdir():
            if area == "scripts" and path.name.startswith("test_"):
                continue
            if path.suffix == ".py" or (
                area == "e2e"
                and path.name in {"pyproject.toml", "uv.lock", "pytest.ini"}
            ):
                sources[f"{area}/{path.name}"] = path
    for name, path in local.released_proof_sources().items():
        sources[f"proof/v{local.RELEASED_CLI_VERSION}/{name}"] = path
    return sources


def _input_generations(inputs, pins):
    return tuple((path, pins[name][0]) for name, path in inputs.items())


def _pin_fixtures():
    sources = _drill_sources()
    fixtures = {}
    for name, path in sources.items():
        operation_control.check()
        fixtures[name] = local.fingerprint(path)
    # Only relative names and content hashes travel between build hosts.
    # The checkpoint identity below also includes local file generations.
    digest = canonical_json_sha256({name: pin[1] for name, pin in fixtures.items()})
    return sources, fixtures, digest


def fixture_digest():
    """Identify a reviewed checkout before starting or auditing a run."""
    sources, fixtures, digest = _pin_fixtures()
    _check_inputs(_input_generations(sources, fixtures), sources)
    return digest


def _check_fixture_digest(actual, expected):
    if not isinstance(actual, str) or not re.fullmatch("[0-9a-f]{64}", actual):
        raise ValueError("invalid release fixture digest")
    if expected is not None and actual != expected:
        raise ValueError("release fixture digest differs from approved inputs")


def retained_report_digest(path, driver, fixtures_sha256):
    """Bind the ladder's saved files to the completed run before logging its digest."""
    source = PinnedInventory.load(path)
    generation, digest = local.fingerprint(driver)
    report = source.document
    _check_fixture_digest(report["fixtures_sha256"], fixtures_sha256)
    if (
        report["sha256"]["hosted_catalog_recovery"] != digest
        or report["rolling_enrollment"]["sha256"]["hosted_catalog_recovery"] != digest
    ):
        raise ValueError("archived enrollment driver differs from the completed run")
    _check_inputs((*source.pins, (driver, generation)))
    return source.sha256


def _check_inputs(generations, sources=None):
    if sources is not None and sources != _drill_sources():
        raise ValueError("release drill sources changed during verification")
    if not current_generations(generations, check=operation_control.check):
        raise ValueError("release inputs changed during verification")
    operation_control.check()


def _review(pins, started, collect, generations, *, sources=None, boundary=None):
    cursor = started
    reports = {}
    passed = []
    storage_identities = set()
    for name, focus, verify in _DRILLS:
        # Preserve the caller's original deadline and cancellation. Check
        # the same file generations even when two builds have identical bytes.
        _check_inputs(generations, sources)
        report = collect(name, focus)
        _check_inputs(generations, sources)
        verify(report, pins)
        if "local_storage_recovery" in report:
            from .local_cluster import reconcile

            # The volume drill also rotates a whole fleet. Enforce distinct
            # voters across both independently valid reports.
            reconcile(report["local_storage_recovery"].values(), storage_identities)
        start = drill_report.run_time(report.get("started_at"))
        finish = drill_report.run_time(report.get("finished_at"))
        if not cursor <= start <= finish:
            raise ValueError(f"out of order release drill for {focus}")
        cursor = finish
        reports[name] = report
        passed.extend(report["passed"])
        if boundary is not None:
            boundary(reports, finish)
    return passed, reports, cursor


def qualify(
    binary,
    component_log,
    *,
    fixtures_sha256=None,
    checkpoint_dir=None,
    resume_sha256=None,
    max_age_seconds=None,
):
    # Enrollment runs third. Check its dispatch requirement before creating
    # the first disposable volume or publishing any progress.
    candidate = rolling.packaged_executable(binary)
    inputs, pins, engine = _components(candidate, component_log, rolling.DRIVER)
    # Stop before starting clusters if the archived public proof files are
    # missing or different. An offline audit uses the pinned receipt instead.
    local.released_proof_inputs()
    if checkpoint_dir is None:
        if resume_sha256 is not None or max_age_seconds is not None:
            raise ValueError("missing release checkpoint directory")
    elif type(max_age_seconds) is not int or max_age_seconds <= 0:
        raise ValueError("checkpointing requires a positive maximum age")
    sources, fixtures, digest = _pin_fixtures()
    _check_fixture_digest(digest, fixtures_sha256)
    generations = _input_generations(inputs, pins) + _input_generations(
        sources, fixtures
    )
    if checkpoint_dir is None:
        return _qualify(
            inputs, pins, engine, generations, sources=sources, fixtures_sha256=digest
        )
    names = tuple(name for name, _, _ in _DRILLS)
    with release_progress.journal(checkpoint_dir, names) as journal:
        checkpoint = journal.load(resume_sha256)
        # Include physical generations as well as digests. Replacing the
        # candidate with an identical file starts a new qualification.
        identity = {
            "version": 1,
            "scope": _SCOPE + "/progress",
            "inputs_sha256": canonical_json_sha256(
                (pins, fixtures, engine, [(name, focus) for name, focus, _ in _DRILLS])
            ),
            "max_age_seconds": max_age_seconds,
        }
        started = datetime.now(UTC)
        previous = {}
        if journal.generations:
            if (
                not isinstance(checkpoint, dict)
                or checkpoint.keys() != {*identity, "started_at", "reports"}
                or canonical_json_sha256({k: checkpoint[k] for k in identity})
                != canonical_json_sha256(identity)
                or not isinstance(checkpoint["reports"], dict)
                or checkpoint["reports"].keys()
                != set(names[: len(journal.generations)])
            ):
                raise ValueError(
                    "inconsistent release checkpoint inputs or drill sequence"
                )
            started = drill_report.run_time(checkpoint["started_at"])
            previous = checkpoint["reports"]

        def current():
            _check_inputs(generations, sources)
            if not fresh_observation(started, datetime.now(UTC), max_age_seconds):
                raise ValueError("release checkpoint outside the accepted time window")

        def boundary(reports, finish):
            current()
            journal.check()
            if finish > datetime.now(UTC):
                raise ValueError(
                    "release drill finished outside qualification interval"
                )
            if len(journal.generations) < len(reports) < len(names):
                journal.publish(
                    {**identity, "started_at": started.isoformat(), "reports": reports},
                    current,
                )

        boundary({}, started)
        result = _qualify(
            inputs,
            pins,
            engine,
            generations,
            sources=sources,
            fixtures_sha256=digest,
            started=started,
            previous=previous,
            boundary=boundary,
        )
        current()
        journal.check()
        return result


def _qualify(
    inputs,
    pins,
    engine,
    generations,
    *,
    sources,
    fixtures_sha256,
    started=None,
    previous=None,
    boundary=None,
):
    def run(name, focus):
        # Always re-enter _review. Cached results get the same case, receipt,
        # chronology and storage checks as a fresh run and an offline audit.
        if previous is not None and name in previous:
            return previous[name]
        if focus == rolling.FOCUS:
            return rolling.qualify(inputs["antfly"], pins["antfly"][1])
        return local.qualify_focused(inputs["antfly"], focus)

    started = started or datetime.now(UTC)
    passed, reports, finished = _review(
        pins, started, run, generations, sources=sources, boundary=boundary
    )
    result = local.report_run(
        _SCOPE,
        inputs,
        pins,
        started,
        passed,
        {"fixtures_sha256": fixtures_sha256, **engine, **reports},
    )
    if finished > drill_report.run_time(result["finished_at"]):
        raise ValueError("release drill finished outside qualification interval")
    _check_inputs(generations, sources)
    return result


def audit(
    binary,
    component_log,
    path,
    sha256,
    max_age_seconds,
    *,
    enrollment_driver=None,
    fixtures_sha256=None,
):
    """Reconcile an independently pinned report without running any tools."""
    source = PinnedInventory.load(path)
    if source.sha256 != sha256:
        raise ValueError("release report differs from approved digest")
    report = source.document
    # An archived driver is evidence only. Only qualify() can run drills,
    # and it always selects the driver in this checkout.
    driver = rolling.DRIVER if enrollment_driver is None else enrollment_driver
    inputs, pins, engine = _components(
        binary.resolve(strict=True), component_log, driver
    )
    expected = {key: pin[1] for key, pin in pins.items()}
    if (
        not isinstance(report, dict)
        or report.keys()
        != {
            "version",
            "scope",
            "started_at",
            "finished_at",
            "sha256",
            "fixtures_sha256",
            "passed",
            *engine,
            *(name for name, _, _ in _DRILLS),
        }
        or type(report["version"]) is not int
        or report["version"] != 1
        or report["scope"] != _SCOPE
        or report["sha256"] != expected
        or canonical_json_sha256({k: report[k] for k in engine})
        != canonical_json_sha256(engine)
    ):
        raise ValueError("inconsistent release inputs or component results")
    _check_fixture_digest(report["fixtures_sha256"], fixtures_sha256)
    start = drill_report.run_time(report["started_at"])
    finish = drill_report.run_time(report["finished_at"])
    generations = (*source.pins, *_input_generations(inputs, pins))
    passed, _, cursor = _review(pins, start, lambda name, _: report[name], generations)
    if report["passed"] != passed or finish < cursor:
        raise ValueError("release report does not cover the completed drills")
    _check_inputs(generations)
    now = datetime.now(UTC)
    if finish > now or not fresh_observation(start, now, max_age_seconds):
        raise ValueError("release evidence outside the accepted time window")
    return {
        "scope": _SCOPE,
        "status": "consistent",
        "started_at": report["started_at"],
        "finished_at": report["finished_at"],
        "sha256": expected,
        "fixtures_sha256": report["fixtures_sha256"],
        "report_sha256": source.sha256,
        "passed": passed,
        **engine,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--component-log", type=Path, required=True)
    parser.add_argument("--audit-report", type=Path)
    parser.add_argument(
        "--enrollment-driver",
        type=Path,
        help="original enrollment driver to hash during offline audit only",
    )
    parser.add_argument("--report-sha256")
    parser.add_argument(
        "--fixtures-sha256",
        help="expected SHA-256 of the reviewed fixture names and content hashes",
    )
    parser.add_argument("--max-age-seconds", type=int)
    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        help="private directory for verified drill checkpoints",
    )
    parser.add_argument(
        "--resume-sha256",
        help="approved SHA-256 of the latest completed drill checkpoint",
    )
    args = parser.parse_args()
    verification = (args.audit_report, args.report_sha256, args.max_age_seconds)
    if args.enrollment_driver is not None and args.audit_report is None:
        parser.error("--enrollment-driver requires --audit-report")
    if args.checkpoint_dir is not None:
        if args.audit_report is not None or args.report_sha256 is not None:
            parser.error("a release audit cannot run or resume drills")
        if args.max_age_seconds is None or args.max_age_seconds <= 0:
            parser.error("checkpointing requires a positive maximum age")
        result = qualify(
            args.binary,
            args.component_log,
            checkpoint_dir=args.checkpoint_dir,
            fixtures_sha256=args.fixtures_sha256,
            resume_sha256=args.resume_sha256,
            max_age_seconds=args.max_age_seconds,
        )
    elif args.resume_sha256 is not None:
        parser.error("resume requires --checkpoint-dir")
    elif all(item is None for item in verification):
        result = qualify(
            args.binary, args.component_log, fixtures_sha256=args.fixtures_sha256
        )
    elif any(item is None for item in verification) or args.max_age_seconds <= 0:
        parser.error(
            "audit requires a report, an approved SHA-256 and a positive maximum age"
        )
    else:
        result = audit(
            args.binary,
            args.component_log,
            *verification,
            enrollment_driver=args.enrollment_driver,
            fixtures_sha256=args.fixtures_sha256,
        )
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
