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

"""Offline checks for the encrypted release gate and pinned report audit."""

import ast
import hashlib
import json
import os
import re
import shlex
import signal
import stat
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from recovery import encryption_qualification as migration
from recovery import encryption_release as gate
from recovery import evidence, operation_control, storage_qualification
from recovery.zig_evidence import require_passes
from test_local_transport import (
    _ACTIVATION_SCALE,
    _copy_proof_vectors,
    _drill_envelope,
    _engine_results,
    _release_drills,
    migration_evidence,
)


def test_proof_job_checks_both_backends_without_issuing_release_evidence():
    checks = _engine_results()
    records = {mode: checks[test] for mode, test in migration.PROOF_TESTS.items()}
    clean = "Build Summary: 5/5 steps succeeded\n"
    complete = "".join(records.values()) + clean
    assert gate.activation_checks(complete.splitlines()) == _ACTIVATION_SCALE
    with pytest.raises(ValueError, match="missing engine evidence"):
        gate.engine_checks(complete.splitlines())
    for mode, record in records.items():
        with pytest.raises(ValueError, match="missing engine evidence"):
            gate.activation_checks((record + clean).splitlines())
        with pytest.raises(ValueError, match="malformed activation"):
            gate.activation_checks(
                complete.replace(f"backend={mode}", "backend=other").splitlines()
            )
    with pytest.raises(ValueError, match="unsuccessful encryption component"):
        gate.activation_checks(complete.replace("5/5", "4/5").splitlines())


@pytest.mark.parametrize(
    "change",
    [
        "separate-builds",
        "separate-runners",
        "different-module",
        "interrupted-runner",
        "runner-truncated",
        "wrong-count",
        "skipped",
        "duplicate",
        "conflicting-rerun",
    ],
)
def test_activation_measurements_require_one_complete_runner(change):
    checks = _engine_results()
    raft, quepaxa = (checks.pop(test) for test in migration.PROOF_TESTS.values())
    summary = "Build Summary: 7/7 steps succeeded\n"
    counts = "2 passed; 0 skipped; 0 failed; 0 leaked.\n"
    pair = raft + quepaxa
    broken = {
        "separate-builds": raft + summary + quepaxa,
        "separate-runners": raft.replace("1/2 ", "1/1 ")
        + quepaxa.replace("2/2 ", "1/1 "),
        "different-module": raft + quepaxa.replace("metadata.storage.", "other."),
        "interrupted-runner": raft + "1/1 other.test.ordinary...OK\n" + quepaxa,
        "runner-truncated": pair.removesuffix(counts),
        "wrong-count": pair.replace(
            counts, "1 passed; 0 skipped; 0 failed; 0 leaked.\n"
        ),
        "skipped": pair.replace(counts, "2 passed; 1 skipped; 0 failed; 0 leaked.\n"),
        "duplicate": pair + pair,
        "conflicting-rerun": pair
        + summary
        + pair.replace(
            "partial_snapshot_bytes=32014455", "partial_snapshot_bytes=32014531"
        ),
    }[change]
    with pytest.raises(ValueError):
        gate.activation_checks((broken + summary).splitlines())
    with pytest.raises(ValueError):
        gate.engine_checks(("".join(checks.values()) + broken + summary).splitlines())


def test_activation_checks_distinguish_the_proof_job_from_component_overlap():
    checks = _engine_results()
    pair = "".join(checks[test] for test in migration.PROOF_TESTS.values())
    summary = "Build Summary: 75/75 steps succeeded\n"
    with pytest.raises(ValueError):
        gate.activation_checks(((pair + summary) * 2).splitlines())
    # Shared declarations are executed by several targets in the release
    # ladder. Each occurrence still needs its own completed passing outcome.
    ordinary = checks[migration.AUTHORIZATION_TESTS[0]]
    complete = "".join(checks.values()) + ordinary + summary
    assert gate.engine_checks(complete.splitlines())["engine_checks"] == sorted(checks)
    with pytest.raises(ValueError):
        gate.engine_checks(
            (complete + ordinary.replace("OK", "SKIP") + summary).splitlines()
        )


@pytest.mark.parametrize(
    ("operation", "pinned", "required"),
    [
        ("backup", migration.BACKUP_COORDINATOR_TESTS, migration.STORAGE_TESTS),
        ("restore", migration.RESTORE_COORDINATOR_TESTS, migration.STORAGE_TESTS),
        ("query", migration.QUERY_COORDINATOR_TESTS, migration.AUTHORIZATION_TESTS),
    ],
)
def test_release_exercises_every_coordinator_transition(operation, pinned, required):
    scripts = Path(__file__).parent
    source = scripts.parent / "zig/pkg/antfly-embedded/src" / operation
    suite = (source / "coordinator_test.zig").read_text()
    declared = re.findall(r'^test "([^"]+)"', suite, re.MULTILINE)
    assert declared and sorted(declared) == sorted(pinned)
    assert set(pinned).issubset(required)
    ladder = (
        (scripts / "ci/zig-statement-ladder.sh")
        .read_text()
        .split("release_checks+=(", 1)[0]
    )
    targets = re.findall(r"targets\+=\(([^)]*)\)", ladder)
    assert any(
        f"{operation}-coordinator-test" in shlex.split(group) for group in targets
    )


@pytest.mark.parametrize("stage, status", [("release-components", 0), ("release", 43)])
def test_release_components_only_exit_after_matching_verified_install(
    tmp_path, stage, status
):
    """Run the actual stage dispatcher with synthetic tools in a disposable tree."""
    script = Path(__file__).with_name("ci") / "zig-statement-ladder.sh"
    driver = tmp_path / "scripts/ci" / script.name
    builder = tmp_path / "zig/tools/run_bounded_zig_build.py"
    checker = tmp_path / "scripts/recovery/zig_evidence.py"
    for path in (driver, builder, checker):
        path.parent.mkdir(parents=True)
    driver.write_bytes(script.read_bytes())
    builder.write_text("""
import sys
from pathlib import Path

args = sys.argv[1:]
assert "-Dstrip=true" in args and "-Dlocal-inference=false" in args and "-j1" in args
if "antfly" in args:
    assert "-Dstatement-test-faults=true" in args
    binary = Path(args[args.index("--prefix") + 1]) / "bin/antfly"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"ladder fixture")
    binary.chmod(0o700)
print(" ".join(args))
""")
    checker.write_text("""
import sys
from pathlib import Path

log = Path(sys.argv[1])
names = sys.stdin.read().splitlines()
assert names
if log.name == "component.log":
    assert "antfly-statement-proof-scale-test" in log.read_text()
    assert "lib-raft-test" in log.read_text()
    assert "antfly-cmd-test" in log.read_text()
    assert len(names) > 400
log.with_suffix(".checked").touch()
""")
    # The full release must continue into the first separate sources check.
    sources = tmp_path / "scripts/ci/check_source_native.py"
    sources.write_text("raise SystemExit(43)\n")
    result = subprocess.run(
        ["bash", str(driver), stage],
        env={
            "PATH": os.environ["PATH"],
            "ANTFLY_QUALIFY_ENCRYPTED_VOLUMES": "1",
            "ANTFLY_TEST_PYTHON": sys.executable,
        },
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == status, result.stderr[-1000:]
    (reports,) = (tmp_path / "zig/.zig-cache").glob("statement-ladder.*")
    assert {path.stem for path in reports.glob("*.checked")} == {
        "cli",
        "component",
        "recovery",
    }
    assert (reports / "install/bin/antfly").read_bytes() == b"ladder fixture"
    digest = hashlib.sha256(b"ladder fixture").hexdigest()
    assert (reports / "component.log").read_text().splitlines()[-1] == (
        "antfly-encryption-release candidate_sha256=" + digest
    )
    assert ("Packaged drills still required" in result.stdout) == (
        stage == "release-components"
    )


def test_release_requires_named_engine_results_in_the_statement_ladder():
    # Compare the arguments that must pass, not incidental mentions in help,
    # filters or a separate build. A selected executable can still skip a case.
    script = Path(__file__).with_name("ci") / "zig-statement-ladder.sh"
    ladder = script.read_text().replace("\\\n", " ")
    release = ladder.split("release_checks+=(", 1)[1].split("\n    )", 1)[0]

    def assertions(log):
        prefix = f'require_tests_passed "$reports/{log}.log" '
        (args,) = [
            line.strip().removeprefix(prefix)
            for line in ladder.splitlines()
            if line.strip().startswith(prefix)
        ]
        return args

    component = assertions("component")
    expansion = '${release_checks[@]+"${release_checks[@]}"}'
    assert component.count(expansion) == 1
    names = shlex.split(component.replace(expansion, release))
    # The release log includes the independent CLI and Raft recovery runs.
    combined = next(
        line
        for line in ladder.splitlines()
        if line.strip().startswith('cat "$reports/cli.log"')
        and line.endswith('>> "$reports/component.log"')
    )
    binding = 'python3 -B - "$prefix/bin/antfly" >> "$reports/component.log"'
    assert ladder.count(binding) == 1
    assert (
        ladder.index(combined)
        < ladder.index(binding)
        < ladder.index('require_tests_passed "$reports/component.log"')
    )
    assert ladder.count("antfly-encryption-release candidate_sha256=") == 1
    for log in ("cli", "recovery"):
        assert f'"$reports/{log}.log"' in combined
        names.extend(shlex.split(assertions(log)))
    required = (
        *migration.PROOF_TESTS.values(),
        *migration.READER_TESTS.values(),
        *migration.STORAGE_TESTS,
        *migration.AUTHORIZATION_TESTS,
    )
    assert len(required) == len(set(required))
    assert {
        name: names.count(name) for name in required if names.count(name) != 1
    } == {}


def test_release_requires_embedded_restore_and_graph_admission_results():
    ladder = (Path(__file__).with_name("ci") / "zig-statement-ladder.sh").read_text()
    targets = ladder.split("release_checks+=(", 1)[0]
    assert "antfly-storage-portable-backup-test" in targets
    assert "antfly-coverage-publication-test" in targets
    assert "antfly-group-sources-test" in targets
    assert "antfly-storage-db-enrichment-test" in targets
    assert "antfly-index-alias-test" in targets
    assert "antfly-index-alias-catalog-test" in targets
    assert "antfly-graph-resolver-activation-test" in targets
    command = ladder.split('"${build[@]}" capi-contract-test', 1)[1].split(
        '2>&1 | tee -a "$reports/component.log"', 1
    )[0]
    for selector in (
        "capi native close",
        "capi resolver replacement public wait",
        "bounded Lite retirement admission",
        "capi maintenance capacity",
    ):
        assert f'-Dtest-filter="{selector}"' in command

    assert "antfly-storage-protection-test" in targets
    assert "lite-protected-rows-test" in targets
    assert '"${build[@]}" sql-protected-plan-test' in ladder
    checks = _engine_results()
    complete = "".join(checks.values()) + "Build Summary: 1/1 steps succeeded\n"
    assert len(set(migration.PROTECTED_SCRATCH_TESTS)) == 22
    for name in (
        *migration.EMBEDDED_RECOVERY_TESTS,
        *migration.PROTECTED_SCRATCH_TESTS,
    ):
        assert f'"{name}"' in ladder
        for replacement in ("", checks[name].replace("OK", "SKIP")):
            invalid = complete.replace(checks[name], replacement)
            with pytest.raises(ValueError, match=name):
                gate.engine_checks(invalid.splitlines())


def test_release_requires_pinned_import_and_split_payload_recovery():
    root = Path(__file__).resolve().parents[1]
    ladder = (root / "scripts/ci/zig-statement-ladder.sh").read_text()
    workflow = (root / ".github/workflows/zig-tests.yml").read_text()
    assert "antfly-standalone-staged-restore-test" in workflow
    assert "antfly-standalone-staged-restore-test" in ladder
    assert '-Dtest-filter="data raft batch forwarding bounds"' in ladder
    checks = _engine_results()
    for name in (
        "standalone shared public HA table backup and restore stage a pinned portable copy before publication",
        "standalone shared public HA table backup and restore reject a pinned independent snapshot after activation",
        "data raft batch forwarding bounds routing campaigns deadlines and deterministic fallback",
    ):
        assert name in migration.STORAGE_TESTS
        incomplete = "".join(row for key, row in checks.items() if key != name)
        with pytest.raises(ValueError, match=name):
            gate.engine_checks(
                (incomplete + "Build Summary: 1/1 steps succeeded\n").splitlines()
            )


def test_release_requires_pinned_envelopes_and_borrowed_sql_owners():
    ladder = (
        Path(__file__).resolve().parents[1] / "scripts/ci/zig-statement-ladder.sh"
    ).read_text()
    checks = _engine_results()
    for target, name in (
        (
            "source-value-identity-test",
            "document mutation revision directory admission resumes atomic pages and fences released writers",
        ),
        (
            "lite-protected-rows-test",
            "managed directory key enrollment reopens after crash and rotates only the envelope",
        ),
        (
            "antfly-sql-command-producer-test",
            "SQL command producer native population read cancellation retains the parent command through cold and lost replies",
        ),
        (
            "antfly-sql-command-producer-test",
            "SQL command producer native cleanup preserves one bounded live budget and an expired fallback",
        ),
        (
            "antfly-api-ranked-cohort-test",
            "protected owner-local statement pins survive SQL forks and release on failed admission",
        ),
    ):
        assert target in ladder
        assert f'"{name}"' in ladder
        assert name in migration.STORAGE_TESTS
        incomplete = "".join(row for key, row in checks.items() if key != name)
        with pytest.raises(ValueError, match=name):
            gate.engine_checks(
                (incomplete + "Build Summary: 1/1 steps succeeded\n").splitlines()
            )


def test_release_requires_distinct_bootstrap_and_active_ha_restore_results():
    bootstrap = "standalone shared public HA table backup and restore stage a pinned portable copy before publication"
    active = "standalone shared public HA table backup and restore reject a pinned independent snapshot after activation"
    checks = _engine_results()
    complete = "".join(checks.values()) + "Build Summary: 1/1 steps succeeded\n"
    assert gate.engine_checks(complete.splitlines())["engine_checks"] == sorted(checks)
    for missing, other in ((active, bootstrap), (bootstrap, active)):
        # Repeating one phase or skipping the other cannot prove both outcomes.
        for replacement in (checks[other], checks[missing].replace("OK", "SKIP")):
            invalid = complete.replace(checks[missing], replacement)
            with pytest.raises(ValueError, match=missing):
                gate.engine_checks(invalid.splitlines())


def test_release_requires_isolated_embeddings_provider_revocation_and_close_budget():
    root = Path(__file__).resolve().parents[1]
    ladder = (root / "scripts/ci/zig-statement-ladder.sh").read_text()
    workflow = (root / ".github/workflows/zig-tests.yml").read_text()
    for owner in (
        "admission-api-test",
        "source-value-identity-test",
        "antfly-agent-generation-test",
        "antfly-retrieval-test",
    ):
        assert f"zig build {owner} " in workflow
        assert f'"${{build[@]}}" {owner} "${{flags[@]}}"' in ladder
    invocation = ladder.split('"${build[@]}" antfly-retrieval-test ', 1)[1].split(
        'tee -a "$reports/component.log"', 1
    )[0]
    checks = _engine_results()
    close = "retained read client search cohort preserves idle close slices across lookup timeouts"
    admission = (
        "retained read client search cohort reuses local admission only before pinning"
    )
    embedding = "semantic query planning reuses equivalent embeddings across tables and isolates principals"
    generation = (
        "httpx agent generation queue releases revoked sources before dispatch",
        "httpx agent generation routes planning and background jobs through the configured inference endpoint",
        "httpx agent generation explicit endpoints do not inherit node credentials",
        "httpx agent generation enforces remote deadlines and cancellation for foreground and background calls",
        "httpx agent generation binds passage delivery to foreground job and A2A read grants",
        "httpx agent generation queue returns permits on timeout cancellation and shutdown",
        "httpx agent generation never offers replay after a previous model submission",
        "httpx agent generation requires readmission after a producer changes",
    )
    delivery = (
        "httpx document and artifact release fences buffered ranked, agent and graph replies after regrant",
        "api query contract global distance bounds survive worker transport",
    )
    for owner in ("antfly-api-artifact-http-test", "query-contract-test"):
        assert owner in ladder
        assert owner in workflow
    for name in delivery:
        assert name in migration.AUTHORIZATION_TESTS
        assert f'"{name}"' in ladder
    providers = (
        "retrieval agent revocation while a sink blocks stops further events",
        "retrieval agent revocation stops remote query, tree and web tools before handoff",
        "retrieval agent revocation takes precedence over failed model and owner calls",
        "pipeline memory module projects only the selected field and verifies the original span",
        "research agent memory module registers only supported hits and marks gaps",
        "retrieval agent revocation between memory answer and citations preserves SSE parity",
        "retrieval agent revocation and cancellation supersede passage provider errors",
        "research agent request cancellation supersedes queued provider refusal",
        "retrieval agent sse distinguishes unsent overload from generator transport failures",
        "research agent revocation stops report generation on first pass and model fallback",
        "research job store survives reopen and recovers interrupted attempts",
    )
    assert close in migration.STORAGE_TESTS
    assert admission in migration.STORAGE_TESTS
    assert f'"{admission}"' in ladder
    assert embedding in migration.AUTHORIZATION_TESTS
    prefixes = tuple(
        arg.removeprefix("-Dtest-filter=")
        for arg in shlex.split(invocation)
        if arg.startswith("-Dtest-filter=")
    )
    for name in providers:
        assert name in migration.AUTHORIZATION_TESTS
        assert name.startswith(prefixes), name
    for selection in ("pipeline memory module", "research agent memory module"):
        assert selection in prefixes
        assert f"-Dtest-filter='{selection}'" in workflow
    assert set(generation) <= set(migration.AUTHORIZATION_TESTS)
    analyzer = (
        "storage.db snapshot admission cancels ranked and parent analyzer waits before releasing the writer",
        "published text query pins no readers after admission timeout or cancellation",
        "published text query pins highlight source on Lite",
        "published text query pins highlight source on LSM",
        "logical query primary lexical planning takes one analysis lease",
        "text search pins ranking and filter analysis before replay closes admission",
        "text search pins no secondary analyzer for empty or stored parent predicates",
        "text stats use postings when segment source is omitted",
        "match_all native doc values sort streams candidates without exact candidate cap",
    )
    assert set(analyzer) <= set(migration.AUTHORIZATION_TESTS)
    assert all(f'"{name}"' in ladder for name in analyzer)
    for name in (
        close,
        admission,
        embedding,
        *providers,
        *generation,
        *delivery,
        *analyzer,
    ):
        incomplete = "".join(row for key, row in checks.items() if key != name)
        with pytest.raises(ValueError, match=name):
            gate.engine_checks(
                (incomplete + "Build Summary: 1/1 steps succeeded\n").splitlines()
            )


def test_release_requires_replica_retry_evidence_from_each_owner():
    # The default Zig runner collapses successful shard tests into one
    # aggregate. Both HTTP targets must publish individual outcomes.
    root = Path(__file__).resolve().parents[1]
    benches = (root / "zig/pkg/antfly/build/benches.zig").read_text()
    http = benches.split("const http_tests = b.addTest(", 1)[1].split("});", 1)[0]
    assert '.filters = &.{"QuePaxa HTTP"}' in http
    assert (
        '.test_runner = .{ .path = b.path("pkg/antfly-embedded/src/test_runner.zig"), .mode = .simple }'
        in http
    )
    ladder = (root / "scripts/ci/zig-statement-ladder.sh").read_text()
    for target in (
        "quepaxa-shard-http-test",
        "quepaxa-mounted-table-test",
        "antfly-raft-snapshot-publication-test",
        "antfly-api-ranked-cohort-test",
        "antfly-catalog-contract-test",
        "antfly-data-runtime-test",
        "antfly-api-table-read-test",
        "antfly-api-transactions-test",
        "source-admission-test",
        "common-http-retained-io-test",
        "antfly-storage-hot-standby-test",
    ):
        assert target in ladder
    checks = _engine_results()
    # The release build also runs the default data-runtime target. A
    # ladder-only filter can pass while that package omits the regression.
    runtime = (root / "zig/pkg/antfly/build/data_tests.zig").read_text()
    for selector in (
        "data server tracks fresh QuePaxa visibility writes until submission and apply",
        "data server keeps upstream replication availability failures nonfatal",
        "remote table routing bounds slow authority probes",
    ):
        assert f'"{selector}"' in runtime
        assert f'-Dtest-filter="{selector}"' in ladder
    required = set(migration.REPLICA_RETRY_TESTS)
    # A cold fence can retain a refusal through the last RPC. Transaction
    # preparation can retry only the read under the original routing view.
    assert {
        "retained read client search cohort preserves a cold fence refusal only on internal admission expiry",
        "distributed txn preparation retries a recovering owner only inside the original read budget",
    } <= required
    assert len(required) == 24
    assert required.isdisjoint(migration.AUTHORIZATION_TESTS)
    complete = "".join(checks.values()) + "Build Summary: 1/1 steps succeeded\n"
    for name in migration.REPLICA_RETRY_TESTS:
        assert name in migration.STORAGE_TESTS
        for replacement in ("", checks[name].replace("OK", "SKIP")):
            invalid = complete.replace(checks[name], replacement)
            with pytest.raises(ValueError, match=name):
                gate.engine_checks(invalid.splitlines())


@pytest.mark.parametrize("name", migration.BACKUP_ADMISSION_TESTS)
def test_release_requires_each_backup_admission_outcome(name):
    checks = _engine_results()
    assert name in checks
    assert name in migration.CATALOG_RECOVERY_TESTS
    incomplete = "".join(line for test, line in checks.items() if test != name)
    with pytest.raises(ValueError, match=name):
        gate.engine_checks(
            (incomplete + "Build Summary: 61/61 steps succeeded\n").splitlines()
        )


def test_native_retirement_requires_each_retained_proof_in_catalog_and_release():
    required = (
        "SQL native generation retirement canonical fence survives repeated successor boots and rejects canceled or foreign history",
        "SQL native generation retirement cold loss evidence outlives public job expiry without deciding named custody",
        "SQL native generation retirement counted publication rejoins exact loss proof across cold verification",
    )
    checks = _engine_results()
    summary = "Build Summary: 61/61 steps succeeded\n"
    for name in required:
        assert name in migration.CATALOG_RECOVERY_TESTS
        assert name in checks
        incomplete = "".join(row for key, row in checks.items() if key != name)
        with pytest.raises(ValueError, match=name):
            gate.engine_checks((incomplete + summary).splitlines())


@pytest.mark.parametrize(
    "counts",
    ["", "; 4/4 tests passed", "; 686/696 tests passed (10 skipped)"],
)
def test_maker_counts_are_independent_of_required_custom_runner_passes(counts):
    summary = "Build Summary: 7/7 steps succeeded" + counts
    assert require_passes(["1/1 owner.test.required...OK", summary], ("required",)) == [
        "required"
    ]
    with pytest.raises(ValueError, match="required engine regression did not pass"):
        require_passes(["1/1 owner.test.required...SKIP", summary], ("required",))


@pytest.mark.parametrize(
    "counts",
    [
        "6/7 steps succeeded (1 failed); 4/4 tests passed",
        "7/7 steps succeeded; 3/4 tests passed",
        "7/7 steps succeeded; 3/4 tests passed (2 skipped)",
        "7/7 steps succeeded; 3/4 tests passed (1 failed)",
        "7/7 steps succeeded; 3/4 tests passed (1 crashed)",
        "7/7 steps succeeded; 3/4 tests passed (1 timed out)",
        "7/7 steps succeeded; 3/4 tests passed (1 skipped, 1 failed)",
        "7/7 steps succeeded; 3/3 tests passed (1 skipped)",
        "7/7 steps succeeded; 4/3 tests passed",
        "7/7 steps succeeded; 0/0 tests passed",
    ],
)
def test_maker_counts_reject_incomplete_or_contradictory_summaries(counts):
    with pytest.raises(ValueError, match="unsuccessful encryption component build"):
        require_passes(
            ["1/1 owner.test.required...OK", "Build Summary: " + counts], ("required",)
        )


def test_recovery_evidence_distinguishes_test_modules_from_text_in_a_name():
    scope = "SQL scope retirement native drainage fences new commands preserves completion and retains exact cold proof"
    assert scope in migration.CATALOG_RECOVERY_TESTS
    other = "another.test.required"
    summary = "Build Summary: 61/61 steps succeeded"
    lines = [
        f"1/2 metadata.retirement.scope.test.test.{scope}...",
        f"TIMING\t1\t2\t3\t4\tmetadata.retirement.scope.test.test.{scope}",
        "OK",
        f"2/2 module.test.{other}...OK",
        "2 passed; 0 skipped; 0 failed; 0 leaked.",
        summary,
    ]
    assert require_passes(lines, (scope, other)) == sorted((scope, other))
    with pytest.raises(ValueError, match="missing engine evidence"):
        require_passes(lines, (scope, "required"))
    with pytest.raises(ValueError, match="required engine regression did not pass"):
        require_passes([lines[0], "SKIP", *lines[3:]], (scope, other))
    # The same header could be a test.zig module or a declaration that
    # starts with test. A single result cannot satisfy two required names.
    ambiguous = ["1/1 module.test.test.required...OK", summary]
    assert require_passes(ambiguous, ("test.required",)) == ["test.required"]
    with pytest.raises(ValueError, match="ambiguous Zig test name"):
        require_passes(ambiguous, ("required", "test.required"))


def test_private_projection_order_requires_the_planner_target_in_ci_and_release():
    # The API managed-relation target uses a different test root. Its
    # successes cannot substitute for a skipped embedded planner invocation.
    required = "SQL managed hash join preserves selected row order across private scalar projections"
    assert required in migration.AUTHORIZATION_TESTS
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/zig-tests.yml").read_text()
    ci = workflow.split("zig build antfly-sql-managed-relation-test ", 1)[1].split(
        "\n      - name:", 1
    )[0]
    assert "sql-protected-plan-test" in ci.split()
    ladder = (root / "scripts/ci/zig-statement-ladder.sh").read_text()
    assert f'"{required}"' in ladder
    assert any(
        line.strip().startswith('"${build[@]}" sql-protected-plan-test "${flags[@]}"')
        and 'tee -a "$reports/component.log"' in line
        for line in ladder.splitlines()
    )
    checks = _engine_results()
    planner = checks.pop(required)
    summary = "Build Summary: 5/5 steps succeeded\n"
    components = "".join(checks.values()) + summary
    with pytest.raises(ValueError, match=required):
        gate.engine_checks(components.splitlines())
    combined = components + planner + summary
    assert required in gate.engine_checks(combined.splitlines())["engine_checks"]


VOTERS = [
    node
    for node, (backend, _) in migration.NODES.items()
    if backend in ("raft", "quepaxa")
]
STANDBY = [
    node for node, (backend, _) in migration.NODES.items() if backend == "hot_standby"
]


@pytest.mark.parametrize(
    "fault",
    [
        "receiver",
        "group",
        "plan_blake3",
        "interrupted_index",
        "activation_index",
        "confirmed_bytes",
        "progress_sha256",
        "backup_sha256",
        "image_id",
        "same_file",
        "progress_removed",
        "resumed_sha256",
        "interrupted_sha256",
        "installed_sha256",
        "installed_index",
        "republished_after_busy_index",
    ],
)
def test_migration_receipt_requires_the_confirmed_learner_cut(fault):
    node = next(
        k for k, pair in migration.NODES.items() if pair == ("quepaxa", "document")
    )
    report = migration_evidence(node)
    cut = report["observations"]["learner_resume"]
    # A new donor can advance only after the interrupted cut was reused.
    cut.update(installed_index=42, installed_sha256="e" * 64)
    assert migration.validate(node, report) == report
    cut[fault] = {
        "receiver": 6,
        "group": True,
        "plan_blake3": "7" * 64,
        "interrupted_index": 40,
        "activation_index": 41,
        "confirmed_bytes": 4095,
        "installed_index": 41,
        "republished_after_busy_index": 43,
        "same_file": 1,
        "progress_removed": False,
        "installed_sha256": cut["resumed_sha256"],
    }.get(fault, "2" * 64)
    with pytest.raises(ValueError, match="learner"):
        migration.validate(node, report)


@pytest.mark.parametrize("mode", migration.MODES)
def test_migration_learner_republication_after_busy_alternate(mode):
    node = next(k for k, pair in migration.NODES.items() if pair == ("quepaxa", mode))
    report = migration_evidence(node)
    cut = report["observations"]["learner_resume"]
    # A fresh spool from a third donor can reproduce or change the ciphertext
    # at the original index. The initial interrupted transfer must still match.
    cut["republished_after_busy_index"] = 42
    assert migration.validate(node, report) == report
    cut["installed_sha256"] = "e" * 64
    assert migration.validate(node, report) == report
    for invalid in (None, True, 0, 42.0, 1 << 64, cut["interrupted_index"]):
        cut["republished_after_busy_index"] = invalid
        with pytest.raises(ValueError, match="learner"):
            migration.validate(node, report)
    cut["republished_after_busy_index"] = 42
    cut["resumed_sha256"] = cut["installed_sha256"]
    with pytest.raises(ValueError, match="learner"):
        migration.validate(node, report)


@pytest.mark.parametrize("mode", migration.MODES)
def test_migration_receipt_requires_a_learner_data_group(mode):
    node = next(k for k, pair in migration.NODES.items() if pair == ("quepaxa", mode))
    report = migration_evidence(node)
    cut = report["observations"]["learner_resume"]
    cut["group"] = (1 << 63) - 1
    with pytest.raises(ValueError, match=r"learner_resume\.group"):
        migration.validate(node, report)
    facts = report["observations"]
    facts["enrollment"]["groups"][-1] = cut["group"]
    for pair in facts["post_recovery"]["placement"][-3:]:
        pair[0] = cut["group"]
    assert migration.validate(node, report) == report
    cut["group"] = 1 << 63
    with pytest.raises(ValueError, match=r"learner_resume\.group"):
        migration.validate(node, report)


@pytest.mark.parametrize("copied", ["receipt", "image_id", "cancelled_plan"])
def test_migration_receipt_rejects_learner_reuse_across_workloads(copied):
    records = {
        name: migration_evidence(name)
        for name, (backend, _) in migration.NODES.items()
        if backend == "quepaxa"
    }
    assert migration.validate_migrations(records, selection=records) == records
    first, second = (r["observations"] for r in records.values())
    left, right = first["learner_resume"], second["learner_resume"]
    reason = "reused learner confirmation"
    if copied == "receipt":
        left.update(right, backup_sha256=left["backup_sha256"])
    elif copied == "image_id":
        left["image_id"] = right["image_id"]
        marker = migration.confirmed_learner_progress(
            bytes.fromhex(left["plan_blake3"]),
            left["interrupted_index"],
            bytes.fromhex(left["image_id"]),
            left["confirmed_bytes"],
        )
        left["progress_sha256"] = hashlib.sha256(marker).hexdigest()
    else:
        first["cancelled_owners"] = second["cancelled_owners"]
        reason = "reused cancelled owner plan"
    for node, report in records.items():
        migration.validate(node, report)
    with pytest.raises(ValueError, match=reason):
        migration.validate_migrations(records, selection=records)


@pytest.mark.parametrize(
    "cohort,step,field,role",
    [
        (VOTERS, "checkpoints", "sha256", "checkpoint"),
        (VOTERS, "enrollment", "store_ids_sha256", "enrollment"),
        (VOTERS, "retained", "sha256", "retained inventory"),
        (VOTERS, "replacement", "sha256", "replacement inventory"),
        (VOTERS, "reader_rewrap", "before_sha256", "reader image"),
        (VOTERS, "reader_rewrap", "fresh_sha256", "reader image"),
        (VOTERS, "reader_rejoin", "before_sha256", "reader image"),
        (VOTERS, "reader_rejoin", "fresh_sha256", "reader image"),
        (STANDBY, "archives", "sha256", "checkpoint"),
        (STANDBY, "independent_keys", "primary_scope_id", "standby envelope"),
        (STANDBY, "independent_keys", "standby_scope_id", "standby envelope"),
        (STANDBY, "reader_replay", "page_sha256", "reader token"),
        (STANDBY, "reader_replay", "expected_sha256", "reader image"),
        (STANDBY, "reader_replay", "fresh_tail_sha256", "reader image"),
        (STANDBY, "reader_replay", "fresh_page_sha256", "reader token"),
        (STANDBY, "reader_rewrap", "fresh_page_sha256", "reader token"),
        (STANDBY, "reader_fencing", "fresh_page_sha256", "reader token"),
        (STANDBY, "reader_fencing", "cold_fresh_page_sha256", "reader token"),
        (STANDBY, "post_recovery", "inventory_sha256", "standby recovery inventory"),
    ],
)
def test_migration_matrix_rejects_copied_artifact_and_reader_pins(
    cohort, step, field, role
):
    source, target = cohort[0], cohort[-1]
    records = {node: migration_evidence(node) for node in migration.NODES}
    original = records[source]["observations"][step][field]
    observations = records[target]["observations"]
    replaced = observations[step][field]
    # Preserve every within-case equality, including the released SQL
    # baseline, the two standby archive copies and the promotion check.
    for facts in observations.values():
        for name, value in facts.items():
            if value == replaced:
                facts[name] = original
    migration.validate(target, records[target])
    with pytest.raises(ValueError, match=f"reused {role}"):
        migration.validate_migrations(records)
    subset = {node: records[node] for node in (source, target)}
    with pytest.raises(ValueError, match=f"reused {role}"):
        migration.validate_migrations(subset, selection=subset)


@pytest.mark.parametrize("field", ["inventory_sha256", "store_ids_sha256"])
def test_migration_matrix_rejects_reused_post_rejoin_root(field):
    source, target = VOTERS[0], VOTERS[-1]
    records = {node: migration_evidence(node) for node in (source, target)}
    first, second = (
        report["observations"]["post_recovery"]["inventories"]
        for report in records.values()
    )
    second["5"][field] = first["6"][field]
    migration.validate(target, records[target])
    with pytest.raises(ValueError, match="reused post-recovery"):
        migration.validate_migrations(records, selection=records)


@pytest.mark.parametrize("node", migration.NODES)
def test_migration_reader_image_cannot_stand_in_for_a_checkpoint(node):
    report = migration_evidence(node)
    facts = report["observations"]
    if node in STANDBY:
        image = facts["reader_replay"]["resumed_sha256"]
        facts["archives"]["sha256"] = image
        facts["post_recovery"]["archive_sha256"] = image
    else:
        image = facts["reader_rejoin"]["released_sha256"]
    facts["checkpoints"]["sha256"] = image
    with pytest.raises(ValueError, match="reused reader image"):
        migration.validate_migrations({node: report}, selection=[node])


@pytest.mark.parametrize("node", STANDBY)
def test_standby_requires_two_distinct_enrolled_scopes(node):
    report = migration_evidence(node)
    keys = report["observations"]["independent_keys"]
    keys["standby_scope_id"] = keys["primary_scope_id"]
    with pytest.raises(ValueError, match="standby reused"):
        migration.validate(node, report)


@pytest.mark.parametrize("field", ["self", "step"])
def test_migration_observation_fields_cannot_shadow_the_recorder(field):
    node = VOTERS[0]
    report = migration_evidence(node)
    report["observations"]["retained"][field] = "retained"
    with pytest.raises(ValueError, match="invalid encryption observation fields"):
        migration.validate(node, report)


@pytest.mark.parametrize("original", ["source_sha256", "destination_sha256"])
@pytest.mark.parametrize("reused", ["source_sha256", "destination_sha256"])
def test_migration_matrix_refuses_replayed_archives(original, reused):
    records = {name: migration_evidence(name) for name in migration.NODES}
    assert migration.validate_migrations(records) == records
    source, target = VOTERS[0], STANDBY[-1]
    pin = records[source]["observations"]["archive_handoff"][original]
    observations = records[target]["observations"]
    observations["archive_handoff"][reused] = pin
    if reused == "destination_sha256":
        observations["backup"]["sha256"] = pin
        for step, fields in observations.items():
            if step.startswith("reader_"):
                fields["backup_sha256"] = pin
    # Each report is internally consistent. Only the joint gate can
    # distinguish a fresh, independently encrypted archive per workload.
    for node in (source, target):
        migration.validate(node, records[node])
    with pytest.raises(ValueError, match="reused migration archive"):
        migration.validate_migrations(records)
    subset = {node: records[node] for node in (source, target)}
    with pytest.raises(ValueError, match="reused migration archive"):
        migration.validate_migrations(subset, selection=subset)
    with pytest.raises(ValueError, match="incomplete encryption migration"):
        migration.validate_migrations(subset)


def test_live_release_checks_public_proofs_before_any_dispatch(tmp_path, monkeypatch):
    root = _copy_proof_vectors(tmp_path, monkeypatch)
    binary, log = _release_drills(tmp_path, monkeypatch)
    (root / "fk-ack.batch").unlink()

    def no_dispatch(*args, **kwargs):
        pytest.fail("started a drill before checking the historical receipts")

    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    with pytest.raises(ValueError, match="released proof"):
        gate.qualify(binary, log)


@pytest.mark.parametrize("problem", ["alias", "non-executable", "directory"])
def test_live_release_checks_enrollment_binary_before_dispatch(
    tmp_path, monkeypatch, problem
):
    binary, log = _release_drills(tmp_path, monkeypatch)
    if problem == "alias":
        candidate = binary.rename(tmp_path / "candidate")
        binary.symlink_to(candidate)
    elif problem == "non-executable":
        binary.chmod(0o600)
    else:
        binary.rename(tmp_path / "candidate")
        binary.mkdir()

    def no_dispatch(*args, **kwargs):
        pytest.fail("unusable CLI started a drill")

    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    with pytest.raises(ValueError, match="expected a packaged antfly executable"):
        gate.qualify(binary, log)


def test_release_checks_archive_independence_before_the_next_drill(
    tmp_path, monkeypatch
):
    binary = tmp_path / "antfly"
    binary.write_bytes(b"offline")
    binary.chmod(0o700)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    log = tmp_path / "component.log"
    log.write_text(
        "".join(_engine_results().values())
        + "Build Summary: 1/1 steps succeeded\n"
        + f"antfly-encryption-release candidate_sha256={digest}\n"
    )
    records = {node: migration_evidence(node) for node in migration.NODES}
    first, second = (records[node]["observations"] for node in VOTERS[:2])
    second["archive_handoff"]["source_sha256"] = first["backup"]["sha256"]

    def package(candidate, focus):
        assert candidate == binary and focus == migration.FOCUS
        return dict(
            **_drill_envelope(),
            scope=f"local-loopback/{focus}",
            sha256={"antfly": gate.local.fingerprint(candidate)[1]},
            passed=list(records),
            encryption_migrations=records,
            volume_recovery={
                **gate.local.volume_environment(),
                "verified_cases": len(records),
                "verified_remounts": len(records),
            },
        )

    monkeypatch.setattr(gate.local, "qualify_focused", package)
    with pytest.raises(ValueError, match="reused migration archive"):
        gate.qualify(binary, log)


@pytest.mark.parametrize("node", migration.NODES)
def test_resume_preserves_native_restore_job_and_backend_attempt(node):
    report = migration_evidence(node)
    observations = report["observations"]
    interrupted, resumed = observations["interruption"], observations["resume"]
    interrupted["job_id"] = resumed["job_id"] = str(2**63 - 1)
    interrupted["attempt_id"], resumed["attempt_id"] = 2, 3
    migration.validate(node, report)
    # Only standby restarts the job owner. Losing all data voters can
    # leave the metadata worker running its original attempt.
    resumed["attempt_id"] = 2
    if node in STANDBY:
        with pytest.raises(ValueError, match="does not resume"):
            migration.validate(node, report)
    else:
        migration.validate(node, report)
    resumed["attempt_id"] = 1
    with pytest.raises(ValueError, match="does not resume"):
        migration.validate(node, report)
    resumed["attempt_id"] = 3
    interrupted["job_id"] = resumed["job_id"] = str(2**63)
    with pytest.raises(ValueError, match="interruption.job_id"):
        migration.validate(node, report)
    interrupted["job_id"] = resumed["job_id"] = "137"
    observations["cancellation"]["job_id"] = str(2**63)
    with pytest.raises(ValueError, match="cancellation.job_id"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", VOTERS)
@pytest.mark.parametrize(
    "fault",
    [
        "missing_survivor",
        "missing_departed",
        "missing_receiver",
        "missing_detached",
        "wrong_roster",
        "other_group",
        "copied_votes",
        "substituted_survivor",
        "substituted_receiver",
        "other_detached_store",
        "old_detached_envelope",
        "missing_control",
        "wrong_scope",
        "wrong_predecessor",
        "other_reader",
        "other_checkpoint",
        "other_history",
        "retirement_authorized",
    ],
)
def test_post_rejoin_requires_every_approved_physical_copy(node, fault):
    report = migration_evidence(node)
    post = report["observations"]["post_recovery"]
    audits = post["inventories"]
    changed = "e" * 64
    if fault.startswith("missing_") and fault != "missing_control":
        del audits[
            {
                "missing_survivor": "5",
                "missing_departed": "6",
                "missing_receiver": "7",
                "missing_detached": "retained-4",
            }[fault]
        ]
    elif fault == "wrong_roster":
        post["placement"][-1][1] = 6
    elif fault == "other_group":
        post["placement"][0][0] = 999
    elif fault == "copied_votes":
        audits["5"]["inventory_sha256"] = audits["6"]["inventory_sha256"]
    elif fault == "substituted_survivor":
        audits["5"]["envelopes_sha256"] = changed
    elif fault == "substituted_receiver":
        audits["7"]["envelopes_sha256"] = changed
    elif fault == "other_detached_store":
        audits["retained-4"]["store_ids_sha256"] = audits["5"]["store_ids_sha256"]
    elif fault == "old_detached_envelope":
        audits["retained-4"]["envelopes_sha256"] = audits["4"]["envelopes_sha256"]
    elif fault == "missing_control":
        audits["6"]["verified_copies"] = 2 * audits["6"]["stores"] - 1
    else:
        field, value = {
            "wrong_scope": ("scope", "consensus"),
            "wrong_predecessor": ("key_reference", "archive"),
            "other_reader": ("released_sha256", changed),
            "other_checkpoint": ("cold_reopen_sha256", changed),
            "other_history": ("retained_sha256", changed),
            "retirement_authorized": ("key_retirement_authorized", True),
        }[fault]
        post[field] = value
    with pytest.raises(ValueError, match="post.recovery"):
        migration.validate(node, report)


@pytest.mark.parametrize(
    "node", [node for node in VOTERS if migration.NODES[node][0] == "raft"]
)
@pytest.mark.parametrize(
    "fault",
    [
        "missing-disk",
        "missing-archive-pin",
        "copied-inventory",
        "node",
        "primary_sha256",
        "root_sha256",
        "data_sha256",
        "wal_sha256",
        "session_sha256",
        "session_copies",
        "removed_groups",
    ],
)
def test_raft_departure_requires_the_original_disk_and_archive(node, fault):
    report = migration_evidence(node)
    facts = report["observations"]
    post = facts["post_recovery"]
    stopped = post["raft_departure"]
    if fault == "missing-disk":
        del post["raft_departure"]
    elif fault == "missing-archive-pin":
        del facts["rewrap"]["raft_departure_sha256"]
    elif fault == "copied-inventory":
        stopped["session_inventory_sha256"] = post["inventories"]["6"][
            "inventory_sha256"
        ]
    else:
        stopped[fault] = {
            "node": 4,
            "primary_sha256": post["inventories"]["4"]["envelopes_sha256"],
            "session_copies": 1,
            "removed_groups": facts["enrollment"]["groups"][:-1],
        }.get(fault, "e" * 64)
    with pytest.raises(
        ValueError, match="raft_departure|Raft departure|post_recovery|rewrap"
    ):
        migration.validate(node, report)


@pytest.mark.parametrize(
    "field,value",
    [
        ("node", 4),
        ("job_id", "8888"),
        ("revision", 0),
        ("groups", [31, 33]),
        ("groups", [31, 33, 42]),
        ("retained", [33, 34]),
        ("retained", [31, 31]),
        ("retained", [31.0]),
        ("retained", []),
        ("retained", [31, 32, 33]),
    ],
)
def test_raft_cancelled_apply_is_limited_to_assigned_groups(field, value):
    node = next(n for n in VOTERS if migration.NODES[n][0] == "raft")
    report = migration_evidence(node)
    facts = report["observations"]
    disk = facts["post_recovery"]["raft_departure"]
    disk["cancelled_apply"][field] = value
    # Rebuild the commitment so only the authority and membership checks
    # decide whether this cancelled private projection is admissible.
    binding = {
        name: item
        for name, item in disk.items()
        if name not in ("removed_groups", "session_copies", "session_inventory_sha256")
    }
    facts["rewrap"]["raft_departure_sha256"] = migration.canonical_json_sha256(binding)
    if field == "retained" and value in ([], [31, 32, 33]):
        assert migration.validate(node, report) == report
    else:
        with pytest.raises(ValueError, match="cancelled_apply|Raft departure"):
            migration.validate(node, report)


@pytest.mark.parametrize(
    "node", [node for node in VOTERS if migration.NODES[node][0] == "quepaxa"]
)
def test_quepaxa_history_cannot_use_a_drained_raft_receipt(node):
    report = migration_evidence(node)
    donor = next(n for n in VOTERS if migration.NODES[n][0] == "raft")
    report["observations"]["post_recovery"]["raft_departure"] = migration_evidence(
        donor
    )["observations"]["post_recovery"]["raft_departure"]
    with pytest.raises(ValueError, match="post_recovery"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", STANDBY)
@pytest.mark.parametrize(
    "field,value",
    [
        ("scope", "session_table_journal"),
        ("status", "retirement_dependency"),
        ("key_reference", "metadata"),
        ("primary_scope_id", "f" * 32),
        ("standby_scope_id", "f" * 32),
        ("archive_sha256", "f" * 64),
        ("inventory_sha256", "0" * 64),
        ("fence_sha256", "f" * 64),
        ("durable_lsn", 5),
        ("verified_copies", 7),
        ("key_retirement_authorized", True),
    ],
)
def test_post_promotion_reconciles_the_live_key_only(node, field, value):
    report = migration_evidence(node)
    report["observations"]["post_recovery"][field] = value
    with pytest.raises(ValueError, match="post_recovery"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", VOTERS)
def test_cold_recovery_requires_all_voters_and_retained_controls(node):
    report = migration_evidence(node)
    facts = report["observations"]
    minimum = facts["replacement"]["stores"] * facts["restart"]["voters"]
    assert minimum == 42
    for count in (minimum, minimum + 18):
        facts["restore"]["stores"] = count
        migration.validate(node, report)
    facts["restore"]["stores"] = minimum - 1
    with pytest.raises(ValueError, match="cold voter envelope"):
        migration.validate(node, report)
    facts["restore"]["stores"] = minimum
    partial = 2 * facts["retained"]["dependencies"] - 1
    facts["retirement"].update(blocked_before_rewrap=partial, verified_copies=partial)
    with pytest.raises(ValueError, match="checkpoint reconciliation"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", VOTERS)
def test_retained_reader_cannot_reuse_a_cut_after_adding_the_sentinel(node):
    report = migration_evidence(node)
    facts = report["observations"]
    previous = facts["reader_rewrap"]
    current = facts["reader_rejoin"]
    current["before_sha256"] = current["retained_sha256"] = previous["released_sha256"]
    with pytest.raises(ValueError, match="invalid SQL reader cut"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", STANDBY)
def test_cold_standby_requires_both_fences_and_both_live_root_inventories(node):
    report = migration_evidence(node)
    facts = report["observations"]
    facts["journals"]["files"] = 4
    with pytest.raises(ValueError, match="standby journal"):
        migration.validate(node, report)
    facts["journals"]["files"] = 5
    for count in range(8, 13):
        facts["retained"]["dependencies"] = count
        facts["post_recovery"]["verified_copies"] = count
        migration.validate(node, report)
    for count in (7, 13):
        facts["retained"]["dependencies"] = count
        with pytest.raises(ValueError, match="standby recovery dependencies"):
            migration.validate(node, report)


@pytest.mark.parametrize("node", STANDBY)
@pytest.mark.parametrize("field", ["checkpoint_sha256", "topology_sha256"])
def test_cold_standby_reproduces_the_captured_metadata_and_topology(node, field):
    report = migration_evidence(node)
    facts = report["observations"]
    # A worker reporting another plausible digest cannot discharge this seed.
    facts["post_recovery"][field] = "ab" * 32
    with pytest.raises(ValueError, match="post_recovery"):
        migration.validate(node, report)
    # Matching reports still cannot substitute a ciphertext digest for either.
    facts["checkpoints"][field] = facts["post_recovery"][field] = facts["archives"][
        "sha256"
    ]
    with pytest.raises(ValueError, match="standby seed"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", STANDBY)
def test_standby_page_token_does_not_prove_the_resumed_rows(node):
    report = migration_evidence(node)
    facts = report["observations"]
    for step in ("reader_replay", "reader_rewrap"):
        page = facts[step]
        page["expected_sha256"] = page["resumed_sha256"] = page["page_sha256"]
    with pytest.raises(ValueError, match="standby reader"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", STANDBY)
@pytest.mark.parametrize(
    "fault",
    [
        "rewrap_replay",
        "cold_replay",
        "stale_control",
        "cold_divergence",
        "cold_omitted",
        "cold_unavailable",
        "raw_token",
    ],
)
def test_standby_requires_distinct_fresh_controls_through_cold_promotion(node, fault):
    report = migration_evidence(node)
    facts = report["observations"]
    replay = facts["reader_replay"]
    rewrap = facts["reader_rewrap"]
    fenced = facts["reader_fencing"]
    if fault == "rewrap_replay":
        rewrap["fresh_page_sha256"] = replay["fresh_page_sha256"]
    elif fault == "cold_replay":
        fenced["cold_fresh_page_sha256"] = fenced["fresh_page_sha256"]
    elif fault == "stale_control":
        for receipt in (replay, rewrap, fenced):
            receipt["fresh_tail_sha256"] = replay["resumed_sha256"]
        fenced["cold_fresh_tail_sha256"] = replay["resumed_sha256"]
    elif fault == "cold_divergence":
        fenced["cold_fresh_tail_sha256"] = "f" * 64
    elif fault == "cold_omitted":
        del fenced["cold_promoted_status"]
    elif fault == "cold_unavailable":
        fenced["cold_promoted_status"] = 503
    else:
        fenced["cold_fresh_page_sha256"] = "native2:private"
    with pytest.raises(ValueError, match="standby reader|reader_fencing"):
        migration.validate(node, report)


@pytest.mark.parametrize("node", STANDBY)
def test_standby_receipts_follow_one_promotion_with_a_representable_lsn(node):
    report = migration_evidence(node)
    facts = report["observations"]
    for field in ("timeline_id", "epoch"):
        facts["promotion"][field] += 1
        with pytest.raises(ValueError, match="standby promotion"):
            migration.validate(node, report)
        facts["promotion"][field] -= 1
    for lsn in (2**64 - 2, 2**64 - 1):
        for step in ("acknowledgement", "reader_replay", "reader_rewrap", "replay"):
            facts[step]["lsn"] = lsn
        for step in ("reader_fencing", "promotion"):
            facts[step]["switch_lsn"] = lsn + 1
        facts["restart"]["durable_lsn"] = lsn + 1
        facts["post_recovery"]["durable_lsn"] = lsn + 1
        if lsn == 2**64 - 2:
            migration.validate(node, report)
        else:
            with pytest.raises(ValueError, match="standby promotion"):
                migration.validate(node, report)


@pytest.mark.parametrize(
    "change, reason",
    [
        ("missing-driver", "mismatched package evidence"),
        ("wrong-driver", "mismatched package evidence"),
        ("bool-version", "mismatched package evidence"),
        ("no-start", "missing local qualification timestamp"),
        ("naive-start", "invalid local qualification timestamp"),
        ("reversed", "out of order release drill"),
        ("overlap", "out of order release drill"),
        ("late-finish", "outside qualification interval"),
    ],
)
def test_release_admits_only_bound_nonoverlapping_drills(
    tmp_path, monkeypatch, change, reason
):
    binary, log = _release_drills(tmp_path, monkeypatch)
    run = gate.local.qualify_focused
    enroll = gate.rolling.qualify
    completed = {}
    tick = timedelta(microseconds=1)

    def focused(candidate, focus):
        result = run(candidate, focus)
        if focus == gate._DRILLS[-1][1] and change == "late-finish":
            result["finished_at"] = (datetime.now(UTC) + timedelta(days=1)).isoformat()
        completed[focus] = datetime.fromisoformat(result["finished_at"])
        return result

    def rolling(candidate, pin):
        result = enroll(candidate, pin)
        start = datetime.fromisoformat(result["started_at"])
        if change == "missing-driver":
            del result["sha256"]["hosted_catalog_recovery"]
        elif change == "wrong-driver":
            result["sha256"]["hosted_catalog_recovery"] = pin
        elif change == "bool-version":
            result["version"] = True
        elif change == "no-start":
            del result["started_at"]
        elif change == "naive-start":
            result["started_at"] = start.replace(tzinfo=None).isoformat()
        elif change == "reversed":
            result["finished_at"] = (start - tick).isoformat()
        elif change == "overlap":
            previous = completed[migration.TAKEOVER_FOCUS]
            result["started_at"] = (previous - tick).isoformat()
        return result

    monkeypatch.setattr(gate.local, "qualify_focused", focused)
    monkeypatch.setattr(gate.rolling, "qualify", rolling)
    with pytest.raises(ValueError, match=reason):
        gate.qualify(binary, log)
    if change != "late-finish":
        assert list(completed) == [migration.FOCUS, migration.TAKEOVER_FOCUS]


@pytest.mark.parametrize(
    "change",
    ["binary", "components", "driver", "cancelled", "expired", "extra-fields"],
)
def test_release_rechecks_original_authority_before_next_drill(
    tmp_path, monkeypatch, change
):
    binary, log = _release_drills(tmp_path, monkeypatch)
    files = {"binary": binary, "components": log, "driver": gate.rolling.DRIVER}
    run = gate.local.qualify_focused
    completed = []
    deadline = time.monotonic() + 60

    def focused(candidate, focus):
        if focus == gate.local.QUEPAXA_DERIVED_FOCUS:
            pytest.fail("started another drill after losing release authority")
        result = run(candidate, focus)
        completed.append(focus)
        if focus == gate.local.RAFT_DERIVED_FOCUS:
            if change in files:
                target = files[change]
                replacement = tmp_path / "replacement"
                replacement.write_bytes(target.read_bytes())
                replacement.replace(target)
            elif change == "expired":
                # Advance only the deadline clock, never the receipt timestamps.
                monkeypatch.setattr(
                    evidence, "time", SimpleNamespace(monotonic=lambda: deadline)
                )
            elif change == "extra-fields":
                result["complete"] = False
        return result

    def cancelled():
        return change == "cancelled" and gate.local.RAFT_DERIVED_FOCUS in completed

    monkeypatch.setattr(gate.local, "qualify_focused", focused)
    fault, reason = {
        "cancelled": (InterruptedError, "operation withdrawn"),
        "expired": (evidence.RecoveryDeadlineExceeded, "deadline exceeded"),
        "extra-fields": (ValueError, "unexpected release evidence fields"),
    }.get(change, (ValueError, "inputs changed during verification"))
    limits = dict(max_rows=1, max_bytes=16 << 20, memory_bytes=64 << 20, concurrency=1)
    with (
        pytest.raises(fault, match=reason),
        operation_control.admitted(deadline, limits, cancelled=cancelled),
    ):
        gate.qualify(binary, log)
        pytest.fail("returned evidence for a withdrawn or mismatched release")
    assert completed[-1] == gate.local.RAFT_DERIVED_FOCUS


def _stop_release(tmp_path, monkeypatch, stops_after):
    binary, log = _release_drills(tmp_path, monkeypatch)
    root = tmp_path / "progress"
    root.mkdir(mode=0o700)
    options = dict(checkpoint_dir=root, max_age_seconds=3600)
    dispatches = []
    run, enroll = gate.local.qualify_focused, gate.rolling.qualify

    def dispatch(focus, invoke, *args):
        if len(dispatches) == stops_after:
            raise InterruptedError("stopped before next drill")
        dispatches.append(focus)
        return invoke(*args)

    with monkeypatch.context() as patch:
        patch.setattr(
            gate.local,
            "qualify_focused",
            lambda image, focus: dispatch(focus, run, image, focus),
        )
        patch.setattr(
            gate.rolling,
            "qualify",
            lambda image, pin: dispatch(gate.rolling.FOCUS, enroll, image, pin),
        )
        with pytest.raises(InterruptedError, match="stopped before"):
            gate.qualify(binary, log, **options)
    checkpoints = sorted(root.iterdir())
    assert len(checkpoints) == stops_after
    assert [focus for _, focus, _ in gate._DRILLS[:stops_after]] == dispatches
    assert all(p.is_file() and p.stat().st_mode & 0o077 == 0 for p in checkpoints)
    options["resume_sha256"] = hashlib.sha256(checkpoints[-1].read_bytes()).hexdigest()
    return binary, log, options, checkpoints[-1]


@pytest.mark.parametrize(
    "name", ["conftest.py", "test_replication.py", "pyproject.toml", "uv.lock"]
)
def test_checkpoint_rejects_a_replaced_fixture_before_resuming(
    tmp_path, monkeypatch, name
):
    fixtures = tmp_path / "fixtures"
    fixtures.mkdir()
    monkeypatch.setattr(gate.local, "E2E", fixtures)
    original = fixtures / name
    original.write_bytes(b"same bytes")
    binary, log, options, last = _stop_release(tmp_path, monkeypatch, 1)
    scratch = fixtures / "replacement"
    scratch.write_bytes(original.read_bytes())
    scratch.replace(original)

    def unexpected(*args):
        pytest.fail("resumed a different fixture generation")

    monkeypatch.setattr(gate.local, "qualify_focused", unexpected)
    with pytest.raises(ValueError, match="inconsistent release checkpoint inputs"):
        gate.qualify(binary, log, **options)
    assert list(last.parent.iterdir()) == [last]


def test_checkpoint_rejects_replaced_released_proof_before_resume(
    tmp_path, monkeypatch
):
    root = _copy_proof_vectors(tmp_path, monkeypatch)
    binary, log, options, last = _stop_release(tmp_path, monkeypatch, 1)
    original = root / "fk-pending.snapshot"
    scratch = root / "replacement"
    scratch.write_bytes(original.read_bytes())
    scratch.replace(original)

    def no_dispatch(*args):
        pytest.fail("resumed against a different released proof generation")

    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    with pytest.raises(ValueError, match="inconsistent release checkpoint inputs"):
        gate.qualify(binary, log, **options)
    assert list(last.parent.iterdir()) == [last]


@pytest.mark.parametrize("checkpointed", [False, True])
@pytest.mark.parametrize("change", ["add", "remove", "rewrite", "replace"])
def test_source_change_during_a_drill_stops_before_next_dispatch(
    tmp_path, monkeypatch, change, checkpointed
):
    fixtures = tmp_path / "fixtures"
    fixtures.mkdir()
    monkeypatch.setattr(gate.local, "E2E", fixtures)
    source = fixtures / "helper.py"
    source.write_bytes(b"fixture")
    if checkpointed:
        binary, log, options, last = _stop_release(tmp_path, monkeypatch, 1)
    else:
        binary, log = _release_drills(tmp_path, monkeypatch)
        options = {}
    (fixtures / "__pycache__").mkdir()
    (fixtures / "report.json").write_bytes(b"{}")
    run = gate.local.qualify_focused
    called = []

    def observe(candidate, focus):
        called.append(focus)
        result = run(candidate, focus)
        if change == "add":
            (fixtures / "conftest.py").write_bytes(b"new")
        elif change == "remove":
            source.unlink()
        elif change == "replace":
            replacement = fixtures / "replacement"
            replacement.write_bytes(source.read_bytes())
            replacement.replace(source)
        else:
            source.write_bytes(b"other fixture")
        return result

    monkeypatch.setattr(gate.local, "qualify_focused", observe)
    with pytest.raises((ValueError, FileNotFoundError), match="changed|helper.py"):
        gate.qualify(binary, log, **options)
    assert called == [migration.TAKEOVER_FOCUS if checkpointed else migration.FOCUS]
    if checkpointed:
        assert list(last.parent.iterdir()) == [last]
        assert hashlib.sha256(last.read_bytes()).hexdigest() == options["resume_sha256"]


@pytest.mark.parametrize("count", range(1, len(gate._DRILLS)))
def test_checkpoint_replays_verified_drills_before_dispatching_suffix(
    tmp_path, monkeypatch, count, capsys
):
    binary, log, options, last = _stop_release(tmp_path, monkeypatch, count)
    assert (
        f"completed={count} checkpoint_sha256={options['resume_sha256']}"
        in capsys.readouterr().err
    )
    checkpoint = json.loads(last.read_bytes())
    seen = []
    issued = []
    run, enroll = gate.local.qualify_focused, gate.rolling.qualify

    def recorded(focus, dispatch, *args):
        assert len(seen) == count + len(issued)
        issued.append(focus)
        return dispatch(*args)

    def checked(name, verify):
        def check(report, pins):
            verify(report, pins)
            seen.append(name)

        return check

    with monkeypatch.context() as patch:
        patch.setattr(
            gate,
            "_DRILLS",
            tuple(
                (name, focus, checked(name, verify))
                for name, focus, verify in gate._DRILLS
            ),
        )
        patch.setattr(
            gate.local,
            "qualify_focused",
            lambda image, focus: recorded(focus, run, image, focus),
        )
        patch.setattr(
            gate.rolling,
            "qualify",
            lambda image, pin: recorded(gate.rolling.FOCUS, enroll, image, pin),
        )
        report = gate.qualify(binary, log, **options)
    assert seen == [name for name, _, _ in gate._DRILLS]
    assert issued == [focus for _, focus, _ in gate._DRILLS[count:]]
    assert report["started_at"] == checkpoint["started_at"]
    assert report["fixtures_sha256"] == gate.fixture_digest()
    assert all(report[name] == saved for name, saved in checkpoint["reports"].items())
    assert hashlib.sha256(last.read_bytes()).hexdigest() == options["resume_sha256"]
    assert len(list(last.parent.iterdir())) == len(gate._DRILLS) - 1
    with pytest.raises(ValueError, match="inconsistent release inputs"):
        gate.audit(binary, log, last, options["resume_sha256"], 3600)
    path = tmp_path / "complete.json"
    assert (
        gate.audit(binary, log, path, _save_report(path, report), 3600)["status"]
        == "consistent"
    )


@pytest.mark.parametrize(
    "change",
    [
        "unapproved",
        "wrong-pin",
        "candidate",
        "driver",
        "log",
        "age-extension",
        "expired",
        "future-receipt",
        "case",
        "missing-drill",
        "non-prefix",
        "extra-field",
        "gap",
        "public",
        "substitution",
        "changed-order",
        "stale-digest",
    ],
)
def test_invalid_checkpoint_fails_before_starting_any_drill(
    tmp_path, monkeypatch, change
):
    binary, log, options, last = _stop_release(tmp_path, monkeypatch, 3)
    document = json.loads(last.read_bytes())
    reports = document["reports"]
    replace = {"candidate": binary, "driver": gate.rolling.DRIVER, "log": log}

    def no_dispatch(*args):
        pytest.fail("started a live drill with invalid progress")

    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    monkeypatch.setattr(gate.rolling, "qualify", no_dispatch)
    if change in replace:
        target = replace[change]
        replacement = tmp_path / "new"
        replacement.write_bytes(target.read_bytes())
        replacement.replace(target)
    elif change == "unapproved":
        del options["resume_sha256"]
    elif change == "wrong-pin":
        options["resume_sha256"] = "7" * 64
    elif change == "age-extension":
        options["max_age_seconds"] += 1
    elif change == "gap":
        min(last.parent.iterdir()).unlink()
    elif change == "public":
        last.chmod(0o644)
    elif change == "substitution":
        other = tmp_path / "copy"
        last.rename(other)
        last.symlink_to(other)
    elif change == "changed-order":
        monkeypatch.setattr(gate, "_DRILLS", tuple(reversed(gate._DRILLS)))
    elif change == "stale-digest":
        options["resume_sha256"] = hashlib.sha256(
            min(last.parent.iterdir()).read_bytes()
        ).hexdigest()
    else:
        if change == "expired":
            document["started_at"] = (datetime.now(UTC) - timedelta(days=2)).isoformat()
        elif change == "future-receipt":
            reports["rolling_enrollment"]["finished_at"] = (
                datetime.now(UTC) + timedelta(days=1)
            ).isoformat()
        elif change == "case":
            reports["migration"]["passed"].pop()
        elif change == "missing-drill":
            del reports["controller_takeover"]
        elif change == "non-prefix":
            reports["remote_reads"] = reports.pop("migration")
        elif change == "extra-field":
            document["complete"] = True
        else:
            pytest.fail(change)
        options["resume_sha256"] = _save_report(last, document)
    with pytest.raises(ValueError):
        gate.qualify(binary, log, **options)


@pytest.mark.parametrize(
    "fault", ["cancel", "late-sync", "identical-replace", "competing-writer", "memory"]
)
def test_progress_ownership_at_safe_boundaries(tmp_path, monkeypatch, fault):
    binary, log, options, last = _stop_release(tmp_path, monkeypatch, 3)
    calls = []
    run = gate.local.qualify_focused
    cancelled = False
    sync = evidence.os.fsync
    progress = last.parent

    def observe(candidate, focus):
        nonlocal cancelled
        assert focus == gate.local.REMOTE_DOCUMENT_FOCUS
        calls.append(focus)
        report = run(candidate, focus)
        if fault == "cancel":
            cancelled = True
        elif fault == "identical-replace":
            replacement = tmp_path / "updated"
            replacement.write_bytes(last.read_bytes())
            replacement.replace(last)
        elif fault == "competing-writer":
            gate.qualify(binary, log, **options)
        elif fault == "late-sync":

            def stop_after_sync(fd):
                nonlocal cancelled
                sync(fd)
                cancelled = True

            monkeypatch.setattr(evidence.os, "fsync", stop_after_sync)
        return report

    monkeypatch.setattr(gate.local, "qualify_focused", observe)
    error = {
        "competing-writer": BlockingIOError,
        "identical-replace": ValueError,
        "memory": ValueError,
    }.get(fault, InterruptedError)
    if fault == "memory":
        # Keep valid JSON and its independently approved digest while exceeding
        # the active 4 MiB budget's 256 KiB metadata reservation.
        last.write_bytes(last.read_bytes() + b" " * (256 << 10))
        options["resume_sha256"] = hashlib.sha256(last.read_bytes()).hexdigest()
    limits = dict(
        max_rows=1,
        max_bytes=16 << 20,
        memory_bytes=(4 if fault == "memory" else 64) << 20,
        concurrency=1,
    )
    with (
        pytest.raises(error, match="metadata too large" if fault == "memory" else None),
        operation_control.admitted(
            time.monotonic() + 60, limits, cancelled=lambda: cancelled
        ),
    ):
        gate.qualify(binary, log, **options)
    assert calls == ([] if fault == "memory" else [gate.local.REMOTE_DOCUMENT_FOCUS])
    assert len(list(progress.iterdir())) == 3


@pytest.mark.parametrize("stop", ["withdrawal", "signal"])
def test_directory_sync_stop_announces_verified_prefix_before_cancellation(
    tmp_path, monkeypatch, capsys, stop
):
    binary, log, options, last = _stop_release(tmp_path, monkeypatch, 3)
    capsys.readouterr()
    sync = os.fsync
    original = signal.getsignal(signal.SIGTERM)
    cancelled = False
    calls = []
    run = gate.local.qualify_focused

    def observe(candidate, focus):
        calls.append(focus)
        return run(candidate, focus)

    def stop_after_install(fd):
        nonlocal cancelled
        sync(fd)
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            if stop == "signal":
                assert signal.getsignal(signal.SIGTERM) != original
                signal.raise_signal(signal.SIGTERM)
            else:
                cancelled = True

    monkeypatch.setattr(gate.local, "qualify_focused", observe)
    limits = dict(max_rows=1, max_bytes=16 << 20, memory_bytes=64 << 20, concurrency=1)
    with (
        monkeypatch.context() as patch,
        pytest.raises(InterruptedError),
        operation_control.admitted(
            time.monotonic() + 60,
            limits,
            cancelled=(lambda: cancelled) if stop == "withdrawal" else None,
        ),
    ):
        patch.setattr(os, "fsync", stop_after_install)
        gate.qualify(binary, log, **options)
    assert signal.getsignal(signal.SIGTERM) == original
    assert calls == [gate.local.REMOTE_DOCUMENT_FOCUS]
    checkpoints = sorted(last.parent.iterdir())
    assert len(checkpoints) == 4
    message = capsys.readouterr().err.strip()
    prefix = "encryption progress completed=4 checkpoint_sha256="
    assert message == prefix + hashlib.sha256(checkpoints[-1].read_bytes()).hexdigest()

    with pytest.raises(ValueError, match="differs from approved digest"):
        gate.qualify(binary, log, **options)
    options["resume_sha256"] = message.removeprefix(prefix)
    result = gate.qualify(binary, log, **options)
    assert calls == [focus for _, focus, _ in gate._DRILLS[3:]]
    saved = json.loads(checkpoints[-1].read_bytes())
    assert result["remote_reads"] == saved["reports"]["remote_reads"]


@pytest.mark.parametrize(
    "fault,exception,reason",
    [
        ("sync", OSError, "directory sync failed"),
        ("expired", evidence.RecoveryDeadlineExceeded, "deadline exceeded"),
        ("changed", ValueError, "inputs changed"),
    ],
)
def test_directory_sync_stop_never_announces_uncertain_progress(
    tmp_path, monkeypatch, capsys, fault, exception, reason
):
    binary, log, options, _ = _stop_release(tmp_path, monkeypatch, 3)
    capsys.readouterr()
    sync = os.fsync
    cancelled = False
    deadline = time.monotonic() + 60

    def fail_while_stopping(fd):
        nonlocal cancelled
        sync(fd)
        if not stat.S_ISDIR(os.fstat(fd).st_mode):
            return
        cancelled = True
        if fault == "sync":
            raise OSError("directory sync failed")
        if fault == "expired":
            monkeypatch.setattr(
                evidence, "time", SimpleNamespace(monotonic=lambda: deadline)
            )
        if fault == "changed":
            binary.write_bytes(b"other candidate")

    monkeypatch.setattr(os, "fsync", fail_while_stopping)
    limits = dict(max_rows=1, max_bytes=16 << 20, memory_bytes=64 << 20, concurrency=1)
    with (
        pytest.raises(exception, match=reason),
        operation_control.admitted(deadline, limits, cancelled=lambda: cancelled),
    ):
        gate.qualify(binary, log, **options)
    assert cancelled
    assert "checkpoint_sha256=" not in capsys.readouterr().err


@pytest.mark.parametrize(
    "extra",
    [
        ["--enrollment-driver", "archive"],
        [
            "--checkpoint-dir",
            "private",
            "--max-age-seconds",
            "5",
            "--enrollment-driver",
            "archive",
        ],
        ["--resume-sha256", "a" * 64],
        ["--checkpoint-dir", "private"],
        ["--checkpoint-dir", "private", "--max-age-seconds", "0"],
        [
            "--checkpoint-dir",
            "private",
            "--max-age-seconds",
            "5",
            "--audit-report",
            "report",
        ],
        [
            "--checkpoint-dir",
            "private",
            "--max-age-seconds",
            "5",
            "--report-sha256",
            "a" * 64,
        ],
    ],
)
def test_release_cli_keeps_progress_separate_from_audit(monkeypatch, extra):
    def no_dispatch(*args, **kwargs):
        pytest.fail("invalid command dispatched work")

    monkeypatch.setattr(gate, "qualify", no_dispatch)
    monkeypatch.setattr(gate, "audit", no_dispatch)
    monkeypatch.setattr(
        sys, "argv", ["release", "--binary", "bin", "--component-log", "log", *extra]
    )
    with pytest.raises(SystemExit) as error:
        gate.main()
    assert error.value.code == 2


@pytest.fixture
def release(tmp_path, monkeypatch):
    binary, log = _release_drills(tmp_path, monkeypatch)
    report = gate.qualify(binary, log)

    def no_dispatch(*args, **kwargs):
        pytest.fail("offline audit attempted to dispatch a drill")

    monkeypatch.setattr(gate, "qualify", no_dispatch)
    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    monkeypatch.setattr(gate.rolling, "qualify", no_dispatch)
    return binary, log, tmp_path / "release.json", report


def _save_report(path, report):
    # Pin the exact bytes independently, including non-canonical whitespace.
    path.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n")
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.mark.parametrize(
    "change, reason",
    [
        ("absent", "missing release candidate binding"),
        ("duplicate", "duplicate release candidate binding"),
        ("malformed", "malformed release candidate binding"),
        ("uppercase", "malformed release candidate binding"),
        ("truncated", "malformed release candidate binding"),
        ("trailing", "release candidate binding must be final"),
        ("mismatch", "candidate digest mismatch"),
    ],
)
def test_release_requires_native_candidate_before_dispatch_and_audit(
    tmp_path, monkeypatch, change, reason
):
    binary, log = _release_drills(tmp_path, monkeypatch)
    report = gate.qualify(binary, log)

    def no_dispatch(*args, **kwargs):
        pytest.fail("ran a drill without matching native evidence")

    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    monkeypatch.setattr(gate.rolling, "qualify", no_dispatch)
    digest = report["sha256"]["antfly"]
    marker = f"antfly-encryption-release candidate_sha256={digest}\n"
    raw = log.read_text()
    assert raw.endswith(marker)
    replacement = {
        "absent": "",
        "duplicate": marker * 2,
        "malformed": marker.replace(digest, digest[:-1]),
        "uppercase": marker.replace(digest, digest.upper()),
        "truncated": marker.removesuffix("\n"),
        "trailing": marker + "Build Summary: 1/1 steps succeeded\n",
        "mismatch": marker.replace(digest, "0" * 64),
    }[change]
    log.write_text(raw.removesuffix(marker) + replacement)
    with pytest.raises(ValueError, match=reason):
        gate.qualify(binary, log)
    # Even a newly pinned report and complete native pass list cannot
    # associate this log with the binary in the absence of a valid binding.
    report["sha256"]["components"] = hashlib.sha256(log.read_bytes()).hexdigest()
    path = tmp_path / "release.json"
    with pytest.raises(ValueError, match=reason):
        gate.audit(binary, log, path, _save_report(path, report), 3600)


def _storage_suite(path, report):
    # Feed the reports in the opposite order from the full release run.
    receipts = []
    for name in ("volume_replacement", "local_storage"):
        saved = path.with_name(name + ".json")
        receipts.append((saved, _save_report(saved, report[name])))
    return dict(
        receipts=receipts,
        binary_sha256=report["sha256"]["antfly"],
        max_age_seconds=3600,
    )


def test_local_storage_suite_replays_without_executables(release, capsys, monkeypatch):
    binary, log, path, report = release
    inputs = _storage_suite(path, report)
    binary.unlink()
    log.unlink()
    monkeypatch.setenv("PATH", "")
    args = ["--binary-sha256", inputs["binary_sha256"], "--max-age-seconds", "3600"]
    for source, digest in inputs["receipts"]:
        args.extend(["--receipt", str(source), digest])
    storage_qualification.main(args)
    result = json.loads(capsys.readouterr().out)
    assert result["scope"] == "local-loopback/storage-recovery-suite"
    assert result["status"] == "consistent"
    assert result["sha256"] == {"antfly": inputs["binary_sha256"]}
    assert result["drills"] == {
        gate.local.LOCAL_VOLUME_FOCUS: {
            "cases": 1,
            "report_sha256": inputs["receipts"][0][1],
        },
        gate.local.LOCAL_STORAGE_FOCUS: {
            "cases": 3,
            "report_sha256": inputs["receipts"][1][1],
        },
    }


@pytest.mark.parametrize(
    "fault", ["duplicate", "pin", "stale", "candidate", "partial", "future", "swapped"]
)
def test_local_storage_suite_rejects_incomplete_or_replaced_evidence(
    release, monkeypatch, fault
):
    _, _, path, report = release
    ordinary = report["local_storage"]
    if fault == "partial":
        ordinary["selection"] = ordinary["passed"]
    elif fault == "stale":
        ordinary["started_at"] = "2000-01-01T00:00:00+00:00"
    elif fault == "future":
        ordinary["finished_at"] = "2100-01-01T00:00:00+00:00"
    inputs = _storage_suite(path, report)
    receipts = inputs["receipts"]
    if fault == "duplicate":
        receipts[1] = receipts[0]
    elif fault == "pin":
        receipts[0] = (receipts[0][0], receipts[1][1])
    elif fault == "candidate":
        inputs["binary_sha256"] = "ac" * 32
    elif fault == "swapped":
        check = gate.drill_report.current_generations

        def replace(*args, **kwargs):
            previous = receipts[0][0]
            path.write_bytes(previous.read_bytes())
            path.replace(previous)
            return check(*args, **kwargs)

        monkeypatch.setattr(gate.drill_report, "current_generations", replace)
    with pytest.raises(ValueError):
        storage_qualification.qualify_suite(**inputs)


@pytest.mark.parametrize(
    "fault",
    [
        "omitted",
        "candidate",
        "cold-probe",
        "overlong-restore",
        "unmounted",
        "replayed-fleet",
        "replayed-predecessor",
        "overlap-storage",
        "reversed-storage",
        "restored-cut",
    ],
)
def test_archived_release_rechecks_local_recovery_and_mounts(release, fault):
    from test_local_receipts import fleet_report

    binary, log, path, report = release
    ordinary = report["local_storage"]["local_storage_recovery"]
    physical = report["volume_replacement"]
    volumes = physical["local_storage_recovery"]
    cases = {case: name for name, case in gate.local.LOCAL_STORAGE_CASES.items()}
    assert set(ordinary) == {cases["lite"], cases["catalog"], cases["data"]}
    assert set(volumes) == {cases["volumes"]}
    if fault == "omitted":
        del ordinary[cases["catalog"]]
    elif fault == "candidate":
        ordinary[cases["lite"]]["binary_sha256"] = "a" * 64
    elif fault == "cold-probe":
        del ordinary[cases["lite"]]["lite"]["lite_restore"]["lite_probe_sha256"]
    elif fault == "overlong-restore":
        ordinary[cases["lite"]]["lite"]["rekey_to_verified_restore_seconds"] = 9000
    elif fault == "unmounted":
        del physical["volume_recovery"]
    elif fault in ("overlap-storage", "reversed-storage"):
        start = datetime.fromisoformat(report["local_storage"]["finished_at"])
        if fault == "overlap-storage":
            physical["started_at"] = (start - timedelta(microseconds=1)).isoformat()
        else:
            finish = datetime.fromisoformat(report["local_storage"]["started_at"])
            physical["started_at"] = (finish - timedelta(seconds=2)).isoformat()
            physical["finished_at"] = (finish - timedelta(seconds=1)).isoformat()
    elif fault == "replayed-predecessor":
        from test_local_receipts import replace_first_predecessor

        donor = volumes[cases["volumes"]]["rotation_restarts"][0]
        prior = next(iter(donor["progress"]["predecessors"].values()))
        replace_first_predecessor(ordinary[cases["data"]], prior["key"]["sha256"])
    elif fault == "replayed-fleet":
        # Both reports pass individually, but the data rotation in the
        # second report was already credited to the first drill.
        ordinary[cases["data"]] = fleet_report(
            "data", binary=report["sha256"]["antfly"], seed=3
        )
    else:
        restored = volumes[cases["volumes"]]
        restored["post_restore_checkpoints"] = restored["restored_checkpoints"]
    reason = None
    if fault.startswith("replayed-"):
        reason = "reused local recovery"
    elif fault.endswith("-storage"):
        reason = "out of order release drill"
    with pytest.raises(ValueError, match=reason):
        gate.audit(binary, log, path, _save_report(path, report), 3600)
    with pytest.raises(ValueError, match=reason):
        storage_qualification.qualify_suite(**_storage_suite(path, report))


@pytest.mark.parametrize(
    "invalid",
    ["0" * 64, hashlib.sha256(b"").hexdigest(), hashlib.sha256(b"[]").hexdigest()],
)
def test_release_rejects_empty_voter_images(release, invalid):
    binary, log, path, report = release
    cases = report["voter_grants"]["voter_read_grants"]
    row = next(iter(cases.values()))
    row["modes"]["relational"]["after_sha256"] = invalid
    with pytest.raises(ValueError):
        gate.audit(binary, log, path, _save_report(path, report), 3600)


@pytest.mark.parametrize(
    "focus,key",
    [("managed_grants", "managed_sql_grants"), ("voter_grants", "voter_read_grants")],
)
@pytest.mark.parametrize(
    "change", ["omitted", "partial", "remount", "altered", "replayed"]
)
def test_release_rechecks_retained_grants_offline(release, focus, key, change):
    binary, log, path, report = release
    drill = report[focus]
    rows = drill[key]
    if change == "omitted":
        del report[focus]
    elif change == "partial":
        rows.popitem()
    elif change == "remount":
        drill["volume_recovery"]["verified_remounts"] = 1
    elif focus == "voter_grants":
        first, second = (row["modes"] for row in rows.values())
        if change == "altered":
            first["document"], first["relational"] = (
                first["relational"],
                first["document"],
            )
        else:
            first["document"]["before_sha256"] = second["document"]["before_sha256"]
    else:
        item = next(
            v
            for case, v in rows.items()
            if case.endswith(gate.local.MANAGED_RANGE_CASE)
        )
        if change == "altered":
            item["checks"].remove("two-source-except-grants")
        else:
            item["checks"] = next(v["checks"] for v in rows.values() if v is not item)
    with pytest.raises(ValueError):
        gate.audit(binary, log, path, _save_report(path, report), 3600)


@pytest.mark.parametrize("name", [name for name, _, _ in gate._DRILLS])
def test_release_audit_rejects_unknown_evidence_in_every_drill(release, name):
    binary, log, path, report = release
    report[name]["status"] = "failed"
    digest = _save_report(path, report)
    with pytest.raises(ValueError, match="unexpected release evidence fields"):
        gate.audit(binary, log, path, digest, 3600)


def test_audit_accepts_an_archived_non_executable_candidate(release, monkeypatch):
    binary, log, path, report = release
    # The trusted report identifies the historical vectors. Its auditor
    # only needs the archived inputs, even on a host without the fixtures.
    monkeypatch.setattr(gate.local, "ROOT", path.parent / "no-worktree")
    archived = binary.rename(binary.with_name("archived"))
    archived.chmod(0o400)
    digest = _save_report(path, report)
    assert gate.audit(archived, log, path, digest, 3600)["status"] == "consistent"


def _audit_args(binary, log, path, digest):
    return [
        "encryption_release",
        "--binary",
        str(binary),
        "--component-log",
        str(log),
        "--audit-report",
        str(path),
        "--report-sha256",
        digest,
        "--max-age-seconds",
        "3600",
    ]


def test_release_package_includes_only_reachable_script_test_helpers():
    # Check the checkout here, not on a rehearsal host with a reduced bundle.
    # Walk local imports inside functions too, and follow cycles only once.
    scripts = Path(gate.__file__).resolve().parents[1]
    candidates = {
        ".".join(path.relative_to(scripts).with_suffix("").parts): path
        for path in (*scripts.glob("test_*.py"), *(scripts / "fixtures").rglob("*.py"))
    }
    sources = gate._drill_sources()
    bundled = {
        path
        for name, path in sources.items()
        if name.startswith(("scripts/test_", "scripts/fixtures/"))
    }
    pending = [p for p in sources.values() if p.suffix == ".py" and p not in bundled]
    required = set()
    while pending:
        path = pending.pop()
        source = path.read_text()
        # Most E2E modules are large and only import their local siblings.
        if "fixtures" not in source and candidates.keys().isdisjoint(
            re.findall(r"\btest_\w+", source)
        ):
            continue
        for node in ast.walk(ast.parse(source, filename=str(path))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                names = [module, *(f"{module}.{alias.name}" for alias in node.names)]
            else:
                continue
            for name in names:
                helper = candidates.get(name.removeprefix("scripts."))
                if helper is None or helper in required:
                    continue
                relative = helper.relative_to(scripts)
                assert not (gate.local.E2E / relative).exists(), relative
                required.add(helper)
                pending.append(helper)
    assert bundled == required


def test_isolated_fixture_digest_requires_script_test_helpers(tmp_path, monkeypatch):
    # A missing helper must fail pinning even if it never appeared in iterdir.
    helpers = {
        name: path.read_bytes()
        for name, path in gate._drill_sources().items()
        if name.startswith(("scripts/test_", "scripts/fixtures/"))
    }
    assert "scripts/test_verify_gcs_native_copies.py" in helpers
    assert "scripts/fixtures/quepaxa_catalog.py" in helpers
    recovery = tmp_path / "scripts/recovery"
    recovery.mkdir(parents=True)
    monkeypatch.setattr(gate, "__file__", str(recovery / "encryption_release.py"))
    monkeypatch.setattr(gate.local, "E2E", recovery)
    monkeypatch.setattr(gate.rolling, "BENCH", recovery)
    monkeypatch.setattr(gate.local, "released_proof_sources", lambda: {})
    for name, contents in helpers.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(contents)
    (tmp_path / "scripts/test_unrelated.py").write_text("unrelated")
    (tmp_path / "scripts/fixtures/unrelated.py").write_text("unrelated")
    expected = evidence.canonical_json_sha256(
        {
            name: hashlib.sha256(contents).hexdigest()
            for name, contents in helpers.items()
        }
    )
    assert gate.fixture_digest() == expected
    for name, contents in helpers.items():
        helper = tmp_path / name
        helper.write_bytes(contents + b"\n# changed")
        assert gate.fixture_digest() != expected
        helper.unlink()
        with pytest.raises(FileNotFoundError, match=helper.name):
            gate.fixture_digest()
        helper.write_bytes(contents)


def test_fixture_digest_tracks_names_and_contents_without_local_generations(
    tmp_path, monkeypatch
):
    root = tmp_path / "fixtures"
    root.mkdir()
    monkeypatch.setattr(gate.local, "E2E", root)
    helper = root / "reader.py"
    helper.write_bytes(b"original")
    expected = evidence.canonical_json_sha256(
        {
            name: hashlib.sha256(path.read_bytes()).hexdigest()
            for name, path in gate._drill_sources().items()
        }
    )
    assert gate.fixture_digest() == expected
    # The same bytes on a second host identify the same fixture set. During
    # one run the physical generation checks still reject this replacement.
    replacement = root / "replacement"
    replacement.write_bytes(helper.read_bytes())
    replacement.replace(helper)
    assert gate.fixture_digest() == expected
    other = helper.rename(root / "other.py")
    assert gate.fixture_digest() != expected
    other.rename(helper)
    helper.write_bytes(b"new")
    assert gate.fixture_digest() != expected


@pytest.mark.parametrize("checkpointed", [False, True])
def test_fixture_pin_checked_before_first_dispatch(tmp_path, monkeypatch, checkpointed):
    binary, log = _release_drills(tmp_path, monkeypatch)
    root = tmp_path / "helpers"
    root.mkdir()
    monkeypatch.setattr(gate.local, "E2E", root)
    pin = gate.fixture_digest()
    (root / "helper.py").write_bytes(b"different workload")

    def no_dispatch(*args, **kwargs):
        pytest.fail("dispatched drills with unapproved inputs")

    monkeypatch.setattr(gate.local, "qualify_focused", no_dispatch)
    options = {}
    if checkpointed:
        progress = tmp_path / "progress"
        progress.mkdir(mode=0o700)
        options.update(checkpoint_dir=progress, max_age_seconds=3600)
    with pytest.raises(ValueError, match="fixture digest"):
        gate.qualify(binary, log, fixtures_sha256=pin, **options)
    if checkpointed:
        assert not list(progress.iterdir())


def test_archived_fixture_pin_is_independent_of_current_sources(
    release, monkeypatch, capsys
):
    binary, log, path, report = release
    digest = _save_report(path, report)
    pin = gate.fixture_digest()
    assert report["fixtures_sha256"] == pin

    def no_checkout():
        pytest.fail("offline audit attempted to load current drill fixtures")

    monkeypatch.setattr(gate, "_drill_sources", no_checkout)
    args = _audit_args(binary, log, path, digest) + ["--fixtures-sha256", pin]
    monkeypatch.setattr(sys, "argv", args)
    gate.main()
    assert json.loads(capsys.readouterr().out)["fixtures_sha256"] == pin
    with pytest.raises(ValueError, match="fixture digest"):
        gate.audit(binary, log, path, digest, 3600, fixtures_sha256="0" * 64)
    for invalid in (pin.upper(), pin[:-1], None, False):
        report["fixtures_sha256"] = invalid
        with pytest.raises(ValueError, match="fixture digest"):
            gate.audit(binary, log, path, _save_report(path, report), 3600)


def test_ladder_records_the_saved_release_and_retains_the_enrollment_driver(release):
    binary, log, path, report = release
    archived = path.parent / "reports" / "hosted_catalog_recovery.py"
    archived.parent.mkdir()
    archived.write_bytes(gate.rolling.DRIVER.read_bytes())
    pin = gate.fixture_digest()
    expected = _save_report(path, report)
    digest = gate.retained_report_digest(path, archived, pin)
    assert digest == expected
    gate.rolling.DRIVER.write_bytes(b"newer checkout")
    result = gate.audit(
        binary, log, path, digest, 3600, enrollment_driver=archived, fixtures_sha256=pin
    )
    assert result["status"] == "consistent"
    with pytest.raises(ValueError, match="fixture digest"):
        gate.retained_report_digest(path, archived, "0" * 64)
    archived.write_bytes(b"wrong archived driver")
    with pytest.raises(ValueError, match="archived enrollment driver"):
        gate.retained_report_digest(path, archived, pin)
    report["sha256"]["hosted_catalog_recovery"] = hashlib.sha256(
        archived.read_bytes()
    ).hexdigest()
    _save_report(path, report)
    with pytest.raises(ValueError, match="archived enrollment driver"):
        gate.retained_report_digest(path, archived, pin)


def test_audit_uses_the_archived_driver_only_as_data(release, monkeypatch, capsys):
    binary, log, path, report = release
    digest = _save_report(path, report)
    archived = gate.rolling.DRIVER.rename(path.with_name("archived-driver"))
    archived.chmod(0o400)
    # A newer checkout has a different driver. Only the archived copy
    # matches the report and its nested rolling enrollment receipt.
    gate.rolling.DRIVER.write_bytes(b"updated driver")
    with pytest.raises(ValueError, match="inconsistent release inputs"):
        gate.audit(binary, log, path, digest, 3600)
    monkeypatch.setattr(
        sys,
        "argv",
        _audit_args(binary, log, path, digest) + ["--enrollment-driver", str(archived)],
    )
    gate.main()
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "consistent"
    assert result["sha256"] == report["sha256"]


def test_release_audit_reconciles_report_and_all_inputs_without_dispatch(
    release, monkeypatch, capsys
):
    binary, log, path, report = release
    digest = _save_report(path, report)
    expected = {
        "scope": "local-loopback/encryption-release",
        "status": "consistent",
        "started_at": report["started_at"],
        "finished_at": report["finished_at"],
        "sha256": {
            "antfly": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "components": hashlib.sha256(log.read_bytes()).hexdigest(),
            "hosted_catalog_recovery": hashlib.sha256(
                gate.rolling.DRIVER.read_bytes()
            ).hexdigest(),
        },
        "report_sha256": digest,
        "fixtures_sha256": gate.fixture_digest(),
        "passed": report["passed"],
        "engine_checks": report["engine_checks"],
        "activation_scale": report["activation_scale"],
    }
    assert gate.audit(binary, log, path, digest, 3600) == expected
    monkeypatch.setattr(sys, "argv", _audit_args(binary, log, path, digest))
    gate.main()
    assert json.loads(capsys.readouterr().out) == expected
    invalid = [sys.argv[:-1] + [age] for age in ("0", "-1")]
    for flag in ("--audit-report", "--report-sha256", "--max-age-seconds"):
        index = sys.argv.index(flag)
        invalid.append(sys.argv[:index] + sys.argv[index + 2 :])
    for args in invalid:
        with monkeypatch.context() as patch, pytest.raises(SystemExit) as refused:
            patch.setattr(sys, "argv", args)
            gate.main()
        assert refused.value.code == 2
        assert "audit requires" in capsys.readouterr().err


@pytest.mark.parametrize(
    "artifact", ["binary", "components", "driver", "archive", "report"]
)
def test_release_audit_requires_matching_independent_pins(release, artifact):
    binary, log, path, report = release
    digest = _save_report(path, report)
    error = "inconsistent release inputs"
    options = {}
    if artifact == "report":
        path.write_bytes(path.read_bytes() + b"\n")
        error = "approved digest"
    elif artifact == "binary":
        binary.write_bytes(b"other candidate")
    elif artifact == "driver":
        gate.rolling.DRIVER.write_bytes(b"other enrollment driver")
    elif artifact == "archive":
        archived = path.with_name("archived-driver")
        archived.write_bytes(b"other enrollment driver")
        options["enrollment_driver"] = archived
    else:
        # Same engine outcome, different physical log.
        log.write_text(log.read_text().replace("shutting down", "terminating"))
        assert gate.engine_checks(log.read_text().splitlines()) == {
            name: report[name] for name in ("engine_checks", "activation_scale")
        }
    with pytest.raises(ValueError, match=error):
        gate.audit(binary, log, path, digest, 3600, **options)


@pytest.mark.parametrize(
    "artifact", ["binary", "components", "driver", "archive", "report"]
)
def test_release_audit_rechecks_identical_byte_replacements(
    release, monkeypatch, artifact
):
    binary, log, path, report = release
    digest = _save_report(path, report)
    target = {
        "binary": binary,
        "components": log,
        "driver": gate.rolling.DRIVER,
        "archive": path.with_name("archived-driver"),
        "report": path,
    }[artifact]
    options = {}
    if artifact == "archive":
        target.write_bytes(gate.rolling.DRIVER.read_bytes())
        options["enrollment_driver"] = target
    review = gate._review

    def replaced(*args):
        result = review(*args)
        replacement = target.with_suffix(".replacement")
        replacement.write_bytes(target.read_bytes())
        replacement.replace(target)
        return result

    monkeypatch.setattr(gate, "_review", replaced)
    with pytest.raises(ValueError, match="inputs changed during verification"):
        gate.audit(binary, log, path, digest, 3600, **options)


def test_release_audit_rechecks_the_archived_driver_mount(release, monkeypatch):
    binary, log, path, report = release
    digest = _save_report(path, report)
    archive = path.with_name("mounted-driver")
    archive.symlink_to(gate.rolling.DRIVER)
    replacement = path.with_name("other-driver")
    replacement.write_bytes(gate.rolling.DRIVER.read_bytes())
    review = gate._review

    def redirected(*args):
        result = review(*args)
        archive.unlink()
        archive.symlink_to(replacement)
        return result

    monkeypatch.setattr(gate, "_review", redirected)
    with pytest.raises(ValueError, match="inputs changed during verification"):
        gate.audit(binary, log, path, digest, 3600, enrollment_driver=archive)


@pytest.mark.parametrize(
    "change, reason",
    [
        ("missing-scope", "inconsistent release inputs"),
        ("swapped-scopes", "mismatched package evidence"),
        ("reordered-passes", "does not cover the completed drills"),
        ("stale-start", "accepted time window"),
        ("future-finish", "accepted time window"),
        ("late-drill", "does not cover the completed drills"),
        ("overlap", "out of order release drill"),
        ("float-size", "inconsistent release inputs"),
        ("wrong-observation", r"invalid encryption observation resume\.job_id"),
        ("wrong-driver", "mismatched package evidence"),
        ("reused-enrollment", "reused QuePaxa enrollment inventory"),
        ("replayed-catalog", "invalid QuePaxa catalog snapshot rotation receipt"),
        ("missing-catalog", "incomplete QuePaxa catalog snapshot rotation"),
        ("missing-archive", "inconsistent release inputs"),
        ("partial-archive", "mismatched package evidence"),
        ("missing-proof-set", "released proof"),
        ("other-proof-set", "released proof"),
        ("other-writer", "released proof"),
        ("missing-page", "incomplete statement page evidence"),
        ("wrong-page-backend", "invalid statement page evidence"),
        ("wrong-page-group", "invalid statement page evidence"),
        ("reused-page-store", "invalid statement page evidence"),
        ("float-version", "inconsistent release inputs"),
    ],
)
def test_release_audit_revalidates_pinned_evidence(release, change, reason):
    binary, log, path, report = release
    if change == "missing-scope":
        del report["standby_promotion"]
    elif change == "swapped-scopes":
        report["migration"], report["controller_takeover"] = (
            report["controller_takeover"],
            report["migration"],
        )
    elif change == "reordered-passes":
        report["passed"].reverse()
    elif change == "stale-start":
        report["started_at"] = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    elif change == "future-finish":
        report["finished_at"] = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    elif change == "late-drill":
        last = datetime.fromisoformat(report["quepaxa_derived_grants"]["finished_at"])
        report["finished_at"] = (last - timedelta(microseconds=1)).isoformat()
    elif change == "overlap":
        prior = datetime.fromisoformat(report["controller_takeover"]["finished_at"])
        report["rolling_enrollment"]["started_at"] = (
            prior - timedelta(microseconds=1)
        ).isoformat()
    elif change == "float-size":
        scale = report["activation_scale"]["quepaxa"]
        scale["largest_page_bytes"] = float(scale["largest_page_bytes"])
    elif change == "wrong-observation":
        observations = report["migration"]["encryption_migrations"][VOTERS[0]][
            "observations"
        ]
        observations["resume"]["job_id"] = "999"
    elif change == "wrong-driver":
        report["rolling_enrollment"]["sha256"]["hosted_catalog_recovery"] = report[
            "sha256"
        ]["components"]
    elif change == "reused-enrollment":
        stores = report["rolling_enrollment"]["quepaxa_enrollment"]
        field = "active_store_inventory_sha256"
        copied = stores["quepaxa-document-full"][field]
        stores["quepaxa-relational-full"][field] = copied
    elif change == "replayed-catalog":
        receipts = report["catalog_rotation"][gate.local.CATALOG_SNAPSHOTS]
        receipts[0]["cold_receipt_sha256"] = receipts[1]["receipt_sha256"]
    elif change == "missing-catalog":
        del report["catalog_rotation"][gate.local.CATALOG_SNAPSHOTS]
    elif change == "missing-archive":
        del report["verifier_archive"]
    elif change == "partial-archive":
        report["verifier_archive"]["passed"].pop()
    elif change == "missing-proof-set":
        del report["verifier_archive"]["released_proofs"]
    elif change == "other-proof-set":
        report["verifier_archive"]["released_proofs"]["sha256"] = "3" * 64
    elif change == "other-writer":
        report["verifier_archive"]["released_proofs"]["version"] = "candidate"
    elif change in (
        "missing-page",
        "wrong-page-backend",
        "wrong-page-group",
        "reused-page-store",
    ):
        pages = report["statement_paging"]["statement_pages"]
        first, second = pages
        if change == "missing-page":
            del pages[first]
        elif change == "wrong-page-backend":
            pages[first]["backend"] = pages[second]["backend"]
        elif change == "wrong-page-group":
            pages[first]["boundary"][0][1] = pages[first]["groups"][0]
        else:
            pages[first]["boundary"][0][2] = pages[second]["boundary"][0][2]
    elif change == "float-version":
        report["version"] = 1.0
    # Re-pin after mutation so the digest gate cannot hide semantic failures.
    digest = _save_report(path, report)
    with pytest.raises(ValueError, match=reason):
        gate.audit(binary, log, path, digest, 3600)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "change, reason",
    [
        ("missing", "inconsistent release inputs"),
        ("swapped", "mismatched package evidence"),
        ("partial", "mismatched package evidence"),
        ("duplicate", "mismatched package evidence"),
        ("binary", "mismatched package evidence"),
        ("overlap", "out of order release drill"),
        ("missing-storage", "mismatched package evidence"),
        ("wrong-storage", "derived storage evidence"),
        ("unverified-storage", "derived storage evidence"),
        ("statement-grants", "derived grant evidence"),
        ("missing-revocation", "incomplete packaged revocation evidence"),
        ("missing-step", "incomplete packaged revocation checks"),
        ("extra-step", "incomplete packaged revocation checks"),
        ("denied-positive", "invalid packaged revocation outcome"),
        ("allowed-revoked", "invalid packaged revocation outcome"),
        ("denied-regrant", "invalid packaged revocation outcome"),
        ("float-status", "invalid packaged revocation outcome"),
    ],
)
def test_release_audit_requires_backend_bound_derived_grants(
    release, backend, change, reason
):
    binary, log, path, report = release
    key = f"{backend}_derived_grants"
    other = "raft" if backend == "quepaxa" else "quepaxa"
    drill = report[key]
    case = (
        "test_context_sources_auth.py::"
        f"test_default_text_rechecks_generated_chunk_source_grants[encrypted-{backend}]"
    )
    storage = drill["derived_storage"]
    steps = drill["query_revocation"][case]
    if change == "missing":
        del report[key]
    elif change == "swapped":
        report[key] = report[f"{other}_derived_grants"]
    elif change == "partial":
        drill["passed"].remove(case)
        report["passed"].remove(case)
        del storage[case], drill["query_revocation"][case]
    elif change == "duplicate":
        drill["passed"].append(case)
    elif change == "binary":
        drill["sha256"]["antfly"] = report["sha256"]["components"]
    elif change == "overlap":
        prior = "managed_grants" if backend == "raft" else "raft_derived_grants"
        finish = datetime.fromisoformat(report[prior]["finished_at"])
        drill["started_at"] = (finish - timedelta(microseconds=1)).isoformat()
    elif change == "missing-storage":
        del storage[case]
    elif change == "wrong-storage":
        storage[case] = {f"{other}_derived_storage": "authenticated-and-scanned"}
    elif change == "unverified-storage":
        storage[case] = {f"{backend}_derived_storage": "skipped"}
    elif change == "statement-grants":
        if backend == "quepaxa":
            drill["quepaxa_statement_grants"].popitem()
        else:
            drill["quepaxa_statement_grants"] = report["quepaxa_derived_grants"][
                "quepaxa_statement_grants"
            ]
    elif change == "missing-revocation":
        del drill["query_revocation"][case]
    elif change == "missing-step":
        del steps["default-text-cold-revoked"]
    elif change == "extra-step":
        steps["unverified"] = [200]
    elif change == "denied-positive":
        steps["default-text-initial"][0] = 403
    elif change == "allowed-revoked":
        steps["default-text-cold-revoked"][-1] = 200
    elif change == "denied-regrant":
        steps["default-text-regranted"][-1] = 403
    elif change == "float-status":
        steps["default-text-revoked"][-1] = 403.0
    digest = _save_report(path, report)
    with pytest.raises(ValueError, match=reason):
        gate.audit(binary, log, path, digest, 3600)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize(
    "step, codes",
    [
        ("passage-task-hidden", [200]),
        ("passage-task-generation", [0, 0, 0]),
        ("passage-task-generation", [0, 1, 1]),
        ("passage-task-generation", [False, True, False]),
    ],
)
def test_release_audit_rechecks_durable_passage_results(release, backend, step, codes):
    binary, log, path, report = release
    case = (
        "test_context_sources_auth.py::"
        f"test_passage_generation_rechecks_source_grant[encrypted-{backend}]"
    )
    drill = report[f"{backend}_derived_grants"]
    drill["query_revocation"][case][step] = codes
    digest = _save_report(path, report)
    with pytest.raises(ValueError, match="invalid packaged revocation outcome"):
        gate.audit(binary, log, path, digest, 3600)
