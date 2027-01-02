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

"""Checks for the optional matched public API report."""

import json
from contextlib import nullcontext
from types import SimpleNamespace

import pytest
import requests
from replication_coverage import (
    Coverage,
    Recorder,
    assert_catalog_outcome,
    assert_distributed_rejection,
    assert_stateless_commit_outcome,
)

DOCUMENT = "/db/v1/tables/{name}/documents/{key}"
MERGE = "/db/v1/tables/{name}/documents/{key}:merge"


def test_public_route_match_preserves_encoded_keys_and_action_suffixes():
    coverage = Coverage(
        {
            DOCUMENT: {"get": {}, "parameters": []},
            MERGE: {"post": {}},
            "/db/v1/tables/{name}/documents/count": {"post": {}},
            "/internal/v1/owners": {"get": {}},
        }
    )
    assert coverage.report()["operations"] == 3
    assert coverage.match("GET", "/db/v1/tables/t/documents/a%2Fb") == f"GET {DOCUMENT}"
    assert (
        coverage.match("POST", "/db/v1/tables/t/documents/a:merge") == f"POST {MERGE}"
    )
    assert coverage.match("GET", "/db/v1/tables/t/documents/count") is None
    assert coverage.match("GET", "/internal/v1/owners") is None


@pytest.mark.parametrize(
    "fixture",
    [
        "three_by_three_backup_cluster",
        "tenant_cluster",
        "managed_enrollment_cluster",
        "replication_backend",
    ],
)
@pytest.mark.parametrize("failure", [None, "call", "teardown"])
def test_replication_report_pairs_only_successful_same_scenario_requests(
    monkeypatch, tmp_path, fixture, failure
):
    recorder = Recorder(tmp_path / "report.json", Coverage({DOCUMENT: {"get": {}}}))

    server = tmp_path / "private-server"
    server.write_bytes(b"first build")
    cli = tmp_path / "private-cli"
    cli.write_bytes(b"cli")

    def send(session, request, **kwargs):
        return SimpleNamespace(
            history=[],
            status_code=kwargs["status"],
            text="disabled",
            headers={"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"},
        )

    monkeypatch.setattr(requests.Session, "send", send)

    def exercise(
        metadata, data, mode, *, fail=None, status=200, origin="gateway", rejected=False
    ):
        nodeid = f"test_replication.py::test_read[{mode}-{metadata}]"
        cluster = SimpleNamespace(
            metadata_command_prefix=(server, "metadata"),
            data_command_prefix=(server, "data"),
            cli_binary=cli,
            backend=metadata,
            data_backend=data,
            data_urls=["http://gateway"],
            metadata_admin_urls=["http://catalog"],
            host="localhost",
            additional_data_ports={7: (8001, 8002)},
        )
        value = (
            SimpleNamespace(name=metadata, owner=cluster)
            if fixture == "replication_backend"
            else cluster
        )
        item = SimpleNamespace(nodeid=nodeid, funcargs={fixture: value})
        hook = recorder.pytest_runtest_call(item)
        next(hook)
        request = requests.Request(
            "GET", f"http://{origin}/db/v1/tables/private/documents/secret?token=hidden"
        ).prepare()
        with requests.Session() as client:
            response = client.send(request, status=status)
            if mode == "ambiguous":
                assert_catalog_outcome(response, "unknown-v1")
            if rejected:
                assert_distributed_rejection(response, status, "disabled")
        if mode == "upgraded":
            cluster.data_command_prefix = (cli, "data")
        if mode == "replaced":
            server.write_bytes(b"new server during restart")
        with pytest.raises(StopIteration):
            next(hook)
        for phase in ("call", "teardown"):
            recorder.pytest_runtest_logreport(
                SimpleNamespace(nodeid=nodeid, when=phase, passed=phase != fail)
            )

    for backend in ("raft", "quepaxa"):
        exercise(backend, backend, "uncounted", status=403)
        exercise(backend, backend, "unasserted", status=409)
        exercise(backend, backend, "ambiguous", status=409, fail=failure)
        exercise(
            backend,
            backend,
            "different_codes",
            status=403 if backend == "raft" else 400,
            rejected=True,
        )
        exercise(backend, backend, "disabled", status=403, rejected=True, fail=failure)
    rejected = recorder.coverage.report()
    assert rejected["routes"][f"GET {DOCUMENT}"]["matched_outcomes"] == (
        [
            {
                "test": "test_replication.py::test_read[ambiguous-{engine}]",
                "role": "data",
                "status": 409,
                "outcome": "unknown-v1",
            }
        ]
        if failure is None
        else []
    )
    assert rejected["matched"] == 0
    assert rejected["rejected_only"] == int(failure is None)
    assert rejected["routes"][f"GET {DOCUMENT}"]["matched_rejections"] == (
        [
            {
                "test": "test_replication.py::test_read[disabled-{engine}]",
                "role": "data",
                "status": 403,
            }
        ]
        if failure is None
        else []
    )
    exercise("raft", "raft", "different_origins", origin="catalog")
    exercise("quepaxa", "quepaxa", "different_origins")
    exercise("raft", "raft", "strong")
    exercise("quepaxa", "raft", "strong")
    exercise("quepaxa", "quepaxa", "weak")
    exercise("quepaxa", "quepaxa", "strong", status=503)
    exercise("quepaxa", "quepaxa", "strong", origin="external")
    exercise("quepaxa", "quepaxa", "strong", origin="gateway:8000")
    exercise("quepaxa", "quepaxa", "strong", origin="gateway:secret@external")
    assert recorder.coverage.report()["matched"] == 0
    exercise("quepaxa", "quepaxa", "strong", fail=failure, origin="localhost:8001")
    assert recorder.coverage.report()["matched"] == int(failure is None)
    exercise("raft", "raft", "job", origin="admin:secret@catalog")
    exercise("quepaxa", "quepaxa", "job", origin="catalog")
    exercise("raft", "raft", "separate")
    server.write_bytes(b"second build")
    exercise("quepaxa", "quepaxa", "separate")
    exercise("quepaxa", "quepaxa", "upgraded")
    exercise("quepaxa", "quepaxa", "replaced")
    recorder.pytest_sessionfinish()
    report = recorder.output.read_text()
    assert all(word not in report for word in ("private", "secret", "hidden"))
    parsed = json.loads(report)
    assert len(parsed["builds"]) == 2
    assert parsed["rejected_only"] == 0
    assert parsed["excluded_binary_changes"] == [
        "test_replication.py::test_read[replaced-quepaxa]",
        "test_replication.py::test_read[upgraded-quepaxa]",
    ]
    row = parsed["routes"][f"GET {DOCUMENT}"]
    jobs = ["test_replication.py::test_read[job-{engine}]"]
    reads = (
        ["test_replication.py::test_read[strong-{engine}]"] if failure is None else []
    )
    assert row["matched"] == jobs + reads
    assert row["matched_by_role"] == {"metadata": jobs, "data": reads}


def test_checkpoint_coverage_preserves_managed_enrollment_profile(
    monkeypatch, tmp_path
):
    binary = tmp_path / "antfly"
    binary.write_bytes(b"build")
    recorder = Recorder(tmp_path / "report.json", Coverage({DOCUMENT: {"get": {}}}))
    monkeypatch.setattr(
        requests.Session,
        "send",
        lambda *args, **kwargs: SimpleNamespace(history=[], status_code=200),
    )
    test = (
        "test_managed_enrollment.py::"
        "test_managed_enrollment_publishes_after_pgwire_client_disconnect"
    )

    def run(profile, metadata, data, host="gateway"):
        nodeid = f"{test}[{profile}]"
        cluster = SimpleNamespace(
            metadata_command_prefix=(binary,),
            data_command_prefix=(binary,),
            cli_binary=binary,
            backend=metadata,
            data_backend=data,
            metadata_admin_urls=["http://catalog"],
            data_urls=["http://gateway"],
        )
        with recorder.observe_cluster(SimpleNamespace(nodeid=nodeid), cluster):
            requests.get(f"http://{host}/db/v1/tables/docs/documents/a")
        recorder.pytest_runtest_logreport(
            SimpleNamespace(nodeid=nodeid, when="teardown", passed=True)
        )

    case = "relational-strict-pq-compacted-catchup"
    run(case, "raft", "raft")
    run(case + "-quepaxa", "quepaxa", "raft")
    run("relational-aes-strict-pq-compacted-catchup-quepaxa-host", "quepaxa", "quepaxa")
    run(case + "-quepaxa-host", "quepaxa", "quepaxa", host="catalog")
    assert recorder.coverage.report()["matched"] == 0
    run(case + "-quepaxa-host", "quepaxa", "quepaxa")
    row = recorder.coverage.report()["routes"][f"GET {DOCUMENT}"]
    assert row["matched_by_role"] == {"data": [f"{test}[{case}]"], "metadata": []}


def _add_catalog_dispatch(routes, matrix):
    for role, operations in matrix.CATALOG_ROLES.items():
        for operation in operations:
            row = routes.setdefault(
                operation, {"matched": [matrix.CATALOG_DISPATCH], "matched_by_role": {}}
            )
            row["matched_by_role"][role] = [matrix.CATALOG_DISPATCH]


@pytest.mark.parametrize("name", ["standalone", "hot_standby"])
def test_conformance_excludes_deployment_only_fixtures(tmp_path, name):
    recorder = Recorder(tmp_path / "report.json", Coverage({DOCUMENT: {"get": {}}}))
    item = SimpleNamespace(
        nodeid=f"test_conformance[{name}]",
        funcargs={"replication_backend": SimpleNamespace(name=name, owner=object())},
    )
    hook = recorder.pytest_runtest_call(item)
    next(hook)
    with pytest.raises(StopIteration):
        next(hook)
    assert not recorder.pending


def test_catalog_dispatch_matrix_requires_each_listener_on_both_engines():
    import replication_matrix as matrix

    assert matrix.CATALOG_DISPATCH in matrix.scenarios()
    routes = {}
    _add_catalog_dispatch(routes, matrix)
    assert not list(matrix.catalog_dispatch_failures(routes))
    operation = "DELETE /db/v1/tables/{tableName}/indexes/{indexName}"
    for role in ("metadata", "data"):
        roles = routes[operation]["matched_by_role"]
        original = roles.pop(role)
        assert list(matrix.catalog_dispatch_failures(routes)) == [
            f"Missing paired {role} dispatch for {operation}"
        ]
        roles[role] = ["unrelated scenario"]
        assert list(matrix.catalog_dispatch_failures(routes))
        roles[role] = original
    del routes[operation]
    assert len(list(matrix.catalog_dispatch_failures(routes))) == 2


def test_backup_dispatch_requires_the_actual_listener_to_recover_the_reply():
    import replication_matrix as matrix

    operation = "POST /db/v1/backup"
    backups = {
        role: "test_online_merge_recovery.py::test_backup_checkpoint_dispatch"
        f"[{role}-backup_pin_reply-{{engine}}]"
        for role in ("metadata", "data")
    }
    roles = {role: [case] for role, case in backups.items()}
    routes = {operation: {"matched_by_role": roles}}
    for role, case in backups.items():
        assert case in matrix.scenarios(include_recovery=True)
        required = matrix.RECOVERY_ROLES[case]
        assert required == {role: (operation,)}
        assert not list(matrix.listener_failures(routes, case, required))
        # Table setup and polling can both pass on a different listener.
        # Neither should qualify the checkpoint request under test.
        roles[role] = ["another backup"]
        assert list(matrix.listener_failures(routes, case, required)) == [
            f"Missing paired {role} dispatch for {operation}"
        ]
        roles[role] = [case]


def test_recovery_pairs_native_owner_handoffs_on_data_sql():
    import replication_matrix as matrix

    prefix = "test_sql_boot_enrollment.py::"
    cases = {
        case
        for case in matrix.scenarios(include_recovery=True)
        if case.startswith(prefix)
    }
    for parent in ("replicated", "parent-only"):
        for point in ("stage", "activated", "released"):
            case = (
                f"{prefix}test_encrypted_private_fk_owner_loss"
                f"[{parent}-{point}-{{engine}}]"
            )
            assert case in cases
    assert f"{prefix}test_encrypted_fk_distinct_owners[{{engine}}]" in cases
    assert (
        f"{prefix}test_enrolled_owner_becomes_encrypted_replacement_voter[{{engine}}]"
        in cases
    )
    assert not any("before-stamp" in case for case in cases)  # Debug-only injection.
    for case in cases:
        assert matrix.RECOVERY_ROLES[case] == {"data": ("POST /db/v1/sql",)}


def test_recovery_requires_the_configured_submission_and_recovery_listeners():
    import replication_matrix as matrix

    cases = matrix.scenarios(include_recovery=True)
    assert set(matrix.GATEWAY_OUTCOMES) <= matrix.RECOVERY_ROLES.keys()
    for case, requirements in matrix.RECOVERY_ROLES.items():
        assert case in cases
        routes = {}
        for role, operations in requirements.items():
            for operation in operations:
                row = routes.setdefault(operation, {"matched_by_role": {}})
                row["matched_by_role"][role] = [case]
        assert not list(matrix.listener_failures(routes, case, requirements))
        for role, operations in requirements.items():
            for operation in operations:
                # A hit on a different listener or from a different test
                # cannot establish the requested recovery path.
                other = "data" if role == "metadata" else "metadata"
                roles = routes[operation]["matched_by_role"]
                prior = roles.copy()
                roles.update({other: [case], role: ["another case"]})
                assert list(matrix.listener_failures(routes, case, requirements)) == [
                    f"Missing paired {role} dispatch for {operation}"
                ]
                routes[operation]["matched_by_role"] = prior


def test_catalog_outcomes_require_matching_role_and_exact_result_for_each_fault():
    import replication_matrix as matrix

    cases = matrix.scenarios(include_recovery=True)
    for case, (operation, status, outcome) in matrix.GATEWAY_OUTCOMES.items():
        assert case in cases
        matched = {"test": case, "role": "data", "status": status, "outcome": outcome}
        routes = {operation: {"matched_outcomes": [matched], "matched": [case]}}
        assert not list(matrix.gateway_outcome_failures(routes, [case]))
        for replacement in (
            {"role": "metadata"},
            {"test": "another case"},
            {"status": 400},
            {"outcome": "another outcome"},
        ):
            routes[operation]["matched_outcomes"] = [matched | replacement]
            assert list(matrix.gateway_outcome_failures(routes, [case]))


def test_stateless_commit_requires_the_precise_abort_or_unknown_response():
    recorded = []
    response = SimpleNamespace(
        _record_gateway_outcome=recorded.append,
        status_code=500,
        text="internal error",
    )
    with pytest.raises(AssertionError):
        assert_stateless_commit_outcome(response, conflict=None)
    response.text = (
        "transaction outcome is unknown; do not retry this stateless request "
        "because it may already have committed; use a transaction session "
        "for retryable commits"
    )
    assert_stateless_commit_outcome(response, conflict=None)
    response.status_code = 409
    response.json = lambda: {
        "status": "aborted",
        "conflict": {
            "table": "users",
            "key": "account",
            "kind": "version_conflict",
            "participant": {"phase": "prepare"},
        },
    }
    with pytest.raises(AssertionError):
        assert_stateless_commit_outcome(response, conflict=None)
    with pytest.raises(AssertionError):
        assert_stateless_commit_outcome(response, conflict=("users", "other"))
    assert_stateless_commit_outcome(response, conflict=("users", "account"))
    result = response.json()
    response.json = lambda: result
    result["conflict"]["kind"] = "intent_conflict"
    with pytest.raises(AssertionError):
        assert_stateless_commit_outcome(response, conflict=("users", "account"))
    result["conflict"]["kind"] = "version_conflict"
    result["conflict"]["participant"]["phase"] = "begin"
    with pytest.raises(AssertionError):
        assert_stateless_commit_outcome(response, conflict=("users", "account"))
    assert recorded == ["stateless_outcome_unknown", "stateless_aborted"]


def test_decoder_rejection_evidence_excludes_pending_or_unrelated_responses():
    recorded = []
    result = {
        "code": "53300",
        "retryable": True,
        "transaction_status": "idle",
        "message": "No schema change was admitted.",
    }
    response = SimpleNamespace(
        status_code=503, json=lambda: result, _record_gateway_outcome=recorded.append
    )
    assert_catalog_outcome(response, "ddl_decoder_unavailable")
    for invalid in (
        {"code": "55P03"},
        {"message": "Unrelated failure"},
        {"transaction_status": "aborted"},
        {"retryable": False},
        {"catalog_receipt": {"state": "unknown"}},
    ):
        response.json = lambda invalid=invalid: result | invalid
        with pytest.raises(AssertionError):
            assert_catalog_outcome(response, "ddl_decoder_unavailable")
    assert recorded == ["ddl_decoder_unavailable"]


def test_catalog_outcome_assertions_distinguish_unknown_reads_and_writes():
    pending = SimpleNamespace(
        status_code=503, text="MetadataMutationOutcomeUnknown", headers={}
    )
    record = []
    pending._record_gateway_outcome = record.append
    assert_catalog_outcome(pending, pending.text)
    pending.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
    with pytest.raises(AssertionError):
        assert_catalog_outcome(pending, pending.text)
    with pytest.raises(AssertionError):
        assert_catalog_outcome(pending, "unknown-v1")
    pending.status_code = 409
    assert_catalog_outcome(pending, "unknown-v1")
    pending.json = lambda: {"code": "transaction_outcome_unknown", "retryable": False}
    with pytest.raises(AssertionError):
        assert_catalog_outcome(pending, "graph_cycle")
    assert_catalog_outcome(pending, "transaction_outcome_unknown")
    pending.json = lambda: {"code": "graph_cycle", "retryable": True}
    with pytest.raises(AssertionError):
        assert_catalog_outcome(pending, "graph_cycle")
    pending.json = lambda: {"code": "backup_outcome_ambiguous", "retryable": True}
    with pytest.raises(AssertionError):
        assert_catalog_outcome(pending, "backup_outcome_ambiguous")
    pending.json = lambda: {"code": "backup_outcome_ambiguous", "retryable": False}
    assert_catalog_outcome(pending, "backup_outcome_ambiguous")
    for result in (
        {"error": "artifact_producer_in_use", "retryable": True},
        {"error": "artifact_already_exists", "retryable": False},
    ):
        pending.json = lambda result=result: result
        with pytest.raises(AssertionError):
            assert_catalog_outcome(pending, "artifact_producer_in_use")
    pending.json = lambda: {"error": "artifact_producer_in_use", "retryable": False}
    assert_catalog_outcome(pending, "artifact_producer_in_use")
    assert record == [
        pending.text,
        "unknown-v1",
        "transaction_outcome_unknown",
        "backup_outcome_ambiguous",
        "artifact_producer_in_use",
    ]


def _catalog_contract():
    return {
        "catalog_features": 0xFFFF,
        "catalog_routing_protocol_min": 2,
        "catalog_routing_protocol_max": 2,
    }


def test_catalog_dispatch_requires_exact_features_and_protocol_after_teardown(tmp_path):
    import replication_matrix as matrix

    recorder = Recorder(tmp_path / "report.json", Coverage({DOCUMENT: {"get": {}}}))
    case = matrix.CATALOG_DISPATCH

    def record(engine, passed, *, capabilities=None):
        node = case.format(engine=engine)
        recorder.pending[node] = (
            case,
            f"{engine}/{engine}",
            set(),
            ("sha",) * 3,
            set(),
            set(),
        )
        properties = dict(_catalog_contract() if capabilities is None else capabilities)
        properties["other"] = "private"
        recorder.pytest_runtest_logreport(
            SimpleNamespace(
                nodeid=node,
                when="teardown",
                passed=passed,
                user_properties=list(properties.items()),
            )
        )

    def build():
        return recorder.report()["builds"][0]

    record("raft", True)
    record("quepaxa", False)
    assert build()["catalog_capabilities"] == {"raft": _catalog_contract()}
    assert list(matrix.catalog_capability_failures(build()))
    record("quepaxa", True)
    assert not list(matrix.catalog_capability_failures(build()))
    for field, value in (
        ("catalog_features", 0x7FFF),
        ("catalog_features", 0x1FFFF),
        ("catalog_features", -1),
        ("catalog_features", 1 << 32),
        ("catalog_routing_protocol_min", True),
        ("catalog_routing_protocol_max", 3),
        ("catalog_routing_protocol_max", 1),
    ):
        record("quepaxa", True, capabilities={**_catalog_contract(), field: value})
        assert list(matrix.catalog_capability_failures(build())), (field, value)


@pytest.mark.parametrize("verb", ["POST", "DELETE"])
def test_table_recovery_needs_the_gateway_outcome_even_with_a_matching_create(verb):
    import replication_matrix as matrix

    case = (
        matrix._DROP_REPLY
        if verb == "DELETE"
        else matrix._CREATE_REPLY + "[create_unconfirmed-{engine}]"
    )
    operation = f"{verb} /db/v1/tables/{{tableName}}"
    coverage = Coverage(
        {"/db/v1/tables/{tableName}": {"post": {}, "get": {}, "delete": {}}}
    )
    build = {f"{role}_sha256": "candidate" for role in ("metadata", "data", "cli")}
    build["tests"] = list(matrix.node_ids([case]))
    for engine in ("raft", "quepaxa"):
        coverage.record(
            case,
            f"{engine}/{engine}",
            {
                ("data", f"{method} /db/v1/tables/{{tableName}}")
                for method in ("POST", "GET")
            },
            ("candidate",) * 3,
            set(),
            {("data", operation, 409, "unknown-v1")},
        )
    report = dict(coverage.report(), builds=[build], excluded_binary_changes=[])
    assert not list(matrix.scenario_failures(report, [case], "candidate"))
    # A passing focused pair cannot certify the complete release matrix.
    assert list(matrix.failures(report, [case], "candidate"))
    report["routes"][operation]["matched_outcomes"].clear()
    assert list(matrix.scenario_failures(report, [case], "candidate")) == [
        f"Missing paired data gateway outcome unknown-v1 for {operation} in {case}"
    ]


def test_release_matrix_requires_one_candidate_and_all_matched_cases():
    import replication_matrix as matrix

    cases = matrix.scenarios()
    nodes = list(matrix.node_ids(cases))
    assert len(nodes) == 2 * len(cases)
    assert len(nodes) == len(set(nodes))
    build = {
        "metadata_sha256": "candidate",
        "data_sha256": "candidate",
        "cli_sha256": "candidate",
        "tests": list(nodes),
        "catalog_capabilities": {
            engine: _catalog_contract() for engine in ("raft", "quepaxa")
        },
    }
    routes = {
        operation: {
            "observed": {},
            "matched": [],
            "matched_rejections": [
                {"role": "data", "status": status, "test": cases[0]}
            ],
        }
        for operation, status in matrix.REJECTIONS.items()
    }
    _add_catalog_dispatch(routes, matrix)
    for case, roles in matrix.RECOVERY_ROLES.items():
        if case in cases:
            for role, operations in roles.items():
                for operation in operations:
                    row = routes.setdefault(
                        operation, {"matched": [], "matched_by_role": {}}
                    )
                    row["matched"].append(case)
                    row["matched_by_role"].setdefault(role, []).append(case)
    for case, (operation, status, outcome) in matrix.GATEWAY_OUTCOMES.items():
        if case in cases:
            routes[operation].setdefault("matched_outcomes", []).append(
                {"test": case, "role": "data", "status": status, "outcome": outcome}
            )
    routes[DOCUMENT] = {"matched": list(cases)}
    report = {"routes": routes, "builds": [build], "excluded_binary_changes": []}

    def errors():
        return list(matrix.failures(report, cases, "candidate"))

    assert errors() == []
    build["catalog_capabilities"]["quepaxa"]["catalog_features"] |= 1 << 18
    assert errors()
    build["catalog_capabilities"]["quepaxa"] = _catalog_contract()
    assert errors() == []
    report["excluded_binary_changes"].append(nodes[0])
    assert errors()
    report["excluded_binary_changes"].clear()
    report["builds"].append(dict(build))
    assert errors()
    report["builds"].pop()
    for role in ("metadata_sha256", "data_sha256", "cli_sha256"):
        build[role] = "other"
        assert errors()
        build[role] = "candidate"
    build["tests"].pop()
    assert errors()
    build["tests"].append(nodes[-1])
    routes[DOCUMENT]["matched"].pop()
    assert errors()
    routes[DOCUMENT]["matched"].append(cases[-1])
    assert not errors()
    routes["GET /db/v1/new"] = {"matched": [], "matched_rejections": [{"status": 403}]}
    assert errors()
    del routes["GET /db/v1/new"]
    operation = next(iter(matrix.REJECTIONS))
    entry = routes[operation]["matched_rejections"][0]
    entry["role"] = "metadata"
    assert errors()
    entry["role"] = "data"
    entry["status"] = 404
    assert errors()
    entry["status"] = matrix.REJECTIONS[operation]
    routes[operation]["observed"]["raft/raft"] = [cases[0]]
    assert errors()
    del routes[operation]
    assert errors()


@pytest.mark.parametrize("exit_code", [0, 1, 4, -9])
@pytest.mark.parametrize("loopback_s3", [False, True])
def test_matrix_runner_pins_roles_and_requires_fresh_evidence(
    monkeypatch, tmp_path, exit_code, loopback_s3
):
    import hashlib
    from pathlib import Path

    import replication_matrix as matrix

    binary = tmp_path / "antfly"
    binary.write_bytes(b"candidate")
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    output = tmp_path / "report.json"
    output.write_text('{"matrix": {"passed": true}}')
    case = "test_read.py::test_get[{engine}]"

    def scenarios(include_recovery, include_loopback_s3):
        assert not include_recovery
        assert include_loopback_s3 is loopback_s3
        return [case]

    monkeypatch.setattr(matrix, "scenarios", scenarios)
    monkeypatch.setattr(matrix, "REJECTIONS", {})
    monkeypatch.setattr(matrix.shutil, "which", lambda name: name)
    monkeypatch.setenv("ANTFLY_E2E_LOOPBACK_S3", "unrelated")
    monkeypatch.setattr(
        matrix.sys,
        "argv",
        [
            "matrix",
            "--binary",
            str(binary),
            "--report",
            str(output),
            *(["--include-loopback-s3"] if loopback_s3 else []),
        ],
    )
    overrides = {
        "ANTFLY_E2E_DATA_BIN",
        "ANTFLY_E2E_METADATA_BIN",
        "ANTFLY_CLI_BIN",
        "ANTFLY_E2E_ROLLING_TARGET_BIN",
    }
    for name in overrides:
        monkeypatch.setenv(name, "unrelated")

    def run(command, *, env, cwd, check):
        assert cwd == matrix.ROOT and not check
        assert env["ANTFLY_BIN"] == str(binary)
        assert env["ANTFLY_E2E_QUEPAXA"] == "1"
        assert env.get("ANTFLY_E2E_LOOPBACK_S3") == ("1" if loopback_s3 else None)
        assert overrides.isdisjoint(env)
        nodes = list(matrix.node_ids([case]))
        assert command[-2:] == nodes
        path = Path(command[-3].split("=", 1)[1])
        assert path != output and not path.read_bytes()
        assert command[-4] == f"--replication-progress={output}"
        assert json.loads(output.read_text())["matrix"]["passed"] is False
        if exit_code != 4:
            coverage = Coverage({DOCUMENT: {"get": {}}})
            for engine in ("raft", "quepaxa"):
                coverage.record(
                    case,
                    f"{engine}/{engine}",
                    {("data", f"GET {DOCUMENT}")},
                    (digest,) * 3,
                    set(),
                    set(),
                )
            report = coverage.report()
            build = {f"{role}_sha256": digest for role in ("metadata", "data", "cli")}
            report.update(builds=[dict(build, tests=nodes)], excluded_binary_changes=[])
            if exit_code == -9:
                matrix.publish_report(output, report, incomplete=True)
            else:
                path.write_text(json.dumps(report))
        return SimpleNamespace(returncode=exit_code)

    monkeypatch.setattr(matrix.subprocess, "run", run)
    assert matrix.main() == exit_code
    verdict = json.loads(output.read_text())["matrix"]
    assert verdict["passed"] == (exit_code == 0)
    assert verdict["binary_sha256"] == digest
    assert verdict["include_loopback_s3"] is loopback_s3
    assert bool(verdict["failures"]) == (exit_code in (4, -9))
    if exit_code == -9:
        assert json.loads(output.read_text())["matched"] == 1
    assert set(tmp_path.iterdir()) == {binary, output}


def test_loopback_s3_matrix_pairs_formats_and_publication_faults():
    import replication_matrix as matrix

    base = list(matrix.node_ids(matrix.scenarios(include_recovery=True)))
    full = list(matrix.node_ids(matrix.scenarios(True, include_loopback_s3=True)))
    assert full[: len(base)] == base
    added = full[len(base) :]
    assert len(added) == 24
    for engine in ("raft", "quepaxa"):
        for backup_format in ("native", "portable"):
            for fault in (
                "decision",
                "aggregate",
                "unavailable",
                "decision_unavailable",
                "cleanup_conflict",
                "marker_full",
            ):
                assert (
                    "test_backup_publication.py::test_distributed_s3_publication_after_cold_catalog"
                    f"[{fault}-{backup_format}-{engine}]" in added
                )


def test_recovery_matrix_extends_public_routes_without_duplicate_pairs():
    import replication_matrix as matrix

    base = list(matrix.node_ids(matrix.scenarios()))
    extended = list(matrix.node_ids(matrix.scenarios(include_recovery=True)))
    assert extended[: len(base)] == base
    for engine in ("raft", "quepaxa"):
        for case in (
            "requested_split_preserves_rows_on_both_ranges",
            "autoscaling_finalizes_shard_split_from_size_threshold",
            "requested_reallocation_merges_undersized_ranges",
            "vopr_topology_survives_cold_quorums",
            "autoscaling_adds_data_node_and_assigns_placements",
            "autoscaling_drains_stops_and_finalizes_data_node_without_losing_reads",
        ):
            node = f"test_scaling.py::test_{case}[{engine}]"
            assert extended[len(base) :].count(node) == 1
        cold = f"test_scaling.py::test_autoscaling_adds_data_node_and_assigns_placements[{engine}-cold-metadata]"
        assert extended[len(base) :].count(cold) == 1
        for fault in ("reply_loss", "follower_delivery"):
            assert (
                sum(
                    node.endswith(f"[publication-{fault}-{engine}]")
                    for node in extended[len(base) :]
                )
                == 1
            )
        recovery = extended[len(base) :]
        for fault in ("begin", "chunk", "seal", "accepted"):
            node = (
                "test_online_merge_recovery.py::"
                "test_native_cdc_upload_survives_checkpoint_owner_merge"
                f"[{engine}-cdc_{fault}]"
            )
            assert recovery.count(node) == 1
        for mode in ("create_reply", "create_unconfirmed"):
            node = (
                "test_metadata_mutation_discovery.py::"
                f"test_create_commit_lost_reply_is_observed_without_redelivery[{mode}-{engine}]"
            )
            assert recovery.count(node) == 1
        assert (
            recovery.count(
                f"test_commit_requirements.py::test_distributed_direct_enrichment_gate[{engine}]"
            )
            == 1
        )
        for interruption in (
            "dag_source_commit_reply-lost_reply",
            "dag_source_commit_reply-blocked_delivery",
            "dag_source_cleanup_reply-lost_cleanup",
        ):
            node = (
                "test_graph.py::test_hosted_dag_transactions_across_replica_sets"
                f"[{interruption}-{engine}]"
            )
            assert recovery.count(node) == 1
        for shards in (1, 2):
            node = f"test_graph.py::test_hosted_generated_dag_publication[{shards}-{engine}]"
            assert recovery.count(node) == 1
        for kind in ("native", "portable"):
            for fault in (
                "shard_reply",
                "pin_reply",
                "release_reply",
                "release_crash",
                "export_crash",
                "freeze_crash",
            ):
                node = (
                    "test_online_merge_recovery.py::test_backup_recovers_lost_owner_reply"
                    f"[{kind}-backup_{fault}-{engine}]"
                )
                assert recovery.count(node) == 1


@pytest.mark.parametrize(
    "fixture",
    [
        "drain_scaling_cluster",
        "scale_out_scaling_cluster",
        "split_scaling_cluster",
        "manual_merge_cluster",
        "resolution_cluster",
    ],
)
def test_scaling_report_pairs_only_replicated_listeners(tmp_path, monkeypatch, fixture):
    recorder = Recorder(tmp_path / "report.json", Coverage({DOCUMENT: {"get": {}}}))
    binary = tmp_path / "antfly"
    binary.write_bytes(b"combined")
    monkeypatch.setattr(
        requests.Session,
        "send",
        lambda *a, **kw: SimpleNamespace(history=[], status_code=200),
    )
    for engine in ("raft", "quepaxa"):
        cluster = SimpleNamespace(
            metadata_command_prefix=(binary, "metadata"),
            data_command_prefix=(binary, "data"),
            cli_binary=binary,
            backend=engine,
            replication_factor=3,
            data_base_urls=["http://data:8000"],
            metadata_urls=["http://catalog:9000"],
        )
        for replicas, port in ((1, 8000), (3, 8001), (3, 8000)):
            cluster.replication_factor = replicas
            node = f"test_scaling.py::test_split[{replicas}-{port}-{engine}]"
            scaling_out = fixture == "scale_out_scaling_cluster"
            value = (cluster, True) if scaling_out else cluster
            item = SimpleNamespace(nodeid=node, funcargs={fixture: value})
            if scaling_out:
                cluster.data_base_urls = ["http://data:8001"]
            hook = recorder.pytest_runtest_call(item)
            next(hook)
            if scaling_out:
                # Only requests to the newly bound listener should count.
                cluster.data_base_urls = ["http://data:8000"]
            requests.get(f"http://data:{port}/db/v1/tables/t/documents/k")
            with pytest.raises(StopIteration):
                next(hook)
            for phase in ("call", "teardown"):
                recorder.pytest_runtest_logreport(
                    SimpleNamespace(nodeid=node, when=phase, passed=True)
                )
    assert recorder.coverage.report()["routes"][f"GET {DOCUMENT}"]["matched"] == [
        "test_scaling.py::test_split[3-8000-{engine}]"
    ]


@pytest.mark.parametrize("replace_binary", [False, True])
def test_recovery_report_requires_same_binary_on_both_clusters(
    tmp_path, monkeypatch, replace_binary
):
    coverage = Coverage({DOCUMENT: {"get": {}}, MERGE: {"post": {}}})
    recorder = Recorder(tmp_path / "report.json", coverage)
    binary = tmp_path / "server"
    monkeypatch.setattr(
        requests.Session,
        "send",
        lambda *a, **kw: SimpleNamespace(history=[], status_code=200),
    )
    for engine in ("raft", "quepaxa"):
        binary.write_bytes(b"original")
        cluster = SimpleNamespace(
            metadata_command_prefix=(binary,),
            data_command_prefix=(binary,),
            cli_binary=binary,
            backend=engine,
            data_backend=engine,
            metadata_admin_urls=[],
            additional_data_ports={},
        )
        item = SimpleNamespace(
            nodeid=f"test_restore[{engine}]",
            funcargs={"recovery_cluster": lambda current=cluster: nullcontext(current)},
        )
        hook = recorder.pytest_runtest_call(item)
        next(hook)
        for role, method, suffix in (
            ("source", "GET", ""),
            ("target", "POST", ":merge"),
        ):
            if role == "target" and replace_binary:
                binary.write_bytes(b"replacement")
            cluster.data_urls = [f"http://{role}"]
            with item.funcargs["recovery_cluster"](), requests.Session() as client:
                client.request(
                    method, f"http://{role}/db/v1/tables/t/documents/a{suffix}"
                )
        with pytest.raises(StopIteration):
            next(hook)
        recorder.pytest_runtest_logreport(
            SimpleNamespace(nodeid=item.nodeid, when="teardown", passed=True)
        )
    assert len(recorder.changed) == (2 if replace_binary else 0)
    assert coverage.report()["matched"] == (0 if replace_binary else 2)


def test_partial_matrix_evidence_excludes_failed_teardown(tmp_path):
    progress = tmp_path / "progress.json"
    output = tmp_path / "final.json"
    recorder = Recorder(output, Coverage({DOCUMENT: {"get": {}}}), progress)
    case = "test_read.py::test_get[{engine}]"
    for engine, passed in (("raft", True), ("quepaxa", False)):
        node = case.format(engine=engine)
        recorder.pending[node] = (
            case,
            f"{engine}/{engine}",
            {("data", f"GET {DOCUMENT}")},
            ("sha",) * 3,
            set(),
            set(),
        )
        recorder.pytest_runtest_logreport(
            SimpleNamespace(nodeid=node, when="teardown", passed=passed)
        )
        partial = json.loads(progress.read_text())
        assert not partial["matrix"]["passed"]
        assert partial["builds"][0]["tests"] == [case.format(engine="raft")]
        assert partial["matched"] == 0
        assert not output.exists()
    recorder.pytest_sessionfinish()
    assert "matrix" not in json.loads(output.read_text())
