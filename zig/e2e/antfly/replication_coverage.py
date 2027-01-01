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

"""Optional pytest plugin for matched distributed HTTP workloads.

Run from this directory with -p replication_coverage --replication-report=FILE.
Requires PyYAML only when collecting a report. Use one pytest process so
the report covers the entire selected suite.
"""

from __future__ import annotations

import hashlib
import re
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests
from replication_matrix import (
    CATALOG_CAPABILITY_FIELDS,
    CATALOG_DISPATCH,
    MANAGED_ENROLLMENT,
    publish_report,
)

_METHODS = {"get", "put", "post", "delete", "options", "head", "patch", "trace"}
_PARAMETER = re.compile(r"\{[^{}]+\}")


def _origin(url):
    # Metadata public URLs may carry fixture credentials. Match the listener
    # independently of userinfo and keep request credentials out of reports.
    return url.scheme, url.hostname, url.port


def assert_distributed_rejection(response, status, expected):
    """Count only an explicitly asserted rejection, separately from success."""
    assert 400 <= status < 500
    assert response.status_code == status, response.text
    actual = response.json() if isinstance(expected, dict) else response.text
    assert actual == expected
    record = getattr(response, "_record_replication_rejection", None)
    if record is not None:
        record()


def assert_catalog_outcome(response, expected):
    """Check the public contract before recording an ambiguous or terminal outcome."""
    if expected == "MetadataMutationOutcomeUnknown":
        # A status read can find no receipt. It did not submit a mutation.
        assert response.status_code == 503, response.status_code
        assert response.text.strip() == expected, response.text
        assert "X-Antfly-Raft-Mutation-Outcome" not in response.headers
    elif expected == "ddl_decoder_unavailable":
        assert response.status_code == 503, response.status_code
        result = response.json()
        assert result["code"] == "53300" and result["retryable"] is True
        assert result["transaction_status"] == "idle"
        assert "No schema change was admitted." in result["message"]
        assert result.get("catalog_receipt") is None
    elif expected == "unknown-v1":
        assert response.status_code == 409, response.text
        assert response.headers.get("X-Antfly-Raft-Mutation-Outcome") == expected
    elif expected == "artifact_producer_in_use":
        assert response.status_code == 409, response.text
        result = response.json()
        assert result["error"] == expected and result["retryable"] is False, result
    elif expected in (
        "graph_cycle",
        "transaction_outcome_unknown",
        "backup_outcome_ambiguous",
    ):
        assert response.status_code == 409, response.text
        result = response.json()
        assert result["code"] == expected and result["retryable"] is False, result
    else:
        raise ValueError("Unknown catalog outcome")
    _record_gateway_outcome(response, expected)


def _record_gateway_outcome(response, outcome):
    record = getattr(response, "_record_gateway_outcome", None)
    if record is not None:
        record(outcome)


def assert_stateless_commit_outcome(response, *, conflict):
    """A lost status reply cannot prove that a conflicting write aborted."""
    if conflict is None:
        assert response.status_code == 500, response.status_code
        assert response.text == (
            "transaction outcome is unknown; do not retry this stateless request "
            "because it may already have committed; use a transaction session "
            "for retryable commits"
        )
        _record_gateway_outcome(response, "stateless_outcome_unknown")
    else:
        assert response.status_code == 409, response.status_code
        result = response.json()
        assert result["status"] == "aborted"
        detail = result["conflict"]
        assert (detail["table"], detail["key"]) == conflict
        assert detail["kind"] == "version_conflict"
        assert detail["participant"]["phase"] == "prepare"
        _record_gateway_outcome(response, "stateless_aborted")


class Coverage:
    def __init__(self, paths):
        self.routes = []
        self.operations = {}
        self.rejections = defaultdict(lambda: defaultdict(set))
        self.outcomes = defaultdict(lambda: defaultdict(set))
        for path, entry in paths.items():
            if not path.startswith("/db/v1/"):
                continue
            methods = {key.upper() for key in entry if key in _METHODS}
            literals = _PARAMETER.split(path)
            pattern = "[^/]+".join(map(re.escape, literals))
            self.routes.append(
                (sum(map(len, literals)), re.compile(pattern), path, methods)
            )
            for method in methods:
                self.operations[f"{method} {path}"] = defaultdict(set)
        # Match concrete paths before parameters, including action suffixes.
        self.routes.sort(key=lambda route: route[0], reverse=True)
        if not self.operations:
            raise ValueError("No database operations found in the public contract")

    def match(self, method, path):
        for _, pattern, template, methods in self.routes:
            if pattern.fullmatch(path):
                return f"{method} {template}" if method in methods else None
        return None

    def record(self, scenario, backend, operations, binaries, rejections, outcomes):
        for role, operation, status, outcome in outcomes:
            self.outcomes[operation][backend].add(
                (scenario, binaries, role, status, outcome)
            )
        for role, operation, status in rejections:
            self.rejections[operation][backend].add((scenario, binaries, role, status))
        for role, operation in operations:
            self.operations[operation][backend].add((scenario, binaries, role))

    def report(self):
        rows = {}
        for operation, observed in sorted(self.operations.items()):
            shared = observed.get("raft/raft", set()) & observed.get(
                "quepaxa/quepaxa", set()
            )
            rejected = self.rejections.get(operation, {})
            paired = rejected.get("raft/raft", set()) & rejected.get(
                "quepaxa/quepaxa", set()
            )
            outcomes = self.outcomes.get(operation, {})
            common_outcomes = outcomes.get("raft/raft", set()) & outcomes.get(
                "quepaxa/quepaxa", set()
            )
            rows[operation] = {
                "matched_outcomes": [
                    {"test": test, "role": role, "status": status, "outcome": outcome}
                    for test, role, status, outcome in sorted(
                        {(t, r, s, o) for t, _, r, s, o in common_outcomes}
                    )
                ],
                "matched_rejections": [
                    {"test": test, "role": role, "status": status}
                    for test, role, status in sorted(
                        {(t, r, s) for t, _, r, s in paired}
                    )
                ],
                "matched": sorted({test for test, _, _ in shared}),
                "matched_by_role": {
                    role: sorted({test for test, _, origin in shared if origin == role})
                    for role in ("metadata", "data")
                },
                "observed": {
                    name: sorted({test for test, _, _ in tests})
                    for name, tests in sorted(observed.items())
                },
            }
        return {
            "operations": len(rows),
            "matched": sum(bool(row["matched"]) for row in rows.values()),
            "rejected_only": sum(
                bool(row["matched_rejections"]) and not row["matched"]
                for row in rows.values()
            ),
            "routes": rows,
        }


def pytest_addoption(parser):
    parser.addoption(
        "--replication-progress",
        type=Path,
        help="Save incomplete matrix evidence after teardown",
    )
    parser.addoption(
        "--replication-report",
        type=Path,
        help="Write matched 3x3 public route observations",
    )


def pytest_configure(config):
    output = config.getoption("--replication-report")
    if not output:
        return
    if config.getoption("numprocesses", default=0):
        raise pytest.UsageError("--replication-report requires -n0")
    try:
        import yaml
    except ImportError as exc:
        raise pytest.UsageError("--replication-report requires PyYAML") from exc
    contract = Path(__file__).resolve().parents[3] / "openapi.yaml"
    document = yaml.safe_load(contract.read_text(encoding="utf-8"))
    progress = config.getoption("--replication-progress")
    config.pluginmanager.register(
        Recorder(output, Coverage(document["paths"]), progress)
    )


class Recorder:
    def __init__(self, output, coverage, progress=None):
        self.progress = progress
        self.output = output
        self.coverage = coverage
        self.pending = {}
        self.digests = {}
        self.builds = defaultdict(set)
        self.capabilities = defaultdict(dict)
        self.changed = set()

    def fingerprint(self, path):
        # The combined server can be large. Hash it once per file version,
        # even when all roles share an executable.
        path = Path(path)
        info = path.stat()
        key = (
            info.st_dev,
            info.st_ino,
            info.st_size,
            info.st_mtime_ns,
            info.st_ctime_ns,
        )
        if key not in self.digests:
            with path.open("rb") as executable:
                self.digests[key] = hashlib.file_digest(
                    executable, "sha256"
                ).hexdigest()
        return self.digests[key]

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_call(self, item):
        cluster = item.funcargs.get("three_by_three_backup_cluster")
        if cluster is None:
            cluster = item.funcargs.get("tenant_cluster")
        if cluster is None:
            cluster = item.funcargs.get("managed_enrollment_cluster")
        if cluster is None:
            backend = item.funcargs.get("replication_backend")
            if backend is not None and backend.name in ("raft", "quepaxa"):
                cluster = backend.owner
        if cluster is not None:
            with self.observe_cluster(item, cluster):
                yield
            return
        for name in (
            "catalog_cluster",
            "drain_scaling_cluster",
            "scale_out_scaling_cluster",
            "split_scaling_cluster",
            "manual_merge_cluster",
            "resolution_cluster",
        ):
            cluster = item.funcargs.get(name)
            if name == "scale_out_scaling_cluster" and cluster is not None:
                cluster, _cold_metadata = cluster
            if cluster is not None and cluster.replication_factor == 3:
                with self.observe_cluster(item, cluster, scaling=True):
                    yield
                return
        factory = item.funcargs.get("recovery_cluster")
        if factory is None:
            yield
            return

        # The source exits before the destination starts. Only observe
        # listeners during their own lifetime, even if ports get reused.
        @contextmanager
        def observe_recovery():
            with factory() as active, self.observe_cluster(item, active):
                yield active

        with pytest.MonkeyPatch.context() as patch:
            patch.setitem(item.funcargs, "recovery_cluster", observe_recovery)
            yield

    @contextmanager
    def observe_cluster(self, item, cluster, *, scaling=False):
        # Scaling fixtures start both roles from one backend setting.
        data_backend = cluster.backend if scaling else cluster.data_backend
        backend = f"{cluster.backend}/{data_backend}"
        # Managed enrollment keeps the unsuffixed Raft IDs used by the
        # transport runner. Only the full QuePaxa deployment has this suffix.
        # Preserve the cipher, checkpoint mode and every other fixture ID.
        if (
            backend == "quepaxa/quepaxa"
            and item.nodeid.startswith(f"{MANAGED_ENROLLMENT}[")
            and item.nodeid.endswith("-quepaxa-host]")
        ):
            scenario = item.nodeid.removesuffix("-quepaxa-host]") + "]"
        else:
            scenario = re.sub(
                r"(?<=[\[-])" + re.escape(cluster.backend) + r"(?=[\]-])",
                "{engine}",
                item.nodeid,
                count=1,
            )

        def current_binaries():
            return tuple(
                map(
                    self.fingerprint,
                    (
                        cluster.metadata_command_prefix[0],
                        cluster.data_command_prefix[0],
                        cluster.cli_binary,
                    ),
                )
            )

        binaries = current_binaries()
        metadata = cluster.metadata_urls if scaling else cluster.metadata_admin_urls
        data_origins = (
            set() if scaling else {_origin(urlsplit(url)) for url in cluster.data_urls}
        )
        metadata_origins = {_origin(urlsplit(url)) for url in metadata}
        hits = set()
        rejections = set()
        outcomes = set()
        send = requests.Session.send

        def is_data_listener(origin):
            if scaling:
                # A scaling operation can add a voter or rebind its API port.
                return any(
                    origin == _origin(urlsplit(url)) for url in cluster.data_base_urls
                )
            # Extra gateways are started after placement to force remote
            # participant writes. Their API ports are reserved by the fixture.
            return origin in data_origins or any(
                origin == ("http", cluster.host, ports[0])
                for ports in cluster.additional_data_ports.copy().values()
            )

        def observe(session, request, **kwargs):
            response = send(session, request, **kwargs)
            url = urlsplit(request.url)
            origin = _origin(url)
            if origin in metadata_origins:
                role = "metadata"
            elif is_data_listener(origin):
                role = "data"
            else:
                return response
            if not response.history:
                operation = self.coverage.match(request.method, url.path)
                status = response.status_code
                if operation and 200 <= status < 300:
                    hits.add((role, operation))
                elif operation and 400 <= status < 500:
                    response._record_replication_rejection = lambda: rejections.add(
                        (role, operation, status)
                    )
                if operation and status in (409, 500, 503):
                    response._record_gateway_outcome = lambda outcome: outcomes.add(
                        (role, operation, status, outcome)
                    )
            return response

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(requests.Session, "send", observe)
            yield
        prior = self.pending.pop(item.nodeid, None)
        if item.nodeid in self.changed or binaries != current_binaries():
            # A cold restart may have picked up another executable.
            self.changed.add(item.nodeid)
            return
        if prior is not None:
            (
                old_scenario,
                old_backend,
                old_hits,
                old_binaries,
                old_rejections,
                old_outcomes,
            ) = prior
            if (scenario, backend, binaries) != (
                old_scenario,
                old_backend,
                old_binaries,
            ):
                self.changed.add(item.nodeid)
                return
            hits.update(old_hits)
            rejections.update(old_rejections)
            outcomes.update(old_outcomes)
        self.pending[item.nodeid] = (
            scenario,
            backend,
            hits,
            binaries,
            rejections,
            outcomes,
        )

    def pytest_runtest_logreport(self, report):
        if report.when == "setup":
            return
        if not report.passed or hasattr(report, "wasxfail"):
            self.pending.pop(report.nodeid, None)
        elif report.when == "teardown":
            result = self.pending.pop(report.nodeid, None)
            if result:
                self.coverage.record(*result)
                scenario, backend, _, binaries, _, _ = result
                self.builds[binaries].add(report.nodeid)
                if scenario == CATALOG_DISPATCH:
                    # Only record allowlisted numbers after successful teardown.
                    # Never copy arbitrary user properties or request metadata.
                    engine, data = backend.split("/")
                    if engine == data and report.nodeid == scenario.format(
                        engine=engine
                    ):
                        self.capabilities[binaries][engine] = {
                            name: value
                            for name, value in report.user_properties
                            if name in CATALOG_CAPABILITY_FIELDS and type(value) is int
                        }

        if report.when == "teardown" and self.progress is not None:
            publish_report(self.progress, self.report(), incomplete=True)

    def report(self):
        report = self.coverage.report()
        report["builds"] = [
            {
                "metadata_sha256": metadata,
                "data_sha256": data,
                "cli_sha256": cli,
                "tests": sorted(tests),
                "catalog_capabilities": self.capabilities.get(
                    (metadata, data, cli), {}
                ),
            }
            for (metadata, data, cli), tests in sorted(self.builds.items())
        ]
        report["excluded_binary_changes"] = sorted(self.changed)
        return report

    def pytest_sessionfinish(self):
        publish_report(self.output, self.report())
