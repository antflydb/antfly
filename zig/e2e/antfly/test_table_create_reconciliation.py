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

"""Pure contracts for fixture table-create admission and uncertain outcomes."""

import copy
import json
from types import SimpleNamespace

import pytest
import requests
import test_backup_restore as backups


def _response(status, body, headers=None):
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    response.headers.update(headers or {})
    response.url = "http://localhost/db/v1/tables/unique"
    response.request = requests.Request("GET", response.url).prepare()
    return response


def _harness(monkeypatch, observations, post_response=None):
    now = [0.0]
    monkeypatch.setattr(backups.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        backups.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay)
    )
    reads, writes = [], []
    pending = iter(observations)

    def get(url, **kwargs):
        reads.append((url, kwargs))
        value = next(pending, _response(404, {}))
        if isinstance(value, Exception):
            raise value
        return value

    def post(url, **kwargs):
        writes.append((url, kwargs))
        return (
            post_response
            if post_response is not None
            else _response(
                409,
                {"error": "outcome unknown"},
                {"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"},
            )
        )

    cluster = SimpleNamespace(
        data_api_urls=["http://localhost/db/v1"],
        assert_processes_alive=lambda: None,
        debug_logs=lambda: "reconciliation diagnostics",
    )
    return cluster, SimpleNamespace(get=get, post=post), reads, writes, now


def _table(schema=None):
    return {
        "name": "unique",
        "description": "owned fixture",
        "shards": {"a": {}, "b": {}, "c": {}},
        "schema": schema,
    }


def _definition(schema=None):
    return {"num_shards": 3, "description": "owned fixture", "schema": schema}


@pytest.mark.parametrize("intermediate", [404, 503, requests.Timeout("lost GET")])
def test_unknown_create_observes_matching_definition_without_post_replay(
    monkeypatch, intermediate
):
    observed = _table(
        {
            "version": 1,
            "storage_mode": "document",
            "enforce_types": False,
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "additionalProperties": True,
                        "x-antfly-dynamic-indexing": {"mode": "infer_types"},
                    }
                }
            },
        }
    )
    cluster, session, reads, writes, _ = _harness(
        monkeypatch,
        [
            _response(404, {}),
            intermediate
            if isinstance(intermediate, Exception)
            else _response(intermediate, {}),
            _response(200, observed),
        ],
    )
    assert (
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition()
        )
        == observed
    )
    assert len(writes) == 1
    assert len(reads) == 3
    assert reads[-1][1]["timeout"] < writes[0][1]["timeout"]


@pytest.mark.parametrize("mismatch", [None, "storage", "policy", "epoch", "uri"])
def test_unknown_lake_create_checks_storage_and_new_source_identity(
    monkeypatch, tmp_path, mismatch
):
    from copy import deepcopy

    import test_cdc as cdc

    requested = cdc._writable_iceberg_table(tmp_path / "warehouse")
    observed = {
        "name": "unique",
        "storage": {"engine": "object", "dense_embeddings": "primary_lsm"},
        "schema": deepcopy(requested["schema"]),
        "indexes": {},
    }
    source = observed["schema"]["base_source"]
    source["row_identity_version"] = 2
    if mismatch == "storage":
        observed["storage"]["engine"] = "local"
    elif mismatch == "policy":
        observed["storage"]["primary_key_policy_id"] = {"id": "a" * 32}
    elif mismatch == "epoch":
        source["row_identity_version"] = 1
    elif mismatch == "uri":
        source["uri"] += "-other"
    cluster, session, _, writes, _ = _harness(
        monkeypatch, [_response(404, {}), _response(200, observed)]
    )
    if mismatch is None:
        assert (
            backups._create_cluster_table_when_admitted(
                cluster, session, "unique", requested
            )
            == observed
        )
    else:
        with pytest.raises(AssertionError, match="observed table (storage|schema)"):
            backups._create_cluster_table_when_admitted(
                cluster, session, "unique", requested
            )
    assert len(writes) == 1
    assert "row_identity_version" not in requested["schema"]["base_source"]


def test_unknown_create_matches_typed_schema_defaults_and_generated_values(monkeypatch):
    schema = {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {"n": {"type": "integer"}},
                    "additionalProperties": False,
                }
            }
        },
        "column_defaults": [
            {
                "column": "n",
                "expression": {
                    "op": "literal",
                    "type": "integer",
                    "value": "9007199254740993",
                },
            }
        ],
    }
    actual = {
        **copy.deepcopy(schema),
        "version": 1,
        "enforce_types": True,
        "checks": [],
        "ttl": None,
    }
    cluster, session, _, writes, _ = _harness(
        monkeypatch, [_response(404, {}), _response(200, _table(actual))]
    )
    backups._create_cluster_table_when_admitted(
        cluster, session, "unique", _definition(schema)
    )
    assert len(writes) == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("name", "other"),
        ("description", "other"),
        ("shards", {"one": {}}),
        ("schema", {"storage_mode": "relational"}),
        (
            "schema",
            {
                "column_defaults": [
                    {"column": "n", "expression": {"op": "literal", "value": 5}}
                ]
            },
        ),
        ("schema", {"foreign_keys": [{"name": "unexpected"}]}),
    ],
)
def test_unknown_create_rejects_semantic_mismatch(monkeypatch, field, value):
    observed = {**_table(), field: value}
    cluster, session, _, writes, _ = _harness(
        monkeypatch, [_response(404, {}), _response(200, observed)]
    )
    with pytest.raises(AssertionError, match="mismatch.*") as error:
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition()
        )
    assert "reconciliation diagnostics" in str(error.value)
    assert "last_observation_status=200" in str(error.value)
    assert len(writes) == 1


def test_preexisting_matching_table_is_not_accepted(monkeypatch):
    cluster, session, _, writes, _ = _harness(monkeypatch, [_response(200, _table())])
    with pytest.raises(AssertionError, match="already exists before create"):
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition()
        )
    assert writes == []


def test_unknown_create_observation_uses_original_deadline(monkeypatch):
    cluster, session, reads, writes, now = _harness(monkeypatch, [_response(404, {})])
    with pytest.raises(AssertionError, match="observation deadline exceeded") as error:
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition(), timeout_s=0.25
        )
    assert len(writes) == 1
    assert now[0] == pytest.approx(0.25)
    assert [r[1]["timeout"] for r in reads] == pytest.approx([0.25, 0.25, 0.15, 0.05])
    assert "last_status=409" in str(error.value)


def test_contradictory_unknown_non_admission_is_not_observed_or_replayed(monkeypatch):
    cluster, session, reads, writes, _ = _harness(
        monkeypatch,
        [_response(404, {})],
        _response(
            503,
            {"code": "metadata_leader_unavailable", "retryable": True},
            {
                "X-Antfly-Raft-Mutation-Outcome": "unknown-v1",
                "X-Antfly-Metadata-Mutation-Not-Admitted": "true",
            },
        ),
    )
    with pytest.raises(AssertionError):
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition()
        )
    assert len(writes) == len(reads) == 1


def test_unknown_create_unmodeled_options_fail_closed(monkeypatch):
    cluster, session, _, writes, _ = _harness(
        monkeypatch, [_response(404, {}), _response(200, _table())]
    )
    with pytest.raises(AssertionError, match="unsupported definition fields"):
        backups._create_cluster_table_when_admitted(
            cluster,
            session,
            "unique",
            {**_definition(), "unsupported_option": "unknown"},
        )
    assert len(writes) == 1


@pytest.mark.parametrize(
    "status", ["committed_visibility_pending", "committed_repair_required"]
)
def test_committed_indexed_create_observes_table_id_once(monkeypatch, status):
    table = dict(_table(), table_id="47")
    cluster, session, reads, writes, _ = _harness(
        monkeypatch,
        [_response(404, {}), _response(503, {}), _response(200, table)],
        _response(202, {"status": status}),
    )
    cluster.table_ids = {}
    definition = dict(_definition(), indexes={"counts": {"type": "algebraic"}})
    assert (
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", definition
        )
        == table
    )
    assert cluster.table_ids == {"unique": 47}
    assert len(writes) == 1
    assert len(reads) == 3
    assert reads[-1][1]["timeout"] < writes[0][1]["timeout"]


@pytest.mark.parametrize(
    "fields,failure",
    [
        ({"table_id": "47", "statement_ready": True}, None),
        ({"table_id": "48", "statement_ready": True}, "changed identity"),
        ({"table_id": "47"}, "lost its statement readiness marker"),
    ],
)
@pytest.mark.parametrize("status", [201, 202, 409])
def test_cluster_create_waits_for_the_pending_table(
    monkeypatch, status, fields, failure
):
    pending = dict(_table(), table_id="47", statement_ready=False)
    last = {**_table(), **fields}
    observations = [_response(404, {})]
    receipt = None  # The harness defaults to an ambiguous 409.
    if status == 201:
        receipt = _response(201, pending)
    else:
        observations.append(_response(200, pending))
        if status == 202:
            receipt = _response(202, {"status": "committed_visibility_pending"})
    observations.extend(
        [_response(503, {}), _response(200, pending), _response(200, last)]
    )
    cluster, session, reads, writes, _ = _harness(monkeypatch, observations, receipt)
    cluster.table_ids = {}

    def create():
        return backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition()
        )

    if failure:
        with pytest.raises(AssertionError, match=failure):
            create()
        assert not cluster.table_ids
    else:
        assert create() == last
        assert cluster.table_ids == {"unique": 47}
    assert len(writes) == 1 and len(reads) == len(observations)


def test_cluster_create_can_inspect_the_pending_table(monkeypatch):
    pending = dict(_table(), table_id="47", statement_ready=False)
    cluster, session, reads, writes, _ = _harness(
        monkeypatch, [_response(404, {})], _response(201, pending)
    )
    assert (
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition(), allow_pending_statement=True
        )
        == pending
    )
    assert len(writes) == len(reads) == 1


def test_unrecognized_accepted_create_cannot_replay(monkeypatch):
    cluster, session, reads, writes, _ = _harness(
        monkeypatch, [_response(404, {})], _response(202, {"status": "pending"})
    )
    with pytest.raises(AssertionError, match="unexpected table create outcome"):
        backups._create_cluster_table_when_admitted(
            cluster, session, "unique", _definition()
        )
    assert len(writes) == len(reads) == 1


@pytest.mark.parametrize(
    "actual,catalog",
    [
        ("archive", "archive"),
        ("archive", "other"),
        ("other", "archive"),
        (None, "archive"),
    ],
)
def test_unknown_create_requires_requested_tablespace(monkeypatch, actual, catalog):
    observed = {**_table(), "table_id": "47", "tablespace_name": actual}
    cluster, session, _, writes, _ = _harness(
        monkeypatch, [_response(404, {}), _response(200, observed)]
    )
    cluster.metadata_admin_urls = ["http://localhost"]
    post_create = session.post
    snapshots = []

    def post(url, **kwargs):
        if url != "http://localhost/internal/v1/system-catalog":
            return post_create(url, **kwargs)
        snapshots.append(kwargs["json"])
        return _response(
            200,
            {
                "resources": [
                    dict(kind="table", id="47", name="unique", tablespace_id="3"),
                    dict(kind="tablespace", id="3", name=catalog),
                ]
            },
        )

    session.post = post

    def create():
        return backups._create_cluster_table_when_admitted(
            cluster, session, "unique", {**_definition(), "tablespace_name": "archive"}
        )

    if actual == catalog == "archive":
        assert create() == observed
    else:
        with pytest.raises(AssertionError, match="placement mismatch"):
            create()
    assert len(writes) == 1
    assert snapshots == ([{"snapshot": {}}] if actual == "archive" else [])


@pytest.mark.parametrize(
    "fault", [None, "extra", "default", "missing", "role", "name", "degree"]
)
@pytest.mark.parametrize("committed", [True, False])
def test_indexed_create_reconciles_exact_config_once(monkeypatch, committed, fault):
    profile = dict(
        type="embeddings",
        external=True,
        dimension=8,
        algorithm="leann",
        leann=dict(max_degree=16),
    )
    definition = {**_definition(), "indexes": {"profiles": profile}}
    indexes = {
        "full_text_index_v0": dict(name="full_text_index_v0", type="full_text"),
        "profiles": dict(profile, name="profiles"),
    }
    if fault == "extra":
        indexes["extra"] = dict(type="full_text")
    elif fault == "default":
        indexes["full_text_index_v0"]["field"] = "other"
    elif fault == "missing":
        del indexes["profiles"]
    elif fault == "name":
        indexes["profiles"]["name"] = "other"
    elif fault == "role":
        indexes["profiles"]["external"] = 1
    elif fault == "degree":
        indexes["profiles"]["leann"] = dict(max_degree=32)
    observed = {**_table(), "indexes": indexes}
    receipt = (
        _response(
            202,
            {"status": "committed_repair_required"},
            {"X-Antfly-Raft-Mutation-Outcome": "committed-repair-required-v1"},
        )
        if committed
        else None
    )
    cluster, session, _, writes, _ = _harness(
        monkeypatch,
        [_response(404, {}), _response(200, observed)],
        post_response=receipt,
    )

    def create():
        return backups._create_cluster_table_when_admitted(
            cluster, session, "unique", definition
        )

    if fault:
        with pytest.raises(AssertionError, match="mismatch"):
            create()
    else:
        assert create() == observed
    assert len(writes) == 1


@pytest.mark.parametrize(
    "version,bucket", [(2, "hour"), (1, "hour"), (2, "day"), (True, "hour")]
)
def test_create_matches_only_the_derived_aggregate_recipe(monkeypatch, version, bucket):
    recipe = {"name": "h", "op": "count", "time": "at", "bucket": "hour"}
    expected = {"type": "algebraic", "derive_from_schema": True, "aggregates": [recipe]}
    observed = {
        **_table(),
        "indexes": {
            "counts": {
                "type": "algebraic",
                "name": "counts",
                "version": version,
                "aggregates": [{**recipe, "bucket": bucket}],
            }
        },
    }
    cluster, session, _, writes, _ = _harness(
        monkeypatch, [_response(404, {}), _response(200, observed)]
    )
    definition = {**_definition(), "indexes": {"counts": expected}}
    if version == 2 and bucket == "hour":
        assert (
            backups._create_cluster_table_when_admitted(
                cluster, session, "unique", definition
            )
            == observed
        )
    else:
        with pytest.raises(AssertionError, match="observed table indexes mismatch"):
            backups._create_cluster_table_when_admitted(
                cluster, session, "unique", definition
            )
    assert len(writes) == 1
    assert expected["derive_from_schema"] is True and "version" not in expected
