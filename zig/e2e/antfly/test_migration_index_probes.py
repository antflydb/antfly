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

"""Offline assertions for the migration fixtures' serving endpoints."""

import hashlib
import json
from types import SimpleNamespace

import pytest

import encryption_qualification as migration


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize("fault", [None, "missing", "duplicate", "stale", "wrong"])
def test_migration_index_probes_check_the_served_cut(monkeypatch, mode, fault):
    # No database is needed to check how a serving endpoint's exact lookup
    # is interpreted. A stale hit must not count as a successful rejoin.
    values = {"current": "a", "missed": "b"}
    requests = []
    relational = mode == "relational"
    monkeypatch.setattr(migration, "wait_until", lambda check, **_: check())

    def post(url, **options):
        payload = options["json"]
        assert 0 < options["timeout"] <= 5
        assert payload["limit"] == 2
        if relational:
            assert url == "receiver/table/rows/query"
            assert payload["index"] == "by_body" and payload["schema_version"] == 0
            assert payload["lower"] == payload["upper"]
            (body,) = payload["lower"]["values"]
        else:
            assert url == "receiver/table/query"
            assert payload["full_text_index"] == migration.VOTER_TEXT_INDEX
            body = payload["full_text_search"]["match"]["text"]
        requests.append(body)
        found = [values[body]] if body in values else []
        if body == "missed" and fault == "missing":
            found = []
        if body == "current" and fault == "duplicate":
            found *= 2
        if body == "old" and fault == "stale":
            found = ["a"]
        response = SimpleNamespace(status_code=200, raise_for_status=lambda: None)
        if relational:
            value = "wrong" if fault == "wrong" else body
            response.text = "\n".join(
                json.dumps({"_id": key, "row": {"body": value}}) for key in found
            )
        else:
            response.json = lambda: {
                "responses": [
                    {
                        "resolved_indexes": []
                        if fault == "wrong" and body == "old"
                        else [migration.VOTER_TEXT_INDEX],
                        "hits": {"hits": [{"_id": key} for key in found]},
                    }
                ]
            }
        return response

    def check():
        return migration.assert_index_rows(
            post,
            "receiver/table",
            {key: {"body": body} for body, key in values.items()},
            schema_version=0 if relational else None,
            text_index=migration.VOTER_TEXT_INDEX,
            absent=("old",),
        )

    if fault:
        with pytest.raises(AssertionError, match="matched"):
            check()
    else:
        assert check() == ["a", "b"]
        assert requests == ["current", "missed", "old"]


def test_migration_index_probes_share_one_deadline(monkeypatch):
    requested = []

    def remaining(deadline):
        assert deadline == 1234
        if len(requested) == 2:
            raise TimeoutError("late index result")
        return 2 - len(requested)

    def post(url, **options):
        assert url == "receiver/table/rows/query"
        (body,) = options["json"]["lower"]["values"]
        requested.append((body, options["timeout"]))
        return SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            text=json.dumps({"_id": body, "row": {"body": body}}),
        )

    monkeypatch.setattr(migration, "remaining_seconds", remaining)
    with pytest.raises(TimeoutError, match="late index result"):
        migration.assert_index_rows(
            post,
            "receiver/table",
            {key: {"body": key} for key in ("first", "second")},
            schema_version=1,
            text_index=None,
            deadline=1234,
        )
    assert requested == [("first", 2), ("second", 1)]


@pytest.mark.parametrize("fault", [None, "missing", "stale", "unresolved", "redirect"])
def test_incoming_document_index_requires_all_local_groups(monkeypatch, fault):
    import voter_qualification as voter

    endpoint = "http://incoming/db/v1"
    snapshot = {
        "tables": [{"table_id": 42, "name": "physical:reports"}],
        "ranges": [
            dict(table_id=42, group_id=group, start_key=start, end_key=end)
            for group, start, end in ((1, "", "4"), (2, "4", "c"), (3, "c", None))
        ],
    }
    rows = {key: {"body": "current" + key} for key in "08z"}
    calls = []
    monkeypatch.setattr(migration, "wait_until", lambda check, **_: check())
    monkeypatch.setattr(
        voter.backup, "internal_service_headers", lambda: {"service": "local"}
    )

    def post(url, **options):
        body = options["json"]["full_text_search"]["match"]["text"]
        found = [key for key, row in rows.items() if body == row["body"]]
        indexes = [migration.VOTER_TEXT_INDEX]
        if url != endpoint + "/tables/reports/query":
            assert options["allow_redirects"] is False
            assert options["headers"]["service"] == "local"
            assert options["headers"]["X-Antfly-Resolved-Indexes"] == "1"
            group = int(url.split("/groups/")[1].split("/")[0])
            assert (
                url
                == f"http://incoming/internal/v1/groups/{group}/tables/physical%3Areports/query"
            )
            calls.append((group, body))
            if group == 2:
                if fault == "redirect":
                    return SimpleNamespace(status_code=307)
                if fault == "missing":
                    found = []
                if body == "retired":
                    if fault == "stale":
                        found = ["8"]
                    if fault == "unresolved":
                        indexes = []
        page = {
            "resolved_indexes": indexes,
            "hits": {"hits": [{"_id": key} for key in found]},
        }
        return SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"responses": [page]},
        )

    def probe():
        return voter._probe_voter_indexes(
            SimpleNamespace(post=post),
            endpoint,
            snapshot,
            (42, {1, 2, 3}),
            "reports",
            rows,
            schema_version=None,
            absent=("retired",),
        )

    if fault:
        with pytest.raises(
            AssertionError, match="redirected" if fault == "redirect" else "matched"
        ):
            probe()
    else:
        assert probe() == (sorted(rows), 3)
        assert calls == [
            (group, term)
            for group, key in enumerate("08z", 1)
            for term in ("current" + key, "retired")
        ]


def test_relational_index_receipt_does_not_claim_voter_local_reads(monkeypatch):
    import voter_qualification as voter

    def probe(post, url, rows, **options):
        assert url == "incoming/db/v1/tables/reports"
        assert options["schema_version"] == 0 and options["absent"] == ("old",)
        return sorted(rows)

    monkeypatch.setattr(voter, "assert_index_rows", probe)
    assert voter._probe_voter_indexes(
        SimpleNamespace(post=None),
        "incoming/db/v1",
        None,
        (42, {1, 2, 3}),
        "reports",
        {"a": {"body": "current"}},
        schema_version=0,
        absent=("old",),
    ) == (["a"], 0)


@pytest.mark.parametrize("mode", migration.MODES)
@pytest.mark.parametrize(
    "fault", [None, "unchanged", "lost_replay", "duplicate_retry", "stale_index"]
)
def test_standby_rewrite_requires_replay_and_cold_index_removal(
    monkeypatch, mode, fault
):
    import standby_migration as seed
    import standby_qualification as standby

    workload = migration.Workload(mode)
    evidence = migration.Evidence("hot_standby", mode)
    name = "by_body" if mode == "relational" else seed.RECOVERY_INDEX
    evidence.record("indexes", index_name=name, rows=3)
    key = sorted(workload.rows)[1]
    old = workload.rows[key]["body"]
    records = {k: (v, "1") for k, v in workload.rows.items()}
    receipt = dict(status="committed", inserted=2, deleted=0, transformed=0)
    response = SimpleNamespace(status_code=201, json=lambda: receipt)
    stages = []

    def recover(backend, patch, identity, batch, later, expected):
        writes = batch["inserts"]
        assert set(writes) == {key, later}
        assert writes[later] == expected and writes[key]["body"] != old
        records[key] = writes[key], "1" if fault == "unchanged" else "2"
        records[later] = expected, "2"
        return 5, records[later], response

    def replicated(cluster, table, row):
        if fault == "lost_replay" and row == key:
            return workload.rows[key]
        return records[row][0]

    def retry(batch, **options):
        assert options["key"] == "standby-recovery"
        assert batch["inserts"][key] == records[key][0]
        if fault == "duplicate_retry" and stages == ["promotion", "restart"]:
            records[key] = records[key][0], "3"
        return response

    def admin(path):
        if path == "/fence/current":
            return {
                "receipt": dict(
                    required_lsn=5, observed_lsn=5, new_timeline_id=2, new_epoch=2
                )
            }
        assert path == "/primary/status"
        return {"snapshot": {"current_lsn": 6}}

    backend = SimpleNamespace(
        owner=SimpleNamespace(
            primary=SimpleNamespace(node_id="primary-a"),
            standby=SimpleNamespace(
                url="standby",
                admin_get=admin,
                _check=lambda _: {"schema": {"version": 0}},
            ),
        ),
        lookup=lambda k, **_: records[k],
        batch=retry,
        restart=lambda: stages.append("promotion"),
    )
    monkeypatch.setattr(standby.replication, "_recover_pending_standby_batch", recover)
    monkeypatch.setattr(standby.ha, "_wait_for_standby_lookup", replicated)
    monkeypatch.setattr(standby.ha, "_primary_lsn", lambda cluster: 5)
    monkeypatch.setattr(
        standby.replication,
        "_restart_promoted_receipt",
        lambda *a, **kw: stages.append("restart"),
    )
    monkeypatch.setattr(migration, "wait_until", lambda check, **_: check())

    def post(url, **options):
        assert stages == ["promotion", "restart"]
        if url.endswith("/rows/mutate"):
            return SimpleNamespace(
                status_code=503, json=lambda: {"code": "ha_mutation_not_replicated"}
            )
        query = options["json"]
        body = (
            query["lower"]["values"][0]
            if mode == "relational"
            else query["full_text_search"]["match"]["text"]
        )
        found = [k for k, (row, _) in records.items() if row["body"] == body]
        if body == old:
            stages.append("retired")
            if fault == "stale_index":
                found = [key]
        result = SimpleNamespace(status_code=200, raise_for_status=lambda: None)
        if mode == "relational":
            result.text = "\n".join(
                json.dumps({"_id": k, "row": {"body": body}}) for k in found
            )
        else:
            page = {
                "resolved_indexes": [name],
                "hits": {"hits": [{"_id": k} for k in found]},
            }
            result.json = lambda: {"responses": [page]}
        return result

    monkeypatch.setattr(
        seed,
        "requests",
        SimpleNamespace(
            post=post, get=lambda *a, **kw: SimpleNamespace(status_code=404)
        ),
    )

    def run():
        updated, decision = standby._replay(backend, workload, monkeypatch, evidence)
        standby._promote(backend, updated, decision, None, monkeypatch, evidence)

    if fault:
        with pytest.raises(AssertionError):
            run()
        assert "restart" not in evidence.observations
    else:
        run()
        assert evidence.observations["replay"]["rewritten_rows"] == 1
        assert evidence.observations["acknowledgement"]["inserted"] == 2
        assert evidence.observations["restart"] == dict(
            durable_lsn=6,
            rows=4,
            indexed_rows=4,
            index_name=name,
            retired_body_absent=True,
        )
        assert stages == ["promotion", "restart", "retired"]


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "early_clear",
        "stale",
        "other_store",
        "missing_seed",
        "stale_key",
        "lost_ref",
    ],
)
def test_standby_retirement_tracks_the_replayed_primary_and_seed_copies(
    tmp_path, monkeypatch, fault
):
    import standby_qualification as standby
    from recovery.evidence import key_reference_index

    store = tmp_path / "primary"
    store.mkdir()
    envelope = store / "directory.key"
    envelope.write_bytes(b"working")
    key = standby._LIVE_PRIMARY
    original = dict(
        store_id="same-primary",
        sha256=standby.file_sha256(envelope).hex(),
        wrapping_key_id=key,
    )
    receipts = []

    def audit(command, **options):
        assert command[command.index("--retiring-key") + 1] == key
        assert command.count("--directory-envelope-root") == len(roots)
        assert ("--keyring-profiles" in command) is not blocked
        dependency = blocked and fault != "early_clear"
        rows = []
        for name, refs in expected.items():
            for ref in sorted(refs):
                if fault == "missing_seed" and ref == "activated":
                    continue
                stale = not blocked and fault == "stale_key" and ref == "wal"
                wrapping = key if stale else name
                rows.append(
                    dict(
                        ref=ref,
                        format="directory_key" if ref == "primary" else "control",
                        object_id="replacement"
                        if not blocked and fault == "other_store"
                        else original["store_id"],
                        expected_sha256=standby.file_sha256(envelope).hex(),
                        wrapping_key_id=wrapping,
                        key_dependency=dict(key_reference=wrapping),
                        status="requires_key" if dependency else "verified_other_key",
                    )
                )
        return SimpleNamespace(
            returncode=int(dependency),
            stdout=json.dumps(
                dict(
                    status="retirement_dependency" if dependency else "verified_clear",
                    copies=rows,
                )
            ),
        )

    def replay(scripts, manifest, stores, report, target, **options):
        assert target == key and options["blocked"] is blocked
        assert options["envelope_pin"] == pin
        assert options["retained_roots"] == retained_roots
        assert stores == roots
        receipts.append(report["status"])
        resources = [
            dict(
                resource=dict(ref=item["ref"]),
                components=[
                    dict(key_reference=item["wrapping_key_id"], key_version=None)
                ],
            )
            for item in report["copies"]
            if not (fault == "lost_ref" and item["ref"] == "retained")
        ]
        scopes = [dict(id="directories", resources=resources)]
        return dict(scopes=scopes, key_index=key_reference_index(scopes))

    monkeypatch.setattr(standby, "subprocess", SimpleNamespace(run=audit))
    monkeypatch.setattr(standby, "qualify_directory_inventory", replay)
    for blocked in (True, False):
        roots = [store]
        retained_roots = None
        expected = {key: {"primary", "wal", "policy"}}
        if not blocked:
            activation = tmp_path / "standby"
            roots.append(
                activation
                / "live-generations/gen1/metadata/local-state/metadata-apply-store"
            )
            retained_roots = standby.standby_seed_roots(
                tmp_path / "archive", roots[1], "gen1"
            )
            assert retained_roots == {
                str(tmp_path / "archive"): dict(
                    kind="capture", refs=["standby/gen1/metadata"]
                ),
                str(activation): dict(
                    kind="activation", refs=["standby-activation/1/gen1/metadata"]
                ),
            }
            if fault != "stale":
                envelope.write_bytes(b"successor")
            expected = {
                "metadata": {"activated", "retained"},
                "metadata-primary": {"primary", "wal", "policy"},
                "metadata-standby": {"standby"},
            }

        pin = ("register", "b" * 64)

        def check():
            return standby._audit_live_key(
                "binary",
                roots,
                "ring",
                "manifest",
                original,
                expected,
                envelope_pin=pin,
                profiles=None if blocked else "profiles",
                retained_roots=retained_roots,
            )

        if fault == "early_clear" or (fault and not blocked):
            with pytest.raises(AssertionError):
                check()
            return
        assert check() == (
            sum(map(len, expected.values())),
            "retirement_dependency" if blocked else "verified_clear",
        )
    assert receipts == ["retirement_dependency", "verified_clear"]


@pytest.mark.parametrize("changed", ["input", "receipt", None])
def test_standby_audit_freezes_the_independent_register(tmp_path, monkeypatch, changed):
    import retained_root

    root = tmp_path / "metadata"
    root.mkdir()
    key = root / "directory.key"
    key.write_bytes(b"stopped primary")
    register, digest = retained_root.standby_metadata_register(tmp_path, [root])
    inventory = tmp_path / "inventory.json"
    inventory.write_text("{}")
    checked = []

    def replay(scripts, base, scope, report, *, blocked):
        assert blocked
        copied = base / scope["replica_envelopes"]
        assert copied != register and copied.read_bytes() == register.read_bytes()
        assert scope["replica_envelopes_sha256"] == digest
        assert json.loads(copied.read_bytes())["envelopes"] == {
            str(key): dict(
                owner="antfly/standalone/metadata/v1",
                use="retained",
                sha256=hashlib.sha256(key.read_bytes()).hexdigest(),
            )
        }
        checked.append(True)
        return {
            "scopes": [
                {
                    "replica_envelopes_sha256": "a" * 64
                    if changed == "receipt"
                    else digest
                }
            ]
        }

    monkeypatch.setattr(retained_root, "_replay_inventory_plan", replay)
    if changed == "input":
        register.write_bytes(b"{}")

    def run():
        return retained_root.qualify_directory_inventory(
            tmp_path,
            inventory,
            [root],
            {},
            "primary",
            blocked=True,
            envelope_pin=(register, digest),
        )

    if changed:
        with pytest.raises(AssertionError):
            run()
    else:
        assert run()["scopes"][0]["replica_envelopes_sha256"] == digest
    assert checked == ([] if changed == "input" else [True])
