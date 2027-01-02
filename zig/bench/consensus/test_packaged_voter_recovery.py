# SPDX-License-Identifier: Apache-2.0
"""Regression checks for encrypted split qualification."""

import base64
import json
from pathlib import Path
import subprocess
import sys

import pytest

import packaged_voter_recovery as runner
from hosted_catalog_recovery import require_encrypted_contents, sealed_segment


@pytest.mark.parametrize("encoded", (True, False))
def test_marker_crosses_scan_boundary(tmp_path, encoded):
    label = "sensitive-split-marker"
    token = label.encode()
    if encoded:
        token = base64.b64encode(token)
    file = tmp_path / "index.seg"
    file.write_bytes(bytes((1 << 20) - 3) + token)
    with pytest.raises(AssertionError, match="index.seg"):
        require_encrypted_contents([tmp_path], label)
    file.write_bytes(bytes(1 << 20) + b"AFSR\x01" + bytes(79))
    require_encrypted_contents([tmp_path], label)
    assert sealed_segment(file)
    file.write_bytes(bytes(79))
    assert not sealed_segment(file)


@pytest.mark.parametrize("fault", ["socket", "kill", "wait"])
def test_failed_close_reaps_other_voters_and_preserves_retry(tmp_path, fault):
    from unittest.mock import Mock

    from hosted_agent_recovery import MetadataCluster

    cluster = MetadataCluster("antfly", tmp_path, voters=6)
    sockets = cluster.sockets = [Mock(), Mock()]
    voters = {node: Mock() for node in range(1, 7)}
    cluster.processes.update(voters)
    if fault == "socket":
        sockets[0].close.side_effect = [OSError("close failed"), None]
    elif fault == "kill":
        voters[2].kill.side_effect = [OSError("kill failed"), None]
    else:
        voters[2].wait.side_effect = [subprocess.TimeoutExpired("antfly", 15), 0]

    with pytest.raises(subprocess.TimeoutExpired if fault == "wait" else OSError):
        cluster.close()

    for sock in sockets:
        sock.close.assert_called_once_with()
    for node, proc in voters.items():
        proc.kill.assert_called_once_with()
        if node == 2 and fault == "kill":
            proc.wait.assert_not_called()
        else:
            proc.wait.assert_called_once_with(timeout=15)
    assert cluster.processes == ({} if fault == "socket" else {2: voters[2]})
    cluster.close()
    assert not cluster.processes
    for node, proc in voters.items():
        assert proc.kill.call_count == 1 + (node == 2 and fault != "socket")
        assert proc.wait.call_count == 1 + (node == 2 and fault == "wait")


def test_package_change_stops_before_next_scenario(tmp_path, monkeypatch, capsys):
    binary = tmp_path / "antfly"
    binary.write_bytes(b"fixture")
    modes = []

    def swap(package, mode, scenario):
        modes.append(mode)
        package.write_bytes(b"changed")

    monkeypatch.setattr(runner, "exercise", swap)
    monkeypatch.setattr(
        sys, "argv", ["runner", str(binary), "--binary-sha256", runner.digest(binary)]
    )
    with pytest.raises(RuntimeError, match="package changed"):
        runner.main()
    assert modes == ["document"]
    assert not capsys.readouterr().out


def test_failed_drill_cleans_up_private_keys(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", "unrelated")
    keys = []

    def fail(command, *, env, check, stdout):
        assert check and "-E" in command and "--relational-replacement" in command
        assert "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD" not in env
        keys.extend(
            Path(v)
            for k, v in env.items()
            if k.endswith("_KEYRING") and k.startswith("ANTFLY_")
        )
        assert len(keys) == 5
        assert len({json.loads(k.read_text())["keys"][0]["key"] for k in keys}) == 5
        assert all(k.stat().st_mode & 0o077 == 0 for k in keys)
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(runner.subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        runner.exercise(tmp_path / "antfly", "relational", "split")
    assert not keys[0].parent.exists()


def test_split_projection_requires_the_addressed_local_copy(monkeypatch):
    from types import SimpleNamespace

    import hosted_catalog_recovery as hosted

    cluster = SimpleNamespace(credentials={})
    monkeypatch.setattr(hosted, "service_token", lambda creds: "service")
    monkeypatch.setattr(hosted.time, "sleep", lambda seconds: None)
    replies = iter(
        [(404, b""), (200, b'{"label":"old"}'), (200, b'{"label":"new"}'), (403, b"")]
    )

    def read(uri, method, headers):
        assert method == "GET"
        assert (
            uri
            == "http://voter/internal/v1/groups/92/tables/placed/documents/split:095?read_consistency=stale"
        )
        assert headers == {"X-Antfly-Trusted-Principal": "service"}
        return next(replies)

    monkeypatch.setattr(hosted, "json_request", read)
    args = (cluster, "http://voter", 104, 92, "split:095", {"label": "new"})
    hosted.require_split_projection(*args)
    with pytest.raises(AssertionError, match="403"):
        hosted.require_split_projection(*args)


def test_cold_document_probe_only_retries_unavailable_loopback_address(monkeypatch):
    import errno
    from urllib.error import URLError
    import hosted_catalog_recovery as hosted

    errors = iter([errno.EADDRNOTAVAIL, None, errno.EADDRNOTAVAIL, errno.ECONNREFUSED])

    def read(uri, method, timeout):
        assert (
            uri
            == "http://voter/db/v1/tables/placed/documents/first?consistency=read_index"
        )
        assert method == "GET" and 0 < timeout <= 8
        error = next(errors)
        if error:
            raise URLError(OSError(error, "loopback"))
        return 200, b'{"count":4}', {}

    monkeypatch.setattr(hosted, "json_response", read)
    monkeypatch.setattr(hosted.time, "sleep", lambda seconds: None)
    args = ("http://voter", "first", 4, False)
    assert hosted.assert_mixed_document(*args, cold=True) == {"loopback_unavailable": 1}
    with pytest.raises(URLError):
        hosted.assert_mixed_document(*args)
    with pytest.raises(URLError):
        hosted.assert_mixed_document(*args, cold=True)


def test_rewrap_requires_every_pinned_envelope_before_first_change(
    monkeypatch, tmp_path
):
    import hosted_catalog_recovery as hosted

    stores = [(tmp_path / "first", "a", "PRIMARY"), (tmp_path / "second", "b", "DATA")]
    expected = {path: {"sha256": owner} for path, owner, _ in stores}
    observed = dict(expected)
    observed[stores[-1][0]] = {"sha256": "changed"}
    monkeypatch.setattr(hosted, "verify_directories", lambda *args: observed)
    monkeypatch.setattr(
        hosted.subprocess, "run", lambda *a, **kw: pytest.fail("unexpected rewrap")
    )
    with pytest.raises(AssertionError):
        hosted.rewrap_directories("antfly", stores, {}, {}, expected)


@pytest.mark.parametrize("recipient", ["initial", "", None])
def test_rewrap_preflights_all_successors(tmp_path, monkeypatch, recipient):
    import hosted_catalog_recovery as hosted

    stores = [(tmp_path / "first", "a", "PRIMARY"), (tmp_path / "last", "b", "DATA")]
    expected = {path: {"wrapping_key_id": "initial"} for path, _, _ in stores}
    fresh = {role: tmp_path / role for _, _, role in stores}
    fresh["PRIMARY"].write_text(json.dumps({"active": "replacement"}))
    fresh["DATA"].write_text(json.dumps({"active": recipient}))
    monkeypatch.setattr(hosted, "verify_directories", lambda *args: expected)
    monkeypatch.setattr(
        hosted.subprocess, "run", lambda *a, **kw: pytest.fail("unexpected rewrap")
    )
    with pytest.raises(ValueError, match="successor"):
        hosted.rewrap_directories("antfly", stores, {}, fresh, expected)


def test_rotation_covers_standalone_controls_on_live_and_retired_disks(tmp_path):
    from recovery.envelope_rotation import InvalidRotation
    from rotation_evidence import extend_standalone_controls

    keys = []
    for voter in ("live", "retired"):
        for store, owner in (
            ("api-transaction-sessions", "antfly/data-sessions/v1/root"),
            ("data-apply-store", "antfly/data-raft/apply/v1/root/root"),
            ("raft-wal", "antfly/data-raft/wal/v1/root/1"),
            ("group-1/table-db", "table"),
        ):
            home = tmp_path / voter / store
            keys.append(
                dict(
                    format="directory_key",
                    path=str(home / "directory.key"),
                    ref=f"{voter}/{store}",
                    recovery_profile=voter,
                    sha256="a" * 64,
                    owner=owner,
                )
            )
            if owner == "table":
                continue
            (home / "wal").mkdir(parents=True)
            (home / "wal.protection").write_bytes(bytes(64))
            (home / "wal/index").write_bytes(bytes(68))
            (home / "wal/replay.index").write_bytes(bytes(84))
    copies = keys.copy()
    extend_standalone_controls(copies)
    controls = copies[len(keys) :]
    assert len(controls) == 18
    for key in keys:
        rows = [row for row in controls if row["envelope"] == key["path"]]
        if key["owner"] == "table":
            assert not rows
            continue
        assert {row["kind"] for row in rows} == {
            "wal_protection",
            "wal_current",
            "wal_replay",
        }
        for row in rows:
            assert row["recovery_profile"] == key["recovery_profile"]
            assert row["envelope_sha256"] == key["sha256"]
            assert row["ref"].startswith(key["ref"] + "/")

    (tmp_path / "retired/api-transaction-sessions/wal/index").unlink()
    with pytest.raises(InvalidRotation, match="current index"):
        extend_standalone_controls(keys)
    assert len(keys) == 8


def test_rotation_collector_agrees_on_members_and_envelopes():
    from rotation_evidence import bind_collected

    key = dict(
        ref="key",
        format="directory_key",
        path="change_journal/directory.key",
        sha256="a",
        recovery_profile="new",
    )
    control = dict(
        ref="wal",
        format="directory_manifest_artifact",
        path="change_journal/wal/index",
        envelope=key["path"],
        envelope_sha256="a",
        sha256="b",
        recovery_profile="new",
    )
    observed = [
        dict(control, ref="node/wal", recovery_profile="PRIMARY"),
        dict(key, ref="node/key", recovery_profile="PRIMARY"),
    ]
    copies = [key, control]
    bind_collected(copies, observed)
    assert copies == [key, control]
    for invalid in (
        observed[1:],
        [dict(observed[0], envelope_sha256="other"), observed[1]],
    ):
        with pytest.raises(AssertionError):
            bind_collected(copies, invalid)


def test_rotation_pins_successor_package_without_selector(tmp_path, monkeypatch):
    import hashlib

    from recovery.quepaxa_journals import SNAPSHOT_NAME
    from rotation_evidence import bind_collected, pin_active_wal

    root = tmp_path.resolve()
    wal = root / "wal"
    wal.mkdir()
    envelope = wal / "directory.key"
    envelope.write_bytes(b"owner")
    scope = "cd" * 16
    monkeypatch.setenv("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", scope)
    copy = dict(
        path=str(envelope),
        ref="successor",
        owner=f"quepaxa-wal/{'ab' * 32}/7/11/2/105",
        recovery_profile="WAL",
    )
    pin_active_wal(copy)
    assert "quepaxa_generation" not in copy
    # Only the outer header is parsed here. Native replay authenticates it.
    package = b"AFQASNP4" + bytes(16) + (42).to_bytes(8, "big") + bytes([3]) * 57
    (root / SNAPSHOT_NAME).write_bytes(package)
    pin_active_wal(copy)
    pin = copy["quepaxa_generation"]
    assert pin["id"] is None and pin["selector_sha256"] is None
    assert pin["group"] == 11 and pin["transfer_scope"] == scope
    assert pin["snapshot_index"] == 42 and pin["snapshot_hash"] == "03" * 32
    assert copy["quepaxa_package_sha256"] == hashlib.sha256(package).hexdigest()
    with pytest.raises(AssertionError, match="quepaxa_package_sha256"):
        bind_collected([copy], [dict(copy, quepaxa_package_sha256="00" * 32)])


def test_rotation_pins_live_and_retired_voter_wal_controls(tmp_path, monkeypatch):
    from rotation_evidence import audit_rotation

    ring = tmp_path / "ring"
    ring.write_text(json.dumps({"active": "previous"}))
    live = tmp_path / "data-1" / "data-apply-store"
    retired = tmp_path / "data-2" / "api-transaction-sessions"
    for store in (live, retired):
        (store / "wal").mkdir(parents=True)
        (store / "directory.key").write_bytes(store.name.encode())
        (store / "wal.protection").write_bytes(bytes(64))
        (store / "wal/index").write_bytes(bytes(68))
    (retired / "wal/checkpoint.index").write_bytes(bytes(68))

    class InventoryCaptured(Exception):
        pass

    def inspect(command, **_):
        copies = json.loads(command[3].read_bytes())["copies"]
        # A set of members alone would hide repeated WAL receipts, which
        # the retention verifier must reject even if the digests agree.
        assert len({row["ref"] for row in copies}) == len(copies)
        assert len({row["path"] for row in copies}) == len(copies)
        for store in (live, retired):
            key = next(
                row for row in copies if Path(row["path"]) == store / "directory.key"
            )
            controls = [row for row in copies if row.get("envelope") == key["path"]]
            assert {Path(row["path"]) for row in controls} == {
                store / "wal.protection",
                *store.joinpath("wal").iterdir(),
            }
            for row in controls:
                assert row["recovery_profile"] == key["ref"]
                assert row["envelope_sha256"] == key["sha256"]
        raise InventoryCaptured

    monkeypatch.setattr(subprocess, "run", inspect)
    with pytest.raises(InventoryCaptured):
        audit_rotation(
            "antfly",
            tmp_path,
            "cluster",
            1,
            {1: {"DATA": ring}, 2: {"DATA": ring}},
            {1: {"DATA": ring}},
            {1: [(live, "antfly/data-raft/apply/v1/1", "DATA")]},
            [(retired, "antfly/data-sessions/2", ring)],
            {},
            credentials={},
        )


def test_manifest_keeps_the_retained_copy_distinct_from_live_recovery():
    from rotation_evidence import check_directory_manifest

    copies = [
        dict(
            ref="online",
            sha256="a",
            owner="root-a",
            format="directory_key",
            path="live/directory.key",
        ),
        dict(
            ref="offline",
            sha256="b",
            owner="root-b",
            format="directory_key",
            path="retained/directory.key",
        ),
    ]
    voters = [
        dict(
            voter="1",
            stores={"online": dict(store_id="store-a", wrapping_key_id="shared")},
        )
    ]
    resources = [
        dict(
            resource=dict(ref=copy["ref"], format="directory_key"),
            sha256=copy["sha256"],
            directory_use="live_voter" if i == 0 else "retained",
            components=[
                dict(
                    role="directory",
                    envelope=dict(member=copy["owner"]),
                    key_reference="shared",
                    key_version=None,
                    matched_retiring_keys=[],
                )
            ],
        )
        for i, copy in enumerate(copies)
    ]
    proof = dict(voter="1", store_id="store-a")
    resources[0]["voter_recovery"] = proof
    uses = [
        dict(scope_id="data", resource_index=i, component_indices=[0]) for i in range(2)
    ]
    manifest = dict(
        version=1,
        scopes=[dict(id="data", audit="retained-backup-keys", resources=resources)],
        key_index=[dict(key_reference="shared", key_version=None, resources=uses)],
    )

    def check():
        check_directory_manifest(manifest, copies, voters, {"offline": "shared"}, set())

    check()
    resources[1]["voter_recovery"] = proof
    with pytest.raises(AssertionError):
        check()
    del resources[1]["voter_recovery"]
    copies.append(
        dict(
            ref="control",
            sha256="c",
            owner="root-b",
            format="directory_manifest_artifact",
            envelope="retained/directory.key",
            envelope_sha256="b",
        )
    )
    resources.append(
        dict(
            resource=dict(ref="control", format="directory_manifest_artifact"),
            sha256="c",
            components=resources[1]["components"],
        )
    )
    uses.append(dict(scope_id="data", resource_index=2, component_indices=[0]))
    check()
    resources[2]["voter_recovery"] = proof
    with pytest.raises(AssertionError):
        check()
    del resources[2]["voter_recovery"]
    for role, name in (
        ("graph_forward", "links"),
        ("graph_reverse", "links"),
        ("change_journal", "change_journal"),
    ):
        copies[2].update(lsm_scope=role, index_name=name)
        with pytest.raises(AssertionError):
            check()
        resources[2]["components"] = [
            dict(resources[1]["components"][0], role=role, member=name)
        ]
        check()
        resources[2]["components"][0]["member"] = "other"
        with pytest.raises(AssertionError):
            check()
        resources[2]["components"][0]["member"] = name
    uses.pop()
    with pytest.raises(AssertionError):
        check()


def test_summary_requires_stable_live_voters_and_rewrapped_histories():
    from copy import deepcopy

    live = dict(
        resource=dict(ref="current"),
        directory_use="live_voter",
        sha256="live",
        components=[
            dict(
                role="directory",
                envelope=dict(member="root"),
                key_reference="current",
                matched_retiring_keys=[],
            )
        ],
        voter_recovery=dict(cluster="one", rollout="split", voter="3", store_id="root"),
    )
    retained = dict(
        resource=dict(ref="journal"),
        directory_use="retained",
        sha256="previous",
        components=[
            dict(
                role="directory",
                envelope=dict(member="quepaxa-history-archive/fixture"),
                key_reference="old",
                matched_retiring_keys=["old"],
            )
        ],
    )
    before = dict(scopes=[dict(resources=[live, retained])])
    after = deepcopy(before)
    journal, voter = after["scopes"][0]["resources"] = list(
        reversed(after["scopes"][0]["resources"])
    )
    journal["sha256"] = "rewrapped"
    journal["components"][0].update(key_reference="new", matched_retiring_keys=[])
    assert runner.rotation_summary(before, after) == dict(
        voters=1,
        live_directories=1,
        retained_directories=1,
        sealed_journals=1,
        dependencies_before=1,
        dependencies_after=0,
    )
    for role in ("primary", "frozen", "payload", "witness"):
        component = dict(role=role, key_reference="transfer", matched_retiring_keys=[])
        retained["components"].append(component)
        journal["components"].append(deepcopy(component))
    assert runner.rotation_summary(before, after)["sealed_journals"] == 1
    missing = journal["components"].pop()
    with pytest.raises(ValueError, match="unresolved history transfer"):
        runner.rotation_summary(before, after)
    journal["components"].append(missing)
    with pytest.raises(ValueError, match="retirement mismatch"):
        runner.rotation_summary(before, before)
    journal["sha256"] = "previous"
    with pytest.raises(ValueError, match="not rewrapped"):
        runner.rotation_summary(before, after)
    journal["sha256"] = "rewrapped"
    for changes in (
        {},
        {"store_id": "second", "cluster": "two"},
        {"store_id": "second", "rollout": "other"},
    ):
        extra = deepcopy(live)
        extra["resource"]["ref"] = "second"
        extra["voter_recovery"].update(changes)
        for manifest in (before, after):
            manifest["scopes"][0]["resources"].append(deepcopy(extra))
        with pytest.raises(ValueError, match="mixed rotation or repeated live store"):
            runner.rotation_summary(before, after)
        for manifest in (before, after):
            manifest["scopes"][0]["resources"].pop()
    # The successor's base and its independent WAL controls must both
    # survive rotation. A control cannot substitute a nested transfer key.
    for row in (live, voter):
        row["components"][0]["envelope"]["member"] = "quepaxa-wal/fixture"
        row["components"].extend(deepcopy(journal["components"][1:]))
    control = dict(
        resource=dict(
            ref="current/wal.protection", format="directory_manifest_artifact"
        ),
        components=[deepcopy(live["components"][0])],
        sha256="control",
    )
    for manifest in (before, after):
        manifest["scopes"][0]["resources"].append(deepcopy(control))
    assert runner.rotation_summary(before, after)["live_artifacts_after"] == 1
    after["scopes"][0]["resources"][-1]["components"][0]["key_reference"] = "transfer"
    with pytest.raises(ValueError, match="rotation artifact differs"):
        runner.rotation_summary(before, after)
    for manifest in (before, after):
        manifest["scopes"][0]["resources"].pop()
    missing = voter["components"].pop()
    with pytest.raises(ValueError, match="voter snapshot"):
        runner.rotation_summary(before, after)
    voter["components"].append(missing)
    voter["voter_recovery"]["store_id"] = "substituted"
    with pytest.raises(ValueError, match="live store changed"):
        runner.rotation_summary(before, after)
    after["scopes"][0]["resources"].pop()
    with pytest.raises(ValueError, match="inventory changed"):
        runner.rotation_summary(before, after)


@pytest.mark.parametrize("suffix", ["", "/change_journal"])
def test_voter_rejects_primary_only_table_receipt(tmp_path, monkeypatch, suffix):
    import hosted_catalog_recovery as hosted

    path = tmp_path / f"group-91/table-db{suffix}"
    receipt = dict(
        format="directory_key", index_format="primary", required_wal_cipher="aes256-gcm"
    )
    result = subprocess.CompletedProcess([], 0, stdout=json.dumps(receipt))
    monkeypatch.setattr(hosted.subprocess, "run", lambda *args, **kwargs: result)
    with pytest.raises(ValueError, match="graph enrollment"):
        hosted.verify_directories(
            "antfly", [(path, "owner", "PRIMARY")], {"PRIMARY": tmp_path / "ring"}
        )


@pytest.mark.parametrize(
    ("scenario", "members", "stores", "retained", "archives"),
    [
        ("five-drain", 5, 6, 10, 5),
        ("five-outage", 5, 6, 10, 4),
        ("split", 3, 10, 8, 2),
    ],
)
def test_rotation_roster_requires_every_voter_and_predecessor(
    scenario, members, stores, retained, archives
):
    roster = dict.fromkeys(range(members), stores)
    runner.require_roster(scenario, roster, retained, archives)
    for total, history in ((retained - 1, archives), (retained, archives - 1)):
        with pytest.raises(ValueError, match="coverage"):
            runner.require_roster(scenario, roster, total, history)
    # Equal aggregate numbers do not establish equal per-voter coverage.
    roster[0] -= 1
    roster[1] += 1
    with pytest.raises(ValueError, match="coverage"):
        runner.require_roster(scenario, roster, retained, archives)


def _rotation_with_artifacts(rewrapped):
    from copy import deepcopy

    rows = []

    def directory(ref, owner, retained=False):
        old = retained and not rewrapped
        key = "old" if old else "new"
        row = dict(
            resource=dict(ref=ref, format="directory_key"),
            directory_use="retained" if retained else "live_voter",
            sha256=f"{key}/{owner}",
            components=[
                dict(
                    role="directory",
                    envelope=dict(member=owner, key_reference=key),
                    key_reference=key,
                    key_version=None,
                    matched_retiring_keys=[key] if old else [],
                )
            ],
        )
        if not retained:
            row["voter_recovery"] = dict(
                cluster="one", rollout="test", voter="voter", store_id=owner
            )
        rows.append(row)
        return row

    def file(parent, path, fmt, **fields):
        component = deepcopy(parent["components"][0])
        component.update(fields)
        rows.append(
            dict(
                resource=dict(ref=parent["resource"]["ref"] + "/" + path, format=fmt),
                sha256=path,
                components=[component],
            )
        )

    table = directory("live/table-db", "live")
    journal = directory("live/table-db/change_journal", "journal")
    directory("history", "quepaxa-history-archive/file", True)
    offline = directory("retired/table-db", "offline", True)
    archived = directory("retired/table-db/change_journal", "archived", True)
    file(
        offline,
        "indexes/links/forward/runs/7.tbl",
        "directory_index_artifact",
        role="graph_forward",
        member="links",
    )
    file(archived, "manifest.bin", "directory_manifest_artifact")
    file(
        table,
        "indexes/links/reverse/runs/5.tbl",
        "directory_index_artifact",
        role="graph_reverse",
        member="links",
    )
    file(journal, "manifest.bin", "directory_manifest_artifact")
    if rewrapped:
        rows[-1]["sha256"] = "new manifest"
        file(journal, "wal/2.log", "directory_wal_segment")
    else:
        file(journal, "wal/1.log", "directory_wal_segment")
        file(journal, "manifest-1.journal", "directory_manifest_artifact")
    return dict(scopes=[dict(resources=rows)])


def test_rotation_counts_retained_artifacts_without_inflating_roster():
    before, after = _rotation_with_artifacts(False), _rotation_with_artifacts(True)
    after["scopes"][0]["resources"].reverse()
    assert runner.rotation_summary(before, after) == dict(
        voters=1,
        live_directories=2,
        retained_directories=3,
        sealed_journals=1,
        dependencies_before=5,
        dependencies_after=0,
        live_artifacts_before=4,
        live_artifacts_after=3,
        retained_artifacts=2,
    )


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "key",
        "version",
        "retirement",
        "stale",
        "missing",
        "changed",
        "role",
        "receipt",
        "classification",
        "orphan",
        "format",
        "parent",
        "duplicate",
    ],
)
def test_rotation_rejects_misbound_or_lost_artifacts(fault):
    before, after = _rotation_with_artifacts(False), _rotation_with_artifacts(True)
    rows = after["scopes"][0]["resources"]
    retired = next(
        row
        for row in rows
        if row["resource"]["ref"] == "retired/table-db/change_journal/manifest.bin"
    )
    live = rows[-1]
    component = live["components"][0]
    if fault == "owner":
        component["envelope"]["member"] = "other"
    elif fault == "key":
        component["key_reference"] = "other"
    elif fault == "version":
        component["key_version"] = "other"
    elif fault == "retirement":
        retired["components"][0]["matched_retiring_keys"] = ["old"]
    elif fault == "stale":
        previous = before["scopes"][0]["resources"]
        next(row for row in previous if row["resource"] == retired["resource"])[
            "components"
        ][0]["matched_retiring_keys"] = []
    elif fault == "missing":
        rows.remove(retired)
    elif fault == "changed":
        retired["sha256"] = "different"
    elif fault == "role":
        retired["components"][0]["role"] = "graph_reverse"
    elif fault == "receipt":
        live["voter_recovery"] = rows[0]["voter_recovery"]
    elif fault == "classification":
        live["directory_use"] = "live_voter"
    elif fault == "orphan":
        live["resource"]["ref"] = "other/wal/2.log"
    elif fault == "format":
        live["resource"]["format"] = "afe"
    elif fault == "parent":
        live["components"] = rows[0]["components"]
    elif fault == "duplicate":
        rows.append(live)
    with pytest.raises(ValueError):
        runner.rotation_summary(before, after)


@pytest.mark.parametrize("protected", (True, False))
def test_receipt_header_requires_the_enrolled_format(tmp_path, protected):
    from hosted_catalog_recovery import snapshot_receipt_bytes

    path = tmp_path / "quepaxa-compaction-snapshot.v1"
    for magic in (b"AFQASNP2", b"AFQASNP3", b"AFQASNP4"):
        header = bytearray(88)
        header[:8] = magic
        header[24:32] = (300).to_bytes(8, "big")
        header[80:88] = (300).to_bytes(8, "big")
        path.write_bytes(header)
        if magic == (b"AFQASNP4" if protected else b"AFQASNP3"):
            assert snapshot_receipt_bytes(path, protected=protected) == (300, 76800)
        else:
            with pytest.raises(AssertionError):
                snapshot_receipt_bytes(path, protected=protected)
        if magic == b"AFQASNP2":
            assert snapshot_receipt_bytes(path, predecessor=True) == (300, 76800)


@pytest.mark.parametrize("protected", (False, True))
def test_successor_snapshot_matches_installed_claim_without_raw_wal_markers(
    tmp_path, protected
):
    from hosted_catalog_recovery import verify_successor_snapshot

    wal = tmp_path / "wal"
    wal.mkdir()
    (wal / "4.tbl").write_bytes(b"compressed block")
    if protected:
        (wal / "wal.protection").touch()
    cursor = bytearray(132)
    cursor[:4] = b"QPC7"
    cursor[4:12] = (17).to_bytes(8, "little")
    cursor[12:20] = (18).to_bytes(8, "little")
    cursor[20:28] = (5).to_bytes(8, "little")
    cursor[28:60] = b"x" * 32
    cursor[60:68] = (5).to_bytes(8, "big")
    cursor[68:100] = b"t" * 32
    checkpoint = tmp_path / "quepaxa-applied.v1"
    checkpoint.write_bytes(cursor)
    image = tmp_path / "quepaxa-compaction-snapshot.v1"
    header = b"AFQASNP4" if protected else b"AFQASNP3"
    header += b"".join(value.to_bytes(8, "big") for value in (17, 18, 5))
    header += b"x" * 32
    header += b"".join(value.to_bytes(8, "big") for value in (0, 4, 1))
    package = header + b"data1" + b"t" * 32

    def verify():
        return verify_successor_snapshot(tmp_path, 17, 18, protected=protected)

    image.write_bytes(package)
    assert verify() == image
    for offset in (0, 15, 23, 31, 32, 79, 87, -1):
        corrupt = bytearray(package)
        corrupt[offset] ^= 1
        image.write_bytes(corrupt)
        with pytest.raises(AssertionError):
            verify()
    image.write_bytes(package)
    for offset in (0, 4, 12, 20, 28, 67, 68):
        corrupt = cursor.copy()
        corrupt[offset] ^= 1
        checkpoint.write_bytes(corrupt)
        with pytest.raises(AssertionError):
            verify()
    # Replaying past the installed cut advances the applied prefix only.
    cursor[20:28] = (6).to_bytes(8, "little")
    cursor[28:60] = b"y" * 32
    checkpoint.write_bytes(cursor)
    assert verify() == image
    if protected:
        (wal / "wal.protection").unlink()
        with pytest.raises(AssertionError):
            verify()


def test_voter_snapshot_transfer_checks_the_durable_prefix_and_full_copy(tmp_path):
    from hosted_catalog_recovery import verify_voter_snapshot_copy

    source = tmp_path / "source"
    copy = tmp_path / "copy"
    image = b"a" * (1024 * 1024 + 3) + b"t" * 32
    source.write_bytes(image)
    synced = len(image) - 32
    marker = bytearray(120)
    marker[:8] = b"QPSPOOL1"
    marker[40:72] = image[-32:]
    marker[72:80] = len(image).to_bytes(8, "little")
    marker[80:88] = synced.to_bytes(8, "little")

    copy.write_bytes(image)
    assert verify_voter_snapshot_copy(source, copy) == len(image)
    with pytest.raises(AssertionError):
        verify_voter_snapshot_copy(source, source)
    for position in (0, 40, 72, 83):
        invalid = marker.copy()
        invalid[position] ^= 1
        with pytest.raises(AssertionError):
            verify_voter_snapshot_copy(source, copy, progress=invalid)

    # An unfinished tail is legal only before the new selector is published.
    copy.write_bytes(image[:synced] + b"x" * 32)
    assert verify_voter_snapshot_copy(source, copy, progress=marker) == synced
    with pytest.raises(AssertionError, match="differs"):
        verify_voter_snapshot_copy(source, copy)
    copy.write_bytes(image[: synced - 1])
    with pytest.raises(AssertionError):
        verify_voter_snapshot_copy(source, copy, progress=marker)
    copy.write_bytes(image[: synced - 1] + b"x" + image[synced:])
    for progress in (marker, None):
        with pytest.raises(AssertionError, match="differs"):
            verify_voter_snapshot_copy(source, copy, progress=progress)


def test_agent_recovery_requires_separate_journal_and_projection_envelopes(tmp_path):
    from hosted_agent_recovery import _private_keyring, _verify_staged_voter

    rings = [Path(_private_keyring(tmp_path, name)) for name in ("agent", "catalog")]
    assert all(not path.stat().st_mode & 0o077 for path in rings)
    assert len({json.loads(path.read_text())["keys"][0]["key"] for path in rings}) == 2
    voter = tmp_path / "voter"
    files = []
    for role in ("catalog", "catalog.quepaxa-agents"):
        for store in ("wal", "metadata-apply-store"):
            key = voter / role / store / "directory.key"
            key.parent.mkdir(parents=True)
            key.write_bytes(f"{role}-{store}".encode())
            files.append(key)
    _verify_staged_voter(voter)
    for key in files:
        saved = key.read_bytes()
        key.unlink()
        with pytest.raises(AssertionError, match="enrollment"):
            _verify_staged_voter(voter)
        key.write_bytes(saved)
    files[-1].write_bytes(files[0].read_bytes())
    with pytest.raises(AssertionError, match="reused"):
        _verify_staged_voter(voter)
    files[-1].write_bytes(b"captured before cancellation")
    with pytest.raises(AssertionError, match="directory.key"):
        _verify_staged_voter(voter)


@pytest.mark.parametrize("relational", (False, True))
def test_initial_statement_waits_for_exact_table_before_first_batch(
    monkeypatch, relational
):
    import hosted_catalog_recovery as hosted

    table = {"table_id": 42, "requires_statement_timeline": not relational}
    snapshot = {"ranges": [{"group_id": 8, "table_id": 42}], "tables": [table]}
    stores = {i: {"api_url": f"http://data-{i}"} for i in (100, 101, 102)}
    visible = {i: {"table_id": "42", "name": "placed"} for i in stores}
    if not relational:
        for i, row in visible.items():
            row["statement_ready"] = i != 102
    calls = []

    def observe(url, method):
        assert method == "GET"
        node = next(i for i in stores if url == f"http://data-{i}/db/v1/tables/placed")
        calls.append(node)
        return 200, json.dumps(visible[node]).encode()

    monkeypatch.setattr(hosted, "json_request", observe)

    def ready():
        return hosted.replacement_table_ready(snapshot, stores, 8, 42, relational)

    if not relational:
        assert not ready() and not calls
        table["statement_timeline"] = {"activation_epoch": 1}
        assert not ready() and calls == list(stores)
        visible[102]["statement_ready"] = True
    assert ready()
    visible[101]["table_id"] = "43"
    with pytest.raises(AssertionError):
        ready()


def test_replacement_root_uses_one_hybrid_grant_before_and_after_reopen(
    monkeypatch, tmp_path
):
    import hosted_catalog_recovery as hosted

    incarnation = "2" * 32
    identity = dict(
        metadata_incarnation=incarnation,
        node_id=105,
        store_id=105,
        root_incarnation="28",
        public_key="01" * 32,
        pq_key_id="02" * 32,
    )
    binding = {"public_key": "03" * 2592, "signature": "04" * 4627}
    proof = dict(identity=identity, mldsa87=binding, signature="05" * 64)
    store = dict(
        node_id=105,
        store_id=105,
        replica_root_incarnation=28,
        replica_root_public_key=[1] * 32,
        live=True,
        status_generation=1,
    )
    calls = []

    def submit(cluster, voter, query):
        calls.append((voter, next(iter(query))))
        if "store_root_enroll" in query:
            request = query["store_root_enroll"]
            assert request["mldsa87"] == binding
            assert request["identity"]["pq_key_id"] == [2] * 32
            return request["identity"]
        return query["store_root_enrollment_status"]

    monkeypatch.setattr(
        hosted.subprocess, "check_output", lambda *a, **kw: json.dumps(proof)
    )
    monkeypatch.setattr(hosted, "catalog_call", submit)
    pins = {}

    def register():
        return hosted.enroll_store_roots(
            None,
            "antfly",
            incarnation,
            {105: tmp_path},
            (1, 2, 3),
            registered={105: store},
            verifiers=pins,
        )

    expected = register()
    assert register() == expected
    assert (
        calls
        == [(1, "store_root_enroll")]
        + [(n, "store_root_enrollment_status") for n in (1, 2, 3)] * 2
    )
    store["replica_root_incarnation"] += 1
    with pytest.raises(AssertionError):
        register()
    assert len(calls) == 7
    store["replica_root_incarnation"] -= 1
    pins.clear()
    binding["signature"] = ""
    with pytest.raises(AssertionError):
        register()
    assert len(calls) == 7


@pytest.mark.parametrize("status", [403, 409, 503])
def test_interrupted_http_status(monkeypatch, status):
    import http.client
    import urllib.error
    import hosted_catalog_recovery as hosted

    class LostBody:
        def read(self):
            raise http.client.IncompleteRead(b"partial")

        def close(self):
            pass

    def interrupted(*args, **kwargs):
        raise urllib.error.HTTPError(
            "http://127.0.0.1/", status, "error", {}, LostBody()
        )

    monkeypatch.setattr(hosted.urllib.request, "urlopen", interrupted)
    observed, payload, headers = hosted.json_response("http://127.0.0.1/", "POST", {})
    assert observed == status and payload == b"" and not headers


def test_replacement_readiness_uses_enrolled_issuer_once():
    import hosted_catalog_recovery as hosted

    pins = {node: ({}, bytes([node]) * 2592) for node in (103, 104)}
    rows = [
        dict(
            node_id=node,
            proof=dict(
                public=base64.b64encode(public).decode(),
                mldsa87="A" * 6170,
                signature=[1] * 64,
            ),
        )
        for node, (_, public) in pins.items()
    ]
    hosted.check_replacement_signers(rows, pins)
    with pytest.raises(AssertionError):
        hosted.check_replacement_signers([rows[0], rows[0]], pins)
    rows[1]["proof"]["public"] = rows[0]["proof"]["public"]
    with pytest.raises(AssertionError):
        hosted.check_replacement_signers(rows, pins)
