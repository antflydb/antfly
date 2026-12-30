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

"""A managed replacement's operator journal uses ordinary retained directory controls."""

import contextlib
import copy
import fcntl
import hashlib
import io
import json
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

if __name__ != "__main__":
    import pytest
    from test_checkpoint_archive import verified_checkpoint_report

import collect_raft_snapshot_inventory
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as collector
from recovery.envelope_rotation import checkpoint_journal_inventory
from recovery.native import native_report
from recovery.replica_directories import STANDALONE_METADATA_OWNER
from recovery import standby_inventory
from recovery.snapshots import MountedGenerations, SnapshotPaths, verify_mounted_files


def _invoke(main, *args):
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        code = main([str(arg) for arg in args])
    return code, json.loads(output.getvalue())


def _qualify_retirement(work, cli, store, owner, ring, verified, target):
    """Run both public verifiers against the collector's exact output on disk."""
    # Model an inventory pinned separately from both CLI reports. Neither
    # collection nor replay can decide that an unregistered copy is gone.
    key = store / "directory.key"
    register = work / "replica-envelopes.json"
    approved_register = json.dumps(
        dict(
            version=1,
            envelopes={
                str(key): dict(
                    owner=owner,
                    sha256=hashlib.sha256(key.read_bytes()).hexdigest(),
                    use="retained",
                ),
            },
        )
    ).encode()
    register.write_bytes(approved_register)
    digest = hashlib.sha256(approved_register).hexdigest()
    metadata = owner == STANDALONE_METADATA_OWNER
    approval = ("--replica-envelopes", register, digest)
    if metadata:
        _, candidate = _invoke(
            standby_inventory.main, "--standalone-metadata-store", store, *approval
        )
    else:
        receipt = work / "verify.json"
        receipt.write_text(json.dumps(verified))
        _, candidate = _invoke(
            collect_raft_snapshot_inventory.main,
            "--checkpoint-journal",
            store,
            owner,
            receipt,
            *approval,
        )
    inventory = work / "inventory.json"
    inventory.write_text(json.dumps(candidate))
    approved = hashlib.sha256(inventory.read_bytes()).hexdigest()
    copies = candidate["copies"]
    envelope, *controls = copies
    journal = verified["journal"]
    if not metadata:
        assert envelope["managed_checkpoint_journal"] == journal
    assert {"wal_protection", "wal_current"} <= {row["kind"] for row in controls}
    code, report = _invoke(
        collector.main,
        inventory,
        "--antfly",
        cli,
        "--directory-envelope-root",
        store,
        "--standalone-metadata-keyring" if metadata else "--directory-keyring",
        ring,
        "--require-key-descriptors",
        "--retiring-key",
        target,
    )
    wrapper = journal["wrapping_key_id"]
    manifests = [
        (role, page[role]["key_dependency"])
        for page in verified.get("archive_dependencies", [])
        for role in ("source", "converted")
    ]
    archive_keys = {descriptor["key_reference"] for _, descriptor in manifests}
    blocked = target == wrapper or target in archive_keys
    expected = "retirement_dependency" if blocked else "verified_clear"
    assert (code, report["status"]) == (int(blocked), expected), report
    for row in report["copies"]:
        required = target == wrapper or (
            row["ref"] == envelope["ref"] and target in archive_keys
        )
        assert row["status"] == ("requires_key" if required else "verified_other_key")
    (coverage,) = report["directory_envelope_coverage"]
    refs = "metadata_wal_refs" if metadata else "operator_wal_refs"
    assert coverage[refs] == sorted(row["ref"] for row in controls)
    pins = SnapshotPaths()
    fleet.match_local_inventory(
        inventory.read_bytes(),
        report,
        inventory_dir=work,
        snapshot_paths=pins,
        require_voter_controls=True,
    )
    mounted = verify_mounted_files(
        {store: "operator"},
        {"operator"},
        {store / "directory.key": journal["sha256"]},
        inventory=pins,
    )
    assert mounted["verified_envelopes"] == 1

    audit = work / "audit.json"
    audit.write_text(json.dumps(report))
    scope = dict(
        id="operator",
        audit="retained-backup-keys",
        scope=dict(repository_roots=[], directory_envelope_roots=[str(store)]),
        inventory=inventory.name,
        inventory_sha256=approved,
        replica_envelopes=register.name,
        replica_envelopes_sha256=digest,
        report=audit.name,
        report_sha256=hashlib.sha256(audit.read_bytes()).hexdigest(),
        key_dependency_version=1,
        retiring_keys=[target],
        retiring_archive_ciphers=[],
    )
    plan = work / "plan.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                require_audit_pins=True,
                not_before=report["started_at"],
                valid_until=(
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                fleet_retiring_keys=[target],
                scopes=[scope],
            )
        )
    )
    # Removing the register requirement from the plan cannot turn an audit
    # of one surviving directory into evidence for the whole replacement.
    unchecked = json.loads(plan.read_bytes())
    del unchecked["scopes"][0]["replica_envelopes"]
    del unchecked["scopes"][0]["replica_envelopes_sha256"]
    incomplete_plan = work / "unreconciled.json"
    incomplete_plan.write_text(json.dumps(unchecked))
    rejected, missing = _invoke(fleet.main, incomplete_plan, "--dependency-manifest")
    assert (rejected, missing["status"]) == (2, "unverified"), missing
    assert "dependency_manifest" not in missing
    unchecked["version"] = 2
    del unchecked["require_audit_pins"]
    for field in ("inventory", "key_dependency_version", "report_sha256"):
        del unchecked["scopes"][0][field]
    incomplete_plan.write_text(json.dumps(unchecked))
    rejected, report_only = _invoke(fleet.main, incomplete_plan)
    assert (rejected, report_only["status"]) == (2, "unverified"), report_only

    # Retry the same plan after an interrupted register restore. A valid
    # cold reopen or a retained audit alone cannot clear the old key.
    register.write_bytes(approved_register[:-1])
    interrupted, incomplete = _invoke(fleet.main, plan, "--dependency-manifest")
    assert (interrupted, incomplete["status"]) == (2, "unverified"), incomplete
    assert "dependency_manifest" not in incomplete
    if blocked:
        assert incomplete["fleet"]["keys"][0]["dependencies"]
    register.write_bytes(approved_register)
    replay_code, replay = _invoke(fleet.main, plan, "--dependency-manifest")
    assert (replay_code, replay["status"]) == (code, expected), replay
    manifest = replay["dependency_manifest"]
    assert str(ring) not in json.dumps([candidate, report, replay])
    keys = {key["key_reference"]: key for key in manifest["key_index"]}
    assert set(keys) == {wrapper} | archive_keys
    assert len(keys[wrapper]["resources"]) == len(copies)
    (local,) = manifest["scopes"]
    assert local["replica_envelopes_sha256"] == digest
    by_ref = {row["resource"]["ref"]: row for row in local["resources"]}
    assert set(by_ref) == {row["ref"] for row in copies}
    for row in copies:
        resource = by_ref[row["ref"]]
        assert resource["sha256"] == row["sha256"]
        components = resource["components"]
        expected = [journal["key_dependency"]]
        if row is envelope:
            expected.extend(descriptor for _, descriptor in manifests)
        assert len(components) == len(expected)
        for component in components:
            expected.remove(component["envelope"])
            assert component["matched_retiring_keys"] == (
                [target] if component["key_reference"] == target else []
            )
        assert not expected


def _qualify_packaged(cli, directory, owner, ring, observed, mode, online):
    store = Path(directory)
    preview = json.loads(observed)
    assert (
        preview["next"]["phase"] == "verify"
        and preview["next"]["pending_command"] is None
    )
    with tempfile.TemporaryDirectory(dir=store.parent) as tmp:
        work = Path(tmp)
        if mode == "packaged":
            # The smaller storage contract binary only implements the retained
            # verifiers. With the packaged CLI repeat the actual cold preview.
            request = work / "input.json"
            request.write_text(
                json.dumps({k: preview[k] for k in ("binding", "generation")})
            )
            recovered = native_report(
                [
                    cli,
                    "storage",
                    "managed-checkpoint",
                    "preview",
                    "--journal",
                    store,
                    "--owner",
                    owner,
                    "--keyring",
                    ring,
                    "--input",
                    request,
                ],
                30,
            )
            assert recovered == preview
            preview = recovered
        else:
            assert mode == "contract"
        verified = json.loads(online)
        for field in ("binding", "generation", "next", "journal"):
            assert verified[field] == preview[field]
        assert len(verified["archive_dependencies"]) == 1
        page = verified["archive_dependencies"][0]
        assert page["source"]["key_dependency"]["key_reference"] == "k"
        assert page["converted"]["key_dependency"]["key_reference"] == "k-next"
        for target in ("journal-before", "journal-after", "k", "k-next", "unrelated"):
            _qualify_retirement(work, cli, store, owner, ring, verified, target)


if __name__ == "__main__":
    # The linked successor fixture owns the directory and both keyrings.
    _qualify_packaged(*sys.argv[1:])
    print("verified stopped checkpoint journal")
    raise SystemExit(0)


@pytest.fixture
def operator(tmp_path, monkeypatch, capsys):
    return operator_store(tmp_path, monkeypatch, capsys)


def operator_store(tmp_path, monkeypatch, capsys, *, metadata=False):
    base = tmp_path.resolve()
    store = base / (
        "metadata/local-state/metadata-apply-store" if metadata else "controller"
    )
    (store / "wal").mkdir(parents=True)
    owner = STANDALONE_METADATA_OWNER if metadata else "rollout/region-a"
    key = store / "directory.key"
    key.write_bytes(b"journal envelope")
    (store / "wal.protection").write_bytes(b"p" * 64)
    (store / "wal/index").write_bytes(b"i" * 68)
    binary = base / "antfly"
    binary.write_bytes(b"pinned CLI")
    binary.chmod(0o700)
    ring = base / "ring"
    ring.write_bytes(b"{}")
    profiles = base / "rings.json"
    profiles.write_text(json.dumps({"control": {"keyring": str(ring)}}))
    digest = hashlib.sha256(key.read_bytes()).hexdigest()
    common = dict(
        store_id="ab" * 16,
        wrapping_key_id="journal-before",
        envelope_cipher="aes256-gcm",
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member=owner,
            revision=1,
            key_reference="journal-before",
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )
    journal = dict(
        format="directory_key",
        index_format="primary",
        required_wal_cipher="aes256-gcm",
        sha256=digest,
        size_bytes=key.stat().st_size,
        expected_inherited_journal_marker_sha256="aa" * 32,
        **common,
    )
    if metadata:
        verified = dict(journal=journal)
        items = standby_inventory.standalone_directory(store, {}, 1)
    else:
        verified = verified_checkpoint_report(copy.deepcopy(journal))
        items = checkpoint_journal_inventory(
            store,
            owner,
            copy.deepcopy(journal),
            verification=verified,
            ref="control",
            recovery_profile="control",
        )
    calls = []

    def native(command, timeout):
        calls.append(command[2])
        source = Path(command[3])
        if command[2] == "verify-directory-key":
            assert source == key and command[4] == owner and Path(command[5]) == ring
            return journal
        assert command[2] == "verify-directory-manifest"
        assert Path(command[4]) == key
        assert command[5] == owner and Path(command[6]) == ring
        return dict(
            format="directory_manifest_artifact",
            kind={"index": "wal_current", "wal.protection": "wal_protection"}[
                source.name
            ],
            manifest_id=0,
            sequence=0,
            envelope_sha256=digest,
            sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
            size_bytes=source.stat().st_size,
            aes256_gcm_frames=0,
            **common,
        )

    monkeypatch.setattr(collector, "native_report", native)
    inventory = base / "retention.json"

    def collect(target="journal-before", *, root=True):
        calls.clear()
        inventory.write_text(json.dumps(dict(version=1, copies=items)))
        command = [
            str(inventory),
            "--antfly",
            str(binary),
            "--require-key-descriptors",
            "--standalone-metadata-keyring" if metadata else "--keyring-profiles",
            str(ring if metadata else profiles),
            "--retiring-key",
            target,
        ]
        if root:
            command.extend(("--directory-envelope-root", str(store)))
        code = collector.main(command)
        output = capsys.readouterr()
        assert output.out, output.err
        return code, json.loads(output.out)

    def replay(report, *, generations=None):
        pins = SnapshotPaths()
        fleet.match_local_inventory(
            inventory.read_bytes(),
            report,
            inventory_dir=base,
            snapshot_paths=pins,
            require_voter_controls=True,
        )
        mounted = SnapshotPaths()
        mounted.include(pins)
        return verify_mounted_files(
            {store: "operator"},
            {"operator"},
            {key: digest},
            inventory=mounted,
            generations=generations,
        )

    return SimpleNamespace(
        binary=binary,
        ring=ring,
        verified=verified,
        store=store,
        key=key,
        journal=journal,
        owner=owner,
        items=items,
        collect=collect,
        replay=replay,
        calls=calls,
    )


@pytest.mark.parametrize(
    "target",
    [
        "journal-before",
        "source-current",
        "converted-current",
        "source-retained",
        "converted-retained",
        "already-retired",
    ],
)
def test_operator_journal_cli_replays_pinned_dependencies(operator, target):
    _qualify_retirement(
        operator.store.parent,
        operator.binary,
        operator.store,
        operator.owner,
        operator.ring,
        operator.verified,
        target,
    )
    assert operator.calls.count("verify-directory-key") == 1
    assert operator.calls.count("verify-directory-manifest") == 2


@pytest.mark.parametrize("target", ["journal-before", "already-retired"])
def test_standalone_metadata_cli_replays_pinned_dependencies(
    tmp_path, monkeypatch, capsys, target
):
    metadata = operator_store(tmp_path, monkeypatch, capsys, metadata=True)
    _qualify_retirement(
        tmp_path.resolve(),
        metadata.binary,
        metadata.store,
        metadata.owner,
        metadata.ring,
        metadata.verified,
        target,
    )
    assert metadata.calls.count("verify-directory-key") == 1
    assert metadata.calls.count("verify-directory-manifest") == 2


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "failed",
        "cursor",
        "duplicate",
        "extra",
        "missing",
        "preview",
        "regressed_cut",
        "truncated",
    ],
)
def test_operator_journal_collector_rejects_incomplete_recovery(operator, fault):
    receipt = operator.store.parent / "verify.json"
    owner = operator.owner
    if fault == "owner":
        owner = "another/operator"
    elif fault == "failed":
        operator.verified["failure"] = "CheckpointActivationChanged"
    elif fault == "cursor":
        operator.verified["generation"] += 1
    elif fault == "extra":
        (operator.store / "wal" / "directory.key").write_bytes(b"other")
    elif fault == "missing":
        del operator.verified["journal"]
    elif fault == "preview":
        operator.verified.update(confirmed=None, archive_dependencies=None)
    elif fault == "regressed_cut":
        prior = operator.verified["archive_dependencies"][1]["converted"]
        prior["key_dependency"]["member"] = (
            "ab" * 16 + "/group-37/index-11/term-8/donor-1"
        )
    elif fault == "truncated":
        operator.verified["archive_dependencies"].pop()
    receipt.write_text(json.dumps(operator.verified))
    entries = [(operator.store, owner, receipt)] * (2 if fault == "duplicate" else 1)
    with pytest.raises(ValueError):
        collect_raft_snapshot_inventory.collect([], checkpoint_journals=entries)


def test_operator_journal_augments_but_cannot_replace_a_planned_voter(operator):
    from test_collect_raft_snapshot_inventory import voter

    receipt = operator.store.parent / "verify.json"
    receipt.write_text(json.dumps(operator.verified))
    entries = [(operator.store, operator.owner, receipt)]
    with pytest.raises(ValueError, match="incomplete live roster"):
        collect_raft_snapshot_inventory.collect(
            [], members=[4], checkpoint_journals=entries
        )
    current = voter(operator.store.parent, 4)
    together = collect_raft_snapshot_inventory.collect(
        [current], members=[4], checkpoint_journals=entries
    )["copies"]
    assert (
        together[:-3]
        == collect_raft_snapshot_inventory.collect([current], members=[4])["copies"]
    )
    assert {row["owner"] for row in together[-3:]} == {operator.owner}

    register = receipt.with_name("register.json")
    wal = current[0] / "raft-log/state-wal/directory.key"
    enrolled = {
        str(wal): dict(
            owner=current[1],
            sha256=hashlib.sha256(wal.read_bytes()).hexdigest(),
            use="live",
        )
    }

    def registered(members):
        raw = json.dumps(dict(version=1, envelopes=enrolled)).encode()
        register.write_bytes(raw)
        return collect_raft_snapshot_inventory.collect(
            [current],
            members=members,
            checkpoint_journals=entries,
            replica_envelopes_pin=(register, hashlib.sha256(raw).hexdigest()),
        )["copies"]

    with pytest.raises(ValueError, match="independent registration"):
        registered([4])
    enrolled[str(operator.key)] = dict(
        owner=operator.owner, sha256=operator.journal["sha256"], use="live"
    )
    with pytest.raises(ValueError, match="independent registration"):
        registered([4])
    enrolled[str(operator.key)]["use"] = "retained"
    with pytest.raises(ValueError, match="independent --members roster"):
        registered(None)
    assert registered([4]) == together


def test_operator_journal_reopens_approved_key_and_all_logged_controls(operator):
    code, report = operator.collect()
    assert (code, report["status"]) == (1, "retirement_dependency"), report
    assert operator.calls == [
        "verify-directory-key",
        "verify-directory-manifest",
        "verify-directory-manifest",
    ]
    assert {row["status"] for row in report["copies"]} == {"requires_key"}
    (walk,) = report["directory_envelope_coverage"]
    assert walk["operator_wal_refs"] == ["control/wal.protection", "control/wal/index"]
    assert operator.replay(report)["verified_envelopes"] == 1
    code, clear = operator.collect("unrelated")
    assert (code, clear["status"]) == (0, "verified_clear")
    (operator.store / "wal/index").write_bytes(b"new" * 20)
    with pytest.raises(ValueError):
        operator.replay(clear)


@pytest.mark.parametrize(
    "change", ["same", "reused", "reassigned", "retiring", "member"]
)
def test_shared_retained_manifest_binds_one_descriptor(
    tmp_path, monkeypatch, capsys, change
):
    plans = []
    for name in ("first", "mirror"):
        base = tmp_path / name
        control = operator_store(base, monkeypatch, capsys)
        pages = control.verified["archive_dependencies"]
        prior = pages[-1]["source"]
        if change == "member":
            # A digest can appear as a UTF-8 string or byte array.
            prior["manifest_sha256"] = [97] * 32 if name == "first" else "a" * 32
        if name == "mirror":
            dep = prior["key_dependency"]
            if change == "member":
                dep["member"] = dep["member"].replace("/donor-2", "/donor-3")
            elif change == "reused":
                pages[-1]["converted"] = copy.deepcopy(pages[0]["source"])
            elif change != "same":
                dep["key_reference"] = change

        # Both independently pinned journals and WALs must verify in isolation.
        _qualify_retirement(
            base,
            control.binary,
            control.store,
            control.owner,
            control.ring,
            control.verified,
            "retiring",
        )
        plan = json.loads((base / "plan.json").read_bytes())
        (scope,) = plan["scopes"]
        scope["id"] = name
        for field in ("report", "inventory", "replica_envelopes"):
            scope[field] = str(base / scope[field])
        plans.append(plan)

    # Overlapping manifest bytes must have one authenticated descriptor
    # even when every directory is independently registered and retained.
    first, mirror = plans
    first["scopes"].extend(mirror["scopes"])
    combined = tmp_path / "combined.json"
    combined.write_text(json.dumps(first))
    code, result = _invoke(fleet.main, combined, "--dependency-manifest")
    if change in ("same", "reused"):
        assert (code, result["status"]) == (0, fleet.CLEAR), result["scopes"]
        return
    assert (code, result["status"]) == (2, fleet.UNVERIFIED), result["scopes"]
    assert set(result["fleet"]["unverified_scopes"]) == {"first", "mirror"}
    assert "dependency_manifest" not in result
    if change == "retiring":
        (blocked,) = result["fleet"]["keys"][0]["dependencies"]
        assert blocked["scope_id"] == "mirror"


def test_report_only_archive_requires_inventory_even_without_wal_coverage(operator):
    code, report = operator.collect("unrelated")
    assert code == 0
    del report["directory_envelope_coverage"][0]["operator_wal_refs"]
    entry = dict(
        audit=fleet.LOCAL,
        scope=dict(repository_roots=[], directory_envelope_roots=[str(operator.store)]),
        inventory_sha256=report["inventory_sha256"],
        retiring_keys=["unrelated"],
        retiring_archive_ciphers=[],
    )
    start = fleet.timestamp(report["started_at"])
    end = fleet.timestamp(report["completed_at"])
    with pytest.raises(ValueError, match="pinned inventory"):
        fleet.match_report(entry, report, start, end, end, None)


@pytest.mark.parametrize("name", ["writer.lock", "wal.lock"])
@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("metadata", [False, True])
def test_mounted_journal_must_stay_idle_through_retirement(
    tmp_path, monkeypatch, capsys, name, late, metadata
):
    operator = operator_store(tmp_path, monkeypatch, capsys, metadata=metadata)
    with (operator.store / name).open("xb") as lock:
        code, clear = operator.collect("unrelated")
        assert code == 0
        if late:
            generations = MountedGenerations()
            operator.replay(clear, generations=generations)
        # An existing lock can be reacquired without changing file metadata.
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(ValueError, match="managed_generation_in_use"):
            if late:
                generations.check()
            else:
                operator.replay(clear)
        fcntl.flock(lock, fcntl.LOCK_UN)
        assert operator.replay(clear)["verified_envelopes"] == 1


@pytest.mark.parametrize(
    "fault",
    [
        "owner",
        "graph",
        "digest",
        "destroyed",
        "descriptors",
        "legacy",
        "wrong_family",
        "missing_verification",
        "missing_journal",
        "different_journal",
        "wal_verification",
    ],
)
def test_operator_journal_requires_an_independently_approved_enrollment(
    operator, fault
):
    item = operator.items[0]
    if fault == "owner":
        item["owner"] = "different"
    elif fault == "graph":
        item["managed_checkpoint_journal"]["index_format"] = "graph"
    elif fault == "digest":
        item["sha256"] = "91" * 32
    elif fault == "destroyed":
        item["disposition"] = "destroyed"
    elif fault == "legacy":
        del item["managed_checkpoint_journal"]["key_dependency"]
    elif fault == "wrong_family":
        item["path"] = str(operator.store / "data-apply-store" / "directory.key")
    elif fault == "missing_verification":
        del item["managed_checkpoint_verification"]
    elif fault == "missing_journal":
        del item["managed_checkpoint_journal"]
    elif fault == "different_journal":
        item["managed_checkpoint_verification"]["journal"]["store_id"] = "cd" * 16
    elif fault == "wal_verification":
        operator.items[1]["managed_checkpoint_verification"] = operator.verified
    with pytest.raises(ValueError):
        collector.inventory(
            json.dumps(dict(version=1, copies=operator.items)),
            key_descriptors=fault != "descriptors",
        )


@pytest.mark.parametrize(
    "fault", ["missing_control", "receipt", "marker", "envelope", "busy"]
)
def test_operator_journal_cannot_clear_from_a_saved_receipt(operator, fault):
    with (operator.store / "writer.lock").open("xb") as lock:
        if fault == "missing_control":
            operator.items.pop()
        elif fault in ("receipt", "marker"):
            field, value = (
                ("store_id", "cd" * 16)
                if fault == "receipt"
                else ("expected_inherited_journal_marker_sha256", "cd" * 32)
            )
            item = operator.items[0]
            item["managed_checkpoint_journal"][field] = value
            item["managed_checkpoint_verification"]["journal"][field] = value
        elif fault == "envelope":
            # Even a stale successful CLI reply cannot establish the bytes on disk.
            operator.key.write_bytes(b"renamed envelope")
        else:
            fcntl.flock(lock, fcntl.LOCK_EX)
        code, report = operator.collect("unrelated")
        assert (code, report["status"]) == (2, "unverified")
        expected = (
            "unverified_directory_envelope"
            if fault in ("receipt", "marker")
            else "incomplete_operator_wal_controls"
        )
        assert report["directory_envelope_coverage"][0]["reason"] == expected


@pytest.mark.parametrize("fault", ["missing", "reassigned", "wal"])
def test_operator_journal_replay_requires_exact_approved_archive(operator, fault):
    code, report = operator.collect("unrelated")
    assert code == 0 and operator.replay(report)["verified_envelopes"] == 1
    envelope, wal, *_ = report["copies"]
    field = "managed_checkpoint_verification"
    if fault == "missing":
        del envelope[field]
    elif fault == "reassigned":
        pages = envelope[field]["archive_dependencies"]
        pages[-1]["source"]["key_dependency"]["key_reference"] = "new-key"
    else:
        wal[field] = envelope[field]
    with pytest.raises(ValueError):
        operator.replay(report)


def test_operator_journal_requires_directory_coverage_and_replays_exact_store(operator):
    with pytest.raises(SystemExit):
        operator.collect("unrelated", root=False)
    code, clear = operator.collect("unrelated")
    assert code == 0
    changed = copy.deepcopy(clear)
    changed["copies"][0]["object_id"] = "cd" * 16
    with pytest.raises(ValueError, match="envelope"):
        operator.replay(changed)
    clear["directory_envelope_coverage"][0]["operator_wal_refs"].pop()
    with pytest.raises(ValueError, match="operator WAL coverage"):
        operator.replay(clear)


def test_operator_journal_report_does_not_replace_missing_wal(operator):
    (operator.store / "wal/index").unlink()
    with pytest.raises(ValueError, match="required WAL"):
        checkpoint_journal_inventory(
            operator.store,
            operator.owner,
            operator.journal,
            verification=operator.verified,
            ref="op",
        )
