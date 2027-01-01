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

import hashlib
import json
from pathlib import Path
import shutil
import sys
import subprocess
import zlib

import pytest
import rewrap_stopped_metadata as rotate
from recovery.envelope_rotation import InvalidRotation


@pytest.fixture
def voter(tmp_path, monkeypatch, request):
    root = tmp_path.resolve() / "voter"
    command = [
        "--root",
        str(root),
        "--antfly",
        sys.executable,
        "--node",
        "2",
        "--incarnation",
        "ab" * 16,
    ]
    raft = getattr(request, "param", "quepaxa") == "raft"
    if raft:
        command.extend(["--backend", "raft"])
    targets = (
        rotate.raft_catalog_stores(2).values()
        if raft
        else rotate.catalog_targets(2, "00" * 32)
    )
    for i, target in enumerate(targets):
        directory = root / target.path
        directory.mkdir(parents=True)
        (directory / "directory.key").write_bytes(target.role.encode())
        (directory / "payload").write_bytes(b"data")
        (directory / "wal.protection").write_bytes(bytes([i + 1]) * 64)
        (directory / "wal").mkdir()
        (directory / "wal/index").write_bytes(bytes([i + 1]) * 68)
        (directory / "wal/checkpoint.index").write_bytes(bytes([i + 3]) * 68)
        (directory / "wal/replay.index").write_bytes(bytes([i + 5]) * 84)
        if raft and i:
            continue
        command.append("--" + target.role)
        for j in (0, 1):
            name = f"{target.role}-{j}"
            path = tmp_path / name
            path.write_text(
                json.dumps(
                    dict(active=name, keys=[dict(id=name, key=f"{2 * i + j:02x}" * 32)])
                )
            )
            path.chmod(0o600)
            command.append(str(path))

    def verify(binary, path, owner, current, ids, *, deadline=None, memory_bytes=None):
        assert deadline is None
        return dict(
            store_id=owner,
            sha256=hashlib.sha256((path / "directory.key").read_bytes()).hexdigest(),
        )

    def manifest(
        binary,
        source,
        envelope,
        owner,
        ring,
        kind,
        digest,
        envelope_digest,
        *,
        deadline=None,
        memory_bytes=None,
    ):
        assert deadline is None
        assert ring.name == envelope.read_text() + "-0"
        assert kind in ("wal_protection", "wal_current", "wal_checkpoint", "wal_replay")
        assert digest == hashlib.sha256(source.read_bytes()).hexdigest()
        assert envelope_digest == hashlib.sha256(envelope.read_bytes()).hexdigest()

    monkeypatch.setattr("recovery.envelope_rotation.verify_directory_control", manifest)
    monkeypatch.setattr("recovery.envelope_rotation.verify", verify)
    writes = []
    monkeypatch.setattr(rotate, "rewrap", lambda *args: writes.append(args))
    plan = tmp_path / "plan"
    plan.write_text(json.dumps(rotate.run(command)))
    approved = [
        *command,
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
    ]
    yield root, command, approved
    assert not writes


@pytest.mark.parametrize(
    "fault",
    [
        "plan",
        "role",
        "payload",
        "missing",
        "extra",
        "owner",
        "group",
        "node",
        "ring",
        "alias",
        "renamed",
    ],
)
def test_refuses_stale_or_incomplete_plan_before_writing(voter, fault):
    root, command, approved = voter
    work = root.parent
    if fault == "plan":
        with (work / "plan").open("a") as f:
            f.write(" ")
    elif fault == "role":
        approved[approved.index("--wal") + 1] = str(work / "metadata-0")
    elif fault == "payload":
        (root / "metadata/metadata-apply-store/payload").write_bytes(b"changed")
    elif fault == "missing":
        (root / "metadata/metadata-apply-store/directory.key").unlink()
    elif fault == "extra":
        (root / "directory.key").write_bytes(b"extra")
    elif fault == "owner":
        approved.extend(["--incarnation", "11" * 16])
    elif fault == "group":
        approved.extend(["--agent-group", "901"])
    elif fault == "node":
        approved.extend(["--node", "1"])
    elif fault == "ring":
        with (work / "wal-1").open("a") as f:
            f.write(" ")
    elif fault == "alias":
        ring = work / "metadata-1"
        data = json.loads(ring.read_bytes())
        data["keys"][0]["key"] = "00" * 32
        ring.write_text(json.dumps(data))
        with pytest.raises(InvalidRotation, match="independent"):
            rotate.run(command)
    else:
        root.rename(work / "moved")
        root.mkdir()
    with pytest.raises(InvalidRotation):
        rotate.run([*approved, "--advance"])


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_catalog_reprocess_rotation_requires_a_cold_issuer_receipt(voter):
    from recovery import voter_rotation as fleet
    from recovery.replica_roster import LiveReplicaOwners
    import collect_raft_catalog_inventory as raft_catalog
    import collect_quepaxa_catalog_inventory as quepaxa_catalog

    root, command, approved = voter
    raft = "--backend" in command
    parent = root / (
        "metadata-apply-store" if raft else "metadata/metadata-apply-store"
    )
    label = "metadata-api-artifact-reprocess-jobs"
    shutil.copytree(parent, root / label)
    with pytest.raises(InvalidRotation):
        rotate.run([*approved, "--advance"])
    live = (
        raft_catalog.collect([2], [("2", root, "projection")])
        if raft
        else quepaxa_catalog.collect("ab" * 16, [2], [("2", root, "wal", "projection")])
    )
    keys = {
        row["ref"]: row for row in live["copies"] if row["format"] == "directory_key"
    }
    assert len(keys) == 3
    paths = {ref: row["path"] for ref, row in keys.items()}
    owners = {ref: row["owner"] for ref, row in keys.items()}
    issuer = next(ref for ref, path in paths.items() if Path(path).parent.name == label)
    projection = next(ref for ref, path in paths.items() if Path(path).parent == parent)
    assert keys[issuer]["recovery_profile"] == "projection"
    assert (
        owners[issuer]
        == hashlib.sha256(
            ("antfly/api-workflow/v1/artifact_reprocess/" + owners[projection]).encode()
        ).hexdigest()
    )
    member = dict(cluster="test", voter="2", stores=list(reversed(keys)))
    assert LiveReplicaOwners().bind_member(member, paths, owners)[issuer] == 2
    member["stores"].remove(issuer)
    with pytest.raises(ValueError, match="artifact reprocess"):
        LiveReplicaOwners().bind_member(member, paths, owners)
    plan = rotate.run(command)
    assert plan["stores"][label]["store_id"] == owners[issuer]
    _, copies, rows, member, pin, docs, final = _rotated_catalog(root, plan)
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])
    )
    _, rotations = fleet.reconcile(entry, copies, dict(copies=rows), docs.__getitem__)
    member["cluster"] = plan["incarnation"]
    assert member["stores"][label] == "metadata-1"
    fleet.require_live_roster(rotations, [member])
    del member["stores"][label]
    with pytest.raises(ValueError):
        fleet.require_live_roster(rotations, [member])


def test_advance_requires_approved_plan(voter):
    _, command, approved = voter
    with pytest.raises(InvalidRotation, match="pinned plan"):
        rotate.run([*command, "--advance"])
    assert rotate.run(approved)["pending"] == ["wal", "metadata"]


@pytest.fixture
def rotated_catalog(voter):
    root, _, _ = voter
    plan = json.loads((root.parent / "plan").read_bytes())
    return _rotated_catalog(root, plan)


def _rotated_catalog(root, plan):
    targets = (
        rotate.raft_catalog_stores(2)
        if plan.get("backend") == "raft"
        else {
            t.role: t
            for t in rotate.catalog_targets(2, plan["incarnation"].encode().hex())
        }
    )
    if rotate.CATALOG_JOBS in plan["stores"]:
        rotate.add_catalog_jobs(targets)
    if "compactions" in plan:
        (wal,) = plan["compactions"]
        targets["wal"] = targets["wal"]._replace(path=wal)
    final = dict(plan, pending=[], stores={})
    for index, (role, target) in enumerate(targets.items()):
        for i, document in enumerate((plan, final)):
            key = plan["rings"][target.role][i]["id"]
            document["stores"][role] = _receipt(
                target.owner,
                key,
                f"{index + 1:02x}" * 16,
                hashlib.sha256(f"{role}/{key}".encode()).hexdigest(),
            )
        envelope = root / target.path / "directory.key"
        final["stores"][role]["sha256"] = hashlib.sha256(
            envelope.read_bytes()
        ).hexdigest()
    return _inventory(root, targets, plan, final)


def _receipt(owner, key, store_id, digest):
    return dict(
        format="directory_key",
        store_id=store_id,
        index_format="primary",
        envelope_cipher="aes256-gcm",
        required_wal_cipher="aes256-gcm",
        wrapping_key_id=key,
        sha256=digest,
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member=owner,
            revision=1,
            key_reference=key,
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )


def _inventory(root, targets, plan, final):
    copies = []
    rows = []
    member = dict(voter="2", stores={})
    for role, target in targets.items():
        owner = target.owner
        row = final["stores"][role]
        key = row["wrapping_key_id"]
        copies.append(
            dict(
                path=str(root / target.path / "directory.key"),
                ref=role,
                recovery_profile="live",
                format="directory_key",
                owner=owner,
                sha256=row["sha256"],
            )
        )
        rows.append(
            dict(
                ref=role,
                recovery_profile="live",
                object_id=row["store_id"],
                wrapping_key_id=key,
                key_dependency=row["key_dependency"],
                index_format=row["index_format"],
                required_wal_cipher=row["required_wal_cipher"],
            )
        )
        member["stores"][role] = key
    from recovery.envelope_rotation import control_inventory, storage_controls

    for envelope, receipt in zip(copies[:], rows[:], strict=True):
        directory = Path(envelope["path"]).parent
        for item in control_inventory(
            dict(envelope, recovery_profile="live"),
            storage_controls(directory, {}, require_logged=True),
        ):
            copies.append(item)
            control = dict(
                receipt,
                ref=item["ref"],
                kind=item["kind"],
                manifest_id=0,
                sequence=0,
                envelope_sha256=item["envelope_sha256"],
                manifest_cipher_counts={"aes256-gcm": 0},
            )
            if item["kind"] != "wal_protection":
                control["wal_control_hex"] = Path(item["path"]).read_bytes().hex()
            rows.append(control)
    pin = dict(root=str(root), plan="plan", completion="completion")
    docs = {"plan": json.dumps(plan).encode()}
    final["plan_sha256"] = pin["plan_sha256"] = hashlib.sha256(docs["plan"]).hexdigest()
    return root, copies, rows, member, pin, docs, final


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "pending",
        "pin",
        "owner",
        "role",
        "key",
        "audit",
        "index_format",
        "required_wal_cipher",
        "partial_policy",
        "payload",
        "empty_payload",
        "group",
        "missing",
        "marker",
        "current_key",
        "current_owner",
        "swapped",
        "node",
    ],
)
def test_fleet_matches_both_successors_to_cold_member(rotated_catalog, fault):
    from recovery import voter_rotation as fleet

    root, copies, rows, member, pin, docs, final = rotated_catalog
    if fault == "pending":
        final["pending"] = ["metadata"]
    elif fault == "pin":
        final["plan_sha256"] = "0" * 64
    elif fault == "owner":
        copies[0]["owner"] = copies[1]["owner"]
    elif fault == "role":
        final["stores"]["wal"] = final["stores"]["metadata"]
    elif fault == "key":
        member["stores"]["metadata"] = "metadata-0"
    elif fault == "audit":
        rows[1]["object_id"] = "f" * 32
    elif fault in ("index_format", "required_wal_cipher"):
        rows[1][fault] = "graph" if fault == "index_format" else "unknown"
    elif fault == "partial_policy":
        del rows[1]["index_format"]
    elif fault == "payload":
        final["payload_generation_sha256"] = "0" * 64
    elif fault == "empty_payload":
        plan = json.loads(docs["plan"])
        plan["payload_generation_sha256"] = hashlib.sha256(b"").hexdigest()
        final.update(payload_generation_sha256=plan["payload_generation_sha256"])
        docs["plan"] = json.dumps(plan).encode()
        pin["plan_sha256"] = hashlib.sha256(docs["plan"]).hexdigest()
        final["plan_sha256"] = pin["plan_sha256"]
    elif fault == "group":
        final["agent_group"] = 901
    elif fault == "missing":
        del member["stores"]["wal"]
    elif fault == "marker":
        copies[2]["sha256"] = "f" * 64
    elif fault == "current_key":
        rows[3]["wrapping_key_id"] = "metadata-1"
    elif fault == "current_owner":
        copies[3]["owner"] = copies[1]["owner"]
    elif fault == "swapped":
        member["stores"] = {"metadata": "wal-1", "wal": "metadata-1"}
    elif fault == "node":
        member["voter"] = "3"
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])
    )

    def check():
        _, rotations = fleet.reconcile(
            entry, copies, dict(copies=rows), docs.__getitem__
        )
        assert rotations["metadata", 2].predecessors == {"wal-0", "metadata-0"}
        fleet.require_live_roster(rotations, [member])

    if fault:
        with pytest.raises(ValueError):
            check()
    else:
        check()


@pytest.mark.parametrize("old", ["wal-0", "metadata-0"])
def test_manifest_needs_independent_cold_receipts_for_each_predecessor(
    rotated_catalog, old
):
    from datetime import datetime, timedelta, UTC
    import verify_key_retirement_evidence as evidence

    root, copies, rows, member, pin, docs, final = rotated_catalog

    def save(name, doc):
        raw = json.dumps(doc).encode()
        (root.parent / name).write_bytes(raw)
        return hashlib.sha256(raw).hexdigest()

    (root.parent / "plan").write_bytes(docs["plan"])
    pin["completion_sha256"] = save("completion", final)
    now = datetime.now(UTC)

    def stamp(offset):
        return (now + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%SZ")

    inv = save("inventory", dict(version=1, copies=copies))
    opened = {}
    for copy, row in zip(copies, rows, strict=True):
        row.update(
            format=copy["format"],
            expected_sha256=copy["sha256"],
            envelope_cipher="aes256-gcm",
            status="verified_other_key",
        )
        if copy["format"] != "directory_key":
            continue
        opened[row["ref"]] = dict(
            store_id=row["object_id"],
            envelope_sha256=copy["sha256"],
            wrapping_key_id=row["wrapping_key_id"],
        )
    audit = dict(
        audit=evidence.LOCAL,
        started_at=stamp(-20),
        completed_at=stamp(-10),
        status=evidence.CLEAR,
        inventory_sha256=inv,
        retiring_keys=[old],
        retiring_archive_ciphers=[],
        copies=rows,
        directory_envelope_coverage=[
            dict(
                path=str(root),
                status="verified",
                envelope_count=2,
                metadata_wal_refs=sorted(
                    item["ref"] for item in copies if "kind" in item
                ),
            )
        ],
    )
    scope = dict(
        id="local",
        audit=evidence.LOCAL,
        scope=dict(repository_roots=[], directory_envelope_roots=[str(root)]),
        inventory="inventory",
        inventory_sha256=inv,
        report="audit",
        report_sha256=save("audit", audit),
        retiring_keys=[old],
        retiring_archive_ciphers=[],
        key_dependency_version=1,
        voter_rotations=[pin],
    )
    plan = dict(
        version=3,
        not_before=stamp(-60),
        valid_until=stamp(60),
        require_audit_pins=True,
        fleet_retiring_keys=[old],
        scopes=[scope],
    )

    def check():
        save("fleet", plan)
        return evidence.reconcile(
            root.parent / "fleet", lambda: now, dependency_manifest=True
        )

    blocked = check()
    assert not blocked["fleet"]["unverified_scopes"], blocked["scopes"]
    assert "cold voter recovery" in blocked["fleet"]["voter_recovery"]["reason"], (
        blocked
    )
    member.update(cluster="fixture", rollout="rotation", scope_id="local")
    cold = dict(
        member,
        stores=opened,
        cold_reopen=True,
        local_read=True,
        quorum_healthy=True,
        recovered_at=stamp(-5),
        inventory_sha256=inv,
    )
    recovery = dict(
        roster=[member],
        path="cold",
        sha256=save("cold", dict(version=1, voters=[cold])),
    )
    plan.update(version=4, voter_recovery=recovery)
    verified = check()
    assert verified["status"] == evidence.CLEAR, verified
    resources = verified["dependency_manifest"]["scopes"][0]["resources"]
    assert len(resources) == 10
    for row in resources:
        if row["resource"]["format"] != "directory_key":
            continue
        assert row["voter_recovery"]["rotation_plan_sha256"] == pin["plan_sha256"]
    recovery["verify_mounted_files"] = True
    mounted = check()
    assert mounted["status"] == evidence.CLEAR, mounted
    assert (
        mounted["fleet"]["voter_recovery"]["mounted_files"]["verified_local_envelopes"]
        == 2
    )
    unexpected = root / "wal/wal/replay-main.segments"
    unexpected.write_bytes(b"unlisted")
    assert check()["status"] == evidence.UNVERIFIED
    unexpected.unlink()
    assert check()["status"] == evidence.CLEAR
    # A retained clone can have byte-identical envelopes and the same owner.
    # It cannot establish in-place recovery of the approved live disk.
    for i, directory in enumerate(
        (root, root / "wal", root / "metadata/metadata-apply-store")
    ):
        original = root.parent / f"original-{i}"
        directory.rename(original)
        shutil.copytree(original, directory)
        changed = check()
        assert changed["status"] == evidence.UNVERIFIED, changed
        assert (
            "mounted metadata directories"
            in changed["fleet"]["voter_recovery"]["reason"]
        )
        assert "dependency_manifest" not in changed
        directory.rename(root.parent / f"clone-{i}")
        original.rename(directory)
    assert check()["status"] == evidence.CLEAR
    cold["local_read"] = False
    recovery["sha256"] = save("cold", dict(version=1, voters=[cold]))
    assert check()["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize("control", ["wal.protection", "wal/index"])
@pytest.mark.parametrize("fault", ["missing", "short", "unauthenticated"])
def test_both_metadata_controls_required_before_any_write(
    voter, monkeypatch, control, fault
):
    root, command, approved = voter
    path = root / "metadata/metadata-apply-store" / control
    if fault == "missing":
        path.unlink()
    elif fault == "short":
        path.write_bytes(b"short")
    else:
        from recovery import envelope_rotation

        original = envelope_rotation.verify_directory_control

        def reject(binary, source, *args, **options):
            if source == path:
                raise ValueError("unauthenticated control")
            original(binary, source, *args, **options)

        monkeypatch.setattr(envelope_rotation, "verify_directory_control", reject)
    with pytest.raises((ValueError, FileNotFoundError)):
        rotate.run(command)
    with pytest.raises(ValueError):
        rotate.run([*approved, "--advance"])


@pytest.mark.parametrize(
    "kind", ["wal_current", "wal_protection", "wal_checkpoint", "wal_replay"]
)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing",
        "duplicate",
        "different-profile",
        "missing-evidence",
        "wrong-envelope-count",
        "uncovered-root",
        "other-envelope",
        "different-store",
    ],
)
def test_strict_metadata_inventory_replays_control_coverage_without_rotation(
    rotated_catalog, kind, fault
):
    import verify_key_retirement_evidence as evidence

    root, copies, rows, _, _, _, _ = rotated_catalog
    target = next(i for i, item in enumerate(copies) if item.get("kind") == kind)
    for copy, row in zip(copies, rows, strict=True):
        row.update(
            format=copy["format"],
            expected_sha256=copy["sha256"],
            envelope_cipher="aes256-gcm",
            status="verified_other_key",
        )
    audited = sorted(item["ref"] for item in copies if "kind" in item)
    if fault == "missing":
        del copies[target], rows[target]
    elif fault == "duplicate":
        copies.append(dict(copies[target], ref="duplicate"))
        rows.append(dict(rows[target], ref="duplicate"))
    elif fault == "different-profile":
        copies[target]["recovery_profile"] = rows[target]["recovery_profile"] = (
            "another"
        )
    elif fault == "other-envelope":
        copies[target]["envelope"] = copies[1]["path"]
    elif fault == "different-store":
        rows[target]["object_id"] = rows[1]["object_id"]
    raw = json.dumps(dict(version=1, copies=copies)).encode()
    entry = dict(
        audit=evidence.LOCAL,
        scope=dict(directory_envelope_roots=[str(root)], repository_roots=[]),
        inventory=root.parent / "inventory",
        inventory_sha256=hashlib.sha256(raw).hexdigest(),
        key_dependency_version=1,
    )
    report = dict(
        copies=rows,
        directory_envelope_coverage=[
            dict(
                path=str(root),
                status="verified",
                envelope_count=2,
                metadata_wal_refs=audited,
            )
        ],
    )
    if fault == "wrong-envelope-count":
        report["directory_envelope_coverage"][0]["envelope_count"] = 1
    elif fault == "uncovered-root":
        report["directory_envelope_coverage"] = []
    elif fault == "missing-evidence":
        report["directory_envelope_coverage"][0]["metadata_wal_refs"].remove(
            copies[target]["ref"]
        )
    if fault:
        with pytest.raises(ValueError):
            evidence.match_inventory(entry, report, raw)
    else:
        evidence.match_inventory(entry, report, raw)


def test_approved_rotation_rejects_null_predecessor(voter):
    root, _, approved = voter
    plan = root.parent / "plan"
    spec = json.loads(plan.read_bytes())
    spec["stores"]["wal"] = None
    plan.write_text(json.dumps(spec))
    approved[-1] = hashlib.sha256(plan.read_bytes()).hexdigest()
    with pytest.raises(InvalidRotation, match="changed metadata plan"):
        rotate.run([*approved, "--advance"])


def test_successful_command_without_replacement_cannot_advance(voter, monkeypatch):
    _, _, approved = voter
    monkeypatch.setattr(rotate, "rewrap", lambda *args: None)
    with pytest.raises(InvalidRotation, match="left predecessor"):
        rotate.run([*approved, "--advance"])
    assert rotate.run(approved)["pending"] == ["wal", "metadata"]


@pytest.mark.parametrize(
    "generation", [None, "00" * 16, "AB" * 16, "ab" * 15, "cd" * 16]
)
def test_rebuilt_catalog_requires_explicit_generation(voter, generation):
    root, command, _ = voter
    marker = root / "quepaxa-generation.v1"
    marker.write_text("ab" * 16)
    args = [] if generation is None else ["--voter-generation", generation]
    with pytest.raises(ValueError, match="generation"):
        rotate.run(command + args)


def test_rotation_binds_voter_generation_across_resume(voter):
    root, command, _ = voter
    marker = root / "quepaxa-generation.v1"
    expected = "bc" * 16
    args = command + ["--voter-generation", expected]
    with pytest.raises(ValueError, match="generation"):
        rotate.run(args)
    marker.write_text(expected)
    doc = rotate.run(args)
    assert doc["voter_generation"] == expected
    plan = root.parent / "replacement"
    plan.write_text(json.dumps(doc))
    approved = args + [
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
    ]
    assert rotate.run(approved)["pending"] == ["wal", "metadata"]
    marker.write_text("ef" * 16)
    with pytest.raises(ValueError, match="generation"):
        rotate.run([*approved, "--advance"])


def test_fleet_rechecks_rotated_catalog_generation_on_mount(rotated_catalog):
    from recovery import voter_rotation as fleet
    from recovery.evidence import file_generation

    root, copies, rows, _, pin, docs, final = rotated_catalog
    generation = "bc" * 16
    plan = json.loads(docs["plan"])
    plan["voter_generation"] = final["voter_generation"] = generation
    docs["plan"] = json.dumps(plan).encode()
    final["plan_sha256"] = pin["plan_sha256"] = hashlib.sha256(docs["plan"]).hexdigest()
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    bindings = fleet.RotationBindings()
    _, rotations = fleet.reconcile(
        dict(voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])),
        copies,
        dict(copies=rows),
        docs.__getitem__,
        bindings=bindings,
    )
    assert bindings.catalog_generations == {plan["incarnation"]: generation}
    paths = [root, root / "wal", root / "metadata/metadata-apply-store"]
    marker = root / "quepaxa-generation.v1"

    def verify():
        observed = {p: file_generation(p.lstat()) for p in paths}
        if marker.exists():
            observed[marker] = file_generation(marker.lstat())
        fleet.check_rotation_mounts(rotations, observed)

    with pytest.raises(ValueError, match="generation"):
        verify()
    marker.write_text(generation)
    verify()
    marker.write_text("cd" * 16)
    with pytest.raises(ValueError, match="generation"):
        verify()
    scopes = {"a": bindings}
    for name, value in (("b", generation), ("c", None), ("d", "cd" * 16)):
        scopes[name] = fleet.RotationBindings(
            catalog_generations={plan["incarnation"]: value}
        )
    assert fleet.conflicting_scopes(scopes) == set(scopes)


@pytest.mark.parametrize("voter", ["raft"], indirect=True)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "backend",
        "owner",
        "store",
        "pending",
        "ring",
        "node",
        "control",
        "generation",
    ],
)
def test_raft_catalog_fleet_reconciles_one_ring_and_two_owners(rotated_catalog, fault):
    from recovery import voter_rotation as fleet

    root, copies, rows, member, pin, docs, final = rotated_catalog
    plan = json.loads(docs["plan"])
    member["cluster"] = plan["incarnation"]
    if fault == "backend":
        plan["backend"] = "quepaxa"
    elif fault == "owner":
        copies[1]["owner"] = copies[0]["owner"]
    elif fault == "store":
        del member["stores"]["apply"]
    elif fault == "pending":
        final["pending"] = ["apply"]
    elif fault == "ring":
        plan["rings"]["wal"] = plan["rings"]["metadata"]
        final["rings"] = plan["rings"]
    elif fault == "node":
        member["voter"] = "1"
    elif fault == "control":
        copies[2]["sha256"] = "f" * 64
    elif fault == "generation":
        plan["voter_generation"] = final["voter_generation"] = "12" * 16
    docs["plan"] = json.dumps(plan).encode()
    final["plan_sha256"] = pin["plan_sha256"] = hashlib.sha256(docs["plan"]).hexdigest()
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])
    )

    def check():
        bindings = fleet.RotationBindings()
        summary, rotations = fleet.reconcile(
            entry, copies, dict(copies=rows), docs.__getitem__, bindings=bindings
        )
        assert summary[0]["backend"] == "raft"
        other = fleet.RotationBindings(
            catalog_backends={plan["incarnation"]: "quepaxa"}
        )
        assert fleet.conflicting_scopes({"new": bindings, "other": other}) == {
            "new",
            "other",
        }
        assert rotations["metadata", 2].predecessors == {"metadata-0"}
        if fault is None:
            with pytest.raises(ValueError, match="approved cluster"):
                fleet.require_live_roster(rotations, [dict(member, cluster="ac" * 16)])
        fleet.require_live_roster(rotations, [member])

    if fault:
        with pytest.raises(ValueError):
            check()
    else:
        check()


@pytest.mark.parametrize("voter", ["raft"], indirect=True)
def test_raft_catalog_rejects_quepaxa_options_and_changed_payload(voter):
    root, command, approved = voter
    assert rotate.run(approved)["pending"] == ["wal", "apply"]
    for args in (
        ["--wal", "old", "new"],
        ["--agent-group", "42"],
        ["--voter-generation", "1"],
    ):
        with pytest.raises(InvalidRotation):
            rotate.run(command + args)
    (root / "metadata-apply-store/payload").write_bytes(b"changed")
    with pytest.raises(InvalidRotation, match="changed metadata plan"):
        rotate.run(approved + ["--advance"])


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_metadata_runtime_excludes_planning_and_writes(voter):
    import fcntl

    root, command, approved = voter
    locks = [root.with_name(root.name + ".metadata-runtime.lock")]
    if "--backend" not in command:
        locks.append(root / "quepaxa-replica.lock")
    for lock in locks:
        with lock.open("rb") as f:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for args in (command, approved + ["--advance"]):
                with pytest.raises(InvalidRotation, match="still open"):
                    rotate.run(args)
    assert rotate.run(approved)["pending"]


def test_metadata_runtime_lock_replacement_blocks_rewrap(voter, monkeypatch):
    root, _, approved = voter
    from recovery import stopped_rotation

    verify = stopped_rotation.inspect_rotation
    lock = root.with_name(root.name + ".metadata-runtime.lock")

    def swap(*args, **kwargs):
        result = verify(*args, **kwargs)
        lock.rename(root.parent / "prior.lock")
        lock.touch()
        return result

    monkeypatch.setattr(stopped_rotation, "inspect_rotation", swap)
    with pytest.raises(InvalidRotation, match="lock changed"):
        rotate.run(approved + ["--advance"])


@pytest.fixture
def auth_voter(voter, monkeypatch, request):
    from recovery import envelope_rotation as envelopes

    root, args, _ = voter
    raft = "raft" in args
    targets = (
        rotate.raft_catalog_stores(2)
        if raft
        else {t.role: t for t in rotate.catalog_targets(2, ("ab" * 16).encode().hex())}
    )
    auth = root.parent / "separate-disk" / "metadata" / "auth"
    shutil.copytree(root / targets["wal"].path, auth)
    identity = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex("34" * 16)
    (auth / "root_identity.checkpoint").write_bytes(
        identity + zlib.crc32(identity).to_bytes(4, "little")
    )
    args = [*args, "--auth-root", str(auth)]
    role = getattr(request, "param", "metadata")
    if role == "auth":
        args.append("--auth")
        for i in range(2):
            ring = root.parent / f"auth-{i}"
            ring.write_text(
                json.dumps(
                    dict(active=ring.name, keys=[dict(id=ring.name, key=f"8{i}" * 32)])
                )
            )
            ring.chmod(0o600)
            args.append(str(ring))
    (auth / "directory.key").write_text(role)
    writes = []
    audits = []

    def verify(binary, path, owner, ring, allowed, *, deadline=None, memory_bytes=None):
        assert deadline is None
        active = (path / "directory.key").read_text()
        key = active if active.endswith("-1") else active + "-0"
        assert ring.name == key and key in allowed
        return _receipt(
            owner,
            key,
            hashlib.sha256(owner.encode()).hexdigest()[:32],
            hashlib.sha256(active.encode()).hexdigest(),
        )

    def run(argv, **_):
        _, _, command, path, *rest = argv
        if command == "verify-auth-store":
            assert path == auth
            (ring,) = rest
            audits.append(ring.name)
            owner = "antfly/auth-store/v1/" + "34" * 16
            return subprocess.CompletedProcess(
                argv,
                0,
                json.dumps(
                    dict(
                        version=1,
                        owner=owner,
                        directory=verify(None, auth, owner, ring, [ring.name]),
                        user_records=3,
                        policy_records=2,
                    )
                ).encode(),
            )
        assert command == "verify-directory-key" and path.read_text().endswith("-1")
        assert rest[-1].name.endswith("-0")
        return subprocess.CompletedProcess(
            argv, 1, b"", b"antfly storage: failed (error.Unavailable)"
        )

    def write(binary, path, owner, source, successor):
        assert path not in writes
        writes.append(path)
        staged = path / "next.key"
        staged.write_text(successor.name)
        staged.replace(path / "directory.key")

    def manifest(
        binary,
        source,
        envelope,
        owner,
        ring,
        kind,
        digest,
        envelope_digest,
        *,
        deadline=None,
        memory_bytes=None,
    ):
        assert deadline is None
        active = envelope.read_text()
        assert ring.name == (active if active.endswith("-1") else active + "-0")
        assert hashlib.sha256(source.read_bytes()).hexdigest() == digest
        assert hashlib.sha256(envelope.read_bytes()).hexdigest() == envelope_digest

    monkeypatch.setattr(envelopes, "verify", verify)
    monkeypatch.setattr(envelopes, "verify_directory_control", manifest)
    # Verification reports use the same bounded reader as the shared controller.
    monkeypatch.setattr(
        "recovery.native._bounded_report",
        lambda command, **options: subprocess.run(command, **options),
    )
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(rotate, "rewrap", write)
    plan = rotate.run(args)
    targets["auth"] = rotate.AuthMount.parse(plan["auth"], root).target()
    document = root.parent / "auth-plan"
    document.write_text(json.dumps(plan))
    approved = [
        *args,
        "--plan",
        str(document),
        "--expect-plan-sha256",
        hashlib.sha256(document.read_bytes()).hexdigest(),
    ]
    return root, auth, approved, targets, plan, writes, audits


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
@pytest.mark.parametrize("auth_voter", ["metadata", "auth"], indirect=True)
def test_catalog_auth_advance_recover_and_reconcile(auth_voter, monkeypatch):
    from recovery import voter_rotation as fleet
    from recovery.retained_inventory import directory_envelope_members

    root, auth, approved, targets, plan, writes, audits = auth_voter
    advance = [*approved, "--advance"]
    labels = list(targets)
    assert rotate.run(approved)["pending"] == labels and not writes
    for i in range(2):
        assert rotate.run(advance)["pending"] == labels[i + 1 :]
        assert len(writes) == i + 1
    write = rotate.rewrap

    def interrupted(*args):
        write(*args)
        raise InterruptedError()

    monkeypatch.setattr(rotate, "rewrap", interrupted)
    with pytest.raises(InterruptedError):
        rotate.run(advance)
    final = rotate.run(advance)
    assert not final["pending"] and len(writes) == 3 and writes[-1] == auth
    assert final == rotate.run(approved)
    role = plan["auth"]["role"]
    assert audits[0] == role + "-0" and audits[-1] == role + "-1"

    _, copies, rows, member, pin, docs, final = _inventory(root, targets, plan, final)
    member["cluster"] = plan["incarnation"]
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    roots = [str(root), str(auth)]
    entry = dict(voter_rotations=[pin], scope=dict(directory_envelope_roots=roots))

    def check():
        return fleet.reconcile(entry, copies, dict(copies=rows), docs.__getitem__)

    summary, rotations = check()
    assert summary[0]["stores"] == 3
    fleet.require_live_roster(rotations, [member])
    observed = {}
    for path in (root, auth):
        observed.update(directory_envelope_members(path, track_payloads=True)[2])
    fleet.check_rotation_mounts(rotations, observed)
    del observed[auth / "root_identity.checkpoint"]
    with pytest.raises(ValueError, match="checkpoint"):
        fleet.check_rotation_mounts(rotations, observed)
    del member["stores"]["auth"]
    with pytest.raises(ValueError, match="metadata recovery"):
        fleet.require_live_roster(rotations, [member])
    roots.pop()
    with pytest.raises(ValueError, match="coverage"):
        check()


@pytest.mark.parametrize(
    "fault",
    [
        "extra",
        "moved",
        "payload",
        "identity",
        "owner",
        "omitted",
        "agent",
        "stage",
        "publication",
    ],
)
def test_auth_root_fails_before_catalog_rewrap(auth_voter, fault, monkeypatch):
    root, auth, approved, _, plan, writes, _ = auth_voter
    if fault == "extra":
        (auth / "nested").mkdir()
        (auth / "nested/directory.key").write_bytes(b"extra")
    elif fault == "moved":
        old = auth.rename(auth.with_name("old"))
        shutil.copytree(old, auth)
    elif fault == "payload":
        (auth / "payload").write_bytes(b"other")
    elif fault == "identity":
        (auth / "root_identity.checkpoint").write_bytes(b"invalid")
    elif fault == "owner":
        original = subprocess.run

        def mismatch(*args, **kwargs):
            result = original(*args, **kwargs)
            result.stdout = json.dumps(
                dict(json.loads(result.stdout), owner="other")
            ).encode()
            return result

        monkeypatch.setattr(subprocess, "run", mismatch)
    elif fault == "stage":
        auth.with_name("auth.restore-stage-1-2").mkdir()
    elif fault == "publication":
        (auth / ".antfly-generation-publication-v2").touch()
    elif fault == "omitted":
        i = approved.index("--auth-root")
        del approved[i : i + 2]
    else:
        approved.extend(["--agent-group", "7"])
    with pytest.raises(ValueError):
        rotate.run([*approved, "--advance"])
    assert not writes


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_auth_inventory_follows_declared_live_and_retained_catalog_disks(auth_voter):
    import collect_raft_catalog_inventory as raft
    import collect_quepaxa_catalog_inventory as quepaxa

    root, auth, _, targets, plan, _, _ = auth_voter
    old = shutil.copytree(root, root.parent / "old-voter")
    old_auth = shutil.copytree(auth, root.parent / "old-auth")
    (old_auth / "directory.key").write_bytes(b"older")
    bindings = [(root, auth, "live-auth"), (old, old_auth, "retained-auth")]
    envelopes = {}
    for disk, credentials, use in ((root, auth, "live"), (old, old_auth, "retained")):
        for name, target in targets.items():
            path = (
                credentials if name == "auth" else disk / target.path
            ) / "directory.key"
            envelopes[str(path)] = dict(
                owner=target.owner,
                use=use,
                sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            )
    register = root.parent / "register"
    register.write_text(json.dumps(dict(version=1, envelopes=envelopes)))
    pin = register, hashlib.sha256(register.read_bytes()).hexdigest()

    def collect(pairs):
        kwargs = dict(auth_roots=pairs, replica_envelopes_pin=pin)
        if plan.get("backend") == "raft":
            return raft.collect(
                [2], [("2", root, "new")], [("2", old, "old")], **kwargs
            )
        return quepaxa.collect(
            plan["incarnation"],
            [2],
            [("2", root, "new", "new")],
            [("2", old, "old", "old")],
            **kwargs,
        )

    copies = collect(bindings)["copies"]
    auth_rows = [c for c in copies if c["owner"] == targets["auth"].owner]
    assert [
        c["recovery_profile"] for c in auth_rows if c["format"] == "directory_key"
    ] == ["live-auth", "retained-auth"]
    assert {c["kind"] for c in auth_rows if "kind" in c} == {
        "wal_protection",
        "wal_current",
        "wal_checkpoint",
        "wal_replay",
    }
    with pytest.raises(ValueError, match="missing from inventory"):
        collect(bindings[:1])
    with pytest.raises(ValueError, match="independent registration"):
        collect([(root, old_auth, "live-auth"), (old, auth, "retained-auth")])
    with pytest.raises(ValueError, match="overlapping"):
        collect([(root, root, "live-auth")])
    with pytest.raises(ValueError, match="without a declared"):
        collect([*bindings, (root.parent / "other", auth, "live-auth")])


def _auth_probe(monkeypatch, auth, *, error="Unavailable"):
    delegate = subprocess.run
    tested = []

    def run(command, **kwargs):
        if command[2:4] != ["verify-directory-key", auth / "directory.key"]:
            return delegate(command, **kwargs)
        assert command[4] == "antfly/auth-store/v1/" + "34" * 16
        key = command[5].name
        tested.append(key)
        current = (auth / "directory.key").read_text()
        if key == current or key == current + "-0":
            return subprocess.CompletedProcess(command, 0, b"{}", b"")
        return subprocess.CompletedProcess(
            command, 1, b"", f"antfly storage: failed (error.{error})".encode()
        )

    monkeypatch.setattr(subprocess, "run", run)
    return tested


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
@pytest.mark.parametrize("active", ["metadata", "metadata-1"])
def test_untracked_auth_blocks_both_metadata_generations(
    auth_voter, monkeypatch, active
):
    root, auth, args, _, _, writes, _ = auth_voter
    command = args[: args.index("--auth-root")]
    (auth / "directory.key").write_text(active)
    tested = _auth_probe(monkeypatch, auth)
    with pytest.raises(InvalidRotation, match="--auth-root"):
        rotate.run([*command, "--independent-auth-root", str(auth)])
    command[command.index("--root") + 1] = str(root.rename(auth.with_name("replicas")))
    with pytest.raises(InvalidRotation, match="--auth-root"):
        rotate.run(command)
    assert not writes
    assert tested[-1] == ("metadata-0" if active == "metadata" else active)


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_default_auth_appears_during_resume(auth_voter, monkeypatch):
    root, auth, args, _, _, writes, _ = auth_voter
    command = args[: args.index("--auth-root")]
    directory = root.parent / "metadata"
    directory.mkdir()
    command[command.index("--root") + 1] = str(root.rename(directory / "replicas"))
    # The runtime creates this empty directory even with authentication disabled.
    disabled = directory / "auth"
    disabled.mkdir()
    plan = rotate.run(command)
    assert "auth" not in plan
    approved = directory / "plan"
    approved.write_text(json.dumps(plan))
    command.extend(
        [
            "--plan",
            str(approved),
            "--expect-plan-sha256",
            hashlib.sha256(approved.read_bytes()).hexdigest(),
            "--advance",
        ]
    )
    assert len(rotate.run(command)["pending"]) == 1
    shutil.copytree(auth, disabled, dirs_exist_ok=True)
    _auth_probe(monkeypatch, disabled)
    with pytest.raises(InvalidRotation, match="--auth-root"):
        rotate.run(command)
    assert len(writes) == 1


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_default_auth_must_stay_absent_after_collection(auth_voter):
    from recovery import voter_rotation as fleet
    from recovery.retained_inventory import directory_envelope_members

    root, auth, args, targets, _, _, _ = auth_voter
    directory = root.parent / "metadata"
    directory.mkdir()
    root = root.rename(directory / "replicas")
    command = args[: args.index("--auth-root")]
    command[command.index("--root") + 1] = str(root)
    plan = rotate.run(command)
    approved = directory / "plan"
    approved.write_text(json.dumps(plan))
    command.extend(
        [
            "--plan",
            str(approved),
            "--expect-plan-sha256",
            hashlib.sha256(approved.read_bytes()).hexdigest(),
            "--advance",
        ]
    )
    rotate.run(command)
    final = rotate.run(command)
    del targets["auth"]
    _, copies, rows, _, pin, docs, _ = _inventory(root, targets, plan, final)
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])
    )
    _, rotations = fleet.reconcile(entry, copies, dict(copies=rows), docs.__getitem__)
    observed = directory_envelope_members(root, track_payloads=True)[2]
    fleet.check_rotation_mounts(rotations, observed)
    shutil.copytree(auth, directory / "auth")
    with pytest.raises(ValueError, match="mounted catalog auth"):
        fleet.check_rotation_mounts(rotations, observed)


@pytest.mark.parametrize("auth_voter", ["auth"], indirect=True)
def test_independent_auth_requires_exact_denial(auth_voter, monkeypatch):
    from recovery.evidence import VerificationError

    root, auth, args, _, _, writes, _ = auth_voter
    _auth_probe(monkeypatch, auth, error="CorruptInput")
    with pytest.raises(VerificationError, match="rejection diagnostic"):
        rotate.run(
            [*args[: args.index("--auth-root")], "--independent-auth-root", str(auth)]
        )
    assert not writes


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
@pytest.mark.parametrize("auth_voter", ["auth"], indirect=True)
@pytest.mark.parametrize("custom", [True, False])
def test_independent_auth_needs_positive_recovery(auth_voter, monkeypatch, custom):
    from recovery import voter_rotation as fleet

    root, auth, args, targets, _, writes, audits = auth_voter
    probes = _auth_probe(monkeypatch, auth)
    command = args[: args.index("--auth-root")]
    if custom:
        command.extend(["--independent-auth-root", str(auth)])
    else:
        root = root.rename(auth.with_name("replicas"))
        command[command.index("--root") + 1] = str(root)
    audits.clear()
    plan = rotate.run(command)
    assert probes == ["metadata-0", "metadata-1"]
    assert plan["auth"]["role"] == "auth" and "auth" not in plan["rings"]
    assert plan["independent_auth_sha256"] == hashlib.sha256(b"auth").hexdigest()
    approved = root.parent / "independent-plan"
    approved.write_text(json.dumps(plan))
    command.extend(
        [
            "--plan",
            str(approved),
            "--expect-plan-sha256",
            hashlib.sha256(approved.read_bytes()).hexdigest(),
        ]
    )
    assert len(rotate.run(command + ["--advance"])["pending"]) == 1
    final = rotate.run(command + ["--advance"])
    assert not final["pending"] and final == rotate.run(command)
    assert not audits and auth not in writes and len(writes) == 2
    auth_row = _receipt(
        plan["auth"]["owner"], "auth-0", "ef" * 16, plan["independent_auth_sha256"]
    )
    audited = dict(final, stores=dict(final["stores"], auth=auth_row))
    _, copies, rows, member, pin, docs, _ = _inventory(root, targets, plan, audited)
    key = next(copy for copy in copies if copy["ref"] == "auth")
    row = next(receipt for receipt in rows if receipt["ref"] == "auth")
    row.update(
        expected_sha256=key["sha256"],
        envelope_cipher="aes256-gcm",
        status="verified_other_key",
    )
    member["cluster"] = plan["incarnation"]
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin],
        scope=dict(directory_envelope_roots=[str(root), str(auth)]),
    )

    def check():
        return fleet.reconcile(entry, copies, dict(copies=rows), docs.__getitem__)

    summary, rotations = check()
    assert summary[0]["stores"] == 2
    assert "auth" not in rotations["metadata", 2].refs
    fleet.require_live_roster(rotations, [member])
    del member["stores"]["auth"]
    with pytest.raises(ValueError, match="metadata recovery"):
        fleet.require_live_roster(rotations, [member])
    row["status"] = "unverified"
    with pytest.raises(ValueError, match="auth receipt"):
        check()
    row["status"] = "verified_other_key"
    key["sha256"] = "ea" * 32
    with pytest.raises(ValueError, match="auth envelope"):
        check()


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_auth_inventory_finds_default_unreported_roots(auth_voter, capsys):
    import collect_raft_catalog_inventory as raft
    import collect_quepaxa_catalog_inventory as quepaxa
    import verify_retained_backup_keys as retained

    root, auth, _, _, plan, _, _ = auth_voter
    root = root.rename(auth.with_name("replicas"))

    def collect(auth_roots):
        if plan.get("backend") == "raft":
            return raft.collect([2], [("2", root, "metadata")], auth_roots=auth_roots)
        return quepaxa.collect(
            plan["incarnation"],
            [2],
            [("2", root, "wal", "metadata")],
            auth_roots=auth_roots,
        )

    with pytest.raises(ValueError, match="--auth-root"):
        collect([])
    manifest = collect([(root, auth, "metadata")])
    manifest["copies"] = [
        c for c in manifest["copies"] if not c["ref"].startswith("voter-0/node-2/auth")
    ]
    inventory = auth.parent / "inventory.json"
    inventory.write_text(json.dumps(manifest))
    assert (
        retained.main(
            [
                str(inventory),
                "--retiring-key",
                "metadata-0",
                "--require-key-descriptors",
            ]
        )
        == 2
    )
    assert "--auth-root" in capsys.readouterr().err


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_stopped_catalog_rejects_budget_before_the_first_writer(voter):
    _, _, approved = voter
    with pytest.raises(ValueError, match="rotation exceeds byte limit"):
        rotate.run([*approved, "--advance", "--max-bytes", "1"])


def _select_catalog(voter, monkeypatch, *, installed=False):
    """Use the real selector and native receipt validators with an offline CLI stub."""
    from fixtures.quepaxa_catalog import selected_catalog
    from recovery.quepaxa import CATALOG_APP, CATALOG_GROUP

    root, command, _ = voter
    incarnation = ("ab" * 16).encode().hex()
    roster = [1, 2, 3, 4, 5] if installed else [1, 2, 3]
    command = [*command, "--catalog-voters", *map(str, roster)]
    key = "metadata-1" if installed else "metadata-0"
    voter_generation = "de" * 16 if installed else None
    if installed:
        command += [
            "--catalog-keyring",
            str(root.parent / key),
            "--voter-generation",
            voter_generation,
        ]
    package, native = selected_catalog(
        root, 2, roster, key, installed=installed, voter_generation=voter_generation
    )

    def report(args, timeout):
        assert args[1:8] == [
            "storage",
            "verify-quepaxa-compaction",
            root,
            incarnation,
            str(CATALOG_APP),
            str(CATALOG_GROUP),
            "1",
        ]
        options = dict(zip(args[8::2], args[9::2], strict=True))
        assert options["--catalog-node"] == "2"
        assert options["--catalog-voters"] == ",".join(map(str, roster))
        assert options.get("--voter-generation") == voter_generation
        assert options["--catalog-keyring"] == str(root.parent / key)
        assert timeout > 0
        if "--max-input-bytes" in options:
            assert int(options["--max-input-bytes"]) == 1048576
        return native.copy()

    monkeypatch.setattr(rotate, "native_report", report)
    return command, package, native["catalog_snapshot"]


@pytest.mark.parametrize("installed", [False, True])
def test_catalog_rotation_preserves_selected_snapshot_and_requires_its_restart_key(
    voter, monkeypatch, installed
):
    from recovery import voter_rotation as fleet
    from recovery.retained_inventory import directory_envelope_members

    command, package, receipt = _select_catalog(voter, monkeypatch, installed=installed)
    root = voter[0]
    plan = rotate.run(command + ["--max-bytes", "1048576"])
    name = str((package.parent / "wal").relative_to(root))
    assert plan["compactions"].keys() == {name}
    audit = plan["compactions"][name]
    assert audit["quepaxa_catalog_snapshot"] == receipt
    assert audit["quepaxa_generation"]["catalog_install"] is installed
    assert "transfer_scope" not in audit["quepaxa_generation"]
    assert "catalog_keyring" not in plan
    approved = root.parent / "selected-plan"
    approved.write_text(json.dumps(plan))
    resume = command + [
        "--plan",
        str(approved),
        "--expect-plan-sha256",
        hashlib.sha256(approved.read_bytes()).hexdigest(),
    ]
    assert rotate.run(resume)["pending"] == ["wal", "metadata"]
    _, copies, rows, member, pin, docs, final = _rotated_catalog(root, plan)
    docs["completion"] = json.dumps(final).encode()
    pin["completion_sha256"] = hashlib.sha256(docs["completion"]).hexdigest()
    entry = dict(
        voter_rotations=[pin], scope=dict(directory_envelope_roots=[str(root)])
    )
    wal = next(c for c in copies if c["ref"] == "wal")
    wal.update({k: audit[k] for k in ("quepaxa_generation", "quepaxa_package_sha256")})
    row = next(r for r in rows if r["ref"] == "wal")
    row.update(audit)

    def check():
        return fleet.reconcile(entry, copies, dict(copies=rows), docs.__getitem__)

    summaries, rotations = check()
    assert summaries[0]["catalog_snapshot_key"] == receipt["wrapping_key_id"]
    cluster = member["cluster"] = plan["incarnation"]
    keys = ["wal-1", receipt["wrapping_key_id"]]
    rolling = {cluster: {"keyrings": {"2": keys}}}
    fleet.require_live_roster(rotations, [member], rolling=rolling)
    keys.pop()
    with pytest.raises(ValueError, match="catalog snapshot dependency"):
        fleet.require_live_roster(rotations, [member], rolling=rolling)
    observed = directory_envelope_members(root, track_payloads=True)[2]
    fleet.check_rotation_mounts(rotations, observed)
    del observed[root / rotate.SELECTOR_NAME]
    with pytest.raises(ValueError, match="selector"):
        fleet.check_rotation_mounts(rotations, observed)
    row["quepaxa_catalog_snapshot"] = dict(receipt, digest="ef" * 32)
    with pytest.raises(ValueError, match="changed after rotation"):
        check()
    row.update(audit)
    wal["quepaxa_generation"] = dict(audit["quepaxa_generation"], catalog_node=3)
    with pytest.raises(ValueError, match="owner or path"):
        check()


@pytest.mark.parametrize(
    "fault",
    ["roster", "package", "missing", "receipt", "keyring", "budget", "orphan", "agent"],
)
def test_selected_catalog_rotation_refuses_drift_before_writer(
    voter, monkeypatch, fault
):
    root = voter[0]
    command, package, receipt = _select_catalog(voter, monkeypatch)
    plan = root.parent / "selected-plan"
    plan.write_text(json.dumps(rotate.run(command)))
    resume = command + [
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
        "--advance",
    ]
    if fault == "roster":
        resume = [*resume, "--node", "5"]
    elif fault == "package":
        package.write_bytes(package.read_bytes()[:-1] + b"x")
    elif fault == "missing":
        del resume[resume.index("--catalog-voters") : resume.index("--plan")]
    elif fault == "receipt":
        receipt["changed"] = True
    elif fault == "keyring":
        report = rotate.native_report

        def change(*args):
            result = report(*args)
            with (root.parent / "metadata-0").open("a") as f:
                f.write(" ")
            return result

        monkeypatch.setattr(rotate, "native_report", change)
    elif fault == "budget":
        resume += ["--max-bytes", "400"]
    elif fault == "orphan":
        (root / "wal").mkdir()
    else:
        resume.extend(["--agent-group", "901"])
    with pytest.raises(ValueError):
        rotate.run(resume)


@pytest.mark.parametrize("voter", ["raft", "quepaxa"], indirect=True)
def test_initial_catalog_rejects_irrelevant_or_invalid_selector_authority(voter):
    root, command, _ = voter
    roster = ["--catalog-voters", "1", "2", "3"]
    if "--backend" in command:
        with pytest.raises(ValueError):
            rotate.run(command + roster)
    else:
        assert rotate.run(command + roster) == rotate.run(command)
        for ids in (["1", "3", "4"], ["1", "3", "2"], ["2", "2", "3"], ["1", "2"]):
            with pytest.raises(ValueError):
                rotate.run(command + ["--catalog-voters", *ids])
    with pytest.raises(ValueError):
        rotate.run(command + ["--catalog-keyring", str(root.parent / "metadata-0")])


def test_selected_catalog_resumes_after_wal_rename_without_rewriting_snapshot(
    voter, auth_voter, monkeypatch
):
    root, auth, _, _, _, writes, _ = auth_voter
    args, package, _ = _select_catalog(voter, monkeypatch, installed=True)
    args += ["--auth-root", str(auth)]
    prior = package.read_bytes()
    plan = root.parent / "selected-auth-plan"
    plan.write_text(json.dumps(rotate.run(args)))
    advance = args + [
        "--plan",
        str(plan),
        "--expect-plan-sha256",
        hashlib.sha256(plan.read_bytes()).hexdigest(),
        "--advance",
    ]
    writer = rotate.rewrap

    def interrupted(*args):
        writer(*args)
        raise InterruptedError()

    with monkeypatch.context() as patch:
        patch.setattr(rotate, "rewrap", interrupted)
        with pytest.raises(InterruptedError):
            rotate.run(advance)
    assert writes == [package.parent / "wal"]
    assert rotate.run(advance[:-1])["pending"] == ["metadata", "auth"]
    assert rotate.run(advance)["pending"] == ["auth"]
    final = rotate.run(advance)
    assert final["pending"] == [] and final == rotate.run(advance)
    assert final["compactions"] == json.loads(plan.read_bytes())["compactions"]
    assert writes == [
        package.parent / "wal",
        root / "metadata/metadata-apply-store",
        auth,
    ]
    assert package.read_bytes() == prior
