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
import subprocess
import sys

import pytest

pytest.importorskip("cryptography")

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import kind_encrypted_volumes as volumes


def seal_bytes(key, path, data, identity):
    return volumes.seal(key, path, [data], identity)[:2]


def read_bytes(*args):
    with volumes.unseal(*args) as reader:
        return reader.read()


def capture_bytes(*args, **kwargs):
    return b"".join(volumes.capture_archive(*args, **kwargs))


@pytest.mark.parametrize(
    "change",
    [
        "cluster",
        "voter",
        "pvc",
        "path",
        "rotation",
        "binary",
        "placement",
        "ciphertext",
        "truncate",
        "key",
    ],
)
def test_reject_mismatched_physical_copy(tmp_path, change):
    path = tmp_path / "archive"
    cipher = AESGCM.generate_key(bit_length=256)
    from test_kind_recovery import fleet_report

    report = fleet_report()
    row = report["volumes"][3]
    args = ["ab" * 16, report, row]
    original = b"physical volume data"
    seal_bytes(cipher, path, original, volumes.volume_binding(*args))
    assert read_bytes(cipher, path, volumes.volume_binding(*args)) == original
    if change == "cluster":
        args[0] = "other"
    if change == "voter":
        row["voter"] = 5
    if change == "pvc":
        row["source_uid"] = "replaced"
    if change == "path":
        row["source_path_sha256"] = "ff" * 32
    if change == "rotation":
        report["rotation_restarts"][0]["rotation_receipts_sha256"] = "ca" * 32
    if change == "binary":
        report["binary_sha256"] = "de" * 32
    if change == "placement":
        report["placement_sha256"] = "ad" * 32
    if change == "ciphertext":
        blob = bytearray(path.read_bytes())
        blob[12] ^= 1
        path.write_bytes(blob)
    if change == "truncate":
        path.write_bytes(path.read_bytes()[:-1])
    if change == "key":
        cipher = AESGCM.generate_key(bit_length=256)
    with pytest.raises(InvalidTag):
        read_bytes(cipher, path, volumes.volume_binding(*args))


def capture_sources(drill):
    import zlib

    from recovery.kind_wal import InitialWals
    from test_kind_recovery import fleet_report

    report = fleet_report("kind-data-rotation")
    drill.incarnation = "ab" * 16
    drill.binary = report["binary_sha256"]
    drill.claims = {r["voter"]: r["pvc_uid"] for r in report["rotation_restarts"]}
    drill.groups = (report["group"],)
    drill.applications = {report["group"]: 17}
    for node in volumes.DATA:
        root = f"{node:032x}"
        drill.data_roots[node] = root
        raw = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(root)
        cursor = report["post_recovery_checkpoints"][str(node)][str(report["group"])]
        drill.wal_pins[node] = InitialWals(
            node,
            drill.incarnation.encode().hex(),
            raw + zlib.crc32(raw).to_bytes(4, "little"),
            ((report["group"], bytes.fromhex(cursor)),),
        )
    bindings = {n: (uid, f"pv-{n}") for n, uid in drill.claims.items()}
    for n, (uid, volume) in bindings.items():
        drill.volume_history[volume] = volumes.VolumeIdentity(
            n, uid, f"id-{n}", f"/disk/{n}"
        )
    return report, bindings


def test_capture_rechecks_rotation_before_stopping_voters(tmp_path, monkeypatch):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    report, _ = capture_sources(drill)
    monkeypatch.setattr(volumes, "run", lambda args: pytest.fail("changed fleet"))
    drill.claims[4] = "another"
    with pytest.raises(RuntimeError, match="sources differ"):
        drill.replace_volumes(tmp_path, report)


@pytest.mark.parametrize(
    "fault", ["empty", "tampered", "truncate", "uid", "volume", "conflict", "cut"]
)
def test_keep_all_claims_if_last_copy_fails(tmp_path, monkeypatch, fault):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    report, bindings = capture_sources(drill)
    commands = []

    def run(args):
        command = args[len(drill.kube) :]
        commands.append(command)
        if command[:2] == ["get", "pods"]:
            return json.dumps({"items": []})
        return ""

    monkeypatch.setattr(volumes, "run", run)
    deletions = []

    def archive(node):
        if node == 6:
            if fault == "empty":
                return
            if fault in ("tampered", "truncate"):
                path = tmp_path / "1"
                path.write_bytes(
                    b"x" * (path.stat().st_size if fault == "tampered" else 1)
                )
            if fault == "volume":
                bindings[1] = ("pvc-1", "another")
            if fault == "uid":
                bindings[1] = ("another", "pv-1")
            if fault == "cut":
                report["post_recovery_checkpoints"]["4"]["17"] = "different"
        yield b"copy"

    def reject_delete(runner, kube, kind, name, uid):
        assert runner is run and kube == drill.kube
        deletions.append((kind, name, uid))
        raise RuntimeError("conflict")

    monkeypatch.setattr(volumes, "delete_resource", reject_delete)
    monkeypatch.setattr(drill, "bound_volumes", lambda: bindings.copy())
    monkeypatch.setattr(drill, "helpers", lambda capture: [])
    monkeypatch.setattr(drill, "disconnect", lambda node: None)
    monkeypatch.setattr(drill, "archive", archive)
    expected = {
        "empty": "fixture size",
        "tampered": "archive changed",
        "truncate": "archive changed",
        "conflict": "conflict",
        "cut": "archive binding changed",
    }.get(fault, "bindings changed")
    with pytest.raises((ValueError, RuntimeError), match=expected):
        drill.replace_volumes(tmp_path, report)
    assert deletions == (
        [("persistentvolumeclaims", "voter-1", "pvc-1")] if fault == "conflict" else []
    )
    assert not any(command[:2] == ["delete", "pvc"] for command in commands)


@pytest.mark.parametrize("capture", [True, False])
def test_copy_helpers_bind_volumes_to_voter_topology(monkeypatch, capture):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    pods = {}
    monkeypatch.setattr(
        drill, "create", lambda kind, name, **fields: pods.update({name: fields})
    )
    monkeypatch.setattr(volumes, "run", lambda args: "")
    drill.scope = "test-scope"
    drill.endpoints = {
        f"voter-{node}": f"192.0.2.{node}"
        for node in drill.diagnostic_nodes
        if node not in volumes.NODES
    }
    drill.helpers(capture=capture)
    for node in drill.diagnostic_nodes:
        drill.launch(node, 2)
        helper = pods[f"copy-{node}"]
        voter = pods[f"voter-{node}"]
        expected = "catalog" if node in volumes.NODES else "data"
        assert helper["metadata"]["labels"] == {"app": expected}
        assert voter["metadata"]["labels"]["app"] == expected
        assert voter["spec"]["containers"][0]["command"][1] == (
            "metadata" if node in volumes.NODES else "data"
        )
        spec = helper["spec"]
        assert spec["affinity"] == voter["spec"]["affinity"]
        (rule,) = spec["affinity"]["podAntiAffinity"][
            "requiredDuringSchedulingIgnoredDuringExecution"
        ]
        assert rule["labelSelector"]["matchLabels"] == {"app": expected}
        assert rule["topologyKey"] == "kubernetes.io/hostname"
        assert not spec["automountServiceAccountToken"]
        (disk,) = spec["volumes"]
        assert disk["persistentVolumeClaim"] == {
            "claimName": f"voter-{node}",
            "readOnly": capture,
        }


def test_reject_duplicate_physical_volumes(monkeypatch):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    claims = [
        {
            "metadata": {"uid": str(n), "name": f"voter-{n}"},
            "spec": {"volumeName": "same"},
        }
        for n in drill.diagnostic_nodes
    ]
    monkeypatch.setattr(volumes, "run", lambda args: json.dumps({"items": claims}))
    with pytest.raises(RuntimeError, match="distinct bound volumes"):
        drill.bound_volumes()


def test_capture_deadline_and_limit(monkeypatch):
    monkeypatch.setattr(volumes, "LIMIT", 4)
    assert capture_bytes([sys.executable, "-c", "print('abc')"]) == b"abc\n"
    with pytest.raises(ValueError, match="size limit"):
        capture_bytes([sys.executable, "-c", "print('abcd')"])
    with pytest.raises(subprocess.TimeoutExpired):
        capture_bytes([sys.executable, "-c", "import time;time.sleep(5)"], timeout=0.1)
    with pytest.raises(RuntimeError, match="capture failed"):
        capture_bytes([sys.executable, "-c", "raise SystemExit(1)"])


def test_decryption_rechecks_retained_digest(tmp_path):
    path = tmp_path / "archive"
    cipher = AESGCM.generate_key(bit_length=256)
    size, digest = seal_bytes(cipher, path, bytearray(b"original"), b"same")
    receipt = dict(archive_bytes=size, sha256=digest)
    assert read_bytes(cipher, path, b"same", receipt) == b"original"
    path.unlink()
    seal_bytes(cipher, path, bytearray(b"replaced"), b"same")
    with pytest.raises(RuntimeError, match="archive changed"):
        read_bytes(cipher, path, b"same", receipt)


@pytest.mark.parametrize(
    "changed_at",
    [
        "cold",
        "post-write",
        "applied",
        "missing-row",
        "incomplete",
        "restored_volume_uid",
        "restored_path_sha256",
        None,
    ],
)
@pytest.mark.parametrize("groups", [(7,), (7, 9, 11)])
def test_restored_bindings_checked_across_write(monkeypatch, changed_at, groups):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    drill.groups = groups
    drill.shards = len(groups)
    drill.docs = {}
    drill.auth = {n: {"sha256": f"{100 + n:064x}"} for n in drill.diagnostic_nodes}
    drill.evidence = [
        dict(voter=n, store="wal", envelope_sha256=f"{200 + n:064x}")
        for n in drill.diagnostic_nodes
    ]
    evidence = [
        dict(
            voter=n,
            capture_sha256=f"{300 + n:064x}",
            restored_uid=f"uid-{n}",
            restored_volume=f"pv-{n}",
        )
        for n in drill.diagnostic_nodes
    ]
    for item in evidence:
        n = item["voter"]
        drill.volume_history[item["restored_volume"]] = volumes.VolumeIdentity(
            n, item["restored_uid"], f"pv-uid-{n}", f"/pv/{n}"
        )
        drill.record_backing_volume(item, "restored")
    events = []

    def bindings():
        phase = "post-write" if "write" in events else "cold"
        if "post-write" in events:
            assert "applied" in events
            phase = "final"
        events.append(phase)
        result = {n: (f"uid-{n}", f"pv-{n}") for n in drill.diagnostic_nodes}
        if phase == changed_at or (phase == "final" and changed_at == "applied"):
            result[1], result[2] = result[2], result[1]
        elif phase == "final" and changed_at in (
            "restored_volume_uid",
            "restored_path_sha256",
        ):
            evidence[0][changed_at] = evidence[1][changed_at]
        return result

    monkeypatch.setattr(volumes.DataDrill, "exercise", lambda self: {})
    monkeypatch.setattr(drill, "replace_volumes", lambda path, report: evidence)
    monkeypatch.setattr(drill, "bound_volumes", bindings)
    monkeypatch.setattr(drill, "placement", lambda: groups)
    placement = {"groups": groups}
    monkeypatch.setattr(drill, "observe_placement", lambda: placement)
    from test_kind_recovery import data_cursor

    drill.applications = {group: group + 1 for group in groups}

    def checkpoints(*, offline=None):
        assert offline is None
        index = 2 if "write" in events else 1
        if index == 2 and "applied" not in events:
            events.append("applied")
        return {
            str(node): {
                str(group): data_cursor(group, group + 1, index) for group in groups
            }
            for node in (4, 5, 6)
        }

    monkeypatch.setattr(drill, "capture_data_checkpoints", checkpoints)

    def write(node):
        events.append("write")
        prefixes = (
            drill.prefixes[:-1] if changed_at == "missing-row" else drill.prefixes
        )
        drill.docs.update({prefix + "row8": "restored" for prefix in prefixes})

    monkeypatch.setattr(drill, "write", write)
    monkeypatch.setattr(
        drill,
        "verify_envelopes",
        lambda node, targets: 1 if changed_at == "incomplete" and node == 6 else 2,
    )
    for method in (
        "launch",
        "connect",
        "catalog_stores",
        "stores",
        "check",
        "check_rows",
    ):
        monkeypatch.setattr(drill, method, lambda *args, **kwargs: None)
    if changed_at == "incomplete":
        with pytest.raises(RuntimeError, match="incomplete or duplicate volume reopen"):
            drill.exercise()
        assert not events
        return
    if changed_at == "missing-row":
        with pytest.raises(RuntimeError, match="incomplete post-restore write"):
            drill.exercise()
        assert events == ["cold", "write"]
        return
    if changed_at:
        with pytest.raises(RuntimeError, match="restored volume bindings changed"):
            drill.exercise()
    else:
        result = drill.exercise()
        assert result["post_restore_writes"] == len(groups)
        assert result["restored_envelopes"] == 12
        for row in result["volumes"]:
            assert row["restored_auth_sha256"] == drill.auth[row["voter"]]["sha256"]
            assert row["reopened"] == volumes.volume_reopen(
                row["voter"], drill.evidence, row["restored_auth_sha256"]
            )
            assert row["restore_sha256"] == volumes.volume_restore_digest(result, row)
        assert result["post_restore_placement"] == placement
        assert result["post_restore_checkpoints"] == checkpoints()
        assert result["restored_checkpoints"] != result["post_restore_checkpoints"]
    expected = ["cold", "write", "post-write", "applied", "final"]
    if changed_at == "cold":
        expected = expected[:1]
    elif changed_at == "post-write":
        expected = expected[:3]
    assert events == expected


@pytest.mark.parametrize("delta", [-1, 1])
def test_archive_size_changed_during_read(tmp_path, monkeypatch, delta):
    from types import SimpleNamespace

    cipher = AESGCM.generate_key(bit_length=256)
    path = tmp_path / "archive"
    size, _ = seal_bytes(cipher, path, b"test", b"identity")
    monkeypatch.setattr(
        volumes,
        "os",
        SimpleNamespace(fstat=lambda fd: SimpleNamespace(st_size=size + delta)),
    )
    with pytest.raises(RuntimeError, match="archive changed"):
        read_bytes(cipher, path, b"identity")


@pytest.mark.parametrize("length", [4, 2 * volumes.BLOCK + 73])
def test_volume_reads_are_bounded_by_file_and_block_size(tmp_path, monkeypatch, length):
    from unittest.mock import MagicMock

    cipher = AESGCM.generate_key(bit_length=256)
    path = tmp_path / "archive"
    data = b"x" * length
    size, _ = seal_bytes(cipher, path, data, b"identity")
    reader = MagicMock()
    reader.parent = path.parent
    with path.open("rb") as source:
        reader.open.return_value.__enter__.return_value = MagicMock(wraps=source)
        assert read_bytes(cipher, reader, b"identity") == data
        calls = reader.open.return_value.__enter__.return_value.read.call_args_list
        assert all(0 < call.args[0] <= min(size, volumes.BLOCK) for call in calls)
        fills = reader.open.return_value.__enter__.return_value.readinto.call_args_list
        assert sum(len(call.args[0]) for call in fills) == length
        assert all(0 < len(call.args[0]) <= volumes.BLOCK for call in fills)
        assert len({id(call.args[0].obj) for call in fills}) == 1
    monkeypatch.setattr(volumes, "LIMIT", 3)
    with pytest.raises(ValueError, match="fixture size"):
        read_bytes(cipher, path, b"identity")


def test_deleted_claim_replaced_while_waiting():
    kube = ["kubectl", "-n", "fixture"]
    calls = []

    def run(args, payload=None):
        calls.append(args[len(kube) :])
        if len(calls) == 1:
            assert payload["preconditions"] == {"uid": "inspected"}
            return ""
        return json.dumps({"metadata": {"uid": "replacement"}})

    with pytest.raises(RuntimeError, match="unexpected pvc"):
        volumes.delete_resource(
            run, kube, "persistentvolumeclaims", "voter-1", "inspected"
        )
    assert calls == [
        [
            "delete",
            "--raw",
            "/api/v1/namespaces/fixture/persistentvolumeclaims/voter-1",
            "-f",
            "-",
        ],
        ["get", "pvc", "voter-1", "--ignore-not-found", "-o", "json"],
    ]


def test_physical_stream_interoperates_and_rewinds_before_comparison(tmp_path):
    key = AESGCM.generate_key(bit_length=256)
    path = tmp_path / "volume"
    identity = b"volume-identity"
    data = b"x" * (2 * volumes.BLOCK + 31)
    volumes.seal(
        key, path, (data[i : i + 6721] for i in range(0, len(data), 6721)), identity
    )
    blob = path.read_bytes()
    assert AESGCM(key).decrypt(blob[:12], blob[12:], identity) == data
    nonce = b"0123456789ab"
    path.write_bytes(nonce + AESGCM(key).encrypt(nonce, data, identity))
    with volumes.unseal(key, path, identity) as reader:
        for _ in range(2):
            volumes.feed_archive(
                [
                    sys.executable,
                    "-c",
                    f"import sys;assert sys.stdin.buffer.read()==b'x'*{len(data)}",
                ],
                reader,
            )
        with pytest.raises(subprocess.TimeoutExpired):
            volumes.feed_archive(
                [sys.executable, "-c", "import time;time.sleep(5)"], reader, timeout=0.1
            )


def test_physical_stream_never_exposes_provisional_plaintext(tmp_path):
    key = AESGCM.generate_key(bit_length=256)
    path = tmp_path / "volume"
    volumes.seal(key, path, [b"x" * volumes.BLOCK, b"tail"], b"identity")
    with path.open("r+b") as out:
        out.seek(-1, 2)
        last = out.read(1)[0]
        out.seek(-1, 2)
        out.write(bytes([last ^ 1]))
    with pytest.raises(InvalidTag):
        with volumes.unseal(key, path, b"identity"):
            pytest.fail("exposed provisional plaintext")


@pytest.mark.parametrize(
    "fault",
    [
        "phase",
        "class",
        "namespace",
        "wrong_claim",
        "deleting",
        "missing",
        "duplicate",
        "new_uid",
        "path_change",
        "uid_reuse",
        "path_reuse",
        "unbound_claim",
        None,
    ],
)
def test_physical_volume_bindings_survive_replacement(monkeypatch, fault):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    claims, volumes_by_name = [], []

    def populate(prefix):
        claims.clear()
        volumes_by_name.clear()
        for node in drill.diagnostic_nodes:
            name = f"{prefix}-{node}"
            claim = dict(
                namespace=drill.namespace, name=f"voter-{node}", uid="claim-" + name
            )
            claims.append(
                dict(
                    metadata=claim,
                    spec=dict(volumeName=name, storageClassName="standard"),
                    status=dict(phase="Bound"),
                )
            )
            volumes_by_name.append(
                dict(
                    metadata=dict(name=name, uid="id-" + name),
                    spec=dict(
                        claimRef=dict(kind="PersistentVolumeClaim", **claim),
                        storageClassName="standard",
                        hostPath=dict(path="/local/" + name),
                    ),
                    status=dict(phase="Bound"),
                )
            )

    def run(command):
        if command == drill.kube + ["get", "pvc", "-o", "json"]:
            return json.dumps({"items": claims})
        names = sorted(c["spec"]["volumeName"] for c in claims)
        assert command == drill.base + ["get", "pv", *names, "-o", "json"]
        return json.dumps({"items": volumes_by_name})

    monkeypatch.setattr(volumes, "run", run)
    populate("source")
    before = drill.bound_volumes()
    assert before == drill.bound_volumes()
    original = volumes_by_name[0]
    if fault not in ("new_uid", "path_change"):
        populate("replacement")
    row = volumes_by_name[0]
    if fault == "phase":
        row["status"]["phase"] = "Released"
    elif fault == "class":
        row["spec"]["storageClassName"] = "other"
    elif fault == "namespace":
        row["spec"]["claimRef"]["namespace"] = "other"
    elif fault == "wrong_claim":
        row["spec"]["claimRef"]["uid"] = "other"
    elif fault == "deleting":
        row["metadata"]["deletionTimestamp"] = "2026-12-26T00:00:00Z"
    elif fault == "missing":
        volumes_by_name.pop()
    elif fault == "duplicate":
        volumes_by_name.append(row)
    elif fault == "new_uid":
        row["metadata"]["uid"] = "recreated"
    elif fault == "path_change":
        row["spec"]["hostPath"]["path"] = "/local/changed"
    elif fault == "uid_reuse":
        row["metadata"]["uid"] = original["metadata"]["uid"]
    elif fault == "path_reuse":
        row["spec"]["hostPath"]["path"] = (
            "/other/.." + original["spec"]["hostPath"]["path"]
        )
    elif fault == "unbound_claim":
        claims[0]["status"]["phase"] = "Pending"
    else:
        after = drill.bound_volumes()
        assert after != before and after == drill.bound_volumes()
        evidence = [
            dict(
                voter=n,
                source_uid=before[n][0],
                source_volume=before[n][1],
                restored_uid=after[n][0],
                restored_volume=after[n][1],
            )
            for n in before
        ]
        for item in evidence:
            for phase in ("source", "restored"):
                drill.record_backing_volume(item, phase)
                name = item[phase + "_volume"]
                assert item[phase + "_volume_uid"] == "id-" + name
                assert (
                    item[phase + "_path_sha256"]
                    == hashlib.sha256(("/local/" + name).encode()).hexdigest()
                )
        assert "/local/" not in json.dumps(evidence)
        evidence[0]["source_volume"] = evidence[1]["source_volume"]
        with pytest.raises(RuntimeError, match="differs from observed binding"):
            drill.record_backing_volume(evidence[0], "source")
        return
    with pytest.raises(RuntimeError):
        drill.bound_volumes()
    assert len(drill.volume_history) == len(before)


@pytest.mark.parametrize(
    "change", ["tag", "identity", "digest", "size", "source", None]
)
def test_capture_verification_uses_only_a_streaming_digest(
    tmp_path, monkeypatch, change
):
    import hashlib

    path = tmp_path / "archive"
    key = AESGCM.generate_key(bit_length=256)
    identity = b"volume-5"

    def blocks():
        yield from (bytes([i]) * volumes.BLOCK for i in range(9))
        yield b"last"

    size, digest, original = volumes.seal(key, path, blocks(), identity)
    if change == "tag":
        # Keep the ciphertext digest consistent to exercise GCM finalization.
        with path.open("r+b") as out:
            out.seek(-1, 2)
            tag = out.read(1)
            out.seek(-1, 2)
            out.write(bytes([tag[0] ^ 1]))
            out.seek(0)
            digest = hashlib.file_digest(out, "sha256").hexdigest()
    if change == "identity":
        identity = b"volume-4"
    if change == "source":
        original = bytes(32)
    if change == "digest":
        digest = "0" * 64
    if change == "size":
        size -= 1
    receipt = dict(archive_bytes=size, sha256=digest)
    monkeypatch.setattr(
        volumes, "encrypted_spool", lambda *args: pytest.fail("spooled")
    )
    if change is None:
        assert volumes.verify_capture(key, path, identity, receipt, original) is None
    else:
        error = InvalidTag if change in ("tag", "identity") else RuntimeError
        with pytest.raises(error):
            volumes.verify_capture(key, path, identity, receipt, original)


def test_failed_capture_sync_keeps_all_source_volumes(tmp_path, monkeypatch):
    import errno

    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    report, bindings = capture_sources(drill)
    syncs = []

    def sync(fd):
        syncs.append(fd)
        if len(syncs) == len(bindings):
            raise OSError(errno.ENOSPC, "capture sync failed")

    monkeypatch.setattr(volumes.os, "fsync", sync)
    monkeypatch.setattr(volumes, "run", lambda args: '{"items":[]}')
    monkeypatch.setattr(
        volumes, "delete_resource", lambda *args: pytest.fail("deleted source")
    )
    monkeypatch.setattr(drill, "bound_volumes", lambda: bindings.copy())
    monkeypatch.setattr(drill, "helpers", lambda capture: [])
    monkeypatch.setattr(drill, "disconnect", lambda node: None)
    monkeypatch.setattr(drill, "archive", lambda node: (b"copy" for _ in range(1)))
    with pytest.raises(OSError, match="capture sync failed"):
        drill.replace_volumes(tmp_path, report)
    assert len(syncs) == len(bindings)
