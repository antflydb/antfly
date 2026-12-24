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

import pytest

from test_kind_receipts import add_receipts

from recovery.key_dependency import EnvelopeDependency
from recovery.kind import replay, qualify_report, rotation_evidence, rotation_scripts


def lite_report():
    def protection(role, key, member, scope, recovery):
        return dict(
            cipher="aes256-gcm",
            envelope_cipher="aes256-gcm",
            wrapping_key_id=key,
            key_dependency=dict(
                version=1,
                revision=1,
                key_reference=key,
                key_version=None,
                member=member,
                scope=scope,
                role=role,
                cipher="aes256-gcm",
                recovery=recovery,
            ),
        )

    archive = dict(
        protection(
            "backup_stream",
            "replacement",
            "a" * 32,
            "antfly/backup-stream-key/v1",
            "restore_and_read",
        ),
        stream_id="a" * 32,
        sha256="b" * 64,
        size_bytes=100,
        payload_format="other",
    )
    file = dict(
        protection(
            "file",
            "destination",
            "c" * 32,
            "antfly/lite-file-key/aes256-gcm/v1",
            "cold_reopen_and_read",
        ),
        file_id="c" * 32,
        documents=1,
        sha256="d" * 64,
    )
    return dict(
        status="verified",
        audit="kind-lite-recovery",
        binary_sha256="ab" * 32,
        file_protection=file,
        archive=archive,
        original_archive=dict(
            archive,
            wrapping_key_id="original",
            stream_id="f" * 32,
            sha256="1" * 64,
            key_dependency=dict(
                archive["key_dependency"], key_reference="original", member="f" * 32
            ),
        ),
        rejections={
            "old_key_on_successor": "Unavailable",
            "new_key_on_original": "Unavailable",
            "wrong_rekey_pin": "BackupArtifactIntegrityMismatch",
            "stale_restore_pin": "SourceFileChanged",
            "torn_successor": "EndOfStream",
            "archive_key_on_destination": "Unavailable",
            "no_destination_key": "LiteFileKeyRequired",
        },
        archive_sha256=archive["sha256"],
        document_sha256="e" * 64,
        lite_restore=dict(
            file_key_required=True,
            file_protection=file.copy(),
            document_sha256="e" * 64,
        ),
    )


@pytest.mark.parametrize(
    "section,field,value",
    [
        (None, "audit", None),
        (None, "audit", "unknown"),
        (None, "archive_sha256", "1" * 64),
        (None, "original_archive", {}),
        (None, "rejections", {}),
        ("rejections", "no_destination_key", "FileNotFound"),
        ("rejections", "torn_successor", "Unavailable"),
        ("rejections", "wrong_rekey_pin", "Unavailable"),
        ("rejections", "stale_restore_pin", "Unavailable"),
        ("original_archive", "sha256", "b" * 64),
        ("original_archive", "key_dependency", {}),
        ("original_archive", "wrapping_key_id", "replacement"),
        ("lite_restore", "file_key_required", 1),
        ("lite_restore", "file_protection", {}),
        ("lite_restore", "document_sha256", "2" * 64),
        ("archive", "size_bytes", True),
        ("original_archive", "size_bytes", 2**64),
        ("archive", "wrapping_key_id", "original"),
        ("archive", "key_dependency", {}),
        ("file_protection", "documents", True),
        ("file_protection", "key_dependency", None),
    ],
)
def test_lite_requires_complete_recovery(section, field, value):
    row = lite_report()
    (row[section] if section else row)[field] = value
    with pytest.raises(ValueError):
        qualify_report(row, None)


def test_kind_lite_rewrap_does_not_prove_rekey():
    row = lite_report()
    original = row["original_archive"]
    original["stream_id"] = original["key_dependency"]["member"] = row["archive"][
        "stream_id"
    ]
    with pytest.raises(ValueError, match="inconsistent kind Lite"):
        qualify_report(row, None)


def test_kind_drill_requires_candidate_digest_when_pinned():
    digest = "ab" * 32
    report = lite_report()
    qualify_report(report, digest)
    qualify_report(report, None)
    with pytest.raises(ValueError, match="different Antfly binary"):
        qualify_report(report, "cd" * 32)
    with pytest.raises(ValueError, match="incomplete"):
        qualify_report(dict(report, status="running"), digest)
    for invalid in (None, "", digest.upper(), digest[:-1]):
        with pytest.raises(ValueError, match="SHA-256"):
            qualify_report(dict(report, binary_sha256=invalid), None)


def report(gen):
    ref = f"3-wal-{gen}"
    return dict(
        format="directory_key",
        store_id="ab" * 16,
        sha256=str(gen) * 64,
        index_format="primary",
        required_wal_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id=ref,
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member="journal",
            revision=1,
            key_reference=ref,
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )


def check(*reports):
    return rotation_evidence(
        "progress\n" + json.dumps(reports[0]),
        "\n".join(map(json.dumps, reports[1:])),
        3,
        [("wal", "wal", "journal")],
    )


@pytest.mark.parametrize(
    "old,new,predecessor,successor",
    [
        (1, 2, "3-wal-2", "3-wal-1"),
        (1, 2, "3-wal-1", "3-wal-3"),
        (1, 1, "3-wal-1", "3-wal-1"),
    ],
)
def test_rotation_requires_distinct_planned_recipients(
    old, new, predecessor, successor
):
    before, after = report(old), report(new)
    after["sha256"] = "f" * 64
    with pytest.raises(ValueError, match="directory rotation"):
        EnvelopeDependency.directory_rotation(
            before,
            after,
            owner="journal",
            path="wal",
            predecessor=predecessor,
            successor=successor,
        )


def test_rotation_matches_owner_and_store():
    [item] = check(report(1), report(2))
    assert item["key_dependency"]["member"] == "journal"
    assert item["wrapping_key_id"] == "3-wal-2"
    assert item["old_key_rejected"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("store_id", "ef" * 16),
        ("index_format", "graph"),
        ("required_wal_cipher", None),
        ("sha256", "1" * 64),
        ("sha256", None),
        ("sha256", "z" * 64),
        ("wrapping_key_id", "3-wal-1"),
        ("format", "root"),
    ],
)
def test_reject_changed_enrollment(field, value):
    with pytest.raises(ValueError):
        check(report(1), {**report(2), field: value})


@pytest.mark.parametrize(
    "field,value",
    [("index_format", "text"), ("index_format", None), ("required_wal_cipher", None)],
)
def test_reject_matching_noncanonical_enrollments(field, value):
    with pytest.raises(ValueError, match="directory protection policy"):
        check(*({**report(i), field: value} for i in (1, 2)))


def test_reject_unbound_replacement():
    new = report(2)
    new["key_dependency"]["member"] = "unrelated"
    with pytest.raises(ValueError):
        check(report(1), new)
    del new["key_dependency"]
    with pytest.raises(ValueError):
        check(report(1), new)
    with pytest.raises(ValueError):
        check(report(2))


@pytest.mark.parametrize(
    "code,message,accepted",
    [
        (1, "antfly storage: failed (error.Unavailable)", True),
        (1, "debug trace\nantfly storage: failed (error.Unavailable)", True),
        (1, "(error.Unavailable)", False),
        (1, "antfly cli: failed (error.Unavailable)", False),
        (1, "antfly storage: failed (error.Unavailable)\nother failure", False),
        (1, "antfly storage: failed (error.Unavailable) while checking", False),
        (1, "(error.FileNotFound)", False),
        (1, "", False),
        (0, "antfly storage: failed (error.Unavailable)", False),
        (137, "antfly storage: failed (error.Unavailable)", False),
    ],
)
def test_rotation_requires_expected_rejection(tmp_path, code, message, accepted):
    key = tmp_path / "old"
    key.write_text("fixture")
    cli = tmp_path / "cli"
    cli.write_text(
        """#!/bin/sh
if test "$2" = rewrap-directory-primary; then
    touch rotated
elif test -f rotated && test "$5" = "$OLD"; then
    echo "$MESSAGE" >&2
    exit "$CODE"
fi
"""
    )
    cli.chmod(0o700)
    prepare, first, resume = rotation_scripts(
        str(cli), [("wal", "directory", "journal")], require_marker=False
    )
    successor = tmp_path / "current"
    successor.write_text("replacement")
    script = (
        (prepare + "\n" + resume)
        .replace("/old/wal", str(key))
        .replace("/current/wal", str(successor))
    )
    result = subprocess.run(
        ["sh", "-c", script],
        cwd=tmp_path,
        env={"CODE": str(code), "MESSAGE": message, "OLD": str(key)},
        check=False,
    )
    assert (result.returncode == 0) == accepted


def test_cold_launch_mounts_only_replacement_key(monkeypatch):
    from kind_encrypted_voters import Drill

    drill = Drill("unused", "fixture", "fixture")
    pods = []
    monkeypatch.setattr(
        drill, "create", lambda kind, name, **kw: pods.append(kw["spec"])
    )
    monkeypatch.setattr(drill, "rotation", lambda node: ("prepare", "first", "resume"))
    drill.launch(4, 2, rotation_step="prepare-rotation")
    drill.launch(4, 2, rotation_step="rotate")
    drill.launch(4, 2)
    interrupted, resumed, cold = pods
    for pod, name in ((interrupted, "prepare-rotation"), (resumed, "rotate")):
        assert pod["restartPolicy"] == "Never"
        assert [c["name"] for c in pod["initContainers"]] == [name]
        assert pod["volumes"][0] == cold["volumes"][0]
        assert all(m["name"] != "old" for m in pod["containers"][0]["volumeMounts"])
    assert interrupted["initContainers"][0]["command"][-1].endswith(
        "inventory-ready\nexit 77"
    )
    assert resumed["initContainers"][0]["command"][-1] == "resume"
    assert "initContainers" not in cold
    assert [v["secret"]["secretName"] for v in cold["volumes"] if "secret" in v] == [
        "voter-4-2"
    ]
    assert cold["volumes"][0]["persistentVolumeClaim"]["claimName"] == "voter-4"


def test_data_rotation_binds_session_store_to_each_replica(monkeypatch):
    import base64

    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (12,)

    def read(command):
        if command[-1].endswith("root_identity.checkpoint"):
            incarnation = (
                bytes([int(command[command.index("exec") + 1].split("-")[-1])]) * 16
            )
            raw = b"AFROOTI1" + bytes(4) + incarnation + bytes(4)
        else:
            raw = (
                b"QPC2"
                + (12).to_bytes(8, "little")
                + (7).to_bytes(8, "little")
                + bytes(72)
            )
        return base64.b64encode(raw)

    monkeypatch.setattr(data, "run", read)
    for node in data.DATA:
        stores = drill.stores(node)
        assert len(stores) == 6
        assert (
            "primary",
            "api-transaction-sessions",
            "antfly/data-sessions/v1/" + bytes([node]).hex() * 16,
        ) in stores


def test_kind_data_waits_for_live_reports_before_create(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    stores = [dict(store_id=node, live=True, status_generation=1) for node in data.DATA]
    seen = []

    def snapshot(api, node, method, path, body):
        assert (node, method, path, body) == (
            1,
            "POST",
            "/internal/v1/catalog/linearizable-snapshot",
            {},
        )
        seen.append(node)
        if len(seen) == 1:
            raise TimeoutError
        if len(seen) == 2:
            return 503, b""
        rows = [dict(row) for row in stores]
        if len(seen) == 3:
            rows.pop()
        if len(seen) == 4:
            rows[0]["live"] = False
        if len(seen) == 5:
            rows[0]["status_generation"] = 0
        return 200, json.dumps({"stores": rows})

    monkeypatch.setattr(data, "request", snapshot)
    monkeypatch.setattr(data.time, "sleep", lambda seconds: None)
    drill.wait_for_registration()
    assert len(seen) == 6
    monkeypatch.setattr(data, "request", lambda *args: (403, b""))
    with pytest.raises(RuntimeError, match="HTTP 403"):
        drill.wait_for_registration()


def test_isolated_read_requires_shard_local_result(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (12,)
    drill.physical = "db/table"
    drill.docs = {"row0": "expected"}
    paths = []

    def wrong_row(api, node, method, path):
        paths.append((node, method, path))
        return 200, b'{"body":"wrong"}'

    monkeypatch.setattr(data, "request", wrong_row)
    with pytest.raises(RuntimeError, match="document verification failed"):
        drill.check_rows(4, local=True)
    assert paths == [
        (
            4,
            "GET",
            "/internal/v1/groups/12/tables/db%2Ftable/documents/row0?read_consistency=stale",
        )
    ]


def test_cold_reopen_rejects_replaced_claim(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.claims = {4: "original"}
    monkeypatch.setattr(data, "run", lambda args: "")
    monkeypatch.setattr(drill, "pvc_uid", lambda node: "other")
    monkeypatch.setattr(drill, "check_rows", lambda node, local: None)
    monkeypatch.setattr(drill, "launch", lambda node, generation: None)
    monkeypatch.setattr(drill, "connect", lambda node: None)
    monkeypatch.setattr(drill, "disconnect", lambda node: None)
    with pytest.raises(RuntimeError, match="PVC replaced"):
        drill.cold_reopen()


@pytest.mark.parametrize(
    "fault", ["live-pod", "new-claim", "changed-table", "missing-voter", None]
)
def test_cold_catalog_requires_outage_and_same_catalog(monkeypatch, fault):
    import kind_encrypted_voters as voters

    drill = voters.Drill("unused", "fixture", "fixture")
    claims = {n: f"claim-{n}" for n in voters.NODES}
    monkeypatch.setattr(drill, "verify_envelopes", lambda node, targets: len(targets))
    drill.receipts = {"docs": 41}
    drill.forwards.update(dict.fromkeys(voters.NODES))
    events = []

    def run(args):
        command = args[len(drill.kube) :]
        events.append(command)
        if command[:2] == ["get", "pods"]:
            return json.dumps({"items": [{}] if fault == "live-pod" else []})
        if command[:2] == ["get", "pvc"]:
            node = int(command[2].split("-")[1])
            return "replacement" if fault == "new-claim" and node == 2 else claims[node]
        return ""

    def connect(node):
        if node != 3 or fault != "missing-voter":
            drill.forwards[node] = True

    def snapshot(node):
        return {"docs": 42 if fault == "changed-table" and node == 3 else 41}

    monkeypatch.setattr(voters, "run", run)
    monkeypatch.setattr(drill, "disconnect", drill.forwards.pop)
    monkeypatch.setattr(drill, "connect", connect)
    monkeypatch.setattr(drill, "snapshot", snapshot)
    monkeypatch.setattr(
        drill,
        "launch",
        lambda node, generation: events.append(["launch", node, generation]),
    )
    if fault:
        with pytest.raises(RuntimeError):
            drill.recover_catalog(claims)
        if fault == "live-pod":
            assert len(events) == 2
        return
    assert drill.recover_catalog(claims) == {
        "pvc_uids": list(claims.values()),
        "tables": 1,
    }
    assert events[:6] == [
        ["delete", "pod", "voter-1", "voter-2", "voter-3", "--wait=true"],
        ["get", "pods", "-o", "json"],
        ["delete", "secret", "voter-1-1", "voter-2-1", "voter-3-1", "--wait=true"],
        ["launch", 1, 2],
        ["launch", 2, 2],
        ["launch", 3, 2],
    ]


@pytest.mark.parametrize("rotated", [1, 4])
@pytest.mark.parametrize(
    "fault",
    [
        "changed-claim",
        "duplicate-claim",
        "placement",
        "missing",
        "stale",
        "reused",
        None,
    ],
)
def test_rolling_check_requires_whole_fleet(monkeypatch, rotated, fault):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (9,)
    drill.docs = {"row0": "before", "row1": "during"}
    drill.receipts = {"docs": 41}
    drill.claims = {n: f"claim-{n}" for n in drill.diagnostic_nodes}
    drill.forwards.update(dict.fromkeys(drill.diagnostic_nodes))
    drill.evidence = [{"store_id": "original"}]
    observed = drill.claims.copy()
    if fault == "changed-claim":
        observed[2] = "replacement"
    if fault == "duplicate-claim":
        observed[6] = drill.claims[6] = observed[5]
    if fault == "missing":
        del drill.forwards[5]
    reads = []

    def read(node, *, local):
        assert local
        reads.append(node)
        if fault == "stale" and node == 6:
            raise RuntimeError("local replica behind")

    monkeypatch.setattr(drill, "check_rows", read)
    monkeypatch.setattr(drill, "pvc_uid", observed.__getitem__)
    monkeypatch.setattr(
        drill, "placement", lambda: (10,) if fault == "placement" else (9,)
    )
    monkeypatch.setattr(drill, "snapshot", lambda node: {"docs": 41})
    receipts = [{"store_id": "original" if fault == "reused" else "other"}]
    if fault:
        with pytest.raises(RuntimeError):
            drill.complete_rotation(rotated, receipts)
        assert drill.evidence == [{"store_id": "original"}]
        assert drill.checkpoints == []
    else:
        drill.complete_rotation(rotated, receipts)
        assert reads == list(data.DATA)
        assert drill.checkpoints == [
            dict(
                voter=rotated,
                pvc_uids=observed,
                tables=1,
                group=9,
                local_rows_per_voter=2,
            )
        ]
        assert drill.evidence[-1] == receipts[0]


def test_reopened_envelopes_match_rotation_inventory(monkeypatch):
    import kind_encrypted_voters as voters

    drill = voters.Drill("unused", "fixture", "fixture")
    drill.evidence = check(report(1), report(2))
    targets = [("wal", "wal", "journal")]
    path = "/disk/replicas/wal/directory.key"
    digest = "2" * 64
    monkeypatch.setattr(voters, "run", lambda cmd: f"{digest}  {path}\n")
    assert drill.verify_envelopes(3, targets) == 1
    with pytest.raises(ValueError):
        drill.verify_envelopes(3, [("wal", "wal", "unexpected-owner")])
    with pytest.raises(ValueError):
        drill.verify_envelopes(3, [("primary", "wal", "journal")])
    with pytest.raises(RuntimeError, match="inventory"):
        drill.verify_envelopes(3, targets + [("data", "other", "apply")])
    for output in [
        f"{digest}  {path}\n{digest}  /disk/replicas/extra/directory.key",
        f"{'1' * 64}  {path}",
        f"{digest}  {path}.old",
        "",
    ]:
        monkeypatch.setattr(voters, "run", lambda cmd: output)
        with pytest.raises(RuntimeError, match="mismatch"):
            drill.verify_envelopes(3, targets)


@pytest.mark.parametrize("cut", [1, 2, 3])
def test_resume_after_envelope_publication(tmp_path, cut):
    # Emulate an interrupted CLI after durable replacement but before returning
    # its receipt. Re-execute only the second init container with no process state.
    cli = tmp_path / "cli"
    cli.write_text(
        """#!/bin/sh
set -eu
owner=$4
if test "$2" = rewrap-directory-primary; then
    test ! -e "$owner.rotated"
    touch "$owner.rotated"
    echo "$owner" >> mutations
    if test "$owner" = "$CUT"; then exit 137; fi
elif test -e "$owner.rotated"; then
    if test "$5" = old/wal; then echo 'antfly storage: failed (error.Unavailable)' >&2; exit 1; fi
    test "$5" = current/wal
    cat "$owner.2"
else
    test "$5" = old/wal
    cat "$owner.1"
fi
"""
    )
    cli.chmod(0o700)
    (tmp_path / "old").mkdir()
    (tmp_path / "old/wal").write_text("fixture")
    (tmp_path / "current").mkdir()
    (tmp_path / "current/wal").write_text("successor")
    targets = []
    for number in range(1, 4):
        owner = f"store{number}"
        targets.append(("wal", owner, owner))
        for gen in (1, 2):
            receipt = report(gen)
            receipt["store_id"] = str(number) * 32
            receipt["key_dependency"]["member"] = owner
            (tmp_path / f"{owner}.{gen}").write_text(json.dumps(receipt) + "\n")

    prepare, first, resume = rotation_scripts(str(cli), targets, require_marker=False)

    def run(script, stop="", *, success=True):
        script = script.replace("/old/wal", "old/wal").replace(
            "/current/wal", "current/wal"
        )
        result = subprocess.run(
            ["sh", "-c", script],
            cwd=tmp_path,
            text=True,
            capture_output=True,
            env={"CUT": stop},
        )
        assert result.returncode == (0 if success else 137), result.stderr
        return result.stdout

    before = run(prepare)
    assert not (tmp_path / "mutations").exists()
    if cut == 1:
        run(first, "store1", success=False)
    if cut > 1:
        run(resume, f"store{cut}", success=False)
    after = run(resume)
    assert run(resume) == after
    assert (tmp_path / "mutations").read_text().splitlines() == [
        owner for _, _, owner in targets
    ]
    evidence = rotation_evidence(before, after, 3, targets)
    assert [item["store"] for item in evidence] == [path for _, path, _ in targets]
    with pytest.raises(ValueError, match="missing rotation reports"):
        rotation_evidence("", after, 3, targets)
    with pytest.raises(ValueError):
        rotation_evidence(before, "\n".join(reversed(after.splitlines())), 3, targets)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "wrong_exit",
        "wrong_step",
        "restart",
        "missing_marker",
        "wrong_predecessor",
        "missing_checkpoint",
        "mutable",
        "unrelated",
        "changed_checkpoint",
        "replaced_before_launch",
        "changed_before_delete",
        "claim_pin_lost",
        "wrong_digest",
        "wrong_annotation",
        "wrong_claim",
        "wrong_secret",
        "wrong_mount",
        "wrong_image",
        "wrong_command",
        "delete_race",
        "missing_interruption",
        "false_interruption",
        "changed_preflight",
        "missing_preflight",
        "prepare_log_race",
        "prepare_checkpoint_race",
        "interrupt_log_race",
        "resume_log_race",
        "resume_claim_race",
        "resume_checkpoint_race",
        "interrupt_checkpoint_race",
        "terminating_checkpoint",
        "terminating_pod",
        "terminating_claim",
        "bad_interruption_exit",
        "tampered_interruption",
        "lost_claim",
        "same_pod",
        "pvc",
        "bad_receipt",
    ],
)
def test_rotation_requires_fresh_pod_on_original_claim(monkeypatch, fault):
    import kind_encrypted_voters as voters

    drill = voters.Drill("unused", "fixture", "fixture")
    drill.claims = {3: "claim"}
    from recovery.kind_rotation import Rotation

    objects = {}
    events = []

    def launch(node, generation, *, rotation_step):
        assert (node, generation, rotation_step) == (3, 2, "prepare-rotation")
        objects["pod"] = drill.voter_pod(node, generation, rotation_step=rotation_step)
        objects["pod"]["metadata"]["uid"] = "first"

    def run(command, payload=None):
        args = command[len(drill.kube) :]
        if args[0] == "wait":
            return ""
        if args[0] == "annotate":
            assert args[1:3] == ["pvc", "voter-3"]
            assert args[-1] == "--resource-version=42"
            key, pin = args[3].split("=")
            objects["annotations"] = {key: pin}
            events.append("pin")
            return ""
        if args[0] == "create":
            payload = json.loads(json.dumps(payload))
            kind = payload["kind"].lower()
            assert kind not in objects
            events.append("create-" + kind)
            if kind == "configmap":
                assert payload["immutable"] is True
                assert "unexpected-secret" not in json.dumps(payload)
                payload["metadata"]["uid"] = "checkpoint"
                if fault == "mutable":
                    payload["immutable"] = False
                if fault == "wrong_digest":
                    contents = json.loads(payload["data"]["checkpoint"])
                    contents["inventory"][0]["sha256"] = "f" * 64
                    payload["data"]["checkpoint"] = json.dumps(contents)
                if fault == "unrelated":
                    contents = json.loads(payload["data"]["checkpoint"])
                    contents["plan"] = "wrong"
                    payload["data"]["checkpoint"] = json.dumps(contents)
            elif payload["spec"]["initContainers"][0]["name"] == "interrupt-rotation":
                payload["metadata"]["uid"] = "injected"
                if fault == "tampered_interruption":
                    payload["spec"]["volumes"][2]["secret"]["secretName"] = "other"
            else:
                assert payload["spec"]["initContainers"][0]["name"] == "rotate"
                payload["metadata"]["uid"] = (
                    "first" if fault == "same_pod" else "replacement"
                )
                spec = payload["spec"]
                init = spec["initContainers"][0]
                if fault == "wrong_claim":
                    spec["volumes"][0]["persistentVolumeClaim"]["claimName"] = "other"
                if fault == "wrong_secret":
                    spec["volumes"][1]["secret"]["secretName"] = "other"
                if fault == "wrong_image":
                    init["image"] = "other"
                if fault == "wrong_command":
                    init["command"] = ["other"]
                if fault == "wrong_mount":
                    init["volumeMounts"][0]["mountPath"] = "/other"
                if fault == "wrong_annotation":
                    payload["metadata"]["annotations"] = {}
            objects[kind] = payload
            return ""
        if args[0] == "delete":
            assert "configmap" in objects
            assert args[1:] == [
                "--raw",
                f"/api/v1/namespaces/{drill.namespace}/pods/voter-3",
                "-f",
                "-",
            ]
            assert payload["preconditions"] == {
                "uid": objects["pod"]["metadata"]["uid"]
            }
            if fault == "delete_race":
                raise RuntimeError("uid conflict")
            events.append("delete")
            del objects["pod"]
            return ""
        if args[0] == "logs":
            events.append(args[-1])
            if args[-1] == "rotate":
                if fault == "resume_checkpoint_race":
                    objects["configmap"]["metadata"]["uid"] = "substituted"
                if fault in {"terminating_checkpoint", "terminating_pod"}:
                    resource = "pod" if fault == "terminating_pod" else "configmap"
                    objects[resource]["metadata"]["deletionTimestamp"] = (
                        "2026-12-19T00:00:00Z"
                    )
                if fault == "resume_log_race":
                    objects["pod"]["metadata"]["uid"] = "substituted"
                if fault == "resume_claim_race":
                    del objects["annotations"]
            if args[-1] == "interrupt-rotation":
                if fault == "interrupt_checkpoint_race":
                    objects["configmap"]["metadata"]["uid"] = "substituted"
                if fault == "interrupt_log_race":
                    objects["pod"]["metadata"]["uid"] = "substituted"
                if fault == "false_interruption":
                    return "missing rotation-interrupted"
                if fault == "missing_preflight":
                    return "rotation-interrupted"
                row = report(1)
                if fault == "changed_preflight":
                    row["sha256"] = "a" * 64
                return json.dumps(row) + (
                    "" if fault == "missing_interruption" else "\nrotation-interrupted"
                )
            if args[-1] == "prepare-rotation":
                if fault == "prepare_log_race":
                    objects["pod"]["metadata"]["uid"] = "substituted"
                row = report(2 if fault == "wrong_predecessor" else 1)
                row["extra"] = "unexpected-secret"
                return json.dumps(row) + (
                    "" if fault == "missing_marker" else "\ninventory-ready\n"
                )
            return json.dumps(report(1 if fault == "bad_receipt" else 2))
        assert args[0] == "get"
        if args[1] == "pvc":
            changed = fault == "pvc" or (fault == "lost_claim" and "delete" in events)
            return json.dumps(
                {
                    "metadata": {
                        "uid": "other" if changed else "claim",
                        "deletionTimestamp": "2026-12-19T00:00:00Z"
                        if fault == "terminating_claim"
                        else None,
                        "resourceVersion": "42",
                        "annotations": objects.get("annotations", {}),
                    }
                }
            )
        if args[1] not in objects:
            return ""
        obj = objects[args[1]]
        if args[1] == "pod":
            if fault == "prepare_checkpoint_race" and "pinned" in events:
                objects["configmap"]["metadata"]["uid"] = "substituted"
            step = obj["spec"]["initContainers"][0]["name"]
            code = {
                "prepare-rotation": 0 if fault == "wrong_exit" else 77,
                "interrupt-rotation": 0 if fault == "bad_interruption_exit" else 78,
                "rotate": 0,
            }[step]
            obj["status"] = {
                "initContainerStatuses": [
                    {
                        "name": "wrong" if fault == "wrong_step" else step,
                        "restartCount": int(fault == "restart"),
                        "state": {"terminated": {"exitCode": code}},
                    }
                ]
            }
        return json.dumps(obj)

    class Interrupted(Exception):
        pass

    def interrupt(step):
        events.append(step)
        raise Interrupted

    def simulate(self):
        with pytest.raises(Interrupted):
            self.reconcile(interrupt)
        with pytest.raises(Interrupted):
            self.reconcile(interrupt)
        if fault == "changed_before_delete":
            objects["configmap"]["metadata"]["uid"] = "another"
        with pytest.raises(Interrupted):
            self.reconcile(interrupt)
        if fault == "replaced_before_launch":
            objects["configmap"]["metadata"]["uid"] = "another"
        if fault == "claim_pin_lost":
            del objects["annotations"]
        if fault == "missing_checkpoint":
            del objects["configmap"]
        with pytest.raises(Interrupted):
            self.reconcile(interrupt, inject=True)
        interrupted = objects["pod"]["metadata"]["uid"]
        with pytest.raises(Interrupted):
            self.reconcile(interrupt)
        if fault == "changed_checkpoint":
            objects["configmap"]["metadata"]["uid"] = "other"
        return interrupted, *self.reconcile()

    monkeypatch.setattr(voters, "run", run)
    monkeypatch.setattr(Rotation, "exercise", simulate)
    monkeypatch.setattr(drill, "launch", launch)
    monkeypatch.setattr(drill, "connect", lambda node: events.append("connect"))
    targets = [("wal", "wal", "journal")]
    if fault:
        with pytest.raises((ValueError, RuntimeError)):
            drill.restart_rotation(3, targets)
        assert not drill.restarts
        if fault == "prepare_log_race":
            assert "create-configmap" not in events
        if fault in {
            "interrupt_log_race",
            "false_interruption",
            "missing_preflight",
            "changed_preflight",
            "interrupt_checkpoint_race",
        }:
            assert events.count("delete") == 1
        if fault in {
            "wrong_exit",
            "wrong_step",
            "restart",
            "missing_marker",
            "pvc",
            "wrong_predecessor",
            "mutable",
            "unrelated",
            "changed_before_delete",
            "prepare_checkpoint_race",
            "wrong_digest",
        }:
            assert "delete" not in events
        if fault in {
            "missing_checkpoint",
            "lost_claim",
            "claim_pin_lost",
            "replaced_before_launch",
        }:
            assert "create-pod" not in events
        return
    assert drill.restart_rotation(3, targets) == check(report(1), report(2))
    assert events == [
        "prepare-rotation",
        "create-configmap",
        "checkpointed",
        "prepare-rotation",
        "pin",
        "pinned",
        "delete",
        "deleted",
        "create-pod",
        "rewrapped",
        "interrupt-rotation",
        "delete",
        "create-pod",
        "created",
        "connect",
        "rotate",
    ]
    [restart] = drill.restarts
    assert restart["inventory_pod_uid"] == "first"
    assert restart["interrupted_pod_uid"] == "injected"
    assert restart["resumed_pod_uid"] == "replacement"
    assert restart["pvc_uid"] == "claim"
    assert len(restart["checkpoint_sha256"]) == 64


def fleet_report(audit="kind-volume-recovery"):
    catalog = audit == "kind-catalog-rotation"
    voters = [1, 2, 3] if catalog else [4, 5, 6, 1, 2, 3]
    claims = {node: f"pvc-{node}" for node in voters}
    report = dict(
        status="verified",
        audit=audit,
        binary_sha256="ab" * 32,
        rolling_checks=[dict(voter=node, pvc_uids=claims.copy()) for node in voters],
        rotation_restarts=[
            dict(
                voter=node,
                pvc_uid=claims[node],
                inventory_pod_uid=f"prepare-{node}",
                interrupted_pod_uid=f"old-{node}",
                resumed_pod_uid=f"new-{node}",
                checkpoint_sha256=str(node) * 64,
            )
            for node in voters
        ],
    )
    report["offline_writes"] = 3
    report["cold_catalog"] = dict(
        pvc_uids=[claims[n] for n in (1, 2, 3)], tables=7 if catalog else 1
    )
    for index, check in enumerate(report["rolling_checks"]):
        rows = [3, 5, 7, 7, 7, 7][index]
        check["tables"] = rows if catalog else 1
        if not catalog:
            check.update(group=17, local_rows_per_voter=rows)
    if catalog:
        report.update(backend="quepaxa-catalog", catalog_writes=8)
    else:
        report.update(
            group=17,
            writes=8,
            post_recovery_writes=1,
            isolated_reopens=[
                dict(voter=n, pvc_uid=claims[n], local_rows=7) for n in (4, 5, 6)
            ],
        )
    if audit == "kind-volume-recovery":
        report.update(
            writes=9,
            post_restore_writes=1,
            restored_envelopes=24,
            volumes=[
                dict(
                    voter=n,
                    source_uid=claims[n],
                    source_volume=f"source-{n}",
                    restored_uid=f"new-{n}",
                    restored_volume=f"restored-{n}",
                    sha256=str(n) * 64,
                    archive_bytes=100,
                )
                for n in range(1, 7)
            ],
        )
    return add_receipts(report)


@pytest.mark.parametrize(
    "section,field,value",
    [
        (None, "volumes", []),
        (None, "restored_envelopes", 23),
        (None, "post_restore_writes", True),
        (None, "writes", 8),
        (None, "post_recovery_writes", 0),
        (None, "offline_writes", 0),
        (None, "rotations", []),
        (None, "catalog_rotations", []),
        (None, "isolated_reopens", []),
        ("cold_catalog", "tables", True),
        ("cold_catalog", "pvc_uids", []),
        ("rolling_checks", "group", 18),
        ("rolling_checks", "local_rows_per_voter", 2),
        ("isolated_reopens", "pvc_uid", "pvc-5"),
        ("isolated_reopens", "local_rows", 6),
        ("volumes", "source_volume", "source-2"),
        ("volumes", "restored_volume", "source-6"),
        ("volumes", "source_uid", "pvc-2"),
        ("volumes", "restored_uid", "pvc-3"),
        ("volumes", "archive_bytes", 28),
        ("volumes", "archive_bytes", 2**40),
        ("volumes", "sha256", "0" * 64),
        ("volumes", "sha256", "2" * 64),
        ("volumes", "voter", True),
        ("volumes", "voter", 2),
    ],
)
def test_reject_inconsistent_volume_recovery(section, field, value):
    row = fleet_report()
    target = row[section] if section else row
    if isinstance(target, list):
        target = target[0]
    target[field] = value
    with pytest.raises(ValueError):
        qualify_report(row, None)


@pytest.mark.parametrize(
    "audit",
    [
        "kind-catalog-rotation",
        "kind-data-rotation",
        "kind-volume-recovery",
    ],
)
def test_restart_report_covers_rolling_inventory(audit):
    report = fleet_report(audit)
    qualify_report(report, None)
    qualify_report(json.loads(json.dumps(report)), None)
    for field, value in (
        ("voter", 2),
        ("voter", True),
        ("checkpoint_sha256", "2" * 64),
        ("checkpoint_sha256", ""),
        ("resumed_pod_uid", "old-2"),
        ("inventory_pod_uid", "old-2"),
        ("pvc_uid", "pvc-2"),
    ):
        changed = [
            dict(report["rotation_restarts"][0], **{field: value}),
            *report["rotation_restarts"][1:],
        ]
        with pytest.raises(ValueError):
            qualify_report(dict(report, rotation_restarts=changed), None)
    with pytest.raises(ValueError):
        qualify_report(dict(report, rotation_restarts=[]), None)
    report["rolling_checks"][-1]["pvc_uids"][1] = "unexpected"
    with pytest.raises(ValueError, match="inventory changed"):
        qualify_report(report, None)


def test_replay_requires_expected_build_drill_and_kind_context(tmp_path, capsys):
    report = dict(
        fleet_report(),
        environment="kind",
        started_at="2026-12-18T10:20:00Z",
        completed_at="2026-12-18T10:25:00Z",
    )
    path = tmp_path / "report.json"
    args = [
        str(path),
        "--audit",
        report["audit"],
        "--binary-sha256",
        report["binary_sha256"],
    ]
    path.write_text(json.dumps(report))
    replay(args)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "consistent" and result["report_sha256"] == digest
    replay([*args, "--report-sha256", digest])
    assert json.loads(capsys.readouterr().out) == result
    path.write_text(json.dumps(report) + "\n")
    with pytest.raises(SystemExit, match="2"):
        replay([*args, "--report-sha256", digest])
    for changes in [
        dict(environment="hosted"),
        dict(started_at="2026-12-18T10:26:00Z"),
        dict(completed_at=None),
        dict(binary_sha256="1" * 64),
    ]:
        path.write_text(json.dumps(dict(report, **changes)))
        with pytest.raises(SystemExit, match="2"):
            replay(args)
    path.write_text(json.dumps(report))
    with pytest.raises(SystemExit, match="2"):
        replay([*args, "--audit", "kind-data-rotation"])
    path.write_text('{"status":"failed",' + json.dumps(report)[1:])
    with pytest.raises(SystemExit, match="2"):
        replay(args)


def test_replay_rechecks_mounted_report_after_qualification(tmp_path, monkeypatch):
    from recovery import kind

    report = dict(
        fleet_report(),
        environment="kind",
        started_at="2026-12-18T10:20:00Z",
        completed_at="2026-12-18T10:25:00Z",
    )
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report))

    def replace_after_check(*args, **kwargs):
        qualify_report(*args, **kwargs)
        replacement = tmp_path / "copy"
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)

    monkeypatch.setattr(kind, "qualify_report", replace_after_check)
    with pytest.raises(SystemExit, match="2"):
        replay(
            [
                str(path),
                "--audit",
                report["audit"],
                "--binary-sha256",
                report["binary_sha256"],
            ]
        )


def multi_volume_report():
    report = fleet_report()
    for check in [report, *report["rolling_checks"]]:
        del check["group"]
        check["groups"] = [13, 9, 25]
    for check in report["rolling_checks"]:
        check["local_rows_per_voter"] *= 3
    for item in report["isolated_reopens"]:
        item["local_rows"] *= 3
    for key in (
        "writes",
        "offline_writes",
        "post_recovery_writes",
        "post_restore_writes",
    ):
        report[key] *= 3
    report["restored_envelopes"] = 48
    return add_receipts(report)


def test_multi_shard_kind_recovery_requires_owners_and_exact_range_order():
    report = multi_volume_report()
    qualify_report(report, report["binary_sha256"], shards=3)
    for voter in (4, 5, 6):
        paths = [r["store"] for r in report["rotations"] if r["voter"] == voter]
        assert (
            paths.count("data-apply-store")
            == paths.count("api-transaction-sessions")
            == 1
        )
        assert len(set(paths)) == len(paths) == 14
        for group in report["groups"]:
            assert f"group-{group}/node-{voter}/wal" in paths
            assert f"data-apply-groups/group-{group}" in paths
            assert f"group-{group}/table-db" in paths
            assert f"group-{group}/table-db/change_journal" in paths
    for i in range(len(report["rotations"])):
        with pytest.raises(ValueError):
            qualify_report(
                dict(
                    report,
                    rotations=report["rotations"][:i] + report["rotations"][i + 1 :],
                ),
                None,
            )
    with pytest.raises(ValueError):
        qualify_report(report, None, shards=1)
    with pytest.raises(ValueError):
        qualify_report(fleet_report(), None, shards=3)
    for groups in (
        [9, 13, 25],
        [13, 13, 25],
        [13, 9, True],
        [13, 9, 2**63],
        [13, 9],
        None,
    ):
        with pytest.raises(ValueError):
            qualify_report(dict(report, groups=groups), None)
    with pytest.raises(ValueError):
        qualify_report(dict(report, group=13), None)
    report["rolling_checks"][-1]["groups"].reverse()
    with pytest.raises(ValueError):
        qualify_report(report, None)


def test_kind_drill_checks_every_range_on_every_voter(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.shards = 3
    drill.table_id = 41
    drill.docs = {}
    snapshot = dict(
        tables=[dict(table_id=41, name="docs")],
        ranges=[
            dict(table_id=41, group_id=group, start_key=start, end_key=end)
            for group, start, end in [(9, "6", "c"), (13, "", "6"), (25, "c", None)]
        ],
        placement_intents=[
            dict(record=dict(group_id=g, local_node_id=n))
            for n in data.DATA
            for g in (13, 9, 25)
        ],
    )
    paths = []

    def request(api, node, method, path, *args):
        if method == "POST":
            return 200, json.dumps(snapshot)
        paths.append((node, path))
        key = path.split("/documents/")[1].split("?")[0]
        return 200, json.dumps({"body": drill.docs[key]})

    monkeypatch.setattr(data, "request", request)
    drill.groups = drill.placement()
    assert drill.groups == (13, 9, 25)
    monkeypatch.setattr(drill, "call", lambda *args: (201, b""))
    drill.write(4)
    for node in data.DATA:
        drill.check_rows(node, local=True)
    assert len(paths) == 9
    for node in data.DATA:
        for group, key in ((13, "0:row0"), (9, "8:row0"), (25, "z:row0")):
            assert (
                node,
                f"/internal/v1/groups/{group}/tables/docs/documents/{key}?read_consistency=stale",
            ) in paths
    snapshot["placement_intents"].pop()
    assert drill.placement() is None
    snapshot["ranges"][0]["end_key"] = "f"
    with pytest.raises(RuntimeError, match="ranges"):
        drill.placement()


def test_kind_loopback_retry_is_limited_to_address_exhaustion(monkeypatch):
    import errno
    import subprocess
    import kind_encrypted_data as data
    import kind_encrypted_voters as voters

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.docs = {"row0": "expected"}
    pauses = []
    monkeypatch.setattr(data.time, "sleep", pauses.append)
    calls = iter([errno.EADDRNOTAVAIL, errno.ECONNREFUSED])

    def unavailable(*args):
        raise data.URLError(OSError(next(calls), "loopback"))

    monkeypatch.setattr(drill, "call", unavailable)
    with pytest.raises(data.URLError) as exc:
        drill.check_rows(4)
    assert exc.value.reason.errno == errno.ECONNREFUSED
    assert pauses == [1]

    errors = iter(["connect: can't assign requested address", "forbidden"])

    def get_pod(cmd):
        assert "get" in cmd
        raise subprocess.CalledProcessError(1, cmd, stderr=next(errors))

    monkeypatch.setattr(voters, "run", get_pod)
    with pytest.raises(subprocess.CalledProcessError) as exc:
        drill.connect(4)
    assert exc.value.stderr == "forbidden"
    assert pauses == [1, 1]


@pytest.mark.parametrize("suffix", ["", "/change_journal"])
def test_matching_primary_only_receipts_cannot_qualify_indexed_replica(suffix):
    targets = [("primary", f"group-91/table-db{suffix}", "owner")]

    def receipt(generation, enrollment):
        row = report(generation)
        row["index_format"] = enrollment
        row["wrapping_key_id"] = f"3-primary-{generation}"
        row["key_dependency"].update(
            member="owner", key_reference=row["wrapping_key_id"]
        )
        return json.dumps(row)

    with pytest.raises(ValueError, match="graph enrollment"):
        rotation_evidence(receipt(1, "primary"), receipt(2, "primary"), 3, targets)
    [item] = rotation_evidence(receipt(1, "graph"), receipt(2, "graph"), 3, targets)
    assert item["index_format"] == "graph"
    assert item["required_wal_cipher"] == "aes256-gcm"


@pytest.mark.parametrize(
    "path",
    [
        "wal",
        "metadata/metadata-apply-store",
        "api-transaction-sessions",
        "data-apply-store",
        "data-apply-groups/group-9",
        "group-9/node-4/raft-log/state-wal",
        "group-9/node-4/wal",
        "group-9/node-4-quepaxa-epoch-2/wal",
        "quepaxa-history-archives/9-2/wal",
        "quepaxa-history-archives/" + "ab" * 32 + "/9-2/wal",
    ],
)
def test_standalone_replica_rejects_index_enrollment(path):
    from recovery.key_dependency import EnvelopeDependency

    for target in (path, "/disk/replicas/" + path):
        EnvelopeDependency.check_replica_policy(report(1), target)
        with pytest.raises(ValueError, match="primary enrollment"):
            EnvelopeDependency.check_replica_policy(
                dict(report(1), index_format="graph"), target
            )


def test_unrelated_archive_directory_has_no_replica_role():
    from recovery.key_dependency import EnvelopeDependency

    for enrollment in ("primary", "graph"):
        EnvelopeDependency.check_replica_policy(
            dict(report(1), index_format=enrollment), "archive/unrelated/wal"
        )


def test_catalog_owner_requires_primary_enrollment_on_detached_disk():
    from recovery.key_dependency import EnvelopeDependency
    from recovery.quepaxa import catalog_targets

    for target in catalog_targets(1, "54" * 32):
        path = "retained/voter-1/" + target.role
        EnvelopeDependency.check_replica_policy(report(1), path, owner=target.owner)
        with pytest.raises(ValueError, match="primary enrollment"):
            EnvelopeDependency.check_replica_policy(
                dict(report(1), index_format="graph"), path, owner=target.owner
            )


@pytest.mark.parametrize("fault", ["unreadable", "unavailable", "missing-ring"])
@pytest.mark.parametrize("step", ["interrupt", "resume"])
def test_preflights_later_stores_before_any_mutation(tmp_path, fault, step):
    cli = tmp_path / "cli"
    cli.write_text("""#!/bin/sh
set -eu
if test "$2" = rewrap-directory-primary; then
    touch mutation
elif test "$4" = projection; then
    if test "$FAULT" = unavailable; then
        echo 'antfly storage: failed (error.Unavailable)' >&2
        exit 1
    elif test "$FAULT" = unreadable; then
        exit 2
    fi
fi
""")
    cli.chmod(0o700)
    targets = [
        ("wal", "wal", "journal"),
        ("metadata", "metadata/metadata-apply-store", "projection"),
    ]
    for directory in ("old", "current"):
        (tmp_path / directory).mkdir()
        for role, _, _ in targets:
            if (
                fault == "missing-ring"
                and directory == "current"
                and role == "metadata"
            ):
                continue
            (tmp_path / directory / role).write_text("fixture")
    _, first, resume = rotation_scripts(str(cli), targets, require_marker=False)
    script = (
        (first if step == "interrupt" else resume)
        .replace("/old/", "old/")
        .replace("/current/", "current/")
    )
    result = subprocess.run(
        ["sh", "-c", script], cwd=tmp_path, env={"FAULT": fault}, capture_output=True
    )
    assert result.returncode != 0
    assert not (tmp_path / "mutation").exists()
