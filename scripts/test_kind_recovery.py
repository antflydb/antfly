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
from http.client import IncompleteRead
from urllib.error import URLError

import pytest
from blake3 import blake3

from test_kind_receipts import add_receipts

from recovery.archives import lite_probe_digest
from recovery.key_dependency import EnvelopeDependency
from recovery.kind import replay, qualify_report, rotation_evidence, rotation_scripts


CLUSTER_UID = "dc89459c-6b76-471b-942c-770d5c372191"
RECREATED_UID = "87d322a0-27d6-4644-be41-9693ed88908c"


def node_roster():
    # Deliberately independent of the one- and three-shard fixtures.
    return [
        dict(
            name="restore-fixture-" + name,
            uid=f"14c79990-dd85-4ba8-887a-{index:012d}",
            role="control-plane" if index == 0 else "worker",
        )
        for index, name in enumerate(("control-plane", "worker", "worker2", "worker3"))
    ]


def observed_nodes():
    items = []
    for node in node_roster():
        labels = {"kubernetes.io/hostname": node["name"]}
        if node["role"] == "control-plane":
            labels["node-role.kubernetes.io/control-plane"] = ""
        items.append(
            dict(metadata=dict(name=node["name"], uid=node["uid"], labels=labels))
        )
    return dict(apiVersion="v1", kind="NodeList", metadata={}, items=items)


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
        rekey_to_verified_archive_seconds=0.125,
        rekey_to_verified_restore_seconds=0.5,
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
            "unsupported_rekey_cipher": "UnsupportedBackupEncryption",
            "stale_restore_pin": "SourceFileChanged",
            "torn_successor": "EndOfStream",
            "archive_key_on_destination": "Unavailable",
            "no_destination_key": "LiteFileKeyRequired",
        },
        archive_sha256=archive["sha256"],
        restored_sha256=file["sha256"],
        document_sha256="e" * 64,
        lite_restore=dict(
            file_key_required=True,
            file_protection=file.copy(),
            lite_probe_sha256=lite_probe_digest("record", "e" * 64),
        ),
    )


@pytest.mark.parametrize(
    "section,field,value",
    [
        (None, "audit", None),
        (None, "audit", "unknown"),
        (None, "archive_sha256", "1" * 64),
        (None, "restored_sha256", "2" * 64),
        (None, "original_archive", {}),
        (None, "rejections", {}),
        ("rejections", "no_destination_key", "FileNotFound"),
        ("rejections", "torn_successor", "Unavailable"),
        ("rejections", "wrong_rekey_pin", "Unavailable"),
        ("rejections", "unsupported_rekey_cipher", "Unavailable"),
        ("rejections", "stale_restore_pin", "Unavailable"),
        ("original_archive", "sha256", "b" * 64),
        ("original_archive", "key_dependency", {}),
        ("original_archive", "wrapping_key_id", "replacement"),
        ("lite_restore", "file_key_required", 1),
        ("lite_restore", "file_protection", {}),
        ("lite_restore", "lite_probe_sha256", "2" * 64),
        ("lite_restore", "lite_probe_sha256", lite_probe_digest("other", "e" * 64)),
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


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("archive", "key_dependencies", [{"key_reference": "retired"}]),
        ("original_archive", "wrappers", [{"wrapping_key_id": "retired"}]),
        ("archive", "archive_cipher", "unexpected"),
        ("file_protection", "payload_key_id", "retired"),
    ],
)
def test_lite_rejects_out_of_scope_retained_evidence(section, field, value):
    report = lite_report()
    report[section][field] = value
    if section == "file_protection":
        report["lite_restore"][section][field] = value
    with pytest.raises(ValueError):
        qualify_report(report, None)


@pytest.mark.parametrize("source", ["archive", "original_archive"])
def test_kind_lite_scan_cannot_be_an_archive(source):
    row = lite_report()
    digest = row[source]["sha256"]
    row["restored_sha256"] = digest
    row["file_protection"]["sha256"] = digest
    row["lite_restore"]["file_protection"]["sha256"] = digest
    with pytest.raises(ValueError, match="inconsistent kind Lite"):
        qualify_report(row, None)


def test_kind_lite_reader_and_scan_must_match_the_published_destination():
    row = lite_report()
    row["file_protection"]["sha256"] = "9" * 64
    row["lite_restore"]["file_protection"]["sha256"] = "9" * 64
    with pytest.raises(ValueError, match="inconsistent kind Lite"):
        qualify_report(row, None)


@pytest.mark.parametrize("section", ["archive", "original_archive", "file_protection"])
def test_kind_lite_rejects_matching_empty_digest(section):
    row = lite_report()
    digest = hashlib.sha256(b"").hexdigest()
    row[section]["sha256"] = digest
    if section == "archive":
        row["archive_sha256"] = digest
    if section == "file_protection":
        row["restored_sha256"] = digest
        row["lite_restore"][section]["sha256"] = digest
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


@pytest.mark.parametrize(
    "field", ["rekey_to_verified_archive_seconds", "rekey_to_verified_restore_seconds"]
)
@pytest.mark.parametrize(
    "invalid", [None, "3", True, 0, -1, float("nan"), float("inf")]
)
def test_kind_lite_rekey_requires_positive_timing(field, invalid):
    row = lite_report()
    if invalid is None:
        del row[field]
    else:
        row[field] = invalid
    with pytest.raises(ValueError, match="rekey timings"):
        qualify_report(row, None)


@pytest.mark.parametrize("elapsed", [0.125, 0.1, 1, 2])
def test_kind_lite_rekey_requires_ordered_intervals_within_drill(elapsed):
    row = dict(
        lite_report(),
        environment="kind",
        cluster="restore-fixture",
        cluster_uid=CLUSTER_UID,
        started_at="2026-12-18T10:20:00Z",
        completed_at="2026-12-18T10:20:00Z",
    )
    # UTC reports carry whole seconds, but the timer is monotonic.
    qualify_report(row, None)
    row["rekey_to_verified_restore_seconds"] = elapsed
    with pytest.raises(ValueError, match="rekey timings"):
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
    empty = hashlib.sha256(b"").hexdigest()
    for invalid in (None, "", digest.upper(), digest[:-1], empty):
        with pytest.raises(ValueError, match="SHA-256"):
            qualify_report(dict(report, binary_sha256=invalid), None)


def report(gen):
    ref = f"3-wal-{gen}"
    return dict(
        format="directory_key",
        store_id="ab" * 16,
        sha256=str(gen) * 64,
        wal_controls=dict(wal_protection="a" * 64, wal_current="b" * 64),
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


def auth_report(node, offset=0):
    row = report(1)
    row.pop("wal_controls")
    row.update(
        store_id=f"{offset + 100 + node:032x}",
        sha256=f"{offset + 100 + node:064x}",
        wrapping_key_id=f"{node}-auth",
    )
    row["key_dependency"].update(
        member=f"antfly/auth-store/v1/{offset + 200 + node:032x}",
        key_reference=f"{node}-auth",
    )
    return row


def pod_log(receipt):
    row = receipt.copy()
    controls = row.pop("wal_controls")
    return "\n".join(
        [json.dumps(row)]
        + [
            json.dumps(
                dict(
                    format="directory_manifest_artifact",
                    kind=kind,
                    manifest_id=0,
                    sequence=0,
                    aes256_gcm_frames=0,
                    sha256=pin,
                    envelope_sha256=row["sha256"],
                )
            )
            for kind, pin in controls.items()
        ]
    )


def test_condensed_checkpoint_cannot_replace_native_controls():
    with pytest.raises(ValueError, match="control encoding"):
        rotation_evidence(
            pod_log(report(1)), json.dumps(report(2)), 3, [("wal", "wal", "journal")]
        )


def check(*reports):
    return rotation_evidence(
        "progress\n" + pod_log(reports[0]),
        "\n".join(map(pod_log, reports[1:])),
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
    assert item["wal_controls"] == report(1)["wal_controls"]


def test_rotation_rejects_changed_wal_control():
    after = report(2)
    after["wal_controls"]["wal_current"] = "c" * 64
    with pytest.raises(ValueError, match="changed WAL controls"):
        check(report(1), after)


@pytest.mark.parametrize(
    "field,value",
    [
        ("store_id", "ef" * 16),
        ("index_format", "graph"),
        ("required_wal_cipher", None),
        ("sha256", "1" * 64),
        ("sha256", None),
        ("sha256", "z" * 64),
        ("sha256", hashlib.sha256(b"").hexdigest()),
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


def local_rotation_scripts(root, cli, targets):
    for _, path, _ in targets:
        directory = root / "replicas" / path
        (directory / "wal").mkdir(parents=True)
        (directory / "wal/index").touch()
        (directory / "wal.protection").touch()
    return tuple(
        script.replace("/disk/replicas/", "replicas/")
        for script in rotation_scripts(str(cli), targets)
    )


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
if test "$2" = verify-directory-manifest; then exit 0; fi
if test "$2" = rewrap-directory-primary; then
    touch rotated
elif test -f rotated && test "$5" = "$OLD"; then
    echo "$MESSAGE" >&2
    exit "$CODE"
fi
"""
    )
    cli.chmod(0o700)
    prepare, first, resume = local_rotation_scripts(
        tmp_path, cli, [("wal", "directory", "journal")]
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


def test_all_kind_voters_keep_independent_auth_across_rotation(monkeypatch):
    import kind_encrypted_data as data
    import kind_encrypted_voters as voters

    drill = data.DataDrill("unused", "fixture", "fixture")
    secrets = {}

    def create(kind, name, **fields):
        if kind == "Secret":
            secrets[name] = fields["stringData"]

    monkeypatch.setattr(drill, "create", create)
    monkeypatch.setattr(drill, "connect", lambda _: None)
    monkeypatch.setattr(drill, "check", lambda: None)
    enrolled = []
    monkeypatch.setattr(drill, "wait_for_registration", lambda: data.DATA)
    monkeypatch.setattr(drill, "enroll_store_roots", enrolled.append)
    for module in (voters, data):
        monkeypatch.setattr(module, "run", lambda _: "127.0.0.1")
    drill.start()
    assert enrolled == [data.DATA]
    password = "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"
    assert password not in secrets["peers"]
    assert secrets["bootstrap"][password] == drill.api.credentials[password]
    for node in drill.diagnostic_nodes:
        old, new = (secrets[f"voter-{node}-{gen}"] for gen in (1, 2))
        assert old["auth"] == new["auth"]
        assert json.loads(new["auth"])["active"] == f"{node}-auth"
        roles = voters.CATALOG_STORES if node in voters.NODES else data.ROLES
        assert all(old[role] != new[role] for role in roles)
        for generation in (1, 2):
            pod = drill.voter_pod(node, generation)["spec"]["containers"][0]
            env = {item["name"]: item["value"] for item in pod["env"]}
            assert env["ANTFLY_AUTH_DIRECTORY_KEYRING"] == "/current/auth"
            sources = [item["secretRef"]["name"] for item in pod["envFrom"]]
            assert ("bootstrap" in sources) == (generation == 1)


def test_kind_auth_checks_durable_owner_and_retains_no_credentials(monkeypatch):
    import base64
    import zlib

    import kind_encrypted_voters as voters

    drill = voters.Drill("unused", "fixture", "fixture")
    row = auth_report(4)
    owner = row["key_dependency"]["member"]
    checkpoint = (
        b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(owner.split("/")[-1])
    )
    checkpoint += zlib.crc32(checkpoint).to_bytes(4, "little")
    account_reads = []

    def execute(cmd):
        if cmd[-2] == "base64":
            assert cmd[-1] == voters.AUTH_ROOT + "/root_identity.checkpoint"
            return base64.b64encode(checkpoint).decode() + "\n"
        assert cmd[-4:] == [
            "verify-directory-key",
            voters.AUTH_ROOT + "/directory.key",
            owner,
            "/current/auth",
        ]
        return json.dumps(dict(row, secret="discard"))

    monkeypatch.setattr(voters, "run", execute)
    monkeypatch.setattr(
        voters, "verify_account", lambda address, _: account_reads.append(address)
    )
    drill.verify_auth(4, "source")
    drill.verify_auth(4, "restored")
    assert drill.auth[4] == row
    assert account_reads == ["source", "restored"]
    row["sha256"] = "b" * 64
    with pytest.raises(RuntimeError, match="auth enrollment changed"):
        drill.verify_auth(4, "changed")


@pytest.mark.parametrize("anonymous,authorized", [(200, 200), (403, 302), (401, 200)])
def test_kind_account_probe_requires_denial_then_direct_read(
    monkeypatch, anonymous, authorized
):
    from types import SimpleNamespace

    import kind_encrypted_voters as voters

    requests = []

    class Connection:
        def __init__(self, address, timeout):
            assert address == "127.0.0.1:12345"
            assert timeout > 0

        def request(self, method, path, headers):
            assert (method, path) == ("GET", "/auth/v1/me")
            requests.append("Authorization" in headers)

        def getresponse(self):
            return SimpleNamespace(
                status=authorized if requests[-1] else anonymous,
                read=lambda: b'{"username":"admin"}',
            )

        def close(self):
            pass

    monkeypatch.setattr(voters, "HTTPConnection", Connection)
    if anonymous == 200 or authorized != 200:
        with pytest.raises(RuntimeError):
            voters.verify_account("127.0.0.1:12345", "fixture")
    else:
        voters.verify_account("127.0.0.1:12345", "fixture")
    assert requests == ([False] if anonymous == 200 else [False, True])


def test_cold_launch_mounts_only_replacement_key(monkeypatch):
    from kind_encrypted_voters import Drill

    drill = Drill("unused", "fixture", "fixture")
    drill.binary = "a" * 64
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
    assert resumed["initContainers"][0]["command"][-1].endswith("\nresume")
    assert "initContainers" not in cold
    assert [v["secret"]["secretName"] for v in cold["volumes"] if "secret" in v] == [
        "voter-4-2"
    ]
    assert cold["volumes"][0]["persistentVolumeClaim"]["claimName"] == "voter-4"


@pytest.mark.parametrize(
    "step,code", [("prepare-rotation", 77), ("interrupt-rotation", 78), ("rotate", 0)]
)
def test_kind_rotation_checks_each_init_binary_before_storage(
    monkeypatch, tmp_path, step, code
):
    import shutil
    import kind_encrypted_voters as voters

    drill = voters.Drill("unused", "fixture", "fixture")
    cli = tmp_path / "fixture cli"
    cli.write_text("candidate")
    monkeypatch.setattr(voters, "CLI", str(cli))
    monkeypatch.setattr(drill, "rotation", lambda node: ("echo invoked > marker",) * 3)
    with pytest.raises(ValueError, match="SHA-256"):
        drill.voter_pod(1, 2, rotation_step=step)
    drill.binary = hashlib.sha256(cli.read_bytes()).hexdigest()
    pod = drill.voter_pod(1, 2, rotation_step=step)
    command = pod["spec"]["initContainers"][0]["command"]
    if not shutil.which("sha256sum"):  # macOS without GNU coreutils
        command[-1] = 'sha256sum() { shasum -a 256 "$@"; }\n' + command[-1]

    def run():
        return subprocess.run(command, cwd=tmp_path, capture_output=True).returncode

    marker = tmp_path / "marker"
    cli.write_text("different build under the same tag")
    assert run() == 44
    assert not marker.exists()
    cli.unlink()
    assert run() == 44
    assert not marker.exists()
    cli.write_text("candidate")
    assert run() == code
    assert marker.read_text() == "invoked\n"


def test_kind_lite_checks_the_candidate_before_export(monkeypatch):
    from types import SimpleNamespace
    import kind_encrypted_recovery as lite

    def kubectl(command, **options):
        if "exec" in command:
            assert command[-4:] == [
                "exporter",
                "--",
                "sha256sum",
                "/usr/local/bin/antfly",
            ]
            return SimpleNamespace(stdout="a" * 64 + "  /usr/local/bin/antfly")
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(lite.subprocess, "run", kubectl)
    with pytest.raises(RuntimeError, match="binary changed"):
        lite.drill("unused", "fixture", "fixture", expected_binary="b" * 64)


@pytest.mark.parametrize(
    "drift, error, clock_samples",
    [
        (None, None, 3),
        ("archive", "archive digest or size mismatch", 2),
        ("original", "original archive replaced", 2),
        ("published", "destination replaced", 2),
        ("scanned", "destination replaced", 2),
        ("hardlink", "private nonempty mounted file", 2),
        ("empty", "private nonempty mounted file", 2),
        ("wrong_path", "unexpected checksum output", 2),
        ("rotate_size", "rekey changed payload size", 1),
        ("restore_size", "archive replaced", 2),
        ("rotate_binary", "binary changed", 0),
        ("restore_binary", "binary changed", 2),
        ("reader_binary", "binary changed", 2),
    ],
)
def test_kind_lite_times_first_verified_replacement(
    monkeypatch, drift, error, clock_samples
):
    from types import SimpleNamespace
    import kind_encrypted_recovery as lite

    fixture = lite_report()
    original = fixture["original_archive"]
    replacement = fixture["archive"]
    file = fixture["file_protection"]
    digests = {
        "/usr/local/bin/antfly": fixture["binary_sha256"],
        "/vault/original.afe": original["sha256"],
        "/vault/new.afe": replacement["sha256"],
        "/recovered/database.aflite": file["sha256"],
    }
    events = []
    denials = iter(
        (
            "wrong_rekey_pin",
            "unsupported_rekey_cipher",
            "old_key_on_successor",
            "new_key_on_original",
            "torn_successor",
            "stale_restore_pin",
            "archive_key_on_destination",
            "no_destination_key",
        )
    )
    observed = {}
    active_keys = set()
    expected_keys = {
        "exporter": {"writer", "original"},
        "rotate": {"original", "replacement"},
        "restore": {"replacement", "destination"},
        "reader": {"destination"},
    }

    def clock():
        events.append("sample")
        return len(events) / 4

    def kubectl(command, **kwargs):
        if "exec" not in command:
            if command[-3:] == ["create", "-f", "-"]:
                manifest = json.loads(kwargs["input"])
                name = manifest["metadata"]["name"]
                if manifest["kind"] == "Secret":
                    ring = json.loads(manifest["stringData"]["ring"])
                    assert ring["active"] == name
                    assert [item["id"] for item in ring["keys"]] == [name]
                    active_keys.add(name)
                elif manifest["kind"] == "Pod":
                    mounted = {
                        volume["secret"]["secretName"]
                        for volume in manifest["spec"]["volumes"]
                        if "secret" in volume
                    }
                    assert mounted == expected_keys[name]
                    assert mounted <= active_keys
                    if name in ("restore", "reader"):
                        assert mounted == active_keys
            elif command[-3:-1] == ["delete", "secret"]:
                active_keys.remove(command[-1])
            return SimpleNamespace(stdout="")
        role = command[command.index("--") - 1]
        args = command[command.index("--") + 1 :]
        output = ""
        if "cat >batch.json" in args:
            observed.update(json.loads(kwargs["input"])["inserts"])
        elif args[0] == "sha256sum":
            assert args[1] == "/usr/local/bin/antfly"
            digest = "9" * 64 if drift == role + "_binary" else digests[args[1]]
            output = f"{digest}  {args[1]}\n"
        elif args[0] == "sh" and "sha256sum" in args[2]:
            assert 'test -f "$1"; test ! -L "$1"' in args[2]
            assert 'stat -c "%h %s" "$1"' in args[2]
            path = args[-1]
            digest = digests[path]
            metadata = "1 100"
            if path == "/vault/original.afe" and role == "restore":
                if drift == "original":
                    digest = "9" * 64
            elif path in ("/vault/new.afe", "/recovered/database.aflite"):
                if path == "/recovered/database.aflite" and (
                    (drift == "published" and role == "restore")
                    or (drift == "scanned" and "scan" in events)
                ):
                    digest = "9" * 64
                if role == "reader":
                    if drift == "hardlink":
                        metadata = "2 100"
                    elif drift == "empty":
                        metadata = "1 0"
                    elif drift == "wrong_path":
                        path = "/recovered/another.aflite"
                events.append(role + "-digest")
            output = f"{metadata}\n{digest}  {path}\n"
        elif args[0] == "sh" and kwargs.get("capture_output"):
            control = next(denials)
            events.append(control)
            if control == "unsupported_rekey_cipher":
                assert args[-4:] == [
                    "--source-sha256",
                    original["sha256"],
                    "--cipher",
                    "unsupported",
                ]
            name = "lite" if "lite" in args else "cli"
            reason = fixture["rejections"][control]
            return SimpleNamespace(
                stdout=b"", stderr=f"antfly {name}: failed (error.{reason})".encode()
            )
        elif args[0] == "sh" and 'test ! -e "$1"' in args[2]:
            assert 'test ! -L "$1"' in args[2]
            if role == "rotate":
                assert args[-1] == "/vault/new.afe"
                events.append("unpublished")
            else:
                assert args[-1] == "/recovered/database.aflite"
                events.append("unrestored")
        elif "rekey" in args:
            assert args[-2:] == ["--source-sha256", original["sha256"]]
            events.append("rekey")
        elif "verify" in args:
            archive = original if role == "exporter" else replacement
            row = dict(archive, format="afe", payload_bytes=1)
            if drift == "archive" and role == "restore":
                row["size_bytes"] += 1
            if drift == role + "_size":
                row["payload_bytes"] += 1
            output = json.dumps(row)
        elif "lookup" in args:
            events.append("cold-read")
            output = json.dumps(
                dict(found=True, _id="record", _source=observed["record"])
            )
        elif "inspect" in args:
            events.append("scan")
            output = json.dumps(
                dict(
                    source=dict(
                        format="lite", sha256=file["sha256"], file_protection=file
                    ),
                    inventory=dict(documents=1),
                    completeness=dict(
                        scan_complete=True,
                        counts_complete=True,
                        dependency_analysis_complete=True,
                    ),
                )
            )
        return SimpleNamespace(stdout=output, returncode=0)

    monkeypatch.setattr(lite, "subprocess", SimpleNamespace(run=kubectl, PIPE=-1))
    monkeypatch.setattr(lite, "time", SimpleNamespace(monotonic=clock))
    if drift:
        with pytest.raises(RuntimeError, match=error):
            lite.drill("unused", "fixture", "fixture")
        assert ("cold-read" in events) == (drift == "scanned")
        assert events.count("sample") == clock_samples
        return
    result = lite.drill("unused", "fixture", "fixture")
    qualify_report(result, fixture["binary_sha256"])
    assert events.count("unpublished") == 2
    assert events.count("unrestored") == 3
    start, archive, end = [i for i, event in enumerate(events) if event == "sample"]
    assert events[start - 2 : start + 2] == [
        "unsupported_rekey_cipher",
        "unpublished",
        "sample",
        "rekey",
    ]
    assert events[archive - 1] == "rotate-digest"
    assert result["restored_sha256"] == file["sha256"]
    assert events[end - 3 : end] == ["cold-read", "scan", "reader-digest"]
    assert result["rekey_to_verified_archive_seconds"] == (archive - start) / 4
    assert result["rekey_to_verified_restore_seconds"] == (end - start) / 4


def test_data_rotation_binds_session_store_to_each_replica(monkeypatch):
    import base64

    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (12,)
    index = 5
    prefix = bytes(32)
    clone = False
    corrupt = False

    def read(command):
        import zlib

        node = int(command[command.index("exec") + 1].split("-")[-1])
        assert f"group-12/node-{node}/quepaxa-applied.v1" in command[-1]
        root = (
            b"AFROOTI1" + (1).to_bytes(4, "little") + bytes([4 if clone else node]) * 16
        )
        root += (zlib.crc32(root) ^ int(corrupt)).to_bytes(4, "little")
        raw = (
            b"QPC2"
            + (12).to_bytes(8, "little")
            + (7).to_bytes(8, "little")
            + index.to_bytes(8, "little")
            + prefix
        )
        raw += blake3(raw).digest()
        return b"\n".join(map(base64.b64encode, (root, raw)))

    monkeypatch.setattr(data, "run", read)
    for node in data.DATA:
        stores = drill.stores(node)
        assert len(stores) == 6
        assert (
            "primary",
            "api-transaction-sessions",
            "antfly/data-sessions/v1/" + bytes([node]).hex() * 16,
        ) in stores

    prefix = bytes([1]) * 32
    with pytest.raises(ValueError, match="conflicting QuePaxa log prefix"):
        drill.stores(5)
    index = 6
    drill.stores(4)
    index = 5
    with pytest.raises(RuntimeError, match="regressed"):
        drill.stores(4)
    clone = True
    with pytest.raises(RuntimeError, match="voter root"):
        drill.stores(5)
    corrupt = True
    with pytest.raises(ValueError, match="root checkpoint"):
        drill.stores(4)


@pytest.mark.parametrize("tag", [b"QPC2", b"QPC4", b"QPC6"])
def test_settled_checkpoint_accepts_applied_journals(tag):
    from recovery.quepaxa import applied_checkpoint

    raw = tag + b"".join(i.to_bytes(8, "little") for i in (12, 7, 5)) + bytes(32)
    raw += blake3(raw).digest()
    assert applied_checkpoint(raw, 12, allow_restored=False) == (7, 5)
    with pytest.raises(ValueError):
        applied_checkpoint(raw + bytes(40), 12)


@pytest.mark.parametrize("tag", [b"QPC3", b"QPC5", b"QPC7", b"QPR1", b"QPR2"])
@pytest.mark.parametrize("base", [0, 5, 6])
def test_settled_checkpoint_requires_completed_snapshot(tag, base):
    from recovery.quepaxa import applied_checkpoint

    raw = tag + b"".join(i.to_bytes(8, "little") for i in (12, 7, 5))
    raw += bytes(32) + base.to_bytes(8, "big") + bytes(32)
    raw += blake3(raw).digest()
    if tag.startswith(b"QPC") and base == 5:
        with pytest.raises(ValueError):
            applied_checkpoint(raw, 12, allow_restored=False)
        assert applied_checkpoint(raw, 12) == (7, 5)
        with pytest.raises(ValueError):
            applied_checkpoint(raw, 13)
        with pytest.raises(ValueError):
            applied_checkpoint(raw[:-1], 12)
    else:
        with pytest.raises(ValueError):
            applied_checkpoint(raw, 12)


def kind_data_stores(nodes):
    return {
        node: dict(
            store_id=node,
            node_id=node,
            live=True,
            status_generation=1,
            reporter_incarnation=1,
            replica_root_incarnation=2**100 + node,
            replica_root_public_key=[node] * 32,
        )
        for node in nodes
    }


def test_kind_data_waits_for_live_reports_before_create(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    stores = list(kind_data_stores(data.DATA).values())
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
        if len(seen) == 6:
            rows[0]["replica_root_incarnation"] = 0
        if len(seen) >= 8:
            rows[0]["status_generation"] = 2
        if len(seen) >= 9:
            rows[1]["status_generation"] = 2
        if len(seen) >= 10:
            rows[2]["status_generation"] = 2
        return 200, json.dumps(
            dict(status=dict(metadata_incarnation=drill.incarnation), stores=rows)
        )

    monkeypatch.setattr(data, "request", snapshot)
    monkeypatch.setattr(data.time, "sleep", lambda seconds: None)
    assert set(drill.wait_for_registration()) == set(data.DATA)
    assert len(seen) == 10
    monkeypatch.setattr(data, "request", lambda *args: (403, b""))
    with pytest.raises(RuntimeError, match="HTTP 403"):
        drill.wait_for_registration()


@pytest.mark.parametrize("fault", ["catalog", "owner", "duplicate"])
def test_kind_data_rejects_unrelated_registration(monkeypatch, fault):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    stores = list(kind_data_stores(data.DATA).values())
    status = dict(metadata_incarnation=drill.incarnation)
    if fault == "catalog":
        status["metadata_incarnation"] = "foreign"
    elif fault == "owner":
        stores[0]["node_id"] = data.DATA[1]
    else:
        stores.append(stores[0])
    raw = json.dumps(dict(status=status, stores=stores))
    monkeypatch.setattr(data, "request", lambda *args: (200, raw))
    with pytest.raises(RuntimeError, match="unexpected"):
        drill.wait_for_registration()


def test_kind_data_enrollment_matches_packaged_root_proof(tmp_path):
    """Check the actual CLI encoder without contacting a cluster."""
    import os
    from pathlib import Path
    from tempfile import TemporaryDirectory

    import kind_encrypted_data as data

    if not os.environ.get("ANTFLY_BIN"):
        pytest.skip("requires packaged CLI")
    binary = Path(os.environ["ANTFLY_BIN"]).resolve(strict=True)
    incarnation = "a1" * 16
    node = data.DATA[0]
    with TemporaryDirectory(dir=tmp_path) as directory:
        command = [
            binary,
            "internal",
            "store-root",
            "proof",
            "--replica-root-dir",
            directory,
            "--metadata-incarnation",
            incarnation,
            "--node-id",
            str(node),
            "--store-id",
            str(node),
        ]
        # Only an explicit replacement may initialize an empty local root.
        # The ordinary drill enrolls the established identity without it.
        replacement = json.loads(
            subprocess.check_output([*command, "--replaces-root", "1"], timeout=30)
        )
        proof = json.loads(subprocess.check_output(command, timeout=30))
        identity = replacement["identity"]
        store = {
            "replica_root_incarnation": int(identity["root_incarnation"]),
            "replica_root_public_key": list(bytes.fromhex(identity["public_key"])),
        }
        assert proof["identity"] == identity
        assert data._owned_root_proof(proof, node, store, incarnation)
        assert not data._owned_root_proof(replacement, node, store, incarnation)


@pytest.fixture
def kind_data_proofs(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    stores = kind_data_stores(data.DATA)
    # Match the public CLI wire widths. The live enrollment endpoint owns
    # signature verification, so these signatures are synthetic.
    proofs = {}
    for node, store in stores.items():
        verifier = bytes([0xA0 + node]) * 2592
        proofs[node] = dict(
            identity=dict(
                metadata_incarnation=drill.incarnation,
                node_id=node,
                store_id=node,
                root_incarnation=str(store["replica_root_incarnation"]),
                public_key=bytes(store["replica_root_public_key"]).hex(),
                pq_key_id=hashlib.sha256(
                    b"antfly/root-key/v2/ml-dsa-87" + verifier
                ).hexdigest(),
            ),
            signature="ac" * 64,
            mldsa87=dict(public_key=verifier.hex(), signature="cd" * 4627),
        )
    stores[4]["replica_root_public_key"] = chr(4) * 32
    signed = []

    def sign(args):
        node = int(args[-1])
        assert args == drill.kube + [
            "exec",
            f"voter-{node}",
            "--",
            data.CLI,
            "internal",
            "store-root",
            "proof",
            "--replica-root-dir",
            "/disk/replicas",
            "--metadata-incarnation",
            drill.incarnation,
            "--node-id",
            str(node),
            "--store-id",
            str(node),
        ]
        signed.append(node)
        return json.dumps(proofs[node])

    monkeypatch.setattr(data, "run", sign)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        data, "request", lambda *args, **kwargs: pytest.fail("unexpected enrollment")
    )
    return drill, stores, proofs, signed


@pytest.mark.parametrize(
    "fault",
    [
        "metadata_incarnation",
        "store_id",
        "node_id",
        "root_incarnation",
        "public_key",
        "pq_key_id",
        "float_id",
        "wrong_binding_fields",
        "wrong_identity_fields",
        "replaces_root",
        "mldsa87",
    ],
)
def test_kind_data_rejects_unowned_proof(kind_data_proofs, fault):
    drill, stores, proofs, _ = kind_data_proofs
    if fault == "replaces_root":
        proofs[6][fault] = "123"
    elif fault == "mldsa87":
        del proofs[6][fault]
    elif fault == "pq_key_id":
        proofs[6]["identity"][fault] = proofs[5]["identity"][fault]
    elif fault == "float_id":
        proofs[6]["identity"]["node_id"] = 6.0
    elif fault == "wrong_binding_fields":
        proofs[6]["mldsa87"]["extra"] = "private"
    elif fault == "wrong_identity_fields":
        proofs[6]["identity"]["extra"] = "private"
    else:
        proofs[6]["identity"][fault] = "foreign"
    with pytest.raises(RuntimeError, match="proof"):
        drill.enroll_store_roots(stores)


@pytest.mark.parametrize(
    "field", ["signature", "mldsa87.public_key", "mldsa87.signature"]
)
@pytest.mark.parametrize(
    "fault", ["missing", "short", "long", "uppercase", "nonhex", "type"]
)
def test_kind_data_rejects_malformed_binding_before_enrollment(
    kind_data_proofs, field, fault
):
    drill, stores, proofs, _ = kind_data_proofs
    proof = proofs[6]
    section, _, name = field.rpartition(".")
    binding = proof[section] if section else proof
    original = binding.pop(name)
    if fault != "missing":
        binding[name] = {
            "short": original[:-2],
            "long": original + "00",
            "uppercase": original.upper(),
            "nonhex": original[:-1] + "z",
            "type": [original],
        }[fault]
    if name == "public_key" and fault in ("short", "long", "uppercase"):
        # Even a matching fingerprint cannot make a noncanonical key valid.
        proof["identity"]["pq_key_id"] = hashlib.sha256(
            b"antfly/root-key/v2/ml-dsa-87" + bytes.fromhex(binding[name])
        ).hexdigest()
    with pytest.raises(RuntimeError, match="store-root proof for voter 6"):
        drill.enroll_store_roots(stores)


@pytest.mark.parametrize("field", ["root_incarnation", "public_key", "pq_key_id"])
def test_kind_data_rejects_duplicate_roots_before_enrollment(kind_data_proofs, field):
    drill, stores, proofs, _ = kind_data_proofs
    if field == "pq_key_id":
        proofs[6]["mldsa87"] = proofs[4]["mldsa87"]
    else:
        registered = (
            "replica_root_public_key"
            if field == "public_key"
            else "replica_root_incarnation"
        )
        stores[6][registered] = stores[4][registered]
    proofs[6]["identity"][field] = proofs[4]["identity"][field]
    with pytest.raises(RuntimeError, match="duplicate voter root"):
        drill.enroll_store_roots(stores)


def test_kind_data_confirms_each_root_without_replaying(monkeypatch, kind_data_proofs):
    import kind_encrypted_data as data

    drill, stores, proofs, signed = kind_data_proofs
    enrolled = {}
    observations = []

    def request(api, node, method, path, body, *, signed, headers, request_deadline):
        assert api is drill.api and node in data.DATA and method == "POST"
        assert signed is False and headers["Authorization"].startswith("Basic ")
        assert request_deadline > 0
        if path == "/db/v1/store-roots/enroll":
            owner = body["identity"]["node_id"]
            assert owner not in enrolled and body == proofs[owner]
            enrolled[owner] = node
            if owner == 4:
                raise TimeoutError
            if owner == 5:
                return 503, b"MetadataMutationOutcomeUnknown"
            return 200, json.dumps(body["identity"])
        assert path == "/db/v1/store-roots/enrollment-status"
        owner = body["node_id"]
        assert body == proofs[owner]["identity"]
        assert node != enrolled[owner]
        observations.append(owner)
        if len(observations) == 1:
            return 404, b""
        return 200, json.dumps(body)

    monkeypatch.setattr(data, "request", request)
    drill.enroll_store_roots(stores)
    assert signed == list(enrolled) == list(data.DATA)
    assert observations == [4, 4, 5, 6]
    assert drill.data_roots == {
        node: (2**100 + node).to_bytes(16, "little").hex() for node in data.DATA
    }


@pytest.mark.parametrize("action", ["enroll", "enrollment-status"])
@pytest.mark.parametrize(
    "status,change",
    [
        (200, {"metadata_incarnation": "private"}),
        (200, {"store_id": 4.0}),
        (200, {"pq_key_id": "00" * 32}),
        (403, {}),
        (409, {}),
    ],
)
def test_kind_data_rejects_conflicting_enrollment(
    monkeypatch, kind_data_proofs, action, status, change
):
    drill, stores, proofs, _ = kind_data_proofs
    identity = proofs[4]["identity"]
    calls = []

    def respond(node, path, body, **kwargs):
        calls.append(path)
        if path == "store-roots/" + action:
            return status, json.dumps(dict(identity, **change))
        return 200, json.dumps(identity)

    monkeypatch.setattr(drill, "public", respond)
    with pytest.raises(RuntimeError, match="identity mismatch|HTTP") as error:
        drill.enroll_store_roots(stores)
    assert "private" not in str(error.value)
    assert len(calls) == (1 if action == "enroll" else 2)


@pytest.mark.parametrize(
    "accepted",
    [
        dict(status="committed_visibility_pending"),
        dict(status="committed_repair_required", table_id="41"),
        TimeoutError(),
        ConnectionResetError(),
        URLError("no response"),
        IncompleteRead(b"{"),
    ],
)
def test_kind_data_observes_committed_create_once(monkeypatch, accepted):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.table = "fixture"
    drill.shards = 3
    observed = dict(table_id=41, name=drill.table)
    replies = iter(
        [
            (202, accepted),
            (404, {}),
            (503, {}),
            (200, observed),
            (200, dict(observed, statement_ready=False)),
            (200, dict(observed, statement_ready=True)),
        ]
    )
    methods = []

    def request(api, node, method, path, body, **kwargs):
        assert path == "/db/v1/tables/fixture"
        assert body == (None if methods else {"num_shards": 3})
        methods.append(method)
        status, raw = next(replies)
        if isinstance(raw, Exception):
            raise raw
        return status, json.dumps(raw)

    monkeypatch.setattr(data, "request", request)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    assert drill.create_table() == 41
    assert methods == ["POST"] + ["GET"] * 5


@pytest.mark.parametrize(
    "accepted",
    [
        (201, dict(table_id=41, name="fixture", statement_ready=False)),
        (202, dict(status="committed_visibility_pending", table_id=41)),
        (202, dict(status="committed_repair_required")),
        TimeoutError(),
    ],
)
def test_kind_data_rejects_changed_table(monkeypatch, accepted):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.table = "fixture"
    replies = iter(
        [
            accepted,
            (200, dict(table_id=41, name="fixture", statement_ready=False)),
            (200, dict(table_id=42, name="fixture", statement_ready=True)),
        ]
    )

    def respond(*args, **kwargs):
        reply = next(replies)
        if isinstance(reply, TimeoutError):
            raise reply
        status, raw = reply
        return status, json.dumps(raw)

    monkeypatch.setattr(drill, "call", respond)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="table identity"):
        drill.create_table()


@pytest.mark.parametrize("status", [202, 401, 403, 409, 503])
def test_kind_data_does_not_poll_after_explicit_create_failure(monkeypatch, status):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.table = "fixture"
    calls = []

    def reply(node, path, body, **kwargs):
        calls.append(body)
        return status, b'{"status":"failed"}'

    monkeypatch.setattr(drill, "public", reply)
    with pytest.raises(RuntimeError, match="table create"):
        drill.create_table()
    assert calls == [{"num_shards": drill.shards}]


@pytest.mark.parametrize(
    "phase,limit", [("enrollment", 30), ("create", 90), ("lost_reply", 90)]
)
def test_kind_data_pending_has_one_deadline(
    monkeypatch, kind_data_proofs, phase, limit
):
    import kind_encrypted_data as data

    drill, stores, _, _ = kind_data_proofs
    drill.table = "fixture"
    now = [0]
    attempts = []
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        data.time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)
    )

    def pending(node, path, body, *, request_deadline):
        if path == "store-roots/enroll":
            attempts.append(path)
            raise TimeoutError
        if path == "tables/fixture" and body is not None:
            attempts.append(path)
            if phase == "lost_reply":
                assert 0 < request_deadline < limit
                now[0] = request_deadline
                raise TimeoutError
            return 202, b'{"status":"committed_visibility_pending"}'
        assert now[0] < request_deadline <= limit
        return 503, b""

    monkeypatch.setattr(drill, "public", pending)
    with pytest.raises(TimeoutError, match="confirmation|statement-ready"):
        if phase == "enrollment":
            drill.enroll_store_roots(stores)
        else:
            drill.create_table()
    assert len(attempts) == 1 and now[0] == limit


def test_isolated_read_requires_shard_local_result(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (12,)
    drill.physical = "db/table"
    drill.docs = {"row0": "expected"}
    paths = []

    def wrong_row(api, node, method, path, *, request_deadline):
        assert request_deadline > 0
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
    drill.auth = {n: auth_report(n) for n in voters.NODES}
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
        "auth_sha256": [auth_report(n)["sha256"] for n in voters.NODES],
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
        "lost-earlier-restart",
        None,
    ],
)
def test_rolling_check_requires_whole_fleet(monkeypatch, rotated, fault):
    from types import SimpleNamespace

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
    stores = []

    def read(node, *, local):
        assert local
        reads.append(node)
        if fault == "stale" and node == 6:
            raise RuntimeError("local replica behind")

    monkeypatch.setattr(drill, "check_rows", read)
    monkeypatch.setattr(drill, "stores", stores.append)
    monkeypatch.setattr(drill, "pvc_uid", observed.__getitem__)
    monkeypatch.setattr(
        drill, "placement", lambda: (10,) if fault == "placement" else (9,)
    )
    monkeypatch.setattr(drill, "snapshot", lambda node: {"docs": 41})
    monkeypatch.setattr(drill, "observe_placement", lambda: {"9": {}})
    receipts = [{"store_id": "original" if fault == "reused" else "other"}]

    def confirm_prior():
        assert reads == list(data.DATA)
        assert stores == list(data.DATA)
        if fault == "lost-earlier-restart":
            raise RuntimeError("previous voter changed")

    drill._resumed[2] = SimpleNamespace(confirm=confirm_prior)
    resumed = SimpleNamespace(
        rotation=SimpleNamespace(voter=rotated), receipts=receipts, confirm=lambda: None
    )
    if fault:
        with pytest.raises(RuntimeError):
            drill.complete_rotation(rotated, resumed)
        assert list(drill._resumed) == [2]
        assert drill.evidence == [{"store_id": "original"}]
        assert drill.checkpoints == []
    else:
        drill.complete_rotation(rotated, resumed)
        assert list(drill._resumed) == [2, rotated]
        assert reads == list(data.DATA)
        assert drill.checkpoints == [
            dict(
                voter=rotated,
                pvc_uids=observed,
                tables=1,
                group=9,
                local_rows_per_voter=2,
                placement_reports={"9": {}},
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
    drill.auth[3] = auth_report(3)
    auth = f"{drill.auth[3]['sha256']}  {voters.AUTH_ROOT}/directory.key"
    original = f"{digest}  {path}"

    def inventory(cmd):
        assert voters.AUTH_ROOT in cmd
        return f"{original}\n{auth}\n"

    monkeypatch.setattr(voters, "run", inventory)
    assert drill.verify_envelopes(3, targets) == 2
    with pytest.raises(ValueError):
        drill.verify_envelopes(3, [("wal", "wal", "unexpected-owner")])
    with pytest.raises(ValueError):
        drill.verify_envelopes(3, [("primary", "wal", "journal")])
    with pytest.raises(RuntimeError, match="inventory"):
        drill.verify_envelopes(3, targets + [("data", "other", "apply")])
    for output in [
        original,  # rotated roles alone omit the separately keyed auth directory
        f"{original}\n{auth}\n{digest}  /disk/replicas/extra/directory.key",
        f"{'1' * 64}  {path}\n{auth}",
        f"{original}.old\n{auth}",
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
if test "$2" = verify-directory-manifest; then exit 0; fi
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
            (tmp_path / f"{owner}.{gen}").write_text(pod_log(receipt) + "\n")

    prepare, first, resume = local_rotation_scripts(tmp_path, cli, targets)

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
        "prepare_image_race",
        "interrupt_image_race",
        "resume_image_race",
        "substituted_binding",
        "substituted_after_interruption",
        "unexpected_after_delete",
        "unexpected_after_interruption",
        "missed_stop",
        "lost_interruption",
        "unverified_interruption",
        "lost_created",
        "substituted_interruption",
        "replaced_checkpoint_before_pin",
        "replaced_checkpoint_during_preflight",
        "lost_binding_before_delete",
        "replaced_binding_before_delete",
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
        "fleet_replaced",
        "fleet_missing",
        "fleet_terminating",
        "fleet_unready",
        "fleet_restarted",
        "fleet_manifest",
        "fleet_checkpoint",
        "fleet_claim",
        "fleet_receipt",
    ],
)
def test_rotation_requires_fresh_pod_on_original_claim(monkeypatch, fault):
    import kind_encrypted_voters as voters

    drill = voters.Drill("unused", "fixture", "fixture")
    drill.binary = "a" * 64
    drill.claims = {3: "claim"}
    drill.auth[3] = auth_report(3)
    during_fleet = bool(fault and fault.startswith("fleet_"))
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
            if (
                fault
                == {
                    "prepare-rotation": "prepare_image_race",
                    "interrupt-rotation": "interrupt_image_race",
                    "rotate": "resume_image_race",
                }[args[-1]]
            ):
                objects["pod"]["spec"]["initContainers"][0]["image"] = "other"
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
                if fault in ("false_interruption", "unverified_interruption"):
                    return "missing rotation-interrupted"
                if fault == "missing_preflight":
                    return "rotation-interrupted"
                row = report(1)
                if fault == "changed_preflight":
                    row["sha256"] = "a" * 64
                return pod_log(row) + (
                    "" if fault == "missing_interruption" else "\nrotation-interrupted"
                )
            if args[-1] == "prepare-rotation":
                if (
                    fault == "replaced_checkpoint_during_preflight"
                    and "configmap" in objects
                ):
                    objects["configmap"]["metadata"]["uid"] = "replaced"
                if fault == "prepare_log_race":
                    objects["pod"]["metadata"]["uid"] = "substituted"
                row = report(2 if fault == "wrong_predecessor" else 1)
                row["extra"] = "unexpected-secret"
                return pod_log(row) + (
                    "" if fault == "missing_marker" else "\ninventory-ready\n"
                )
            return pod_log(report(1 if fault == "bad_receipt" else 2))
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
                "phase": "Running" if step == "rotate" else "Failed",
                "containerStatuses": [
                    {
                        "name": "catalog",
                        "restartCount": int("restarted" in objects),
                        "ready": not objects.get("unready"),
                    }
                ],
                "initContainerStatuses": [
                    {
                        "name": "wrong" if fault == "wrong_step" else step,
                        "restartCount": int(fault == "restart"),
                        "state": {"terminated": {"exitCode": code}},
                    }
                ],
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
        for cut in ("interruption_removed", "created"):
            with pytest.raises(Interrupted):
                self.reconcile(interrupt)
            assert events[-1] == cut
        if fault == "changed_checkpoint":
            objects["configmap"]["metadata"]["uid"] = "other"
        return interrupted, *self.reconcile(), []

    monkeypatch.setattr(voters, "run", run)
    if during_fleet or fault in (
        None,
        "substituted_binding",
        "substituted_after_interruption",
        "unexpected_after_delete",
        "unexpected_after_interruption",
        "missed_stop",
        "lost_interruption",
        "unverified_interruption",
        "lost_created",
        "substituted_interruption",
        "replaced_checkpoint_before_pin",
        "replaced_checkpoint_during_preflight",
        "lost_binding_before_delete",
        "replaced_binding_before_delete",
    ):
        # Exercise the real supervisor while cutting workers at exactly the
        # same durable boundaries, without starting a cluster or subprocess.
        import multiprocessing

        class Worker:
            def __init__(self, *, target, args):
                self.rotation = target.__self__
                self.cut, self.exitcode = args

            def start(self):
                # Change durable state between the supervisor's previous
                # observation and a new worker reading the same resources.
                if fault == "replaced_checkpoint_before_pin" and self.cut == "pinned":
                    objects["configmap"]["metadata"]["uid"] = "replaced"
                if self.cut == "deleted":
                    if fault == "lost_binding_before_delete":
                        del objects["annotations"]
                    if fault == "replaced_binding_before_delete":
                        config = objects["configmap"]
                        config["metadata"]["uid"] = "replaced"
                        _, _, pin = self.rotation.load(config)
                        objects["annotations"] = {"antfly.io/rotation-checkpoint": pin}
                if (
                    self.cut == "interruption_removed"
                    and fault == "substituted_interruption"
                ):
                    objects["pod"]["metadata"]["uid"] = "different"

                def stop(step):
                    assert step == self.cut
                    interrupt(step)

                with pytest.raises(Interrupted):
                    self.rotation.reconcile(stop, inject=self.cut == "rewrapped")

            def join(self):
                if fault == "missed_stop" and self.cut == "interruption_removed":
                    self.exitcode = 0
                if (fault == "unexpected_after_delete" and self.cut == "deleted") or (
                    fault == "unexpected_after_interruption"
                    and self.cut == "interruption_removed"
                ):
                    launch(3, 2, rotation_step="prepare-rotation")
                    objects["pod"]["metadata"]["uid"] = "unexpected"
                if (fault == "substituted_binding" and self.cut == "deleted") or (
                    fault == "substituted_after_interruption"
                    and self.cut == "interruption_removed"
                ):
                    config = objects["configmap"]
                    config["metadata"]["uid"] = "other"
                    _, _, pin = self.rotation.load(config)
                    objects["annotations"] = {"antfly.io/rotation-checkpoint": pin}
                if fault == "lost_interruption" and self.cut == "rewrapped":
                    del objects["pod"]
                if fault == "lost_created" and self.cut == "created":
                    del objects["pod"]

        monkeypatch.setattr(multiprocessing.get_context("spawn"), "Process", Worker)
    else:
        monkeypatch.setattr(Rotation, "exercise", simulate)
    monkeypatch.setattr(drill, "launch", launch)
    monkeypatch.setattr(drill, "connect", lambda node: events.append("connect"))
    targets = [("wal", "wal", "journal")]
    if fault and not during_fleet:
        with pytest.raises((ValueError, RuntimeError)):
            drill.restart_rotation(3, targets)
        assert not drill.restarts
        if fault == "lost_created":
            assert events.count("create-pod") == 2
            assert "connect" not in events
        if fault == "substituted_interruption":
            assert events.count("delete") == 1
            assert events.count("create-pod") == 1
        if fault in (
            "replaced_checkpoint_before_pin",
            "replaced_checkpoint_during_preflight",
        ):
            assert "pin" not in events
        if fault in ("lost_binding_before_delete", "replaced_binding_before_delete"):
            assert events.count("pin") == 1
            assert "delete" not in events
        if fault == "unexpected_after_delete":
            assert events[-1] == "deleted"
            assert "create-pod" not in events
        if fault in ("unexpected_after_interruption", "missed_stop"):
            assert events[-1] == "interruption_removed"
            assert events.count("create-pod") == 1
        if fault == "substituted_after_interruption":
            assert events[-1] == "interruption_removed"
            assert events.count("create-pod") == 1
            assert "pod" not in objects
        if fault in ("prepare_log_race", "prepare_image_race"):
            assert "create-configmap" not in events
        if fault in {
            "interrupt_log_race",
            "interrupt_image_race",
            "lost_interruption",
            "unverified_interruption",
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
            "substituted_binding",
            "replaced_before_launch",
        }:
            assert "create-pod" not in events
        return
    resumed = drill.restart_rotation(3, targets)
    assert resumed.receipts == check(report(1), report(2))
    assert not drill.restarts

    def observe_fleet():
        # The earlier log read and PVC UID check both succeeded.
        if fault == "fleet_replaced":
            objects["pod"]["metadata"]["uid"] = "replacement-after-logs"
        elif fault == "fleet_missing":
            del objects["pod"]
        elif fault == "fleet_terminating":
            objects["pod"]["metadata"]["deletionTimestamp"] = "2026-12-19T00:00:00Z"
        elif fault == "fleet_unready":
            objects["unready"] = True
        elif fault == "fleet_restarted":
            objects["restarted"] = True
        elif fault == "fleet_manifest":
            objects["pod"]["spec"]["containers"][0]["image"] = "different"
        elif fault == "fleet_checkpoint":
            objects["configmap"]["metadata"]["uid"] = "another"
        elif fault == "fleet_claim":
            del objects["annotations"]
        elif fault == "fleet_receipt":
            resumed.receipts[0]["envelope_sha256"] = "0" * 64
        return dict(pvc_uids=drill.claims, tables=1)

    monkeypatch.setattr(drill, "verify_fleet", observe_fleet)
    if during_fleet:
        with pytest.raises(RuntimeError):
            drill.complete_rotation(3, resumed)
        assert not drill.restarts and not drill.checkpoints and not drill.evidence
        return
    drill.complete_rotation(3, resumed)
    assert drill.evidence == resumed.receipts
    with pytest.raises(RuntimeError, match="unexpected resumed voter"):
        drill.complete_rotation(3, resumed)
    assert len(drill.checkpoints) == 1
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
        "interrupt-rotation",
        "delete",
        "interruption_removed",
        "create-pod",
        "created",
        "connect",
        "rotate",
    ]
    [restart] = drill.restarts
    assert restart["inventory_pod_uid"] == "first"
    assert restart["worker_stops"] == [
        "checkpointed",
        "pinned",
        "deleted",
        "rewrapped",
        "interruption_removed",
        "created",
    ]
    assert restart["interrupted_pod_uid"] == "injected"
    assert restart["resumed_pod_uid"] == "replacement"
    assert restart["pvc_uid"] == "claim"
    assert len(restart["checkpoint_sha256"]) == 64
    from recovery.kind import rotation_receipt_digest

    assert restart["rotation_receipts_sha256"] == rotation_receipt_digest(
        check(report(1), report(2)), restart, drill.binary
    )


@pytest.mark.parametrize("field", ["store_id", "envelope_sha256"])
@pytest.mark.parametrize("section", ["rotations", "catalog_rotations"])
def test_saved_fleet_rejects_transposed_successors(section, field):
    report = fleet_report()
    rows = report[section]
    first = rows[0]
    other = next(row for row in rows if row["voter"] != first["voter"])
    first[field], other[field] = other[field], first[field]
    with pytest.raises(ValueError):
        qualify_report(report, None)


@pytest.mark.parametrize(
    "audit,field",
    [
        ("kind-catalog-rotation", "volumes"),
        ("kind-catalog-rotation", "post_recovery_checkpoints"),
        ("kind-data-rotation", "archive"),
        ("kind-volume-recovery", "original_archive"),
        ("kind-lite-recovery", "rotations"),
    ],
)
def test_drill_cannot_include_unverified_recovery_scopes(audit, field):
    report = lite_report() if audit == "kind-lite-recovery" else fleet_report(audit)
    report[field] = [{"wrapping_key_id": "retired"}]
    with pytest.raises(ValueError):
        qualify_report(report, None)


def test_saved_fleet_rejects_substituted_control():
    row = fleet_report()
    row["rotations"][0]["wal_controls"]["wal_current"] = "d" * 64
    with pytest.raises(ValueError, match="control inventory changed"):
        qualify_report(row, None)


def data_cursor(group, app, index, prefix=b"h"):
    import struct

    payload = b"QPC4" + struct.pack("<QQQ", group, app, index) + prefix * 32
    return (payload + blake3(payload).digest()).hex()


def add_checkpoints(report, *, incarnation="ab" * 16):
    groups = report["groups"] if "groups" in report else [report["group"]]

    from recovery.kind_receipts import data_roster
    from recovery.replica_roster import placement_digest, voter_set_fingerprint

    roster = data_roster(groups)
    report["data_placement"] = dict(
        backend="quepaxa",
        generations={g: {n: 1 for n in r["voters"]} for g, r in roster.items()},
    )
    report["placement_sha256"] = placement_digest(
        incarnation, roster, report["data_placement"]
    )

    def placements(offline=None):
        return {
            str(g): {
                str(n): dict(
                    group_id=g,
                    relocation_generation=1,
                    local_voter=True,
                    voter_set_known=True,
                    voter_set_fingerprint=list(voter_set_fingerprint([4, 5, 6])),
                    joint_consensus=False,
                    transition_pending=False,
                    voter_count=3,
                    raft_membership_index=0,
                    raft_applied_index=0,
                    raft_term=0,
                    local_leader=False,
                )
                for n in (4, 5, 6)
                if n != offline
            }
            for g in groups
        }

    report["post_recovery_placement"] = placements()
    for check in report["rolling_checks"][3:]:
        check["placement_reports"] = placements()

    def sample(nodes, index):
        return {
            str(n): {
                str(g): data_cursor(g, 17 + i, index) for i, g in enumerate(groups)
            }
            for n in nodes
        }

    for i, check in enumerate(report["rolling_checks"][:3]):
        node = check["voter"]
        check["placement_reports"] = dict(
            before=placements(), during=placements(node), after=placements()
        )
        check["data_checkpoints"] = dict(
            before=sample((4, 5, 6), 10 + i * 2),
            during=sample({4, 5, 6} - {node}, 11 + i * 2),
            after=sample((4, 5, 6), 11 + i * 2),
        )
    report["post_recovery_checkpoints"] = sample((4, 5, 6), 17)
    if report["audit"] == "kind-volume-recovery":
        report["post_restore_placement"] = placements()
        report["restored_checkpoints"] = sample((4, 5, 6), 17)
        report["post_restore_checkpoints"] = sample((4, 5, 6), 18)
    for row in report["isolated_reopens"]:
        row["data_checkpoints"] = sample([row["voter"]], 16)


def fleet_report(
    audit="kind-volume-recovery", *, instance=0, incarnation="ab" * 16, shards=1
):
    catalog = audit == "kind-catalog-rotation"
    assert shards in (1, 3) and (not catalog or shards == 1)

    def ranges():
        return dict(group=17) if shards == 1 else dict(groups=[13, 9, 25])

    voters = [1, 2, 3] if catalog else [4, 5, 6, 1, 2, 3]
    prefix = f"{instance}-" if instance else ""
    offset = instance * 1000
    claims = {node: f"{prefix}pvc-{node}" for node in voters}
    auth = {node: auth_report(node, offset) for node in voters}
    report = dict(
        status="verified",
        audit=audit,
        binary_sha256="ab" * 32,
        rolling_checks=[dict(voter=node, pvc_uids=claims.copy()) for node in voters],
        rotation_restarts=[
            dict(
                voter=node,
                pvc_uid=claims[node],
                auth=auth[node],
                inventory_pod_uid=f"{prefix}prepare-{node}",
                interrupted_pod_uid=f"{prefix}old-{node}",
                worker_stops=[
                    "checkpointed",
                    "pinned",
                    "deleted",
                    "rewrapped",
                    "interruption_removed",
                    "created",
                ],
                resumed_pod_uid=f"{prefix}new-{node}",
                checkpoint_sha256=f"{offset + node:064x}"
                if instance
                else str(node) * 64,
            )
            for node in voters
        ],
    )
    report["offline_writes"] = 3 * shards
    report["cold_catalog"] = dict(
        pvc_uids=[claims[n] for n in (1, 2, 3)],
        tables=7 if catalog else 1,
        auth_sha256=[auth[n]["sha256"] for n in (1, 2, 3)],
    )
    for index, check in enumerate(report["rolling_checks"]):
        rows = [3, 5, 7, 7, 7, 7][index]
        check["tables"] = rows if catalog else 1
        if not catalog:
            check.update(**ranges(), local_rows_per_voter=rows * shards)
    if catalog:
        report.update(backend="quepaxa-catalog", catalog_writes=8)
    else:
        report.update(
            **ranges(),
            writes=8 * shards,
            post_recovery_writes=shards,
            isolated_reopens=[
                dict(
                    voter=n,
                    pvc_uid=claims[n],
                    local_rows=7 * shards,
                    auth_sha256=auth[n]["sha256"],
                )
                for n in (4, 5, 6)
            ],
        )
    if audit == "kind-volume-recovery":
        report.update(
            writes=9 * shards,
            post_restore_writes=shards,
            restored_envelopes=30 if shards == 1 else 54,
            volumes=[
                dict(
                    voter=n,
                    source_uid=claims[n],
                    restored_auth_sha256=auth[n]["sha256"],
                    source_volume=f"source-{n}",
                    restored_uid=f"{prefix}new-{n}",
                    restored_volume=f"restored-{n}",
                    source_volume_uid=f"old-volume-{n}",
                    restored_volume_uid=f"new-volume-{n}",
                    source_path_sha256=f"{n:064x}",
                    restored_path_sha256=f"{n + 6:064x}",
                    sha256=str(n) * 64,
                    archive_bytes=100,
                )
                for n in range(1, 7)
            ],
        )
    if "isolated_reopens" in report:
        add_checkpoints(report, incarnation=incarnation)
    return add_receipts(report, incarnation=incarnation, offset=offset)


@pytest.mark.parametrize(
    "section,field,value",
    [
        (None, "volumes", []),
        (None, "restored_envelopes", 24),
        ("cold_catalog", "auth_sha256", []),
        ("isolated_reopens", "auth_sha256", auth_report(5)["sha256"]),
        ("volumes", "restored_auth_sha256", auth_report(2)["sha256"]),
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
        ("volumes", "source_volume_uid", "old-volume-2"),
        ("volumes", "restored_volume_uid", "old-volume-6"),
        ("volumes", "restored_volume_uid", ""),
        ("volumes", "source_path_sha256", "0" * 64),
        ("volumes", "restored_path_sha256", f"{6:064x}"),
        ("volumes", "restored_path_sha256", f"{8:064x}"),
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
    report["rotations"].reverse()
    qualify_report(json.loads(json.dumps(report)), None)
    missing = json.loads(json.dumps(report))
    del missing["rotation_restarts"][0]["rotation_receipts_sha256"]
    with pytest.raises(ValueError, match="rotation receipts"):
        qualify_report(missing, None)
    with pytest.raises(ValueError, match="rotation receipts"):
        qualify_report(dict(report, binary_sha256="ed" * 32), None)
    for field, value in (
        ("voter", 2),
        ("voter", True),
        ("worker_stops", ["checkpointed", "pinned", "deleted", "rewrapped", "created"]),
        (
            "worker_stops",
            list(reversed(report["rotation_restarts"][0]["worker_stops"])),
        ),
        ("rotation_receipts_sha256", "8" * 64),
        ("checkpoint_sha256", "9" * 64),
        ("resumed_pod_uid", "unrelated"),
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


@pytest.fixture
def kind_suite(tmp_path, monkeypatch, request):
    from datetime import UTC, datetime
    from recovery import kind

    class Clock:
        @staticmethod
        def now(zone):
            assert zone is UTC
            return datetime(2026, 12, 18, 10, 25, tzinfo=UTC)

    monkeypatch.setattr(kind, "datetime", Clock)
    shards = getattr(request, "param", 1)
    reports = [
        lite_report(),
        fleet_report("kind-catalog-rotation"),
        fleet_report(
            "kind-data-rotation", instance=1, incarnation="bc" * 16, shards=shards
        ),
        fleet_report(
            "kind-volume-recovery", instance=2, incarnation="cd" * 16, shards=shards
        ),
    ]
    inputs = []
    for i, report in enumerate(reports):
        report.update(
            environment="kind",
            cluster="restore-fixture",
            cluster_uid=CLUSTER_UID,
            node_roster=node_roster(),
            started_at=f"2026-12-18T10:2{i}:00Z",
            completed_at=f"2026-12-18T10:2{i + 1}:00Z",
        )
        path = tmp_path / f"{report['audit']}.json"
        path.write_text(json.dumps(report))
        inputs.append((path, hashlib.sha256(path.read_bytes()).hexdigest()))
    return inputs


@pytest.mark.parametrize("kind_suite", [3], indirect=True)
def test_kind_suite_allows_repeated_group_numbers_in_independent_catalogs(kind_suite):
    from recovery import kind

    summary = kind.qualify_suite(
        kind_suite, "ab" * 32, cluster="restore-fixture", shards=3, max_age=300
    )
    assert summary["status"] == "consistent" and summary["shards"] == 3
    assert summary["node_roster"] == node_roster()
    assert len(summary["drills"]) == 4


def test_kind_suite_requires_complete_pinned_local_evidence(kind_suite, capsys):
    args = [
        "--audit",
        "kind-recovery-suite",
        "--binary-sha256",
        "ab" * 32,
        "--cluster",
        "restore-fixture",
        "--max-age-seconds",
        "300",
        "--shards",
        "1",
    ]
    for path, pin in reversed(kind_suite):
        args.extend(["--receipt", str(path), pin])
    replay(args)
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "consistent"
    assert result["cluster"] == "restore-fixture" and result["environment"] == "kind"
    assert result["cluster_uid"] == CLUSTER_UID
    assert result["node_roster"] == node_roster()
    assert {row["cluster_uid"] for row in result["drills"].values()} == {CLUSTER_UID}
    assert result["started_at"] == "2026-12-18T10:20:00Z"
    assert result["completed_at"] == "2026-12-18T10:24:00Z"
    assert result["shards"] == 1 and result["binary_sha256"] == "ab" * 32
    assert {k: v["report_sha256"] for k, v in result["drills"].items()} == {
        path.stem: pin for path, pin in kind_suite
    }
    for changed in (
        args[:-3],
        [*args, *args[-3:]],
        [*args[:-3], *args[-6:-3]],
        [*args, "--shards", "3"],
        [*args, "--max-age-seconds", "299"],
        [*args, "--cluster", "other"],
        [*args, "--binary-sha256", "ac" * 32],
        [*args, "--report-sha256", "ab" * 32],
        [*args, str(kind_suite[0][0])],
        [*args[:-1], "de" * 32],
        [*args[:-1], "bad"],
    ):
        with pytest.raises(SystemExit, match="2"):
            replay(changed)
        assert not capsys.readouterr().out


@pytest.mark.parametrize("index", range(4))
def test_kind_suite_rejects_recreated_cluster_with_same_name(kind_suite, index):
    from recovery import kind

    path, _ = kind_suite[index]
    report = json.loads(path.read_bytes())
    report["cluster_uid"] = RECREATED_UID
    qualify_report(report, "ab" * 32)
    path.write_text(json.dumps(report))
    kind_suite[index] = (path, hashlib.sha256(path.read_bytes()).hexdigest())
    with pytest.raises(ValueError, match="cluster UID"):
        kind.qualify_suite(
            kind_suite, "ab" * 32, cluster="restore-fixture", shards=1, max_age=300
        )


@pytest.mark.parametrize("index", range(4))
@pytest.mark.parametrize("change", ["uid", "role", "name", "removed", "absent"])
def test_kind_suite_requires_same_nodes_under_one_cluster_uid(
    kind_suite, index, change
):
    from recovery import kind

    path, _ = kind_suite[index]
    report = json.loads(path.read_bytes())
    nodes = report["node_roster"]
    if change == "absent":
        del report["node_roster"]
    elif change == "removed":
        nodes.pop()
    else:
        nodes[-1][change] = {
            "uid": RECREATED_UID,
            "role": "control-plane",
            "name": "restore-fixture-worker4",
        }[change]
    # Each receipt remains valid in isolation. The suite must reconcile
    # physical node lifetimes even after the report digest was repinned.
    qualify_report(report, "ab" * 32)
    path.write_text(json.dumps(report))
    kind_suite[index] = (path, hashlib.sha256(path.read_bytes()).hexdigest())
    with pytest.raises(ValueError, match="node roster"):
        kind.qualify_suite(
            kind_suite, "ab" * 32, cluster="restore-fixture", shards=1, max_age=300
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("cluster", "other-drill"),
        ("environment", "hosted"),
        ("binary_sha256", "ac" * 32),
        ("status", "pending"),
        ("writes", 0),
    ],
)
def test_kind_suite_reconciles_each_drill_before_publication(kind_suite, field, value):
    from recovery import kind

    path, _ = kind_suite[-1]
    report = json.loads(path.read_bytes())
    report[field] = value
    path.write_text(json.dumps(report))
    kind_suite[-1] = (path, hashlib.sha256(path.read_bytes()).hexdigest())
    with pytest.raises(ValueError):
        kind.qualify_suite(
            kind_suite, "ab" * 32, cluster="restore-fixture", shards=1, max_age=300
        )


@pytest.mark.parametrize(
    "reuse",
    [
        "whole drill",
        "incarnation",
        "pod",
        "PVC",
        "checkpoint",
        "auth root",
        "store",
        "envelope",
        "data root",
    ],
)
def test_kind_suite_rejects_reused_rotation_evidence(kind_suite, reuse):
    from recovery import kind

    path = kind_suite[2][0]
    data = json.loads(path.read_bytes())
    volume = json.loads(kind_suite[3][0].read_bytes())
    restart = data["rotation_restarts"][0]
    prior = volume["rotation_restarts"][0]
    if reuse == "whole drill":
        # All data steps occur in the volume drill. Stripping its extra
        # stages and changing the final write count must not earn two passes.
        data = {k: volume[k] for k in data}
        data.update(audit="kind-data-rotation", writes=8)
    elif reuse == "incarnation":
        data.update(
            fleet_report("kind-data-rotation", instance=1, incarnation="cd" * 16)
        )
    elif reuse == "pod":
        restart["inventory_pod_uid"] = prior["resumed_pod_uid"]
    elif reuse == "PVC":
        claim = volume["volumes"][0]["restored_uid"]
        restart["pvc_uid"] = data["isolated_reopens"][0]["pvc_uid"] = claim
        for check in data["rolling_checks"]:
            check["pvc_uids"][str(restart["voter"])] = claim
    elif reuse == "checkpoint":
        restart["checkpoint_sha256"] = prior["checkpoint_sha256"]
    elif reuse == "auth root":
        restart["auth"]["key_dependency"]["member"] = prior["auth"]["key_dependency"][
            "member"
        ]
    elif reuse == "data root":
        for row, original in zip(data["rotations"], volume["rotations"], strict=True):
            if row["voter"] == restart["voter"] and not row["key_dependency"][
                "member"
            ].startswith("quepaxa-"):
                row["key_dependency"]["member"] = original["key_dependency"]["member"]
    else:
        field = "store_id" if reuse == "store" else "envelope_sha256"
        data["rotations"][0][field] = volume["rotations"][0][field]

    rows = data["rotations"] + data["catalog_rotations"]
    for entry in data["rotation_restarts"]:
        entry["rotation_receipts_sha256"] = kind.rotation_receipt_digest(
            rows, entry, data["binary_sha256"]
        )
    # Both receipts are internally consistent and independently pinned.
    qualify_report(data, "ab" * 32, shards=1)
    path.write_text(json.dumps(data))
    kind_suite[2] = (path, hashlib.sha256(path.read_bytes()).hexdigest())
    role = "incarnation" if reuse == "whole drill" else reuse
    with pytest.raises(ValueError, match=f"reused {role} across kind drills"):
        kind.qualify_suite(
            kind_suite, "ab" * 32, cluster="restore-fixture", shards=1, max_age=300
        )


def test_kind_suite_checks_age_after_rechecking_file_identities(
    kind_suite, monkeypatch
):
    from datetime import timedelta
    from recovery import kind

    def expire(pins):
        assert len(pins) >= 4
        before = kind.datetime.now

        class LateClock:
            @staticmethod
            def now(zone):
                return before(zone) + timedelta(seconds=1)

        monkeypatch.setattr(kind, "datetime", LateClock)
        return True

    monkeypatch.setattr(kind, "current_generations", expire)
    with pytest.raises(ValueError, match="time interval"):
        kind.qualify_suite(
            kind_suite, "ab" * 32, cluster="restore-fixture", shards=1, max_age=300
        )


def test_kind_suite_rechecks_first_input_after_last_receipt(kind_suite, monkeypatch):
    from recovery import kind

    first, last = kind_suite[0][0], kind_suite[-1][0]
    original = kind.PinnedInventory.load

    def load(path):
        if path == last:
            first.write_bytes(first.read_bytes() + b"\\n")
        return original(path)

    monkeypatch.setattr(kind.PinnedInventory, "load", staticmethod(load))
    with pytest.raises(ValueError, match="changed during verification"):
        kind.qualify_suite(
            kind_suite, "ab" * 32, cluster="restore-fixture", shards=1, max_age=300
        )


def test_replay_requires_expected_build_drill_and_kind_context(tmp_path, capsys):
    report = dict(
        fleet_report(),
        environment="kind",
        cluster="restore-fixture",
        cluster_uid=CLUSTER_UID,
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
    assert result["environment"] == "kind" and result["cluster"] == "restore-fixture"
    assert result["cluster_uid"] == CLUSTER_UID
    assert "node_roster" not in result
    with pytest.raises(SystemExit, match="2"):
        replay([*args, "--cluster", "test"])
    replay([*args, "--report-sha256", digest])
    assert json.loads(capsys.readouterr().out) == result
    path.write_text(json.dumps(report) + "\n")
    with pytest.raises(SystemExit, match="2"):
        replay([*args, "--report-sha256", digest])
    for changes in [
        dict(environment="hosted"),
        dict(cluster_uid="not-a-uid"),
        dict(cluster_uid=True),
        dict(cluster_uid="00000000-0000-0000-0000-000000000000"),
        dict(completed_at="9999-12-18T10:25:00Z"),
        dict(started_at="2026-12-18T10:26:00Z"),
        dict(completed_at=None),
        dict(binary_sha256="1" * 64),
    ]:
        path.write_text(json.dumps(dict(report, **changes)))
        with pytest.raises(SystemExit, match="2"):
            replay(args)
    for field in ("cluster", "cluster_uid"):
        path.write_text(json.dumps({k: v for k, v in report.items() if k != field}))
        with pytest.raises(SystemExit, match="2"):
            replay(args)
    path.write_text(json.dumps(report))
    with pytest.raises(SystemExit, match="2"):
        replay([*args, "--audit", "kind-data-rotation"])
    path.write_text('{"status":"failed",' + json.dumps(report)[1:])
    with pytest.raises(SystemExit, match="2"):
        replay(args)


@pytest.fixture
def kind_observations(monkeypatch):
    from recovery import kind

    observations = []
    config = None

    def run(command, **kwargs):
        nonlocal config
        assert kwargs["check"] and kwargs["timeout"] == 30
        if command[0] == "kind":
            assert command == ["kind", "get", "kubeconfig", "--name", "restore-fixture"]
            config = kwargs["stdout"].name
            return
        assert command[:6] == [
            "kubectl",
            "--kubeconfig",
            config,
            "--context",
            "kind-restore-fixture",
            "get",
        ]
        observed = observations.pop(0)
        if observed == "inaccessible":
            raise subprocess.CalledProcessError(1, command)
        if command[6:] == ["--raw", f"/api/v1/nodes?limit={kind.MAX_KIND_NODES}"]:
            return subprocess.CompletedProcess(command, 0, stdout=json.dumps(observed))
        assert command[6:] == ["namespace", "kube-system", "-o", "json"]
        namespace = dict(
            apiVersion="v1",
            kind="Namespace",
            metadata=dict(name="kube-system", uid=CLUSTER_UID),
            status=dict(phase="Active"),
        )
        if isinstance(observed, dict):
            namespace.update(observed)
        else:
            namespace["metadata"]["uid"] = observed
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(namespace))

    monkeypatch.setattr(kind.subprocess, "run", run)
    binary = lite_report()["binary_sha256"]
    monkeypatch.setattr(
        "sys.argv",
        [
            "drill",
            "--cluster",
            "restore-fixture",
            "--image",
            "fixture",
            "--binary-sha256",
            binary,
        ],
    )

    return observations


def test_kind_drill_cannot_relabel_a_previous_run(kind_observations, capsys):
    from recovery import kind

    initial = observed_nodes()
    initial["items"].reverse()
    final = observed_nodes()
    kind_observations.extend([CLUSTER_UID, initial, CLUSTER_UID, final])

    def drill(*args, expected_binary):
        assert kind_observations == [CLUSTER_UID, final]
        assert expected_binary == lite_report()["binary_sha256"]
        return lite_report()

    kind.main(drill)
    result = json.loads(capsys.readouterr().out)
    assert result["cluster"] == "restore-fixture" and result["environment"] == "kind"
    assert result["cluster_uid"] == CLUSTER_UID and not kind_observations
    assert result["node_roster"] == node_roster()
    kind_observations.extend([CLUSTER_UID, initial])
    with pytest.raises(ValueError, match="relabel"):
        kind.main(lambda *args, **kwargs: dict(result, cluster="old"))
    assert not capsys.readouterr().out


@pytest.mark.parametrize(
    "final",
    [
        RECREATED_UID,
        None,
        "inaccessible",
        dict(metadata=dict(name="default", uid=CLUSTER_UID)),
        dict(
            metadata=dict(
                name="kube-system",
                uid=CLUSTER_UID,
                deletionTimestamp="2026-12-18T10:25:00Z",
            )
        ),
        dict(status=dict(phase="Terminating")),
    ],
)
def test_kind_drill_requires_final_cluster_observation(
    kind_observations, capsys, final
):
    from recovery import kind

    kind_observations.extend([CLUSTER_UID, observed_nodes(), final])

    def drill(*args, **kwargs):
        assert kind_observations == [final]
        return lite_report()

    error = subprocess.CalledProcessError if final == "inaccessible" else ValueError
    with pytest.raises(error):
        kind.main(drill)
    assert not kind_observations and not capsys.readouterr().out


def test_kind_drill_requires_cluster_identity_before_dispatch(
    kind_observations, capsys
):
    from recovery import kind

    kind_observations.append(None)
    with pytest.raises(ValueError, match="cluster UID"):
        kind.main(lambda *a, **kw: pytest.fail("started an unbound drill"))
    assert not kind_observations and not capsys.readouterr().out


@pytest.mark.parametrize("change", ["uid", "role", "removed", "inaccessible"])
def test_kind_drill_tracks_node_lifetimes_through_completion(
    kind_observations, capsys, change
):
    from recovery import kind

    final = observed_nodes()
    worker = final["items"][-1]["metadata"]
    if change == "uid":
        worker["uid"] = RECREATED_UID
    elif change == "role":
        worker["labels"]["node-role.kubernetes.io/control-plane"] = ""
    elif change == "removed":
        final["items"].pop()
    else:
        final = "inaccessible"
    kind_observations.extend([CLUSTER_UID, observed_nodes(), CLUSTER_UID, final])
    error = subprocess.CalledProcessError if change == "inaccessible" else ValueError
    with pytest.raises(error):
        kind.main(lambda *args, **kwargs: lite_report())
    assert not kind_observations and not capsys.readouterr().out


def test_kind_requires_complete_active_nodes_before_dispatch(kind_observations, capsys):
    from recovery import kind

    page = observed_nodes()
    worker = page["items"][-1]["metadata"]

    def changed_worker(**fields):
        member = dict(metadata=dict(worker, **fields))
        return dict(page, items=[*page["items"][:-1], member])

    for invalid in [
        dict(page, kind="PodList"),
        dict(page, metadata={"continue": "next-page"}),
        dict(page, metadata={"remainingItemCount": 1}),
        dict(page, metadata={"remainingItemCount": False}),
        dict(page, items=[]),
        dict(page, items=page["items"][1:]),
        dict(page, items=page["items"] * kind.MAX_KIND_NODES),
        dict(page, items=[*page["items"], page["items"][0]]),
        changed_worker(deletionTimestamp="pending"),
        changed_worker(labels=None),
        changed_worker(uid=CLUSTER_UID),
        changed_worker(
            labels={
                "node-role.kubernetes.io/control-plane": "",
                "node-role.kubernetes.io/worker": "",
            }
        ),
    ]:
        kind_observations.extend([CLUSTER_UID, invalid])
        with pytest.raises(ValueError, match="node"):
            kind.main(lambda *a, **kw: pytest.fail("dispatched with invalid nodes"))
        assert not kind_observations and not capsys.readouterr().out


def test_kind_single_replay_validates_node_roster_when_present(tmp_path, capsys):
    from recovery import kind

    report = dict(
        lite_report(),
        environment="kind",
        cluster="restore-fixture",
        cluster_uid=CLUSTER_UID,
        started_at="2026-12-18T10:20:00Z",
        completed_at="2026-12-18T10:21:00Z",
    )
    path = tmp_path / "lite.json"
    nodes = node_roster()
    # A standalone Lite receipt does not need a voter topology.
    path.write_text(json.dumps(dict(report, node_roster=nodes[:1])))
    replay(
        [
            str(path),
            "--audit",
            report["audit"],
            "--binary-sha256",
            report["binary_sha256"],
        ]
    )
    assert json.loads(capsys.readouterr().out)["node_roster"] == nodes[:1]
    for invalid in [
        None,
        [],
        {},
        nodes[::-1],
        nodes * kind.MAX_KIND_NODES,
        *(
            [*nodes[:-1], dict(nodes[-1], **changes)]
            for changes in (
                dict(name=nodes[1]["name"]),
                dict(name="invalid..node"),
                dict(name="a" * 64),
                dict(uid=nodes[1]["uid"]),
                dict(uid=CLUSTER_UID),
                dict(uid="00000000-0000-0000-0000-000000000000"),
                dict(uid=True),
                dict(role="other"),
                dict(extra=True),
            )
        ),
    ]:
        with pytest.raises(ValueError, match="node"):
            qualify_report(dict(report, node_roster=invalid), None)


def test_kind_replay_checks_cluster_and_oldest_observation(
    tmp_path, monkeypatch, capsys
):
    from datetime import UTC, datetime, timedelta
    from recovery import kind

    now = datetime(2026, 12, 18, 10, 25, tzinfo=UTC)

    class Clock:
        @staticmethod
        def now(zone):
            assert zone is UTC
            return now

    monkeypatch.setattr(kind, "datetime", Clock)
    report = dict(
        lite_report(),
        environment="kind",
        cluster="restore-fixture",
        cluster_uid=CLUSTER_UID,
        started_at="2026-12-18T10:20:00Z",
        completed_at="2026-12-18T10:25:00Z",
    )
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report))
    args = [
        str(path),
        "--audit",
        report["audit"],
        "--binary-sha256",
        report["binary_sha256"],
        "--cluster",
        "restore-fixture",
        "--max-age-seconds",
        "300",
    ]
    replay(args)
    result = json.loads(capsys.readouterr().out)
    assert result["cluster"] == "restore-fixture" and result["environment"] == "kind"
    assert result["rekey_to_verified_archive_seconds"] == 0.125
    assert result["rekey_to_verified_restore_seconds"] == 0.5
    for flags in (
        ["--cluster", "other"],
        ["--max-age-seconds", "299"],
        ["--max-age-seconds", "0"],
    ):
        with pytest.raises(SystemExit):
            replay([*args, *flags])
    with pytest.raises(ValueError, match="environment"):
        qualify_report(dict(report, environment="hosted"), None)
    for invalid in ("", " kind ", "fixture\ncluster", None):
        with pytest.raises(ValueError, match="cluster"):
            qualify_report(dict(report, cluster=invalid), None)

    def expire(_):
        nonlocal now
        now += timedelta(seconds=1)
        return True

    monkeypatch.setattr(kind, "current_generations", expire)
    with pytest.raises(SystemExit):
        replay(args)
    assert not capsys.readouterr().out


def test_replay_rechecks_mounted_report_after_qualification(tmp_path, monkeypatch):
    from recovery import kind

    report = dict(
        fleet_report(),
        environment="kind",
        cluster="restore-fixture",
        cluster_uid=CLUSTER_UID,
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


@pytest.mark.parametrize("voter", [1, 4])
def test_saved_fleet_requires_auth_even_with_recomputed_digest(voter):
    from recovery.kind import rotation_receipt_digest

    report = fleet_report()
    restart = next(row for row in report["rotation_restarts"] if row["voter"] == voter)
    del restart["auth"]
    rows = report["rotations"] + report["catalog_rotations"]
    restart["rotation_receipts_sha256"] = rotation_receipt_digest(
        rows, restart, report["binary_sha256"]
    )
    with pytest.raises(ValueError, match="auth"):
        qualify_report(report, None)


@pytest.mark.parametrize(
    "source", ["checkpoint", "auth", "directory", "control", "archive", "volume_path"]
)
def test_kind_fleet_rejects_matching_empty_digest(source):
    from recovery.kind import control_digest, rotation_receipt_digest

    report = fleet_report()
    empty = hashlib.sha256(b"").hexdigest()
    restart = report["rotation_restarts"][0]
    volume = next(row for row in report["volumes"] if row["voter"] == restart["voter"])
    if source == "checkpoint":
        restart["checkpoint_sha256"] = empty
    elif source == "auth":
        restart["auth"]["sha256"] = empty
        volume["restored_auth_sha256"] = empty
        report["isolated_reopens"][0]["auth_sha256"] = empty
    elif source == "directory":
        report["rotations"][0]["envelope_sha256"] = empty
    elif source == "control":
        report["rotations"][0]["wal_controls"]["wal_current"] = empty
    elif source == "archive":
        volume["sha256"] = empty
    else:
        volume["restored_path_sha256"] = empty
    rows = report["rotations"] + report["catalog_rotations"]
    restart["wal_controls_sha256"] = control_digest(rows, restart["voter"])
    restart["rotation_receipts_sha256"] = rotation_receipt_digest(
        rows, restart, report["binary_sha256"]
    )
    with pytest.raises(ValueError):
        qualify_report(report, None)


def multi_volume_report():
    return fleet_report(shards=3)


@pytest.mark.parametrize("fixture", [fleet_report, multi_volume_report])
@pytest.mark.parametrize(
    "fault", ["catalog", "data", "size", "source", "checkpoint", "missing"]
)
def test_volume_capture_matches_the_rotated_voter(fixture, fault):
    report = fixture()
    qualify_report(json.loads(json.dumps(report)), report["binary_sha256"])
    volumes = report["volumes"]
    if fault in ("catalog", "data"):
        start = 0 if fault == "catalog" else 3
        left, right = volumes[start : start + 2]
        left["sha256"], right["sha256"] = right["sha256"], left["sha256"]
    elif fault == "size":
        volumes[0]["archive_bytes"] += 1
    elif fault == "source":
        volumes[3]["source_volume_uid"] = "different-source"
    elif fault == "checkpoint":
        # This valid later sample passed the last outage write and
        # does not regress at restore, but it belongs to another capture.
        group = str(report.get("group", 13))
        report["post_recovery_checkpoints"]["4"][group] = data_cursor(
            int(group), 17, 18
        )
        report["restored_checkpoints"]["4"][group] = data_cursor(int(group), 17, 18)
        for row in report["post_restore_checkpoints"].values():
            row[group] = data_cursor(int(group), 17, 19)
    else:
        volumes[0].pop("capture_sha256", None)
    with pytest.raises(ValueError, match="volume capture"):
        qualify_report(report, None)


@pytest.mark.parametrize("shards", [1, 3])
@pytest.mark.parametrize(
    "fault",
    [
        "catalog",
        "data",
        "restored_uid",
        "restored_volume",
        "restored_volume_uid",
        "restored_path_sha256",
        "missing",
        "duplicate",
        "version",
        "count",
        "unbound",
        "extra",
        "cold_cut",
        "write_cut",
    ],
)
def test_volume_restore_joins_cold_receipts_to_the_replacement(shards, fault):
    from recovery.kind import volume_restore_digest

    report = fleet_report(shards=shards)
    copies = report["volumes"]
    index = 0 if fault == "catalog" else 3
    left, right = copies[index : index + 2]
    fields = (
        "restored_uid",
        "restored_volume",
        "restored_volume_uid",
        "restored_path_sha256",
    )
    if fault in ("catalog", "data"):
        # The six replacements still have unique, non-source identities.
        for field in fields:
            left[field], right[field] = right[field], left[field]
    elif fault in fields:
        left[fault] = "ab" * 32 if fault == "restored_path_sha256" else "another"
    elif fault == "missing":
        del left["reopened"]
    elif fault in ("duplicate", "version", "count"):
        if fault == "duplicate":
            left["reopened"] = right["reopened"]
        elif fault == "version":
            left["reopened"]["version"] = True
        else:
            left["reopened"]["envelopes"] = float(left["reopened"]["envelopes"])
        # A self-consistent digest cannot replace a voter-specific cold reopen.
        left["restore_sha256"] = volume_restore_digest(report, left)
    elif fault == "unbound":
        del left["restore_sha256"]
    elif fault == "extra":
        left["other_voter"] = right["voter"]
    else:
        # Both checkpoint histories still satisfy monotonic progress.
        group = str(report.get("group", 13))
        for row in report["post_restore_checkpoints"].values():
            row[group] = data_cursor(int(group), 17, 19)
        if fault == "cold_cut":
            # Confirm an independent later write before varying only the
            # cold sample. Both observations must be part of the receipt.
            add_receipts(report)
            qualify_report(report, None, shards=shards)
            report["restored_checkpoints"]["4"][group] = data_cursor(int(group), 17, 18)
    with pytest.raises(ValueError, match="volume restore"):
        qualify_report(report, None, shards=shards)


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


def test_kind_write_shares_deadline_and_never_retries_unknown_outcome(monkeypatch):
    import kind_encrypted_data as data
    import hosted_catalog_recovery as hosted

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.shards = 3
    drill.docs = {}
    drill.table = "docs"
    drill.api.cluster["4"] = {"orchestration_url": "http://localhost"}
    calls = []
    now = [10]
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(data.time, "sleep", lambda _: None)

    def respond(uri, method, body, *, headers, timeout):
        calls.append(timeout)
        if len(calls) == 1:
            now[0] += 6
            return 503, b"write unavailable", {}
        raise TimeoutError("unknown outcome")

    monkeypatch.setattr(hosted, "json_response", respond)
    with pytest.raises(TimeoutError, match="unknown outcome"):
        drill.write(4)
    assert calls == [45, 39]
    assert not drill.docs


@pytest.mark.parametrize(
    "body,expected",
    [
        ({"code": "transaction_precommit_read_unavailable"}, "retry"),
        ({"code": "transaction_precommit_aborted", "status": "aborted"}, "retry"),
        ({"code": "constraint_activation_pending"}, "retry"),
        ({"transaction_id": "unknown"}, "stop"),
        ({"status": "committed_pending"}, "stop"),
        ({"error": "transaction_outcome_unknown"}, "stop"),
        ({"retryable": False}, "stop"),
        ({"retry_after_ms": True}, "stop"),
        ({"retry_after_ms": 45000}, "timeout"),
        ({"retry_after_ms": 1 << 64}, "stop"),
        ({"committed": True}, "stop"),
        (
            b'{"code":"constraint_activation_pending","retryable":false,"retryable":true}',
            "stop",
        ),
        (b"write committed locally", "stop"),
    ],
)
def test_kind_precommit_retry_requires_a_definite_rejection(
    monkeypatch, body, expected
):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.shards = 3
    drill.docs = {}
    drill.forwards = {4: object()}
    clock = [2]
    writes = []
    if isinstance(body, dict):
        body = json.dumps(
            dict(
                code="transaction_precommit_read_unavailable",
                retryable=True,
                retry_after_ms=1000,
            )
            | body
        ).encode()

    def call(node, suffix, mutation, *, request_deadline):
        writes.append((node, suffix, json.dumps(mutation), request_deadline))
        return (503, body) if len(writes) == 1 else (200, b"{}")

    monkeypatch.setattr(drill, "call", call)
    monkeypatch.setattr(drill, "check_rows", lambda *args, **kwargs: None)
    monkeypatch.setattr(data.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        data.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay)
    )
    if expected == "retry":
        drill.write(4)
        assert len(writes) == 2 and writes[0] == writes[1]
        assert len(drill.docs) == 3 and clock == [3]
    else:
        with pytest.raises(TimeoutError if expected == "timeout" else RuntimeError):
            drill.write(4)
        assert len(writes) == 1 and not drill.docs and clock == [2]


@pytest.mark.parametrize(
    "receipt,reason",
    [
        (
            b'{"code":"transaction_outcome_unknown","retryable":false,"transaction_id":"private"}',
            "no replay",
        ),
        (b'{"code":"transaction_outcome_unknown","retryable":true}', "no replay"),
        (b'{"code":"conflict","code":"transaction_outcome_unknown"}', "unrecognized"),
        (b"private", "unrecognized"),
    ],
)
def test_kind_ambiguous_batch_never_replays_or_logs_receipts(
    monkeypatch, receipt, reason
):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.shards = 3
    drill.docs = {}
    writes = []

    def respond(node, suffix, mutation, *, request_deadline):
        writes.append((node, suffix))
        return 409, receipt

    monkeypatch.setattr(drill, "call", respond)
    with pytest.raises(RuntimeError, match=reason) as error:
        drill.write(4)
    assert "private" not in str(error.value)
    assert writes == [(4, "/batch")] and not drill.docs


def test_kind_verification_read_uses_remaining_deadline(monkeypatch):
    import kind_encrypted_data as data
    import hosted_catalog_recovery as hosted

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.docs = {"row0": "expected"}
    drill.table = "docs"
    drill.api.cluster["4"] = {"orchestration_url": "http://localhost"}
    now = [10]
    calls = []
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(data.time, "sleep", lambda _: None)

    def respond(uri, method, body, *, headers, timeout):
        assert method == "GET"
        calls.append(timeout)
        if len(calls) == 1:
            now[0] += 12
            return 503, b"", {}
        return 200, b'{"body":"expected"}', {}

    monkeypatch.setattr(hosted, "json_response", respond)
    drill.check_rows(4)
    assert calls == [45, 33]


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

    def request(api, node, method, path, *args, request_deadline=None):
        if method == "POST":
            return 200, json.dumps(snapshot)
        paths.append((node, path))
        key = path.split("/documents/")[1].split("?")[0]
        return 200, json.dumps({"body": drill.docs[key]})

    monkeypatch.setattr(data, "request", request)
    drill.groups = drill.placement()
    assert drill.groups == (13, 9, 25)
    monkeypatch.setattr(drill, "call", lambda *args, **kwargs: (201, b""))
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

    def unavailable(*args, request_deadline):
        assert request_deadline > 0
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
        return pod_log(row)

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
if test "$2" = verify-directory-manifest; then exit 0; fi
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
    _, first, resume = local_rotation_scripts(tmp_path, cli, targets)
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


@pytest.mark.parametrize("role", ["primary", "metadata", "wal", "data"])
@pytest.mark.parametrize("stage", ["prepare", "interrupt", "resume"])
@pytest.mark.parametrize(
    "fault", ["marker", "current", "checkpoint", "replay", "plaintext", "symlink", None]
)
def test_kind_rotation_authenticates_logged_controls_before_any_write(
    tmp_path, role, stage, fault
):
    cli = tmp_path / "cli"
    cli.write_text("""#!/bin/sh
set -eu
case "$2" in
    verify-directory-manifest)
        test "$4" = "replicas/$5/directory.key"
        if test -e "$5.done"; then test "$6" = current/$ROLE; else test "$6" = old/$ROLE; fi
        test "$(cat "$3")" = "$7"
        test "$8:$9" = 0:0
        echo "$5/$6/$7" >> authenticated
        echo control-receipt ;;
    rewrap-directory-primary)
        test ! -e "$4.done"
        touch "$4.done" ;;
    verify-directory-key)
        if test -e "$4.done" && test "$5" = old/$ROLE; then
            echo 'antfly storage: key rejected (error.Unavailable)' >&2
            exit 1
        fi
        echo "$4" ;;
    *) exit 14 ;;
esac
""")
    cli.chmod(0o700)
    for name in ("current", "old"):
        (tmp_path / name).mkdir()
        (tmp_path / name / role).write_text(name)
    targets = [(role, name, name) for name in ("first", "last")]
    controls = {
        "marker": ("wal.protection", "wal_protection"),
        "current": ("wal/index", "wal_current"),
        "checkpoint": ("wal/checkpoint.index", "wal_checkpoint"),
        "replay": ("wal/replay.index", "wal_replay"),
    }
    for _, name, _ in targets:
        store = tmp_path / "replicas" / name
        (store / "wal").mkdir(parents=True)
        for path, kind in controls.values():
            (store / path).write_text(kind)
    if fault in controls:
        (store / controls[fault][0]).write_text("wrong")
    elif fault == "plaintext":
        (store / "wal/replay.segments").touch()
    elif fault == "symlink":
        (store / "wal/replay.index").unlink()
        (store / "wal/replay.index").symlink_to(
            tmp_path / "replicas/first/wal/replay.index"
        )
    steps = rotation_scripts(str(cli), targets)
    script = (
        steps[["prepare", "interrupt", "resume"].index(stage)]
        .replace("/disk/replicas/", "replicas/")
        .replace("/old/", "old/")
        .replace("/current/", "current/")
    )
    result = subprocess.run(
        ["sh", "-c", script],
        cwd=tmp_path,
        env={"ROLE": role},
        capture_output=True,
        text=True,
    )
    assert (result.returncode == 0) == (fault is None), result.stderr
    changed = {p.stem for p in tmp_path.glob("*.done")}
    if fault:
        assert not changed
        return
    assert result.stdout.splitlines() == [
        line
        for name in ("first", "last")
        for line in [name, *(["control-receipt"] * len(controls))]
    ]
    assert (
        changed
        == {"prepare": set(), "interrupt": {"first"}, "resume": {"first", "last"}}[
            stage
        ]
    )
    checked = set((tmp_path / "authenticated").read_text().splitlines())
    for _, name, _ in targets:
        for _, kind in controls.values():
            assert f"{name}/old/{role}/{kind}" in checked
            if name in changed:
                assert f"{name}/current/{role}/{kind}" in checked


def test_kind_rotation_authenticates_real_controls_across_interruption(tmp_path):
    import os
    from pathlib import Path
    import secrets

    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")
    import antfly_embedded as af

    binary = Path(os.environ["ANTFLY_BIN"]).resolve()
    root = tmp_path.resolve()
    targets = [("primary", name, name) for name in ("first", "last")]
    for number, generation in enumerate(("old", "current"), 1):
        ring = root / generation / "primary"
        ring.parent.mkdir()
        ring.touch(mode=0o600)
        key = f"4-primary-{number}"
        ring.write_text(
            json.dumps(dict(active=key, keys=[dict(id=key, key=secrets.token_hex(32))]))
        )
    for _, name, owner in targets:
        with af.open(
            root / name,
            storage=af.Storage.DIRECTORY,
            directory_owner=owner,
            directory_keyring=root / "old/primary",
        ) as db:
            db.batch(
                [af.WriteIntent(key="row", value=b'{"message":"fixture"}')], timestamp=1
            )
    prepare, interrupt, resume = rotation_scripts(str(binary), targets)

    def run(script, *, rejected=False):
        local = (
            script.replace("/disk/replicas/", "./")
            .replace("/current/", "current/")
            .replace("/old/", "old/")
        )
        result = subprocess.run(
            ["sh", "-c", local], cwd=root, text=True, capture_output=True, timeout=45
        )
        assert (result.returncode != 0) == rejected, result.stderr
        return result.stdout

    def envelopes():
        return [(root / name / "directory.key").read_bytes() for _, name, _ in targets]

    before = run(prepare)
    original = envelopes()
    # Neither store can advance if the last control belongs to the first store.
    last = root / "last/wal/index"
    good = last.read_bytes()
    last.write_bytes((root / "first/wal/index").read_bytes())
    for step in (prepare, interrupt, resume):
        run(step, rejected=True)
        assert envelopes() == original
    last.write_bytes(good)
    assert run(interrupt) == before
    cut = envelopes()
    assert cut[0] != original[0] and cut[1] == original[1]
    first = root / "first/wal.protection"
    marker = first.read_bytes()
    first.write_bytes((root / "last/wal.protection").read_bytes())
    run(resume, rejected=True)
    assert envelopes() == cut
    first.write_bytes(marker)
    after = run(resume)
    assert len(rotation_evidence(before, after, 4, targets)) == 2
    assert run(resume) == after


@pytest.mark.parametrize("tag", [b"QPC2", b"QPC3", b"QPC4", b"QPC5", b"QPC6", b"QPC7"])
def test_checkpoint_checksum_covers_position_and_snapshot(tag, monkeypatch):
    import sys
    from recovery.quepaxa import applied_checkpoint

    payload = tag + b"".join(i.to_bytes(8, "little") for i in (12, 7, 5)) + bytes(32)
    if tag in (b"QPC3", b"QPC5", b"QPC7"):
        payload += (5).to_bytes(8, "big") + bytes(32)
    raw = payload + blake3(payload).digest()
    for offset in (20, 28, len(payload) - 1, len(raw) - 1):
        changed = bytearray(raw)
        changed[offset] ^= 1
        with pytest.raises(ValueError, match="checkpoint checksum"):
            applied_checkpoint(changed, 12)
    monkeypatch.setitem(sys.modules, "blake3", None)
    with pytest.raises(ValueError, match="requires blake3"):
        applied_checkpoint(raw, 12)


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "offline",
        "lost_peer",
        "shard",
        "checksum",
        "prefix",
        "app",
        "regressed",
        "no_write",
        "behind",
        "cold",
        "catalog",
    ],
)
def test_kind_replays_data_checkpoints(fault):
    report = multi_volume_report()
    check = report["rolling_checks"][1]
    cuts = check["data_checkpoints"]
    if fault == "missing":
        del check["data_checkpoints"]
    elif fault == "offline":
        cuts["during"]["5"] = cuts["before"]["5"]
    elif fault == "lost_peer":
        del cuts["during"]["4"]
    elif fault == "shard":
        del cuts["after"]["6"]["25"]
    elif fault == "checksum":
        cuts["during"]["4"]["13"] = data_cursor(13, 17, 13)[:-2] + "ff"
    elif fault == "prefix":
        cuts["after"]["5"]["13"] = data_cursor(13, 17, 13, b"x")
    elif fault == "app":
        cuts["after"]["5"]["13"] = data_cursor(13, 18, 13)
    elif fault == "regressed":
        cuts["before"]["4"]["13"] = data_cursor(13, 17, 10)
    elif fault == "no_write":
        cuts["during"]["4"]["13"] = cuts["before"]["4"]["13"]
    elif fault == "behind":
        cuts["after"]["5"]["13"] = cuts["before"]["5"]["13"]
    elif fault == "cold":
        report["isolated_reopens"][1]["data_checkpoints"]["5"]["9"] = data_cursor(
            9, 18, 14
        )
    elif fault == "catalog":
        report["rolling_checks"][3]["data_checkpoints"] = cuts
    with pytest.raises(ValueError):
        qualify_report(report, None)


@pytest.mark.parametrize(
    "field",
    ["post_recovery_checkpoints", "restored_checkpoints", "post_restore_checkpoints"],
)
def test_each_kind_volume_requires_checkpoint_progress(field):
    report = multi_volume_report()
    report[field]["6"]["25"] = data_cursor(
        25, 19, 17 if field == "post_restore_checkpoints" else 16
    )
    with pytest.raises(ValueError, match="progress|advance"):
        qualify_report(report, None)


@pytest.mark.parametrize(
    "fault",
    ["digest", "offline", "survivor", "changed", "catalog", "restored", "recovered"],
)
def test_kind_replays_all_placement_boundaries(fault):
    report = multi_volume_report()
    reports = report["rolling_checks"][1]["placement_reports"]
    if fault == "digest":
        report["placement_sha256"] = "f" * 64
    elif fault == "offline":
        reports["during"]["9"]["5"] = reports["before"]["9"]["5"]
    elif fault == "survivor":
        del reports["during"]["13"]["4"]
    elif fault == "changed":
        reports["after"]["9"]["5"]["relocation_generation"] += 1
    elif fault == "catalog":
        del report["rolling_checks"][-1]["placement_reports"]["25"]
    elif fault == "restored":
        report["post_restore_placement"]["13"]["6"]["voter_count"] = 2
    elif fault == "recovered":
        del report["post_recovery_placement"]["25"]
    with pytest.raises(ValueError):
        qualify_report(report, None)


def test_kind_placement_restarts_partial_round_and_pins_generations(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (17,)
    reports = fleet_report()["post_recovery_placement"]["17"]
    generation = 1
    calls = []

    def request(api, node, method, path, body, *, request_deadline):
        calls.append(node)
        voters = [v for v in data.DATA if v != 5]
        if len(calls) == 2:
            voters.remove(4)
        snapshot = dict(
            status=dict(metadata_incarnation=drill.incarnation),
            stores=[
                dict(
                    store_id=v,
                    group_statuses=[
                        dict(reports[str(v)], relocation_generation=generation)
                    ],
                )
                for v in voters
            ],
            placement_intents=[
                dict(
                    record=dict(group_id=17, local_node_id=v),
                    store_id=v,
                    peer_node_ids=list(data.DATA),
                    learner_node_ids=[],
                    serving_state="serving",
                    relocation_generation=generation,
                )
                for v in data.DATA
            ],
        )
        return 200, json.dumps(snapshot)

    monkeypatch.setattr(data, "request", request)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    assert set(drill.observe_placement(offline=5)["17"]) == {"4", "6"}
    assert calls == [1, 2, 3] * 2
    generation = 2
    with pytest.raises(RuntimeError, match="generation changed"):
        drill.observe_placement(offline=5)


def test_kind_waits_for_complete_placements_before_first_write(monkeypatch):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.physical = "docs"
    monkeypatch.setattr(drill, "start", lambda: None)
    monkeypatch.setattr(
        drill,
        "call",
        lambda *args, request_deadline: (
            201,
            json.dumps(dict(table_id=41, name=drill.table, statement_ready=True)),
        ),
    )
    monkeypatch.setattr(drill, "placement", lambda: (17,))
    monkeypatch.setattr(drill, "pvc_uid", str)
    monkeypatch.setattr(drill, "snapshot", lambda _: {"docs": 41})
    monkeypatch.setattr(drill, "check", lambda: None)
    monkeypatch.setattr(drill, "write", lambda _: pytest.fail("premature write"))
    now = [0.0]
    deadlines = []
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        data.time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)
    )

    def pending(*args, request_deadline):
        deadlines.append(request_deadline)
        return 503, b""

    monkeypatch.setattr(data, "request", pending)
    with pytest.raises(TimeoutError, match="placements"):
        drill.exercise()
    assert now[0] == 120 and set(deadlines) == {120}


def test_kind_rotation_waits_for_writes_on_every_shard(monkeypatch):
    import kind_encrypted_data as data

    def reports(**positions):
        return {
            node: {"13": data_cursor(13, 17, a), "25": data_cursor(25, 29, b)}
            for node, (a, b) in positions.items()
        }

    apps = {13: 17, 25: 29}
    before = reports(**{"4": (5, 8), "5": (6, 9), "6": (5, 8)})
    during = reports(**{"4": (7, 11), "6": (8, 10)})
    after = reports(**{"4": (9, 14), "5": (8, 11), "6": (10, 12)})
    pending = iter(
        [
            (5, reports(**{"4": (7, 9), "6": (7, 10)})),
            (5, during),
            (None, reports(**{"4": (9, 12), "5": (8, 10), "6": (9, 11)})),
            (None, after),
        ]
    )

    def observe(*, offline):
        expected, sample = next(pending)
        assert offline == expected
        return sample

    drill = data.DataDrill("unused", "fixture", "fixture")
    monkeypatch.setattr(drill, "capture_data_checkpoints", observe)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    capture = data.DataProgress(apps).prepare_restart(before, 5)
    assert drill.wait_for_checkpoints(capture.during, offline=5) == during
    assert drill.wait_for_checkpoints(capture.after) == after
    data.DataProgress(apps).restart(dict(before=before, during=during, after=after), 5)

    capture = data.DataProgress(apps).prepare_restart(before, 5)
    pending = iter([(5, {"4": during["4"]})])
    with pytest.raises(ValueError, match="voter roster"):
        drill.wait_for_checkpoints(capture.during, offline=5)


def test_kind_write_freezes_pre_write_positions_across_polls():
    from recovery.kind_receipts import DataProgress

    def reports(first, second):
        return {
            node: {"13": data_cursor(13, 17, first), "25": data_cursor(25, 29, second)}
            for node in ("4", "5", "6")
        }

    progress = DataProgress({13: 17, 25: 29})
    progress.sample(reports(4, 8), (4, 5, 6))
    observe = progress.write_observer()
    assert observe(reports(5, 8)) is None
    with pytest.raises(ValueError, match="progress"):
        observe(reports(4, 9))
    assert observe(reports(5, 9)) == reports(5, 9)


@pytest.mark.parametrize("phase", ["rejoined", "cold", "recovered", "restored"])
def test_kind_write_requires_every_replica_past_the_prior_shard_maximum(phase):
    report = multi_volume_report()
    isolated = report["isolated_reopens"]
    if phase == "rejoined":
        before = report["rolling_checks"][1]["data_checkpoints"]["before"]
        before["4"]["25"] = data_cursor(25, 19, 11)
    elif phase == "cold":
        # The last voter wrote once more after rejoining.
        isolated[0]["data_checkpoints"]["4"]["25"] = data_cursor(25, 19, 15)
    elif phase == "recovered":
        # A cold read on 6 already witnessed position 17. Peers reaching 17
        # from 16 have only caught up to that earlier write.
        isolated[2]["data_checkpoints"]["6"]["25"] = data_cursor(25, 19, 17)
        report["post_recovery_checkpoints"]["6"]["25"] = data_cursor(25, 19, 18)
        report["restored_checkpoints"]["6"]["25"] = data_cursor(25, 19, 18)
        for row in report["post_restore_checkpoints"].values():
            row["25"] = data_cursor(25, 19, 19)
    else:
        report["restored_checkpoints"]["6"]["25"] = data_cursor(25, 19, 18)
        report["post_restore_checkpoints"]["6"]["25"] = data_cursor(25, 19, 19)
    with pytest.raises(ValueError, match="advance"):
        qualify_report(report, None)


def test_kind_independent_cold_reads_are_not_membership_changes():
    report = multi_volume_report()
    first = report["isolated_reopens"][0]
    first["data_checkpoints"]["4"]["25"] = data_cursor(25, 19, 17)
    for field, index in (
        ("post_recovery_checkpoints", 18),
        ("restored_checkpoints", 18),
        ("post_restore_checkpoints", 19),
    ):
        for row in report[field].values():
            row["25"] = data_cursor(25, 19, index)
    # Capture this valid later cut after adjusting the independent cold reads.
    add_receipts(report)
    qualify_report(report, None)
    first["data_checkpoints"]["5"] = first["data_checkpoints"]["4"]
    with pytest.raises(ValueError, match="isolated"):
        qualify_report(report, None)


@pytest.mark.parametrize(
    "fault", ["none", "local_read", "repair", "count", "float", "duplicate", "unknown"]
)
def test_kind_pending_write_requires_complete_receipt_and_local_visibility(
    monkeypatch, fault
):
    import kind_encrypted_data as data

    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.shards = 3
    drill.docs = {}
    drill.forwards = {4: object(), 6: object()}
    writes = []
    reads = []

    def write(node, suffix, body, **kwargs):
        writes.append(node)
        receipt = dict(status="committed_pending", inserted=3, deleted=0, transformed=0)
        if fault == "repair":
            receipt["status"] = "committed_repair_required"
        elif fault == "count":
            receipt["inserted"] = 2
        elif fault == "float":
            receipt["inserted"] = 3.0
        elif fault == "duplicate":
            return 202, b'{"status":"unknown",' + json.dumps(receipt).encode()[1:]
        elif fault == "unknown":
            return 202, b"accepted"
        return 202, json.dumps(receipt).encode()

    def check(node, *, local=False):
        assert len(drill.docs) == 3
        reads.append((node, local))
        if local and node == 6 and fault == "local_read":
            raise RuntimeError("missing local document")

    monkeypatch.setattr(drill, "call", write)
    monkeypatch.setattr(drill, "check_rows", check)
    if fault == "none":
        drill.write(6)
    elif fault == "local_read":
        with pytest.raises(RuntimeError, match="missing local"):
            drill.write(6)
    else:
        with pytest.raises(RuntimeError, match="batch receipt"):
            drill.write(6)
        assert not reads and not drill.docs
    assert writes == [6]
    if fault in ("none", "local_read"):
        assert reads == [(4, False), (4, True), (6, False), (6, True)]
