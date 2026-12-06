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

"""Cold recovery with independent keys and opt-in encrypted macOS volumes."""

import hashlib
import json
import os
import plistlib
import secrets
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    resolve_binary_path,
)


@contextmanager
def encrypted_image(name):
    # Keep mountpoints out of pytest's recursive tmp_path cleanup. A failed
    # detach leaves the image and mount available for operator inspection.
    root = Path(tempfile.mkdtemp(prefix="antfly-af-", dir="/private/tmp"))
    mount = root / name
    image = root / "disk.sparseimage"
    mount.mkdir()
    secret = secrets.token_hex(32).encode() + b"\0"

    def disk(*args, password=None):
        return subprocess.run(
            ["hdiutil", *map(str, args)],
            input=password,
            capture_output=True,
            timeout=90,
            check=True,
        ).stdout

    try:
        disk(
            "create",
            "-quiet",
            "-type",
            "SPARSE",
            "-size",
            "4g",
            "-fs",
            "APFS",
            "-encryption",
            "AES-256",
            "-volname",
            name,
            "-stdinpass",
            image,
            password=secret,
        )
        assert plistlib.loads(disk("isencrypted", "-plist", image))["encrypted"]
        disk(
            "attach",
            "-plist",
            "-nobrowse",
            "-noautoopen",
            "-mountpoint",
            mount,
            "-stdinpass",
            image,
            password=secret,
        )
        try:
            assert mount.is_mount()
            yield mount
        finally:
            disk("detach", mount)
    finally:
        if not mount.is_mount():
            mount.rmdir()
            image.unlink(missing_ok=True)
            root.rmdir()


@contextmanager
def node_on_volume(volume, binary, monkeypatch):
    config = volume / "config.json"
    repository = volume / "repository"
    repository.mkdir()
    config.write_text(
        json.dumps(
            {
                "connections": {
                    "recovery": {
                        "kind": "external_io",
                        "capabilities": ["backup.write", "restore.read"],
                        "external_io": {
                            "protocol": "filesystem",
                            "root": str(repository),
                        },
                    }
                }
            }
        )
    )
    with monkeypatch.context() as environment:
        environment.setenv("TMPDIR", str(volume))
        environment.setattr(tempfile, "tempdir", str(volume))
        server = StandaloneAntflyServer(binary, "127.0.0.1", 0, config_path=config)
        try:
            assert server.root.stat().st_dev == volume.stat().st_dev
            yield server, repository
        finally:
            server.stop()


def keyring(path, key_id):
    with open(path, "x", opener=lambda name, flags: os.open(name, flags, 0o600)) as key:
        json.dump(
            {"active": key_id, "keys": [{"id": key_id, "key": secrets.token_hex(32)}]},
            key,
        )
    return path


@pytest.mark.e2e_resource("antfly_process")
def test_lite_cli_cold_recovery_with_independent_keys(tmp_path):
    keys = [
        keyring(tmp_path / f"{name}.json", name)
        for name in ("writer", "archive", "recovery")
    ]
    check_lite_cli_cold_recovery(tmp_path, *keys)

    # Reconcile the two retained formats after the writer and archive
    # credentials are gone. Only the recovery keyring is still available.
    copies = []
    for name, fmt in (("rewrapped.aflite", "aflite"), ("rekey.afe", "afe")):
        with (tmp_path / name).open("rb") as ciphertext:
            digest = hashlib.file_digest(ciphertext, "sha256").hexdigest()
        copies.append(
            {"ref": f"fixture:{name}:1", "path": name, "format": fmt, "sha256": digest}
        )
    manifest = tmp_path / "retention.json"
    script = (
        Path(__file__).resolve().parents[3]
        / "scripts"
        / "verify_retained_backup_keys.py"
    )
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))

    def audit(retiring):
        manifest.write_text(json.dumps({"version": 1, "copies": copies}))
        result = subprocess.run(
            [
                sys.executable,
                script,
                manifest,
                "--retiring-key",
                retiring,
                "--file-keyring",
                keys[2],
                "--archive-keyring",
                keys[2],
                "--antfly",
                binary,
                "--staging-dir",
                tmp_path / "scratch",
            ],
            capture_output=True,
            timeout=180,
        )
        report = json.loads(result.stdout)
        assert (
            report["inventory_sha256"]
            == hashlib.sha256(manifest.read_bytes()).hexdigest()
        )
        return result.returncode, [r["status"] for r in report["copies"]]

    assert audit("writer") == (0, ["verified_other_key", "verified_other_key"])
    assert audit("recovery") == (1, ["requires_key", "requires_key"])
    copies[1]["sha256"] = "0" * 64
    assert audit("recovery") == (2, ["requires_key", "unverified"])


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_QUALIFY_AWS_KMS") != "1",
    reason="requires three dedicated AWS KMS keys",
)
def test_aws_kms_lite_cli_cold_recovery(tmp_path):
    keys = []
    arns = set()
    for name in ("writer", "archive", "recovery"):
        arn = os.environ[f"ANTFLY_TEST_KMS_{name.upper()}_ARN"]
        arns.add(arn)
        path = tmp_path / f"{name}.json"
        path.write_text(
            json.dumps({"active": arn, "keys": [{"id": arn, "aws_kms": {}}]})
        )
        keys.append(path)
    assert len(arns) == 3
    profiles = [
        os.environ[f"ANTFLY_TEST_KMS_{role}_PROFILE"] for role in ("WRITER", "RECOVERY")
    ]
    assert profiles[0] != profiles[1]
    # Each child resolves the named profile. Ambient workload credentials
    # would otherwise take precedence or allow a fallback to the host role.
    base_env = os.environ.copy()
    for name in (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    ):
        base_env.pop(name, None)
    writer_env, recovery_env = [
        {**base_env, "AWS_PROFILE": profile, "AWS_EC2_METADATA_DISABLED": "true"}
        for profile in profiles
    ]
    check_lite_cli_cold_recovery(
        tmp_path, *keys, writer_env=writer_env, recovery_env=recovery_env
    )


def check_lite_cli_cold_recovery(
    tmp_path, writer, archive_key, recovery, *, writer_env=None, recovery_env=None
):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    db = tmp_path / "patients.aflite"
    snapshot = tmp_path / "physical.aflite"
    archive = tmp_path / "logical.afe"
    restored = tmp_path / "recovered.aflite"
    marker = secrets.token_hex(32)
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"inserts": {"record": {"value": marker}}}))

    phase_env = writer_env

    def cli(*args, check=True, env=None):
        return subprocess.run(
            [binary, *map(str, args)],
            cwd=tmp_path,
            env=phase_env if env is None else env,
            capture_output=True,
            timeout=90,
            check=check,
        )

    source = ("lite", "--file-keyring", writer)
    cli(*source, "init", db)
    cli(*source, "batch", db, "--file", batch)
    cli(*source, "snapshot", db, "--out", snapshot)
    cli(*source, "backup", db, "--out", archive, "--keyring", archive_key)

    def verify_archive(path, keys, env=None):
        report = json.loads(
            cli(
                "--no-agent",
                "backup",
                "verify",
                "--input",
                path,
                "--keyring",
                keys,
                env=env,
            ).stdout
        )
        assert report["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
        assert report["size_bytes"] == path.stat().st_size
        assert report["payload_bytes"] > 0
        return report

    before = verify_archive(archive, archive_key)
    assert before["wrapping_key_id"] == json.loads(archive_key.read_text())["active"]
    for action in ("rewrap", "rekey"):
        output = tmp_path / f"{action}.afe"
        cli(
            "--no-agent",
            "backup",
            action,
            "--input",
            archive,
            "--out",
            output,
            "--keyring",
            archive_key,
            "--new-keyring",
            recovery,
        )
        after = verify_archive(output, recovery, env=recovery_env)
        assert after["wrapping_key_id"] == json.loads(recovery.read_text())["active"]
        assert (after["stream_id"] == before["stream_id"]) == (action == "rewrap")
        assert after["sha256"] != before["sha256"]
    damaged = tmp_path / "trailing.afe"
    damaged.write_bytes(archive.read_bytes() + b"X")
    for invalid, keys in ((damaged, archive_key), (archive, recovery)):
        failed = cli(
            "--no-agent",
            "backup",
            "verify",
            "--input",
            invalid,
            "--keyring",
            keys,
            check=False,
        )
        assert failed.returncode != 0
        assert b"wrapping_key_id" not in failed.stdout
    for artifact in (db, snapshot, archive):
        assert marker.encode() not in artifact.read_bytes()

    def inspect_physical(path, keys=None, env=None):
        args = [
            "--no-agent",
            "backup",
            "inspect",
            "--input",
            path,
            "--staging-dir",
            scratch,
        ]
        if keys is not None:
            args.extend(("--file-keyring", keys))
        return json.loads(cli(*args, env=env).stdout)

    def check_physical(path, keys, env=None):
        report = inspect_physical(path, keys, env)
        assert report["completeness"]["scan_complete"]
        assert report["inventory"]["documents"] == 1
        source = report["source"]
        with path.open("rb") as ciphertext:
            assert (
                source["sha256"]
                == hashlib.file_digest(ciphertext, "sha256").hexdigest()
            )
            ciphertext.seek(8)
            assert source["file_protection"]["file_id"] == ciphertext.read(16).hex()
        assert (
            source["file_protection"]["wrapping_key_id"]
            == json.loads(keys.read_text())["active"]
        )
        return source

    initial = check_physical(snapshot, writer)
    # The wrapping provider still accepts this envelope. A changed protected
    # header tag must prevent publication of either identity or digest.
    tampered = tmp_path / "damaged-header.aflite"
    shutil.copyfile(snapshot, tampered)
    with tampered.open("r+b") as file:
        file.seek(4095)
        corrupted = file.read(1)[0] ^ 1
        file.seek(4095)
        file.write(bytes([corrupted]))
    invalid = inspect_physical(tampered, writer)
    assert not invalid["completeness"]["scan_complete"]
    assert invalid["source"]["file_protection"] is None
    assert invalid["source"]["sha256"] is None

    rotated_files = [tmp_path / "rewrapped.aflite", tmp_path / "rekeyed.aflite"]
    for mode, output in zip(("rewrap", "rekey"), rotated_files, strict=True):
        failed = cli(
            *source,
            mode,
            db,
            "--out",
            output,
            "--new-keyring",
            tmp_path / "unavailable-keyring",
            check=False,
        )
        assert failed.returncode and not output.exists()
        cli(*source, mode, db, "--out", output, "--new-keyring", recovery)
        assert cli(*source, "status", output, check=False).returncode
        rotated = check_physical(output, recovery, env=recovery_env)
        assert rotated["sha256"] != initial["sha256"]
        assert (
            rotated["file_protection"]["file_id"]
            == initial["file_protection"]["file_id"]
        ) == (mode == "rewrap")
    if recovery_env is not None:
        # The keyring and a valid physical snapshot are both still present.
        # The recovery role must be denied decryption under the writer ARN.
        assert cli(
            *source, "status", snapshot, env=recovery_env, check=False
        ).returncode
        phase_env = recovery_env
    writer.unlink()
    db.unlink()
    batch.unlink()
    locked = inspect_physical(snapshot)
    assert locked["completeness"]["failure_code"] == "file_key_required"
    assert locked["source"]["file_protection"] is None
    assert locked["source"]["sha256"] is None
    assert not locked["completeness"]["scan_complete"]
    assert cli(
        "lite", "--file-keyring", recovery, "status", snapshot, check=False
    ).returncode
    target = ("lite", "--file-keyring", recovery)
    cli(
        *target,
        "restore",
        archive,
        "--out",
        restored,
        "--keyring",
        archive_key,
        "--staging-dir",
        scratch,
    )
    archive_key.unlink()
    archive.unlink()
    assert list(scratch.iterdir()) == []
    assert marker.encode() not in restored.read_bytes()
    assert cli("lite", "status", restored, check=False).returncode
    for recovered in (restored, *rotated_files):
        row = json.loads(cli(*target, "lookup", recovered, "--key", "record").stdout)
        assert row["_source"]["value"] == marker


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.skipif(
    sys.platform != "darwin"
    or os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1",
    reason="requires opt-in to mounting disposable encrypted APFS images",
)
@pytest.mark.parametrize("backup_format", ["portable", "native"])
@pytest.mark.parametrize("rotation", ["rewrap", "rekey"])
def test_rotated_backup_on_replacement_volume(monkeypatch, backup_format, rotation):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    env = {
        **os.environ,
        "ANTFLY_USERNAME": "admin",
        "ANTFLY_PASSWORD": AUTH_BOOTSTRAP_PASSWORD,
    }
    env.pop("ANTFLY_TOKEN", None)

    def cli(workdir, *args, check=True):
        result = subprocess.run(
            [binary, "--no-agent", *map(str, args)],
            env={**env, "TMPDIR": str(workdir)},
            cwd=workdir,
            capture_output=True,
            timeout=90,
        )
        if check and result.returncode:
            pytest.fail(
                f"antfly {args[0]} exited {result.returncode}\n"
                + result.stderr.decode(errors="replace")[-3000:]
            )
        return result

    marker = secrets.token_hex(24)
    with encrypted_image("backup") as backup, encrypted_image("identity") as identity:
        recovery_key = keyring(identity / "key.json", "recovery")
        retained = backup / "retained.afe"
        with (
            encrypted_image("source") as source,
            node_on_volume(source, binary, monkeypatch) as (node, repo),
        ):
            writer_key = keyring(source / "writer.json", "writer")
            url = node.api_url + "/tables/patients"
            requests.post(url, json={"indexes": {}}, timeout=30).raise_for_status()
            requests.post(
                url + "/batch",
                json={
                    "inserts": {"row1": {"value": marker}},
                    "sync_level": "full_index",
                },
                timeout=30,
            ).raise_for_status()
            original = source / "original.afe"
            cli(
                source,
                "backup",
                "--table",
                "patients",
                "--format",
                backup_format,
                "--backup-id",
                "cold",
                "--connection",
                "recovery",
                "--location",
                repo.as_uri(),
                "--url",
                node.url,
                "--out",
                original,
                "--keyring",
                writer_key,
            )
            cli(
                source,
                "backup",
                rotation,
                "--input",
                original,
                "--out",
                retained,
                "--keyring",
                writer_key,
                "--new-keyring",
                recovery_key,
            )
            assert marker.encode() not in retained.read_bytes()

        # The source volume, its repository and the writer key are now gone.
        with (
            encrypted_image("replacement") as target,
            node_on_volume(target, binary, monkeypatch) as (node, repo),
        ):

            def restore(*credentials, archive=retained, check=True):
                return cli(
                    target,
                    "restore",
                    "--input",
                    archive,
                    "--staging-dir",
                    target,
                    "--table",
                    "recovered",
                    "--connection",
                    "recovery",
                    "--location",
                    (repo / "cold").as_uri(),
                    "--url",
                    node.url,
                    "--wait",
                    *credentials,
                    check=check,
                )

            url = node.api_url + "/tables/recovered"
            wrong_key = keyring(target / "wrong.json", "recovery")

            def assert_unpublished(*credentials, archive=retained):
                assert (
                    restore(*credentials, archive=archive, check=False).returncode != 0
                )
                assert requests.get(url, timeout=10).status_code == 404
                assert not list(target.glob(".antfly-restore-*"))

            assert_unpublished()
            assert_unpublished("--keyring", wrong_key)
            damaged = target / "damaged.afe"
            shutil.copyfile(retained, damaged)
            with damaged.open("r+b") as stream:
                stream.seek(-1, os.SEEK_END)
                last_byte = stream.read(1)[0]
                stream.seek(-1, os.SEEK_END)
                stream.write(bytes([last_byte ^ 1]))
            assert_unpublished("--keyring", recovery_key, archive=damaged)
            with damaged.open("r+b") as stream:
                stream.truncate(stream.seek(-1, os.SEEK_END))
            assert_unpublished("--keyring", recovery_key, archive=damaged)
            restore("--keyring", recovery_key)
            row = requests.get(url + "/documents/row1", timeout=10)
            row.raise_for_status()
            assert marker in row.text
