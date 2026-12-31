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

import json
from types import SimpleNamespace
import pytest
from recovery import drills


@pytest.mark.parametrize("changed", ["authority", "options", "file", "field", "antfly"])
def test_provider_acquisition_cannot_switch_managed_authority(
    tmp_path, monkeypatch, changed
):
    for name in ("archive", "directory", "authority", "file", "field", "antfly"):
        (tmp_path / name).write_bytes(b"fixture")
    config = tmp_path / "options"
    config.write_text(json.dumps(dict(file_keyring="file", field_keyring="field")))
    args = SimpleNamespace(
        antfly=tmp_path / "antfly",
        archive_size=1,
        timeout_seconds=5,
        archive_sha256="01" * 32,
        archive_keyring=tmp_path / "archive",
        directory_keyring=tmp_path / "directory",
        managed_options=config,
        managed_operator_secret=tmp_path / "authority",
        checks="checks",
    )
    monkeypatch.setattr(drills, "load_managed_recovery_checks", lambda *args: ())
    recovery = drills.ArchiveRecovery(args, managed=True)
    replacement = tmp_path / "replacement"
    replacement.write_bytes((tmp_path / changed).read_bytes())
    replacement.replace(tmp_path / changed)

    def unexpected(*args):
        pytest.fail("restore started after authority changed")

    monkeypatch.setattr(drills, "restore_managed_archive", unexpected)
    with pytest.raises(drills.VerificationError, match="during archive acquisition"):
        recovery.restore(tmp_path / "archive", unexpected)


def test_managed_directory_requires_separate_root_audit(tmp_path):
    import hashlib
    from recovery.managed import _verified_generation

    key = tmp_path / "directory.key"
    key.write_bytes(b"first")
    with pytest.raises(ValueError, match="missing managed root"):
        _verified_generation(tmp_path, {})
    approved = {key: hashlib.sha256(b"first").hexdigest()}
    assert _verified_generation(tmp_path, approved).files == 1
    key.write_bytes(b"second")
    with pytest.raises(ValueError, match="changed managed root"):
        _verified_generation(tmp_path, approved)


@pytest.mark.parametrize(
    "relative",
    [
        "writer.lock",
        "embedded/tables/5/wal.lock",
        "embedded/tables/3.aflite",
        "embedded/tables/3.aflite.lock",
        "embedded/tables/3.aflite.aflite-lock",
        "embedded/tables/.aflite-lease-publication.lock",
        "embedded/tables/.aflite-maintenance-" + "1e" * 32 + ".lock",
    ],
)
def test_managed_directory_rechecks_busy_owner_even_without_file_changes(
    tmp_path, relative
):
    from recovery.generations import current_generations, root_generation
    from recovery.managed import _verified_generation

    fcntl = pytest.importorskip("fcntl")
    path = tmp_path / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"nonempty lock region or Lite data")
    pin = _verified_generation(tmp_path, {})
    ordinary = root_generation(tmp_path, 4096)
    with path.open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_SH)
        with pytest.raises(ValueError, match="managed_generation_in_use"):
            _verified_generation(tmp_path, {})
        assert not current_generations([(tmp_path, pin)])
        assert current_generations([(tmp_path, ordinary)])
    assert current_generations([(tmp_path, pin)])


@pytest.mark.parametrize("member", [None, "table.aflite", "nested/spool"])
def test_managed_directory_refuses_unpublished_private_generation(tmp_path, member):
    from recovery import managed

    stage = tmp_path / "embedded/tables" / (".antfly-protected-" + "ab" * 16)
    stage.mkdir(parents=True)
    if member:
        path = stage / member
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b"sealed generation")
    with pytest.raises(ValueError, match="managed_generation_staging_incomplete"):
        managed._verified_generation(tmp_path, {})
    with pytest.raises(ValueError, match="managed_generation_staging_incomplete"):
        managed.inspect(tmp_path, {}, bytes(32))


def test_managed_inspection_refuses_nested_lite_copies_before_open(tmp_path):
    from recovery import managed

    archive = tmp_path / "embedded/tables/retained"
    archive.mkdir(parents=True)
    (archive / "2.aflite").write_bytes(b"retained predecessor")
    with pytest.raises(ValueError, match="untracked_managed_generation"):
        managed.inspect(tmp_path, {}, bytes(32))


@pytest.mark.parametrize("fault", ["short", "link", "symlink"])
def test_provider_download_requires_exact_private_file(tmp_path, fault):
    archive = tmp_path / "retained.afe"
    other = tmp_path / "external"
    other.write_bytes(b"ab")
    if fault == "short":
        archive.write_bytes(b"a")
    elif fault == "link":
        archive.hardlink_to(other)
    else:
        archive.symlink_to(other)
    with pytest.raises(drills.VerificationError, match="private archive"):
        drills.private_download(archive, 2)


@pytest.mark.parametrize(
    "changed",
    [
        "mount",
        "archive",
        "field",
        "file",
        "authority",
        "options",
        "profiles",
        "antfly",
        "during_authentication",
        "keyrings",
        "historical",
        "during_head",
        "inventory",
    ],
)
def test_s3_retirement_pins_authority_before_listing(tmp_path, monkeypatch, changed):
    import verify_aws_storage_encryption as aws

    for name in ("archive", "authority", "file", "field", "antfly"):
        (tmp_path / name).write_bytes(b"test")
    mount = tmp_path / "mount"
    mount.symlink_to("archive")
    (tmp_path / "options").write_text(
        json.dumps(dict(file_keyring="file", field_keyring="field"))
    )
    profiles = tmp_path / "profiles"
    profiles.write_text(
        json.dumps(
            dict(
                managed=dict(
                    archive_keyring="mount",
                    options="options",
                    operator_secret="authority",
                )
            )
        )
    )
    inventory = tmp_path / "inventory"
    key = "arn:aws:kms:us-west-2:123456789012:key/current"
    copy = dict(
        object_key="vault/copy",
        version_id="v1",
        size_bytes=1,
        sha256="0" * 64,
        kms_key_arn=key,
    )
    keyrings = tmp_path / "keyrings"
    (tmp_path / "historical").write_bytes(b"previous")
    keyrings.write_text(json.dumps({"managed": {"keyring": "historical"}}))
    if changed in ("keyrings", "historical"):
        copy.update(format="afe", recovery_profile="managed")
    elif changed != "mount":
        copy.update(format="managed_afe", tables=["docs"], recovery_profile="managed")
    scope = dict(bucket="backups", bucket_owner="123456789012", prefix="vault/")
    copies = [copy]
    if changed in ("keyrings", "historical"):
        # Select the same name from both registries. Caching by name
        # alone would reuse the managed authority for the older AFE.
        copies.insert(
            0, dict(copy, version_id="v2", format="managed_afe", tables=["docs"])
        )
    inventory.write_text(json.dumps(dict(version=1, copies=copies, **scope)))
    args = SimpleNamespace(
        **scope,
        timeout_seconds=30,
        retiring_key=["retired"],
        retiring_archive_cipher=[],
        archive_keyring=mount,
        managed_recovery_profiles=profiles,
        keyring_profiles=keyrings,
        inventory=inventory,
        bucket_key_arn=key,
        region="us-west-2",
        antfly=tmp_path / "antfly",
        scratch_dir=tmp_path,
        recovery_role_id="reader",
    )

    def rotate(name):
        replacement = tmp_path / "replacement"
        replacement.write_bytes((tmp_path / name).read_bytes())
        replacement.replace(tmp_path / name)

    def authenticate(*args):
        rotate("field")
        return dict(
            payload_format="managed_embedded",
            wrapping_key_id="key",
            stream_id="01" * 16,
            cipher="aes256-gcm",
        )

    def listing(*args):
        if changed not in ("during_authentication", "during_head"):
            rotate(changed)
        return {
            ("vault/copy", row["version_id"]): (row == copies[0], 1, "etag")
            for row in copies
        }, {}

    def download(*args, download, listing_etag):
        assert changed == "during_authentication"
        download[0].write_bytes(b"x")
        return {}

    def unexpected(*args):
        pytest.fail("archive authentication started with a changed authority")

    monkeypatch.setattr(aws, "verify_bucket_key", lambda *args: None)
    monkeypatch.setattr(aws, "list_s3_retirement_versions", listing)
    monkeypatch.setattr(aws, "recovery_identity", lambda *args: {})
    requests = []

    def recover(service, action, *args):
        requests.append((service, action))
        rotate("authority")
        return {}

    if changed != "during_head":
        monkeypatch.setattr(aws, "read_s3_version", download)
    monkeypatch.setattr(aws, "managed_dependencies", unexpected)
    monkeypatch.setattr(
        aws,
        "verify_recovery_archive",
        authenticate if changed == "during_authentication" else unexpected,
    )
    reason = "inventory changed" if changed == "during_head" else "authority changed"
    with pytest.raises(drills.VerificationError, match=reason):
        aws.verify_s3_retirement(lambda *args: {"Status": "Enabled"}, recover, args)
    if changed == "during_head":
        assert requests == [("s3api", "head-object")]


def test_direct_recovery_preserves_request_deadline_and_reusable_profile(
    tmp_path, monkeypatch
):
    for name in ("archive", "destination", "antfly"):
        (tmp_path / name).touch()
    args = SimpleNamespace(
        antfly=tmp_path / "antfly",
        archive_size=1,
        timeout_seconds=5,
        archive_sha256="01" * 32,
        document_sha256="02" * 32,
        archive_keyring=tmp_path / "archive",
        file_keyring=tmp_path / "destination",
    )
    now = 100
    monkeypatch.setattr(drills.time, "monotonic", lambda: now)
    first = drills.ArchiveRecovery(args, managed=False)
    assert first.args.deadline == 105
    assert not hasattr(args, "deadline")
    now = 106
    second = drills.ArchiveRecovery(args, managed=False)
    assert second.args.deadline == 111
    args.deadline = 107
    third = drills.ArchiveRecovery(args, managed=False)
    assert third.args.deadline == 107
    args.deadline = 999
    assert drills.ArchiveRecovery(args, managed=False).args.deadline == 111
    assert args.deadline == 999
    with pytest.raises(drills.VerificationError, match="deadline exceeded"):
        first.restore_download("fixture", None, None)


def test_recovery_cli_charges_post_command_generation_checks(tmp_path, monkeypatch):
    executable = tmp_path / "antfly"
    executable.touch()
    now = 100
    calls = []
    current = drills.current_generations

    def run(command, **kwargs):
        calls.append(kwargs["timeout"])
        return SimpleNamespace(returncode=0)

    def recheck(pins):
        nonlocal now
        if calls:
            now = 105
        return current(pins)

    monkeypatch.setattr(drills.time, "monotonic", lambda: now)
    monkeypatch.setattr(drills.subprocess, "run", run)
    monkeypatch.setattr(drills, "current_generations", recheck)
    cli = drills.recovery_cli(
        SimpleNamespace(antfly=executable, timeout_seconds=30, deadline=105), tmp_path
    )
    for command in ("verify", "restore"):
        with pytest.raises(drills.VerificationError, match="deadline exceeded"):
            cli("backup", command)
    assert calls == [5]


@pytest.mark.parametrize("expiry", ["encoding", "validation", None])
def test_managed_recovery_charges_request_and_validation(tmp_path, monkeypatch, expiry):
    from recovery import archives

    now = 100
    calls = []
    validate = archives.managed_descriptors

    def encode(request):
        nonlocal now
        now += 5 if expiry == "encoding" else 2
        return json.dumps(request)

    def run(command, **kwargs):
        calls.append(kwargs["timeout"])
        assert json.loads(kwargs["input"]) == [{}, ["reports"], []]
        table = dict(
            file_id="cd" * 16,
            policy_id="ef" * 16,
            file_wrapping_key_id="file",
            field_wrapping_key_id="field",
        )
        return SimpleNamespace(stdout=json.dumps([table]))

    def check(rows, **kwargs):
        nonlocal now
        result = validate(rows, **kwargs)
        if expiry == "validation":
            now = 105
        return result

    monkeypatch.setattr(drills.time, "monotonic", lambda: now)
    monkeypatch.setattr(drills.subprocess, "run", run)
    monkeypatch.setattr(
        archives, "managed_inputs", lambda profile: ({}, "operator", [])
    )
    monkeypatch.setattr(archives, "json", SimpleNamespace(dumps=encode))
    monkeypatch.setattr(archives, "managed_descriptors", check)
    inputs = (
        dict(tables=["reports"], sha256="01" * 32),
        tmp_path,
        "archive.afe",
        105,
        dict(archive_keyring="archive"),
    )
    if expiry:
        with pytest.raises(drills.VerificationError, match="deadline exceeded"):
            archives.managed_dependencies(*inputs)
    else:
        rows, _ = archives.managed_dependencies(*inputs)
        assert rows[0]["table"] == "reports"
    assert calls == ([] if expiry == "encoding" else [3])
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("provider", ["gcs", "s3"])
def test_expired_recovery_stops_before_provider_identity(provider, monkeypatch):
    import verify_aws_storage_encryption as aws
    import verify_gcs_backup_recovery as gcs

    def unexpected(*args, **kwargs):
        pytest.fail("expired recovery attempted provider access")

    args = SimpleNamespace(
        timeout_seconds=30,
        deadline=0,
        archive_size=1,
        project_number="12345",
        bucket="tenant-backups",
        generation="1746201600000000",
        kms_key="projects/backup/locations/global/keyRings/recovery/cryptoKeys/storage",
        checks=None,
        object="tenant/backup.afe",
        object_key="tenant/backup.afe",
        version_id="v1",
    )
    monkeypatch.setattr(gcs, "GoogleReader", unexpected)
    monkeypatch.setattr(aws, "recovery_identity", unexpected)
    with pytest.raises(drills.VerificationError, match="deadline exceeded"):
        if provider == "gcs":
            gcs.verify(args)
        else:
            aws.verify_s3_restore(unexpected, unexpected, args, managed=False)
    assert args.deadline == 0


@pytest.mark.parametrize("changed", ["destination", "scratch"])
def test_recovery_rechecks_inputs_after_provider_identity(tmp_path, changed):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    for name in ("archive", "destination", "antfly"):
        (tmp_path / name).touch()
    recovery = drills.ArchiveRecovery(
        SimpleNamespace(
            antfly=tmp_path / "antfly",
            archive_size=1,
            timeout_seconds=30,
            archive_sha256="01" * 32,
            document_sha256="02" * 32,
            archive_keyring=tmp_path / "archive",
            file_keyring=tmp_path / "destination",
            scratch_dir=scratch,
        ),
        managed=False,
    )
    if changed == "scratch":
        scratch.rename(tmp_path / "original")
        scratch.mkdir()
    else:
        replacement = tmp_path / "replacement"
        replacement.touch()
        replacement.replace(tmp_path / "destination")

    def unexpected(*args):
        pytest.fail("stale recovery inputs reached provider download")

    with pytest.raises(drills.VerificationError, match="during archive acquisition"):
        recovery.restore_download("antfly-restore-", unexpected, unexpected)
    assert not list(scratch.iterdir())


def test_options_use_mount_relative_keyrings_and_pin_both_paths(tmp_path):
    from recovery.authority import managed_inputs
    from recovery.generations import current_generations

    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "options").write_text(
        json.dumps(dict(file_keyring="file", field_keyring="field"))
    )
    mount = tmp_path / "options"
    mount.symlink_to(secret / "options")
    for name in ("file", "field", "operator"):
        (tmp_path / name).write_bytes(b"fixture")
    options, _, observed = managed_inputs(
        dict(options=mount, operator_secret=tmp_path / "operator")
    )
    assert options["field_keyring"] == str(tmp_path / "field")
    assert {mount, secret / "options"} <= dict(observed).keys()
    assert current_generations(observed)
    mount.unlink()
    mount.write_bytes((secret / "options").read_bytes())
    assert not current_generations(observed)


def test_profile_reader_rejects_replacement_before_open(tmp_path):
    from recovery.authority import pin_file, read_document

    path = tmp_path / "options"
    path.write_text("{}")
    pins = pin_file(path)
    replacement = tmp_path / "replacement"
    replacement.write_text("{}")
    replacement.replace(path)
    with pytest.raises(ValueError, match="changed before reading"):
        read_document(pins)


@pytest.mark.parametrize("changed", ["archive", "key"])
def test_recheck_authority_between_archive_authentication_and_restore(
    tmp_path, monkeypatch, changed
):
    archive = tmp_path / "archive"
    key = tmp_path / "key"
    for path in (archive, key):
        path.write_bytes(b"x")

    def inspect(*args):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"x")
        replacement.replace(tmp_path / changed)
        return {}

    monkeypatch.setattr(drills, "verify_recovery_archive", inspect)
    args = SimpleNamespace(archive_size=1, archive_sha256="01" * 32)
    with pytest.raises(drills.VerificationError, match="during archive authentication"):
        drills.authenticate_download(
            args, None, archive, key, [drills.recovery_generation(key)]
        )


@pytest.mark.parametrize(
    "fault",
    ["stable", "empty", "hardlink", "symlink", "restore", "status", "lookup"],
)
def test_lite_restore_binds_cold_reads_to_private_destination(tmp_path, fault):
    from subprocess import CompletedProcess

    archive = tmp_path / "retained.afe"
    destination = tmp_path / "recovered.aflite"
    ring = tmp_path / "ring"
    ring.write_bytes(b"keyring")
    archive.write_bytes(b"archive")
    observed = [drills.recovery_generation(path) for path in (archive, ring)]
    commands = []
    source = {"message": "fixture"}

    def replace(path):
        replacement = tmp_path / "replacement"
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)

    def antfly(*command):
        if "restore" in command:
            commands.append("restore")
            if fault == "hardlink":
                destination.hardlink_to(archive)
            elif fault == "symlink":
                destination.symlink_to(archive)
            else:
                destination.write_bytes(b"" if fault == "empty" else b"restored")
            if fault == "restore":
                replace(ring)
            return CompletedProcess(command, 0)
        if "status" in command:
            commands.append("status")
            if fault == "status":
                replace(destination)
            return CompletedProcess(
                command, 1, b"", b"antfly lite: failed (error.LiteFileKeyRequired)"
            )
        assert "lookup" in command
        commands.append("lookup")
        if fault == "lookup":
            replace(destination)
        row = json.dumps(dict(found=True, _id="canary", _source=source)).encode()
        return CompletedProcess(command, 0, row)

    def restore():
        drills.restore_lite_document(
            antfly,
            archive,
            tmp_path / "archive-key",
            destination,
            ring,
            "canary",
            drills.document_digest(source),
            "cd" * 32,
            observed,
        )

    if fault == "stable":
        restore()
        assert observed[-1] == drills.recovery_generation(destination)
        assert commands == ["restore", "status", "lookup"]
    else:
        with pytest.raises(drills.VerificationError, match="private|changed"):
            restore()
        expected = ["restore", "status", "lookup"]
        last = fault if fault in expected else "restore"
        assert commands == expected[: expected.index(last) + 1]


def managed_checks(tmp_path, version, grants):
    path = tmp_path / "checks.json"
    probes = []
    for i, (decrypt, public) in enumerate(grants):
        probe = dict(
            table="docs",
            key="row",
            proof_file=f"decrypt-{i}",
            public_sha256="ab" * 32,
            decrypted_json_sha256="cd" * 32,
            private_columns_sha256=None,
        )
        (tmp_path / probe["proof_file"]).write_bytes(decrypt)
        if version == 2:
            probe["public_proof_file"] = f"public-{i}"
            (tmp_path / probe["public_proof_file"]).write_bytes(public)
        probes.append(probe)
    path.write_text(json.dumps(dict(version=version, tables=["docs"], probes=probes)))
    return path


@pytest.mark.parametrize("version", [1, 2])
def test_copying_proof_files_cannot_inflate_the_managed_probe_count(tmp_path, version):
    grants = [(b"decrypt", b"read-only")] * 2
    path = managed_checks(tmp_path, version, grants)
    with pytest.raises(
        drills.VerificationError, match="duplicate managed recovery probe"
    ):
        drills.load_managed_recovery_checks(path, [])


def test_managed_preflight_rejects_separate_copies_of_one_grant(tmp_path):
    path = managed_checks(tmp_path, 2, [(b"same", b"same")])
    with pytest.raises(drills.VerificationError, match="independent public"):
        drills.load_managed_recovery_checks(path, [])


@pytest.mark.parametrize("field", ["proof_file", "public_proof_file"])
def test_worker_rechecks_grant_bytes_before_reading_the_protected_row(tmp_path, field):
    import managed_restore_worker as worker

    path = managed_checks(tmp_path, 2, [(b"decrypt", b"public")])
    checks, _ = drills.load_managed_recovery_checks(path, [])
    probe = checks["probes"][0]
    (tmp_path / probe[field]).write_bytes(b"changed")

    class Table:
        def get(self, *args):
            pytest.fail("changed proof reached the protected table")

    db = SimpleNamespace(protected_table=lambda _: Table())
    with pytest.raises(ValueError, match="proof changed"):
        worker.check_managed_recovery_rows(db, [probe])


@pytest.mark.parametrize("size", [0, 65536, 65537])
def test_managed_preflight_and_cold_reader_share_proof_limits(tmp_path, size):
    import hashlib
    import managed_restore_worker as worker

    proof = b"x" * size
    path = managed_checks(tmp_path, 1, [(proof, None)])
    if size != 65536:
        with pytest.raises(
            drills.VerificationError, match="invalid managed recovery proof"
        ):
            drills.load_managed_recovery_checks(path, [])
        return
    checks, digest = drills.load_managed_recovery_checks(path, [])
    assert digest == hashlib.sha256(path.read_bytes()).hexdigest()
    assert worker.checked_proof(checks["probes"][0], "proof_file") == proof


@pytest.mark.parametrize("fault", ["before", "during", "stable"])
def test_cli_mount_is_stable_across_recovery_commands(tmp_path, monkeypatch, fault):
    from subprocess import CompletedProcess

    binary = tmp_path / "original"
    binary.touch()
    replacement = tmp_path / "replacement"
    replacement.touch()
    mount = tmp_path / "antfly"
    mount.symlink_to(binary)
    calls = []

    def switch():
        mount.unlink()
        mount.symlink_to(replacement)

    def invoke(command, **kwargs):
        calls.append(command)
        if fault == "during":
            switch()
        return CompletedProcess(command, 0, b"{}")

    monkeypatch.setattr(drills.subprocess, "run", invoke)
    cli = drills.recovery_cli(
        SimpleNamespace(antfly=mount, timeout_seconds=5), tmp_path
    )
    if fault == "stable":
        assert cli("backup", "verify").returncode == 0
        assert calls == [[str(binary), "backup", "verify"]]
        return
    if fault == "before":
        switch()
    with pytest.raises(drills.VerificationError, match="executable changed"):
        cli("backup", "verify")
    assert len(calls) == (1 if fault == "during" else 0)


@pytest.mark.parametrize("changed", ["archive", "destination", "antfly", "late"])
def test_provider_cleanup_rechecks_external_inputs(tmp_path, monkeypatch, changed):
    from contextlib import contextmanager

    for name in ("archive", "destination", "antfly", "late"):
        (tmp_path / name).touch()
    recovery = drills.ArchiveRecovery(
        SimpleNamespace(
            antfly=tmp_path / "antfly",
            archive_size=1,
            timeout_seconds=30,
            archive_sha256="01" * 32,
            document_sha256="02" * 32,
            archive_keyring=tmp_path / "archive",
            file_keyring=tmp_path / "destination",
            scratch_dir=tmp_path,
        ),
        managed=False,
    )
    temporary = drills.tempfile.TemporaryDirectory

    @contextmanager
    def cleanup(**kwargs):
        with temporary(**kwargs) as directory:
            yield directory
        replacement = tmp_path / "replacement"
        replacement.touch()
        replacement.replace(tmp_path / changed)

    def fetch(path):
        path.write_bytes(b"x")
        return {}

    def restore(args, work, archive, source, target, observed):
        observed.append(drills.recovery_generation(tmp_path / "late"))
        return {}

    monkeypatch.setattr(drills.tempfile, "TemporaryDirectory", cleanup)
    monkeypatch.setattr(drills, "restore_lite_archive", restore)
    with pytest.raises(drills.VerificationError, match="during scratch cleanup"):
        recovery.restore_download("test-", fetch, lambda report: None)


@pytest.mark.parametrize("when", ["download", "confirm", "restore"])
def test_private_restore_directory_checked_across_provider_io(
    tmp_path, monkeypatch, when
):
    for name in ("archive", "destination", "antfly"):
        (tmp_path / name).touch()
    recovery = drills.ArchiveRecovery(
        SimpleNamespace(
            antfly=tmp_path / "antfly",
            archive_size=1,
            timeout_seconds=30,
            archive_sha256="01" * 32,
            document_sha256="02" * 32,
            archive_keyring=tmp_path / "archive",
            file_keyring=tmp_path / "destination",
            scratch_dir=tmp_path,
        ),
        managed=False,
    )
    calls = []

    def step(name, directory):
        calls.append(name)
        if name == when:
            directory.chmod(0o750)

    def fetch(path):
        path.write_bytes(b"x")
        step("download", path.parent)
        return {"work": path.parent}

    def confirm(report):
        step("confirm", report["work"])

    def restore(args, work, archive, source, target, observed):
        step("restore", work)
        return {}

    monkeypatch.setattr(drills, "restore_lite_archive", restore)
    with pytest.raises(drills.VerificationError, match="changed"):
        recovery.restore_download("test-", fetch, confirm)
    assert calls[-1] == when
    assert not list(tmp_path.glob("test-*"))


@pytest.mark.parametrize("when", ["before", "during"])
def test_cli_rechecks_private_staging(tmp_path, monkeypatch, when):
    binary = tmp_path / "antfly"
    binary.touch()
    work = tmp_path / "work"
    work.mkdir(mode=0o700)
    cli = drills.recovery_cli(SimpleNamespace(antfly=binary, timeout_seconds=5), work)
    calls = []

    def invoke(*args, **kwargs):
        calls.append(args)
        work.chmod(0o755)

    monkeypatch.setattr(drills.subprocess, "run", invoke)
    if when == "before":
        work.chmod(0o755)
    with pytest.raises(drills.VerificationError, match="scratch directory changed"):
        cli("backup", "verify")
    assert len(calls) == int(when == "during")


@pytest.mark.parametrize("when", ["before", "during"])
def test_cli_fences_newly_acquired_inputs(tmp_path, monkeypatch, when):
    binary = tmp_path / "antfly"
    binary.touch()
    observed = []
    cli = drills.recovery_cli(
        SimpleNamespace(antfly=binary, timeout_seconds=5), tmp_path, observed
    )
    archive = tmp_path / "retained.afe"
    archive.write_bytes(b"first")
    observed.append(drills.recovery_generation(archive))
    calls = []

    def invoke(*args, **kwargs):
        calls.append(args)
        archive.write_bytes(b"changed")

    monkeypatch.setattr(drills.subprocess, "run", invoke)
    if when == "before":
        archive.write_bytes(b"changed")
    with pytest.raises(drills.VerificationError, match="recovery inputs changed"):
        cli("backup", "verify")
    assert len(calls) == int(when == "during")


@pytest.mark.parametrize("changed", ["file", "field"])
def test_managed_restore_rechecks_dependencies_after_rows(monkeypatch, changed):
    import managed_restore_worker as worker

    active = {"first": {"file": "a", "field": "b"}, "last": {"file": "c", "field": "d"}}

    def table(name):
        def dependencies(*, operator_secret, include_descriptors):
            assert operator_secret == b"operator" and include_descriptors
            return dict(active[name])

        return SimpleNamespace(key_dependencies=dependencies)

    def during_read(db, probes):
        active["last"][changed] = "replacement"

    monkeypatch.setattr(worker, "check_managed_recovery_rows", during_read)
    db = SimpleNamespace(protected_table=table)
    with pytest.raises(ValueError, match="active dependencies changed"):
        worker.verify_restored_tables(db, list(active), b"operator", [{}])


@pytest.mark.parametrize("control", ["without_key", "wrong_owner"])
@pytest.mark.parametrize("fault", ["opened", "other_error", "replaced", "none"])
def test_managed_restore_requires_both_directory_denials(tmp_path, control, fault):
    import managed_restore_worker as worker

    class InvalidArgumentError(Exception):
        def __init__(self, message):
            self.message = message

    envelope = tmp_path / "directory.key"
    envelope.write_bytes(b"original")
    mount = dict(
        storage="directory",
        directory_owner="recovery-control",
        directory_keyring="keys",
    )
    calls = []

    def probe(path, *, mode, **options):
        assert path == tmp_path and mode == "readonly"
        if calls:
            assert options["directory_owner"] != mount["directory_owner"]
            assert options["directory_keyring"] == mount["directory_keyring"]
            step = "wrong_owner"
            reason = "could not authenticate the directory owner and keyring: InvalidDirectoryCredentials"
        else:
            assert options == {"storage": "directory"}
            step = "without_key"
            reason = "LsmDirectoryKeyRequired"
        calls.append(step)
        if step == control:
            if fault == "opened":
                return SimpleNamespace(close=lambda: calls.append("closed"))
            if fault == "other_error":
                raise InvalidArgumentError("unrelated failure")
            if fault == "replaced":
                envelope.write_bytes(b"replacement")
        raise InvalidArgumentError(reason)

    af = SimpleNamespace(
        open=probe,
        errors=SimpleNamespace(InvalidArgumentError=InvalidArgumentError),
        OpenMode=SimpleNamespace(READONLY="readonly"),
    )
    if fault == "none":
        worker.check_directory_access(af, tmp_path, mount)
        assert calls == ["without_key", "wrong_owner"]
    else:
        with pytest.raises(ValueError, match="directory"):
            worker.check_directory_access(af, tmp_path, mount)
        assert calls[-1] == ("closed" if fault == "opened" else control)


@pytest.mark.parametrize("fault", ["short", "grew", "empty", "stable"])
def test_pinned_digest_is_bounded_by_the_admitted_generation(monkeypatch, fault):
    import hashlib
    import io
    from contextlib import contextmanager
    from recovery import authority

    original = b"" if fault == "empty" else b"0123456789" * 60000
    content = {"grew": original + b"x" * 8192, "short": original[:-1]}.get(
        fault, original
    )
    buffers = []

    class Reader(io.BytesIO):
        def readinto1(self, window):
            assert 0 < len(window) <= min(len(original) - self.tell(), 256 * 1024)
            buffers.append(window.obj)
            return super().readinto(window[:65535])

        def read(self, size):
            assert self.tell() == len(original) and size == 1
            return super().read(size)

    reader = Reader(content)

    @contextmanager
    def pinned(_):
        yield reader, len(original)

    monkeypatch.setattr(authority, "open_pinned", pinned)
    if fault in ("grew", "short"):
        with pytest.raises(ValueError, match=fault):
            authority.digest_pinned([])
    else:
        assert authority.digest_pinned([]) == hashlib.sha256(original).hexdigest()
    assert reader.tell() == min(len(original) + 1, len(content))
    if original:
        assert len(buffers) > 1 and all(item is buffers[0] for item in buffers)


@pytest.mark.parametrize("boundary", ["open", "chunk", "eof", "close"])
def test_pinned_digest_aborts_expired_read(monkeypatch, boundary):
    import io
    from contextlib import contextmanager

    from recovery import authority, evidence

    now = 0
    data = b"x" * (256 * 1024 + 1)

    class Reader(io.BytesIO):
        def readinto1(self, window):
            nonlocal now
            if boundary == "chunk":
                now = 1
            return super().readinto1(window)

        def read(self, size):
            nonlocal now
            if boundary == "eof":
                now = 1
            return super().read(size)

    reader = Reader(data)

    @contextmanager
    def pinned(_):
        nonlocal now
        if boundary == "open":
            now = 1
        yield reader, len(data)
        if boundary == "close":
            now = 1

    monkeypatch.setattr(authority, "open_pinned", pinned)
    monkeypatch.setattr(evidence, "time", SimpleNamespace(monotonic=lambda: now))
    with pytest.raises(evidence.VerificationError, match="deadline exceeded"):
        authority.digest_pinned([], deadline=1)
    assert reader.tell() == {"open": 0, "chunk": 256 * 1024}.get(boundary, len(data))


def test_pinned_digest_checks_identical_replacement_after_last_read(
    tmp_path, monkeypatch
):
    from contextlib import contextmanager
    from recovery import authority

    path = tmp_path / "archive"
    path.write_bytes(b"retained")
    pins = authority.pin_file(path)
    original = authority.open_pinned

    @contextmanager
    def replace_after_read(observed):
        with original(observed) as opened:
            yield opened
            replacement = tmp_path / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)

    monkeypatch.setattr(authority, "open_pinned", replace_after_read)
    with pytest.raises(ValueError, match="changed"):
        authority.digest_pinned(pins)


@pytest.mark.parametrize("size", [0, 1, 47, 48, 49, 262144, 262194])
def test_pinned_inventory_hash_includes_header_once(tmp_path, size):
    import hashlib
    from recovery.evidence import file_generation, pin_inventory_file

    data = bytes(i % 251 for i in range(size))
    path = tmp_path / "member"
    path.write_bytes(data)
    generation = file_generation(path.stat())
    cache = {}
    expected = (data[:48], hashlib.sha256(data).hexdigest())
    assert pin_inventory_file(path, generation, cache) == expected
    assert cache == {generation: expected}


def test_inventory_hash_rechecks_mount_before_caching(tmp_path, monkeypatch):
    from recovery import evidence

    mount = tmp_path / "mounted"
    mount.mkdir()
    member = mount / "member"
    member.write_bytes(b"same")
    generation = evidence.file_generation(member.stat())
    read = evidence.hash_generation

    def remount(*args, **kwargs):
        digest = read(*args, **kwargs)
        mount.rename(tmp_path / "detached")
        mount.mkdir()
        member.write_bytes(b"same")
        return digest

    monkeypatch.setattr(evidence, "hash_generation", remount)
    cache = {}
    with pytest.raises(ValueError, match="file changed during collection"):
        evidence.pin_inventory_file(member, generation, cache)
    assert not cache


@pytest.mark.parametrize("change", ["before", "decode", "none"])
def test_native_receipt_uses_roster_generation(tmp_path, monkeypatch, change):
    import hashlib
    from recovery import authority, native

    target = tmp_path / "receipt"
    target.write_bytes(b'{"version":1}')
    mount = tmp_path / "mounted"
    mount.symlink_to(target)
    probe = dict(
        report=mount.name, report_sha256=hashlib.sha256(target.read_bytes()).hexdigest()
    )
    roster = {mount: authority.pin_file(mount)}
    observed = []
    loads = json.loads

    def replace():
        other = tmp_path / "replacement"
        other.write_bytes(target.read_bytes())
        other.replace(target)

    def decode(*args, **kwargs):
        if change == "before":
            pytest.fail("decoded a different receipt generation")
        if change == "decode":
            replace()
        return loads(*args, **kwargs)

    monkeypatch.setattr(authority.json, "loads", decode)

    def read():
        return native.read_observations(
            tmp_path, probe, observed, observations=roster.__getitem__
        )

    if change == "before":
        replace()
    if change == "none":
        assert read() == {"version": 1}
        assert [path for path, _ in observed] == [mount, target]
    else:
        with pytest.raises(ValueError, match="changed"):
            read()


def test_verified_document_checks_digest_before_decode(tmp_path):
    from recovery import authority

    path = tmp_path / "receipt"
    path.write_bytes(b"invalid json")
    with pytest.raises(ValueError, match="wrong digest"):
        authority.read_verified_document(
            authority.pin_file(path), "aa" * 32, "wrong digest"
        )


@pytest.mark.parametrize("provider", ["gcs", "s3"])
@pytest.mark.parametrize("swap", [False, True])
def test_retained_restore_rejects_conflicting_grants_before_provider_io(
    tmp_path, monkeypatch, provider, swap
):
    import verify_aws_storage_encryption as aws
    import verify_gcs_backup_recovery as gcs

    grants = [(b"shared", b"reader"), (b"doctor", b"shared")]
    checks = managed_checks(tmp_path, 2, grants[::-1] if swap else grants)
    for name in ("archive", "directory", "authority", "file", "field", "antfly"):
        (tmp_path / name).write_bytes(b"fixture")
    config = tmp_path / "options"
    config.write_text(json.dumps(dict(file_keyring="file", field_keyring="field")))
    args = SimpleNamespace(
        antfly=tmp_path / "antfly",
        archive_size=1,
        timeout_seconds=5,
        archive_sha256="01" * 32,
        archive_keyring=tmp_path / "archive",
        directory_keyring=tmp_path / "directory",
        managed_options=config,
        managed_operator_secret=tmp_path / "authority",
        checks=checks,
        bucket="backups",
        object="vault/mixed.afe",
        object_key="vault/mixed.afe",
        version_id="historical+1",
        project_number="123",
        generation="42",
        kms_key="projects/backup/locations/global/keyRings/recovery/cryptoKeys/storage",
        recovery_role_id="recovery",
    )

    def unexpected(*args, **kwargs):
        pytest.fail("conflicting grants reached provider credentials")

    monkeypatch.setattr(gcs, "GoogleReader", unexpected)
    with pytest.raises(
        drills.VerificationError, match="conflicting managed recovery grant roles"
    ):
        if provider == "gcs":
            gcs.verify(args)
        else:
            aws.verify_s3_managed_restore(unexpected, unexpected, args)


@pytest.mark.parametrize("columns", [True, False], ids=["columns", "document"])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "projected",
        "projected_v1",
        "projected_v2",
        "changed",
        "other_error",
        "public_cache",
        "reader_cache",
    ],
)
def test_managed_cold_read_verifies_denial_and_projection_after_decrypt(
    tmp_path, monkeypatch, columns, fault
):
    import hashlib
    import sys
    import managed_restore_worker as worker

    class InvalidArgumentError(Exception):
        def __init__(self, message):
            self.message = message

    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded.errors",
        SimpleNamespace(InvalidArgumentError=InvalidArgumentError),
    )
    path = managed_checks(
        tmp_path, 1 if fault == "projected_v1" else 2, [(b"doctor", b"reader")]
    )
    if fault in ("projected", "changed"):
        spec = json.loads(path.read_bytes())
        spec["probes"][0]["projected_decrypt"] = True
        path.write_text(json.dumps(spec))
    checks, _ = drills.load_managed_recovery_checks(path, [])
    probe = checks["probes"][0]
    public = {"visits": 2}
    decrypted = public if columns else {**public, "notes": "test"}
    private = {"notes": b"test"} if columns else None
    probe["public_sha256"] = worker.recovery_json_sha256(public)
    probe["decrypted_json_sha256"] = worker.recovery_json_sha256(decrypted)
    if columns:
        probe["private_columns_sha256"] = {"notes": hashlib.sha256(b"test").hexdigest()}
    revealed = False
    after = []

    def read(proof, key, *, decrypt=False):
        nonlocal revealed
        assert key == "row"
        if decrypt and proof == b"reader":
            raise InvalidArgumentError(
                "protected table wrapping key unavailable"
                if fault == "other_error"
                else "Forbidden"
            )
        if decrypt:
            revealed = True
            return decrypted, private
        if proof == b"doctor" and (
            fault in ("projected", "projected_v1", "projected_v2")
            or (fault == "changed" and not revealed)
        ):
            raise InvalidArgumentError("Forbidden")
        if revealed:
            after.append(proof)
            if (proof == b"doctor" and fault == "public_cache") or (
                proof == b"reader" and fault == "reader_cache"
            ):
                return decrypted, private
        return public, None

    table = SimpleNamespace(get_columns=read) if columns else SimpleNamespace(get=read)
    db = SimpleNamespace(protected_table=lambda _: table)
    if fault in (None, "projected"):
        worker.check_managed_recovery_rows(db, [probe])
        assert after == ([b"reader"] if fault else [b"doctor", b"reader"])
    elif fault in ("projected_v1", "projected_v2"):
        with pytest.raises(InvalidArgumentError):
            worker.check_managed_recovery_rows(db, [probe])
        assert not revealed
    elif fault == "changed":
        with pytest.raises(ValueError, match="projected grant allowed"):
            worker.check_managed_recovery_rows(db, [probe])
    else:
        with pytest.raises(
            ValueError,
            match="unexpected public grant rejection"
            if fault == "other_error"
            else "public projection",
        ):
            worker.check_managed_recovery_rows(db, [probe])
        assert revealed == (fault != "other_error")


@pytest.mark.parametrize("relational", [True, False], ids=["columns", "document"])
def test_managed_projected_grant_cold_reopen(tmp_path, monkeypatch, relational):
    import hashlib
    import os
    from pathlib import Path

    if not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires configured embedded library")
    import antfly_embedded as af
    import managed_restore_worker as worker

    monkeypatch.syspath_prepend(
        Path(__file__).resolve().parents[1] / "py/packages/embedded/tests"
    )
    from test_protected_tables import _migration_config, _proof, _signed_table_schema

    secret, options, _ = _migration_config(tmp_path)
    roles, schema = _signed_table_schema(relational)
    path = tmp_path / "db"
    public = {"visits": 1}
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        reader = _proof(secret, policy, roles[:1], "read", relational=relational)
        doctor = _proof(
            secret,
            policy,
            [roles[0], roles[2]],
            "read",
            relational=relational,
            sql_projection=1 if relational else None,
            document_projection=None if relational else ["notes"],
        )
        author = _proof(secret, policy, roles[1:2], "write", relational=relational)
        if relational:
            table.put(author, "key", public, private_bytes=b"private")
        else:
            table.put(author, "key", {**public, "notes": "private"})
    checks = managed_checks(tmp_path, 2, [(doctor, reader)])
    spec = json.loads(checks.read_bytes())
    spec["tables"] = ["reports"]
    spec["probes"][0].update(
        projected_decrypt=True,
        table="reports",
        key="key",
        public_sha256=worker.recovery_json_sha256(public),
        decrypted_json_sha256=worker.recovery_json_sha256(
            public if relational else {**public, "notes": "private"}
        ),
        private_columns_sha256={"notes": hashlib.sha256(b"private").hexdigest()}
        if relational
        else None,
    )
    checks.write_text(json.dumps(spec))
    config, _ = drills.load_managed_recovery_checks(checks, [])
    with af.open(path, mode=af.OpenMode.READONLY, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        worker.check_managed_recovery_rows(db, config["probes"])


@pytest.mark.parametrize("version, flag", [(1, True), (2, False), (2, 1), (2, None)])
def test_projected_grants_require_explicit_v2_opt_in(tmp_path, version, flag):
    path = managed_checks(tmp_path, version, [(b"doctor", b"reader")])
    spec = json.loads(path.read_bytes())
    spec["probes"][0]["projected_decrypt"] = flag
    path.write_text(json.dumps(spec))
    with pytest.raises(
        drills.VerificationError, match="invalid managed recovery probe"
    ):
        drills.load_managed_recovery_checks(path, [])


def test_supplemental_public_only_projection_needs_a_private_read(tmp_path):
    path = managed_checks(
        tmp_path, 2, [(b"projected", b"reader"), (b"doctor", b"reader")]
    )
    spec = json.loads(path.read_bytes())
    first = spec["probes"][0]
    first.update(projected_decrypt=True, decrypted_json_sha256=first["public_sha256"])
    path.write_text(json.dumps({**spec, "probes": [first]}))
    with pytest.raises(drills.VerificationError, match="private read"):
        drills.load_managed_recovery_checks(path, [])
    path.write_text(json.dumps(spec))
    assert len(drills.load_managed_recovery_checks(path, [])[0]["probes"]) == 2


@pytest.mark.parametrize(
    "boundary", ["download", "confirm", "worker", "cleanup", "final"]
)
def test_archive_retry_discards_only_private_observations(
    tmp_path, monkeypatch, boundary
):
    from contextlib import contextmanager

    for name in ("source", "destination", "antfly", "grant"):
        (tmp_path / name).touch()
    recovery = drills.ArchiveRecovery(
        SimpleNamespace(
            antfly=tmp_path / "antfly",
            archive_size=1,
            timeout_seconds=30,
            archive_sha256="01" * 32,
            document_sha256="02" * 32,
            archive_keyring=tmp_path / "source",
            file_keyring=tmp_path / "destination",
            scratch_dir=tmp_path,
        ),
        managed=False,
    )
    deadline = recovery.args.deadline
    original = list(recovery.observed)
    grant = drills.recovery_generation(tmp_path / "grant")
    attempted = []
    temporary = drills.tempfile.TemporaryDirectory

    def interrupt(where):
        if boundary == where and len(attempted) == 1:
            raise InterruptedError(where)

    @contextmanager
    def cleanup(**kwargs):
        with temporary(**kwargs) as directory:
            yield directory
        interrupt("cleanup")

    def fetch(path):
        attempted.append(path)
        assert not path.exists()
        path.write_bytes(b"x")
        interrupt("download")
        return {"generation": "17"}

    def confirm(report):
        assert report == {"generation": "17"}
        interrupt("confirm" if attempted[-1].exists() else "final")

    def restore(args, work, archive, source, target, observed):
        observed.append(drills.recovery_generation(archive))
        target = work / "recovered.aflite"
        target.write_bytes(b"cold")
        observed.extend((drills.recovery_generation(target), grant))
        interrupt("worker")
        return {"verified": True}

    def run():
        return recovery.restore_download(
            "retry-", fetch, recovery.provider_request(confirm)
        )

    monkeypatch.setattr(drills.tempfile, "TemporaryDirectory", cleanup)
    monkeypatch.setattr(drills, "restore_lite_archive", restore)
    with pytest.raises(InterruptedError, match=boundary):
        run()
    assert not list(tmp_path.glob("retry-*"))
    assert recovery.observed == (
        original if boundary in ("download", "confirm") else [*original, grant]
    )
    for _ in range(2):
        assert run() == {"generation": "17", "verified": True}
        assert recovery.args.deadline == deadline
        assert recovery.observed == [*original, grant]
        assert not list(tmp_path.glob("retry-*"))
    assert len(set(attempted)) == 3
    (tmp_path / "grant").write_bytes(b"changed")
    with pytest.raises(
        drills.VerificationError, match="changed during archive acquisition"
    ):
        run()
    assert len(attempted) == 3
