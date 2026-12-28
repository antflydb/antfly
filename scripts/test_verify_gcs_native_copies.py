#!/usr/bin/env python3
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
import io
import json
import zipfile
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote

import pytest
from recovery import gcp

import verify_gcs_native_copies as native
import verify_gcs_retirement as gcs
import verify_key_retirement_evidence as evidence
from recovery import evidence as recovery_evidence, gcs_native, spool


def digest(data):
    return hashlib.sha256(data).hexdigest()


def fixture(fault, rows=None, backup_id="native-4"):
    if rows is None:
        rows = {
            "manifest.json": b"private metadata",
            "objects/a": b"private content" * 80000,
        }
    bundle = io.BytesIO()
    with zipfile.ZipFile(bundle, "w") as archive:
        for name, value in rows.items():
            if fault == "missing_entry" and name == "objects/a":
                continue
            if fault == "changed_entry":
                value = bytes(len(value))
            archive.writestr(
                name,
                value,
                compress_type=zipfile.ZIP_DEFLATED
                if fault == "compressed"
                else zipfile.ZIP_STORED,
            )
        if fault == "extra_entry":
            archive.writestr("unlisted", b"other")

    def pin(n, data):
        return dict(
            generation=str(n),
            metageneration="2",
            size_bytes=len(data),
            sha256=digest(data),
            kms_key_name="projects/project/locations/us/keyRings/test/cryptoKeys/cloud/cryptoKeyVersions/2"
            if n == 1
            else None,
        )

    plan = dict(
        version=1,
        project_number="81234",
        bucket="cloud-backups",
        organization_id="d11419bc-07df-4ef9-aa9b-a6c4ce01ade5",
        instance_id="0d2c6dbf-7916-453b-a854-9f0ad61caa3b",
        record_id="4550a23e-37ab-4ddf-94ba-9c3f9df69fb0",
        backup_id=backup_id,
        objects={name: pin(i, data) for i, (name, data) in enumerate(rows.items(), 1)},
        zip=pin(3, bundle.getvalue()),
    )
    prefix, download = native.layout(plan)
    assert (
        prefix
        == f"orgs/{plan['organization_id']}/instances/{plan['instance_id']}/backups/{plan['record_id']}/"
    )
    assert (
        download
        == prefix.split("/backups/")[0] + "/downloads/" + plan["record_id"] + ".zip"
    )
    data = {prefix + k: v for k, v in rows.items()} | {download: bundle.getvalue()}
    pins = {prefix + k: v for k, v in plan["objects"].items()} | {download: plan["zip"]}
    return plan, prefix, download, data, pins


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "short",
        "long",
        "change",
        "folder",
        "role",
        "retention",
        "owner",
        "extra",
        "missing",
        "stale",
        "rotated",
        "customer",
        "null_key",
        "fingerprint",
        "record",
        "wrong_zip",
        "damaged_scratch",
        "replaced_scratch",
        "missing_crypto",
        "missing_entry",
        "changed_entry",
        "compressed",
        "extra_entry",
        "changed_bucket",
        "invalid_created",
        "noncurrent_member",
        "deleted_bundle",
        "restore_token",
        "changed_after",
        "replaced_pin",
        "replaced_before_download",
        "late_credentials",
        "late_listing",
        "late_chunk",
        "late_zip",
        "late_confirmation",
        "invalid_name",
    ],
)
def test_native_copies(tmp_path, monkeypatch, fault):
    compare_copies(tmp_path, monkeypatch, fault, fixture(fault))


def compare_copies(tmp_path, monkeypatch, fault, publication, signed=None):
    plan, prefix, download, data, pins = publication
    first, second, *remaining = plan["objects"]
    root = "/storage/v1/b/" + plan["bucket"]
    calls = []
    clock = SimpleNamespace(now=0)
    clock.monotonic = lambda: clock.now
    monkeypatch.setattr(native, "time", clock)
    monkeypatch.setattr(recovery_evidence, "time", clock)

    def token(*, timeout):
        assert timeout == 60
        clock.now = 300 if fault == "late_credentials" else 1
        return "fixture"

    def rotate_inventory():
        mirror = tmp_path / "new.json"
        mirror.write_bytes(inventory.read_bytes())
        mirror.replace(inventory)

    def meta(name):
        key = pins[name]["kms_key_name"]
        obj = dict(
            name=name,
            bucket=plan["bucket"],
            generation=pins[name]["generation"],
            metageneration="2",
            size=str(len(data[name])),
        )
        if key:
            obj["kmsKeyName"] = key
        if fault == "noncurrent_member" and name == prefix + first:
            obj["timeDeleted"] = "2026-02-01T00:00:00Z"
        if fault == "deleted_bundle" and name == download:
            obj["softDeleteTime"] = "2026-02-01T00:00:00Z"
        if fault == "restore_token" and name == download:
            obj["restoreToken"] = "token"
        return obj

    def get(path, params, *, timeout=30):
        assert 0 < timeout <= 30
        if fault == "late_credentials":
            pytest.fail("listing started after credentials timed out")
        if path == root:
            return dict(
                name=plan["bucket"],
                projectNumber="99" if fault == "owner" else plan["project_number"],
                metageneration="4" if calls and fault == "changed_bucket" else "3",
                timeCreated=True
                if fault == "invalid_created"
                else "2026-01-01T00:00:00.123456789Z",
                iamConfiguration=dict(
                    uniformBucketLevelAccess={"enabled": fault != "folder"},
                    publicAccessPrevention="inherited"
                    if fault == "role"
                    else "enforced",
                ),
                softDeletePolicy={
                    "retentionDurationSeconds": "10"
                    if fault == "retention"
                    else "604800"
                },
            )
        for field in (
            "customerEncryption",
            "timeDeleted",
            "softDeleteTime",
            "restoreToken",
        ):
            assert field in params["fields"]
        if path == root + "/o":
            assert params["prefix"] == prefix
            if "pageToken" not in params:
                if fault == "late_listing":
                    clock.now = 300
                return dict(items=[meta(prefix + first)], nextPageToken="next")
            assert params["pageToken"] == "next" and fault != "late_listing"
            obj = meta(prefix + second)
            if fault == "invalid_name":
                obj["name"] = 42
            if fault == "extra":
                return {"items": [obj, meta(prefix + first)]}
            if fault == "missing":
                return {}
            if fault == "stale":
                obj["generation"] = "42"
            if calls and fault == "changed_after":
                obj["metageneration"] = "42"
            if fault == "rotated":
                obj["kmsKeyName"] = pins[prefix + first]["kms_key_name"]
            if fault == "null_key":
                obj["kmsKeyName"] = None
            if fault == "customer":
                obj["customerEncryption"] = {"encryptionAlgorithm": "AES256"}
            return {"items": [obj, *(meta(prefix + name) for name in remaining)]}
        assert unquote(path) == root + "/o/" + download
        if fault == "replaced_before_download":
            rotate_inventory()
        if calls and fault == "late_confirmation":
            clock.now = 300
        location = f"gs://{plan['bucket']}/{prefix}\n{plan['backup_id']}"
        return dict(
            **meta(download),
            contentType="application/zip",
            metadata={
                "backup_record_id": "unknown"
                if fault == "record"
                else plan["record_id"],
                "backup_source_sha256": "bad"
                if fault == "fingerprint"
                else digest(location.encode()),
            },
        )

    def media(token, path, params, *, media, timeout):
        assert media and timeout == 300 - clock.now and token == "fixture"
        clock.now += 1
        name = unquote(path).removeprefix(root + "/o/")
        if fault == "replaced_pin":
            rotate_inventory()
        if fault == "replaced_scratch":
            scratch_dir.unlink()
            scratch_dir.symlink_to(tmp_path.parent, target_is_directory=True)
        calls.append(name)
        generation = pins[name]["generation"]
        assert params == dict(
            generation=generation,
            ifGenerationMatch=generation,
            ifMetagenerationMatch="2",
            alt="media",
        )
        value = data[name]
        if fault == "short":
            value = value[:-1]
        if fault == "long":
            value += b"x"
        if fault == "change":
            value = bytes(len(value))
        if fault == "wrong_zip" and name == download:
            value = bytes(len(value))
        if fault == "late_chunk":

            class Late(io.BytesIO):
                def read1(self, size):
                    assert clock.now < 300
                    clock.now = 300
                    return super().read1(1)

            return Late(value)
        return io.BytesIO(value)

    if fault == "missing_crypto":
        import sys

        monkeypatch.setitem(
            sys.modules, "cryptography.hazmat.primitives.ciphers.aead", None
        )
    if fault in (None, "damaged_scratch", "late_zip"):
        original = spool.tempfile.TemporaryFile
        scratch = original(dir=tmp_path)
        monkeypatch.setattr(spool.tempfile, "TemporaryFile", lambda **kwargs: scratch)
        check = native.check_zip

        def inspect_scratch(reader, objects, *, deadline):
            scratch.seek(0)
            sealed = scratch.read()
            assert len(sealed) > len(data[download])
            assert b"private content" not in sealed and b"manifest.json" not in sealed
            if fault == "damaged_scratch":
                scratch.truncate(len(sealed) - 1)
            if fault == "late_zip":
                clock.now = 300
            return check(reader, objects, deadline=deadline)

        monkeypatch.setattr(native, "check_zip", inspect_scratch)

    monkeypatch.setattr(gcp, "access_token", token)
    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    monkeypatch.setattr(gcp, "response", media)
    inventory = tmp_path / "plan.json"
    inventory.write_text(json.dumps(plan))
    scratch_dir = tmp_path
    if fault == "replaced_scratch":
        scratch_dir = tmp_path / "staging"
        scratch_dir.symlink_to(tmp_path, target_is_directory=True)
    with redirect_stdout(io.StringIO()) as captured:
        status = native.main(
            ["--inventory", str(inventory), "--scratch-dir", str(scratch_dir)]
        )
    if fault == "replaced_scratch":
        scratch_dir.unlink()
    if fault in (None, "damaged_scratch", "late_zip"):
        assert scratch.closed
    out = captured.getvalue()
    assert all(
        v not in out
        for v in ("private", plan["organization_id"], plan["bucket"], "manifest.json")
    )
    assert list(tmp_path.iterdir()) == [inventory]
    report = json.loads(out)
    if fault in (
        "late_listing",
        "late_credentials",
        "replaced_before_download",
        "invalid_created",
        "noncurrent_member",
        "deleted_bundle",
        "restore_token",
    ):
        assert not calls
    if fault in ("replaced_pin", "replaced_scratch", "late_chunk"):
        assert calls == [prefix + first]
    if fault:
        assert status == 2 and report["status"] == "unverified"
        assert "inventory_sha256" not in report
    else:
        assert status == 0 and report["status"] == "verified"
        assert report["inventory_sha256"] == digest(inventory.read_bytes())
        assert report["scratch_cipher"] == "AES-256-GCM"
        assert report["native_objects"] == len(plan["objects"])
        assert report["objects_with_kms_key"] == 1 and report[
            "objects_without_kms_key"
        ] == len(plan["objects"])
        assert calls == list(pins)
        verify_fleet_receipt(
            tmp_path, inventory, plan, out, root, pins, get, meta, signed
        )


@pytest.mark.parametrize(
    "name", ["", "/outside", "x/..", "x//y", "../a", "a\\b", "./x", "a\0b", "a\ud800"]
)
def test_reject_noncanonical_members(name):
    plan, *_ = fixture(None)
    plan["objects"][name] = plan["objects"].pop("manifest.json")
    with pytest.raises(ValueError):
        native.layout(plan)


@pytest.mark.parametrize("backup_id", ["backup\0", "backup\ud800"])
def test_reject_unusable_backup_identity(backup_id):
    plan, *_ = fixture(None)
    with pytest.raises(ValueError):
        native.layout(dict(plan, backup_id=backup_id))


@pytest.mark.parametrize("field", ["inventory", "report", "stage"])
def test_native_evidence_rechecks_mounted_target_before_read(
    tmp_path, monkeypatch, field
):
    target = tmp_path / "data"
    target.write_bytes(b"{}")
    mount = tmp_path / field
    mount.symlink_to(target)
    pin = {field: mount, field + "_sha256": digest(b"{}")}
    from recovery import authority

    original = authority.read_bytes

    def swap(observed):
        assert [path for path, _ in observed] == [mount, target]
        replacement = tmp_path / "replacement"
        replacement.write_bytes(target.read_bytes())
        replacement.replace(target)
        return original(observed)

    monkeypatch.setattr(authority, "read_bytes", swap)
    with pytest.raises(ValueError, match="changed before reading"):
        gcs_native._load(pin, field, [])


def test_spool_seeks_without_plaintext_scratch(tmp_path, monkeypatch):
    files = []
    original = spool.tempfile.TemporaryFile

    def capture(**kwargs):
        file = original(**kwargs)
        files.append(file)
        return file

    monkeypatch.setattr(spool.tempfile, "TemporaryFile", capture)
    marker = b"private manifest and tenant records"
    content = (marker * (spool.BLOCK // len(marker) + 1))[: spool.BLOCK]
    data = content * 2 + marker
    ciphertexts = []
    for chunks in ([data], [data[:1], data[1:-3], data[-3:]]):
        with spool.encrypted_spool(tmp_path, len(data), chunks) as reader:
            file = files[-1]
            file.seek(0)
            sealed = file.read()
            assert len(sealed) == len(data) + 3 * spool.TAG
            assert marker not in sealed
            assert (
                sealed[: spool.BLOCK]
                != sealed[spool.BLOCK + spool.TAG : 2 * spool.BLOCK + spool.TAG]
            )
            ciphertexts.append(sealed)
            reader.seek(-len(marker), io.SEEK_END)
            assert reader.read() == marker
            reader.seek(spool.BLOCK - 5)
            assert reader.read(12) == data[spool.BLOCK - 5 : spool.BLOCK + 7]
            reader.seek(0)
            assert reader.read() == data
            assert not reader.writable()
        assert reader.closed and file.closed
    assert ciphertexts[0] != ciphertexts[1]


@pytest.mark.parametrize("damage", ["changed", "reordered", "truncated"])
def test_spool_rejects_damaged_scratch_before_delivery(tmp_path, monkeypatch, damage):
    original = spool.tempfile.TemporaryFile
    scratch = original(dir=tmp_path)
    monkeypatch.setattr(spool.tempfile, "TemporaryFile", lambda **kwargs: scratch)
    with spool.encrypted_spool(
        tmp_path, 2 * spool.BLOCK, [b"x" * (2 * spool.BLOCK)]
    ) as reader:
        if damage == "truncated":
            scratch.truncate(spool.BLOCK)
        else:
            scratch.seek(spool.BLOCK + spool.TAG if damage == "reordered" else 0)
            block = bytearray(scratch.read(spool.BLOCK + spool.TAG))
            if damage == "changed":
                block[-1] ^= 1
            scratch.seek(0)
            scratch.write(block)
            scratch.flush()
        with pytest.raises(ValueError, match="recovery spool"):
            reader.read(1)
    assert scratch.closed


@pytest.mark.parametrize("damage", ["truncated", "changed"])
@pytest.mark.parametrize("operation", ["read", "readinto"])
def test_spool_failure_retires_cached_blocks_and_clears_partial_reads(
    tmp_path, monkeypatch, damage, operation
):
    scratch = spool.tempfile.TemporaryFile(dir=tmp_path)
    monkeypatch.setattr(spool.tempfile, "TemporaryFile", lambda **kwargs: scratch)
    data = b"a" * spool.BLOCK + b"tail"
    with spool.encrypted_spool(tmp_path, len(data), [data]) as reader:
        assert reader.read(1) == b"a"
        if damage == "truncated":
            scratch.truncate(spool.BLOCK + spool.TAG)
        else:
            scratch.seek(-1, io.SEEK_END)
            last = scratch.read(1)[0]
            scratch.seek(-1, io.SEEK_END)
            scratch.write(bytes([last ^ 1]))
            scratch.flush()
        out = bytearray(b"!" * len(data))
        with pytest.raises(ValueError, match="recovery spool"):
            if operation == "read":
                reader.read(len(data))
            else:
                reader.readinto(out)
        if operation == "readinto":
            assert out == bytes(spool.BLOCK - 1) + b"!" * 5
        assert reader.closed
        for retry in (
            lambda: reader.seek(0),
            lambda: reader.read(1),
            lambda: reader.readinto(out),
        ):
            with pytest.raises(ValueError):
                retry()


@pytest.mark.parametrize("chunks", [[b"x"], [b"xyz"], [b"xy", b"z"]])
def test_spool_checks_length_before_open(tmp_path, chunks):
    with pytest.raises(ValueError, match="recovery download"):
        with spool.encrypted_spool(tmp_path, 2, chunks):
            pytest.fail("incomplete or oversized input was exposed")
    assert not list(tmp_path.iterdir())


def verify_fleet_receipt(tmp_path, inventory, plan, out, root, pins, get, meta, signed):
    """Feed the real byte-check report and provider audit into a fleet decision."""

    def listing(path, params):
        if path == root:
            return get(path, params)
        if path == "/storage/v1/b" or "softDeleted" in params:
            return {}
        assert path == root + "/o" and params["versions"] == "true"
        return {"items": [meta(name) for name in pins]}

    def save(name, value):
        raw = json.dumps(value).encode()
        (tmp_path / name).write_bytes(raw)
        return digest(raw)

    scope = dict(
        bucket=plan["bucket"], project_number=plan["project_number"], prefix="orgs/"
    )
    provider = dict(
        version=1,
        **scope,
        copies=[
            dict(name=name, generation=item["generation"], state="live")
            for name, item in pins.items()
        ],
    )
    first = next(iter(plan["objects"]))
    target = plan["objects"][first]["kms_key_name"]
    observed = json.loads(out)["started_at"]
    audit = dict(
        audit=evidence.GCS,
        **scope,
        retiring_keys=[target],
        incomplete_reasons=[],
        started_at=observed,
        completed_at=observed,
        inventory_sha256=save("objects.json", provider),
    )
    audit["status"] = gcs.audit(listing, provider, [target], audit)
    save("provider.json", audit)
    (tmp_path / "copies.json").write_bytes(out.encode())
    pin = dict(
        inventory=inventory.name,
        inventory_sha256=digest(inventory.read_bytes()),
        report="copies.json",
        report_sha256=digest(out.encode()),
    )
    entry = dict(
        id="managed",
        audit=evidence.GCS,
        scope=scope,
        inventory="objects.json",
        inventory_sha256=audit["inventory_sha256"],
        report="provider.json",
        retiring_keys=[target],
        retiring_archive_ciphers=[],
        native_copy_checks=[pin],
    )
    now = datetime.now(UTC)
    fleet = dict(
        version=3,
        not_before=observed,
        valid_until=(now + timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        fleet_retiring_keys=[target],
        scopes=[entry],
    )
    if signed:
        staged, local_plan, stage_bytes = signed
        (tmp_path / "stage.json").write_bytes(stage_bytes)
        (local,) = local_plan["scopes"]
        pin["signed_repository"] = dict(
            scope_id=local["id"],
            ref=staged["ref"],
            audit_sha256=local.pop("report_sha256"),
            stage="stage.json",
            stage_sha256=digest(stage_bytes),
        )
        fleet["scopes"].append(local)
        fleet["not_before"] = local_plan["not_before"]
        fleet["fleet_retiring_keys"].extend(local_plan["fleet_retiring_keys"])
    save("fleet.json", fleet)
    result = evidence.reconcile(
        tmp_path / "fleet.json", lambda: now, dependency_manifest=True
    )
    assert result["status"] == evidence.DEPENDENCY, result
    assert result["scopes"][0]["native_copy_checks"]["native_objects"] == len(
        plan["objects"]
    )
    assert result["fleet"]["keys"][0]["dependencies"][0]["name"].endswith("/" + first)
    if signed:
        (link,) = result["scopes"][0]["signed_repositories"]
        assert link["generation_sha256"] == staged["generation_sha256"]
        shard = next(row for row in result["fleet"]["keys"] if row["key"] == "shards")
        assert shard["status"] == evidence.DEPENDENCY
        uses = [use for use in shard["dependencies"] if use["scope_id"] == "managed"]
        audit = json.loads(Path(local["report"]).read_bytes())
        copy = next(row for row in audit["copies"] if row["ref"] == staged["ref"])
        scope = next(
            row
            for row in result["dependency_manifest"]["scopes"]
            if row["id"] == "managed"
        )
        assert scope["provider_only"]
        assert {
            (
                component["key_reference"],
                row["signed_member"]["stream_id"],
                row["signed_member"]["path"],
                row["resource"]["native_container"],
                row["sha256"],
            )
            for row in scope["resources"]
            if "native_member" in row["resource"]
            for component in row["components"]
        } == {
            (
                wrapper["wrapping_key_id"],
                wrapper["stream_id"],
                wrapper["path"],
                container,
                wrapper["content_sha256"],
            )
            for wrapper in copy["wrappers"]
            for container in ("object", "zip")
        }
        expected = {
            ("blobs/sha256/" + wrapper["content_sha256"], container)
            for wrapper in copy["wrappers"]
            if wrapper["wrapping_key_id"] == "shards"
            for container in ("object", "zip")
        }
        assert bool(expected) == (staged["ref"] == "signed")
        assert {
            (use["native_member"], use["native_container"]) for use in uses
        } == expected
        return
    fleet["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    save("fleet.json", fleet)
    incomplete = evidence.reconcile(
        tmp_path / "fleet.json", lambda: now, dependency_manifest=True
    )
    assert incomplete["status"] == evidence.UNVERIFIED
    assert len(incomplete["fleet"]["archive_ciphers"][0]["unresolved"]) == len(pins)


def verify_signed_publication(fleet_path, repository, staged, stage_bytes):
    """Exercise the provider path using the exact files from a cold restore."""
    parent = fleet_path.parent
    local_plan = json.loads(fleet_path.read_bytes())
    (scope,) = local_plan["scopes"]
    for field in ("inventory", "report"):
        scope[field] = str(parent / scope[field])
    rows = {
        path.relative_to(repository).as_posix(): path.read_bytes()
        for path in sorted(repository.rglob("*"))
        if path.is_file()
    }
    scratch = parent / ("simulated-gcs-" + staged["ref"])
    scratch.mkdir()
    with pytest.MonkeyPatch.context() as patch:
        compare_copies(
            scratch,
            patch,
            None,
            fixture(None, rows, staged["backup_id"]),
            signed=(staged, local_plan, stage_bytes),
        )


def test_directory_reads_are_bounded_by_pinned_non_payload_bytes():
    plan, _, download, data, _ = fixture(None)
    raw = data[download]

    class Tracked(io.BytesIO):
        def read(self, size=-1):
            assert 0 <= size <= spool.BLOCK
            return super().read(size)

    native.check_zip(Tracked(raw), plan["objects"])
    stream = Tracked(raw)
    view = native._PinnedZipReader(stream, plan["objects"])
    with pytest.raises(ValueError):
        view.read(spool.BLOCK + 1)
    with pytest.raises(ValueError):
        view.read()
    assert stream.tell() == 0
    view.seek(-22, io.SEEK_END)
    assert view.read() == raw[-22:]
    with pytest.raises(ValueError):
        native.check_zip(Tracked(raw[:100]), plan["objects"])


def test_large_zip_directory_with_many_small_pinned_members():
    # Directory space is independent of payload block size. Exercise a
    # valid directory larger than one block without a large data fixture.
    rows = {f"{i:04}/" + "a" * 500: b"x" for i in range(2100)}
    plan, _, download, data, _ = fixture(None, rows)
    native.check_zip(io.BytesIO(data[download]), plan["objects"])


def test_aligned_download_blocks_pass_directly_to_cipher():
    first = b"a" * spool.BLOCK
    last = b"final"
    recorded = []

    class Cipher:
        def encrypt(self, nonce, data, aad):
            recorded.append((nonce, data))
            return data + bytes(spool.TAG)

    output = io.BytesIO()
    chunks = [first, b"x", b"y" * (spool.BLOCK - 1), b"", last]
    spool._seal(output, Cipher(), sum(map(len, chunks)), b"test", chunks)
    assert [nonce for nonce, _ in recorded] == [spool._nonce(i) for i in range(3)]
    assert recorded[0][1] is first
    assert recorded[1][1] == b"x" + b"y" * (spool.BLOCK - 1)
    assert recorded[2][1] is last
