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

"""Portable archive handoff using the real controller and mocked native reports."""

import fcntl
import hashlib
import json
import os
import secrets
import sys
import time
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

import encryption_operation
from recovery import operation_archive as archive, operations
from recovery.evidence import canonical_json_sha256 as digest
from test_operations import after_receipt_sync


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write(path, body):
    path.touch(mode=0o600, exist_ok=False)
    path.write_bytes(body)
    return path


def _ring(path, name, key=None):
    return _write(
        path,
        json.dumps(
            dict(active=name, keys=[dict(id=name, key=key or secrets.token_hex(32))])
        ).encode(),
    )


def _verification(path, stream, key):
    return dict(
        format="afe",
        size_bytes=path.stat().st_size,
        sha256=_sha(path),
        payload_format="other",
        manifest_bytes=4,
        payload_bytes=8,
        stream_id=stream,
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id=key,
        key_dependency=dict(
            version=1,
            role="backup_stream",
            scope="antfly/backup-stream-key/v1",
            member=stream,
            revision=1,
            key_reference=key,
            key_version=None,
            cipher="aes256-gcm",
            recovery="restore_and_read",
        ),
    )


def _inspection(report):
    return dict(
        source=dict(
            format="portable",
            size_bytes=report["payload_bytes"],
            sha256="54" * 32,
            catalog_sha256="74" * 32,
            archive_protection=dict(
                ciphertext_sha256=report["sha256"],
                ciphertext_size_bytes=report["size_bytes"],
                **{
                    k: deepcopy(report[k])
                    for k in (
                        "stream_id",
                        "key_dependency",
                        "cipher",
                        "envelope_cipher",
                        "wrapping_key_id",
                    )
                },
            ),
        ),
        inventory=dict(shards=3, documents=481),
        compatibility=dict(verdict="unknown"),
        completeness=dict(scan_complete=True),
    )


@pytest.fixture(params=["rewrap", "rotate"])
def case(tmp_path, monkeypatch, request):
    root = tmp_path.resolve()
    out = root / "out"
    state = root / "state"
    for directory in (out, state):
        directory.mkdir(mode=0o700)
    secret = _write(state / "controller", os.urandom(32))
    inputs = dict(
        archive=_write(root / "current.afe", b"authenticated original"),
        antfly=_write(root / "test-verifier", b"Verifier"),
        archive_keyring=_ring(root / "writer.json", "source"),
        successor_keyring=_ring(root / "recipient.json", "successor"),
    )
    target = out / "successor.afe"
    spec = dict(
        scope="portable_archive",
        destination=str(target),
        archive_size=inputs["archive"].stat().st_size,
    )
    for key, path in inputs.items():
        spec[key] = str(path)
        spec[key + "_sha256"] = _sha(path)
    plan = dict(
        backend="local",
        version=1,
        operation=request.param,
        spec=spec,
        operation_id=secrets.token_hex(16),
        limits=dict(max_rows=1, max_bytes=65536, memory_bytes=4 << 20, concurrency=1),
    )
    slot = state / (plan["operation_id"] + ".json")
    h = SimpleNamespace(
        **inputs,
        secret=secret,
        calls=[],
        mutations=[],
        target=target,
        out=out,
        slot=slot,
        plan=plan,
        spec=spec,
        fault=lambda *args: None,
        output=b"authenticated successor",
        current="11" * 16,
        successor="22" * 16 if request.param == "rotate" else "11" * 16,
    )

    def native(ctx, args, scratch, *, lock=None, before_writer=None):
        assert ctx.deadline > time.monotonic() and scratch == out
        assert args[:5] == [str(h.antfly), "--no-agent", "--output", "json", "backup"]

        def flag(key):
            return args[args.index(key) + 1]

        source = Path(flag("--input"))
        role = "source" if source == h.archive else "successor"
        assert Path(flag("--keyring")) == (
            h.archive_keyring if role == "source" else h.successor_keyring
        )
        name = args[5]
        h.calls.append((ctx.phase, name, role))
        if name in ("rewrap", "rekey"):
            before_writer()
            assert os.fstat(lock).st_ino == out.stat().st_ino
            assert ctx.phase == "execute" and source == h.archive
            assert name == ("rekey" if request.param == "rotate" else "rewrap")
            assert flag("--source-sha256") == spec["archive_sha256"]
            assert Path(flag("--new-keyring")) == h.successor_keyring
            if name == "rekey":
                assert flag("--cipher") == "aes256-gcm"
            else:
                assert "--cipher" not in args
            stage = Path(flag("--out"))
            assert stage.parent == out and stage != target and not stage.exists()
            h.mutations.append(stage)
            _write(stage, h.output)
            h.fault(ctx.phase, name, stage)
            return
        assert before_writer is None and lock is None and name in ("verify", "inspect")
        assert int(flag("--max-input-bytes")) == source.stat().st_size
        assert int(flag("--max-expanded-bytes")) == ctx.max_bytes
        assert source.read_bytes() == (
            b"authenticated original" if role == "source" else h.output
        )
        header = _verification(
            source, h.current if role == "source" else h.successor, role
        )
        result = header if name == "verify" else _inspection(header)
        h.fault(ctx.phase, name, result)
        return result

    monkeypatch.setattr(archive, "_native", native)

    def turn(action="advance", *, expected=None, check_current=lambda: None):
        return operations.run(
            plan,
            slot,
            operator_secret=secret.read_bytes(),
            adapter=encryption_operation.implementation(plan, slot),
            action=action,
            deadline=time.monotonic() + 5,
            expected=expected,
            check_current=check_current,
        )

    def until(phase):
        report = turn("status")
        for _ in range(8):
            if report["phase"] == phase:
                return report
            report = turn(expected=report["checkpoint_sha256"])
        raise AssertionError("controller did not advance")

    h.turn, h.until = turn, until
    return h


def test_approved_archive_reopens_under_successor_only(case):
    h = case
    before = h.turn("plan")
    assert before["plan"]["scope"].startswith("portable-archive:")
    assert not h.slot.exists() and not h.calls
    prior = h.until("publish")
    assert not h.target.exists() and len(h.mutations) == 1
    done = h.until("complete")
    assert done == h.turn("status")
    assert not h.mutations[0].exists()
    assert h.target.read_bytes() == h.output
    verify = done["evidence"]["verify"]
    assert verify == prior["evidence"]["verify"]
    assert verify["data_key_rotated"] == (h.plan["operation"] == "rotate")
    assert verify["destination"]["sha256"] == _sha(h.target)
    assert verify["destination"]["logical"] == verify["source"]["logical"]
    assert verify["destination"]["stream_id"] == h.successor
    assert verify["source"]["stream_id"] == h.current
    assert done["evidence"]["retire"] == dict(
        sha256=_sha(h.target),
        successor_only=True,
        source_retained=True,
        requires_inventory_reconciliation=True,
        key_retirement_authorized=False,
    )
    assert h.calls[-2:] == [
        ("retire", "verify", "successor"),
        ("retire", "inspect", "successor"),
    ]
    for item in archive._INPUTS:
        assert _sha(getattr(h, item)) == h.spec[item + "_sha256"]
    for path in (h.archive_keyring, h.successor_keyring):
        assert json.loads(path.read_bytes())["keys"][0]["key"] not in h.slot.read_text()
    assert str(h.archive) not in json.dumps(done)


@pytest.mark.parametrize("stage", ["execute", "publish"])
def test_lost_reply_reuses_exact_archive(case, monkeypatch, stage):
    h = case
    h.until(stage)
    original = operations.Cursor.save

    def lose(cursor, **fields):
        if fields.get("phase") in ("verify", "retire"):
            raise InterruptedError("private")
        return original(cursor, **fields)

    with monkeypatch.context() as patch:
        patch.setattr(operations.Cursor, "save", lose)
        with pytest.raises(operations.OperationFailed) as lost:
            h.turn()
        assert "private" not in str(lost.value)
    report = h.turn("status")
    assert report["phase"] == stage and report["claimed"]
    token = (h.target if stage == "publish" else h.mutations[0]).stat().st_ino
    h.until("complete")
    assert h.target.stat().st_ino == token and len(h.mutations) == 1


@pytest.mark.parametrize("phase", ["plan", "prepare", "execute", "verify", "publish"])
def test_cancel_retains_private_writes_and_both_keys(case, phase):
    h = case
    h.until(phase)
    prior = {
        p: _sha(p)
        for p in (*h.mutations, h.archive, h.archive_keyring, h.successor_keyring)
    }
    stopped = h.turn("cancel")
    assert h.turn("cancel") == stopped and stopped["phase"] == "cancelled"
    receipt = stopped["evidence"]["cancel"]
    assert not receipt["published"] and not receipt["key_retirement_authorized"]
    assert receipt.get("private_staging_retained", False) == bool(h.mutations)
    assert prior == {p: _sha(p) for p in prior}
    assert not h.target.exists()


_ARCHIVE_TURNS = (
    ("validate", "prepare"),
    ("prepare", "execute"),
    ("execute", "verify"),
    ("verify", "publish"),
    ("publish", "retire"),
    ("retire", "complete"),
)


@pytest.mark.parametrize("phase,receipt", _ARCHIVE_TURNS)
def test_archive_rechecks_inventory_at_receipt_sync(case, monkeypatch, phase, receipt):
    h = case
    prior = h.until("plan" if phase == "validate" else phase)
    late = h.target
    if phase not in ("validate", "prepare"):
        stage = json.loads(h.slot.read_bytes())["state"]["data"]["stage"]
        late = h.out / (stage + ".partial-" + "ab" * 16)
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, lambda: _write(late, b"late"))
        with pytest.raises(operations.OperationFailed) as failure:
            h.turn()
    pending = h.turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == phase and pending["claimed"]
    assert pending["evidence"] == prior["evidence"]
    if phase in ("verify", "publish", "retire"):
        # The signed residual inventory cannot be silently refreshed.
        calls = list(h.calls)
        with pytest.raises(operations.OperationFailed):
            h.turn()
        assert h.calls == calls
    if h.mutations:
        current = h.target if phase in ("publish", "retire") else h.mutations[0]
        identity = current.stat().st_ino
    else:
        identity = None
    assert late.read_bytes() == b"late"
    late.rename(h.out.parent / "quarantined")
    done = h.until("complete")
    assert done["evidence"]["verify"]["private_partials"]["files"] == 0
    assert not done["evidence"]["retire"]["key_retirement_authorized"]
    assert len(h.mutations) == 1 and h.target.read_bytes() == h.output
    if identity is not None:
        assert h.target.stat().st_ino == identity


@pytest.mark.parametrize("phase,receipt", _ARCHIVE_TURNS[2:])
def test_archive_rechecks_output_identity_at_receipt_sync(
    case, monkeypatch, phase, receipt
):
    h = case
    prior = h.until(phase)

    def replace():
        output = h.target if phase in ("publish", "retire") else h.mutations[0]
        output.rename(h.out.parent / "original")
        _write(output, h.output)

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, receipt, replace)
        with pytest.raises(operations.OperationFailed) as failure:
            h.turn()
    pending = h.turn("status")
    assert pending == failure.value.report and pending["claimed"]
    assert pending["phase"] == phase and pending["evidence"] == prior["evidence"]
    assert len(h.mutations) == 1


def test_archive_receipt_requires_delegated_writer_to_release_lease(case, monkeypatch):
    h = case
    h.until("execute")
    native = archive._native
    delegated = []

    def writer(*args, lock, **kwargs):
        # A child can still own its inherited descriptor after the
        # controller closes the original one.
        delegated.append(os.dup(lock))
        return native(*args, lock=lock, **kwargs)

    try:
        with monkeypatch.context() as patch:
            patch.setattr(archive, "_native", writer)
            with pytest.raises(operations.OperationFailed, match="busy") as failure:
                h.turn()
        pending = h.turn("status")
        assert pending == failure.value.report and pending["claimed"]
        assert pending["phase"] == "execute" and not pending["evidence"]
        with pytest.raises(operations.OperationFailed, match="busy"):
            h.turn()
    finally:
        for fd in delegated:
            os.close(fd)
    inode = h.mutations[0].stat().st_ino
    h.until("complete")
    assert len(h.mutations) == 1 and h.target.stat().st_ino == inode


@pytest.mark.parametrize("name", (*archive._INPUTS, "mount"))
def test_archive_rechecks_original_authority_at_receipt_sync(case, monkeypatch, name):
    h = case
    h.until("prepare")

    def replace():
        if name == "mount":
            # Both directories are private and empty. Only the first one
            # belongs to the approved operation.
            h.out.rename(h.out.parent / "original")
            h.out.mkdir(mode=0o700)
        else:
            path = getattr(h, name)
            original = path.rename(h.out.parent / "original")
            _write(path, original.read_bytes())

    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "execute", replace)
        with pytest.raises(operations.OperationFailed, match="rejected") as failure:
            h.turn()
    pending = h.turn("status")
    assert pending == failure.value.report and pending["claimed"]
    assert pending["phase"] == "prepare" and not h.mutations


@pytest.mark.parametrize("failure", ["deadline", "interrupted"])
@pytest.mark.parametrize(
    "phase,receipt", [("retire", "complete"), ("cancel", "cancelled")]
)
def test_archive_rechecks_withdrawal_after_receipt_inventory(
    case, monkeypatch, failure, phase, receipt
):
    h = case
    prior = h.until("retire" if phase == "retire" else "verify")
    action = "advance" if phase == "retire" else "cancel"
    inspect = archive.ArchiveAdapter._inventory
    now = time.monotonic()
    withdrawn = False

    def final_inventory(*args):
        nonlocal withdrawn
        result = inspect(*args)
        withdrawn = True
        return result

    def current():
        if withdrawn and failure == "interrupted":
            raise InterruptedError("controller stopped")

    with monkeypatch.context() as patch:
        patch.setattr(
            time,
            "monotonic",
            lambda: now + (6 if withdrawn and failure == "deadline" else 0),
        )
        after_receipt_sync(
            patch,
            receipt,
            lambda: patch.setattr(
                archive.ArchiveAdapter, "_inventory", final_inventory
            ),
        )
        with pytest.raises(operations.OperationFailed, match=failure) as failed:
            h.turn(action, check_current=current)
    pending = h.turn("status")
    assert withdrawn and pending == failed.value.report and pending["claimed"]
    assert pending["phase"] == phase and pending["evidence"] == prior["evidence"]
    result = h.turn(action)
    assert result["phase"] == receipt and len(h.mutations) == 1
    assert not result["evidence"][phase]["key_retirement_authorized"]


@pytest.mark.parametrize("cancel", [False, True])
def test_archive_receipt_is_metadata_only(case, monkeypatch, cancel):
    h = case

    def unexpected(*args, **kwargs):
        pytest.fail("replayed archive command or read payload during receipt sync")

    for phase, receipt in _ARCHIVE_TURNS:
        action = "advance"
        if cancel and phase == "verify":
            action, receipt = "cancel", "cancelled"
        with monkeypatch.context() as patch:

            def read_only():
                for name in (
                    "read_ring",
                    "digest_pinned",
                    "_native",
                    "_publish_new_checkpoint",
                ):
                    patch.setattr(archive, name, unexpected)

            after_receipt_sync(patch, receipt, read_only)
            assert h.turn(action)["phase"] == receipt
        if action == "cancel":
            break
    assert len(h.mutations) == 1


@pytest.mark.parametrize("change", ["arrive", "remove", "replace"])
def test_archive_cancel_rechecks_partial_inventory_at_receipt_sync(
    case, monkeypatch, change
):
    h = case
    h.until("execute")
    stage = json.loads(h.slot.read_bytes())["state"]["data"]["stage"]
    partial = h.out / (stage + ".partial-" + "ab" * 16)
    if change != "arrive":
        _write(partial, b"old")

    def change_partial():
        if change != "arrive":
            partial.unlink()
        if change != "remove":
            _write(partial, b"next")

    calls = list(h.calls)
    with monkeypatch.context() as patch:
        after_receipt_sync(patch, "cancelled", change_partial)
        with pytest.raises(operations.OperationFailed) as failure:
            h.turn("cancel")
    pending = h.turn("status")
    assert pending == failure.value.report
    assert pending["phase"] == "cancel" and pending["claimed"]
    assert not pending["evidence"] and pending["error"] == "rejected"
    result = h.turn("cancel")
    proof = result["evidence"]["cancel"]
    retained = change != "remove"
    assert proof["private_staging_retained"] is retained
    assert proof["private_partials"]["files"] == int(retained)
    assert proof["private_partials"]["bytes"] == (4 if retained else 0)
    assert partial.is_file() is retained
    assert result == h.turn("cancel")
    assert h.calls == calls and not h.mutations and not h.target.exists()


@pytest.mark.parametrize(
    "name", [*archive._INPUTS, "mount", "partial", "stage", "busy"]
)
def test_reject_replaced_generation_even_with_unchanged_bytes(case, name):
    h = case
    h.until("verify")
    if name == "mount":
        h.out.rename(h.out.with_name("other"))
        h.out.mkdir(mode=0o700)
    elif name == "partial":
        _write(h.out / "external", b"unrelated")
    elif name == "busy":
        fd = os.open(h.out, os.O_DIRECTORY)
        fcntl.flock(fd, fcntl.LOCK_EX)
    else:
        path = h.mutations[0] if name == "stage" else getattr(h, name)
        moved = path.with_name(path.name + ".copy")
        path.rename(moved)
        _write(path, moved.read_bytes())
        moved.unlink()
    try:
        with pytest.raises(operations.OperationFailed):
            h.turn()
    finally:
        if name == "busy":
            os.close(fd)
    assert not h.target.exists()


@pytest.mark.parametrize(
    "fault",
    [
        "controller",
        "source_reused",
        "id_reused",
        "two_keys",
        "world_readable",
        "input_limit",
        "output_limit",
        "input_symlink",
        "target_symlink",
        "mount_symlink",
        "changed_digest",
        "changed_size",
        "changed_keyring",
        "changed_binary",
        "unsafe_directory",
    ],
)
def test_no_ambiguous_input_can_trigger_native_write(case, fault):
    h = case
    ring = json.loads(h.successor_keyring.read_bytes())
    original = json.loads(h.archive_keyring.read_bytes())
    if fault == "controller":
        ring["keys"][0]["key"] = h.secret.read_bytes().hex()
    elif fault == "source_reused":
        ring["keys"][0]["key"] = original["keys"][0]["key"]
    elif fault == "id_reused":
        ring["active"] = ring["keys"][0]["id"] = original["active"]
    elif fault == "two_keys":
        ring["keys"].append(original["keys"][0])
    elif fault == "world_readable":
        h.successor_keyring.chmod(0o644)
    elif fault in ("input_limit", "output_limit"):
        h.plan["limits"]["max_bytes"] = h.spec["archive_size"] - int(
            fault == "input_limit"
        )
    elif fault == "input_symlink":
        alias = h.archive.with_name("alias.afe")
        alias.symlink_to(h.archive)
        h.spec["archive"] = str(alias)
    elif fault == "target_symlink":
        h.target.symlink_to(h.archive)
    elif fault == "mount_symlink":
        real = h.out.with_name("untrusted")
        h.out.rename(real)
        h.out.symlink_to(real)
    elif fault == "changed_digest":
        h.spec["archive_sha256"] = "ba" * 32
    elif fault == "changed_size":
        h.spec["archive_size"] += 1
    elif fault == "changed_keyring":
        h.spec["archive_keyring_sha256"] = "bb" * 32
    elif fault == "changed_binary":
        h.spec["antfly_sha256"] = "bc" * 32
    elif fault == "unsafe_directory":
        h.out.chmod(0o755)
    h.successor_keyring.write_text(json.dumps(ring))
    h.spec["successor_keyring_sha256"] = _sha(h.successor_keyring)
    if fault == "input_limit":
        for action in ("plan", "advance"):
            with pytest.raises(ValueError, match="archive exceeds byte limit"):
                h.turn(action)
        assert not h.slot.exists() and not h.calls
    else:
        with pytest.raises(operations.OperationFailed):
            h.until("complete")
    assert h.mutations == []
    assert h.archive.read_bytes() == b"authenticated original"


@pytest.mark.parametrize("phase", ["validate", "verify", "retire"])
@pytest.mark.parametrize(
    "field",
    [
        "role",
        "key_id",
        "stream",
        "cipher",
        "envelope_cipher",
        "size",
        "payload_format",
        "expanded",
        "inspection_digest",
        "inspection_stream",
        "inspection_inventory",
        "inspection_scope",
        "inspection_complete",
        "inspection_blocked",
        "inspection_payload",
    ],
)
def test_reject_incomplete_or_disagreeing_native_proofs(case, phase, field):
    h = case

    def fault(current, method, report):
        if current != phase:
            return
        if method == "verify":
            if field == "role":
                report["key_dependency"]["role"] = "root_envelope"
            elif field == "key_id":
                report["key_dependency"]["key_reference"] = report[
                    "wrapping_key_id"
                ] = "foreign"
            elif field == "stream":
                report["stream_id"] = "00" * 16
            elif field in ("cipher", "envelope_cipher"):
                report[field] = "unknown"
            elif field == "size":
                report["size_bytes"] += 1
            elif field == "payload_format":
                report["payload_format"] = "managed_embedded"
            elif field == "expanded":
                report["payload_bytes"] = h.plan["limits"]["max_bytes"]
        elif method == "inspect":
            outer = report["source"]["archive_protection"]
            if field == "inspection_digest":
                outer["ciphertext_sha256"] = "ab" * 32
            elif field == "inspection_stream":
                outer["key_dependency"]["member"] = outer["stream_id"] = "cd" * 16
            elif field == "inspection_inventory":
                report["inventory"]["shards"] = 0
            elif field == "inspection_scope":
                outer["key_dependency"]["scope"] = "foreign"
            elif field == "inspection_complete":
                report["completeness"]["scan_complete"] = False
            elif field == "inspection_blocked":
                report["compatibility"]["restore_blocker"] = "unsupported"
            elif field == "inspection_payload":
                report["source"]["size_bytes"] += 1

    h.fault = fault
    with pytest.raises(operations.OperationFailed) as rejected:
        h.until("complete")
    assert rejected.value.report["phase"] == phase
    assert h.target.exists() == (phase == "retire")
    assert _sha(h.archive) == h.spec["archive_sha256"]


@pytest.mark.parametrize(
    "change", ["stream", "payload", "catalog", "inventory", "manifest", "same_output"]
)
def test_only_credit_the_requested_transform_and_unchanged_logical_contents(
    case, change
):
    h = case
    if change == "stream":
        h.successor = h.current if h.plan["operation"] == "rotate" else "aa" * 16
    elif change == "same_output":
        h.output = h.archive.read_bytes()

    def fault(phase, name, value):
        if phase != "verify":
            return
        if name == "verify" and change == "manifest":
            value["manifest_bytes"] += 1
        elif name == "inspect":
            if change == "payload":
                value["source"]["sha256"] = "67" * 32
            elif change == "catalog":
                value["source"]["catalog_sha256"] = "19" * 32
            elif change == "inventory":
                value["inventory"]["shards"] += 1

    h.fault = fault
    with pytest.raises(operations.OperationFailed) as rejected:
        h.until("complete")
    assert rejected.value.report["phase"] == "verify" and not h.target.exists()


def test_cli_pause_resume_and_controller_independence(case):
    h = case
    plan = h.slot.parent / "plan.json"
    plan.write_text(json.dumps(h.plan))

    def cli(action, *extra):
        return encryption_operation.run(
            [
                action,
                "--state-dir",
                str(h.slot.parent),
                "--plan",
                str(plan),
                "--controller-secret-file",
                str(h.secret),
                *extra,
            ]
        )

    approved = cli("plan")
    assert approved["plan"]["plan_sha256"] == digest(h.plan)
    report = cli(
        "advance", "--max-turns", "2", "--if-match", approved["checkpoint_sha256"]
    )
    assert report["phase"] == "execute"
    h.turn("pause")
    with pytest.raises(ValueError):
        cli("advance")
    assert not h.mutations
    h.turn("resume")
    with pytest.raises(ValueError):
        cli("advance", "--if-match", report["checkpoint_sha256"])
    done = cli("advance", "--max-turns", "10")
    assert done["phase"] == "complete" and h.turn("status") == done


@pytest.mark.parametrize("stage", ["source", "published", "replacement"])
def test_uncertain_publication_requires_same_verified_file(case, monkeypatch, stage):
    h = case
    h.until("publish")
    rename = archive._publish_new_checkpoint

    def lost(fd, source, destination):
        if stage != "source":
            rename(fd, source, destination)
        raise OSError("publication reply lost")

    with monkeypatch.context() as patch:
        patch.setattr(archive, "_publish_new_checkpoint", lost)
        with pytest.raises(operations.OperationFailed):
            h.turn()
    assert h.turn("status")["publication_started"]
    with pytest.raises(ValueError):
        h.turn("cancel")
    if stage == "replacement":
        h.target.rename(h.out.parent / "moved")
        _write(h.target, h.output)
        with pytest.raises(operations.OperationFailed):
            h.turn()
    else:
        h.until("complete")
    assert len(h.mutations) == 1 and h.target.read_bytes() == h.output


def test_failed_archive_preflight_cannot_adopt_external_rename(case, monkeypatch):
    h = case
    h.until("publish")

    def unavailable(*args, **kwargs):
        raise operations.ObservationUnavailable()

    with monkeypatch.context() as patch:
        patch.setattr(archive, "digest_pinned", unavailable)
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn()
    assert failed.value.report["error"] == "observation_unavailable"
    assert operations._DISPATCH not in json.loads(h.slot.read_bytes())["state"]["data"]
    # Even the exact candidate at the approved destination needs a writer intent.
    (candidate,) = h.mutations
    candidate.rename(h.target)
    for _ in range(2):
        with pytest.raises(operations.OperationFailed) as failed:
            h.turn()
        assert "conflicts with verified staging" in str(failed.value.__cause__)
    assert h.target.read_bytes() == h.output


def test_racing_destination_never_overwritten(case, monkeypatch):
    h = case
    h.until("publish")
    rename = archive._publish_new_checkpoint

    def publish(fd, source, destination):
        _write(h.target, b"private unrelated generation")
        rename(fd, source, destination)

    monkeypatch.setattr(archive, "_publish_new_checkpoint", publish)
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert h.target.read_bytes() == b"private unrelated generation"
    assert h.mutations[0].read_bytes() == h.output


@pytest.mark.parametrize("attempt", ["retry", "cancel", "limit", "change"])
def test_interruption_retains_private_partial_inventory(case, attempt):
    h = case
    if attempt == "limit":
        h.plan["limits"]["max_bytes"] = 32
    h.until("execute")

    def interrupt(phase, name, stage):
        if phase == "execute":
            stage.rename(stage.with_name(stage.name + ".partial-" + "aa" * 16))
            raise TimeoutError("native process interrupted")

    h.fault = interrupt
    with pytest.raises(operations.OperationFailed) as err:
        h.turn()
    assert err.value.report["error"] == "deadline"
    h.fault = lambda *args: None
    (leftover,) = h.out.iterdir()
    if attempt == "limit":
        with pytest.raises(operations.OperationFailed):
            h.turn()
        assert len(h.mutations) == 1
    if attempt == "change":
        h.until("publish")
        leftover.write_bytes(b"changed")
        with pytest.raises(operations.OperationFailed):
            h.turn()
        assert not h.target.exists()
        return
    if attempt == "retry":
        done = h.until("complete")
        assert len(h.mutations) == 2 and h.target.read_bytes() == h.output
        observed = done["evidence"]["verify"]
    else:
        observed = h.turn("cancel")["evidence"]["cancel"]
        assert observed["private_staging_retained"] and not h.target.exists()
    assert observed["private_partials"]["files"] == 1
    assert observed["private_partials"]["bytes"] == len(h.output)
    assert leftover.read_bytes() == h.output


def test_mutation_after_planning_stops_controller_before_next_dispatch(case):
    h = case

    def mutation(phase, name, report):
        if name == "verify":
            h.archive_keyring.write_text("{}")

    h.fault = mutation
    with pytest.raises(operations.OperationFailed):
        h.turn()
    assert len(h.calls) == 1 and not h.mutations


@pytest.mark.parametrize(
    "fault", ["extra", "scope", "backend", "operation", "missing_pin", "overlap"]
)
def test_explicit_closed_plan(case, fault):
    h = case
    if fault == "extra":
        h.spec["key_material"] = "not accepted"
    elif fault == "scope":
        h.spec["scope"] = "managed_table"
    elif fault == "backend":
        h.plan["backend"] = "hot_standby"
    elif fault == "operation":
        h.plan["operation"] = "recover"
    elif fault == "missing_pin":
        del h.spec["antfly_sha256"]
    else:
        h.spec["destination"] = str(h.slot.parent / "nested.afe")
    with pytest.raises(ValueError):
        h.turn("plan")
    assert not h.calls and not h.slot.exists()


def test_command_reader_bounds_output_and_time(tmp_path):
    def read(script, seconds=5):
        ctx = SimpleNamespace(
            check=lambda: None,
            memory_bytes=4 * 1024**2,
            deadline=time.monotonic() + seconds,
        )
        return archive._native(
            ctx, [sys.executable, "-I", "-c", script, "backup", "verify"], tmp_path
        )

    assert read("print('{\"ok\":true}')") == {"ok": True}
    with pytest.raises(ValueError, match="memory budget"):
        read('print("x"*200000)')
    with pytest.raises(ValueError):
        read('print(\'{"v":1,"v":2}\')')
    with pytest.raises(TimeoutError):
        read("import time; time.sleep(3)", seconds=0.2)


def _leave_interrupted_link(h, scenario="linked"):
    h.until("execute")

    def cut(phase, action, stage):
        assert phase == "execute"
        if scenario == "corrupt":
            stage.write_bytes(b"different")
        alias = stage.with_name(stage.name + ".partial-" + "1a" * 16)
        if scenario == "unknown":
            alias = stage.with_name("unrelated")
        if scenario == "external":
            alias = h.out.parent / "elsewhere"
        if scenario == "extra_link":
            os.link(stage, h.out.parent / "third")
        h.alias = alias
        os.link(stage, alias)
        raise InterruptedError("unacknowledged link")

    h.fault = cut
    with pytest.raises(operations.OperationFailed, match="interrupted"):
        h.turn()
    h.fault = lambda *args: None


def test_archive_rechecks_link_cleanup_at_receipt_sync(case, monkeypatch):
    h = case
    _leave_interrupted_link(h)
    (candidate,) = h.mutations
    inode = candidate.stat().st_ino
    with monkeypatch.context() as patch:
        # A partial arriving under the released name is a distinct retained
        # file. A lost receipt cannot authorize repeating the unlink.
        after_receipt_sync(patch, "verify", lambda: _write(h.alias, b"new"))
        with pytest.raises(operations.OperationFailed) as failure:
            h.turn()
    pending = h.turn("status")
    assert pending == failure.value.report and pending["claimed"]
    assert pending["phase"] == "execute" and not pending["evidence"]
    assert not h.alias.samefile(candidate)
    done = h.until("complete")
    retained = done["evidence"]["verify"]["private_partials"]
    assert retained["files"] == 1 and retained["bytes"] == 3
    assert h.alias.read_bytes() == b"new" and len(h.mutations) == 1
    assert h.target.stat().st_ino == inode


@pytest.mark.parametrize(
    "scenario", ["linked", "cancel", "external", "unknown", "extra_link", "corrupt"]
)
def test_interrupted_native_link_can_only_finish_exact_verified_pair(case, scenario):
    h = case
    _leave_interrupted_link(h, scenario)
    (candidate,) = h.mutations
    before = candidate.stat()
    if scenario == "linked":
        h.until("complete")
        assert h.mutations == [candidate] and not h.alias.exists()
        assert h.target.stat().st_ino == before.st_ino and h.target.stat().st_nlink == 1
        return
    if scenario == "cancel":
        evidence = h.turn("cancel")["evidence"]["cancel"]
        assert evidence["interrupted_link"] and evidence["private_staging_retained"]
    else:
        with pytest.raises(operations.OperationFailed):
            h.turn()
    assert h.alias.is_file() and h.alias.samefile(candidate)
    assert candidate.stat().st_ino == before.st_ino and not h.target.exists()


@pytest.mark.parametrize("phase", ["execute", "publish"])
@pytest.mark.parametrize("failure", ["deadline", "interrupted", "rejected"])
def test_archive_rechecks_authority_after_last_file_probe(
    case, monkeypatch, phase, failure
):
    h = case
    if phase == "execute":
        _leave_interrupted_link(h)
    else:
        h.until("publish")
    (candidate,) = h.mutations
    inode = candidate.stat().st_ino
    observed = archive._file
    now = time.monotonic()
    stopped = False

    def check_current():
        if stopped and failure == "interrupted":
            raise InterruptedError("operator withdrew the request")

    def final_probe(path, **kwargs):
        nonlocal stopped
        token = observed(path, **kwargs)
        if phase == "publish":
            # Wait until the verified cut and the durable rename intent
            # both exist. The last directory scan can outlive the turn.
            if (
                path != candidate
                or operations._DISPATCH
                not in json.loads(h.slot.read_bytes())["state"]["data"]
            ):
                return token
        elif path != h.alias or h.calls[-1] != ("execute", "inspect", "successor"):
            return token
        if not stopped and failure == "rejected":
            h.successor_keyring.write_bytes(h.successor_keyring.read_bytes() + b"\n")
        stopped = True
        return token

    with monkeypatch.context() as patch:
        patch.setattr(archive, "_file", final_probe)
        patch.setattr(
            time,
            "monotonic",
            lambda: now + (6 if stopped and failure == "deadline" else 0),
        )
        with pytest.raises(operations.OperationFailed, match=failure) as failed:
            h.turn(check_current=check_current)
    assert stopped and failed.value.report["phase"] == phase
    assert failed.value.report["claimed"]
    assert not h.target.exists() and candidate.stat().st_ino == inode
    if phase == "execute":
        assert h.alias.samefile(candidate)
    if failure == "rejected":
        with pytest.raises(operations.OperationFailed, match="rejected"):
            h.turn()
        assert not h.target.exists()
        return
    assert h.turn("pause")["paused"] and h.turn("resume")["claimed"]
    done = h.until("complete")
    assert len(h.mutations) == 1 and h.target.stat().st_ino == inode
    assert done["evidence"]["retire"]["successor_only"]
    assert not done["evidence"]["retire"]["key_retirement_authorized"]


def test_archive_interrupted_cleanup_syncs_before_honoring_withdrawal(
    case, monkeypatch
):
    h = case
    _leave_interrupted_link(h)
    (candidate,) = h.mutations
    root = h.out.stat()
    flush = os.fsync
    synced = False

    def sync(fd):
        nonlocal synced
        flush(fd)
        if os.path.samestat(root, os.fstat(fd)) and not h.alias.exists():
            synced = True

    def stop_after_unlink():
        if not h.alias.exists():
            raise InterruptedError("withdrawn after unlink")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", sync)
        with pytest.raises(operations.OperationFailed, match="interrupted"):
            h.turn(check_current=stop_after_unlink)
    assert synced and candidate.stat().st_nlink == 1 and not h.target.exists()
    inode = candidate.stat().st_ino
    h.until("complete")
    assert h.mutations == [candidate] and h.target.stat().st_ino == inode


def test_writer_inherits_only_the_destination_lease(tmp_path):
    ctx = SimpleNamespace(
        check=lambda: None, memory_bytes=4 << 20, deadline=time.monotonic() + 5
    )
    lease = os.open(tmp_path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(lease, fcntl.LOCK_EX)
        check = (
            f"import os; assert os.fstat({lease}).st_ino == {tmp_path.stat().st_ino}"
        )
        archive._native(ctx, [sys.executable, "-I", "-c", check], tmp_path, lock=lease)
    finally:
        os.close(lease)


def test_runbook_uses_explicit_controller_scope(tmp_path):
    runbook = (
        Path(__file__).resolve().parents[1] / "docs/operations/encryption-archive.md"
    )
    plan = json.loads(runbook.read_text().split("```json", 1)[1].split("```", 1)[0])
    for action in ("rewrap", "rotate"):
        plan["operation"] = action
        slot = tmp_path / (plan["operation_id"] + ".json")
        adapter = encryption_operation.implementation(plan, slot)
        assert isinstance(adapter, archive.ArchiveAdapter)
        assert operations.describe(plan, adapter)["operation"] == action


@pytest.mark.parametrize("action", ["rewrap", "rekey"])
def test_archive_writer_deadline_charges_mount_and_final_admission(
    action, monkeypatch, tmp_path
):
    now = 10.0
    adapter = SimpleNamespace(spec={"antfly": "fixture"}, parent=tmp_path)
    ctx = SimpleNamespace(check=lambda: None, memory_bytes=4 << 20, deadline=20.0)

    def mount(path):
        nonlocal now
        assert path == tmp_path
        now = 15.0
        return {}

    def check():
        nonlocal now
        if now == 15.0:
            now = 16.0

    def spawn(command, **kwargs):
        assert command[4:] == ["backup", action, "--deadline-ms", "3750"]
        assert kwargs["pass_fds"] == (123,)
        raise InterruptedError("observed native writer")

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(archive, "scratch_environment", mount)
    monkeypatch.setattr(archive.subprocess, "Popen", spawn)
    with pytest.raises(InterruptedError, match="observed native writer"):
        archive.ArchiveAdapter._cli(adapter, ctx, check, action, lock=123)


def test_archive_writer_cannot_outlive_parent_deadline(tmp_path):
    # A child that ignores its cooperative timer is still bounded by the
    # parent. The helper must not append flags to a shared retry command.
    lease = os.open(tmp_path, os.O_DIRECTORY | os.O_RDONLY)
    command = [sys.executable, "-I", "-c", "import time; time.sleep(5)"]
    try:
        ctx = SimpleNamespace(
            check=lambda: None, memory_bytes=4 << 20, deadline=time.monotonic() + 0.2
        )
        with pytest.raises(TimeoutError, match="native command expired"):
            archive._native(ctx, command, tmp_path, lock=lease, before_writer=ctx.check)
        assert "--deadline-ms" not in command
    finally:
        os.close(lease)


def test_expired_mount_probe_cannot_dispatch(monkeypatch, tmp_path):
    expired = False

    def mount(path):
        nonlocal expired
        expired = True
        return {}

    def check():
        if expired:
            raise TimeoutError()

    monkeypatch.setattr(archive, "scratch_environment", mount)
    monkeypatch.setattr(
        archive.subprocess,
        "Popen",
        lambda *a, **kw: pytest.fail("late native dispatch"),
    )
    ctx = SimpleNamespace(check=check, memory_bytes=4 << 20)
    with pytest.raises(TimeoutError):
        archive._native(ctx, [], tmp_path)


def test_archive_writer_keeps_lease_until_report_completion(tmp_path):
    # A stop request during an admitted write must leave the writer to
    # finish. The controller will reconcile the private output on retry.
    completed = tmp_path / "complete"

    lease = os.open(tmp_path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        fcntl.flock(lease, fcntl.LOCK_EX)
        marker = tmp_path / "started"
        program = (
            "import os,pathlib,sys,time\n"
            "pathlib.Path(sys.argv[1]).touch()\n"
            "time.sleep(0.4)\n"
            f"assert os.fstat({lease}).st_ino == {tmp_path.stat().st_ino}\n"
            "pathlib.Path(sys.argv[2]).touch()"
        )

        def stop_after_dispatch():
            if marker.is_file():
                assert completed.is_file()
                raise InterruptedError("writer returned")

        ctx = SimpleNamespace(
            check=stop_after_dispatch,
            memory_bytes=4 << 20,
            deadline=time.monotonic() + 5,
        )
        with pytest.raises(InterruptedError, match="writer returned"):
            archive._native(
                ctx,
                [sys.executable, "-I", "-c", program, marker, completed],
                tmp_path,
                lock=lease,
            )
    finally:
        os.close(lease)
    assert completed.is_file()


def test_archive_report_size_limit_is_stricter_than_native_default(tmp_path):
    ctx = SimpleNamespace(
        check=lambda: None, memory_bytes=1 << 30, deadline=time.monotonic() + 5
    )
    with pytest.raises(ValueError, match="exceeds memory budget"):
        archive._native(
            ctx, [sys.executable, "-I", "-c", "print('0' + ' ' * (1 << 20))"], tmp_path
        )
