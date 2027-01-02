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

"""Cold Lite recovery and archive rekey in the caller's private encrypted scratch."""

import json
import secrets
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

from . import drills
from .archives import (
    PLAIN_AFE_PAYLOADS,
    lite_probe_digest,
    require_restore_envelope,
    valid_archive_size,
    valid_lite_restore,
)
from .authority import digest_pinned, open_pinned
from .evidence import VerificationError, bounded_recovery_chunks, remaining_seconds
from .generations import current_generations, path_absent, scratch_identity

_REJECTIONS = {
    "wrong_rekey_pin": "BackupArtifactIntegrityMismatch",
    "unsupported_rekey_cipher": "UnsupportedBackupEncryption",
    "old_key_on_successor": "Unavailable",
    "new_key_on_original": "Unavailable",
    "torn_successor": "EndOfStream",
    "stale_restore_pin": "SourceFileChanged",
    "archive_key_on_destination": "Unavailable",
    "no_destination_key": "LiteFileKeyRequired",
}


def verify(report: dict) -> None:
    """Validate the archive generations, cold file and exact rejection controls."""
    drills.require_fields(
        report,
        {
            "original_archive",
            "archive",
            "payload_bytes",
            "restored_sha256",
            "document_sha256",
            "lite_restore",
            "rejections",
            "rekey_to_verified_archive_seconds",
            "rekey_to_verified_restore_seconds",
        },
    )
    first = report["rekey_to_verified_archive_seconds"]
    cold = report["rekey_to_verified_restore_seconds"]
    if (
        type(first) not in (int, float)
        or type(cold) not in (int, float)
        or not 0 < first < cold < float("inf")
        or report["rejections"] != _REJECTIONS
    ):
        raise ValueError("invalid Lite recovery controls or timings")

    original, successor = report["original_archive"], report["archive"]
    _verify_rekey(original, successor, report["payload_bytes"])
    restore = report["lite_restore"]
    expected = lite_probe_digest("record", report["document_sha256"])
    if not valid_lite_restore(restore, expected):
        raise ValueError("missing cold Lite scan or document probe")
    scan = restore["file_protection"]
    require_restore_envelope(scan, "aflite", required=True)
    if (
        scan["documents"] != 1
        or scan["wrapping_key_id"] != "destination"
        or scan["sha256"] != report["restored_sha256"]
        or scan["sha256"] in (original["sha256"], successor["sha256"])
    ):
        raise ValueError("cold scan differs from published Lite destination")


def _verify_rekey(original, successor, payload):
    if not valid_archive_size(payload):
        raise ValueError("invalid Lite payload size")
    for stream, key in ((original, "original"), (successor, "replacement")):
        require_restore_envelope(stream, "afe", required=True)
        if (
            stream["wrapping_key_id"] != key
            or not isinstance(stream["payload_format"], str)
            or stream["payload_format"] not in PLAIN_AFE_PAYLOADS
            or stream["cipher"] != "aes256-gcm"
            or not valid_archive_size(stream["size_bytes"])
            or payload >= stream["size_bytes"]
        ):
            raise ValueError("invalid Lite archive")
    if (
        original["stream_id"] == successor["stream_id"]
        or original["sha256"] == successor["sha256"]
        or original["payload_format"] != successor["payload_format"]
    ):
        raise ValueError("expected a freshly encrypted stream of the same format")


def _write_private(directory, data):
    with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as out:
        json.dump(data, out)
        return Path(out.name)


def _pin(path):
    return drills.private_download(path, path.lstat().st_size)


def _tear(source, destination, deadline):
    with open_pinned([source]) as (stream, size), destination.open("xb") as out:
        for block in bounded_recovery_chunks(stream, size, deadline):
            out.write(block)
        out.truncate(size - 1)


def exercise(binary: Path, workspace: Path) -> dict:
    """Use a new CLI process for each operation, including the final cold scan."""
    root = scratch_identity(workspace, private=True)
    if any(workspace.iterdir()):
        raise ValueError("expected empty recovery scratch")
    args = SimpleNamespace(antfly=binary, timeout_seconds=900)
    args.deadline = drills.recovery_deadline(args)
    observed = [root, *drills.pin_recovery_cli(args)]
    with tempfile.TemporaryDirectory(dir=workspace) as directory:
        report = _exercise(args, Path(directory).absolute(), observed)
        verify(report)
    if not current_generations([root, *args.cli_pins]):
        raise VerificationError("Lite scratch or executable changed during cleanup")
    remaining_seconds(args.deadline)
    return report


def _exercise(args, work, observed):
    cli = drills.recovery_cli(args, work, observed)
    rejections = {}

    def ring(name):
        key = {"id": name, "key": secrets.token_hex(32)}
        path = _write_private(work, {"active": name, "keys": [key]})
        observed.append(_pin(path))
        return path

    def retire(path):
        observed.remove(_pin(path))
        path.unlink()
        observed.append((path, None))

    def run(*command):
        if cli(*command).returncode:
            raise VerificationError("Lite recovery command failed")

    def denied(control, *command, unpublished=None):
        result = cli(*command)
        if result.returncode != 1:
            raise VerificationError("expected a Lite recovery rejection")
        reason = _REJECTIONS[control]
        drills.verify_denial_diagnostic(
            result.stdout,
            result.stderr,
            "lite" if command[0] == "lite" else "cli",
            reason,
        )
        if unpublished is not None and not path_absent(unpublished):
            raise VerificationError("failed operation published a destination")
        rejections[control] = reason

    def authenticate(path, key):
        pin = _pin(path)
        observed.append(pin)
        digest = digest_pinned([pin], deadline=args.deadline)
        raw = drills.verify_recovery_archive(cli, path, key, pin[1][2], digest)
        return drills.lite_archive_evidence(raw), raw["payload_bytes"]

    original, rotated = work / "original.afe", work / "replacement.afe"
    old = ring("original")
    args.document_key = "record"
    document = {"value": secrets.token_hex(32)}
    args.document_sha256 = drills.document_digest(document)
    writer = ring("writer")
    with tempfile.TemporaryDirectory(dir=work) as source:
        db = Path(source) / "source.aflite"
        batch = _write_private(source, {"inserts": {args.document_key: document}})
        lite = ("lite", "--file-keyring", writer)
        run(*lite, "init", db)
        run(*lite, "batch", db, "--file", batch)
        run(*lite, "backup", db, "--out", original, "--keyring", old)
        before, payload = authenticate(original, old)
    retire(writer)

    new = ring("replacement")
    rekey = (
        "--no-agent",
        "backup",
        "rekey",
        "--input",
        original,
        "--out",
        rotated,
        "--keyring",
        old,
        "--new-keyring",
        new,
        "--source-sha256",
    )
    denied("wrong_rekey_pin", *rekey, "0" * 64, unpublished=rotated)
    denied(
        "unsupported_rekey_cipher",
        *rekey,
        before["sha256"],
        "--cipher",
        "unsupported",
        unpublished=rotated,
    )
    started = time.monotonic()
    run(*rekey, before["sha256"])
    after, rotated_payload = authenticate(rotated, new)
    if rotated_payload != payload or not valid_archive_size(rotated_payload):
        raise VerificationError("rekey changed the archive payload size")
    _verify_rekey(before, after, payload)
    elapsed = time.monotonic() - started
    denied(
        "old_key_on_successor",
        "--no-agent",
        "backup",
        "verify",
        "--input",
        rotated,
        "--keyring",
        old,
    )
    retire(old)
    if authenticate(rotated, new) != (after, payload):
        raise VerificationError("replacement archive changed after key retirement")

    args.file_keyring = ring("destination")
    target = work / "recovered.aflite"
    staging = work / "staging"
    staging.mkdir(mode=0o700)
    observed.append(scratch_identity(staging, private=True))
    torn = work / "torn.afe"
    _tear(_pin(rotated), torn, args.deadline)
    observed.append(_pin(torn))
    dest = ("lite", "--file-keyring", args.file_keyring)
    output = ("--out", target, "--keyring", new, "--staging-dir", staging)
    for control, source_file, flags in (
        ("new_key_on_original", original, ()),
        ("torn_successor", torn, ()),
        ("stale_restore_pin", rotated, ("--source-sha256", before["sha256"])),
    ):
        denied(
            control, *dest, "restore", source_file, *output, *flags, unpublished=target
        )
        if any(staging.iterdir()):
            raise VerificationError("failed Lite restore left staged content")
    run(*dest, "restore", rotated, *output, "--source-sha256", after["sha256"])
    published = _pin(target)
    observed.append(published)
    args.archive_size = published[1][2]
    args.archive_sha256 = digest_pinned([published], deadline=args.deadline)
    if any(staging.iterdir()):
        raise VerificationError("Lite restore left staged content")
    denied(
        "archive_key_on_destination", "lite", "--file-keyring", new, "status", target
    )
    retire(new)

    # The local snapshot verifier copies the published generation to an
    # independent directory and requires a key denial, cold lookup and full scan.
    with tempfile.TemporaryDirectory(dir=work) as reader:
        reader_pin = scratch_identity(reader, private=True)
        proof = drills.restore_snapshot(
            args, [published], Path(reader), (*observed, reader_pin)
        )
    rejections["no_destination_key"] = _REJECTIONS["no_destination_key"]
    if not current_generations(observed):
        raise VerificationError("Lite recovery inputs changed after publication")
    return {
        "original_archive": before,
        "archive": after,
        "payload_bytes": payload,
        "restored_sha256": args.archive_sha256,
        "document_sha256": args.document_sha256,
        "lite_restore": proof["lite_restore"],
        "rejections": rejections,
        "rekey_to_verified_archive_seconds": elapsed,
        "rekey_to_verified_restore_seconds": time.monotonic() - started,
    }
