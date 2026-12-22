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

"""Opt-in SDK recovery across independent encrypted backup and data volumes."""

import json
import os
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
from directory_primary_encryption import write_keyring
from embedded_archive_restore import restore_directory
from lite_backup_encryption import archive_sha256, index_term
from vector_fixture import vector_value

HERE = Path(__file__).resolve().parent


def test_restore_directory_is_exclusive_and_private(tmp_path):
    dest = tmp_path / "data"
    with restore_directory(tmp_path, dest) as work:
        assert not work.stat().st_mode & 0o077
        (work / "target.aflite").write_bytes(b"prior trial")
    with pytest.raises(FileExistsError), restore_directory(tmp_path, dest):
        pytest.fail("reused a previous trial")
    assert (dest / "target.aflite").read_bytes() == b"prior trial"
    with restore_directory(tmp_path, None) as ephemeral:
        assert ephemeral.is_dir()
    assert not ephemeral.exists()


def check_encrypted_bytes(path, *markers):
    markers = markers or (index_term(0).encode(),)
    overlap = max(map(len, markers)) - 1
    with path.open("rb") as stream:
        tail = b""
        while chunk := stream.read(1024 * 1024):
            window = tail + chunk
            assert all(marker not in window for marker in markers), path
            tail = window[-overlap:]


def recovery_peak(restore, remounted):
    """Validate the independent process counters before applying a per-trial cap."""
    peaks = []
    for report, phases in (
        (
            restore,
            (
                "peak_through_import_bytes",
                "peak_rss_bytes",
                "peak_through_search_bytes",
                "peak_through_verification_bytes",
            ),
        ),
        (
            remounted,
            (
                "peak_through_search_bytes",
                "peak_through_verification_bytes",
                "peak_rss_bytes",
            ),
        ),
    ):
        previous = 0
        for phase in phases:
            value = report.get(phase)
            if type(value) is not int or value <= 0 or value < previous:
                raise ValueError(f"invalid recovery memory counter {phase}")
            previous = value
        peaks.append(previous)
    return max(peaks)


@pytest.mark.parametrize("cold_peak", [8, 12])
def test_recovery_peak_includes_verification_in_each_process(cold_peak):
    restore = {
        "peak_through_import_bytes": 4,
        "peak_rss_bytes": 5,
        "peak_through_search_bytes": 6,
        "peak_through_verification_bytes": 10,
    }
    reader = {
        "peak_through_search_bytes": 7,
        "peak_through_verification_bytes": cold_peak,
        "peak_rss_bytes": cold_peak,
    }
    assert recovery_peak(restore, reader) == max(10, cold_peak)
    for report in (restore, reader):
        for phase, value in report.items():
            for invalid in (None, True, 0, -1):
                report[phase] = invalid
                with pytest.raises(ValueError, match=phase):
                    recovery_peak(restore, reader)
            report[phase] = value
    reader["peak_rss_bytes"] -= 1
    with pytest.raises(ValueError, match="peak_rss_bytes"):
        recovery_peak(restore, reader)


def test_indexed_archive_across_volume_remounts(monkeypatch):
    monkeypatch.syspath_prepend(str(HERE.parents[1] / "zig/e2e/antfly"))
    from encrypted_volumes import encrypted_disk, volume_skip_reason

    if reason := volume_skip_reason():
        pytest.skip(reason)
    import antfly_embedded as af

    library = Path(os.environ["ANTFLY_LIBRARY"]).resolve(strict=True)
    library_digest = archive_sha256(library)
    rows = int(os.environ.get("ANTFLY_RESTORE_ROWS", "4096"))
    mixed = os.environ.get("ANTFLY_RESTORE_MIXED_INDEXES") == "1"
    searches = min(rows, 128 if mixed else 512)
    trials = int(os.environ.get("ANTFLY_RESTORE_TRIALS", "1"))
    limit = os.environ.get("ANTFLY_RECOVERY_MAX_PEAK_RSS_BYTES")
    limit = int(limit) if limit is not None else None
    assert limit is None or limit > 0
    assert rows >= 2 and trials >= 1

    def run(tmp, *args):
        result = subprocess.run(
            [sys.executable, HERE / "embedded_archive_restore.py", *args],
            env={**os.environ, "TMPDIR": str(tmp), "TEMP": str(tmp), "TMP": str(tmp)},
            stdout=subprocess.PIPE,
            text=True,
            check=True,
        )
        return json.loads(result.stdout)

    with (
        encrypted_disk("afe-backup") as (backup, backup_offline),
        encrypted_disk("afe-data") as (data, data_offline),
    ):
        assert backup.stat().st_dev != data.stat().st_dev
        fixture = backup / "fixture"
        exported = run(
            backup,
            "prepare",
            fixture,
            "--encrypted-source",
            "--rows",
            str(rows),
            "--value-bytes",
            "2048",
            "--index-searches",
            str(searches),
            *(("--vector-dimensions", "128", "--graph") if mixed else ()),
        )
        info = json.loads((fixture / "fixture.json").read_text())
        assert info["rows"] == rows and info["index_searches"] == searches
        archive = fixture / "backup.afe"
        # The default recovery key must never be consulted during this drill.
        (fixture / "restore-key.json").unlink()
        digest = archive_sha256(archive)
        assert exported["archive_bytes"] == archive.stat().st_size
        with backup_offline():
            assert not archive.exists()
        assert archive_sha256(archive) == digest
        markers = [index_term(0).encode()]
        if mixed:
            assert info["graph"] and info["vector_dimensions"] == 128
            markers.append(struct.pack("<128f", *vector_value("profiles", 0, 128)))
        check_encrypted_bytes(archive, *markers)
        for trial in range(trials):
            with tempfile.TemporaryDirectory(dir=data) as tmp:
                root = Path(tmp)
                destination = root / "restored"
                metadata = root / "fixture.json"
                metadata.write_text(json.dumps(info))
                recovery = write_keyring(root / "recovery.json", "destination")
                wrong = write_keyring(root / "wrong.json", "destination")
                report = run(
                    root,
                    "restore",
                    fixture,
                    "--profile",
                    "--source-sha256",
                    digest,
                    "--file-keyring",
                    recovery,
                    "--destination-dir",
                    destination,
                )
                assert report["verified_source_sha256"] == digest
                target = destination / "target.aflite"
                assert target.stat().st_dev == data.stat().st_dev
                assert archive_sha256(archive) == digest
                with backup_offline():
                    with data_offline():
                        assert not target.exists()
                    assert not archive.exists()
                    assert target.stat().st_size == report["restored_file_bytes"]
                    with pytest.raises(
                        af.InvalidArgumentError, match="LiteFileKeyRequired"
                    ):
                        af.open_readonly(target)
                    with pytest.raises(
                        af.InvalidArgumentError, match="InvalidLiteFileCredentials"
                    ):
                        af.open_readonly(target, file_keyring=wrong)
                    # A new interpreter has no connection cache and its peak RSS
                    # excludes generation construction and the restore worker.
                    reopened = run(
                        root,
                        "reopen",
                        target,
                        "--fixture",
                        metadata,
                        "--file-keyring",
                        recovery,
                    )
                    assert reopened["segments"] == report["segments"]
                    assert reopened["search"]["queries_per_batch"] == searches
                    if mixed:
                        for result in (report, reopened):
                            assert result["graph_verified"] == {
                                "incoming": rows,
                                "outgoing": rows,
                            }
                            for name in ("profiles", "terms"):
                                assert (
                                    result[name + "_search"]["queries_per_batch"]
                                    == searches
                                )
                    peak = recovery_peak(report, reopened)
                    check_encrypted_bytes(target, *markers)
                assert archive_sha256(archive) == digest
                if trial == 0:
                    # Run separately from the measured restore. A well-formed
                    # but incorrect pin must leave the destination untouched.
                    rejected = root / "rejected.aflite"
                    bad_pin = f"{int(digest, 16) ^ 1:064x}"
                    with af.create(rejected, file_keyring=wrong) as db:
                        initial = archive_sha256(rejected)
                        with pytest.raises(
                            af.InvalidArgumentError, match="expected SHA-256"
                        ):
                            db.import_encrypted_file(
                                archive,
                                keyring=fixture / "archive-key.json",
                                staging_dir=root,
                                source_sha256=bad_pin,
                            )
                        assert archive_sha256(rejected) == initial
                        assert db.list_tables() == ["default"]
                    assert archive_sha256(archive) == digest
                assert archive_sha256(library) == library_digest
                print(
                    json.dumps(
                        {
                            "trial": trial,
                            "recovery_peak_rss_bytes": peak,
                            "recovery_limit_bytes": limit,
                            "library_sha256": library_digest,
                            "archive_sha256": digest,
                            "export": exported,
                            "restore": report,
                            "remounted": reopened,
                        }
                    )
                )
                if limit is not None:
                    assert peak <= limit, f"trial {trial} exceeded recovery RSS limit"


def reject_directory_open(root, keyring, owner):
    """Open with exactly one unavailable or mismatched recovery credential."""
    import antfly_embedded as af

    options = {"mode": af.OpenMode.READONLY, "storage": af.Storage.DIRECTORY}
    if keyring is not None:
        options.update(directory_keyring=keyring, directory_owner=owner)
    try:
        db = af.open(root / "db", **options)
    except af.errors.InvalidArgumentError as exc:
        expected = (
            "LsmDirectoryKeyRequired"
            if keyring is None
            else "InvalidDirectoryCredentials"
        )
        if expected not in exc.message:
            raise
        return
    db.close()
    raise AssertionError("read-only open accepted an unauthorized directory credential")


def test_directory_secondary_indexes_after_rotation_and_volume_remount(monkeypatch):
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor
    from types import SimpleNamespace

    from directory_primary_encryption import (
        fixture_value,
        inventory,
        isolated_worker,
        recovery_metrics,
        rewrap,
        storage_options,
    )

    monkeypatch.syspath_prepend(str(HERE.parents[1] / "zig/e2e/antfly"))
    from encrypted_volumes import encrypted_disk, volume_skip_reason

    if reason := volume_skip_reason():
        pytest.skip(reason)
    binary = Path(os.environ["ANTFLY_BIN"]).resolve(strict=True)
    library = Path(os.environ["ANTFLY_LIBRARY"]).resolve(strict=True)
    pins = {path: archive_sha256(path) for path in (binary, library)}
    args = SimpleNamespace(
        rows=1025,
        value_bytes=512,
        lookups=128,
        searches=128,
        repeat_reads=0,
        secondary_searches=128,
        vector_dimensions=128,
    )

    def fresh_process(operation, *params):
        with ProcessPoolExecutor(
            max_workers=1, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            return pool.submit(operation, *params).result()

    with encrypted_disk("directory-secondary") as (volume, offline):
        root = volume / "trial"
        root.mkdir(mode=0o700)
        monkeypatch.setenv("TMPDIR", str(root))
        fresh_process(isolated_worker, root, True, args, "build")
        db = root / "db"
        assert db.stat().st_dev == volume.stat().st_dev
        before = fresh_process(isolated_worker, root, True, args, "read")
        markers = (
            fixture_value(0, args.value_bytes).encode(),
            b"uniquesearchterm000000",
            b"key-00000",
            struct.pack("<128f", *vector_value("profiles", 0, args.vector_dimensions)),
        )
        for path in db.rglob("*"):
            if path.is_file():
                check_encrypted_bytes(path, *markers)
        owner = storage_options(root, True, create=False)["directory_owner"]
        # Keep a link to the actual writer key only for the negative check.
        stale = root / "retired.json"
        os.link(root / "writer.json", stale)
        try:
            rewrap(root, binary)
            assert not (root / "writer.json").exists()
            sealed = inventory(db)
            fresh_process(reject_directory_open, root, stale, owner)
            assert inventory(db) == sealed
        finally:
            stale.unlink()
        with offline():
            assert not db.exists()
        fresh_process(reject_directory_open, root, None, None)
        fresh_process(
            reject_directory_open, root, root / "recovery.json", owner + "-other"
        )
        wrong = write_keyring(root / "wrong.json", "recovery")
        try:
            fresh_process(reject_directory_open, root, wrong, owner)
        finally:
            wrong.unlink()
        assert inventory(db) == sealed
        after = fresh_process(isolated_worker, root, True, args, "recovery")
        recovery_metrics(before, after)
        for name in ("profiles", "terms", "incoming", "outgoing"):
            for stage in ("first", "repeat"):
                assert before[f"{stage}_{name}_ms"] > 0
                assert after[f"{stage}_{name}_ms"] > 0
        assert inventory(db) == sealed
    for path, digest in pins.items():
        assert archive_sha256(path) == digest
