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

import os
import sys
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import embedded_archive_export as bench
from embedded_archive_export import MODES, check_archive, compare


@pytest.fixture
def library(tmp_path, monkeypatch):
    path = tmp_path / "libantfly"
    path.write_bytes(b"synthetic library")
    monkeypatch.setenv("ANTFLY_LIBRARY", str(path))
    return path


@pytest.mark.parametrize("mode", MODES)
def test_restore_requires_same_encrypted_destination(
    tmp_path, monkeypatch, library, mode
):
    monkeypatch.setenv("ANTFLY_BACKUP_WRITE_CIPHER", "aes256-gcm")
    db = Mock()
    lib = SimpleNamespace(
        _name=library, antfly_db_backup_file=True, antfly_db_import_backup_file=True
    )
    sdk = SimpleNamespace(
        _ffi=SimpleNamespace(get_lib=lambda: lib),
        create=Mock(return_value=nullcontext(db)),
    )
    monkeypatch.setitem(sys.modules, "antfly_embedded", sdk)
    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded._database",
        SimpleNamespace(_write_new_archive=Mock()),
    )
    archive = tmp_path / ("file.afe" if mode in bench.VERSIONS else "file.afb")
    archive.write_bytes(b"synthetic archive")
    bench.measure(tmp_path, archive, mode, "restore")
    sdk.create.assert_called_once_with(
        tmp_path / "restored.aflite", file_keyring=tmp_path / "destination"
    )
    if mode in bench.VERSIONS:
        db.import_encrypted_file.assert_called_once_with(
            archive, keyring=tmp_path / "archive"
        )
        db.import_backup_file.assert_not_called()
    else:
        db.import_backup_file.assert_called_once_with(archive)
        db.import_encrypted_file.assert_not_called()
    del lib.antfly_db_import_backup_file
    with pytest.raises(ValueError, match="streaming AFB import"):
        bench.measure(tmp_path, archive, mode, "restore")
    assert sdk.create.call_count == 1


def test_verify_checks_values_and_independent_destination_key(tmp_path, monkeypatch):
    db = Mock()
    db.lookup.side_effect = lambda key: bench.document(int(key), 16)
    db.check.return_value = {"valid": True}
    sdk = SimpleNamespace(open_readonly=Mock(return_value=nullcontext(db)))
    monkeypatch.setitem(sys.modules, "antfly_embedded", sdk)
    denials = Mock(return_value={"checked": True})
    monkeypatch.setattr(bench, "verify_destination_keys", denials)
    assert bench.verify(tmp_path, tmp_path, 4, 16) == {"checked": True}
    target = tmp_path / "restored.aflite"
    sdk.open_readonly.assert_called_once_with(
        target, file_keyring=tmp_path / "destination"
    )
    denials.assert_called_once_with(target, tmp_path / "archive")
    db.lookup.side_effect = lambda key: bench.document(min(int(key), 2), 16)
    with pytest.raises(ValueError, match="row 3 differs"):
        bench.verify(tmp_path, tmp_path, 4, 16)


@pytest.mark.parametrize(
    "changed", [None, "source.aflite", "destination", "library", "output"]
)
def test_pinned_comparison_and_worst_peaks(tmp_path, monkeypatch, library, changed):
    restores = 0

    def worker(fn, root, *args):
        nonlocal restores
        if fn == bench.seed:
            for name in ("source.aflite", "source", "archive", "destination"):
                (root / name).write_bytes(b"seed")
        elif fn == bench.measure:
            archive, mode, op = args
            if op == "export":
                header = b"ANTFLYE\n\x02\0" if mode in bench.VERSIONS else b"AFB"
                archive.write_bytes(header)
            else:
                (archive.parent / "restored.aflite").write_bytes(b"restored")
                restores += 1
                if changed and changed != "output":
                    path = library if changed == "library" else root / changed
                    path.write_bytes(b"changed")
            return {"peak_rss_bytes": 100 + restores, "seconds": 2.0}
        else:
            assert fn == bench.verify
            if changed == "output":
                (args[0] / "restored.aflite").write_bytes(b"changed")

    monkeypatch.setattr(bench, "isolated", worker)
    if changed:
        with pytest.raises(ValueError, match="changed during comparison"):
            compare(tmp_path, 3, 1024, 2)
        return
    report = compare(tmp_path, 3, 1024, 2)
    assert report["encrypted_source_and_destination"] is True
    assert report["worst_peak_rss_bytes"]["stream"] == {"export": 105, "restore": 106}
    assert report["medians"]["stream"]["restore"]["peak_rss_bytes"] == 103.5
    assert [s["trial"] for s in report["samples"]] == [1, 1, 1, 2, 2, 2]
    assert report["verified_values_per_output"] == report["rows"] == 3
    assert report["hex_payload_bytes_per_row"] == 2 * report["raw_value_bytes_per_row"]
    for sample in report["samples"]:
        is_plain = sample["mode"] not in bench.VERSIONS
        assert len(sample["archive_sha256"]) == 64
        assert (sample["archive_sha256"] == report["afb_sha256"]) == is_plain
        costs = report["archive_operation_costs"][sample["mode"]]
        for operation in ("export", "restore"):
            assert costs[operation]["raw_value_mib_per_second"] == 3 / 2048
            assert costs[operation]["rows_per_second"] == 1.5
            assert costs[operation]["archive_mib_per_second"] == (
                sample["archive_bytes"] / (2 * 1024**2)
            )


def test_refuse_divergent_exports(tmp_path):
    archive = tmp_path / "test.afb"
    archive.write_bytes(b"one")
    expected = check_archive(archive, "buffered", None)
    archive.write_bytes(b"two")
    with pytest.raises(ValueError, match="archives differ"):
        check_archive(archive, "stream", expected)


@pytest.mark.parametrize(
    "header", [b"ANTFLYE\n\x02", b"ANTFLYE\n\x01\0", b"ANTFLYB\n\x02\0"]
)
def test_refuse_wrong_cipher_or_truncated_header(tmp_path, header):
    archive = tmp_path / "test.afe"
    archive.write_bytes(header)
    with pytest.raises(ValueError, match="unexpected"):
        check_archive(archive, "aes256-gcm", None)


@pytest.mark.skipif(not os.getenv("ANTFLY_LIBRARY"), reason="requires embedded library")
def test_native_round_trip(tmp_path):
    report = compare(tmp_path, 3, 1024, 2)
    assert report["encrypted_source_and_destination"] is True
    assert all(
        s["destination_key_denials"]
        == {
            "without_key": "LiteFileKeyRequired",
            "archive_key": "InvalidLiteFileCredentials",
        }
        for s in report["samples"]
    )
    assert [s["mode"] for s in report["samples"]] == [*MODES, *reversed(MODES)]
    assert len(report["afb_sha256"]) == 64
    for mode in MODES:
        assert report["medians"][mode]["restore"]["destination_bytes"] > 0
        for operation in ("export", "restore"):
            metrics = report["medians"][mode][operation]
            assert metrics["peak_rss_bytes"] > 0
            assert report["worst_peak_rss_bytes"][mode][operation] == max(
                s[operation]["peak_rss_bytes"]
                for s in report["samples"]
                if s["mode"] == mode
            )
            assert metrics["archive_bytes_per_second"] > 0
            assert metrics["seconds"] > 0
