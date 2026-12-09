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

"""Retention checks must describe the same file before and after a native scan."""

import hashlib
import json
import os
import subprocess
from types import SimpleNamespace

import pytest
import verify_retained_backup_keys as retention


@pytest.mark.parametrize("fmt", ["directory_key", "afe", "aflite"])
def test_native_result_cannot_certify_a_replaced_file(tmp_path, monkeypatch, fmt):
    source = tmp_path / "copy"
    source.write_bytes(b"original")
    replacement = tmp_path / "replacement"
    replacement.write_bytes(source.read_bytes())
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    common = {"wrapping_key_id": "new-key"}
    object_id = "ab" * 16
    reports = {
        "directory_key": {
            "format": fmt,
            "store_id": object_id,
            "sha256": digest,
            **common,
        },
        "afe": {"format": fmt, "stream_id": object_id, "sha256": digest, **common},
        "aflite": {
            "completeness": {"scan_complete": True},
            "source": {
                "format": "lite",
                "sha256": digest,
                "file_protection": {"file_id": object_id, **common},
            },
        },
    }

    def native_scan(command, **kwargs):
        if replacement.exists():
            os.replace(replacement, source)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(reports[fmt]))

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    args = SimpleNamespace(
        inventory=tmp_path / "inventory.json",
        retiring_keys={"old-key"},
        antfly="antfly",
        file_keyring="file",
        archive_keyring="archive",
        directory_keyring="directory",
        staging_dir=tmp_path,
        max_input_bytes=None,
        max_expanded_bytes=None,
        timeout=1,
    )
    copy = {
        "ref": "copy:1",
        "format": fmt,
        "path": source.name,
        "owner": "directory-owner",
        "sha256": digest,
    }
    assert retention.verify(copy, args, {}) == {
        "status": "unverified",
        "reason": "source_changed",
    }
    assert retention.verify(copy, args, {})["status"] == "verified_other_key"


def test_multiple_retiring_ids_are_checked_against_one_inventory(
    tmp_path, monkeypatch, capsys
):
    source = tmp_path / "copy.afe"
    source.write_bytes(b"retained data")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    manifest = tmp_path / "retention.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": "copy:1",
                        "format": "afe",
                        "path": source.name,
                        "sha256": digest,
                    }
                ],
            }
        )
    )
    calls = []

    def native_scan(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                {
                    "format": "afe",
                    "sha256": digest,
                    "stream_id": "ab" * 16,
                    "wrapping_key_id": "alias-used-by-copy",
                }
            ),
        )

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    common = [str(manifest), "--archive-keyring", "recovery.json"]
    assert retention.main([*common, "--retiring-key", "primary-id"]) == 0
    single = json.loads(capsys.readouterr().out)
    assert single["retiring_key"] == "primary-id"
    assert "retiring_keys" not in single

    assert (
        retention.main(
            [
                *common,
                "--retiring-key",
                "primary-id",
                "--retiring-key",
                "alias-used-by-copy",
            ]
        )
        == 1
    )
    multiple = json.loads(capsys.readouterr().out)
    assert multiple["inventory_sha256"] == single["inventory_sha256"]
    assert multiple["retiring_keys"] == ["primary-id", "alias-used-by-copy"]
    assert multiple["copies"][0]["status"] == "requires_key"
    assert len(calls) == 2


def test_inventory_rechecks_previous_copies_at_end(tmp_path, monkeypatch, capsys):
    first = tmp_path / "first.afe"
    second = tmp_path / "second.afe"
    replacement = tmp_path / "replacement"
    for path in (first, second, replacement):
        path.write_bytes(b"immutable version")
    digest = hashlib.sha256(first.read_bytes()).hexdigest()
    manifest = tmp_path / "retention.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "copies": [
                    {
                        "ref": source.stem,
                        "format": "afe",
                        "path": source.name,
                        "sha256": digest,
                    }
                    for source in (first, second)
                ],
            }
        )
    )

    def native_scan(command, **kwargs):
        path = command[command.index("--input") + 1]
        if path == second:
            os.replace(replacement, first)
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                {
                    "format": "afe",
                    "sha256": digest,
                    "stream_id": "ab" * 16,
                    "wrapping_key_id": "other-key" if path == first else "retiring-key",
                }
            ),
        )

    monkeypatch.setattr(retention.subprocess, "run", native_scan)
    assert (
        retention.main(
            [
                str(manifest),
                "--archive-keyring",
                "recovery.json",
                "--retiring-key",
                "retiring-key",
            ]
        )
        == 2
    )
    report = json.loads(capsys.readouterr().out)
    replaced, retained = report["copies"]
    assert replaced == {
        "ref": "first",
        "format": "afe",
        "expected_sha256": digest,
        "status": "unverified",
        "reason": "source_changed",
    }
    assert retained["status"] == "requires_key"
    assert retained["wrapping_key_id"] == "retiring-key"
