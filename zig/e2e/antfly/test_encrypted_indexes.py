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

"""Authenticate physical index files on stopped encrypted replicas."""

import pytest

import encrypted_indexes


def test_dense_audit_accounts_for_payloads_without_current(tmp_path, monkeypatch):
    active = tmp_path / "live/posting-segments"
    retired = tmp_path / "old/posting-segments"
    for directory in (active, retired):
        directory.mkdir(parents=True)
    (active / "CURRENT").touch()
    segment = retired / "segment-7.afps"
    segment.write_bytes(b"retained")
    (active / "wal-1.afpw").write_bytes(b"live")
    extra = retired / "wal-1.afpw"
    extra.touch()
    seen = []

    def verify(binary, primary, owner, ring, name, command, path, *args):
        seen.append((command, path))
        if command == "index-control":
            return {
                "control_cipher": "aes256-gcm",
                "segments": [],
                "sealed_extents": [],
                "active_extent": {"generation": 1, "committed_bytes": 1},
            }
        if command == "index-wal":
            if path == extra:
                assert args == (
                    "hbc_posting",
                    "1",
                    "--frames-only",
                    "--index-name",
                    "dense",
                )
                return {
                    "format": "directory_index_wal_frames",
                    "aes256_gcm_records": 1,
                    "generation": 1,
                    **extra_fields,
                }
            assert args[2] == "1"
            return {
                "format": "directory_index_wal",
                "committed_bytes": 1,
                "aes256_gcm_records": 1,
            }
        assert args == ("hbc_posting_segment", "7", "dense")
        return {"index_cipher": "aes256-gcm", "artifact_id": 7}

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
    assert ("index-artifact", segment) in seen
    assert ("index-wal", extra) not in seen
    extra.write_bytes(b"no control")
    extra_fields = {}
    encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
    assert ("index-wal", extra) in seen
    extra_fields["committed_bytes"] = 1
    with pytest.raises(AssertionError, match="wal-1.afpw"):
        encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")


@pytest.mark.parametrize("field", ["admission_checksum", "segment_checksum"])
def test_dense_audit_binds_authenticated_segment_to_control(
    tmp_path, monkeypatch, field
):
    store = tmp_path / "posting-segments"
    store.mkdir()
    (store / "CURRENT").touch()
    (store / "segment-9.afps").touch()
    descriptor = {"generation": 9, field: 7}

    def verify(binary, primary, owner, ring, name, command, path, *args):
        if command == "index-control":
            return {
                "control_cipher": "aes256-gcm",
                "segments": [descriptor],
                "sealed_extents": [],
                "active_extent": {"generation": 10, "committed_bytes": 0},
            }
        assert command == "index-artifact"
        return {"index_cipher": "aes256-gcm", "artifact_id": 9, field: 7}

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
    descriptor[field] = 8
    with pytest.raises(AssertionError, match="segment-9.afps"):
        encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
