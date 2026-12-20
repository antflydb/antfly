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

import json
import subprocess
from functools import partial

from recovery_files import file_sha256


def _verify_index_file(binary, primary, owner, ring, name, command, path, *args):
    envelope = primary / "directory.key"
    report = json.loads(
        subprocess.check_output(
            [
                binary,
                "storage",
                "verify-directory-" + command,
                path,
                envelope,
                owner,
                ring,
                *args,
            ],
            timeout=10,
        )
    )
    assert report["size_bytes"] == path.stat().st_size
    assert report["index_name"] == name
    assert report["sha256"] == file_sha256(path).hex()
    assert report["envelope_sha256"] == file_sha256(envelope).hex()
    return report


def verify_index_lsm(binary, primary, owner, ring, name, scope, subdir=""):
    verify = partial(_verify_index_file, binary, primary, owner, ring, name)
    stores = [
        path / subdir
        for path in primary.rglob(f"indexes/{name}")
        if (path / subdir / "wal").is_dir() or (path / subdir / "runs").is_dir()
    ]
    assert stores, primary
    verified = 0
    # A cold follower may have flushed all WAL segments into immutable runs.
    for store in stores:
        assert (store / "wal.protection").is_file(), store
        segments = sorted((store / "wal").glob("*.log"))
        runs = sorted((store / "runs").glob("*.tbl"))
        verified += len(runs)
        for path in segments:
            report = verify(
                "wal-segment",
                path,
                "main",
                str(int(path.stem)),
                "--lsm-scope",
                scope,
                "--index-name",
                name,
            )
            assert report["lsm_scope"] == scope
            verified += report["aes256_gcm_records"]
        for path in runs:
            report = verify(
                "index-artifact",
                path,
                "lsm_run",
                str(int(path.stem)),
                name,
                "--lsm-scope",
                scope,
            )
            assert report["lsm_scope"] == scope
            assert report["index_cipher"] == "aes256-gcm"
    assert verified, stores


def verify_dense_postings(binary, primary, owner, ring, name):
    # Publication can move the active generation outside indexes/<name>.
    # This fixture has exactly one dense index. Audit retained generations too.
    verify = partial(_verify_index_file, binary, primary, owner, ring, name)
    controls = sorted(primary.rglob("posting-segments/CURRENT"))
    assert controls, primary
    verified = 0
    for current in controls:
        store = current.parent
        control = verify("index-control", current, "hbc_posting", "--index-name", name)
        assert control["control_cipher"] == "aes256-gcm"
        # Check every retained segment, even if the active control no
        # longer references it. Every referenced segment must exist.
        segments = sorted(store.glob("segment-*.afps"))
        assert {
            f"segment-{item['generation']}.afps" for item in control["segments"]
        } <= {path.name for path in segments}
        verified += len(control["segments"])
        for path in segments:
            generation = str(int(path.stem.removeprefix("segment-")))
            report = verify(
                "index-artifact",
                path,
                "hbc_posting_segment",
                generation,
                name,
            )
            assert report["index_cipher"] == "aes256-gcm"
        for extent in [*control["sealed_extents"], control["active_extent"]]:
            if not extent["committed_bytes"]:
                continue
            generation = str(extent["generation"])
            report = verify(
                "index-wal",
                store / f"wal-{generation}.afpw",
                "hbc_posting",
                generation,
                str(extent["committed_bytes"]),
                "--index-name",
                name,
            )
            assert report["aes256_gcm_records"] > 0
            verified += 1
    assert verified, controls
