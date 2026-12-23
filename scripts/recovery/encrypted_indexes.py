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

"""Shared graph recovery probes and physical checks for encrypted indexes."""

import hashlib
import json
import subprocess
from dataclasses import dataclass
from functools import partial, wraps
from pathlib import Path

from .generations import current_generations, recovery_generation, root_generation
from .key_dependency import EnvelopeDependency


@dataclass(frozen=True)
class GraphEdge:
    """Probe a redirected or cleared edge while former destinations remain readable."""

    source: str
    target: str | None
    previous: tuple[str, ...] = ()

    def documents(self):
        if self.target is None:
            raise ValueError("a cleared edge cannot supply a destination document")
        return {
            self.source: {"_edges": {"links": {"cites": [{"target": self.target}]}}},
            self.target: {"title": "destination"},
        }

    def probes(self):
        if self.target is None:
            yield "forward", "out", self.source, []
        else:
            yield "forward", "out", self.source, [self.target]
            yield "reverse", "in", self.target, [self.source]
        for i, old in enumerate(self.previous):
            yield f"previous{i}", "in", old, []

    def query(self, *, edge_type="cites"):
        return {
            "graph_queries": {
                name: {
                    "index": "links",
                    "traverse": {
                        "start": {"keys": [key]},
                        "direction": direction,
                        "edge_types": [edge_type],
                        "max_depth": 1,
                    },
                }
                for name, direction, key, _ in self.probes()
            },
            "limit": 10,
        }

    def matches(self, body):
        (response,) = body["responses"]
        assert not response.get("error"), "graph recovery query failed"
        results = response["graph_results"]
        return all(
            [node["key"] for node in results[name]["nodes"]] == expected
            for name, _, _, expected in self.probes()
        )


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").digest()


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
    expected = "directory_" + command.replace("-", "_")
    if command == "index-wal" and "--frames-only" in args:
        expected += "_frames"
    EnvelopeDependency.index_probe(report, owner=owner, expected_format=expected)
    assert report["size_bytes"] == path.stat().st_size
    assert report["index_name"] == name
    assert report["sha256"] == file_sha256(path).hex()
    assert report["envelope_sha256"] == file_sha256(envelope).hex()
    return report


def _stable_index_scan(scan):
    """Bind the whole stopped replica, CLI and keyring to one offline audit."""

    @wraps(scan)
    def checked(binary, primary, owner, ring, *args, **kwargs):
        sources = [
            recovery_generation(Path(binary)),
            recovery_generation(Path(ring)),
            (primary, root_generation(primary, (1 << 63) - 1)),
        ]
        result = scan(binary, primary, owner, ring, *args, **kwargs)
        if not current_generations(sources):
            raise ValueError("index recovery inputs changed during verification")
        return result

    return checked


@_stable_index_scan
def verify_index_lsm(binary, primary, owner, ring, name, scope, subdir=""):
    _verify_index_lsm(binary, primary, owner, ring, name, scope, subdir)


def _verify_index_lsm(binary, primary, owner, ring, name, scope, subdir):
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
            assert report["format"] == "directory_wal_segment", path
            assert report["lsm_scope"] == scope, path
            assert report["lane"] == "main", path
            assert report["segment"] == int(path.stem), path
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
            assert report["format"] == "directory_index_artifact", path
            assert report["kind"] == "lsm_run", path
            assert report["artifact_id"] == int(path.stem), path
            assert report["lsm_scope"] == scope, path
            assert report["index_cipher"] == "aes256-gcm", path
            verified += 1
    assert verified, stores


@_stable_index_scan
def verify_dense_postings(binary, primary, owner, ring, name):
    # Publication can move the active generation outside indexes/<name>.
    # This fixture has exactly one dense index. Audit retained generations too.
    verify = partial(_verify_index_file, binary, primary, owner, ring, name)
    controls = sorted(primary.rglob("posting-segments/CURRENT"))
    assert controls, primary
    verified = 0
    descriptors = {}
    authenticated_wals = set()
    for current in controls:
        store = current.parent
        control = verify("index-control", current, "hbc_posting", "--index-name", name)
        assert control["control_cipher"] == "aes256-gcm"
        for item in control["segments"]:
            path = store / f"segment-{item['generation']}.afps"
            assert path.is_file() and path not in descriptors, path
            descriptors[path] = item
        verified += len(control["segments"])
        for extent in [*control["sealed_extents"], control["active_extent"]]:
            if not extent["committed_bytes"]:
                continue
            generation = str(extent["generation"])
            path = store / f"wal-{generation}.afpw"
            report = verify(
                "index-wal",
                path,
                "hbc_posting",
                generation,
                str(extent["committed_bytes"]),
                "--index-name",
                name,
            )
            assert report["format"] == "directory_index_wal"
            assert report["generation"] == extent["generation"]
            assert report["committed_bytes"] == extent["committed_bytes"]
            assert report["aes256_gcm_records"] > 0
            authenticated_wals.add(path)
            verified += 1
    assert verified, controls

    # A retired or staged generation need not have a CURRENT. Enumerate
    # payloads independently so removing a control cannot hide its files.
    for path in sorted(primary.rglob("*.afps")):
        generation = int(path.stem.removeprefix("segment-"))
        assert path.name == f"segment-{generation}.afps", path
        report = verify(
            "index-artifact",
            path,
            "hbc_posting_segment",
            str(generation),
            name,
        )
        assert report["index_cipher"] == "aes256-gcm"
        assert report["artifact_id"] == generation, path
        if descriptor := descriptors.pop(path, None):
            # Both envelopes can authenticate individually even when the
            # control and segment come from different publication cuts.
            fields = {"admission_checksum", "segment_checksum"} & descriptor.keys()
            assert len(fields) == 1, path
            (field,) = fields
            assert report[field] == descriptor[field], path
    assert not descriptors, descriptors
    # A repair shadow can retain extents after CURRENT advances. Check
    # every frame without making any claim about logical membership.
    for path in sorted(primary.rglob("*.afpw")):
        if path in authenticated_wals or path.stat().st_size == 0:
            continue
        generation = int(path.stem.removeprefix("wal-"))
        assert path.name == f"wal-{generation}.afpw", path
        report = verify(
            "index-wal",
            path,
            "hbc_posting",
            str(generation),
            "--frames-only",
            "--index-name",
            name,
        )
        assert report["format"] == "directory_index_wal_frames", path
        assert "committed_bytes" not in report, path
        assert report["generation"] == generation, path
        assert report["aes256_gcm_records"] > 0, path


@_stable_index_scan
def verify_graph_files(binary, primary, owner, ring, name="links"):
    for direction in ("forward", "reverse"):
        _verify_index_lsm(
            binary, primary, owner, ring, name, f"graph_{direction}", direction
        )


def text_segments(primary, name="full_text_index_v0"):
    # Published repair generations can live outside the original indexes root.
    return sorted(primary.rglob(f"indexes/{name}/segments/*.seg"))


@_stable_index_scan
def verify_text_segments(binary, primary, owner, ring, name="full_text_index_v0"):
    segments = text_segments(primary, name)
    assert segments, primary
    for path in segments:
        segment_id = int(path.stem)
        report = _verify_index_file(
            binary,
            primary,
            owner,
            ring,
            name,
            "index-artifact",
            path,
            "text_segment",
            str(segment_id),
            name,
        )
        assert (
            report["artifact_id"] == segment_id
            and report["index_cipher"] == "aes256-gcm"
        ), path
