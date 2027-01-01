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
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import directory_search_encryption as bench


def test_reader_order_and_warmup_are_independent_of_timings():
    seen = []

    def sample(reader):
        seen.append(reader)
        return {"first_ms": 500 if len(seen) <= 2 else len(seen)}

    result = bench.paired_reads({"baseline": "old", "candidate": "new"}, 2, sample)
    assert seen == ["old", "new", "new", "old", "old", "new"]
    assert result["median_ms"] == {
        "baseline": {"first_ms": 4.5},
        "candidate": {"first_ms": 4.5},
    }


def fixture(root):
    for name in (
        "directory.key",
        "text.seg",
        "profiles/posting-segments/segment-2.afps",
        "wal/current",
    ):
        path = root / "db" / name
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(b"fixture")
    for name in ("old", "new", "cli"):
        (root / name).write_text(name)
    return SimpleNamespace(
        rows=10,
        searches=2,
        trials=2,
        dense_dimensions=16,
        baseline=root / "old",
        library=root / "new",
        binary=root / "cli",
    )


@pytest.mark.parametrize(
    "missing", ["directory.key", "text.seg", "profiles/posting-segments/segment-2.afps"]
)
def test_dense_measurement_requires_envelope_and_physical_indexes(tmp_path, missing):
    fixture(tmp_path)
    (tmp_path / "db" / missing).unlink()
    (tmp_path / "db" / "unrelated.afps").write_bytes(b"other")
    with pytest.raises(ValueError, match="fixture has no"):
        bench.immutable_files(tmp_path / "db", dense=True)


@pytest.mark.parametrize(
    "changed", ["db/wal/current", "db/directory.key", "new", "cli", None]
)
def test_rotation_pairs_use_each_reader_and_detect_changed_inputs(
    tmp_path, monkeypatch, changed
):
    args = fixture(tmp_path)
    calls = []

    def rotate(root, binary):
        assert binary == args.binary
        (root / "db/directory.key").write_bytes(b"rotated")
        return 3

    def launch(argv, *, env, text):
        mode = argv[3]
        lib = Path(env["ANTFLY_LIBRARY"])
        calls.append((mode, lib))
        assert text and int(argv[-1]) == args.dense_dimensions
        if mode == "seed":
            return ""
        if mode == "recovery" and changed:
            (tmp_path / changed).write_bytes(b"changed")
        return json.dumps({"first_ms": 11 if lib == args.library else 12})

    monkeypatch.setattr(bench, "rewrap", rotate)
    monkeypatch.setattr(bench.subprocess, "check_output", launch)
    if changed:
        with pytest.raises(ValueError, match="changed"):
            bench.compare(tmp_path, args)
        return
    result = bench.compare(tmp_path, args)
    assert calls[0] == ("seed", args.baseline)
    for name in ("query", "recovery"):
        for lib in (args.baseline, args.library):
            assert calls.count((name, lib)) == 3
    assert result["recovery"]["median_ms"] == result["median_ms"]
    assert result["rewrap_ms"] == 3
    assert result["sha256"]["candidate"] == bench.digest(args.library)


def test_paired_comparison_rejects_identical_binaries(tmp_path):
    args = fixture(tmp_path)
    args.library.write_bytes(args.baseline.read_bytes())
    with pytest.raises(ValueError, match="distinct library builds"):
        bench.compare(tmp_path, args)


@pytest.mark.parametrize(
    ("phase", "artifact"),
    [
        ("seed", "baseline"),
        ("query", "library"),
        ("rewrap", "binary"),
        ("recovery", "library"),
    ],
)
def test_replaced_build_stops_before_another_worker(
    tmp_path, monkeypatch, phase, artifact
):
    args = fixture(tmp_path)
    calls = []

    def step(mode):
        calls.append(mode)
        if mode == phase:
            target = getattr(args, artifact)
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)

    def launch(argv, **kwargs):
        step(argv[3])
        return '{"first_ms": 1}'

    monkeypatch.setattr(bench.subprocess, "check_output", launch)
    monkeypatch.setattr(bench, "rewrap", lambda *_: step("rewrap"))
    with pytest.raises(ValueError, match="benchmark binary changed"):
        bench.compare(tmp_path, args)
    assert calls[-1] == phase
    assert calls.count(phase) == 1


@pytest.mark.parametrize("rotate", [False, True])
def test_paired_workers_use_pinned_build_targets(tmp_path, monkeypatch, rotate):
    args = fixture(tmp_path)
    pinned = {"baseline": args.baseline, "candidate": args.library}
    if rotate:
        pinned["cli"] = args.binary
    else:
        args.binary = None
    links = {}
    for role, path in pinned.items():
        link = tmp_path / f"{role}-link"
        link.symlink_to(path)
        links[role] = link
    args.baseline = links["baseline"]
    args.library = links["candidate"]
    args.binary = links.get("cli")
    reads = []

    def launch(argv, *, env, text):
        reader = Path(env["ANTFLY_LIBRARY"])
        if argv[3] == "seed":
            assert reader == pinned["baseline"]
            for link in links.values():
                link.unlink()
                link.symlink_to(pinned["baseline"])
            return ""
        reads.append(reader)
        return '{"first_ms": 1}'

    def rewrap(root, binary):
        assert binary == pinned["cli"]
        return 2

    monkeypatch.setattr(bench.subprocess, "check_output", launch)
    monkeypatch.setattr(bench, "rewrap", rewrap)
    report = bench.compare(tmp_path, args)
    assert set(reads) == {pinned["baseline"], pinned["candidate"]}
    assert report["sha256"] == {
        role: hashlib.sha256(path.read_bytes()).hexdigest()
        for role, path in pinned.items()
    }
