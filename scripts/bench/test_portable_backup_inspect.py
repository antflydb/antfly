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
from types import SimpleNamespace

import pytest
import portable_backup_inspect as bench


@pytest.fixture
def args(tmp_path):
    files = {}
    for role in ("baseline", "binary", "archive", "keyring"):
        path = tmp_path / f"input-{role}"
        path.write_bytes(role.encode())
        files[role] = path
    return SimpleNamespace(**files, repeats=2, baseline_no_scratch=False)


def inspection(stdout):
    report = {
        "completeness": {"scan_complete": True, "counts_complete": True},
        "inventory": {"rows": 3},
    }
    stdout.write(json.dumps(report).encode())
    return {"seconds": 1, "cpu_seconds": 0.5, "peak_rss_bytes": 1024}


@pytest.mark.parametrize("no_scratch", [False, True])
def test_pins_each_build_and_fixture_once_outside_trials(
    tmp_path, monkeypatch, args, no_scratch
):
    args.baseline_no_scratch = no_scratch
    baseline, candidate = args.baseline, args.binary
    args.binary = tmp_path / "candidate-link"
    args.binary.symlink_to(candidate)
    calls = []
    hashed = []
    digest = bench.archive_sha256

    def fingerprint(path):
        hashed.append(path)
        return digest(path)

    def measure(command, *, stdout):
        assert command[1:4] == ["--no-agent", "backup", "inspect"]
        assert command[4:8] == ["--input", args.archive, "--keyring", args.keyring]
        assert command[-1].is_file() == (no_scratch or command[0] == candidate)
        calls.append(command[0])
        if len(calls) == 1:
            args.binary.unlink()
            args.binary.symlink_to(baseline)
        return inspection(stdout)

    monkeypatch.setattr(bench, "archive_sha256", fingerprint)
    monkeypatch.setattr(bench, "measure", measure)
    report = bench.compare(args, tmp_path)
    assert calls == [baseline, candidate, candidate, baseline, baseline, candidate]
    assert set(hashed) == {baseline, candidate, args.archive}
    assert all(hashed.count(path) == 2 for path in set(hashed))
    assert report["baseline_binary_sha256"] == hashlib.sha256(b"baseline").hexdigest()
    assert report["binary_sha256"] == hashlib.sha256(b"binary").hexdigest()
    assert report["archive_sha256"] == hashlib.sha256(b"archive").hexdigest()
    assert report["inventory"] == {"rows": 3}
    assert report["median_seconds"] == {"baseline": 1, "direct": 1}
    assert all(len(samples) == args.repeats for samples in report["samples"].values())


def test_rejects_identical_cli_builds_before_warmup(tmp_path, monkeypatch, args):
    args.binary.write_bytes(args.baseline.read_bytes())
    monkeypatch.setattr(bench, "measure", lambda *a, **kw: pytest.fail("ran warmup"))
    with pytest.raises(ValueError, match="distinct CLI builds"):
        bench.compare(args, tmp_path)


@pytest.mark.parametrize("role", ["baseline", "binary", "archive", "keyring"])
def test_replaced_input_stops_comparison_even_with_identical_bytes(
    tmp_path, monkeypatch, args, role
):
    calls = []

    def measure(command, *, stdout):
        calls.append(command[0])
        path = getattr(args, role)
        replacement = tmp_path / "replacement"
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)
        return inspection(stdout)

    monkeypatch.setattr(bench, "measure", measure)
    with pytest.raises(ValueError, match="inspection binary or fixture changed"):
        bench.compare(args, tmp_path)
    assert calls == [args.baseline]
