# SPDX-License-Identifier: Apache-2.0
"""Regression checks for encrypted split qualification."""

import base64
import json
from pathlib import Path
import subprocess
import sys

import pytest

import packaged_split_recovery as runner
from hosted_catalog_recovery import require_encrypted_contents, sealed_segment


@pytest.mark.parametrize("encoded", (True, False))
def test_marker_crosses_scan_boundary(tmp_path, encoded):
    label = "sensitive-split-marker"
    token = label.encode()
    if encoded:
        token = base64.b64encode(token)
    file = tmp_path / "index.seg"
    file.write_bytes(bytes((1 << 20) - 3) + token)
    with pytest.raises(AssertionError, match="index.seg"):
        require_encrypted_contents([tmp_path], label)
    file.write_bytes(bytes(1 << 20) + b"AFSR\x01" + bytes(79))
    require_encrypted_contents([tmp_path], label)
    assert sealed_segment(file)
    file.write_bytes(bytes(79))
    assert not sealed_segment(file)


def test_package_change_stops_before_next_scenario(tmp_path, monkeypatch, capsys):
    binary = tmp_path / "antfly"
    binary.write_bytes(b"fixture")
    modes = []

    def swap(package, mode):
        modes.append(mode)
        package.write_bytes(b"changed")

    monkeypatch.setattr(runner, "exercise", swap)
    monkeypatch.setattr(
        sys, "argv", ["runner", str(binary), "--binary-sha256", runner.digest(binary)]
    )
    with pytest.raises(RuntimeError, match="package changed"):
        runner.main()
    assert modes == ["document"]
    assert not capsys.readouterr().out


def test_failed_drill_cleans_up_private_keys(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", "unrelated")
    keys = []

    def fail(command, *, env, check, stdout):
        assert check and "-E" in command and "--relational-replacement" in command
        assert "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD" not in env
        keys.extend(
            Path(v)
            for k, v in env.items()
            if k.endswith("_KEYRING") and k.startswith("ANTFLY_")
        )
        assert len(keys) == 5
        assert len({json.loads(k.read_text())["keys"][0]["key"] for k in keys}) == 5
        assert all(k.stat().st_mode & 0o077 == 0 for k in keys)
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(runner.subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        runner.exercise(tmp_path / "antfly", "relational")
    assert not keys[0].parent.exists()


def test_split_projection_requires_the_addressed_local_copy(monkeypatch):
    from types import SimpleNamespace

    import hosted_catalog_recovery as hosted

    cluster = SimpleNamespace(credentials={})
    monkeypatch.setattr(hosted, "service_token", lambda creds: "service")
    monkeypatch.setattr(hosted.time, "sleep", lambda seconds: None)
    replies = iter(
        [(404, b""), (200, b'{"label":"old"}'), (200, b'{"label":"new"}'), (403, b"")]
    )

    def read(uri, method, headers):
        assert method == "GET"
        assert (
            uri
            == "http://voter/internal/v1/groups/92/tables/placed/documents/split:095?read_consistency=stale"
        )
        assert headers == {"X-Antfly-Trusted-Principal": "service"}
        return next(replies)

    monkeypatch.setattr(hosted, "json_request", read)
    args = (cluster, "http://voter", 104, 92, "split:095", {"label": "new"})
    hosted.require_split_projection(*args)
    with pytest.raises(AssertionError, match="403"):
        hosted.require_split_projection(*args)
