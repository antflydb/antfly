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

"""Validate recovery input before requesting operator writes."""

import json
import sys
import time
from types import SimpleNamespace
from urllib.parse import unquote

import pytest
import tenant_grant_recovery as recovery

BASE = "https://recovery.example/db/v1"


def manifest():
    return {
        "format": recovery.FORMAT,
        "api_root": BASE,
        "table_id": 37,
        "grant_epoch": 91,
        "expires": int(time.time()) + 300,
        "grants": [
            {
                "tenant": "t1",
                "principal": "basic:reader",
                "version": 2**61 + 3,
                "grant": {
                    "revision": 1,
                    "enabled": True,
                    "audience_id": "red",
                    "withdrawn": ["a"],
                },
            }
        ],
    }


def test_recovery_signature():
    pytest.importorskip("cryptography")
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    key = Ed25519PrivateKey.generate()
    public = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    data = json.dumps(manifest()).encode()
    signature = key.sign(data)
    assert recovery.verify_manifest(data, signature, public) == json.loads(data)
    with pytest.raises(InvalidSignature):
        recovery.verify_manifest(data + b" ", signature, public)
    duplicate = b'{"a":{"b":1,"b":2}}'
    with pytest.raises(ValueError, match="duplicate"):
        recovery.verify_manifest(duplicate, key.sign(duplicate), public)


@pytest.mark.parametrize(
    "changes",
    [
        {"table_id": 38},
        {"grant_epoch": 90},
        {"expires": 1},
        {"api_root": BASE + "/other"},
        {"format": "v0"},
        {"unexpected": True},
    ],
)
def test_recovery_rejects_stale_or_wrong_target(changes):
    with pytest.raises(ValueError):
        recovery.reissue(None, {**manifest(), **changes}, BASE, 37, 91)


def test_recovery_validates_all_records_before_writing():
    data = manifest()
    key = recovery.grant_key("t1", "basic:reader")
    version, grant = recovery.prepare(data, BASE, 37, 91)[key]
    assert version == 2**61 + 3
    assert grant["grant_epoch"] == 91 and grant["withdrawn"] == ["a"]
    data["grants"].append(data["grants"][0])
    with pytest.raises(ValueError, match="duplicate"):
        recovery.reissue(None, data, BASE, 37, 91)
    data["grants"][-1] = {**data["grants"][0], "tenant": "t2", "version": True}
    with pytest.raises(ValueError, match="version"):
        recovery.reissue(None, data, BASE, 37, 91)


def test_signed_command_resumes_only_uncommitted_batches(tmp_path, monkeypatch, capsys):
    pytest.importorskip("cryptography")
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    data = manifest()
    template = data["grants"][0]
    data["grants"] = [{**template, "tenant": f"t{i}"} for i in range(201)]
    key = Ed25519PrivateKey.generate()
    source = json.loads(json.dumps(data))
    for grant in source["grants"]:
        del grant["version"]
    (tmp_path / "candidates.json").write_text(json.dumps(source))
    (tmp_path / "issuer.pem").write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ANTFLY_RECOVERY_PASSWORD", "test-only")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "tenant_grant_recovery",
            "--api-root",
            BASE,
            "--table-id",
            "37",
            "--grant-epoch",
            "91",
            "--user",
            "admin",
            "--issuer-key",
            "issuer.pem",
            "--signature",
            "list.sig",
            "list.json",
        ],
    )
    committed = {}
    batches = []

    def read(self, url, **opts):
        assert self.auth == ("admin", "test-only") and not opts["allow_redirects"]
        if url == BASE + "/tables/tenant_grants":
            return SimpleNamespace(status_code=200, json=lambda: {"table_id": 37})
        name = unquote(url.rsplit("/", 1)[1])
        version = template["version"] + int(name in committed)
        return SimpleNamespace(
            status_code=200,
            headers={"X-Antfly-Version": str(version)},
            json=lambda: committed[name],
        )

    def commit(self, url, *, json, **opts):
        assert url == BASE + "/transactions/commit" and not opts["allow_redirects"]
        docs = json["tables"]["tenant_grants"]["inserts"]
        assert json["read_set"] == [
            {"table": "tenant_grants", "key": name, "version": str(template["version"])}
            for name in docs
        ]
        assert not committed.keys() & docs.keys()
        batches.append(len(docs))
        if len(batches) == 2:
            return SimpleNamespace(status_code=409)
        committed.update(docs)
        return SimpleNamespace(status_code=200, json=lambda: {"status": "committed"})

    monkeypatch.setattr(recovery.requests.Session, "get", read)
    monkeypatch.setattr(recovery.requests.Session, "post", commit)
    apply_argv = sys.argv
    monkeypatch.setattr(
        sys,
        "argv",
        [
            *apply_argv[: apply_argv.index("--issuer-key")],
            "--collect-versions",
            "list.json",
            "candidates.json",
        ],
    )
    recovery.main()
    assert not batches
    raw = (tmp_path / "list.json").read_bytes()
    assert json.loads(raw) == data
    assert (tmp_path / "list.json").stat().st_mode & 0o077 == 0
    with pytest.raises(FileExistsError):
        recovery.main()
    (tmp_path / "list.sig").write_bytes(key.sign(raw))
    monkeypatch.setattr(sys, "argv", apply_argv)
    with pytest.raises(RuntimeError, match="409"):
        recovery.main()
    assert len(committed) == 100
    recovery.main()
    assert len(committed) == 201 and batches == [100, 100, 100, 1]
    assert capsys.readouterr().out == "Confirmed 201 grants\n"
