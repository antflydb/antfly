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

import hashlib
import json
import sys
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace
from urllib.parse import unquote

import pytest
import tenant_grant_authority as authority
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
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    key = MLDSA87PrivateKey.generate()
    public = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    data = json.dumps(manifest()).encode()
    signature = key.sign(data, context=recovery.MANIFEST_CONTEXT)
    assert recovery.verify_manifest(data, signature, public) == json.loads(data)
    with pytest.raises(InvalidSignature):
        recovery.verify_manifest(data + b" ", signature, public)
    assert len(signature) == recovery.SIGNATURE_BYTES == 4627
    for context in (None, recovery.PROOF_CONTEXT):
        with pytest.raises(InvalidSignature):
            recovery.verify_manifest(data, key.sign(data, context=context), public)
    duplicate = b'{"a":{"b":1,"b":2}}'
    with pytest.raises(ValueError, match="duplicate"):
        recovery.verify_manifest(
            duplicate, key.sign(duplicate, context=recovery.MANIFEST_CONTEXT), public
        )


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


@pytest.mark.parametrize(
    "table_id, epoch, error",
    [(37, 0, "grant epoch"), (37, True, "grant epoch"), (37.0, 91, "table ID")],
)
def test_signed_recovery_requires_explicit_integer_target(
    tmp_path, table_id, epoch, error
):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    key = MLDSA87PrivateKey.generate()
    public = tmp_path / "issuer.pem"
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    path = tmp_path / "signed.json"
    signature = tmp_path / "signed.json.sig"
    raw = json.dumps({**manifest(), "grant_epoch": int(epoch)}).encode()
    path.write_bytes(raw)
    signature.write_bytes(key.sign(raw, context=recovery.MANIFEST_CONTEXT))

    with pytest.raises(ValueError, match=error):
        recovery.apply_signed(None, path, signature, public, (BASE, table_id, epoch))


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
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    data = manifest()
    template = data["grants"][0]
    data["grants"] = [{**template, "tenant": f"t{i}"} for i in range(201)]
    key = MLDSA87PrivateKey.generate()
    source = json.loads(json.dumps(data))
    for grant in source["grants"]:
        del grant["version"]
    (tmp_path / "decisions.json").write_text(json.dumps(source))
    for item in source["grants"]:
        del item["grant"]
    source["grants"].append({"tenant": "withdrawn", "principal": template["principal"]})
    (tmp_path / "candidates.json").write_text(json.dumps(source))
    (tmp_path / "signing.pem").write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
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
            "list.json.sig",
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
            "proposal.json",
            "candidates.json",
        ],
    )
    recovery.main()
    assert not batches
    proposal = json.loads((tmp_path / "proposal.json").read_bytes())
    assert len(proposal["grants"]) == 202
    assert all("grant" not in item for item in proposal["grants"])
    with pytest.raises(FileExistsError):
        recovery.main()
    with monkeypatch.context() as issuer:
        issuer.delenv("ANTFLY_RECOVERY_PASSWORD")
        issuer.setattr(
            sys,
            "argv",
            [
                *apply_argv[: apply_argv.index("--user")],
                "--issue",
                "list.json",
                "--signing-key",
                "signing.pem",
                "--decisions",
                "decisions.json",
                "proposal.json",
            ],
        )
        recovery.main()
        assert json.loads((tmp_path / "list.json").read_bytes()) == data
        for name in ("list.json", "list.json.sig", "proposal.json"):
            assert (tmp_path / name).stat().st_mode & 0o077 == 0
    monkeypatch.setattr(sys, "argv", apply_argv)
    with pytest.raises(RuntimeError, match="409"):
        recovery.main()
    assert len(committed) == 100
    recovery.main()
    assert len(committed) == 201 and batches == [100, 100, 100, 1]
    assert capsys.readouterr().out == "Confirmed 201 grants\n"

    signature = tmp_path / "list.json.sig"
    original = signature.read_bytes()

    def replace_while_reading(*args, **opts):
        signature.write_bytes(b"withdrawn")
        return read(*args, **opts)

    # An idempotent retry still checks the issuer after the last read.
    with monkeypatch.context() as retry:
        retry.setattr(recovery.requests.Session, "get", replace_while_reading)
        with pytest.raises(RuntimeError, match="issuer records changed"):
            recovery.main()

    # Publication of a replacement during batch one must prevent batch two.
    signature.write_bytes(original)
    committed.clear()
    batches.clear()

    def withdraw_after_commit(*args, **opts):
        result = commit(*args, **opts)
        signature.write_bytes(b"withdrawn")
        return result

    monkeypatch.setattr(recovery.requests.Session, "post", withdraw_after_commit)
    with pytest.raises(RuntimeError, match="issuer records changed"):
        recovery.main()
    assert batches == [100] and len(committed) == 100


def test_issuer_uses_only_current_decisions():
    proposed = manifest()
    approved = manifest()
    approved["expires"] = proposed["expires"] + 60
    del approved["grants"][0]["version"]
    proposed["grants"][0]["grant"]["replicate"] = True
    issued = recovery.issue(proposed, approved, BASE, 37, 91)
    assert "replicate" not in issued["grants"][0]["grant"]
    assert issued["expires"] == proposed["expires"]
    proposed["grants"] = []
    with pytest.raises(ValueError, match="missing destination"):
        recovery.issue(proposed, approved, BASE, 37, 91)
    with pytest.raises(ValueError, match="target"):
        recovery.issue(proposed, approved, BASE, 37, 92)


def test_issuer_can_withdraw_every_candidate():
    proposed = manifest()
    decisions = {**proposed, "grants": []}
    issued = recovery.issue(proposed, decisions, BASE, 37, 91)
    assert issued["grants"] == []
    assert recovery.prepare(issued, BASE, 37, 91) == {}


@contextmanager
def live_issuer(directory, db):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    key = MLDSA87PrivateKey.generate()
    public = directory / "issuer-public.pem"
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    with authority.confirmation_server(db, key, 0) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            yield key, public, f"http://127.0.0.1:{server.server_port}/current"
        finally:
            server.shutdown()
            thread.join()


def decisions_for(proposal):
    return {
        "expires": proposal["expires"],
        "grants": [
            {k: v for k, v in entry.items() if k != "version"}
            for entry in proposal["grants"]
        ],
    }


def test_authority_serializes_updates_and_binds_epoch(tmp_path):
    db = tmp_path / "authority.sqlite"
    authority.initialize(db, 90)
    assert db.stat().st_mode & 0o077 == 0
    with pytest.raises(FileExistsError):
        authority.initialize(db, 0)
    proposal = manifest()
    decisions = decisions_for(proposal)
    target = BASE, 37, 91
    with pytest.raises(ValueError, match="no current"):
        authority.authorize(db, 0, proposal, target)
    with pytest.raises(ValueError, match="unexpected grant record"):
        authority.update(db, 0, decisions={**decisions, "grants": proposal["grants"]})
    assert authority.update(db, 0, decisions=decisions) == 1
    with pytest.raises(ValueError, match="revision"):
        authority.update(db, 0, decisions=decisions)
    with pytest.raises(ValueError, match="unexpected recovery target"):
        authority.authorize(db, 1, proposal, (BASE, 38, 91))
    with pytest.raises(ValueError, match="missing destination"):
        authority.authorize(db, 1, {**proposal, "grants": []}, target)
    # Destination-supplied permissions never become authoritative.
    proposal["grants"][0]["grant"] = {**proposal["grants"][0]["grant"], "withdrawn": []}
    raw = authority.authorize(db, 1, proposal, target)
    assert json.loads(raw)["grants"][0]["grant"]["withdrawn"] == ["a"]
    assert authority.authorize(db, 1, proposal, target) == raw
    with pytest.raises(ValueError, match="new grant epoch"):
        authority.authorize(db, 1, {**proposal, "table_id": 38}, (BASE, 38, 91))
    with pytest.raises(ValueError, match="unknown grant"):
        authority.update(db, 1, revoke=("absent", "basic:reader"))
    with pytest.raises(ValueError, match="new grant epoch"):
        authority.candidates(db, 1, target)
    assert authority.update(db, 1, revoke=("t1", "basic:reader")) == 2
    assert authority.update(db, 2, decisions=decisions) == 3
    with pytest.raises(ValueError, match="new grant epoch"):
        authority.authorize(db, 3, proposal, target)
    epoch = 2**64 - 1
    authority.authorize(db, 3, {**proposal, "grant_epoch": epoch}, (BASE, 37, epoch))
    with pytest.raises(ValueError, match="new grant epoch"):
        authority.authorize(db, 3, proposal, target)


def test_authority_refuses_replay_and_downgrade(tmp_path, monkeypatch):
    from cryptography.exceptions import InvalidSignature

    db = tmp_path / "grants.sqlite"
    authority.initialize(db, 90)
    proposal = manifest()
    authority.update(db, 0, decisions=decisions_for(proposal))
    target = BASE, 37, 91
    raw = authority.authorize(db, 1, proposal, target)
    digest = hashlib.sha256(raw).digest()
    with live_issuer(tmp_path, db) as (key, public, url):
        path = tmp_path / "signed.json"
        signature = tmp_path / "signed.json.sig"
        path.write_bytes(raw)
        signature.write_bytes(key.sign(raw, context=recovery.MANIFEST_CONTEXT))
        with pytest.raises(ValueError, match="authority-url"):
            recovery.apply_signed(None, path, signature, public, target)
        with pytest.raises(ValueError, match="format"):
            recovery.reissue(None, json.loads(raw), *target)
        recovery.check_authority(url, key.public_key(), digest)
        old = authority.current_proof(db, key, digest + b"x" * 32)
        with monkeypatch.context() as replay:
            replay.setattr(authority, "current_proof", lambda *args: old)
            with pytest.raises(InvalidSignature):
                recovery.check_authority(url, key.public_key(), digest)
        with pytest.raises(ValueError, match="HTTPS"):
            recovery.check_authority("http://issuer.invalid", key.public_key(), digest)
        authority.update(db, 1, revoke=("t1", "basic:reader"))
        with pytest.raises(RuntimeError, match="issuer"):
            recovery.apply_signed(None, path, signature, public, target, url)
    with pytest.raises(recovery.requests.ConnectionError):
        recovery.check_authority(url, key.public_key(), digest)


@pytest.mark.parametrize("size", [100, 201])
def test_live_withdrawal_stops_reissue_even_after_final_commit(tmp_path, size):
    db = tmp_path / "grants.sqlite"
    authority.initialize(db, 90)
    proposal = manifest()
    template = proposal["grants"][0]
    proposal["grants"] = [{**template, "tenant": f"t{i}"} for i in range(size)]
    authority.update(db, 0, decisions=decisions_for(proposal))
    target = BASE, 37, 91
    raw = authority.authorize(db, 1, proposal, target)
    committed = {}

    def read(url, **kwargs):
        if url.endswith("/tenant_grants"):
            return SimpleNamespace(status_code=200, json=lambda: {"table_id": 37})
        name = unquote(url.rsplit("/", 1)[1])
        version = template["version"] + int(name in committed)
        return SimpleNamespace(
            status_code=200,
            headers={"X-Antfly-Version": str(version)},
            json=lambda: committed[name],
        )

    def commit(url, *, json, **kwargs):
        committed.update(json["tables"]["tenant_grants"]["inserts"])
        authority.update(db, 1, revoke=("t0", "basic:reader"))
        return SimpleNamespace(status_code=200, json=lambda: {"status": "committed"})

    with live_issuer(tmp_path, db) as (key, public, url):
        path = tmp_path / "signed.json"
        signature = tmp_path / "signed.json.sig"
        path.write_bytes(raw)
        signature.write_bytes(key.sign(raw, context=recovery.MANIFEST_CONTEXT))
        session = SimpleNamespace(get=read, post=commit)
        with pytest.raises(RuntimeError, match="issuer"):
            recovery.apply_signed(session, path, signature, public, target, url)
        assert len(committed) == 100 and path.read_bytes() == raw


def test_authority_cli_selective_withdrawal_at_scale(tmp_path, monkeypatch, capsys):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    monkeypatch.chdir(tmp_path)
    key = MLDSA87PrivateKey.generate()
    recovery.write_private(
        tmp_path / "signer.pem",
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ),
    )
    proposal = manifest()
    template = proposal["grants"][0]
    proposal["grants"] = [{**template, "tenant": f"t{i}"} for i in range(10000)]
    (tmp_path / "current.json").write_text(json.dumps(decisions_for(proposal)))

    def run(*args):
        monkeypatch.setattr(
            sys,
            "argv",
            ["tenant_grant_authority", "--database", "authority.sqlite", *args],
        )
        authority.main()

    run("init", "--last-epoch", "90")
    run("replace", "--expected-revision", "0", "current.json")
    with pytest.raises(ValueError, match="evidence"):
        run(
            "revoke",
            "--expected-revision",
            "1",
            "--tenant",
            "t8741",
            "--principal",
            "basic:reader",
            "--evidence",
            "",
        )
    run(
        "revoke",
        "--expected-revision",
        "1",
        "--tenant",
        "t8741",
        "--principal",
        "basic:reader",
        "--evidence",
        "b",
    )
    run(
        "revoke",
        "--expected-revision",
        "2",
        "--tenant",
        "t2999",
        "--principal",
        "basic:reader",
    )
    target = [
        "--expected-revision",
        "3",
        "--api-root",
        BASE,
        "--table-id",
        "37",
        "--grant-epoch",
        "91",
    ]
    run("candidates", *target, "candidates.json")
    exported = json.loads((tmp_path / "candidates.json").read_bytes())
    assert len(exported["grants"]) == 9999
    for entry in exported["grants"]:
        assert set(entry) == {"tenant", "principal"} and entry["tenant"] != "t2999"
        entry["version"] = template["version"]
    (tmp_path / "proposal.json").write_text(json.dumps(exported))
    run("issue", *target, "--signing-key", "signer.pem", "proposal.json", "list.json")
    run("status")
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == {
        "revision": 3,
        "last_epoch": 91,
        "manifest_expires": proposal["expires"],
    }
    signed = recovery.verify_manifest(
        (tmp_path / "list.json").read_bytes(),
        (tmp_path / "list.json.sig").read_bytes(),
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        ),
    )
    assert signed["format"] == recovery.LIVE_FORMAT
    grants = {item["tenant"]: item["grant"] for item in signed["grants"]}
    assert len(grants) == 9999 and "t2999" not in grants
    assert grants["t8741"]["withdrawn"] == ["a", "b"]
    assert grants["t8742"]["withdrawn"] == ["a"]


def test_tenant_proof_loaders_require_mldsa87(tmp_path):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA65PrivateKey
    import tenant_evidence

    private = tmp_path / "private.pem"
    public = tmp_path / "public.pem"
    for key in (Ed25519PrivateKey.generate(), MLDSA65PrivateKey.generate()):
        private.write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
        public.write_bytes(
            key.public_key().public_bytes(
                serialization.Encoding.PEM,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
        )
        for loader in (recovery.signing_key, tenant_evidence.load_signer):
            with pytest.raises(TypeError, match="ML-DSA-87"):
                loader(private)
        with pytest.raises(TypeError, match="ML-DSA-87"):
            recovery.issuer_key(public.read_bytes())
        with pytest.raises(TypeError, match="ML-DSA-87"):
            tenant_evidence.read_key(public)


def test_live_proof_requires_mldsa87_before_io(tmp_path, monkeypatch):
    from cryptography.hazmat.primitives.asymmetric.mldsa import (
        MLDSA65PrivateKey,
        MLDSA87PrivateKey,
    )

    monkeypatch.setattr(recovery.requests, "Session", lambda: pytest.fail("network"))
    db = tmp_path / "absent.sqlite"
    key = MLDSA65PrivateKey.generate()
    with pytest.raises(TypeError, match="ML-DSA-87"):
        authority.current_proof(db, key, bytes(64))
    with pytest.raises(TypeError, match="ML-DSA-87"):
        authority.confirmation_server(db, key, 0)
    with pytest.raises(TypeError, match="ML-DSA-87"):
        recovery.check_authority(BASE, key.public_key(), bytes(32))

    key = MLDSA87PrivateKey.generate()
    with pytest.raises(ValueError, match="challenge"):
        authority.current_proof(db, key, bytes(63))
    with pytest.raises(ValueError, match="digest"):
        recovery.check_authority(BASE, key.public_key(), bytes(33))


def test_live_proof_rejects_ambiguous_framing(monkeypatch):
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    @contextmanager
    def post(*args, **kwargs):
        yield SimpleNamespace(
            status_code=200,
            headers={
                "Transfer-Encoding": "chunked",
                "Content-Length": str(recovery.SIGNATURE_BYTES),
            },
        )

    monkeypatch.setattr(recovery.requests.Session, "post", post)
    with pytest.raises(RuntimeError, match="issuer"):
        recovery.check_authority(
            BASE, MLDSA87PrivateKey.generate().public_key(), bytes(32)
        )


@pytest.mark.parametrize("record", ["manifest", "signature", "issuer"])
@pytest.mark.parametrize("during", ["startup", "commit", "final"])
def test_issuer_files_changed_during_live_confirmation(
    tmp_path, monkeypatch, record, during
):
    db = tmp_path / "grants.sqlite"
    authority.initialize(db, 90)
    proposal = manifest()
    authority.update(db, 0, decisions=decisions_for(proposal))
    target = BASE, 37, 91
    raw = authority.authorize(db, 1, proposal, target)
    writes = []
    version = proposal["grants"][0]["version"]

    def read(url, **kwargs):
        if url.endswith("/tenant_grants"):
            return SimpleNamespace(status_code=200, json=lambda: {"table_id": 37})
        return SimpleNamespace(
            status_code=200,
            headers={"X-Antfly-Version": str(version + len(writes))},
            json=lambda: next(iter(writes[-1].values())),
        )

    def commit(url, *, json, **kwargs):
        writes.append(json["tables"]["tenant_grants"]["inserts"])
        return SimpleNamespace(status_code=200, json=lambda: {"status": "committed"})

    with live_issuer(tmp_path, db) as (key, public, url):
        path = tmp_path / "manifest.json"
        signature = tmp_path / "manifest.sig"
        path.write_bytes(raw)
        signature.write_bytes(key.sign(raw, context=recovery.MANIFEST_CONTEXT))
        files = {"manifest": path, "signature": signature, "issuer": public}
        prove = authority.current_proof
        checks = iter(["startup", "commit", "final"])

        def replace_after_signing(*args):
            answer = prove(*args)
            if next(checks) == during:
                files[record].write_bytes(b"withdrawn")
            return answer

        monkeypatch.setattr(authority, "current_proof", replace_after_signing)
        session = SimpleNamespace(get=read, post=commit)
        with pytest.raises(RuntimeError, match="issuer records changed"):
            recovery.apply_signed(session, path, signature, public, target, url)
        assert len(writes) == int(during == "final")
