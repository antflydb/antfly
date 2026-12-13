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

"""Exercise the native AWS KMS wire protocol through an encrypted database."""

import base64
import hashlib
import hmac
import json
import os
import secrets
import shutil
import ssl
import subprocess
import sys
import threading
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from test_file_encryption import write_ring
from test_protected_tables import _proof

import antfly_embedded as af

REGION = "us-east-1"
ARN_PREFIX = f"arn:aws:kms:{REGION}:123456789012:key/"
WRITER = ARN_PREFIX + "10000000-aaaa-bbbb-cccc-000000000001"
BACKUP = ARN_PREFIX + "20000000-aaaa-bbbb-cccc-000000000002"
RECOVERY = ARN_PREFIX + "30000000-aaaa-bbbb-cccc-000000000003"


def verify_signature(headers, body, credentials):
    auth = headers["Authorization"].removeprefix("AWS4-HMAC-SHA256 ")
    parts = dict(field.split("=", 1) for field in auth.split(", "))
    access, date, region, service, terminal = parts["Credential"].split("/")
    assert (region, service, terminal) == (REGION, "kms", "aws4_request")
    secret, token = credentials[access]
    assert headers["X-Amz-Security-Token"] == token
    digest = hashlib.sha256(body).hexdigest()
    assert headers.get("X-Amz-Content-Sha256", digest) == digest
    signed = parts["SignedHeaders"]
    required_headers = {
        "content-type",
        "host",
        "x-amz-date",
        "x-amz-security-token",
        "x-amz-target",
    }
    if "X-Amz-Content-Sha256" in headers:
        required_headers.add("x-amz-content-sha256")
    assert required_headers.issubset(signed.split(";"))
    assert headers["Content-Type"] == "application/x-amz-json-1.1"
    block = "".join(f"{name}:{headers[name]}\n" for name in signed.split(";"))
    request = f"POST\n/\n\n{block}\n{signed}\n{digest}".encode()
    scope = "/".join((date, region, service, terminal))
    to_sign = f"AWS4-HMAC-SHA256\n{headers['X-Amz-Date']}\n{scope}\n{hashlib.sha256(request).hexdigest()}".encode()
    derived = ("AWS4" + secret).encode()
    for step in (date, region, service, terminal):
        derived = hmac.digest(derived, step.encode(), "sha256")
    assert hmac.compare_digest(hmac.new(derived, to_sign, "sha256").hexdigest(), parts["Signature"])
    return access


@pytest.fixture
def kms_reject():
    return []


def _start_kms_tls_proxy(stack, tmp_path, upstream, *, classical=False):
    proxy = os.environ.get("ANTFLY_KMS_TEST_TLS_PROXY")
    settings = [os.environ.get(f"ANTFLY_KMS_TEST_TLS_{name}") for name in ("CERT", "KEY", "CA")]
    if not proxy or not all(settings):
        pytest.skip("set the KMS test TLS proxy, certificate, key, and CA paths")
    cert, key, ca = map(Path, settings)
    log = tmp_path / ("classical-tls.log" if classical else "hybrid-tls.log")
    stream = stack.enter_context(log.open("w"))
    process = subprocess.Popen(
        [
            proxy,
            "--upstream",
            upstream,
            "--cert",
            str(cert),
            "--key",
            str(key),
            *(["--classical"] if classical else []),
        ],
        stdout=subprocess.PIPE,
        stderr=stream,
        text=True,
    )

    def stop():
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=15)
        process.stdout.close()

    stack.callback(stop)
    endpoint = process.stdout.readline().strip()
    assert endpoint.startswith("https://localhost:"), log.read_text()
    return endpoint, ca.resolve()


@pytest.fixture
def kms(tmp_path, monkeypatch, request, kms_reject):
    mode = getattr(request, "param", None)
    strict_pq = mode == "strict_pq"
    # Trust a per-run loopback certificate and provision only synthetic credentials.
    cert, private = tmp_path / "cert.pem", tmp_path / "server.key"
    if not strict_pq:
        config = tmp_path / "tls.conf"
        config.write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=server\n[dn]\n[server]\n"
            "subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:TRUE\n"
        )
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-config",
                str(config),
                "-subj",
                "/CN=localhost",
                "-keyout",
                str(private),
                "-out",
                str(cert),
            ],
            capture_output=True,
            check=True,
            timeout=30,
        )
    secret, token = secrets.token_hex(32), secrets.token_hex(12)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", secret)
    monkeypatch.setenv("AWS_SESSION_TOKEN", token)
    recovery_secret, recovery_token = secrets.token_hex(32), secrets.token_hex(12)
    credentials = {"fixture": (secret, token), "recovery": (recovery_secret, recovery_token)}
    recovery_env = {
        **os.environ,
        "AWS_ACCESS_KEY_ID": "recovery",
        "AWS_SECRET_ACCESS_KEY": recovery_secret,
        "AWS_SESSION_TOKEN": recovery_token,
    }
    wrapped, calls, failures, denied = {}, [], [], set()
    reply_key, bindings = {}, {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                assert self.path == "/"
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                assert self.headers.get_all("Host") == [authority]
                access = verify_signature(self.headers, raw, credentials)
                request = json.loads(raw)
                operation = self.headers["X-Amz-Target"]
                key_id = request["KeyId"]
                assert key_id in (WRITER, BACKUP, RECOVERY)
                assert request["EncryptionAlgorithm"] == "SYMMETRIC_DEFAULT"
                context = request["EncryptionContext"]
                assert set(context) == {"antfly-envelope-v1"}
                assert len(bytes.fromhex(context["antfly-envelope-v1"])) == 32
                calls.append((operation, key_id))
                if key_id in denied or (access == "recovery" and key_id == WRITER):
                    self.send_error(403)
                    return
                if any(reject(operation, key_id) for reject in kms_reject):
                    self.send_error(403)
                    return
                bindings.setdefault(key_id, set()).add(context["antfly-envelope-v1"])
                response = {"KeyId": reply_key.get(key_id, key_id), "EncryptionAlgorithm": "SYMMETRIC_DEFAULT"}
                if operation == "TrentService.Encrypt":
                    plain = base64.b64decode(request["Plaintext"], validate=True)
                    assert len(plain) == 32
                    blob = base64.b64encode(secrets.token_bytes(160)).decode()
                    wrapped[blob] = (key_id, context, request["Plaintext"])
                    response["CiphertextBlob"] = blob
                else:
                    assert operation == "TrentService.Decrypt"
                    original, binding, value = wrapped[request["CiphertextBlob"]]
                    if original != key_id or context != binding:
                        self.send_error(400)
                        return
                    response["Plaintext"] = value
                payload = json.dumps(response).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/x-amz-json-1.1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            except Exception as exc:
                failures.append(type(exc).__name__)
                self.send_error(500)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, ExitStack() as proxies:
        endpoint = f"https://127.0.0.1:{server.server_port}"
        if strict_pq:
            upstream = f"http://127.0.0.1:{server.server_port}"
            endpoint, cert = _start_kms_tls_proxy(proxies, tmp_path, upstream)
            classical_endpoint, _ = _start_kms_tls_proxy(proxies, tmp_path, upstream, classical=True)
        else:
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.minimum_version = ssl.TLSVersion.TLSv1_2
            if mode is not None:
                tls.maximum_version = mode
            tls.load_cert_chain(cert, private)
            server.socket = tls.wrap_socket(server.socket, server_side=True)
        authority = urlsplit(endpoint).netloc
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def ring(name, arn, *, cipher=None, classical=False):
            path = tmp_path / f"{name}.json"
            assert not classical or strict_pq
            options = {
                "endpoint": classical_endpoint if classical else endpoint,
                "ca_file": str(cert),
            }
            if strict_pq:
                options["tls_key_exchange"] = "require_mlkem1024_mldsa87"
            entry = {"id": arn, "aws_kms": options}
            if cipher is not None:
                entry["cipher"] = cipher
            path.write_text(json.dumps({"active": arn, "keys": [entry]}))
            return path

        try:
            yield ring, calls, denied, reply_key, bindings, recovery_env
        finally:
            server.shutdown()
            thread.join()
        assert not failures


@pytest.mark.parametrize("kms", [ssl.TLSVersion.TLSv1_2], indirect=True)
def test_kms_requires_hybrid_before_sending_keys(require_native, tmp_path, kms):
    ring, calls, *_ = kms
    keyring = ring("writer", WRITER)
    config = json.loads(keyring.read_text())
    kms_options = config["keys"][0]["aws_kms"]
    kms_options["tls_key_exchange"] = "compatible"
    keyring.write_text(json.dumps(config))
    existing = tmp_path / "existing.aflite"
    with af.create(existing, file_keyring=keyring):
        pass
    assert ("TrentService.Encrypt", WRITER) in calls

    kms_options["tls_key_exchange"] = "require_hybrid"
    keyring.write_text(json.dumps(config))
    before = list(calls)
    with pytest.raises(af.errors.AntflyError):
        af.open(existing, file_keyring=keyring)
    with pytest.raises(af.errors.AntflyError):
        af.create(tmp_path / "new.aflite", file_keyring=keyring)
    assert calls == before


@pytest.mark.parametrize("kms", ["strict_pq"], indirect=True)
def test_packaged_kms_strict_pq_archive_cold_recovery(tmp_path, kms):
    binary = os.environ.get("ANTFLY_BINARY")
    if not binary:
        pytest.skip("set ANTFLY_BINARY to the packaged CLI")
    binary = str(Path(binary).resolve())
    ring, calls, _, _, _, recovery_env = kms
    writer = ring("writer", WRITER)
    archive_key = ring("archive", BACKUP, cipher="aes256-gcm")
    recovery = ring("destination", RECOVERY)
    classical = ring("classical", BACKUP, classical=True)
    source = tmp_path / "source.aflite"
    restored = tmp_path / "restored.aflite"
    archive = tmp_path / "archive.afe"
    scratch = tmp_path / "scratch-unavailable"
    scratch.write_bytes(b"reserved")
    batch = tmp_path / "batch.json"
    document = {"body": secrets.token_hex(32), "payload": secrets.token_hex(160 * 1024)}
    batch.write_text(json.dumps({"inserts": {"row": document}}))

    def cli(*args, env=None):
        return subprocess.run(
            [binary, *map(str, args)],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            timeout=90,
        )

    def checked(*args, env=None):
        result = cli(*args, env=env)
        assert result.returncode == 0, result.stderr
        return result.stdout

    writer_args = ("lite", "--file-keyring", writer)
    checked(*writer_args, "init", source)
    checked(*writer_args, "batch", source, "--file", batch)
    checked(
        *writer_args,
        "backup",
        source,
        "--out",
        archive,
        "--keyring",
        archive_key,
        "--cipher",
        "aes256-gcm",
    )
    assert ("TrentService.Encrypt", WRITER) in calls
    assert calls.count(("TrentService.Encrypt", BACKUP)) == 1

    before = len(calls)
    verify = ("--no-agent", "backup", "verify", "--input", archive, "--keyring")
    assert cli(*verify, classical, env=recovery_env).returncode
    assert len(calls) == before
    report = json.loads(checked(*verify, archive_key, env=recovery_env))
    assert report["cipher"] == "aes256-gcm"
    assert report["wrapping_key_id"] == BACKUP
    assert report["payload_bytes"] > 256 * 1024
    assert calls[before:] == [("TrentService.Decrypt", BACKUP)]
    assert cli(*writer_args, "status", source, env=recovery_env).returncode
    source.unlink()
    writer.unlink()

    target = ("lite", "--file-keyring", recovery)
    before = len(calls)
    checked(
        *target,
        "restore",
        archive,
        "--out",
        restored,
        "--keyring",
        archive_key,
        "--staging-dir",
        scratch,
        env=recovery_env,
    )
    assert calls[before:].count(("TrentService.Decrypt", BACKUP)) == 1
    archive.unlink()
    archive_key.unlink()
    before = len(calls)
    row = json.loads(checked(*target, "lookup", restored, "--key", "row", env=recovery_env))
    assert row["_source"] == document
    assert calls[before:] == [("TrentService.Decrypt", RECOVERY)]
    assert scratch.read_bytes() == b"reserved"
    hybrid_log = (tmp_path / "hybrid-tls.log").read_text()
    classical_log = (tmp_path / "classical-tls.log").read_text()
    assert hybrid_log.count("POST SecP384r1MLKEM1024") == len(calls)
    assert "POST " not in classical_log


def test_kms_file_and_archive_recovery(require_native, tmp_path, kms, monkeypatch):
    ring, calls, denied, reply_key, bindings, recovery_env = kms
    writer = ring("writer", WRITER)
    backup = ring("backup", BACKUP, cipher="aes256-gcm")
    recovery = ring("recovery", RECOVERY, cipher="aes256-gcm")
    path, archive, destination = (tmp_path / name for name in ("original.aflite", "portable.afe", "recovered.aflite"))
    marker = secrets.token_hex(2048)
    with af.create(path, file_keyring=writer) as db:
        opened = len(calls)
        for i in range(24):
            db.batch_json({"inserts": {str(i): {"value": marker}}})
            assert db.lookup(str(i))["value"] == marker
        assert len(calls) == opened
        denied.add(BACKUP)
        failed = tmp_path / "failed.afe"
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(failed, keyring=backup)
        assert not failed.exists()
        denied.remove(BACKUP)
        before_export = len(calls)
        db.backup_to_file(archive, keyring=backup)
        assert archive.stat().st_size > 64 * 1024
        assert calls[before_export:] == [("TrentService.Encrypt", BACKUP)]
    assert ("TrentService.Encrypt", BACKUP) in calls
    assert ("TrentService.Encrypt", WRITER) in calls
    for file, offset, scope, arn in (
        (path, 8, "antfly/lite-file-key/v1", WRITER),
        (archive, 10, "antfly/backup-stream-key/v1", BACKUP),
    ):
        stored = file.read_bytes()
        assert marker.encode() not in stored
        suite = b"\x01\x00" if arn == WRITER else b"\x02\x00"
        assert b"AFSE" + suite * 2 in stored[:8192]
        object_id = stored[offset : offset + 16].hex()
        framed = json.dumps(["antfly-wrapping-key-v1", scope, object_id, 1, arn], separators=(",", ":")).encode()
        assert bindings[arn] == {hashlib.sha256(framed).hexdigest()}

    before = len(calls)
    invalid = tmp_path / "invalid.json"
    config = json.loads(writer.read_text())
    remote = config["keys"][0]["aws_kms"]
    endpoint = remote["endpoint"]
    for replacement in (endpoint.replace("https:", "http:"), endpoint + "/forward", endpoint + "?route=elsewhere"):
        remote["endpoint"] = replacement
        invalid.write_text(json.dumps(config))
        with pytest.raises(af.errors.AntflyError):
            af.open(path, file_keyring=invalid)
    remote["endpoint"] = endpoint
    del remote["ca_file"]
    invalid.write_text(json.dumps(config))
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=invalid)
    assert len(calls) == before
    # Selecting AES for future writes still opens the existing legacy file.
    writer = ring("writer", WRITER, cipher="aes256-gcm")
    with af.open_readonly(path, file_keyring=writer) as db:
        assert db.lookup("0") == {"value": marker}
    reply_key[WRITER] = BACKUP
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=writer)
    reply_key.clear()
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(name, recovery_env[name])
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=writer)
    before = len(calls)
    with pytest.raises(af.errors.AntflyError):
        af.open(path, file_keyring=recovery)
    assert len(calls) == before  # An ARN absent from the operator's keyring never reaches KMS.
    path.unlink()
    writer.unlink()
    # The archive's authenticated version selects AES even without a writer preference.
    backup = ring("backup", BACKUP)
    with af.create(destination, file_keyring=recovery) as db:
        denied.add(BACKUP)
        with pytest.raises(af.errors.AntflyError):
            db.import_encrypted_file(archive, keyring=backup, staging_dir=tmp_path)
        assert not list(tmp_path.glob(".antfly-restore-*"))
        denied.remove(BACKUP)
        before_restore = len(calls)
        db.import_encrypted_file(archive, keyring=backup, staging_dir=tmp_path)
        assert calls[before_restore:].count(("TrentService.Decrypt", BACKUP)) == 1
    denied.add(BACKUP)
    assert b"AFSE\x02\x00\x02\x00" in destination.read_bytes()[:8192]
    with af.open_readonly(destination, file_keyring=recovery) as db:
        assert db.check()["valid"]
        for i in range(24):
            assert db.lookup(str(i)) == {"value": marker}


def test_kms_directory_primaries_bind_owners_and_recover_into_fresh_keys(require_native, tmp_path, kms):
    ring, calls, denied, _, bindings, _ = kms
    writer = ring("directory", WRITER)
    archive_key = ring("archive", BACKUP)
    recovery = ring("restored", RECOVERY)
    source, destination, archive = (tmp_path / name for name in ("source", "destination", "backup.afe"))
    stage = tmp_path / "stage"
    stage.write_bytes(b"no archive scratch")
    options = dict(storage=af.Storage.DIRECTORY, directory_owner="source-id", directory_keyring=writer)
    with af.open(source, **options) as db:
        db.create_table("patients", {})
        with db.open_table("patients") as table:
            mounted = len(calls)
            denied.add(WRITER)
            for value in range(8):
                table.batch_json({"inserts": {str(value): {"ordinal": value}}})
                assert table.lookup(str(value))["ordinal"] == value
            assert len(calls) == mounted
            db.backup_to_file(archive, keyring=archive_key)
    root_context = json.dumps(
        ["antfly-wrapping-key-v1", "antfly/directory-primary-key/v1", "source-id", 1, WRITER],
        separators=(",", ":"),
    ).encode()
    assert hashlib.sha256(root_context).hexdigest() in bindings[WRITER]
    assert len(bindings[WRITER]) == 2
    with pytest.raises(af.errors.AntflyError):
        af.open(source, **options)
    opts = dict(storage=af.Storage.DIRECTORY, directory_owner="destination-id", directory_keyring=recovery)
    damaged = tmp_path / "truncated.afe"
    damaged.write_bytes(archive.read_bytes()[:-1])
    with af.open(destination, **opts) as restored:
        with pytest.raises(af.errors.InvalidArgumentError):
            restored.import_encrypted_file(damaged, keyring=archive_key, staging_dir=stage)
        assert "patients" not in restored.list_tables()
        restored.import_encrypted_file(archive, keyring=archive_key, staging_dir=stage)
    reopened = len(calls)
    with af.open(destination, **opts) as restored, restored.open_table("patients") as table:
        for value in range(8):
            assert table.lookup(str(value))["ordinal"] == value
    assert calls[reopened:] == [("TrentService.Decrypt", RECOVERY)] * 2
    assert len(bindings[RECOVERY]) == 2
    assert stage.read_bytes() == b"no archive scratch"


def test_packaged_directory_rewrap_uses_three_kms_requests(require_native, tmp_path, kms):
    binary = os.environ.get("ANTFLY_BINARY")
    if binary is None:
        local = Path(__file__).resolve().parents[4] / "zig/zig-out/bin/antfly"
        if not local.is_file():
            pytest.skip("set ANTFLY_BINARY to run packaged directory rotation")
        binary = str(local)
    ring, calls, denied, _, _, _ = kms
    writer = ring("writer", WRITER)
    recovery = ring("recovery", RECOVERY, cipher="aes256-gcm")
    root = tmp_path / "primary"
    options = dict(storage=af.Storage.DIRECTORY, directory_owner="rotation-fixture")
    with af.open(root, directory_keyring=writer, **options) as db:
        db.batch_json({"inserts": {"patient": {"version": 1}}})
    envelope = root / "directory.key"
    original = envelope.read_bytes()
    assert original[:8] == b"AFSE\x01\x00\x01\x00"
    command = [binary, "storage", "rewrap-directory-primary", root, options["directory_owner"], writer, recovery]
    # An old decrypt entry in the replacement keyring must not count as having
    # rotated to its active recipient.
    config = json.loads(recovery.read_text())
    config["keys"].extend(json.loads(writer.read_text())["keys"])
    recovery.write_text(json.dumps(config))
    denied.add(RECOVERY)
    assert subprocess.run(command, capture_output=True, timeout=120).returncode != 0
    assert envelope.read_bytes() == original
    with af.open(root, directory_keyring=writer, **options) as db:
        assert db.lookup("patient")["version"] == 1
    denied.remove(RECOVERY)
    calls.clear()
    subprocess.run(command, check=True, timeout=120)
    assert calls == [
        ("TrentService.Decrypt", WRITER),
        ("TrentService.Encrypt", RECOVERY),
        ("TrentService.Decrypt", RECOVERY),
    ]
    published = envelope.read_bytes()
    assert published[:8] == b"AFSE\x02\x00\x02\x00"
    assert published != original
    writer.unlink()
    denied.add(WRITER)
    calls.clear()
    subprocess.run(command, check=True, timeout=120)
    assert calls == [("TrentService.Decrypt", RECOVERY)]
    assert envelope.read_bytes() == published
    wrong_owner = [*command[:4], "different-owner", *command[5:]]
    assert subprocess.run(wrong_owner, capture_output=True, timeout=120).returncode != 0
    assert envelope.read_bytes() == published
    with af.open(root, directory_keyring=recovery, **options) as db:
        assert db.lookup("patient")["version"] == 1
        calls.clear()
        assert subprocess.run(command, capture_output=True, timeout=120).returncode != 0
        assert calls == []
        db.batch_json({"inserts": {"patient": {"version": 2}}})
    with af.open(root, directory_keyring=recovery, **options) as db:
        assert db.lookup("patient")["version"] == 2


@pytest.mark.parametrize("failure", ["before-copy", "staged", "cancel-staged", "published", "older-writer"])
def test_managed_file_rewrap_resumes_after_kms_failure(require_native, tmp_path, kms, kms_reject, failure):
    before_copy = failure == "before-copy"
    cancel_staged = failure == "cancel-staged"
    published = failure == "published"
    previous = os.environ.get("ANTFLY_PRE_REWRAP_LIBRARY") if failure == "older-writer" else None
    if failure == "older-writer" and not previous:
        pytest.skip("set ANTFLY_PRE_REWRAP_LIBRARY to a library built before resumable file rewrap")
    ring, calls, denied, _, _, _ = kms
    file_keys = ring("writer", WRITER)
    recovery = ring("recovery", RECOVERY)
    config = json.loads(file_keys.read_text())
    config["keys"].extend(json.loads(recovery.read_text())["keys"])
    file_keys.write_text(json.dumps(config))
    field_keys = tmp_path / "field.json"
    field_keys.write_text(json.dumps({"active": "field", "keys": [{"id": "field", "key": secrets.token_hex(32)}]}))
    field_keys.chmod(0o600)
    archive_key = write_ring(tmp_path / "archive.keys")
    archive = tmp_path / "selected.afe"
    secret = secrets.token_bytes(32)
    path = tmp_path / "main"
    files = path / "embedded" / "tables"
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(file_keys),
        "field_keyring": str(field_keys),
    }
    schema = {
        "storage_mode": "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": "reader",
            "write_role": "writer",
            "decrypt_role": "doctor",
        },
    }

    def try_previous_writer(*, fenced):
        script = """
import json, sys
import antfly_embedded as af

path, options, secret, write, key, value, fenced = json.load(sys.stdin)
try:
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=bytes.fromhex(secret))
        db.protected_table("reports").put(write, key, value)
except af.errors.AntflyError:
    if not fenced:
        raise
else:
    assert not fenced, "previous writer bypassed the rewrap write fence"
"""
        subprocess.run(
            [sys.executable, "-c", script],
            input=json.dumps(
                [
                    str(path),
                    options,
                    secret.hex(),
                    _proof(secret, policy, ["writer"], "write", relational=False).decode(),
                    "older-writer",
                    value,
                    fenced,
                ]
            ),
            env={
                **os.environ,
                "ANTFLY_LIBRARY": str(Path(previous).resolve()),
                "PYTHONPATH": str(Path(af.__file__).resolve().parents[1]),
            },
            text=True,
            check=True,
            timeout=30,
        )

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        value = {"notes": "private", "v": 1}
        table.put(_proof(secret, policy, ["writer"], "write", relational=False), "one", value)

    if previous:
        try_previous_writer(fenced=False)

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        rejected = []

        def reject_staged_open(operation, key_id):
            if operation == "TrentService.Decrypt" and key_id == RECOVERY:
                if candidate := next(files.glob(f"{policy['table_id']}-*.aflite"), None):
                    rejected.append(candidate)
                    return len(rejected) >= (2 if published else 1)
            return False

        if before_copy:
            denied.add(RECOVERY)
        else:
            kms_reject.append(reject_staged_open)
        with pytest.raises(af.errors.AntflyError):
            table.rewrap_key("file", RECOVERY, operator_secret=secret)
        pending = table.policy()["file_rewrap"]
        assert pending["source_fenced"] and pending["published"] == published
        suffix = bytes(pending["successor"]["version"]).hex()
        generations = table.file_inventory(operator_secret=secret)["file_generations"]
        assert {item["version"]: (item["role"], item["presence"]) for item in generations} == {
            None: ("retired" if published else "active", "file"),
            suffix: ("active" if published else "pending", "missing" if before_copy else "file"),
        }
        candidate = files / f"{policy['table_id']}-{suffix}.aflite"
        if not before_copy:
            assert rejected and all(entry == candidate for entry in rejected)
            inode = candidate.stat().st_ino
        kms_reject.clear()

    if previous:
        before = len(calls)
        try_previous_writer(fenced=True)
        assert len(calls) == before

    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        table = db.protected_table("reports")
        assert table.policy()["file_rewrap"] == pending
        with pytest.raises(af.errors.AntflyError):
            db.backup_to_file(archive, keyring=archive_key, tables=["reports"])
        assert not archive.exists()
        read = _proof(secret, policy, ["reader", "doctor"], "read", relational=False)
        assert table.get(read, "one", decrypt=True) == (value, None)
        with pytest.raises(af.errors.AntflyError):
            table.put(_proof(secret, policy, ["writer"], "write", relational=False), "two", value)
        with pytest.raises(af.errors.AntflyError):
            table.rewrap_key("file", BACKUP, operator_secret=secret)
        if before_copy or cancel_staged:
            denied.add(RECOVERY)
            calls.clear()
            assert table.rewrap_key("file", RECOVERY, operator_secret=secret, cancel=True)
            assert not any(key_id == RECOVERY for _, key_id in calls)
            assert candidate.exists() == cancel_staged
            assert "file_rotation" not in table.policy()
            assert not table.rewrap_key("file", RECOVERY, operator_secret=secret, cancel=True)
        else:
            if published:
                with pytest.raises(af.errors.AntflyError):
                    table.rewrap_key("file", RECOVERY, operator_secret=secret, cancel=True)
            before = calls.count(("TrentService.Encrypt", RECOVERY))
            assert table.rewrap_key("file", RECOVERY, operator_secret=secret)
            assert calls.count(("TrentService.Encrypt", RECOVERY)) == before
            assert candidate.stat().st_ino == inode
            assert table.policy()["file_rotation"] == pending["successor"]
            assert not table.rewrap_key("file", RECOVERY, operator_secret=secret)
        assert "file_rewrap" not in table.policy()
        table.put(_proof(secret, policy, ["writer"], "write", relational=False), "two", value)
        assert table.get(read, "two", decrypt=True) == (value, None)
        db.backup_to_file(archive, keyring=archive_key, tables=["reports"])
        assert archive.is_file()

    if previous:
        try_previous_writer(fenced=False)

    if cancel_staged:
        with af.open(path, storage=af.Storage.DIRECTORY) as db:
            db.configure_protected_tables(options, signing_secret=secret)
            table = db.protected_table("reports")
            assert table.file_inventory(operator_secret=secret)["file_generations"][1] == {
                "version": suffix,
                "role": "cancelled",
                "presence": "file",
            }
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(suffix, operator_secret=secret)
            assert candidate.stat().st_ino == inode
            denied.remove(RECOVERY)
            assert table.rewrap_key("file", RECOVERY, operator_secret=secret)
            active_suffix = bytes(table.policy()["file_rotation"]["version"]).hex()
            active = files / f"{policy['table_id']}-{active_suffix}.aflite"
            preserved = candidate.with_suffix(".kept")
            candidate.rename(preserved)
            shutil.copyfile(active, candidate)
            # This file has the same scoped file ID and wrapping keys.
            # It has no fence for the cancelled reservation.
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(suffix, operator_secret=secret)
            with pytest.raises(af.errors.AntflyError):
                table.reclaim_retired_file(None, operator_secret=secret)
            preserved.replace(candidate)
            table.verify_retired_file(suffix, operator_secret=secret)
            assert table.reclaim_retired_file(suffix, operator_secret=secret)
            assert not table.reclaim_retired_file(suffix, operator_secret=secret)
            assert not candidate.exists()
            assert table.get(read, "two", decrypt=True) == (value, None)
