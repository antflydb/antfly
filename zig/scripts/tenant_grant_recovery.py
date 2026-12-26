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

# /// script
# requires-python = ">=3.11"
# dependencies = ["requests>=2.31", "cryptography>=51"]
# ///
"""Reissue current grants on a private recovery target using an issuer-signed list."""

import argparse
import base64
import hashlib
import json
import os
import secrets
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

import requests

TABLE = "tenant_grants"
FORMAT = "antfly-grant-recovery-v1"
LIVE_FORMAT = "antfly-grant-recovery-live-v1"
MANIFEST_CONTEXT = b"antfly-grant-recovery-v1"
PROOF_CONTEXT = b"antfly-grant-current-v1"
SIGNATURE_BYTES = 4627
DIGEST_BYTES = hashlib.sha256().digest_size
NONCE_BYTES = 32
CHALLENGE_BYTES = DIGEST_BYTES + NONCE_BYTES


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate manifest member")
    return obj


def integer(value):
    return type(value) is int and 0 <= value < 2**64


def grant_key(tenant, principal):
    def encode(value):
        if not isinstance(value, str) or not value or "\x00" in value:
            raise ValueError("invalid grant identity")
        return base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")

    key = f"v1/{encode(tenant)}/{encode(principal)}"
    if len(tenant.encode()) > 256:
        raise ValueError("invalid tenant length")
    return key


def check_expiry(expiry):
    if not integer(expiry) or expiry <= time.time():
        raise ValueError("expired recovery manifest")


def require_issuer_key(key):
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PublicKey

    if not isinstance(key, MLDSA87PublicKey):
        raise TypeError("expected an ML-DSA-87 issuer key")
    return key


def issuer_key(public_key):
    from cryptography.hazmat.primitives.serialization import load_pem_public_key

    return require_issuer_key(load_pem_public_key(public_key))


def verify_manifest(raw, signature, public_key):
    issuer_key(public_key).verify(signature, raw, context=MANIFEST_CONTEXT)
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)


def prepare(
    manifest, base, table_id, epoch, *, collect_versions=False, allow_identities=False
):
    target = urlsplit(base)
    if (
        not target.hostname
        or target.username is not None
        or target.query
        or target.fragment
        or (
            target.scheme != "https"
            and not (
                target.scheme == "http"
                and target.hostname in ("127.0.0.1", "::1", "localhost")
            )
        )
    ):
        raise ValueError("use an HTTPS API root or loopback")
    # Epoch zero is the default for grants predating an explicit recovery
    # epoch. A valid issuer signature must never reauthorize that default.
    if not integer(epoch) or not epoch:
        raise ValueError("expected a fresh grant epoch")
    if not integer(table_id) or not table_id:
        raise ValueError("expected a positive grant table ID")
    if set(manifest) != {
        "format",
        "api_root",
        "table_id",
        "grant_epoch",
        "expires",
        "grants",
    } or (
        manifest["format"] != FORMAT
        or manifest["api_root"] != base
        or not integer(manifest["table_id"])
        or manifest["table_id"] != table_id
        or not integer(manifest["grant_epoch"])
        or manifest["grant_epoch"] != epoch
        or not isinstance(manifest["grants"], list)
    ):
        raise ValueError("unexpected recovery target or format")
    check_expiry(manifest["expires"])
    return prepare_grants(manifest["grants"], epoch, collect_versions, allow_identities)


def prepare_grants(grants, epoch, collect_versions=True, allow_identities=False):
    if not isinstance(grants, list):
        raise TypeError("expected a list of grants")
    records = {}
    fields = {"tenant", "principal", "grant"}
    if not collect_versions:
        fields.add("version")
    for item in grants:
        identity_only = allow_identities and set(item) == fields - {"grant"}
        if not identity_only and set(item) != fields:
            raise ValueError("unexpected grant record")
        key = grant_key(item["tenant"], item["principal"])
        version = item.get("version")
        if key in records or (
            not collect_versions and (not integer(version) or not version)
        ):
            raise ValueError("duplicate identity or missing version")
        if identity_only:
            records[key] = (version, None)
            continue
        grant = item["grant"]
        if not isinstance(grant, dict) or (
            grant.get("enabled") is not True
            or "grant_epoch" in grant
            or not integer(grant.get("revision"))
            or not grant["revision"]
            or not isinstance(grant.get("audience_id"), str)
            or not grant["audience_id"]
        ):
            raise ValueError("expected a current enabled grant")
        withdrawn = grant.get("withdrawn", [])
        if (
            not isinstance(withdrawn, list)
            or len(withdrawn) > 128
            or any(
                not isinstance(value, str)
                or not 1 <= len(value.encode()) <= 256
                or "\x00" in value
                for value in (grant["audience_id"], *withdrawn)
            )
        ):
            raise ValueError("invalid grant audience or withdrawn evidence IDs")
        doc = {**grant, "grant_epoch": epoch}
        if len(json.dumps(doc, allow_nan=False, separators=(",", ":")).encode()) > 2048:
            raise ValueError("grant exceeds server limit")
        records[key] = (version, doc)
    return records


def get(session, url):
    response = session.get(url, timeout=15, allow_redirects=False)
    if response.status_code != 200:
        raise RuntimeError(f"recovery read failed (HTTP {response.status_code})")
    return response


def read_grant(session, endpoint, key):
    row = get(session, endpoint + "/documents/" + quote(key, safe=""))
    version = int(row.headers["X-Antfly-Version"])
    if not integer(version) or not version:
        raise RuntimeError("invalid stored version")
    return row, version


def require_table(session, endpoint, table_id):
    if int(get(session, endpoint).json()["table_id"]) != table_id:
        raise RuntimeError("grant table identity changed")


def collect(session, manifest, base, table_id, epoch):
    """Only add conditional versions. The issuer supplies the complete allowlist."""
    keys = prepare(
        manifest, base, table_id, epoch, collect_versions=True, allow_identities=True
    )
    endpoint = f"{base}/tables/{TABLE}"
    require_table(session, endpoint, table_id)
    grants = []
    for item, key in zip(manifest["grants"], keys, strict=True):
        check_expiry(manifest["expires"])
        _, version = read_grant(session, endpoint, key)
        grants.append({**item, "version": version})
    require_table(session, endpoint, table_id)
    check_expiry(manifest["expires"])
    return {**manifest, "grants": grants}


def issue(proposal, decisions, base, table_id, epoch):
    """The target supplies only concurrency preconditions, never permissions."""
    versions = prepare(proposal, base, table_id, epoch, allow_identities=True)
    allowed = prepare(decisions, base, table_id, epoch, collect_versions=True)
    if allowed.keys() - versions.keys():
        raise ValueError("missing destination version for a current grant")
    result = []
    for record, key in zip(decisions["grants"], allowed, strict=True):
        result.append({**record, "version": versions[key][0]})
    return {
        **decisions,
        "expires": min(proposal["expires"], decisions["expires"]),
        "grants": result,
    }


def write_private(path, data):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "wb") as output:
        output.write(data)


def require_signing_key(key):
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    if not isinstance(key, MLDSA87PrivateKey):
        raise TypeError("expected an ML-DSA-87 signing key")
    return key


def signing_key(key_path):
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    return require_signing_key(
        load_pem_private_key(key_path.read_bytes(), password=None)
    )


def sign_decisions(proposal, decisions, key_path, output, target):
    def read(path):
        return json.loads(path.read_bytes(), object_pairs_hook=unique_object)

    manifest = issue(read(proposal), read(decisions), *target)
    raw = json.dumps(manifest, allow_nan=False, indent=2).encode()
    signature = signing_key(key_path).sign(raw, context=MANIFEST_CONTEXT)
    write_private(output, raw)
    write_private(Path(str(output) + ".sig"), signature)


def reissue(session, manifest, base, table_id, epoch, *, check_current=None):
    # Validate the complete input before the first request. Never derive
    # enabled flags, revision, publication or ACLs from the recovered bytes.
    records = prepare(manifest, base, table_id, epoch)
    endpoint = f"{base}/tables/{TABLE}"

    def pending(key, version, doc):
        row, current = read_grant(session, endpoint, key)
        if current == version:
            return True
        if current > version and json.dumps(row.json(), sort_keys=True) == json.dumps(
            doc, sort_keys=True
        ):
            return False
        raise RuntimeError("grant changed since issue, obtain a fresh authorization")

    keys = list(records)
    for start in range(0, len(keys), 100):
        check_expiry(manifest["expires"])
        require_table(session, endpoint, table_id)
        inserts = {}
        reads = []
        for key in keys[start : start + 100]:
            version, doc = records[key]
            if pending(key, version, doc):
                inserts[key] = doc
                reads.append({"table": TABLE, "key": key, "version": str(version)})
        if not inserts:
            continue
        if check_current:
            check_current()
        check_expiry(manifest["expires"])
        result = session.post(
            base + "/transactions/commit",
            json={
                "read_set": reads,
                "tables": {TABLE: {"inserts": inserts}},
                "sync_level": "write",
            },
            timeout=30,
            allow_redirects=False,
        )
        if result.status_code != 200 or result.json().get("status") != "committed":
            raise RuntimeError(
                f"grant transaction unconfirmed (HTTP {result.status_code})"
            )
        for key in inserts:
            if pending(key, *records[key]):
                raise RuntimeError("unconfirmed grant version")
    require_table(session, endpoint, table_id)
    if check_current:
        check_current()
    check_expiry(manifest["expires"])
    return len(keys)


def check_authority(url, key, digest):
    require_issuer_key(key)
    if len(digest) != DIGEST_BYTES:
        raise ValueError("expected a SHA-256 manifest digest")
    # Never forward operator credentials or environment authentication.
    root = urlsplit(url)
    if (
        not root.hostname
        or root.username is not None
        or root.query
        or root.fragment
        or not (
            root.scheme == "https"
            or (root.scheme == "http" and root.hostname == "127.0.0.1")
        )
    ):
        raise ValueError("expected an HTTPS issuer URL or loopback")
    challenge = digest + secrets.token_bytes(NONCE_BYTES)
    started = time.monotonic()
    with requests.Session() as session:
        session.trust_env = False
        with session.post(
            url, data=challenge, timeout=5, allow_redirects=False, stream=True
        ) as reply:
            if (
                reply.status_code != 200
                or "Transfer-Encoding" in reply.headers
                or reply.headers.get("Content-Length") != str(SIGNATURE_BYTES)
            ):
                raise RuntimeError("issuer has not confirmed the current authorization")
            key.verify(
                reply.raw.read(SIGNATURE_BYTES), challenge, context=PROOF_CONTEXT
            )
    if time.monotonic() - started > 5:
        raise RuntimeError("issuer response took too long")


def apply_signed(
    session, manifest_path, signature_path, key_path, target, authority_url=None
):
    raw = manifest_path.read_bytes()
    signature = signature_path.read_bytes()
    public = key_path.read_bytes()
    manifest = verify_manifest(raw, signature, public)
    live = manifest["format"] == LIVE_FORMAT
    if live != bool(authority_url):
        raise ValueError(
            "a live manifest and --authority-url must be supplied together"
        )
    digest = hashlib.sha256(raw).digest()
    key = issuer_key(public)

    def check_files():
        if (
            signature_path.read_bytes() != signature
            or manifest_path.read_bytes() != raw
            or key_path.read_bytes() != public
        ):
            raise RuntimeError("issuer records changed, keep the destination closed")

    def current():
        check_files()
        if live:
            check_authority(authority_url, key, digest)
            # The issuer round trip can overlap a locally published
            # withdrawal, even on the last check of an idempotent retry.
            check_files()

    if live:
        # Only this path may consume the live envelope. The offline path
        # and the normal reissue helper reject its format.
        manifest = {**manifest, "format": FORMAT}
        prepare(manifest, *target)
        current()
    return reissue(session, manifest, *target, check_current=current)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-root", required=True)
    parser.add_argument("--table-id", type=int, required=True)
    parser.add_argument("--grant-epoch", type=int, required=True)
    parser.add_argument(
        "--collect-versions",
        type=Path,
        metavar="OUTPUT",
        help="read versions for an unsigned list and write a new file for issuer review",
    )
    parser.add_argument("--issuer-key", type=Path)
    parser.add_argument("--authority-url", help="live issuer confirmation endpoint")
    parser.add_argument("--signature", type=Path)
    parser.add_argument(
        "--issue",
        type=Path,
        metavar="OUTPUT",
        help="on the issuer, sign current decisions with destination version preconditions",
    )
    parser.add_argument("--decisions", type=Path)
    parser.add_argument("--signing-key", type=Path)
    parser.add_argument("--user")
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    if args.grant_epoch <= 0:
        parser.error("supply a fresh positive grant epoch for this recovery")
    target = args.api_root, args.table_id, args.grant_epoch
    if args.issue:
        if (
            not args.decisions
            or not args.signing_key
            or args.collect_versions
            or args.user
            or args.issuer_key
            or args.authority_url
            or args.signature
        ):
            parser.error(
                "issuance requires only the proposal, target, decisions and signing key"
            )
        sign_decisions(
            args.manifest, args.decisions, args.signing_key, args.issue, target
        )
        return
    if args.signing_key or args.decisions or not args.user:
        parser.error(
            "destination commands require --user and cannot accept a signing key or decisions"
        )
    with requests.Session() as session:
        session.auth = (args.user, os.environ["ANTFLY_RECOVERY_PASSWORD"])
        if args.collect_versions:
            if args.signature or args.issuer_key or args.authority_url:
                parser.error("version collection only accepts an unsigned list")
            source = json.loads(
                args.manifest.read_bytes(), object_pairs_hook=unique_object
            )
            doc = collect(session, source, *target)
            raw = json.dumps(doc, allow_nan=False, indent=2).encode()
            write_private(args.collect_versions, raw)
            return
        if not args.signature or not args.issuer_key:
            parser.error("reissue requires the issuer key and signature")
        count = apply_signed(
            session,
            args.manifest,
            args.signature,
            args.issuer_key,
            target,
            args.authority_url,
        )
    print(f"Confirmed {count} grants")


if __name__ == "__main__":
    main()
