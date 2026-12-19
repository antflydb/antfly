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
# dependencies = ["requests>=2.31", "cryptography>=42"]
# ///
"""Reissue current grants on a private recovery target using an issuer-signed list."""

import argparse
import base64
import json
import os
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

import requests

TABLE = "tenant_grants"
FORMAT = "antfly-grant-recovery-v1"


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


def verify_manifest(raw, signature, public_key):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    from cryptography.hazmat.primitives.serialization import load_pem_public_key

    key = load_pem_public_key(public_key)
    if not isinstance(key, Ed25519PublicKey):
        raise TypeError("expected an Ed25519 issuer key")
    key.verify(signature, raw)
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
        or not table_id
        or not integer(manifest["grant_epoch"])
        or manifest["grant_epoch"] != epoch
        or not isinstance(manifest["grants"], list)
    ):
        raise ValueError("unexpected recovery target or format")
    check_expiry(manifest["expires"])
    records = {}
    fields = {"tenant", "principal", "grant"}
    if not collect_versions:
        fields.add("version")
    for item in manifest["grants"]:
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
    if not epoch:
        raise ValueError("expected a fresh grant epoch")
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


def sign_decisions(proposal, decisions, key_path, output, target):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    def read(path):
        return json.loads(path.read_bytes(), object_pairs_hook=unique_object)

    manifest = issue(read(proposal), read(decisions), *target)
    key = load_pem_private_key(key_path.read_bytes(), password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise TypeError("expected an Ed25519 signing key")
    raw = json.dumps(manifest, allow_nan=False, indent=2).encode()
    signature = key.sign(raw)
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
            if args.signature or args.issuer_key:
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
        raw = args.manifest.read_bytes()
        signature = args.signature.read_bytes()
        public = args.issuer_key.read_bytes()
        manifest = verify_manifest(raw, signature, public)

        def current():
            # A replacement or withdrawal in the live issuer feed must stop
            # this run, including a change during the final readback.
            if (
                args.signature.read_bytes() != signature
                or args.manifest.read_bytes() != raw
                or args.issuer_key.read_bytes() != public
            ):
                raise RuntimeError(
                    "issuer records changed, keep the destination closed"
                )

        count = reissue(session, manifest, *target, check_current=current)
    print(f"Confirmed {count} grants")


if __name__ == "__main__":
    main()
