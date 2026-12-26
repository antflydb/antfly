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
"""Maintain current recovery permissions outside the Antfly backup domain."""

import argparse
import hashlib
import json
import sqlite3
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import tenant_grant_recovery as recovery


@contextmanager
def transaction(path, *, write=False):
    mode = "rw" if write else "ro"
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=" + mode, uri=True)
    try:
        with db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
    finally:
        db.close()


def initialize(path, last_epoch):
    if not recovery.integer(last_epoch):
        raise ValueError("expected a known last grant epoch")
    recovery.write_private(path, b"")
    with transaction(path, write=True) as db:
        # Epochs are unsigned 64-bit values. Store their exact decimal text.
        db.execute("""CREATE TABLE authority (
            id INTEGER PRIMARY KEY CHECK (id=1), revision INTEGER NOT NULL,
            last_epoch TEXT NOT NULL, digest BLOB, expiry TEXT,
            decisions_expiry TEXT
        )""")
        db.execute("""CREATE TABLE grants (
            identity TEXT PRIMARY KEY, entry TEXT NOT NULL
        ) WITHOUT ROWID""")
        db.execute(
            "INSERT INTO authority VALUES (1, 0, ?, NULL, NULL, NULL)",
            (str(last_epoch),),
        )


def state(db, expected):
    revision, last, digest, expiry = db.execute(
        "SELECT revision, last_epoch, digest, decisions_expiry FROM authority WHERE id=1"
    ).fetchone()
    if revision != expected:
        raise ValueError("authority revision changed")
    return int(last), digest, int(expiry) if expiry else None


def update(path, expected, *, decisions=None, revoke=None, evidence=None):
    if (decisions is None) == (revoke is None) or (evidence is not None and not revoke):
        raise ValueError("supply one replacement or withdrawal")
    with transaction(path, write=True) as db:
        _, _, expiry = state(db, expected)
        if revoke is not None:
            key = recovery.grant_key(*revoke)
            row = db.execute(
                "SELECT entry FROM grants WHERE identity=?", (key,)
            ).fetchone()
            if not row:
                raise ValueError("unknown grant")
            if evidence is None:
                db.execute("DELETE FROM grants WHERE identity=?", (key,))
            else:
                entry = json.loads(row[0])
                withdrawn = entry["grant"].setdefault("withdrawn", [])
                if evidence not in withdrawn:
                    withdrawn.append(evidence)
                recovery.prepare_grants([entry], 0)
                db.execute(
                    "UPDATE grants SET entry=? WHERE identity=?",
                    (json.dumps(entry), key),
                )
        else:
            if set(decisions) != {"grants", "expires"}:
                raise ValueError("expected current grants and expiry")
            expiry = decisions["expires"]
            recovery.check_expiry(expiry)
            entries = decisions["grants"]
            keys = recovery.prepare_grants(entries, 0)
            db.execute("DELETE FROM grants")
            db.executemany(
                "INSERT INTO grants VALUES (?, ?)",
                (
                    (key, json.dumps(entry, allow_nan=False))
                    for key, entry in zip(keys, entries, strict=True)
                ),
            )
        # Even a later edit restoring identical decisions requires a new epoch.
        db.execute(
            "UPDATE authority SET revision=revision+1, decisions_expiry=?, digest=NULL, expiry=NULL WHERE id=1",
            (str(expiry),),
        )
    return expected + 1


def decision_list(db, expiry, target, *, identities_only=False):
    base, table_id, epoch = target
    if not expiry:
        raise ValueError("no current decisions")
    recovery.check_expiry(expiry)
    entries = []
    for (raw,) in db.execute("SELECT entry FROM grants ORDER BY identity"):
        entry = json.loads(raw)
        if identities_only:
            entry = {"tenant": entry["tenant"], "principal": entry["principal"]}
        entries.append(entry)
    return {
        "expires": expiry,
        "grants": entries,
        "format": recovery.FORMAT,
        "api_root": base,
        "table_id": table_id,
        "grant_epoch": epoch,
    }


def candidates(path, expected, target):
    with transaction(path) as db:
        last, _, expiry = state(db, expected)
        if target[2] <= last:
            raise ValueError("use a new grant epoch above the last issued value")
        identities = decision_list(db, expiry, target, identities_only=True)
    recovery.prepare(identities, *target, collect_versions=True, allow_identities=True)
    return identities


def authorize(path, expected, proposal, target):
    epoch = target[2]
    with transaction(path, write=True) as db:
        last, previous, expiry = state(db, expected)
        decisions = decision_list(db, expiry, target)
        manifest = recovery.issue(proposal, decisions, *target)
        raw = json.dumps(
            {**manifest, "format": recovery.LIVE_FORMAT}, allow_nan=False, indent=2
        ).encode()
        digest = hashlib.sha256(raw).digest()
        if epoch < last or (epoch == last and digest != previous):
            raise ValueError("use a new grant epoch above the last issued value")
        db.execute(
            "UPDATE authority SET last_epoch=?, digest=?, expiry=? WHERE id=1",
            (str(epoch), digest, str(manifest["expires"])),
        )
    return raw


def current_proof(path, key, challenge):
    recovery.require_signing_key(key)
    if len(challenge) != recovery.CHALLENGE_BYTES:
        raise ValueError("invalid challenge")
    with transaction(path) as db:
        digest, expiry = db.execute(
            "SELECT digest, expiry FROM authority WHERE id=1"
        ).fetchone()
        if digest != challenge[: recovery.DIGEST_BYTES] or int(expiry) <= time.time():
            return None
        return key.sign(challenge, context=recovery.PROOF_CONTEXT)


def confirmation_server(path, key, port):
    """Bind only to loopback. Remote operators supply their own TLS front end."""

    recovery.require_signing_key(key)

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(5)
            super().setup()

        def log_message(self, *args):
            pass

        def do_POST(self):
            if (
                self.path != "/current"
                or self.headers.get_all("Content-Length")
                != [str(recovery.CHALLENGE_BYTES)]
                or "Transfer-Encoding" in self.headers
            ):
                self.send_error(400)
                return
            try:
                proof = current_proof(
                    path, key, self.rfile.read(recovery.CHALLENGE_BYTES)
                )
            except (sqlite3.Error, OSError, ValueError, TypeError):
                self.send_error(503)
                return
            if proof is None:
                self.send_error(409)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(proof)))
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(proof)

    return HTTPServer(("127.0.0.1", port), Handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init").add_argument("--last-epoch", type=int, required=True)
    commands.add_parser("status")
    replace = commands.add_parser("replace")
    replace.add_argument("decisions", type=Path)
    revoke = commands.add_parser("revoke")
    revoke.add_argument("--tenant", required=True)
    revoke.add_argument("--principal", required=True)
    revoke.add_argument(
        "--evidence",
        help="withdraw one evidence ID while retaining the rest of the grant",
    )
    export = commands.add_parser("candidates")
    issue = commands.add_parser("issue")
    issue.add_argument("proposal", type=Path)
    for command in (export, issue):
        command.add_argument("output", type=Path)
        command.add_argument("--api-root", required=True)
        command.add_argument("--table-id", type=int, required=True)
        command.add_argument("--grant-epoch", type=int, required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--port", type=int, default=8108)
    for command in (replace, revoke, export, issue):
        command.add_argument("--expected-revision", type=int, required=True)
    for command in (issue, serve):
        command.add_argument("--signing-key", type=Path, required=True)
    args = parser.parse_args()
    path = args.database

    def read(source):
        return json.loads(source.read_bytes(), object_pairs_hook=recovery.unique_object)

    if args.command == "init":
        initialize(path, args.last_epoch)
    elif args.command == "status":
        with transaction(path) as db:
            rev, epoch, expiry = db.execute(
                "SELECT revision, last_epoch, expiry FROM authority WHERE id=1"
            ).fetchone()
            print(
                json.dumps(
                    {
                        "revision": rev,
                        "last_epoch": int(epoch),
                        "manifest_expires": int(expiry) if expiry else None,
                    }
                )
            )
    elif args.command == "replace":
        print(update(path, args.expected_revision, decisions=read(args.decisions)))
    elif args.command == "revoke":
        print(
            update(
                path,
                args.expected_revision,
                revoke=(args.tenant, args.principal),
                evidence=args.evidence,
            )
        )
    elif args.command == "candidates":
        target = args.api_root, args.table_id, args.grant_epoch
        identities = candidates(path, args.expected_revision, target)
        recovery.write_private(args.output, json.dumps(identities, indent=2).encode())
    elif args.command == "issue":
        signature = Path(str(args.output) + ".sig")
        if args.output.exists() or signature.exists():
            parser.error("choose new output and signature paths")
        key = recovery.signing_key(args.signing_key)
        target = args.api_root, args.table_id, args.grant_epoch
        raw = authorize(path, args.expected_revision, read(args.proposal), target)
        recovery.write_private(args.output, raw)
        recovery.write_private(
            signature, key.sign(raw, context=recovery.MANIFEST_CONTEXT)
        )
    elif args.command == "serve":
        with confirmation_server(
            path, recovery.signing_key(args.signing_key), args.port
        ) as server:
            server.serve_forever()


if __name__ == "__main__":
    main()
