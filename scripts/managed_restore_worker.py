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

"""Restore and cold-open managed tables in an isolated, time-limited process."""

import hashlib
import json
import sys
from pathlib import Path

from recovery.authority import open_pinned, pin_file, read_managed_proof
from recovery.evidence import (
    canonical_json_sha256 as recovery_json_sha256,
    unique_fields,
)


def checked_proof(probe, field):
    proof = read_managed_proof(pin_file(probe[field]))
    if hashlib.sha256(proof).hexdigest() != probe["proof_pins"][field]:
        raise ValueError("managed recovery proof changed after preflight")
    return proof


def check_public_projection(table, proof, probe):
    visible, hidden = table.get(proof, probe["key"])
    if hidden is not None or recovery_json_sha256(visible) != probe["public_sha256"]:
        raise ValueError("recovered public projection differs from expected digest")


def check_managed_recovery_rows(db, probes):
    for probe in probes:
        table = db.protected_table(probe["table"])
        proof = checked_proof(probe, "proof_file")
        if "public_proof_file" in probe:
            public = checked_proof(probe, "public_proof_file")
            from antfly_embedded.errors import InvalidArgumentError

            if public == proof:
                raise ValueError("expected independent public and decrypt proofs")
            check_public_projection(table, public, probe)
            try:
                table.get(public, probe["key"], decrypt=True)
            except InvalidArgumentError:
                # A failed read with an expired proof cannot establish denial.
                check_public_projection(table, public, probe)
            else:
                raise ValueError("public recovery grant allowed decryption")
        check_public_projection(table, proof, probe)
        expected_columns = probe["private_columns_sha256"]
        if expected_columns is None:
            decrypted, private = table.get(proof, probe["key"], decrypt=True)
            if private is not None:
                raise ValueError("unexpected private columns in document probe")
        else:
            decrypted, columns = table.get_columns(proof, probe["key"], decrypt=True)
            actual = {
                name: hashlib.sha256(value).hexdigest()
                for name, value in (columns or {}).items()
            }
            if actual != expected_columns:
                raise ValueError(
                    "recovered private columns differ from expected digests"
                )
        if recovery_json_sha256(decrypted) != probe["decrypted_json_sha256"]:
            raise ValueError("recovered decrypted value differs from expected digest")


def managed_restore(archive, archive_keyring, scratch, operator_path, archive_sha256):
    """Run the SDK inside the verifier's bounded child process."""
    import antfly_embedded as af

    with open_pinned(pin_file(operator_path)) as (stream, _):
        operator = stream.read(4097)
    if not 32 <= len(operator) <= 4096:
        raise ValueError("expected an operator secret of 32 to 4096 bytes")
    options, tables, ordinary_tables, *checks = json.load(
        sys.stdin, object_pairs_hook=unique_fields
    )
    mount = {"storage": af.Storage.DIRECTORY}
    if checks:
        mount.update(checks[0]["mount"])
    database = Path(scratch) / "database"
    with af.open(database, **mount) as db:
        db.configure_protected_tables(options, signing_secret=operator)
        initial_tables = set(db.list_tables())
        if initial_tables.intersection([*tables, *ordinary_tables]):
            raise ValueError("expected explicitly named tables")
        db.import_encrypted_file(
            archive,
            keyring=archive_keyring,
            staging_dir=scratch,
            source_sha256=archive_sha256,
        )
    with af.open(database, mode=af.OpenMode.READONLY, **mount) as db:
        db.configure_protected_tables(options, signing_secret=operator)
        if set(db.list_tables()) != initial_tables.union(tables, ordinary_tables):
            raise ValueError("restored table inventory differs")
        for name in ordinary_tables:
            # Generic handles reject protected tables even with authority mounted.
            with db.open_table(name):
                pass
        dependencies = [
            db.protected_table(name).key_dependencies(
                operator_secret=operator, include_descriptors=True
            )
            for name in tables
        ]
        if checks:
            probes = checks[0]["probes"]
            check_managed_recovery_rows(db, probes)
            return {"tables": dependencies, "verified_probe_count": len(probes)}
        return dependencies


if __name__ == "__main__":
    print(json.dumps(managed_restore(*sys.argv[1:])))
