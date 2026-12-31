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

from recovery import operation_control
from recovery.authority import open_pinned, pin_file, read_managed_proof
from recovery.generations import current_generations, scratch_identity
from recovery.key_dependency import confirm_active_dependencies
from recovery.evidence import (
    canonical_json_sha256 as recovery_json_sha256,
    unique_fields,
)


def read_restore_request():
    budget = operation_control.current()
    if budget is None:
        raise ValueError("restore worker requires a controller budget")
    raw = operation_control.read_stream(
        sys.stdin.fileno(),
        budget.deadline,
        budget.memory_bytes // 8,
        oversized="restore request exceeds memory budget",
    )
    request = json.loads(raw, object_pairs_hook=unique_fields)
    if type(request) is not list or len(request) not in (3, 4):
        raise ValueError("invalid restore request")
    if len(request) == 4 and len(request[3]["probes"]) > budget.max_rows:
        raise ValueError("restore checks exceed row budget")
    budget.check()
    return request


def checked_proof(probe, field):
    proof = read_managed_proof(pin_file(probe[field]))
    if hashlib.sha256(proof).hexdigest() != probe["proof_pins"][field]:
        raise ValueError("managed recovery proof changed after preflight")
    return proof


def _read_projection(read, proof, key, *, decrypt=False):
    """Stop between grants, even when the previous read was a denial."""
    operation_control.check()
    try:
        return read(proof, key, decrypt=decrypt)
    finally:
        operation_control.check()


def check_public_projection(read, proof, probe):
    visible, hidden = _read_projection(read, proof, probe["key"])
    if hidden is not None or recovery_json_sha256(visible) != probe["public_sha256"]:
        raise ValueError("recovered public projection differs from expected digest")


def check_decrypt_grant_projection(read, proof, probe):
    # Signed document and SQL projection grants only authorize decrypt=True.
    # Their public control must come from a separate, live read-only grant.
    if not probe.get("projected_decrypt", False):
        return check_public_projection(read, proof, probe)
    from antfly_embedded.errors import InvalidArgumentError

    try:
        _read_projection(read, proof, probe["key"])
    except InvalidArgumentError as exc:
        if exc.message != "Forbidden":
            raise
    else:
        raise ValueError("projected grant allowed an ordinary read")


def check_managed_recovery_rows(db, probes):
    for probe in probes:
        operation_control.check()
        table = db.protected_table(probe["table"])
        # Exercise the same projection and permission checks for both grants.
        expected_columns = probe["private_columns_sha256"]
        read = table.get if expected_columns is None else table.get_columns
        proof = checked_proof(probe, "proof_file")
        if "public_proof_file" in probe:
            public = checked_proof(probe, "public_proof_file")
            from antfly_embedded.errors import InvalidArgumentError

            if public == proof:
                raise ValueError("expected independent public and decrypt proofs")
            check_public_projection(read, public, probe)
            try:
                _read_projection(read, public, probe["key"], decrypt=True)
            except InvalidArgumentError as exc:
                # An expired proof or an unavailable wrapping key cannot
                # establish that the live public grant denied decryption.
                check_public_projection(read, public, probe)
                if exc.message != "Forbidden":
                    raise ValueError("unexpected public grant rejection") from None
            else:
                raise ValueError("public recovery grant allowed decryption")
        check_decrypt_grant_projection(read, proof, probe)
        decrypted, private = _read_projection(read, proof, probe["key"], decrypt=True)
        if expected_columns is None:
            if private is not None:
                raise ValueError("unexpected private columns in document probe")
        else:
            actual = {
                name: hashlib.sha256(value).hexdigest()
                for name, value in (private or {}).items()
            }
            if actual != expected_columns:
                raise ValueError(
                    "recovered private columns differ from expected digests"
                )
        if recovery_json_sha256(decrypted) != probe["decrypted_json_sha256"]:
            raise ValueError("recovered decrypted value differs from expected digest")
        # Repeat the unprivileged reads on the same handle after revealing
        # private data. A cached privileged result must never be returned.
        check_decrypt_grant_projection(read, proof, probe)
        if "public_proof_file" in probe:
            check_public_projection(read, public, probe)


def check_directory_access(af, database, mount):
    """Prove the restored root requires its key and authenticates its owner."""
    pins = (scratch_identity(database), *pin_file(database / "directory.key"))
    other = (
        "recovery-control"
        if mount["directory_owner"] != "recovery-control"
        else "alternate"
    )
    for options, diagnostic in (
        ({"storage": mount["storage"]}, "LsmDirectoryKeyRequired"),
        (
            {**mount, "directory_owner": other},
            "could not authenticate the directory owner and keyring: InvalidDirectoryCredentials",
        ),
    ):
        operation_control.check()
        try:
            probe = af.open(database, mode=af.OpenMode.READONLY, **options)
        except af.errors.InvalidArgumentError as exc:
            if exc.message != diagnostic:
                raise ValueError("unexpected directory rejection diagnostic") from None
        else:
            probe.close()
            raise ValueError(
                "managed directory opened without the required credentials"
            )
        if not current_generations(pins):
            raise ValueError("managed directory changed during rejection checks")
    return pins


def managed_restore(archive, archive_keyring, scratch, operator_path, archive_sha256):
    """Run the SDK inside the verifier's bounded child process."""
    import antfly_embedded as af

    with open_pinned(pin_file(operator_path)) as (stream, _):
        operator = stream.read(4097)
    if not 32 <= len(operator) <= 4096:
        raise ValueError("expected an operator secret of 32 to 4096 bytes")
    options, tables, ordinary_tables, *checks = read_restore_request()
    mount = {"storage": af.Storage.DIRECTORY}
    if checks:
        mount.update(checks[0]["mount"])
    database = Path(scratch) / "database"
    if pin_file(archive)[0][1][2] > operation_control.current().max_bytes:
        raise ValueError("restore input exceeds byte budget")
    operation_control.check()
    with af.open(database, **mount) as db:
        operation_control.check()
        db.configure_protected_tables(options, signing_secret=operator)
        operation_control.check()
        initial_tables = set(db.list_tables())
        if initial_tables.intersection([*tables, *ordinary_tables]):
            raise ValueError("expected explicitly named tables")
        operation_control.check()
        db.import_encrypted_file(
            archive,
            keyring=archive_keyring,
            staging_dir=scratch,
            source_sha256=archive_sha256,
        )
    # Inventory-only workers do not receive a directory keyring. Recovery
    # drills must fail both controls and then open the same root successfully.
    operation_control.check()
    pins = check_directory_access(af, database, mount) if checks else ()
    operation_control.check()
    with af.open(database, mode=af.OpenMode.READONLY, **mount) as db:
        operation_control.check()
        db.configure_protected_tables(options, signing_secret=operator)
        operation_control.check()
        if set(db.list_tables()) != initial_tables.union(tables, ordinary_tables):
            raise ValueError("restored table inventory differs")
        for name in ordinary_tables:
            # Generic handles reject protected tables even with authority mounted.
            operation_control.check()
            with db.open_table(name):
                pass
        operation_control.check()
        report = verify_restored_tables(
            db, tables, operator, checks[0]["probes"] if checks else None
        )
    operation_control.check()
    if checks:
        if not current_generations(pins):
            raise ValueError("managed directory changed during cold recovery")
        report.update(directory_key_required=True, wrong_directory_owner_rejected=True)
    return report


def verify_restored_tables(db, tables, operator, probes):
    dependencies = []
    for name in tables:
        operation_control.check()
        table = db.protected_table(name)
        operation_control.check()
        dependencies.append(
            table.key_dependencies(operator_secret=operator, include_descriptors=True)
        )
    if probes is not None:
        check_managed_recovery_rows(db, probes)
        # Reauthenticate after potentially long row checks. A cached row
        # read cannot establish continuing custody of either wrapping key.
        for name, expected in zip(tables, dependencies, strict=True):
            operation_control.check()
            table = db.protected_table(name)
            operation_control.check()
            confirm_active_dependencies(table, operator, expected)
        return {"tables": dependencies, "verified_probe_count": len(probes)}
    return dependencies


if __name__ == "__main__":
    with operation_control.worker_turn(sys.argv[6:]) as budget:
        report = operation_control.encode_report(
            managed_restore(*sys.argv[1:6]),
            limit=min(16 << 20, budget.memory_bytes // 32),
        )
    print(report)
