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

import secrets
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_file_encryption import write_ring
from test_protected_tables import _proof

import antfly_embedded as af


def test_protected_document_fields_survive_reopen_without_field_key(require_native, tmp_path):
    source = tmp_path / "multiple-fields"
    secret = secrets.token_bytes(32)
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "multi-file.keys")),
        "field_keyring": str(write_ring(tmp_path / "multi-field.keys")),
    }
    grants = {"read_role": "reader", "write_role": "writer", "decrypt_role": "doctor"}

    with af.open(source, storage=af.Storage.DIRECTORY) as root:
        root.configure_protected_tables(options, signing_secret=secret)
        for fields in (["patient.notes", "patient"], ["patient.notes", "patient.notes"]):
            with pytest.raises(af.errors.AntflyError):
                root.create_table(
                    "invalid",
                    {"storage_mode": "protected_document", "managed_encryption": {**grants, "fields": fields}},
                )
        root.create_table(
            "reports",
            {
                "storage_mode": "protected_document",
                "managed_encryption": {**grants, "fields": ["patient.notes", "patient.diagnosis", "account"]},
            },
        )
        reports = root.protected_table("reports")
        policy = reports.policy()["policy"]
        assert policy["fields"] == ["patient.notes", "patient.diagnosis", "account"]
        assert "field" not in policy
        writer = _proof(secret, policy, ["writer"], "write", relational=False)
        reader = _proof(secret, policy, ["reader"], "read", relational=False)
        doctor = _proof(secret, policy, ["reader", "doctor"], "read", relational=False)
        reports.put(
            writer, "row", {"patient": {"notes": "note", "diagnosis": "diagnosis", "visits": 2}, "account": "account"}
        )

    with af.open(source, storage=af.Storage.DIRECTORY) as root:
        root.configure_protected_tables(
            {k: v for k, v in options.items() if k != "field_keyring"}, signing_secret=secret
        )
        reports = root.protected_table("reports")
        reports.patch(writer, "row", [{"op": "$inc", "path": "patient.visits", "value": 1}])
        assert reports.get(reader, "row") == ({"patient": {"visits": 3}}, None)
        with pytest.raises(af.errors.AntflyError):
            reports.patch(writer, "row", [{"op": "$set", "path": "patient.notes", "value": "replacement"}])
        with pytest.raises(af.errors.AntflyError):
            reports.get(doctor, "row", decrypt=True)

    with af.open(source, storage=af.Storage.DIRECTORY) as root:
        root.configure_protected_tables(options, signing_secret=secret)
        reports = root.protected_table("reports")
        assert reports.get(doctor, "row", decrypt=True) == (
            {"patient": {"notes": "note", "diagnosis": "diagnosis", "visits": 3}, "account": "account"},
            None,
        )


def test_protected_patch_preserves_ciphertext_and_native_versions(require_native, tmp_path):
    source = tmp_path / "directory"
    secret = secrets.token_bytes(32)
    field = write_ring(tmp_path / "field.keys")
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(tmp_path / "file.keys")),
        "field_keyring": str(field),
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
    sensitive = secrets.token_hex(64)
    with af.open(source, storage=af.Storage.DIRECTORY) as root:
        root.configure_protected_tables(options, signing_secret=secret)
        root.create_table("reports", schema)
        reports = root.protected_table("reports")
        policy = reports.policy()["policy"]

        def proof(access, roles):
            return _proof(secret, policy, roles, access, relational=False)

        reports.put(proof("write", ["writer"]), "one", {"notes": "original secret", "visits": 3})
        public, version = reports.get_versioned(proof("read", ["reader"]), "one")
        assert public == {"visits": 3} and version > 0
        reports.patch(
            proof("write", ["writer"]),
            "one",
            [{"op": "$inc", "path": "$.visits", "value": 2}, {"op": "$set", "path": "notes", "value": sensitive}],
            expected_version=version,
        )
        read = proof("read", ["reader"])
        public, successor = reports.get_versioned(read, "one")
        assert public == {"visits": 5} and successor > version
        with pytest.raises(af.errors.VersionConflictError):
            reports.patch(
                proof("write", ["writer"]), "one", [{"op": "$unset", "path": "visits"}], expected_version=version
            )
        with pytest.raises(af.errors.AntflyError):
            reports.patch(read, "one", [{"op": "$set", "path": "visits", "value": 9}])
        for denied in (
            {"op": "$unset", "path": "notes"},
            {"op": "$min", "path": "$.notes", "value": "probe"},
            {"op": "$set", "path": "sub.notes", "value": "nested"},
            {"op": "$set", "path": "_artifacts.seed", "value": "derived"},
            {"op": "$set", "path": "notes", "value": {}},
            {"op": "$push", "path": "list", "value": "item"},
        ):
            with pytest.raises(af.errors.AntflyError):
                reports.patch(proof("write", ["writer"]), "one", [{"op": "$unset", "path": "visits"}, denied])
        assert reports.get_versioned(read, "one") == (public, successor)
        with pytest.raises(af.errors.AntflyError):
            reports.get_versioned(read, "one", decrypt=True)

        writer = proof("write", ["writer"])
        reports.put(writer, "wide", {"notes": "private", **{f"f{i}": i for i in range(255)}})
        wide, wide_version = reports.get_versioned(read, "wide")
        with pytest.raises(af.errors.AntflyError):
            reports.patch(writer, "wide", [{"op": "$set", "path": "extra", "value": 1}])
        assert reports.get_versioned(read, "wide") == (wide, wide_version)
        block = "p" * (140 * 1024)
        reports.put(writer, "large", {"notes": "private", "a": block})
        large, large_version = reports.get_versioned(read, "large")
        with pytest.raises(af.errors.AntflyError):
            reports.patch(writer, "large", [{"op": "$set", "path": "b", "value": block}])
        assert reports.get_versioned(read, "large") == (large, large_version)

        def compete(_):
            try:
                reports.patch(
                    proof("write", ["writer"]),
                    "one",
                    [{"op": "$inc", "path": "visits", "value": 1}],
                    expected_version=successor,
                )
            except af.errors.VersionConflictError:
                return False
            return True

        with ThreadPoolExecutor(max_workers=2) as pool:
            assert sorted(pool.map(compete, range(2))) == [False, True]
        public, successor = reports.get_versioned(read, "one")
        assert public == {"visits": 6}
        reports.patch(proof("write", ["writer"]), "missing", [{"op": "$inc", "path": "n", "value": 1}])
        with pytest.raises(af.errors.NotFoundError):
            reports.get_versioned(read, "missing")
        with pytest.raises(af.errors.VersionConflictError):
            reports.patch(
                proof("write", ["writer"]),
                "missing",
                [{"op": "$inc", "path": "n", "value": 1}],
                expected_version=successor,
            )

    with af.open(source, storage=af.Storage.DIRECTORY) as root:
        # Public-only transform and read work without configuring a field provider.
        root.configure_protected_tables({**options, "field_keyring": None}, signing_secret=secret)
        reports = root.protected_table("reports")
        reports.patch(
            proof("write", ["writer"]),
            "one",
            [{"op": "$max", "path": "visits", "value": 7}],
            expected_version=successor,
        )
        public, final = reports.get_versioned(proof("read", ["reader"]), "one")
        assert public == {"visits": 7} and final > successor
        with pytest.raises(af.errors.AntflyError):
            reports.patch(proof("write", ["writer"]), "one", [{"op": "$set", "path": "notes", "value": "forbidden"}])
        assert reports.get_versioned(proof("read", ["reader"]), "one") == (public, final)

    with af.open(source, storage=af.Storage.DIRECTORY) as root:
        root.configure_protected_tables(options, signing_secret=secret)
        reports = root.protected_table("reports")
        assert reports.get_versioned(proof("read", ["reader", "doctor"]), "one", decrypt=True) == (
            {"notes": sensitive, "visits": 7},
            final,
        )
        assert sensitive.encode() not in next(source.rglob("*.aflite")).read_bytes()
