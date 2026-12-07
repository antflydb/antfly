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

import base64
import hashlib
import hmac
import json
import os
import secrets
import time

import pytest

import antfly_embedded as af


def _proof(secret, policy, grants, access, *, relational):
    payload = {
        "principal": "test-user",
        "roles": ["$antfly.sql.role:" + role if relational else role for role in grants],
        "sql_roles": grants if relational else [],
        "auth_revision": 7,
        "table_id": policy["table_id"],
        "table": policy["table"],
        "database": policy["database"],
        "policy_generation": policy["generation"],
        "catalog_epoch": policy["catalog_epoch"],
        "access": access,
        "expires": int(time.time()) + 10,
    }
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=")
    derived = hmac.digest(secret, b"antfly/row-policy-principal/key/v1", "sha256")
    tag = hmac.new(derived, b"antfly/row-policy-principal/v1hospital\x00" + body, hashlib.sha256)
    return b"v1:" + body + b":" + tag.hexdigest().encode()


@pytest.mark.parametrize("relational", [False, True], ids=["document", "relational"])
def test_named_protected_tables_with_signed_grants(require_native, tmp_path, relational):
    path = tmp_path / "main"
    secret = secrets.token_bytes(32)
    options = {"database": "main", "issuer": "hospital", "auth_revision": 7, "catalog_epoch": 4}
    for provider in ("file_keyring", "field_keyring"):
        keyring = tmp_path / provider
        with os.fdopen(os.open(keyring, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
            json.dump({"active": "key", "keys": [{"id": "key", "key": secrets.token_hex(32)}]}, stream)
        options[provider] = str(keyring)
    roles = ["1" * 32, "2" * 32, "3" * 32] if relational else ["reader", "writer", "decryptor"]
    schema = {
        "storage_mode": "protected_relational" if relational else "protected_document",
        "managed_encryption": {
            "field": "notes",
            "read_role": roles[0],
            "write_role": roles[1],
            "decrypt_role": roles[2],
        },
    }
    if relational:
        row_schema = {
            "type": "object",
            "properties": {"visits": {"type": "integer"}, "notes": {"type": "blob"}},
            "required": ["visits", "notes"],
            "additionalProperties": False,
        }
        schema.update(version=1, default_type="row", document_schemas={"row": {"schema": row_schema}})
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        db.create_table("reports", schema)
        assert "reports" in db.list_tables()
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        author = _proof(secret, policy, roles[1:2], "write", relational=relational)
        read = _proof(secret, policy, roles[:1], "read", relational=relational)
        decrypt = _proof(secret, policy, [roles[0], roles[2]], "read", relational=relational)
        public = {"visits": 2}
        value = b"private-sdk-marker\x00\xff" if relational else "private-sdk-marker"
        if relational:
            table.put(author, "key", public, private_bytes=value)
        else:
            table.put(author, "key", {**public, "notes": value})
        with pytest.raises(af.errors.InvalidArgumentError):
            db.open_table("reports")
        with pytest.raises(af.errors.InvalidArgumentError):
            db.backup()
        assert b"private-sdk-marker" not in (path / "embedded" / "tables" / f"{policy['table_id']}.aflite").read_bytes()
    with af.open(path, storage=af.Storage.DIRECTORY) as db:
        table = db.protected_table("reports")
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "key")
        db.configure_protected_tables(options, signing_secret=secret)
        assert table.get(read, "key") == (public, None)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.get(read, "key", decrypt=True)
        expected = (public, value) if relational else ({**public, "notes": value}, None)
        assert table.get(decrypt, "key", decrypt=True) == expected
        if relational:
            assert table.select(read, "SELECT visits FROM reports WHERE visits = $1", [2])["rows"] == [["2"]]
        table.delete(author, "key")
        with pytest.raises(af.errors.NotFoundError):
            table.get(read, "key")
        db.set_protected_table_revisions(8, 5)
        with pytest.raises(af.errors.InvalidArgumentError):
            table.delete(author, "key")
