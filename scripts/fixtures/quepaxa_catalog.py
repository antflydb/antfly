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

"""Deterministic on-disk QuePaxa catalog selectors and matching native receipts for offline tests."""

import hashlib

from blake3 import blake3
from recovery.quepaxa import CATALOG_APP, CATALOG_GROUP, catalog_snapshot_owner
from recovery.quepaxa_journals import SELECTOR_NAME, SNAPSHOT_NAME


def selected_catalog(
    root, node, roster, key, *, installed=False, voter_generation=None
):
    """Install a synthetic selected journal under an existing stopped test root."""
    incarnation = ("ab" * 16).encode().hex()
    generation = "03" * 16
    directory = root / ("quepaxa-wal-" + generation)
    directory.mkdir()
    (root / "wal").rename(directory / "wal")
    package = directory / SNAPSHOT_NAME
    package.write_bytes(b"AFRSPAY\0\3\0\0\0" + b"encrypted" * 32)
    snapshot = (19).to_bytes(8, "little") + b"s" * 32
    cut = snapshot if installed else (23).to_bytes(8, "little") + b"c" * 32
    selector = (
        (b"QWG2" if installed else b"QWG1") + bytes.fromhex(generation) + cut + snapshot
    )
    (root / SELECTOR_NAME).write_bytes(selector + blake3(selector).digest())
    if voter_generation is not None:
        (root / "quepaxa-generation.v1").write_text(voter_generation)
    receipt = dict(
        format="quepaxa_catalog_snapshot",
        owner=catalog_snapshot_owner(incarnation),
        index=19,
        term=1,
        size_bytes=package.stat().st_size,
        sha256=hashlib.sha256(package.read_bytes()).hexdigest(),
        digest="dd" * 32,
        ciphertext_digest="cc" * 32,
        cipher="aes256-gcm",
        changed=False,
        wrapping_key_id=key,
        envelope_cipher="aes256-gcm",
    )
    scope = "antfly/raft/snapshot/file-key/v1"
    member = hashlib.sha256(
        b"antfly/raft/snapshot/replica-cut/v1\x00"
        + receipt["index"].to_bytes(8, "little")
        + receipt["term"].to_bytes(8, "little")
        + receipt["owner"].encode()
    ).hexdigest()
    receipt["key_dependency"] = dict(
        version=1,
        role="raft_snapshot",
        scope=scope,
        member=member,
        revision=1,
        key_reference=key,
        key_version=None,
        cipher="aes256-gcm",
        recovery="cold_reopen_and_read",
    )

    return package, dict(
        version=1,
        incarnation=incarnation,
        application=CATALOG_APP,
        group=CATALOG_GROUP,
        epoch=1,
        id=generation,
        cut_index=int.from_bytes(cut[:8], "little"),
        cut_hash=cut[8:].hex(),
        snapshot_index=19,
        snapshot_hash=snapshot[8:].hex(),
        catalog_node=node,
        catalog_voters=roster,
        voter_generation=voter_generation,
        catalog_snapshot=receipt,
    )
