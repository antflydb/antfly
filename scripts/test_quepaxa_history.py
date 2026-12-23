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

import hashlib
import json

import pytest

from recovery.quepaxa_history import history_fields, history_targets
from recovery.retained_inventory import directory_envelope_members, inventory


SCOPE = "ad" * 32
ARCHIVE = f"quepaxa-history-archives/{SCOPE}/42-7"
MANIFEST = b'{"config":{"members":[4,5,6]}}'


@pytest.fixture
def pin():
    return dict(
        manifest_sha256=hashlib.sha256(MANIFEST).hexdigest(),
        node=4,
        voters=3,
        compacted=False,
        ready=dict(
            group=42,
            predecessor_epoch=7,
            plan_digest=[1] * 32,
            cut=dict(index=27, hash=[2] * 32),
        ),
    )


@pytest.fixture
def archive(tmp_path):
    root = tmp_path.resolve()
    path = root / ARCHIVE
    (path / "wal").mkdir(parents=True)
    (path / "wal/directory.key").write_bytes(b"envelope")
    (path / "archive.v1.json").write_bytes(MANIFEST)
    return root


@pytest.mark.parametrize("compacted", [False, True])
def test_history_inventory(archive, pin, compacted):
    if compacted:
        pin.update(compacted=True, transfer_scope="ad" * 16, snapshot_index=21)
    (entry,) = history_targets(4, SCOPE, [(91, "previous", pin)])
    label, target, profile = entry
    assert label == target.path == f"{ARCHIVE}/wal"
    assert target.owner == f"quepaxa-history-archive/{SCOPE}/91/42/7/4"
    assert profile == "previous"
    _, _, generations, _ = directory_envelope_members(archive, track_payloads=True)
    fields = history_fields(archive, target, generations, {})
    assert fields == {"quepaxa_history": pin}
    row = dict(
        ref=label,
        format="directory_key",
        path=str(archive / target.path / "directory.key"),
        owner=target.owner,
        sha256=hashlib.sha256(b"envelope").hexdigest(),
        recovery_profile=profile,
        **fields,
    )
    inventory(json.dumps({"version": 1, "copies": [row]}))


@pytest.mark.parametrize("fault", ["missing", "empty", "oversize", "digest", "changed"])
def test_bad_history_manifest(archive, pin, fault):
    manifest = archive / ARCHIVE / "archive.v1.json"
    if fault == "missing":
        manifest.unlink()
    elif fault == "empty":
        manifest.write_bytes(b"")
    elif fault == "oversize":
        manifest.write_bytes(b"a" * 4096)
        pin["manifest_sha256"] = hashlib.sha256(manifest.read_bytes()).hexdigest()
    elif fault == "digest":
        pin["manifest_sha256"] = "af" * 32
    _, _, generations, _ = directory_envelope_members(archive, track_payloads=True)
    if fault == "changed":
        manifest.write_bytes(b"changed")
    ((_, target, _),) = history_targets(4, SCOPE, [(91, "previous", pin)])
    with pytest.raises(ValueError):
        history_fields(archive, target, generations, {})


@pytest.mark.parametrize(
    "fault", ["missing", "epoch", "duplicate", "node", "cut", "transfer", "profile"]
)
def test_bad_history_target(pin, fault):
    if fault == "missing":
        del pin["ready"]
    elif fault == "epoch":
        pin["ready"]["predecessor_epoch"] = 0
    elif fault == "node":
        pin["node"] = 5
    elif fault == "cut":
        pin["ready"]["cut"]["hash"] = [0] * 32
    elif fault == "transfer":
        pin["compacted"] = True
    histories = [(91, "" if fault == "profile" else "previous", pin)]
    if fault == "duplicate":
        histories.append((92, "another", pin))
    with pytest.raises(ValueError):
        list(history_targets(4, SCOPE, histories))


@pytest.mark.parametrize("fault", [None, "extra", "changed", "wrong_node", "wrong_cut"])
def test_collect_single_archive(archive, pin, fault, monkeypatch):
    from recovery import quepaxa_history as history

    if fault == "extra":
        extra = archive / ARCHIVE / "unexpected"
        extra.mkdir()
        (extra / "directory.key").touch()
    elif fault == "changed":
        original = history.pin_inventory_file

        def mutate(path, generation, cache):
            result = original(path, generation, cache)
            if path.name == "archive.v1.json":
                (path.parent / "wal/new-record").write_bytes(b"change")
            return result

        monkeypatch.setattr(history, "pin_inventory_file", mutate)
    elif fault == "wrong_node":
        pin["node"] = 5
    elif fault == "wrong_cut":
        pin["ready"]["cut"]["index"] = 0

    def collect():
        return history.collect_archive(archive, 4, SCOPE, 91, pin, ref="sealed")

    if fault:
        with pytest.raises(ValueError):
            collect()
        return
    manifest = collect()
    inventory(json.dumps(manifest))
    (entry,) = manifest["copies"]
    assert entry["ref"] == "sealed"
    assert entry["sha256"] == hashlib.sha256(b"envelope").hexdigest()
    assert entry["quepaxa_history"] == pin
    assert entry["path"] == str(archive / ARCHIVE / "wal/directory.key")
