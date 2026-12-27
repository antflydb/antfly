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
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as local
from recovery.standby_inventory import discover


def capture(root, generation, *, auth=True):
    content = root / "generations" / generation / "content"
    content.mkdir(parents=True)
    seed = content / "auth/auth-seed.afe"
    doc = {"format_version": 4, "generation": generation, "auth_enabled": auth}
    if auth:
        seed.parent.mkdir()
        seed.write_bytes(generation.encode())
        doc["auth_artifact"] = {
            "path": "auth/auth-seed.afe",
            "size_bytes": seed.stat().st_size,
            "sha256": hashlib.sha256(seed.read_bytes()).hexdigest(),
        }
    (content / "TOPOLOGY.json").write_text(json.dumps(doc))
    return seed


@pytest.fixture
def captures(tmp_path):
    root = tmp_path.resolve() / "captures"
    current = capture(root, "new")
    capture(root, "old")
    capture(root, "public", auth=False)
    copies = [dict(row, ref=row["generation"]) for row in discover(root, {})]
    assert [row["ref"] for row in copies] == ["new", "old"]
    return root, current, copies


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "omitted",
        "extra",
        "staging",
        "plaintext",
        "moved",
        "topology",
        "size",
        "disabled",
        "wrong_generation",
        "symlink",
        "duplicate",
    ],
)
def test_capture_roster(captures, fault):
    root, seed, copies = captures
    if fault == "omitted":
        copies.pop()
    elif fault == "extra":
        capture(root, "later")
    elif fault == "staging":
        (root / ".capturing-next").mkdir()
    elif fault == "plaintext":
        seed.with_suffix(".json").touch()
    elif fault == "moved":
        seed.parents[2].rename(root / "generations/other")
    elif fault == "topology":
        copies[0]["topology_sha256"] = "ff" * 32
    elif fault == "size":
        copies[0]["size_bytes"] = True
    elif fault == "disabled":
        (root / "generations/public/content/auth").mkdir()
    elif fault == "wrong_generation":
        copies[0]["generation"] = "old"
    elif fault == "symlink":
        backup = seed.rename(root / "backup")
        seed.symlink_to(backup)
    elif fault == "duplicate":
        copies.append(dict(copies[0], ref="duplicate"))
    raw = json.dumps({"version": 1, "copies": copies})
    if fault:
        with pytest.raises(ValueError):
            local.inventory(raw, mount_pins={})
    else:
        pins = {}
        assert (
            local.inventory(raw, mount_pins=pins)
            == fleet.local_inventory(raw)
            == copies
        )
        assert {
            root,
            seed,
            seed.parent,
            seed.parents[1] / "TOPOLOGY.json",
        } <= pins.keys()


@pytest.mark.parametrize(
    "fault", [None, "seed", "topology", "unlisted", "plaintext", "wrong_format"]
)
def test_mounted_capture_inventory(captures, fault):
    root, seed, copies = captures
    paths = fleet.SnapshotPaths()
    if fault == "wrong_format":
        copies[0]["format"] = "afe"
    for row in copies:
        paths.register(root, row, {})
    if fault == "seed":
        seed.write_bytes(b"xyz")
    elif fault == "topology":
        (seed.parents[1] / "TOPOLOGY.json").write_bytes(b"{}")
    elif fault == "unlisted":
        capture(root, "stale")
    elif fault == "plaintext":
        seed.with_suffix(".json").touch()
    args = ({root: "mount"}, {"mount"}, {})
    if fault:
        with pytest.raises(ValueError, match="mounted"):
            fleet.verify_mounted_files(*args, inventory=paths)
    else:
        assert (
            fleet.verify_mounted_files(*args, inventory=paths)["verified_payloads"] == 4
        )


def test_live_directory_requires_seed_receipts(captures):
    root, _, _ = captures
    result = local.reconcile_directory_envelopes(
        {root: local.directory_envelope_members(root)}, [], [], root
    )
    assert result[0]["reason"] == "unlisted_standby_credentials"


@pytest.mark.parametrize(
    "location",
    [
        "retained/generations/old/content/auth/auth-seed.afe",
        "generations/old/content/saved/auth/auth-seed.json",
        "generations/public/content/saved/auth-seed.afe",
        "generations/new/leftovers/auth-seed.json",
    ],
)
def test_unlisted_physical_capture_blocks_collection_and_replay(captures, location):
    root, seed, copies = captures
    extra = root / location
    extra.parent.mkdir(parents=True)
    extra.write_bytes(seed.read_bytes())
    with pytest.raises(ValueError, match="unlisted standby credential"):
        discover(root, {})
    with pytest.raises(ValueError, match="unlisted standby credential"):
        local.inventory(json.dumps({"version": 1, "copies": copies}), mount_pins={})


def test_standby_physical_subtrees_remain_pinned(captures):
    root, _, copies = captures
    nested = root / "generations/old/content/tables/table-1"
    nested.mkdir(parents=True)
    (nested / "data").touch()
    pins = {}
    raw = json.dumps({"version": 1, "copies": copies})
    assert local.inventory(raw, mount_pins=pins) == copies
    assert nested in pins and nested / "data" not in pins
    (nested / "auth").mkdir()
    with pytest.raises(ValueError, match="changed during inventory"):
        discover(root, pins)


def test_capture_does_not_follow_retained_directory_alias(captures):
    root, seed, _ = captures
    (root / "retained").symlink_to(seed.parents[2], target_is_directory=True)
    with pytest.raises(ValueError, match="physical"):
        discover(root, {})


def test_capture_rejects_seed_linked_outside_root(captures):
    root, seed, _ = captures
    (root.parent / "untracked").hardlink_to(seed)
    with pytest.raises(ValueError, match="physical"):
        discover(root, {})


def test_pending_gc_generation_is_never_an_inventory_identity(captures):
    root, _, _ = captures
    capture(root, ".gc-stale")
    with pytest.raises(ValueError, match="invalid standby capture generation"):
        discover(root, {})
