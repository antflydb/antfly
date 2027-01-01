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
import sys
import zlib
from pathlib import Path
from types import SimpleNamespace

import pytest
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as local
from recovery.replica_directories import STANDALONE_METADATA_OWNER, raft_catalog_targets
from recovery.replica_envelopes import EnvelopeRegister, retained_only
from recovery.standby_inventory import (
    _check_catalog_checkpoint,
    discover,
    main,
    standalone_directory,
)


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


def capture_inventory(root, copies):
    return json.dumps(
        {
            "version": 1,
            "copies": copies,
            "standby_roots": {str(root): {"kind": "capture", "seed_count": 2}},
        }
    )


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
    raw = capture_inventory(root, copies)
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


@pytest.mark.parametrize(
    "change", [None, "new_generation", "pending", "credentials", "alias", "role"]
)
def test_fleet_rechecks_capture_root_after_collection(captures, change):
    root, seed, copies = captures
    paths = fleet.SnapshotPaths()
    for row in copies:
        paths.register(root, row, {})
    policy = dict(directory_envelope_roots=[], repository_roots=[])
    owners = fleet.check_mounts([("mount", policy, paths.paths)], {"mount"})
    inventory = fleet.SnapshotPaths()
    inventory.include(paths)
    if change == "new_generation":
        capture(root, "missed")
    elif change == "pending":
        (root / ".capturing-next").mkdir()
    elif change == "credentials":
        (seed.parent / "restored.tmp").touch()
    elif change == "alias":
        (root / "generations/alias").symlink_to(seed.parents[2])
    elif change == "role":
        activated_seed(root, "also-activated")
    if change:
        with pytest.raises((ValueError, OSError)):
            fleet.verify_mounted_files(owners, {"mount"}, {}, inventory=inventory)
    else:
        assert owners[root] == "mount"
        result = fleet.verify_mounted_files(owners, {"mount"}, {}, inventory=inventory)
        assert result["verified_payloads"] == 4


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
        local.inventory(capture_inventory(root, copies), mount_pins={})


def test_standby_physical_subtrees_remain_pinned(captures):
    root, _, copies = captures
    nested = root / "generations/old/content/tables/table-1"
    nested.mkdir(parents=True)
    (nested / "data").touch()
    pins = {}
    raw = capture_inventory(root, copies)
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


def capture_metadata(root, generation, *, auth=True, plaintext=False):
    content = capture(root, generation, auth=auth).parents[1]
    name = "standalone-metadata.bin" if plaintext else "standalone-metadata.afe"
    seed = content / name
    seed.write_bytes(b"AFMCHK01" if plaintext else b"encrypted metadata")
    topology = content / "TOPOLOGY.json"
    doc = json.loads(topology.read_text())
    doc["standalone_metadata"] = dict(
        path=name,
        size_bytes=seed.stat().st_size,
        sha256=hashlib.sha256(seed.read_bytes()).hexdigest(),
    )
    if not plaintext:
        doc["catalog"] = {
            "system_catalog": {},
            "native_checkpoint": {
                "size_bytes": seed.stat().st_size,
                "sha256": list(hashlib.sha256(seed.read_bytes()).digest()),
            },
        }
    topology.write_text(json.dumps(doc))
    return seed


@pytest.mark.parametrize(
    "fault", ["missing", "orphan", "size", "digest", "bool", "no_system", "old"]
)
def test_captured_metadata_requires_the_same_catalog_cut(tmp_path, fault):
    root = tmp_path.resolve() / "ha"
    seed = capture_metadata(root, "snapshot", auth=False)
    topology = seed.parent / "TOPOLOGY.json"
    doc = json.loads(topology.read_bytes())
    pointer = doc["catalog"]["native_checkpoint"]
    if fault == "missing":
        del doc["catalog"]["native_checkpoint"]
    elif fault == "orphan":
        del doc["standalone_metadata"]
        seed.unlink()
    elif fault == "size":
        pointer["size_bytes"] += 1
    elif fault == "digest":
        pointer["sha256"][0] ^= 1
    elif fault == "bool":
        pointer["sha256"][0] = True
    elif fault == "no_system":
        del doc["catalog"]["system_catalog"]
    else:
        doc["format_version"] = 3
    topology.write_text(json.dumps(doc))
    with pytest.raises(ValueError):
        discover(root, {})


def test_native_digest_uses_the_encoded_byte_length():
    digest = "é" * 16
    metadata = dict(size_bytes=42, sha256=digest.encode().hex())
    pin = dict(size_bytes=42, sha256=digest)
    doc = {"catalog": {"system_catalog": {}, "native_checkpoint": pin}}
    _check_catalog_checkpoint(doc, metadata)
    pin["sha256"] += "a"
    with pytest.raises(ValueError):
        _check_catalog_checkpoint(doc, metadata)


@pytest.mark.parametrize("auth", [True, False])
def test_metadata_and_credential_seeds_share_one_topology(
    tmp_path, monkeypatch, capsys, auth
):
    root = tmp_path.resolve() / "ha"
    seed = capture_metadata(root, "snapshot", auth=auth)
    monkeypatch.setattr(sys, "argv", ["standby_inventory", str(root)])
    main()
    raw = capsys.readouterr().out
    pins = {}
    copies = local.inventory(raw, mount_pins=pins)
    assert copies == fleet.local_inventory(raw)
    assert [e["ref"] for e in copies] == (["standby/snapshot"] if auth else []) + [
        "standby/snapshot/metadata"
    ]
    assert len({e["topology_sha256"] for e in copies}) == 1
    assert seed in pins and seed.parent / "TOPOLOGY.json" in pins
    paths = fleet.SnapshotPaths()
    for row in copies:
        paths.register(root, row, {})
    mounted = ({root: "mount"}, {"mount"}, {})
    assert (
        fleet.verify_mounted_files(*mounted, inventory=paths)["verified_payloads"]
        == len(copies) + 1
    )
    seed.with_suffix(".bin").touch()
    with pytest.raises(ValueError, match="mounted"):
        fleet.verify_mounted_files(*mounted, inventory=paths)
    with pytest.raises(ValueError, match="conflicting"):
        discover(root, {})


@pytest.mark.parametrize(
    "fault",
    [
        "omitted",
        "orphan",
        "wrong_pin",
        "wrong_role",
        "misplaced",
        "hardlink",
        "detached",
        "topology",
    ],
)
def test_metadata_dependencies_cannot_be_hidden(tmp_path, fault):
    root = tmp_path.resolve() / "ha"
    seed = capture_metadata(root, "gen")
    copies = [dict(row, ref=row["format"]) for row in discover(root, {})]
    if fault == "omitted":
        copies.pop()
    elif fault == "orphan":
        (root / seed.name).touch()
    elif fault == "wrong_pin":
        copies[-1]["topology_sha256"] = "00" * 32
    elif fault == "wrong_role":
        copies[-1]["format"] = "auth_seed"
    elif fault == "misplaced":
        copies[-1]["path"] = str(seed.parent / "extra" / seed.name)
        del copies[-1]["topology_sha256"]
    elif fault == "hardlink":
        (tmp_path / "link").hardlink_to(seed)
    elif fault == "detached":
        del copies[-1]["topology_sha256"]
    elif fault == "topology":
        (seed.parent / "TOPOLOGY.json").write_text("{}")
    raw = capture_inventory(root, copies)
    with pytest.raises(ValueError):
        local.inventory(raw, mount_pins={})
    if fault in {"wrong_pin", "wrong_role", "misplaced", "detached"}:
        with pytest.raises(ValueError):
            fleet.local_inventory(raw)


@pytest.mark.parametrize(
    "fault", [None, "digest", "encrypted", "extra", "wrong_name", "policy"]
)
def test_released_plaintext_metadata_has_no_wrapping_key(tmp_path, fault):
    root = tmp_path.resolve() / "ha"
    seed = capture_metadata(root, "released", plaintext=True)
    topology = seed.parent / "TOPOLOGY.json"
    doc = json.loads(topology.read_text())
    if fault == "digest":
        doc["standalone_metadata"]["sha256"] = "12" * 32
    elif fault in ("encrypted", "policy"):
        seed.write_bytes(b"AFENC001" if fault == "encrypted" else b"AFMCHK65")
        doc["standalone_metadata"]["sha256"] = hashlib.sha256(
            seed.read_bytes()
        ).hexdigest()
    elif fault == "extra":
        seed.with_suffix(".afe").touch()
    elif fault == "wrong_name":
        doc["standalone_metadata"]["path"] = "metadata.bin"
    topology.write_text(json.dumps(doc))
    if fault:
        with pytest.raises(ValueError):
            discover(root, {})
    else:
        pins = {}
        copies = discover(root, pins)
        assert [row["format"] for row in copies] == ["auth_seed"]
        assert seed in pins and topology in pins
        paths = fleet.SnapshotPaths()
        paths.register(root, copies[0], {})
        mounted = ({root: "mount"}, {"mount"}, {})
        assert (
            fleet.verify_mounted_files(*mounted, inventory=paths)["verified_payloads"]
            == 2
        )
        seed.write_bytes(b"AFENC001")
        with pytest.raises(ValueError, match="plaintext standby metadata"):
            fleet.verify_mounted_files(*mounted, inventory=paths)


@pytest.mark.parametrize("role", [None, "auth", "metadata"])
def test_only_public_empty_v3_seeds_can_share_a_modern_capture_root(tmp_path, role):
    root = tmp_path.resolve() / "ha"
    capture_metadata(root, "current", auth=False)
    if role == "metadata":
        capture_metadata(root, "old", auth=False)
    else:
        capture(root, "old", auth=role == "auth")
    topology = root / "generations/old/content/TOPOLOGY.json"
    topology.write_text(
        json.dumps(dict(json.loads(topology.read_text()), format_version=3))
    )
    if role:
        with pytest.raises(ValueError, match="v3"):
            discover(root, {})
    else:
        assert [row["generation"] for row in discover(root, {})] == ["current"]


def stopped_store(root, *, auth=False):
    store = root / (
        "metadata/auth" if auth else "metadata/local-state/metadata-apply-store"
    )
    (store / "wal").mkdir(parents=True)
    (store / "directory.key").write_bytes(b"wrapped directory key")
    (store / "wal.protection").write_bytes(b"m" * 64)
    (store / "wal/index").write_bytes(b"i" * 68)
    (store / "wal/replay.index").write_bytes(b"r" * 84)
    if auth:
        identity = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes(range(16))
        (store / "root_identity.checkpoint").write_bytes(
            identity + zlib.crc32(identity).to_bytes(4, "little")
        )
    return store


def activated_seed(root, generation, **kwargs):
    """Activation copies the contents of a capture, without the content/ wrapper."""
    seed = capture_metadata(root, generation, **kwargs)
    raw = seed.parent.parent
    for member in seed.parent.iterdir():
        member.rename(raw / member.name)
    seed.parent.rmdir()
    return raw / seed.name


@pytest.mark.parametrize("activation", [False, True])
@pytest.mark.parametrize(
    "version,fields,accepted",
    [
        (4, {}, True),
        (4, {"minimum_artifact_journal_reader": 65}, False),
        (5, {}, False),
        (5, {"minimum_artifact_journal_reader": None}, False),
        (5, {"minimum_artifact_journal_reader": 64}, False),
        (5, {"minimum_artifact_journal_reader": 65.0}, False),
        (5, {"minimum_artifact_journal_reader": 65}, True),
        (5, {"minimum_artifact_journal_reader": 66}, False),
        (6, {"minimum_artifact_journal_reader": 65}, False),
    ],
)
def test_standby_inventory_binds_seed_reader_to_topology(
    tmp_path, activation, version, fields, accepted
):
    root = tmp_path.resolve() / "standby"
    if activation:
        seed = activated_seed(root, "current", auth=False)
        stopped_store(root / "live-generations/current")
    else:
        seed = capture_metadata(root, "current", auth=False)
    topology = seed.parent / "TOPOLOGY.json"
    doc = json.loads(topology.read_bytes())
    doc.update(format_version=version, **fields)
    topology.write_text(json.dumps(doc))
    if accepted:
        (copy,) = discover(root, {}, activation=activation)
        digest = hashlib.sha256(topology.read_bytes()).hexdigest()
        assert copy["topology_sha256"] == digest
    else:
        with pytest.raises(
            ValueError, match="standby (artifact journal reader|capture topology)"
        ):
            discover(root, {}, activation=activation)


def test_standby_roster_survives_losing_every_seed_under_one_root(tmp_path, capsys):
    base = tmp_path.resolve()
    source, target = base / "source", base / "target"
    seed = capture_metadata(source, "g", auth=False)
    active = activated_seed(target, "g", auth=False)
    stopped_store(target / "live-generations" / "g")
    main([str(source), "--activation-root", str(target)])
    doc = json.loads(capsys.readouterr().out)
    assert doc["standby_roots"] == {
        str(source): {"kind": "capture", "seed_count": 1},
        str(target): {"kind": "activation", "seed_count": 1},
    }
    assert local.inventory(
        json.dumps(doc), key_descriptors=True, mount_pins={}
    ) == fleet.local_inventory(json.dumps(doc), key_descriptors=True)

    def reject(proposal):
        raw = json.dumps(proposal)
        with pytest.raises(ValueError, match="incomplete or changed standby"):
            local.inventory(raw, key_descriptors=True, mount_pins={})
        with pytest.raises(ValueError, match="incomplete or changed standby"):
            fleet.local_inventory(raw, key_descriptors=True)

    for omitted in ({seed}, {active}, {seed, active}):
        reject(
            {
                **doc,
                "copies": [c for c in doc["copies"] if Path(c["path"]) not in omitted],
            }
        )
    reject({"version": 1, "copies": doc["copies"]})
    for roster in (None, [], {}, {str(target): doc["standby_roots"][str(target)]}):
        reject({**doc, "standby_roots": roster})
    for patch in (
        {"kind": "activation"},
        {"seed_count": True},
        {"seed_count": 1.0},
        {"seed_count": 0},
        {"extension": True},
    ):
        roster = dict(doc["standby_roots"])
        roster[str(source)] = {**roster[str(source)], **patch}
        reject({**doc, "standby_roots": roster})


@pytest.mark.parametrize("include_source", [True, False])
def test_activation_inventory_replays_all_stopped_copies(
    tmp_path, include_source, capsys
):
    base = tmp_path.resolve()
    capture_root = base / "source"
    source = capture_metadata(capture_root, "fresh")
    argv = [str(capture_root)] if include_source else []
    stores = []
    seeds = []
    for node in ("first", "second"):
        target = base / node
        argv.extend(("--activation-root", str(target)))
        for generation in ("old", "fresh"):
            seeds.append(activated_seed(target, generation, auth=False))
            stores.append(stopped_store(target / "live-generations" / generation))
    # An explicit physical path in an operator's existing roster must not
    # double-count the same stopped store discovered during activation.
    argv.extend(("--standalone-metadata-store", str(stores[-1])))
    main(argv)
    raw = capsys.readouterr().out
    pins = {}
    copies = local.inventory(raw, key_descriptors=True, mount_pins=pins)
    assert copies == fleet.local_inventory(raw, key_descriptors=True)
    assert len({row["ref"] for row in copies}) == len(copies)
    assert {
        Path(row["path"]) for row in copies if row["format"] == "metadata_seed"
    } == (set(seeds) | ({source} if include_source else set()))
    assert {
        Path(row["path"]).parent for row in copies if row["format"] == "directory_key"
    } == set(stores)
    for seed in seeds:
        assert seed in pins and seed.parent / "TOPOLOGY.json" in pins
        metadata = next(row for row in copies if row["path"] == str(seed))
        assert metadata["generation"] == seed.parent.name
        assert metadata["ref"].startswith("standby-activation/")
    for store in stores:
        assert store in pins and store / "directory.key" in pins
        assert sum(Path(c["path"]).is_relative_to(store) for c in copies) == 4
    for path in (seeds[0], stores[0] / "directory.key"):
        omitted = [row for row in copies if row["path"] != str(path)]
        with pytest.raises(ValueError):
            local.inventory(
                json.dumps({**json.loads(raw), "copies": omitted}),
                key_descriptors=True,
                mount_pins={},
            )


@pytest.mark.parametrize(
    "fault",
    [
        "pending",
        "deleting",
        "raw",
        "ambiguous",
        "missing",
        "moved",
        "no_pin",
        "link",
        "busy",
        "orphan",
    ],
)
def test_activation_inventory_rejects_incomplete_generations(tmp_path, fault, capsys):
    root = tmp_path.resolve() / "target"
    seed = activated_seed(root, "current", auth=False)
    live = root / "live-generations"
    store = stopped_store(live / "current")
    argv = ["--activation-root", str(root)]
    main(argv)
    document = json.loads(capsys.readouterr().out)
    if fault == "pending":
        (live / ".installing-next").mkdir()
    elif fault == "deleting":
        (live / ".gc-old").mkdir()
    elif fault == "raw":
        (root / "generations/.installing-next").mkdir()
    elif fault == "ambiguous":
        (seed.parent / "content").mkdir()
    elif fault == "missing":
        (store / "directory.key").unlink()
    elif fault == "link":
        (live / "previous").symlink_to(live / "current", target_is_directory=True)
    elif fault == "busy":
        (store / ".antfly-generation-publication-v2").touch()
    elif fault == "orphan":
        stopped_store(live / "orphan")
    else:
        row = next(
            row for row in document["copies"] if row["format"] == "metadata_seed"
        )
        if fault == "moved":
            row["generation"] = "other"
        else:
            del row["topology_sha256"]
        with pytest.raises(ValueError):
            fleet.local_inventory(json.dumps(document), key_descriptors=True)
        return
    with pytest.raises(SystemExit):
        main(argv)
    assert not capsys.readouterr().out
    with pytest.raises((ValueError, OSError)):
        local.inventory(json.dumps(document), key_descriptors=True, mount_pins={})


def test_offline_activation_requires_live_siblings_in_the_same_generation(
    tmp_path, capsys
):
    target = tmp_path.resolve() / "target"
    active = target / "live-generations/restored-document"
    archived = target / "live-generations/restored-relational"
    for generation in (active, archived):
        activated_seed(target, generation.name)
    # The second immutable generation does not imply a live directory.
    metadata = stopped_store(active)
    stopped_store(active, auth=True)
    main(["--activation-root", str(target)])
    raw = capsys.readouterr().out
    assert fleet.local_inventory(raw, key_descriptors=True)
    # Reassign the metadata envelope and every WAL control together. The
    # root, seed count and envelope count remain identical.
    moved = archived / metadata.relative_to(active)
    with pytest.raises(ValueError, match="incomplete activated directory inventory"):
        fleet.local_inventory(
            raw.replace(str(metadata), str(moved)), key_descriptors=True
        )


@pytest.mark.parametrize("explicit", [True, False])
def test_activation_binds_live_auth_and_both_seeds(tmp_path, capsys, explicit):
    target = tmp_path.resolve() / "target"
    raw = activated_seed(target, "retained")
    generation = target / "live-generations/retained"
    store = stopped_store(generation)
    auth = stopped_store(generation, auth=True)
    if explicit:
        main(["--standalone-metadata-store", str(store)])
    else:
        main(["--activation-root", str(target)])
    text = capsys.readouterr().out
    pins = {}
    copies = local.inventory(text, key_descriptors=True, mount_pins=pins)
    assert copies == fleet.local_inventory(text, key_descriptors=True)
    assert len(copies) == 10
    assert raw in pins and raw.parent / "auth/auth-seed.afe" in pins
    assert auth / "root_identity.checkpoint" in pins
    owner = "antfly/auth-store/v1/" + bytes(range(16)).hex()
    for row in copies:
        if row["format"] == "directory_key":
            assert retained_only(row, Path(row["path"]))
    assert {
        Path(row["path"]).parent: row["owner"]
        for row in copies
        if row["format"] == "directory_key"
    } == {
        auth: owner,
        store: STANDALONE_METADATA_OWNER,
    }
    receipts = {
        row["ref"]: dict(
            status="verified_other_key",
            object_id="01" * 16,
            wrapping_key_id="account" if row.get("owner") == owner else "metadata",
        )
        for row in copies
    }
    for family in ("primary", "metadata"):
        refs = local.check_voter_controls(target, copies, receipts, family=family)
        assert len(refs) == 3
    inventory = fleet.SnapshotPaths()
    for row in copies:
        inventory.register(target, row, receipts[row["ref"]])
    scope = dict(directory_envelope_roots=[str(store), str(auth)], repository_roots=[])
    owners = fleet.check_mounts([("mount", scope, inventory.paths)], {"mount"})
    restored = fleet.verify_mounted_files(
        owners, {"mount"}, inventory.envelopes, inventory=inventory
    )
    assert restored["verified_envelopes"] == 2
    # Two seeds, their topology, the account identity and two WAL control sets.
    assert restored["verified_payloads"] == 10
    for keep in (
        lambda row: row["format"] not in ("metadata_seed", "auth_seed"),
        lambda row: row.get("owner") != owner,
        lambda row: row.get("owner") != STANDALONE_METADATA_OWNER,
    ):
        missing = json.dumps(
            {**json.loads(text), "copies": [row for row in copies if keep(row)]}
        )
        with pytest.raises(ValueError):
            fleet.local_inventory(missing, key_descriptors=True)
        with pytest.raises(ValueError):
            local.inventory(missing, key_descriptors=True, mount_pins={})
    with pytest.raises(ValueError, match="credential owner"):
        fleet.local_inventory(text.replace(owner, "other"), key_descriptors=True)
    (auth / "root_identity.checkpoint").write_bytes(b"broken")
    with pytest.raises(ValueError):
        fleet.verify_mounted_files(
            owners, {"mount"}, inventory.envelopes, inventory=inventory
        )
    with pytest.raises(ValueError):
        local.inventory(text, key_descriptors=True, mount_pins={})
    with pytest.raises(SystemExit):
        main(["--activation-root", str(target)])
    assert not capsys.readouterr().out


@pytest.mark.parametrize("plaintext", [True, False])
def test_mounted_activated_seed_checks_the_immutable_topology(tmp_path, plaintext):
    root = tmp_path.resolve() / "target"
    seed = activated_seed(root, "old", plaintext=plaintext)
    copies = discover(root, {}, activation=True)
    paths = fleet.SnapshotPaths()
    for row in copies:
        paths.register(root, row, {})
    mounted = ({root: "mount"}, {"mount"}, {})
    report = fleet.verify_mounted_files(*mounted, inventory=paths)
    assert report["verified_payloads"] == len(copies) + 1
    generations = local.directory_envelope_members(root)[2]
    assert seed.parent / "TOPOLOGY.json" in generations
    seed.write_bytes(b"AFENC001")
    with pytest.raises(ValueError):
        fleet.verify_mounted_files(*mounted, inventory=paths)


@pytest.mark.parametrize(
    "fault", [None, "new_seed", "pending", "new_store", "partial", "changed"]
)
def test_fleet_uses_physical_activation_root_after_collection(tmp_path, fault):
    target = tmp_path.resolve() / "target"
    raw = activated_seed(target, "current")
    paths = fleet.SnapshotPaths()
    for row in discover(target, {}, activation=True):
        paths.register(target, row, {})
    policy = dict(directory_envelope_roots=[], repository_roots=[])
    owners = fleet.check_mounts([("mount", policy, paths.paths)], {"mount"})
    assert owners[target] == "mount"
    inventory = fleet.SnapshotPaths()
    inventory.include(paths)
    if fault == "new_seed":
        activated_seed(target, "new")
    elif fault == "pending":
        (target / "live-generations/.installing-current").mkdir(parents=True)
    elif fault == "new_store":
        stopped_store(target / "live-generations/current")
    elif fault == "partial":
        (target / "live-generations/current").mkdir(parents=True)
    elif fault == "changed":
        (raw.parent / "TOPOLOGY.json").write_text("{}")
    if fault is not None:
        with pytest.raises((ValueError, OSError)):
            fleet.verify_mounted_files(owners, {"mount"}, {}, inventory=inventory)
    else:
        result = fleet.verify_mounted_files(owners, {"mount"}, {}, inventory=inventory)
        assert result["verified_payloads"] == 3


def test_real_catalog_projection_still_requires_a_paired_raft_wal(tmp_path):
    store = stopped_store(tmp_path.resolve())
    copies = standalone_directory(store, {}, 1)
    _, projection = raft_catalog_targets(3)
    for copy in copies:
        copy["owner"] = projection.owner
    raw = json.dumps(dict(version=1, copies=copies))
    assert fleet.local_inventory(raw, key_descriptors=True) == copies
    with pytest.raises(ValueError, match="Raft catalog pair"):
        local.check_voter_controls(tmp_path, copies, {}, family="metadata")


def test_metadata_stores_and_seeds_are_distinct_registered_copies(
    tmp_path, monkeypatch, capsys
):
    root = tmp_path.resolve()
    capture_metadata(root / "standby", "g")
    stores = [stopped_store(root / node) for node in ("current", "retained")]
    register = root / "approved.json"
    approved = {
        str(key): dict(
            owner=STANDALONE_METADATA_OWNER,
            sha256=hashlib.sha256(key.read_bytes()).hexdigest(),
            use="retained",
        )
        for key in (store / "directory.key" for store in stores)
    }
    register.write_text(json.dumps(dict(version=1, envelopes=approved)))
    digest = hashlib.sha256(register.read_bytes()).hexdigest()
    argv = [
        "standby_inventory",
        str(root / "standby"),
        "--replica-envelopes",
        str(register),
        digest,
    ]
    for store in stores:
        argv.extend(["--standalone-metadata-store", str(store)])
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setenv("ANTFLY_STANDALONE_METADATA_KEYRING", "private-path")
    main()
    raw = capsys.readouterr().out
    assert "private-path" not in raw
    pins = {}
    copies = local.inventory(raw, key_descriptors=True, mount_pins=pins)
    assert fleet.local_inventory(raw, key_descriptors=True) == copies
    assert len(copies) == 10
    assert all(store in pins and store.parent in pins for store in stores)
    with pytest.raises(ValueError, match="key descriptors"):
        local.inventory(raw, key_descriptors=False)
    with pytest.raises(ValueError, match="live voter"):
        EnvelopeRegister.load((register, digest)).disk(copies, retained=False)
    args = SimpleNamespace(auth_seed_keyring="auth", directory_keyring="other")
    for copy in copies:
        if copy["format"] == "directory_key":
            assert retained_only(copy, Path(copy["path"]))
        expected = "auth" if copy["format"] == "auth_seed" else "private-path"
        assert local.recovery_keys(copy, args)[0] == expected
    receipts = {
        row["ref"]: dict(
            status="verified_other_key", object_id="01" * 16, wrapping_key_id="next"
        )
        for row in copies
    }
    controls = local.check_voter_controls(root, copies, receipts, family="metadata")
    assert len(controls) == 6
    receipts[controls[0]]["wrapping_key_id"] = "other"
    with pytest.raises(ValueError, match="differs from approved store"):
        local.check_voter_controls(root, copies, receipts, family="metadata")
    receipts[controls[0]]["wrapping_key_id"] = "next"
    with pytest.raises(ValueError, match="missing voter WAL control"):
        local.check_voter_controls(
            root,
            [c for c in copies if c.get("kind") != "wal_current"],
            receipts,
            family="metadata",
        )
    for invalid in [argv[:-2], [*argv, *argv[-2:]]]:
        monkeypatch.setattr(sys, "argv", invalid)
        with pytest.raises(SystemExit):
            main()
        assert not capsys.readouterr().out


@pytest.mark.parametrize(
    "fault",
    [
        "pending",
        "staging",
        "symlink",
        "unknown",
        "missing",
        "wal",
        "owner",
        "moved",
        "locked",
    ],
)
def test_stopped_standalone_directory_is_required(tmp_path, fault):
    store = stopped_store(tmp_path.resolve())
    if fault == "pending":
        (store / ".antfly-generation-publication-v2").touch()
    elif fault == "staging":
        store.with_name(store.name + ".restore-stage-stale").mkdir()
    elif fault == "symlink":
        (store / "alias").symlink_to(store / "directory.key")
    elif fault == "unknown":
        (store / "wal/directory.key").touch()
    elif fault == "missing":
        (store / "directory.key").unlink()
    elif fault == "wal":
        (store / "wal/index").unlink()
    elif fault in ("owner", "moved"):
        copies = standalone_directory(store, {}, 1)
        if fault == "owner":
            copies[0]["owner"] = "unrelated"
        else:
            copies[0]["path"] = str(tmp_path / "directory.key")
        with pytest.raises(ValueError, match="owner differs from location"):
            fleet.local_inventory(json.dumps(dict(version=1, copies=copies)))
        return
    elif fault == "locked":
        fcntl = pytest.importorskip("fcntl")
        with (store / "writer.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with pytest.raises(ValueError, match="managed_generation_in_use"):
                standalone_directory(store, {}, 1)
        return
    with pytest.raises(ValueError):
        standalone_directory(store, {}, 1)
