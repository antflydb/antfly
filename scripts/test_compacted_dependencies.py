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

"""Compaction selector, WAL and image must form one audited recovery point."""

import hashlib
import json
from copy import deepcopy

import pytest
from blake3 import blake3
from recovery.evidence import voter_key_index
from recovery.generations import current_generations
from recovery.key_dependency import quepaxa_transfer, require_descriptors
from recovery.restart_files import RestartFiles
from recovery.quepaxa_journals import SELECTOR_NAME, SNAPSHOT_NAME
from recovery.retained_bindings import retention_conflict
from recovery.retained_dependencies import retained_dependencies
from recovery.retained_inventory import inventory, match_history_pin
from recovery.snapshots import SnapshotPaths, restored_contents, verify_mounted_files
from test_verify_retained_backup_keys import history_transfer


def digest(data):
    return hashlib.sha256(data).hexdigest()


def write_selected_generation(voter, group):
    selected = voter / ("quepaxa-wal-" + "31" * 16)
    wal = selected / "wal/directory.key"
    wal.parent.mkdir(parents=True)
    image = selected / SNAPSHOT_NAME
    image.write_bytes(b"snapshot")
    body = (
        b"QWG3"
        + b"1" * 16
        + (33).to_bytes(8, "little")
        + b"2" * 32
        + (28).to_bytes(8, "little")
        + b"3" * 32
    )
    selector = voter / SELECTOR_NAME
    selector.write_bytes(body + blake3(body).digest())
    pin = {
        "id": "31" * 16,
        "selector_sha256": digest(selector.read_bytes()),
        "snapshot_index": 28,
        "snapshot_hash": "33" * 32,
        "cut_index": 33,
        "cut_hash": "32" * 32,
        "transfer_scope": "ab" * 16,
        "group": group,
    }
    return wal, selector, image, pin


@pytest.fixture
def compacted(tmp_path):
    base = tmp_path.resolve()
    voter = base / "group-42/node-1-quepaxa-epoch-7"
    wal, selector, image, pin = write_selected_generation(voter, 42)
    wal.write_bytes(b"wal envelope")
    item = {
        "ref": "selected",
        "format": "directory_key",
        "path": str(wal.relative_to(base)),
        "sha256": digest(wal.read_bytes()),
        "owner": "quepaxa-wal/" + "ce" * 32 + "/2/42/7/1",
        "quepaxa_generation": pin,
        "quepaxa_package_sha256": digest(image.read_bytes()),
    }
    audit = {
        "ref": item["ref"],
        "format": item["format"],
        "status": "verified_other_key",
        "expected_sha256": item["sha256"],
        "object_id": "ed" * 16,
        "wrapping_key_id": "wal",
        "envelope_cipher": "aes256-gcm",
        "quepaxa_generation": deepcopy(pin),
        "quepaxa_package_sha256": item["quepaxa_package_sha256"],
        "quepaxa_transfer": history_transfer(),
    }
    return item, audit, selector, image


def test_directory_descriptor_gate_requires_selected_snapshot_envelopes(compacted):
    item, audit, _, _ = compacted
    audit["key_dependency"] = dict(
        version=1,
        scope="antfly/directory-primary-key/v1",
        role="directory",
        member=item["owner"],
        revision=1,
        key_reference="wal",
        key_version=None,
        cipher="aes256-gcm",
        recovery="cold_reopen_and_read",
    )
    require_descriptors(audit)
    del audit["quepaxa_transfer"]["transfer_dependencies"]
    with pytest.raises(ValueError, match="transfer"):
        require_descriptors(audit)


def load(item):
    return inventory(json.dumps({"version": 1, "copies": [item]}))


@pytest.mark.parametrize(
    "name",
    [
        "node-1-learner.partial",
        "node-1-learner-" + "ab" * 32 + ".snapshot",
        "node-2-learner-" + "cd" * 32 + ".snapshot",
        "node-1-quepaxa-epoch-8/" + SNAPSHOT_NAME,
        "node-2/wal/directory.key",
        "archive",
        "current/quepaxa-voter-snapshot.partial",
        "current/quepaxa-wal-" + "aa" * 16 + "/" + SNAPSHOT_NAME,
        "current/quepaxa-wal-" + "bb" * 16 + "/wal/directory.key",
    ],
)
@pytest.mark.parametrize("compacted_wal", [False, True])
def test_restart_pins_quepaxa_group_transfers(compacted, tmp_path, name, compacted_wal):
    item, _, selector, _ = compacted
    base = tmp_path.resolve()
    if not compacted_wal:
        # Give the genesis voter its own group, without the epoch-7 donor.
        base = base / "genesis"
        item.pop("quepaxa_generation")
        item.pop("quepaxa_package_sha256")
        item["path"] = "group-42/node-1/wal/directory.key"
        item["owner"] = item["owner"].replace("/42/7/", "/42/1/")
        wal = base / item["path"]
        wal.parent.mkdir(parents=True)
        wal.write_bytes(b"wal envelope")
    raw = json.dumps(dict(version=1, copies=[item])).encode()
    (base / "inventory.json").write_bytes(raw)
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory="inventory.json",
        inventory_sha256=digest(raw),
    )
    files = RestartFiles(base, [scope])
    index = {
        "wal": [
            dict(
                cluster="cluster",
                voter="1",
                scope_id="local",
                ref=item["ref"],
                envelope_sha256=item["sha256"],
            )
        ]
    }
    pins = files.check("cluster", ["1"], index)
    (base / item["path"]).with_name("active.log").write_bytes(b"new records")
    assert current_generations(pins)
    group = base / "group-42"
    voter = selector.parent if compacted_wal else group / "node-1"
    (voter / "quepaxa-results.v2").write_bytes(b"advancing cursor")
    (voter / "quepaxa-wal-operator-file").touch()
    (voter / "quepaxa-voter-snapshot.partial.progress").write_bytes(bytes(120))
    assert current_generations(pins)
    if name == "archive":
        # Publication of the first archive and reclamation two epochs
        # later can both leave packages outside the group directory.
        _, catalog, _, _, epoch, _ = item["owner"].split("/")
        history = base / "quepaxa-history-archives" / catalog
        if compacted_wal:
            extra = (
                history
                / f".reclaimed-42-{int(epoch) - 2}"
                / "quepaxa-handoff-archive.v1"
            )
        else:
            extra = history / ".pending-42-1" / "quepaxa-handoff-archive.v1.partial"
    elif name.startswith("current/"):
        extra = voter / name.removeprefix("current/")
    else:
        extra = group / name
    extra.parent.mkdir(parents=True, exist_ok=True)
    extra.write_bytes(b"transfer")
    assert not current_generations(pins)
    failure = (
        "unexpected restart selector or snapshot"
        if name == "current/quepaxa-voter-snapshot.partial"
        else "unlisted.*QuePaxa restart"
    )
    with pytest.raises(ValueError, match=failure):
        files.check("cluster", ["1"], index)


@pytest.mark.parametrize("retained", [False, True])
@pytest.mark.parametrize("inherited", [False, True])
def test_restart_index_includes_selected_snapshot(compacted, retained, inherited):
    item, audit, _, _ = compacted
    if inherited:
        for row in (item, audit):
            row["quepaxa_generation"].update(
                id=None, selector_sha256=None, cut_index=None, cut_hash=None
            )
    index = voter_key_index(
        {"cluster": {"order": ["1"]}},
        {
            ("cluster", "1"): {
                "scope_id": "scope",
                "stores": {} if retained else {"selected": "wal"},
            }
        },
        {"scope": {"selected": audit}},
        history={("cluster", "1"): {("scope", "selected"): audit}}
        if retained
        else None,
    )
    assert set(index) == {"wal", "primary", "frozen", "witness", "payload"}
    pin = item["quepaxa_generation"]
    (wal,) = index.pop("wal")
    assert wal.get("retained", False) is retained
    for role, uses in index.items():
        assert uses == [
            dict(
                wal,
                backend="quepaxa",
                group=pin["group"],
                transfer_scope=pin["transfer_scope"],
                snapshot_index=pin["snapshot_index"],
                generation_id=pin["id"],
                selector_sha256=pin["selector_sha256"],
                transfer_role=role,
                package_sha256=item["quepaxa_package_sha256"],
            )
        ]


def test_quepaxa_sibling_claim_cannot_appear_on_a_copy(compacted):
    item, _, _, _ = compacted
    item["quepaxa_siblings_sha256"] = "ad" * 32
    with pytest.raises(ValueError, match="sibling evidence"):
        load(item)


def test_compacted_dependencies(compacted):
    item, audit, _, _ = compacted
    assert load(item) == [item]
    match_history_pin(item, audit)
    deps = retained_dependencies(audit, True)
    assert deps.keys == {"wal", "primary", "frozen", "witness", "payload"}
    assert deps.ciphers == {"aes256-gcm"}
    # A directory envelope alone doesn't establish full payload cipher coverage.
    assert deps.cipher_scope_complete is False


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "history",
        "format",
        "destroyed",
        "id",
        "uppercase",
        "selector",
        "unbound_cut",
        "extra_tag",
        "cut",
        "large",
        "equal",
        "package",
        "scope",
        "owner",
        "group",
        "node",
        "epoch",
        "group_path",
        "extra",
        "boolean",
        "snapshot",
        "path",
        "marker",
    ],
)
def test_compacted_inventory_rejects_unbound_pins(compacted, fault):
    item, _, _, _ = compacted
    pin = item["quepaxa_generation"]
    if fault == "missing":
        del item["quepaxa_generation"]
        del item["quepaxa_package_sha256"]
    elif fault == "history":
        item["quepaxa_history"] = {}
    elif fault == "format":
        item["format"] = "afe"
    elif fault == "destroyed":
        item["disposition"] = "destroyed"
    elif fault == "marker":
        item["inherited_journal_marker_sha256"] = "ba" * 32
    elif fault == "id":
        pin["id"] = "32" * 16
    elif fault == "uppercase":
        pin["snapshot_hash"] = "AB" * 32
    elif fault == "selector":
        pin["selector_sha256"] = digest(b"")
    elif fault == "unbound_cut":
        pin["cut_index"] = 34
    elif fault == "extra_tag":
        pin["install_tag"] = "ab" * 32
    elif fault == "cut":
        pin["cut_index"] = 27
    elif fault == "large":
        pin["cut_index"] = 2**64
    elif fault == "equal":
        pin["cut_index"] = 28
    elif fault == "package":
        del item["quepaxa_package_sha256"]
    elif fault == "scope":
        pin["transfer_scope"] = "00" * 16
    elif fault == "owner":
        item["owner"] = item["owner"].replace("-wal", "-metadata")
    elif fault == "group":
        pin["group"] += 1
    elif fault == "node":
        item["path"] = item["path"].replace("node-1", "node-2")
    elif fault == "epoch":
        item["path"] = item["path"].replace("-epoch-7", "-epoch-8")
    elif fault == "group_path":
        item["path"] = item["path"].replace("group-42", "group-43")
    elif fault == "extra":
        pin["unknown"] = 1
    elif fault == "boolean":
        pin["group"] = True
    elif fault == "snapshot":
        pin["snapshot_index"] = 0
    elif fault == "path":
        item["path"] = "../" + item["path"]
    with pytest.raises(ValueError):
        load(item)


@pytest.mark.parametrize(
    "fault",
    ["scope", "group", "missing", "cut", "role", "package", "boolean", "history"],
)
def test_compacted_transfer_requires_exact_native_evidence(compacted, fault):
    item, audit, _, _ = compacted
    transfer = audit["quepaxa_transfer"]
    if fault == "scope":
        transfer["transfer_scope"] = "cd" * 16
    elif fault == "group":
        audit["quepaxa_generation"]["group"] = 43
    elif fault == "missing":
        del audit["quepaxa_transfer"]
    elif fault == "cut":
        transfer["index"] = 33
    elif fault == "role":
        transfer["primary_key_id"] = None
    elif fault == "package":
        del audit["quepaxa_package_sha256"]
    elif fault == "boolean":
        audit["quepaxa_generation"]["cut_index"] = True
    elif fault == "history":
        audit["quepaxa_history"] = {}
    with pytest.raises(ValueError):
        quepaxa_transfer(audit)
    with pytest.raises(ValueError):
        match_history_pin(item, audit)


def test_selected_wal_rewrap_preserves_image_binding(compacted):
    item, audit, _, _ = compacted
    mirror = dict(item, ref="mirror", sha256="ab" * 32)
    row = dict(
        audit, ref="mirror", expected_sha256=mirror["sha256"], wrapping_key_id="new"
    )
    assert retention_conflict([item, mirror], [audit, row]) is None
    row["quepaxa_package_sha256"] = mirror["quepaxa_package_sha256"] = "dd" * 32
    assert (
        retention_conflict([item, mirror], [audit, row])
        == "conflicting_directory_evidence"
    )
    changed = dict(
        audit, quepaxa_generation=dict(item["quepaxa_generation"], cut_index=34)
    )
    assert restored_contents([audit]) != restored_contents([changed])


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_selector",
        "missing_image",
        "changed_selector",
        "changed_image",
        "partial",
        "unlisted",
        "wrong_cut",
        "bad_checksum",
    ],
)
def test_compacted_restore_audits_both_sidecars(compacted, tmp_path, fault):
    item, audit, selector, image = compacted
    if fault == "wrong_cut":
        item["quepaxa_generation"]["cut_index"] = audit["quepaxa_generation"][
            "cut_index"
        ] = 34
    elif fault == "bad_checksum":
        selector.write_bytes(selector.read_bytes()[:100] + bytes(32))
        item["quepaxa_generation"]["selector_sha256"] = audit["quepaxa_generation"][
            "selector_sha256"
        ] = digest(selector.read_bytes())
    paths = SnapshotPaths()
    if fault in ("wrong_cut", "bad_checksum"):
        # Reject inconsistent pins even before the restored disk is mounted.
        with pytest.raises(ValueError, match="selector digest"):
            paths.register(tmp_path.resolve(), item, audit)
        return
    paths.register(tmp_path.resolve(), item, audit)
    if fault == "missing_selector":
        selector.unlink()
    elif fault == "missing_image":
        image.unlink()
    elif fault == "changed_selector":
        selector.write_bytes(b"bad")
    elif fault == "changed_image":
        image.write_bytes(b"bad")
    elif fault == "partial":
        image.with_suffix(".v1.partial").write_bytes(b"other")
    elif fault == "unlisted":
        (selector.parent / SNAPSHOT_NAME).write_bytes(b"other")
    merged = SnapshotPaths()
    merged.include(paths)
    args = (dict.fromkeys(paths.paths, "restored"), {"restored"}, merged.envelopes)
    if fault:
        with pytest.raises(ValueError):
            verify_mounted_files(*args, inventory=merged)
    else:
        result = verify_mounted_files(*args, inventory=merged)
        assert result["verified_payloads"] == 2


def test_compacted_first_epoch_and_opaque_owner(compacted):
    item, _, _, _ = compacted
    item["path"] = item["path"].replace("-quepaxa-epoch-7", "")
    item["owner"] = item["owner"].replace("/42/7/1", "/42/1/1")
    assert load(item) == [item]
    item["owner"] = item["owner"].replace("/2/42/", "/0/42/")
    with pytest.raises(ValueError, match="QuePaxa"):
        load(item)


def test_compacted_restore_rejects_even_listed_stale_wal(compacted, tmp_path):
    item, audit, selector, _ = compacted
    base = tmp_path.resolve()
    paths = SnapshotPaths()
    paths.register(base, item, audit)
    stale = selector.parent / "wal/directory.key"
    stale.parent.mkdir()
    stale.write_bytes(b"old")
    paths.register(
        base,
        {
            "format": "directory_key",
            "path": str(stale.relative_to(base)),
            "sha256": digest(b"old"),
        },
        {},
    )
    with pytest.raises(ValueError, match="mounted QuePaxa WAL envelope"):
        verify_mounted_files(
            dict.fromkeys(paths.paths, "restored"),
            {"restored"},
            paths.envelopes,
            inventory=paths,
        )


@pytest.mark.parametrize(
    "fault", [None, "selector", "first_epoch", "wrong_index", "partial"]
)
def test_successor_base_without_local_selector(compacted, tmp_path, fault):
    item, audit, selector, image = compacted
    base = tmp_path.resolve()
    voter = selector.parent
    source = base / item["path"]
    wal = voter / "wal"
    source.parent.rename(wal)
    item["path"] = str((wal / "directory.key").relative_to(base))
    image.unlink()
    image.parent.rmdir()
    if fault != "selector":
        selector.unlink()
    payload = voter / SNAPSHOT_NAME
    payload.write_bytes(
        b"AFQASNP4"
        + b"".join(i.to_bytes(8, "big") for i in (42, 2, 28))
        + b"3" * 32
        + bytes(64)
    )
    for row in (item, audit):
        row["quepaxa_generation"].update(
            id=None, selector_sha256=None, cut_index=None, cut_hash=None
        )
        row["quepaxa_package_sha256"] = digest(payload.read_bytes())
    if fault == "first_epoch":
        item["owner"] = item["owner"].replace("/42/7/1", "/42/1/1")
        item["path"] = item["path"].replace("-quepaxa-epoch-7", "")
        with pytest.raises(ValueError):
            load(item)
        return
    assert load(item) == [item]
    paths = SnapshotPaths()
    paths.register(base, item, audit)
    if fault == "wrong_index":
        paths.generation_selectors[selector]["snapshot_index"] += 1
    if fault == "partial":
        payload.with_suffix(".v1.partial").write_bytes(b"incomplete")
    args = (dict.fromkeys(paths.paths, "restored"), {"restored"}, paths.envelopes)
    if fault:
        with pytest.raises(ValueError):
            verify_mounted_files(*args, inventory=paths)
    else:
        assert verify_mounted_files(*args, inventory=paths)["verified_payloads"] == 1


@pytest.mark.parametrize(
    "extra",
    [
        SELECTOR_NAME,
        SNAPSHOT_NAME,
        "quepaxa-snapshot-download.v1.partial",
        "quepaxa-voter-snapshot.partial",
    ],
)
def test_envelope_only_scan_blocks_unlisted_transfers(tmp_path, extra):
    from verify_retained_backup_keys import (
        reconcile_directory_envelopes,
        directory_envelope_members,
    )

    root = tmp_path.resolve()
    (root / extra).write_bytes(b"unlisted")
    report = reconcile_directory_envelopes(
        {root: directory_envelope_members(root)}, [], [], root
    )
    assert report[0]["reason"] == "incomplete_quepaxa_inventory"


def test_detached_selected_generation_needs_transfer_root(compacted, tmp_path):
    from recovery.envelope_rotation import require_voter_roots

    item, _, _, _ = compacted
    item["path"] = item["path"].replace("group-42/", "retained/")
    # A retained voter can keep its native generation and lose the group
    # prefix. Its selector and in-flight transfers remain above that generation.
    copies = load(item)
    selected = (tmp_path / item["path"]).parents[1]
    with pytest.raises(ValueError, match="covering directory root"):
        require_voter_roots(copies, tmp_path, [selected])
    require_voter_roots(copies, tmp_path, [selected.parent])


@pytest.mark.parametrize("kind", ["catalog", "agent", "detached"])
def test_quepaxa_wal_walk_covers_pending_voter_transfer(tmp_path, kind):
    from recovery.envelope_rotation import require_voter_roots
    from recovery.quepaxa import catalog_targets
    from recovery.snapshots import check_mounts
    from verify_retained_backup_keys import (
        directory_envelope_members,
        reconcile_directory_envelopes,
    )

    base = tmp_path.resolve()
    disk = base / "retained"
    if kind == "detached":
        disk /= "node-1"
        owner = f"quepaxa-wal/{'61' * 32}/7/17/1/1"
    else:
        group = 42 if kind == "agent" else None
        owner = catalog_targets(1, "61" * 32, agent_group=group)[0].owner
    wal = disk / "wal"
    wal.mkdir(parents=True)
    envelope = wal / "directory.key"
    envelope.write_bytes(b"wal envelope")
    item = dict(
        ref="wal",
        format="directory_key",
        path=str(envelope.relative_to(base)),
        sha256=digest(envelope.read_bytes()),
        owner=owner,
    )
    audit = dict(ref=item["ref"], status="verified_other_key")

    def walk(root):
        scans = {root: directory_envelope_members(root)}
        require_voter_roots([item], base, scans)
        return reconcile_directory_envelopes(scans, [item], [audit], base)[0]

    # The progress record holds no wrapped key. A partial image can carry
    # its own key even before the voter has selected a generation.
    (disk / "quepaxa-voter-snapshot.partial.progress").write_bytes(bytes(120))
    assert walk(disk)["status"] == "verified"
    paths = SnapshotPaths()
    paths.register(base, item, audit)
    policy = dict(directory_envelope_roots=[str(disk)], repository_roots=[])
    owners = check_mounts([("disk", policy, paths.paths)], {"disk"})
    args = (owners, {"disk"}, paths.envelopes)
    verify_mounted_files(*args, inventory=paths)
    (disk / "quepaxa-voter-snapshot.partial").write_bytes(b"transfer")
    assert walk(disk)["reason"] == "incomplete_quepaxa_inventory"
    with pytest.raises(ValueError, match="unlisted mounted QuePaxa"):
        verify_mounted_files(*args, inventory=paths)
    with pytest.raises(ValueError, match="covering directory root"):
        walk(wal)


@pytest.mark.parametrize(
    "transfer",
    [
        "node-1-quepaxa-epoch-6/" + SNAPSHOT_NAME,
        "node-1-quepaxa-epoch-7/quepaxa-voter-snapshot.partial",
        "node-1-quepaxa-epoch-8/" + SNAPSHOT_NAME,
        "node-1-learner.partial",
    ],
)
def test_voter_walk_covers_overlapping_quepaxa_epochs(compacted, tmp_path, transfer):
    from recovery import quepaxa_siblings
    from recovery.envelope_rotation import require_voter_roots
    from verify_retained_backup_keys import (
        directory_envelope_members,
        reconcile_directory_envelopes,
    )

    item, audit, selector, _ = compacted
    base = tmp_path.resolve()
    group = selector.parent.parent
    prior = group / "node-1-quepaxa-epoch-6"
    wal = prior / "wal"
    wal.mkdir(parents=True)
    envelope = wal / "directory.key"
    envelope.write_bytes(b"previous WAL")
    old = dict(
        ref="old",
        format="directory_key",
        path=str(envelope.relative_to(base)),
        sha256=digest(envelope.read_bytes()),
        owner=item["owner"].replace("/42/7/1", "/42/6/1"),
    )
    copies = [old, item]
    # A WAL walk misses inherited packages. A selected-generation walk
    # also misses the voter-level selector and pending transfers.
    for copy, root in (
        (old, wal),
        (item, (base / item["path"]).parents[1]),
        (dict(old, owner="opaque"), wal),
    ):
        with pytest.raises(ValueError, match="covering directory root"):
            require_voter_roots([copy], base, [root])
    require_voter_roots(copies, base, [prior, selector.parent])

    receipts = [dict(ref="old", status="verified_other_key"), audit]
    roots = [prior, selector.parent]

    def walk(roots, pins=None, copies=copies, receipts=receipts):
        scans = {path: directory_envelope_members(path) for path in roots}
        require_voter_roots(copies, base, scans)
        if pins is None:
            pins = quepaxa_siblings.capture(base, copies, scans)
        return reconcile_directory_envelopes(
            scans, copies, receipts, base, siblings=pins
        )

    assert walk([group])[0]["status"] == "verified"
    # The predecessor is still present and must have its own envelope receipt.
    assert walk(roots[1:], copies=[item], receipts=[audit])[0]["status"] == "unverified"
    pins = quepaxa_siblings.capture(base, copies, roots)
    narrow = walk(roots, pins)
    assert all(row["status"] == "verified" for row in narrow)
    assert narrow[0]["quepaxa_siblings_sha256"] == narrow[1]["quepaxa_siblings_sha256"]
    incoming = group / transfer
    incoming.parent.mkdir(exist_ok=True)
    incoming.write_bytes(b"unverified transfer")
    assert walk([group])[0]["reason"] == "incomplete_quepaxa_inventory"
    assert any(row["status"] == "unverified" for row in walk(roots, pins))
    assert any(row["status"] == "unverified" for row in walk(roots))


@pytest.mark.parametrize(
    "name",
    [
        "node-1-learner.partial",
        "node-1-learner-" + "ad" * 32 + ".snapshot",
        "node-1-quepaxa-epoch-2/" + SNAPSHOT_NAME,
        "node-1-quepaxa-epoch-2/quepaxa-wal-" + "02" * 16 + "/wal/directory.key",
    ],
)
def test_mounted_voter_tracks_sibling_transfer_after_scan(tmp_path, name):
    from recovery.snapshots import MountedGenerations

    group = tmp_path.resolve() / "group-42"
    voter = group / "node-1"
    key = voter / "wal/directory.key"
    key.parent.mkdir(parents=True)
    key.write_bytes(b"verified")
    # A sibling table has its own scope. Reclaimed epoch markers have no key.
    (group / "table-db").mkdir()
    (group / "table-db/directory.key").write_bytes(b"separate")
    other = group / "node-1-quepaxa-epoch-2"
    other.mkdir()
    (other / "quepaxa-applied.v1").touch()
    args = ({voter: "restored"}, {"restored"}, {key: digest(key.read_bytes())})
    pins = MountedGenerations()
    verify_mounted_files(*args, generations=pins)
    pins.check()
    incoming = group / name
    incoming.parent.mkdir(parents=True, exist_ok=True)
    incoming.write_bytes(b"unlisted")
    with pytest.raises(ValueError, match="changed"):
        pins.check()
    with pytest.raises(ValueError, match="unlisted QuePaxa"):
        verify_mounted_files(*args)


@pytest.mark.parametrize("location", ["voter", "generation", "group", "archive"])
def test_interrupted_mounted_transfer_rechecked_on_coarse_filesystem(
    compacted, tmp_path, monkeypatch, location
):
    from recovery import snapshots

    item, audit, selector, image = compacted
    disk = tmp_path.resolve()
    voter = selector.parent
    archive = disk / "quepaxa-history-archives" / ("ce" * 32) / ".pending-42-6"
    incoming = {
        "voter": voter / "quepaxa-voter-snapshot.partial",
        "generation": image.parent / (SNAPSHOT_NAME + ".partial"),
        "group": voter.parent / "node-2-learner.partial",
        "archive": archive / "quepaxa-handoff-archive.v1.partial",
    }[location]
    incoming.parent.mkdir(parents=True, exist_ok=True)
    inventory = SnapshotPaths()
    inventory.register(disk, item, audit)
    root = voter if location in ("voter", "generation") else disk
    args = ({root: "restored"}, {"restored"}, inventory.envelopes)
    pins = snapshots.MountedGenerations()
    verify_mounted_files(*args, inventory=inventory, generations=pins)
    pins.check()

    # Model creation in the same clock tick without a directory size change.
    original = snapshots.file_generation
    parent = pins.observed[incoming.parent]

    def coarse(info):
        observed = original(info)
        return parent if parent[:2] == observed[:2] else observed

    monkeypatch.setattr(snapshots, "file_generation", coarse)
    monkeypatch.setattr("recovery.generations.file_generation", coarse)
    incoming.write_bytes(b"interrupted image")
    with pytest.raises(ValueError, match="mounted snapshot changed"):
        pins.check()
    with pytest.raises(ValueError, match="unlisted mounted QuePaxa"):
        verify_mounted_files(*args, inventory=inventory)


@pytest.mark.parametrize("magic", [b"QWG1", b"QWG2", b"QWG3"])
def test_restart_data_checkpoints_follow_selected_generation(
    compacted, tmp_path, magic, monkeypatch
):
    import struct
    from recovery.rolling import _data_progress
    from test_quepaxa_journals import selector_bytes

    item, audit, selector, image = compacted
    cut = 28 if magic == b"QWG2" else 33
    prefix = b"3" if cut == 28 else b"2"
    selector.write_bytes(
        selector_bytes(
            magic,
            generation_id=b"1" * 16,
            cut_index=cut,
            cut_hash=prefix * 32,
            snapshot_index=28,
            snapshot_hash=b"3" * 32,
        )
    )
    install = magic == b"QWG2"
    if install:
        image.write_bytes(bytes(100) + b"t" * 32)
    for row in (item, audit):
        if install:
            row["quepaxa_generation"]["install_tag"] = (b"t" * 32).hex()
            row["quepaxa_package_sha256"] = digest(image.read_bytes())
        row["quepaxa_generation"].update(
            cut_index=cut,
            cut_hash=(prefix * 32).hex(),
            selector_sha256=digest(selector.read_bytes()),
        )
    base = tmp_path.resolve()
    raw = json.dumps(dict(version=1, copies=[item])).encode()
    (base / "inventory.json").write_bytes(raw)
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory="inventory.json",
        inventory_sha256=digest(raw),
    )
    files = RestartFiles(base, [scope])
    index = voter_key_index(
        {"cluster": {"order": ["1"]}},
        {("cluster", "1"): dict(scope_id="local", stores={"selected": "wal"})},
        {"local": {"selected": audit}},
        data_owners={("local", "selected"): item["owner"]},
    )
    assert [
        key
        for key, uses in index.items()
        if any("quepaxa_data_owner" in u for u in uses)
    ] == ["wal"]
    members = {"42": {"1": 0}}
    pin = dict(
        membership_format="catalog-placements-v1",
        placement=dict(backend="quepaxa", generations=members),
    )

    def checkpoint(position, value, tag=b"t" if install else None):
        magic = b"QPC5" if tag else b"QPC4"
        payload = magic + struct.pack("<QQQ", 42, 2, position) + value * 32
        if tag:
            payload += struct.pack(">Q", cut) + tag * 32
        return payload + blake3(payload).digest()

    cursor = checkpoint(cut, prefix)
    active = selector.parent if magic == b"QWG1" else image.parent
    for root in (selector.parent, image.parent):
        (root / "quepaxa-applied.v1").write_bytes(
            cursor if root == active else b"stale"
        )
    from recovery.generations import current_generations

    from recovery import restart_files

    original = restart_files.read_bytes
    live = active / "quepaxa-applied.v1"
    sources = []

    def moving_cursor(pins, **kwargs):
        raw = original(pins, **kwargs)
        if pins[-1][0] == live:
            newer = active / "newer"
            newer.write_bytes(checkpoint(cut + 1, b"n"))
            newer.replace(live)
        return raw

    with monkeypatch.context() as change:
        change.setattr(restart_files, "read_bytes", moving_cursor)
        # Reject an incomplete roster before reading any live checkpoint.
        with pytest.raises(ValueError, match="incomplete QuePaxa"):
            files.data_checkpoints("cluster", index, {"42": {"1": 0, "2": 0}})
        assert live.read_bytes() == cursor
        with pytest.raises(ValueError, match="checkpoint changed during sampling"):
            files.data_checkpoints("cluster", index, members, sources=sources)
        assert sources == []
        assert live.read_bytes() != cursor
    live.write_bytes(cursor)
    reports = files.data_checkpoints("cluster", index, members, sources=sources)
    assert current_generations(sources)
    inventory_pins, live_pins = [], []
    files.data_checkpoints(
        "cluster", index, members, sources=inventory_pins, cursor_sources=live_pins
    )
    assert set(inventory_pins) | set(live_pins) == set(sources)
    assert [path for path, _ in live_pins] == [live]
    # Live restart verification must pin the selected cursor even when the
    # verifier has no mounted snapshot inventory covering this voter.
    replacement = active / "replacement"
    replacement.write_bytes(cursor)
    replacement.replace(active / "quepaxa-applied.v1")
    assert not current_generations(sources)
    assert current_generations(inventory_pins)
    assert not current_generations(live_pins)
    assert reports == {"1": {"42": cursor.hex()}}
    _data_progress(pin, "cluster", index).sample(reports, members)
    for invalid in (checkpoint(cut - 1, prefix), checkpoint(cut, b"x")):
        with pytest.raises(ValueError):
            _data_progress(pin, "cluster", index).sample(
                {"1": {"42": invalid.hex()}}, members
            )
    if install:
        # A matching inventory and audit must still match the pinned package.
        for tag in (b"t", b"x"):
            paths = SnapshotPaths()
            receipt = deepcopy(audit)
            copy = deepcopy(item)
            for data in (receipt, copy):
                data["quepaxa_generation"]["install_tag"] = (tag * 32).hex()
            paths.register(base, copy, receipt)
            args = (
                dict.fromkeys(paths.paths, "restored"),
                {"restored"},
                paths.envelopes,
            )
            if tag == b"t":
                assert (
                    verify_mounted_files(*args, inventory=paths)["verified_payloads"]
                    == 2
                )
            else:
                with pytest.raises(ValueError, match="selector differs"):
                    verify_mounted_files(*args, inventory=paths)
        missing = deepcopy(item)
        del missing["quepaxa_generation"]["install_tag"]
        with pytest.raises(ValueError, match="tag coverage"):
            load(missing)
        for tag in (None, b"x"):
            invalid = checkpoint(cut + 3, b"p", tag)
            (active / "quepaxa-applied.v1").write_bytes(invalid)
            with pytest.raises(ValueError, match="installed snapshot claim"):
                files.data_checkpoints("cluster", index, members)
            with pytest.raises(ValueError, match="installed snapshot claim"):
                _data_progress(pin, "cluster", index).sample(
                    {"1": {"42": invalid.hex()}}, members
                )
        (active / "quepaxa-applied.v1").write_bytes(cursor)
    with pytest.raises(ValueError, match="offline"):
        files.data_checkpoints("cluster", index, members, offline="9")
    selector.write_bytes(b"changed")
    with pytest.raises(ValueError, match="selector"):
        files.data_checkpoints("cluster", index, members)


@pytest.mark.parametrize(
    "case",
    [
        "same",
        "different_tag",
        "different_catalog",
        "different_package",
        "different_prefix",
    ],
)
def test_installation_bindings_across_retained_epochs(compacted, case):
    from recovery.quepaxa_inventory import validate_collection
    from test_quepaxa_journals import selector_bytes

    item, audit, _, _ = compacted

    def installed(epoch, tag, prefix, catalog, package):
        raw = selector_bytes(
            b"QWG2",
            generation_id=bytes([epoch]) * 16,
            cut_index=28,
            snapshot_index=28,
            cut_hash=prefix * 32,
            snapshot_hash=prefix * 32,
        )
        pin = dict(
            item["quepaxa_generation"],
            id=raw[4:20].hex(),
            selector_sha256=digest(raw),
            cut_index=28,
            cut_hash=(prefix * 32).hex(),
            snapshot_hash=(prefix * 32).hex(),
            install_tag=(tag * 32).hex(),
        )
        shared = dict(
            ref=f"epoch-{epoch}",
            quepaxa_generation=pin,
            quepaxa_package_sha256=digest(package),
        )
        source = dict(item, **shared)
        source.update(
            path=f"group-42/node-1-quepaxa-epoch-{epoch}/quepaxa-wal-{pin['id']}/wal/directory.key",
            owner=f"quepaxa-wal/{catalog * 32}/2/42/{epoch}/1",
            sha256=digest(bytes([epoch])),
        )
        receipt = dict(audit, **shared)
        receipt.update(object_id=f"{epoch:02x}" * 16, expected_sha256=source["sha256"])
        return source, receipt

    first, first_row = installed(7, b"t", b"h", "ce", b"image")
    second, second_row = installed(
        8,
        b"x" if case in ("different_tag", "different_package") else b"t",
        b"p" if case == "different_prefix" else b"h",
        "cf" if case == "different_catalog" else "ce",
        b"new" if case in ("different_package", "different_prefix") else b"image",
    )
    copies = [second, first]
    conflict = retention_conflict(copies, [second_row, first_row])
    if case in ("same", "different_package"):
        assert conflict is None
    else:
        assert conflict == "conflicting_directory_evidence"
    if case == "different_prefix":
        with pytest.raises(ValueError, match="predecessor sequence"):
            validate_collection(dict(version=1, copies=copies))
