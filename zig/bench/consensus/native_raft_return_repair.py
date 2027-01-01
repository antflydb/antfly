# SPDX-License-Identifier: Apache-2.0
"""One full-history replacement before a protected native QuePaxa return."""

import hashlib
import json
import os
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

from history_recovery import pin_history
from hosted_catalog_recovery import (
    activate_successor,
    catalog_call,
    successor_control,
    successor_root,
)
from recovery.authority import pin_file, read_verified_document
from recovery.native_return import normalize_plan, plan_digest
from recovery.quepaxa import (
    Shard,
    data_directories,
    native_ready_cut,
    reconcile_activation,
    reconcile_pending,
    successor_digest,
)
from recovery.quepaxa_journals import SELECTOR_NAME

RETIRED = 13
REPLACEMENT = 17
READERS = (1, 2, 3)


def extra_root(root, fixture_command, env):
    """Provision one independent signing root without cloning any live identity."""
    with tempfile.TemporaryDirectory(dir=root) as staging:
        subprocess.run(
            fixture_command,
            env={**env, "ANTFLY_TEST_NATIVE_RETURN_FIXTURE": staging},
            check=True,
            timeout=60,
            capture_output=True,
        )
        row = json.loads((Path(staging) / "roots.json").read_text())[0]
        (Path(staging) / f"voter-{row['node']}").rename(root / f"voter-{REPLACEMENT}")
        return dict(row, node=REPLACEMENT)


def persist(directory, phase, **fields):
    """Keep only the public signed ceremony outside the disposable data roots."""
    raw = json.dumps(
        {"format": f"native_return_repair_{phase}", "version": 1, **fields},
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    pin = hashlib.sha256(raw).hexdigest()
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = directory / f"{phase}-{pin}.json"
    with open(
        path, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)
    ) as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    return pin


def catalog_records(cluster, group):
    records = {}
    key = {"group": group, "predecessor_epoch": 1}
    for reader in READERS:
        records[str(reader)] = {
            "plan": catalog_call(cluster, reader, {"quepaxa_successor_plan": key}),
            **{
                name: catalog_call(
                    cluster,
                    reader,
                    {"quepaxa_successor_ready_cut": {**key, "active": active}},
                )
                for name, active in (("ready", False), ("active", True))
            },
        }
    return records


def replacement_roster(predecessor):
    # Preserve replica ordinals. The catalog need not assign in node-ID order.
    assert predecessor.count(RETIRED) == 1 and REPLACEMENT not in predecessor
    return tuple(REPLACEMENT if n == RETIRED else n for n in predecessor)


def activate_repair(
    cluster, first, enrolled, *, view, control, draft_request, wait, evidence_dir
):
    """Prove that activation (and no pending reservation) permits the next cut."""
    before = normalize_plan(first["plan"])
    assert before["source_epoch"] == 1 and before["image_source"] != RETIRED
    assert plan_digest(before) == first["plan_digest"] and first["receipts"]
    group = before["source_group"]
    shard = Shard(group, before["source_application"])
    predecessor = tuple(before["source_voters"])
    successor = replacement_roster(predecessor)
    nodes = set(predecessor) | set(successor)
    assert nodes.isdisjoint(before["target_voters"])
    assert nodes | set(before["target_voters"]) == set(enrolled)

    def all_live():
        snapshot = view(predecessor)
        if snapshot:
            stores = {s["node_id"]: s for s in snapshot["stores"]}
            if all(stores[n]["live"] and stores[n]["status_generation"] for n in nodes):
                return snapshot

    snapshot = wait(all_live, "all original and replacement roots reporting")
    stores = {s["node_id"]: s for s in snapshot["stores"]}
    status = snapshot["status"]
    assert status["metadata_incarnation"] == before["source_incarnation"]
    for n, identity in enrolled.items():
        assert identity["metadata_incarnation"] == status["metadata_incarnation"]
        assert len(identity["pq_key_id"]) == 32 and any(identity["pq_key_id"])
        assert successor_root(stores[n]) == {
            "node_id": n,
            "store_id": identity["store_id"],
            "root_incarnation": identity["root_incarnation"],
            "root_public_key": identity["public_key"],
        }
        assert identity["node_id"] == n
    for field in ("store_id", "root_incarnation", "public_key", "pq_key_id"):
        assert len({json.dumps(row[field]) for row in enrolled.values()}) == len(
            enrolled
        )
    (table,) = [r["table_id"] for r in snapshot["ranges"] if r["group_id"] == group]
    genesis = {
        "table_id": table,
        "group_id": group,
        "members": [successor_root(stores[n]) for n in predecessor],
    }
    plan = {
        "metadata_group": status["metadata_group_id"],
        "metadata_incarnation": status["metadata_incarnation"],
        "table_id": table,
        "group": group,
        "application": shard.application,
        "predecessor_epoch": 1,
        "predecessor": genesis["members"],
        "successor": [successor_root(stores[n]) for n in successor],
    }
    placement = {
        "incarnation": plan["metadata_incarnation"],
        "shard": shard,
        **{
            name: {m["node_id"]: m["root_incarnation"] for m in plan[name]}
            for name in ("predecessor", "successor")
        },
    }
    digest = successor_digest(plan)
    approval = catalog_call(cluster, 1, {"reserve_quepaxa_successor": plan})
    pending = reconcile_pending(catalog_records(cluster, group), READERS, **placement)
    assert pending == digest
    donor = before["image_source"]
    seal = {
        "plan": first["plan"],
        "approved": list(bytes.fromhex(first["plan_digest"])),
    }
    for operation in (draft_request, {"seal": seal}):
        assert control(donor, operation) == (409, b"ConflictingSuccessorPlan")

    def operate(voter, action):
        return successor_control(
            cluster,
            stores,
            group,
            "docs",
            voter,
            action,
            approval=approval,
            wait_for_decoder=True,
        )

    ready = operate(donor, {"seal": {}})
    assert bytes(native_ready_cut(ready)["plan_digest"]) == digest
    # The outgoing voter must durably observe its own terminal predecessor cut.
    for node in predecessor:
        assert operate(node, {"seal": {}}) == ready
    stage = {"stage": {"donor_node": donor, "cut": ready["cut"]}}
    receipts = [operate(n, stage) for n in successor]
    assert tuple(r["node_id"] for r in receipts) == successor
    assert all(len(r["proof"]["mldsa87"]) == 6170 for r in receipts)
    wait(all_live, "full roster present at activation")
    evidence = activate_successor(cluster, 1, ready, receipts)
    records = catalog_records(cluster, group)
    active = reconcile_activation(records, READERS, **placement)
    assert active == native_ready_cut(ready)
    for reader in READERS:
        assert (
            catalog_call(
                cluster,
                reader,
                {"quepaxa_successor_plan": {"group": group, "predecessor_epoch": 2}},
            )
            is None
        )
    published = wait(lambda: view(successor), "activated successor placement")
    assert all(
        tuple(row["peer_node_ids"]) == successor
        for row in published["placement_intents"]
    )
    pin = persist(
        evidence_dir,
        "activation",
        metadata_group=plan["metadata_group"],
        metadata_incarnation=plan["metadata_incarnation"],
        genesis=genesis,
        plan=plan,
        readiness=evidence,
        active=active,
        enrollments=[enrolled[n] for n in sorted(enrolled)],
    )
    return successor, active["cut"], pin


def require_history(before, image, cut):
    """Bind the successor draft to both the old receipts and the committed cut."""
    old = normalize_plan(before["plan"])
    new = normalize_plan(image["plan"])
    assert plan_digest(new) == image["plan_digest"]
    assert old["source_epoch"] == 1 and new["source_epoch"] == 2
    assert tuple(new["source_voters"]) == replacement_roster(old["source_voters"])
    for key in (
        "source_group",
        "source_incarnation",
        "source_application",
        "image_source",
        "target_group",
        "target_incarnation",
        "target_voters",
        "migration",
    ):
        assert old[key] == new[key]
    assert old["cut"] - 1 <= cut["index"] <= new["cut"] - 1
    if cut["index"] == new["cut"] - 1:
        assert bytes(cut["hash"]).hex() == new["prefix_hash"]
    # Witness replay retains decision order, including every preceding epoch.
    history = before["receipts"]
    assert history and image["receipts"][: len(history)] == history


def _archive_cut(record):
    cut = dict(record["cut"])
    if isinstance(cut["hash"], str):
        cut["hash"] = list(cut["hash"].encode())
    return cut


def predecessor_directories(replica, node, shard, incarnation, targets, cut):
    """Check every retained WAL. The original can coexist with a sealed archive."""
    assert shard.epoch == 1
    (wal,) = [t for t in targets if t.role == "wal"]
    base = archive_path(shard, incarnation)
    manifest = replica / base / "archive.v1.json"
    if not (replica / base).exists():
        assert (replica / wal.path / "directory.key").is_file()
        return targets
    assert manifest.is_file() and not manifest.is_symlink()
    assert _archive_cut(json.loads(manifest.read_bytes())) == cut
    journal = wal._replace(
        path=str(base / "wal"), owner=shard.history_owner(node, incarnation)
    )
    kept = [t for t in targets if t != wal or (replica / t.path).exists()]
    return [*kept, journal]


def archive_path(shard, incarnation):
    return Path("quepaxa-history-archives") / incarnation / f"{shard.group}-1"


def _reclaim_pending(root):
    # The source can use a selected generation. Inspect only its WAL siblings,
    # never the payload tree. A disappearing generation retries the observation.
    def pending(directory):
        return (directory / "wal").exists() or any(
            item.name == SELECTOR_NAME + ".partial"
            or item.name.startswith("quepaxa-retired-wal-")
            for item in directory.iterdir()
        )

    return pending(root) or any(
        pending(item)
        for item in root.iterdir()
        if item.name.startswith("quepaxa-wal-") and item.is_dir()
    )


def wait_for_archives(profile, plan, wait):
    """Let each predecessor finish publishing and reclaiming before stopping it."""
    shard = Shard(plan["source_group"], plan["source_application"])
    archive = archive_path(shard, plan["source_incarnation"].encode().hex())

    def settled():
        for n in plan["source_voters"]:
            disk = profile.root / f"voter-{n}"
            original = disk / shard.wal_path(shard.group, n, 1)
            published = disk / archive
            try:
                if (
                    not (published / "archive.v1.json").is_file()
                    or not (published / "wal/directory.key").is_file()
                    or _reclaim_pending(original.parent)
                    or any(
                        item.name.startswith((".pending-", ".reclaimed-"))
                        for item in published.parent.iterdir()
                    )
                ):
                    return None
            except FileNotFoundError:
                return None
        return True

    wait(settled, "all predecessor archives published and original WALs reclaimed")


def restart_interrupted_reclamation(profile, plan, cut, node, *, stop, start, wait):
    """Recreate a partial delete after the protected predecessor WAL rename."""
    assert plan["protected_native"] is True and plan["source_epoch"] == 1
    assert node == plan["image_source"] and node in plan["source_voters"]
    shard = Shard(plan["source_group"], plan["source_application"])
    disk = profile.root / f"voter-{node}"
    source = (disk / shard.wal_path(shard.group, node, 1)).parent
    archive = disk / archive_path(shard, plan["source_incarnation"].encode().hex())
    wait_for_archives(profile, plan, wait)
    stop(node)
    # This fixture covers the original, full-history generation only.
    assert (
        source.resolve(strict=True) == source and not (source / SELECTOR_NAME).exists()
    )
    manifest = archive / "archive.v1.json"
    before = manifest.read_bytes()
    record = json.loads(before)
    config = record["config"]
    assert (config["group"], config["epoch"], config["node"]) == (shard.group, 1, node)
    assert _archive_cut(record) == cut and len(cut["hash"]) == 32
    # Never move a retained copy or clean it up from the harness. Only the
    # reauthenticated native archive owner can finish deleting this sibling.
    retired = source / ("quepaxa-retired-wal-" + bytes(cut["hash"]).hex())
    retired.mkdir(mode=0o700)
    (retired / "remaining-segment").touch(exist_ok=False)
    start(node)
    wait_for_archives(profile, plan, wait)
    assert not retired.exists() and manifest.read_bytes() == before


@dataclass(frozen=True)
class RepairEvidence:
    directory: Path
    activation_sha256: str
    cutover_sha256: str

    @property
    def pins(self):
        return dict(
            activation_sha256=self.activation_sha256,
            cutover_sha256=self.cutover_sha256,
        )

    def path(self, phase):
        return self.directory / f"{phase}-{self.pins[phase + '_sha256']}.json"

    def arguments(self, digest):
        return [
            "--retained-return-lineage",
            digest,
            self.path("activation"),
            self.activation_sha256,
            self.path("cutover"),
            self.cutover_sha256,
        ]

    def disks(self, profile, plan, pin):
        """Bind the registered holds to the original and successor physical roots."""
        activation = read_verified_document(
            pin_file(self.path("activation")),
            self.activation_sha256,
            "activation changed",
        )
        original = [row["node_id"] for row in activation["genesis"]["members"]]
        current = plan["source_voters"]
        assert replacement_roster(original) == tuple(current)
        assert set(profile.source_nodes) == set(original) | set(current)
        scope = plan["source_incarnation"].encode().hex()
        ready = native_ready_cut(activation["active"])
        group, app = plan["source_group"], plan["source_application"]
        assert ready["group"] == group and ready["predecessor_epoch"] == 1
        parent = Shard(group, app)
        for node in profile.source_nodes:
            disk = profile.root / f"voter-{node}"
            shard = Shard(group, app, 2) if node in current else parent
            targets = data_directories(node, scope, profile.root_id(node), [shard])
            flags = ["--disk-shard", disk, str(group), str(app), str(shard.epoch)]
            if node in original:
                from recovery.quepaxa_history import history_targets

                archive = disk / archive_path(parent, scope)
                digest = pin_history(archive, ready, node, len(original))
                manifest = read_verified_document(
                    pin_file(archive / "archive.v1.json"), digest, "archive changed"
                )
                assert manifest.get("snapshot") is None
                history = dict(
                    manifest_sha256=digest,
                    ready=ready,
                    node=node,
                    voters=len(original),
                    compacted=False,
                )
                package = manifest.get("handoff")
                if package:
                    history.update(
                        snapshot_index=package["index"], transfer_scope=profile.scope
                    )
                ring = profile.rings[node]["WAL"].stem
                path = profile.root / "retained-donors" / f"history-{node}.json"
                pin(path, history)
                flags.extend(["--history", disk, str(app), ring, path])
                ((_, journal, _),) = history_targets(
                    node, scope, [(app, ring, history)]
                )
                targets = [t for t in targets if t.owner != journal.predecessor_owner]
                targets.append(journal)
            yield node, targets, flags
