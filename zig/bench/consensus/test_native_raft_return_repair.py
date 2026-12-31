# SPDX-License-Identifier: Apache-2.0
"""Offline checks for the optional repaired-source qualification."""

import hashlib
import json
import os
import stat
import subprocess
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
import collect_native_return_inventory as bundles  # noqa: E402
import hosted_catalog_recovery as hosted  # noqa: E402
import native_raft_return_donors as donors  # noqa: E402
from recovery import native_return, return_lineage  # noqa: E402
from recovery.quepaxa_journals import HISTORY_PACKAGE  # noqa: E402
import native_raft_return_fleet as fleet  # noqa: E402
import native_raft_return_repair as repair  # noqa: E402
import test_native_raft_return_fleet as fixtures  # noqa: E402
from recovery.quepaxa import CATALOG_GROUP, data_directories  # noqa: E402


class ReplacementTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ReturnedFleetTests()
        self.addCleanup(self.fixture.doCleanups)
        self.fixture.setUp()
        self.root = self.fixture.profile.root
        self.incarnation = self.fixture.plan["source_incarnation"]
        self.before = dict(
            plan=dict(self.fixture.plan, source_voters=[12, 13, 11]),
            receipts=[{"index": 5}],
        )
        self.before["plan_digest"] = repair.plan_digest(self.before["plan"])
        self.enrolled = {
            node: dict(
                metadata_incarnation=self.incarnation,
                node_id=node,
                store_id=node,
                root_incarnation=2**100 + node,
                public_key=[node] * 32,
                pq_key_id=[node + 20] * 32,
            )
            for node in range(11, 18)
        }
        self.activated = False
        self.bad_receipt = False
        self.pending_next = False
        self.native_control = Mock(return_value=(409, b"ConflictingSuccessorPlan"))
        self.sealed = []

    def view(self, voters):
        self.assertEqual(voters, (12, 17, 11) if self.activated else (12, 13, 11))
        return dict(
            status=dict(
                metadata_incarnation=self.incarnation,
                metadata_group_id=CATALOG_GROUP,
            ),
            ranges=[dict(group_id=7, table_id=10)],
            placement_intents=[dict(peer_node_ids=list(voters)) for _ in voters],
            stores=[
                dict(
                    node_id=n,
                    store_id=n,
                    replica_root_incarnation=row["root_incarnation"],
                    replica_root_public_key=row["public_key"],
                    live=True,
                    status_generation=1,
                )
                for n, row in self.enrolled.items()
            ],
        )

    def catalog(self, cluster, reader, payload):
        ((key, body),) = payload.items()
        if key == "reserve_quepaxa_successor":
            self.plan = body
            self.ready = dict(
                group=7,
                predecessor_epoch=1,
                plan_digest=list(repair.successor_digest(body)),
                cut=dict(index=7, hash=[7] * 32),
            )
            return {"digest": self.ready["plan_digest"]}
        if key == "quepaxa_successor_plan":
            if body["predecessor_epoch"] == 2 and not self.pending_next:
                return None
            return self.plan
        if key == "quepaxa_successor_ready_cut":
            return self.ready if self.activated else None
        if key == "record_quepaxa_successor_readiness":
            self.assertEqual(body["ready"], self.ready)
            self.assertEqual([r["node_id"] for r in body["receipts"]], [12, 17, 11])
            return self.ready
        self.assertEqual(key, "activate_quepaxa_successor")
        self.assertEqual(body, self.ready)
        self.activated = True
        return self.ready

    def operate(self, cluster, stores, group, table, node, action, **options):
        self.assertEqual((group, table), (7, "docs"))
        self.assertTrue(options["wait_for_decoder"])
        if "seal" in action:
            self.sealed.append(node)
            return self.ready
        self.assertEqual(action["stage"], {"donor_node": 11, "cut": self.ready["cut"]})
        size = 1 if node == 17 and self.bad_receipt else 6170
        return dict(node_id=node, proof={"mldsa87": "A" * size})

    def activate(self):
        with (
            patch.object(repair, "catalog_call", self.catalog),
            patch.object(hosted, "catalog_call", self.catalog),
            patch.object(repair, "successor_control", self.operate),
        ):
            return repair.activate_repair(
                object(),
                self.before,
                self.enrolled,
                view=self.view,
                control=self.native_control,
                draft_request={"draft": {}},
                wait=self.fixture.wait,
                evidence_dir=self.root,
            )

    def test_replacement_obeys_replica_order_and_retains_public_evidence(self):
        roster, cut, pin = self.activate()
        self.assertEqual(roster, (12, 17, 11))
        self.assertEqual(cut, self.ready["cut"])
        self.assertEqual(set(self.sealed), {11, 12, 13})
        self.assertEqual(
            [list(call.args[1]) for call in self.native_control.call_args_list],
            [["draft"], ["seal"]],
        )
        path = self.root / f"activation-{pin}.json"
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        raw = path.read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), pin)
        value = json.loads(raw)
        self.assertEqual(value["readiness"]["ready"], value["active"])
        self.assertEqual(value["genesis"]["members"], self.plan["predecessor"])
        self.assertEqual(value["enrollments"], list(self.enrolled.values()))
        self.assertNotIn("snapshot_base64", value)

    def test_pending_repair_must_reject_native_seal(self):
        self.native_control.side_effect = [
            (409, b"ConflictingSuccessorPlan"),
            (200, b""),
        ]
        with self.assertRaises(AssertionError):
            self.activate()
        self.assertFalse(self.activated)

    def test_all_roots_and_replacement_proof_required(self):
        self.bad_receipt = True
        with self.assertRaises(AssertionError):
            self.activate()
        self.assertFalse(self.activated)
        self.enrolled[15]["pq_key_id"] = self.enrolled[17]["pq_key_id"]
        self.bad_receipt = False
        with self.assertRaises(AssertionError):
            self.activate()
        self.assertFalse(list(self.root.glob("activation-*.json")))

    def test_new_reservation_disallows_return(self):
        self.pending_next = True
        with self.assertRaises(AssertionError):
            self.activate()
        self.assertFalse(list(self.root.glob("activation-*.json")))

    def test_history_must_preserve_old_receipts_and_same_index_hash(self):
        image = deepcopy(self.before)
        image["plan"].update(source_epoch=2, source_voters=[12, 17, 11])
        image["plan_digest"] = repair.plan_digest(image["plan"])
        cut = dict(index=7, hash=[7] * 32)
        repair.require_history(self.before, image, cut)
        for changed in (dict(cut, index=9), dict(cut, hash=[8] * 32)):
            with self.assertRaises(AssertionError):
                repair.require_history(self.before, image, changed)
        image["receipts"] = []
        with self.assertRaises(AssertionError):
            repair.require_history(self.before, image, cut)

    def test_retained_archive_replaces_only_the_original_wal(self):
        node = 13
        replica = self.root / "voter-13"
        shard = repair.Shard(7, 13)
        incarnation = self.incarnation.encode().hex()
        targets = data_directories(
            node, incarnation, self.fixture.profile.root_id(node), [shard]
        )
        cut = dict(index=7, hash=[7] * 32)
        args = replica, node, shard, incarnation, targets, cut
        self.assertEqual(repair.predecessor_directories(*args), targets)
        base = replica / "quepaxa-history-archives" / incarnation / "7-1"
        base.mkdir(parents=True)
        manifest = base / "archive.v1.json"
        manifest.write_text(json.dumps({"cut": cut}))
        self.assertEqual(len(repair.predecessor_directories(*args)), 7)
        (replica / shard.wal_path(7, node, 1)).rename(base / "wal")
        kept = repair.predecessor_directories(*args)
        self.assertEqual(len(kept), 6)
        self.assertEqual(kept[-1].owner, shard.history_owner(node, incarnation))
        with self.assertRaises(AssertionError):
            repair.predecessor_directories(*args[:-1], dict(cut, index=8))

    def test_archive_wait_includes_private_publication_and_reclamation_names(self):
        self.provision_return()
        disk = self.root / "voter-13"
        shard = repair.Shard(7, 13)
        replica = (disk / shard.wal_path(7, 13, 1)).parent
        catalog = (
            disk / repair.archive_path(shard, self.incarnation.encode().hex())
        ).parent
        retired = "quepaxa-retired-wal-" + "07" * 32
        generation = replica / ("quepaxa-wal-" + "ab" * 16)
        generation.mkdir()

        for name in (
            replica / "wal",
            replica / retired,
            generation / "wal",
            generation / retired,
            replica / (repair.SELECTOR_NAME + ".partial"),
            catalog / ".pending-7-1",
            catalog / ".reclaimed-7-1",
        ):
            with self.subTest(path=name):
                if name.suffix == ".partial":
                    name.write_bytes(b"interrupted selector")
                else:
                    name.mkdir()

                def retry(check, reason):
                    self.assertIsNone(check(), reason)
                    self.assertTrue(name.exists())
                    if name.is_dir():
                        name.rmdir()
                    else:
                        name.unlink()
                    self.assertIs(check(), True)

                repair.wait_for_archives(
                    self.fixture.profile, self.before["plan"], retry
                )

    def test_stopped_reclamation_requires_cold_owner_cleanup(self):
        self.provision_return()
        source = self.root / "voter-11/group-7/node-11"
        retired = source / ("quepaxa-retired-wal-" + "07" * 32)
        marker = retired / "remaining-segment"
        events = []

        def stop(node):
            self.assertFalse(retired.exists())
            events.append(("stopped", node))

        def restart(node):
            self.assertEqual(events, [("stopped", node)])
            self.assertTrue(marker.is_file())
            events.append(("restarted", node))
            # Model only the native owner's completion of an interrupted delete.
            marker.unlink()
            retired.rmdir()

        args = self.fixture.profile, self.before["plan"], self.ready["cut"], 11
        repair.restart_interrupted_reclamation(
            *args, stop=stop, start=restart, wait=self.fixture.wait
        )
        self.assertEqual(events, [("stopped", 11), ("restarted", 11)])
        self.assertFalse(retired.exists())

        with self.assertRaises(AssertionError):
            repair.restart_interrupted_reclamation(
                *args, stop=stop, start=Mock(), wait=self.fixture.wait
            )
        self.assertTrue(marker.is_file())

    def test_reclamation_refuses_an_unmatched_catalog_cut(self):
        self.provision_return()
        start = Mock()
        with self.assertRaises(AssertionError):
            repair.restart_interrupted_reclamation(
                self.fixture.profile,
                self.before["plan"],
                dict(self.ready["cut"], hash=[9] * 32),
                11,
                stop=Mock(),
                start=start,
                wait=self.fixture.wait,
            )
        start.assert_not_called()
        self.assertFalse(list(self.root.rglob("quepaxa-retired-wal-*")))

    def provision_return(self):
        t = self.fixture
        profile = t.profile
        _, _, activation = self.activate()
        t.plan.update(source_voters=[12, 17, 11], source_epoch=2)
        digest = repair.plan_digest(t.plan)
        t.approved["authorized"] = profile.imported["plan_sha256"] = digest
        approvals = self.root / "approved.json"
        approvals.write_text(json.dumps([t.approved]))
        cutover = repair.persist(
            self.root, "cutover", activation_sha256=activation, approved_digest=digest
        )
        self.ceremony = repair.RepairEvidence(self.root, activation, cutover)
        profile.source_nodes = (11, 12, 13, 17)
        profile.rings[17] = {
            key: self.root / f"voter-17-{key.lower()}.json" for key in profile.rings[13]
        }
        for ring in profile.rings[17].values():
            ring.write_text("{}")
        scope = self.incarnation.encode().hex()
        old = repair.Shard(7, 13)
        for node in (11, 12, 13):
            disk = self.root / f"voter-{node}"
            archive = disk / repair.archive_path(old, scope)
            archive.mkdir(parents=True)
            manifest = dict(
                config=dict(group=7, epoch=1, node=node, members=[12, 13, 11]),
                cut=self.ready["cut"],
            )
            if node == 11:
                manifest["handoff"] = {"index": 7}
                (archive / HISTORY_PACKAGE).write_bytes(b"pinned transfer")
            (archive / "archive.v1.json").write_text(json.dumps(manifest))
            wal = disk / old.wal_path(7, node, 1)
            del profile.stores[wal]
            wal.rename(archive / "wal")
            data = old.history_owner(node, scope).encode()
            (archive / "wal/directory.key").write_bytes(data)
            profile.stores[archive / "wal"] = (
                hashlib.sha256(b"store" + data).hexdigest()[:32],
                hashlib.sha256(data).hexdigest(),
            )
        for node in t.plan["source_voters"]:
            directories = data_directories(
                node, scope, profile.root_id(node), [repair.Shard(7, 13, 2)]
            )
            if node != 17:
                directories = [d for d in directories if d.role == "wal"]
            fixtures.source.provision(profile, node, directories)
        repair.wait_for_archives(profile, self.before["plan"], t.wait)
        image = self.root / "source-bundle"
        image.mkdir()
        for name in native_return.RETURN_FILES:
            (image / name).write_bytes(name.encode())
        group = self.root / "bundle-audit"
        group.mkdir()
        manifest = bundles.collect(
            image, approvals, digest, 7, profile.scope, "transfer"
        )
        (item,) = manifest["copies"]
        approved_root = {
            str(image): dict(kind="native_return_bundle", refs=["transfer"])
        }
        profile.retained_bundle = dict(
            inventory_sha256=fleet._write(group / "inventory.json", manifest),
            fleet_plan_sha256=fleet._write(
                group / "fleet-plan.json",
                dict(scopes=[dict(retained_roots=approved_root)]),
            ),
            sha256=item["sha256"],
            source_seals_sha256="bd" * 32,
        )

    def test_prior_transfer_root_approval_cannot_change_across_audits(self):
        self.provision_return()
        plan = self.root / "bundle-audit/fleet-plan.json"
        plan.write_text(json.dumps(dict(scopes=[dict(retained_roots={})])))
        with self.assertRaisesRegex(ValueError, "retained bundle approval changed"):
            fleet._transfer_inventory(
                self.fixture.profile, self.root, self.fixture.approved["authorized"], []
            )

    def native(self, command, *args, **kwargs):
        t = self.fixture
        profile = t.profile
        op, path = command[2], Path(command[3])
        transfer = dict(index=7, **fixtures.transfer_fields(profile, 7, "quepaxa"))
        plan = native_return.normalize_plan(t.plan)
        if op == "verify-native-return-bundle":
            return dict(
                format="native_return_bundle",
                transfer=transfer,
                transfer_scope=profile.scope,
                source_seals_sha256=profile.retained_bundle["source_seals_sha256"],
                **native_return.approved_identity(plan),
            )
        if op == "verify-quepaxa-history":
            owner = (path / "wal/directory.key").read_text()
            node = int(owner.split("/")[-1])
            envelope = self.base_native(
                [
                    *command[:2],
                    "verify-directory-key",
                    path / "wal/directory.key",
                    owner,
                    command[4],
                ]
            )
            return dict(
                version=1,
                node=node,
                voters=3,
                compacted=False,
                manifest_sha256=command[5],
                envelope=envelope,
                ready=json.loads(kwargs["request"]),
                transfer=transfer if node == 11 else None,
            )
        if op == "verify-native-return-lineage":
            return dict(
                format=return_lineage.PROBE,
                version=1,
                group=7,
                application=13,
                source_incarnation=self.incarnation,
                node=int(command[7]),
                epoch=int(command[9]),
                envelope_sha256=command[5],
                manifest_sha256=command[16] if len(command) > 15 else None,
                activation_sha256=command[11],
                cutover_sha256=command[13],
                plan_sha256=command[14],
                source_seals_sha256=profile.retained_bundle["source_seals_sha256"],
                ready=self.ready,
                predecessor_voters=[12, 13, 11],
                roots=[dict(node=n, root=profile.root_id(n)) for n in range(11, 18)],
                cut=plan["cut"],
                prefix_hash=plan["prefix_hash"],
                image_sha256=plan["snapshot_sha256"],
                receipts_sha256=plan["receipts_sha256"],
            )
        return self.base_native(command, *args, **kwargs)

    def script(self, command, **kwargs):
        env = kwargs.get("env", {})
        if "--retained-return-lineage" in command:
            self.assertIn("ANTFLY_QUEPAXA_PEER_KEY", env)
        else:
            self.assertNotIn("ANTFLY_QUEPAXA_PEER_KEY", env)
        with patch.dict(os.environ, env, clear=True):
            return self.fixture.script(command, **kwargs)

    def test_cold_targets_require_both_generations_and_a_pinned_bundle(self):
        self.provision_return()
        t = self.fixture
        self.base_native = t.native
        options = dict(ceremony=self.ceremony, peer_key="synthetic")
        with (
            patch.object(subprocess, "run", self.script),
            patch.object(t, "native", self.native),
        ):
            prior = donors.verify_donors(
                t.profile, t.approved, self.incarnation, **options
            )
            t.provision()
            report = donors.verify_donors(
                t.profile,
                t.approved,
                self.incarnation,
                previous=prior,
                blocked_report=t.blocked,
                **options,
            )
            outcome = fleet.qualify_all_targets(
                t.profile,
                t.approved,
                report,
                t.blocked,
                start=t.live.add,
                stop=t.live.remove,
                read_index=lambda node: 4 if node in t.live else None,
                local=t.local,
                placement=t.placement,
                wait=t.wait,
                sender=16,
                installed=lambda node: 1 if node == 14 else None,
            )
        self.assertEqual(outcome["key_retirement"], "retirement_dependency")
        self.assertEqual(outcome["blocked_donor_keys"], 12)
        self.assertEqual(outcome["recovered"]["voter_count"], 3)
        self.assertEqual(outcome["recovered"]["store_count"], 18)
        self.assertEqual(outcome["recovered"]["retained_directory_count"], 26)
        self.assertEqual(outcome["cold_local_reads"], {n: t.counts for n in t.nodes})
        self.assertEqual(len(t.calls), 18)
        policy = json.loads((self.root / "all-targets/fleet-plan.json").read_bytes())
        self.assertEqual(
            policy["voter_recovery"][return_lineage.FIELD],
            {t.approved["authorized"]: self.ceremony.pins},
        )

    def test_donor_generation_requires_independent_activation(self):
        self.provision_return()
        t = self.fixture
        with self.assertRaises(AssertionError):
            donors.verify_donors(t.profile, t.approved, self.incarnation)
        self.ceremony.path("activation").write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "activation changed"):
            donors.verify_donors(
                t.profile,
                t.approved,
                self.incarnation,
                ceremony=self.ceremony,
                peer_key="synthetic",
            )
