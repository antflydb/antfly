# SPDX-License-Identifier: Apache-2.0
"""Exercise both real collectors and the offline fleet CLI with fixture key receipts."""

import contextlib
import hashlib
import io
import json
import subprocess
import sys
import unittest
from pathlib import Path
from types import MethodType
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
import collect_raft_snapshot_inventory as collector  # noqa: E402
import native_raft_return_fleet as fleet  # noqa: E402
import test_native_raft_return_donors as source  # noqa: E402
import verify_key_retirement_evidence as retirement  # noqa: E402
from native_raft_return_live import ProtectedReturn  # noqa: E402
from recovery.key_dependency import snapshot_identity  # noqa: E402
from recovery.replica_roster import voter_set_fingerprint  # noqa: E402


CIPHER = "aes256-gcm"


def descriptor(key, scope, role, member):
    return dict(
        version=1,
        role=role,
        scope=scope,
        member=member,
        revision=1,
        key_reference=key,
        key_version=None,
        cipher=CIPHER,
        recovery="cold_reopen_and_read",
    )


def snapshot(profile, owner, key, index, term, digest):
    row = dict(owner=owner, index=int(index), term=int(term))
    domain, member = snapshot_identity(row)
    return dict(
        **row,
        format="raft_snapshot",
        changed=False,
        digest=digest,
        ciphertext_digest=digest,
        cipher=CIPHER,
        native_return=profile.imported,
        key_dependency=descriptor(key, domain, "raft_snapshot", member),
        # Two voters compact independently at index 19. Their fixture
        # payloads differ, so they also need distinct capture identities.
        **transfer_fields(profile, index, "raft", materialization=digest[:32]),
    )


def transfer_fields(profile, index, backend, *, materialization="cd" * 16):
    cut = f"{profile.scope}/group-7/index-{index}"
    transfer = profile.transfer.stem
    return dict(
        payload_key_id=transfer,
        primary_key_id=transfer,
        witness_key_id=transfer,
        frozen_key_id=None,
        transfer_scope=profile.scope,
        transfer_materialization=materialization,
        transfer_ciphers=dict(
            payload=dict(cipher=CIPHER, envelope_cipher=CIPHER),
            primary=dict(
                envelope_cipher=CIPHER,
                manifest_cipher=CIPHER,
                runs=1,
                aes256_gcm_runs=1,
            ),
            witness=CIPHER,
            frozen=None,
        ),
        transfer_dependencies=dict(
            payload=descriptor(
                transfer,
                "antfly/data-raft/apply-snapshot/v1",
                "raft_transfer_payload",
                cut,
            ),
            witness=descriptor(
                transfer,
                "antfly/data-raft/apply-snapshot-witness/v1",
                "raft_transfer_witness",
                f"{cut}/{materialization}",
            ),
            primary=descriptor(
                transfer,
                "antfly/directory-primary-key/v1",
                "raft_transfer_primary",
                f"{backend}/native/{cut}/primary",
            ),
            frozen=None,
        ),
    )


class ReturnedFleetTests(unittest.TestCase):
    def setUp(self):
        fixture = source.DonorTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.approved = fixture.approved
        self.plan = self.approved["plan"]
        self.nodes = self.plan["target_voters"]
        profile = self.profile = fixture.profile
        profile.imported = dict(
            plan_sha256=self.approved["authorized"],
            receipt_count=1,
            receipt_set_sha256=bytes(self.plan["receipts_sha256"]).hex(),
            cut=self.plan["cut"],
        )
        profile.transfer = profile.root / "return-transfer.json"
        profile.transfer.write_text("{}")
        profile.compacted = {}
        profile.checkpoints = {}
        profile.label = "cold-local"
        for name in (
            "raft_wal",
            "active_snapshot",
            "target_directories",
            "verify_snapshot",
            "verify_stopped",
        ):
            setattr(profile, name, MethodType(getattr(ProtectedReturn, name), profile))
        self.blocked = profile.root / "donors.audit.json"
        self.counts = {"doc": 4, "advanced-cut": 1, "compaction-31": 32}
        self.calls = []
        self.snapshots = {}
        self.local_rings = {}
        self.live = set()

    def native(self, command, *_):
        op, path = command[2], Path(command[3])
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if op == "verify-raft-snapshot":
            owner, ring, index, term = command[4:8]
            receipt = snapshot(
                self.profile, owner, Path(ring).stem, index, term, digest
            )
        else:
            if op == "verify-directory-key":
                envelope, owner, ring = path, *command[4:6]
                receipt = dict(
                    format="directory_key",
                    index_format="graph" if "table-db" in path.parts else "primary",
                    required_wal_cipher=CIPHER,
                )
            else:
                self.assertEqual(op, "verify-directory-manifest")
                envelope, owner, ring, kind, manifest, sequence = command[4:10]
                receipt = dict(
                    format="directory_manifest_artifact",
                    envelope_sha256=hashlib.sha256(
                        Path(envelope).read_bytes()
                    ).hexdigest(),
                    kind=kind,
                    manifest_id=int(manifest),
                    sequence=int(sequence),
                    aes256_gcm_frames=int(kind in ("checkpoint", "sealed")),
                )
            material = Path(envelope).read_bytes()
            receipt["store_id"] = hashlib.sha256(b"store" + material).hexdigest()[:32]
            receipt["key_dependency"] = descriptor(
                Path(ring).stem, "antfly/directory-primary-key/v1", "directory", owner
            )
        return dict(
            receipt,
            sha256=digest,
            size_bytes=path.stat().st_size,
            wrapping_key_id=Path(ring).stem,
            envelope_cipher=CIPHER,
        )

    def script(self, command, **kwargs):
        self.assertFalse(self.live)
        if command[1] == "storage":
            if command[2] == "verify-directory-key":
                if self.local_rings[Path(command[3]).parent] != Path(command[5]):
                    return subprocess.CompletedProcess(command, 1, "", "Unavailable")
            return subprocess.CompletedProcess(
                command, 0, json.dumps(self.native(command)), ""
            )
        self.assertEqual(command[:2], [sys.executable, "-B"])
        argv = list(map(str, command[2:]))
        scripts = {
            "collect_quepaxa_data_inventory.py": source.collector,
            "collect_raft_snapshot_inventory.py": collector,
            "verify_retained_backup_keys.py": source.auditor,
            "verify_key_retirement_evidence.py": retirement,
        }
        script = scripts[Path(argv[0]).name]
        stdout, stderr = io.StringIO(), io.StringIO()
        with (
            patch.object(sys, "argv", argv),
            patch.object(source.auditor, "native_report", self.native),
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            try:
                code = script.main() or 0
            except SystemExit as exc:
                code = exc.code
        if code == 2 and script not in (source.collector, source.auditor):
            raise AssertionError((stderr.getvalue(), stdout.getvalue()[:1024]))
        return subprocess.CompletedProcess(
            command, code, stdout.getvalue().encode(), stderr.getvalue().encode()
        )

    def provision(self):
        profile = self.profile
        for node in self.nodes:
            disk = profile.root / f"voter-{node}"
            stores = profile.target_directories(node, 7)
            source.provision(profile, node, stores)
            for store in stores:
                ring = profile.rings[node][store.role.upper()]
                ring.write_text(json.dumps(dict(active=ring.stem)))
                self.local_rings[disk / store.path] = ring
            (disk / "group-7/table-directory-key.enrolled").touch()
            snapshots = disk / f"group-7/node-{node}/snapshots"
            snapshots.mkdir(parents=True)
            index = 19 if node == self.nodes[0] else node + 3
            path = snapshots / f"state-{index}-2.snap"
            path.write_bytes(
                b"AFRSPAY\x00\x03"
                + bytes(7)
                + index.to_bytes(8, "little")
                + (2).to_bytes(8, "little")
                + bytes(16)
                + bytes([node])
            )
            self.snapshots[node] = index, hashlib.sha256(path.read_bytes()).hexdigest()
        profile.compacted.update({n: self.snapshots[n] for n in self.nodes[1:]})

    def placement(self):
        return dict(
            status=dict(metadata_incarnation=self.plan["source_incarnation"]),
            stores=[
                dict(
                    store_id=node,
                    group_statuses=[
                        dict(
                            group_id=7,
                            local_voter=True,
                            voter_set_known=True,
                            joint_consensus=False,
                            transition_pending=False,
                            voter_count=len(self.nodes),
                            raft_membership_index=10,
                            raft_applied_index=26,
                            voter_set_fingerprint=list(
                                voter_set_fingerprint(self.nodes)
                            ),
                        )
                    ],
                )
                for node in self.nodes
            ],
        )

    def local(self, node, key):
        self.assertIn(node, self.live)
        self.calls.append((node, key))
        return 200, json.dumps(dict(count=self.counts[key], label=self.profile.label))

    def wait(self, check, description):
        result = check()
        self.assertIsNotNone(result, description)
        return result

    def recover(self, local=None, replace=(), boot=1, sender=16, applied=True):
        boots = 0
        self.starts = []

        def start(node):
            nonlocal boots
            self.starts.append(node)
            self.assertNotIn(node, self.live)
            if node == self.nodes[0]:
                boots += 1
                if boots == boot:
                    for name in replace:
                        root = self.profile.root / f"voter-{node}"
                        key = root / name / "directory.key"
                        key.write_bytes(key.read_bytes() + b"installed")
            self.live.add(node)

        with patch.object(subprocess, "run", self.script):
            params = self.profile, self.approved, self.plan["source_incarnation"]
            prior = source.donors.verify_donors(*params)
            self.provision()
            evidence = source.donors.verify_donors(
                *params, previous=prior, blocked_report=self.blocked
            )
            return fleet.qualify_all_targets(
                self.profile,
                self.approved,
                evidence,
                self.blocked,
                start=start,
                stop=self.live.remove,
                read_index=lambda node: 4 if node in self.live else None,
                local=local or self.local,
                placement=self.placement,
                wait=self.wait,
                sender=sender,
                installed=lambda node: 1 if node in self.live and applied else None,
            )

    def test_recovered_targets_cannot_clear_retained_donor_keys(self):
        result = self.recover()
        self.assertEqual(result["key_retirement"], "retirement_dependency")
        self.assertEqual(result["blocked_donor_keys"], 9)
        self.assertEqual(self.starts, [16, 14, 15, 15, 16, 14])
        self.assertEqual(result["recovered"]["voter_count"], 3)
        self.assertEqual(result["recovered"]["store_count"], 18)
        self.assertEqual(result["recovered"]["retained_directory_count"], 18)
        self.assertEqual(result["generations"]["replaced_stores"], 0)
        self.assertEqual(
            self.calls, [(node, key) for node in self.nodes for key in self.counts] * 2
        )

    def test_rejoin_must_match_the_publishing_leaders_checkpoint(self):
        with self.assertRaisesRegex(AssertionError, "offline voter published"):
            self.recover(sender=15)
        self.assertEqual(self.starts, [15, 14])
        self.assertFalse((self.profile.root / "all-targets").exists())

    def test_published_checkpoint_alone_cannot_admit_recovery(self):
        with self.assertRaisesRegex(AssertionError, "offline voter applied"):
            self.recover(applied=False)
        self.assertEqual(self.starts, [16, 14])
        self.assertFalse((self.profile.root / "all-targets").exists())

    def test_routed_read_does_not_prove_post_compaction_catchup(self):
        def missing(node, key):
            if node == self.nodes[0] and key == "compaction-31":
                return 404, b""
            return self.local(node, key)

        with self.assertRaisesRegex(AssertionError, "local return 14/compaction-31"):
            self.recover(missing)
        self.assertFalse((self.profile.root / "all-targets").exists())

    cohort = (
        "group-7/table-db",
        "group-7/table-db/change_journal",
        "data-apply-groups/group-7",
    )

    def test_cold_reopen_binds_a_whole_new_install_generation(self):
        result = self.recover(replace=self.cohort)
        pins = result["generations"]
        self.assertEqual(pins["replaced_stores"], 3)
        self.assertNotEqual(pins["original_sha256"], pins["installed_sha256"])
        self.assertEqual(result["key_retirement"], "retirement_dependency")

    def test_one_capture_cannot_attest_different_payloads_at_the_same_cut(self):
        original = self.native
        claimed = set()

        def conflate(command, *args):
            row = original(command, *args)
            if command[2] == "verify-raft-snapshot" and row["index"] == 19:
                claimed.add(row["digest"])
                row.update(transfer_fields(self.profile, 19, "raft"))
            return row

        with (
            patch.object(self, "native", conflate),
            self.assertRaisesRegex(AssertionError, "verify_retained_backup_keys"),
        ):
            self.recover()
        self.assertEqual(len(claimed), 2)
        self.assertFalse((self.profile.root / "all-targets/fleet-plan.json").exists())

    def test_rejoin_cannot_substitute_one_projection(self):
        with self.assertRaises(AssertionError):
            self.recover(replace=self.cohort[2:])
        self.assertFalse((self.profile.root / "all-targets").exists())

    def test_replacement_requires_different_envelopes_on_disk(self):
        original = self.native
        root = self.profile.root / f"voter-{self.nodes[0]}"
        cohort = {root / member for member in self.cohort}

        def change(command, *args):
            receipt = original(command, *args)
            directory = Path(command[3]).parent
            if command[2] == "verify-directory-key" and directory in cohort:
                forged = hashlib.sha256(str(directory).encode()).hexdigest()
                receipt.update(store_id=forged[:32], sha256=forged)
            return receipt

        with patch.object(self, "native", change), self.assertRaises(AssertionError):
            self.recover()
        self.assertFalse((self.profile.root / "all-targets").exists())

    def test_install_cannot_replace_wal(self):
        with self.assertRaises(AssertionError):
            self.recover(replace=(*self.cohort, "group-7/node-14/raft-log/state-wal"))
        self.assertFalse((self.profile.root / "all-targets").exists())

    def test_replacement_during_final_cold_reopen_is_not_a_recovery(self):
        with self.assertRaises(AssertionError):
            self.recover(replace=self.cohort, boot=2)
        self.assertTrue((self.profile.root / "all-targets/audit.json").is_file())
        self.assertFalse((self.profile.root / "all-targets/recovery.json").exists())

    def test_changed_transfer_floor_cannot_reach_the_fleet_plan(self):
        original = self.native

        def change(command, *args):
            receipt = original(command, *args)
            if command[2] == "verify-raft-snapshot" and "node-16" in str(command[3]):
                receipt["native_return"] = dict(
                    receipt["native_return"], receipt_set_sha256="3e" * 32
                )
            return receipt

        with patch.object(self, "native", change), self.assertRaises(AssertionError):
            self.recover()
        self.assertFalse((self.profile.root / "all-targets/fleet-plan.json").exists())

    def test_all_voters_agreeing_cannot_override_the_approved_set(self):
        self.profile.imported["receipt_set_sha256"] = "de" * 32
        with self.assertRaises(AssertionError):
            self.recover()
        self.assertFalse(self.calls)
        self.assertFalse((self.profile.root / "all-targets").exists())

    def test_all_nodes_must_serve_local_reads_again_after_audit(self):
        def unavailable(node, key):
            if node == 14 and (self.profile.root / "all-targets/audit.json").is_file():
                return 503, b""
            return self.local(node, key)

        with self.assertRaisesRegex(AssertionError, "local return 14/doc"):
            self.recover(unavailable)
        self.assertFalse((self.profile.root / "all-targets/recovery.json").exists())

    def test_recovery_heartbeat_cannot_predate_the_recovered_checkpoint(self):
        original = self.placement

        def stale():
            view = original()
            if (self.profile.root / "all-targets/audit.json").is_file():
                status = view["stores"][0]["group_statuses"][0]
                status["raft_applied_index"] = self.snapshots[self.nodes[0]][0] - 1
            return view

        with (
            patch.object(self, "placement", stale),
            self.assertRaisesRegex(AssertionError, "reporting stable membership"),
        ):
            self.recover()
        self.assertFalse((self.profile.root / "all-targets/recovery.json").exists())


if __name__ == "__main__":
    unittest.main()
