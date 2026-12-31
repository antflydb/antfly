# SPDX-License-Identifier: Apache-2.0
"""Local checks for the protected live return's evidence requirements."""

import base64
import hashlib
import json
import stat
import subprocess
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

import native_raft_return_bundle as retained
from native_raft_return_live import (
    SOURCE,
    TARGET,
    ProtectedReturn,
    await_published,
    checkpoint_write,
    installed_checkpoint,
    source_roster,
)
from recovery.evidence import archive_cipher_index, key_reference_index


class PlacementTests(unittest.TestCase):
    def test_checkpoint_writes_replay_only_identical_requests(self):
        headers = {"Idempotency-Key": "group:op"}
        values = {"inserts": {"doc": {"count": 3}}}
        with (
            patch("native_raft_return_live.json_request") as post,
            patch("native_raft_return_live.time.sleep"),
        ):
            post.side_effect = [(503, b""), (504, b""), (201, b"")]
            self.assertEqual(checkpoint_write("example", headers, values), 2)
            self.assertEqual(post.call_args_list, [post.call_args] * 3)
            post.assert_called_with("example", "POST", values, headers=headers)
            for status in (400, 403, 409, 500):
                post.side_effect = [(status, b""), (201, b"")]
                with self.assertRaises(AssertionError):
                    checkpoint_write("example", headers, values)

    def test_only_the_owner_install_metric_can_advance_the_drill(self):
        prefix = b"antfly_raft_directory_checkpoint_installs_total "
        with patch("native_raft_return_live.json_request") as get:
            get.side_effect = [
                (503, b""),
                (200, b"other 1\n" + prefix + b"0\n"),
                (200, prefix + b"1\n"),
                (200, b"other 1\n"),
            ]
            self.assertIsNone(installed_checkpoint(1))
            self.assertIsNone(installed_checkpoint(1))
            self.assertEqual(installed_checkpoint(1), 1)
            with self.assertRaises(ValueError):
                installed_checkpoint(1)

    def test_quorum_publication_allows_lag_but_never_a_partial_placement(self):
        def view(voters, mode):
            return {
                "placement_intents": [
                    {"record": {"local_node_id": node, "bootstrap_mode": mode}}
                    for node in voters
                ]
            }

        old = view(SOURCE, "quepaxa_genesis")
        new = view(TARGET, "native_raft_return")
        with (
            patch("native_raft_return_live.snapshot", side_effect=[None, old, new]),
            patch("native_raft_return_live.time.sleep"),
        ):
            self.assertIs(await_published(None, 3, SOURCE), new)
        for malformed in (
            view(TARGET[1:], "native_raft_return"),
            view(TARGET + TARGET[:1], "native_raft_return"),
            view(SOURCE[:1] + TARGET[1:], "native_raft_return"),
            view(SOURCE, "native_raft_return"),
        ):
            with (
                patch("native_raft_return_live.snapshot", side_effect=[malformed, new]),
                self.assertRaises(AssertionError),
            ):
                await_published(None, 3, SOURCE)

    def test_activation_uses_catalog_order_and_checks_every_slot(self):
        voters = SOURCE[1:] + SOURCE[:1]
        intents = [
            {
                "record": {"local_node_id": node, "replica_id": slot},
                "peer_node_ids": list(voters),
            }
            for slot, node in enumerate(voters, 1)
        ]
        view = {"placement_intents": list(reversed(intents))}
        self.assertEqual(voters, source_roster(view, SOURCE))
        for key, change in (
            ("replica_id", 0),
            ("local_node_id", voters[0]),
            ("local_node_id", TARGET[0]),
        ):
            altered = deepcopy(view)
            altered["placement_intents"][0]["record"][key] = change
            with self.assertRaises(AssertionError):
                source_roster(altered, SOURCE)
        intents[-1]["peer_node_ids"] = list(SOURCE)
        with self.assertRaises(AssertionError):
            source_roster(view, SOURCE)


class RetainedReturnTests(unittest.TestCase):
    def test_manifest_must_cover_every_authenticated_role_for_one_shared_key(self):
        policy = {
            "id": "return",
            "audit": "retained-backup-keys",
            "inventory_sha256": "12" * 32,
            "report_sha256": "34" * 32,
        }
        plan = "56" * 32
        roles = ["frozen", "payload", "primary", "witness"]
        descriptors = {role: {"role": f"raft_transfer_{role}"} for role in roles}
        receipt = {
            "expected_sha256": "78" * 32,
            "transfer_scope": "ab" * 16,
            "transfer": {
                "transfer_dependencies": descriptors,
                **{role + "_key_id": retained.KEY for role in roles},
            },
        }
        location = {"ref": retained.REF, "format": "native_return_bundle"}
        row = {
            "resource": location,
            "sha256": receipt["expected_sha256"],
            "cipher_scope_complete": True,
            "directory_ciphers": [],
            "components": [
                {
                    "scope": location["format"],
                    "member": receipt["transfer_scope"],
                    "role": role,
                    "key_reference": retained.KEY,
                    "key_version": None,
                    "matched_retiring_keys": [retained.KEY],
                    "ciphers": [retained.CIPHER],
                    "recovery": "cold_reopen_and_read",
                    "recovery_checks": [],
                    "envelope": descriptors[role],
                }
                for role in roles
            ],
        }
        scopes = [{**policy, "resources": [row]}]
        manifest = {
            "version": 1,
            "plan_sha256": plan,
            "scopes": scopes,
            "key_index": key_reference_index(scopes),
            "archive_cipher_index": archive_cipher_index(scopes),
        }
        dependency = {
            "status": retained.DEPENDENCY,
            "unresolved": [],
            "dependencies": [{"scope_id": "return", **location}],
        }
        result = {
            "status": retained.DEPENDENCY,
            "plan_sha256": plan,
            "fleet": {
                "unverified_scopes": [],
                "keys": [{"key": retained.KEY, **dependency}],
                "archive_ciphers": [{"cipher": retained.CIPHER, **dependency}],
            },
            "dependency_manifest": manifest,
        }
        self.assertEqual(
            retained._require_manifest(result, receipt, policy, plan), roles
        )
        for index in ("key_index", "archive_cipher_index"):
            incomplete = deepcopy(result)
            use = incomplete["dependency_manifest"][index][0]["resources"][0]
            use["component_indices"].pop()
            with self.assertRaises(AssertionError):
                retained._require_manifest(incomplete, receipt, policy, plan)
        row["components"].pop(0)
        with self.assertRaises(AssertionError):
            retained._require_manifest(result, receipt, policy, plan)


class ProtectedReturnTests(unittest.TestCase):
    def setUp(self):
        temp = Path(__file__).resolve().parents[2] / ".zig-cache/tmp"
        temp.mkdir(parents=True, exist_ok=True)
        directory = tempfile.TemporaryDirectory(dir=temp)
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        roots = [{"node": node, "incarnation": node + 1} for node in SOURCE + TARGET]
        self.profile = ProtectedReturn(self.root, "antfly", roots)

    def test_isolated_voter_keyrings_and_shared_portable_authority(self):
        ambient = {
            "ANTFLY_QUEPAXA_PEER_KEY": "peer",
            "ANTFLY_QUEPAXA_PRIMARY_KEYRING": "unrelated",
            "ANTFLY_RAFT_WAL_KEYRING": "unrelated",
            "ANTFLY_RAFT_DATA_SNAPSHOT_SCOPE": "unrelated",
            "ANTFLY_RAFT_CHECKPOINT_ENTRIES": "unrelated",
        }
        local_keys = set()
        for node in SOURCE + TARGET:
            local = self.profile.environment(ambient, node)
            self.assertNotIn("unrelated", local.values())
            self.assertEqual(
                local.get("ANTFLY_RAFT_CHECKPOINT_ENTRIES"),
                "12" if node in TARGET else None,
            )
            self.assertEqual(local["ANTFLY_QUEPAXA_PEER_KEY"], "peer")
            backend = "QUEPAXA" if node in SOURCE else "RAFT"
            prefix = f"ANTFLY_{backend}_"
            self.assertEqual(local[prefix + "DATA_SNAPSHOT_SCOPE"], self.profile.scope)
            self.assertEqual(
                local[prefix + "DATA_SNAPSHOT_KEYRING"], str(self.profile.transfer)
            )
            for role in ("PRIMARY", "WAL", "DATA"):
                path = Path(local[prefix + role + "_KEYRING"])
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
                local_keys.add(json.loads(path.read_bytes())["keys"][0]["key"])
        self.assertEqual(len(local_keys), 3 * len(SOURCE + TARGET))
        self.assertTrue(
            json.loads(self.profile.transfer.read_bytes())["keys"][0]["key"]
            not in local_keys
        )

    def test_draft_keeps_exact_pin_and_rejects_downgrades(self):
        image = {
            "plan": {
                "source_voters": list(SOURCE),
                "target_voters": list(TARGET),
                "image_source": SOURCE[0],
                "identified_rows": True,
                "protected_native": True,
                "capture_pin": list(range(32)),
            },
            "snapshot_base64": base64.b64encode(b"ANTFLYE\n\x02\0payload"),
            "manifest_base64": base64.b64encode(b"AFSE\x02\0\x02\0witness"),
        }
        original = deepcopy(image)
        self.profile.require_draft(image)
        self.assertEqual(image, original)
        for bad in (None, [0] * 32, [1] * 31, [True] * 32, [256] * 32):
            with self.assertRaises(AssertionError):
                self.profile.require_draft(
                    {**image, "plan": {**image["plan"], "capture_pin": bad}}
                )
        for bad in (
            {"plan": {**image["plan"], "protected_native": False}},
            {"manifest_base64": ""},
            {"snapshot_base64": base64.b64encode(b"NRSP1")},
            {
                "snapshot_base64": base64.b64encode(
                    b"ANTFLYE\n\x02\0" + self.profile.label.encode()
                )
            },
        ):
            with self.assertRaises(AssertionError):
                self.profile.require_draft({**image, **bad})

    def test_only_clean_key_rejections_are_evidence(self):
        def record(code, stdout=b"", stderr=b"error: Unavailable\n"):
            process = subprocess.CompletedProcess([], code, stdout, stderr)
            self.profile.require_denial(process, "cold-primary", {"Unavailable"})

        for result in (
            (0,),
            (-9,),
            (1, b"receipt"),
            (1, b"", b"error: Timeout"),
            (1, b"", b"trace: error.Unavailable\nunknown option"),
        ):
            with self.assertRaises(AssertionError):
                record(*result)
        self.assertFalse(self.profile.denials)
        record(1, b"", b"antfly data: startup failed (error.Unavailable)\n")
        self.assertEqual(self.profile.denials, {"cold-primary": "Unavailable"})

    def test_snapshot_receipt_must_match_published_bytes_and_raft_transfer(self):
        node = TARGET[0]
        replica = self.root / f"voter-{node}"
        directory = replica / f"group-7/node-{node}/snapshots"
        directory.mkdir(parents=True)
        (replica / "root_identity.checkpoint").write_bytes(
            b"AFROOTI1" + bytes(4) + (node + 1).to_bytes(16, "little") + bytes(4)
        )
        image = directory / "state-8-2.snap"
        header = (
            b"AFRSPAY\0\x03\0\0\0"
            + bytes(4)
            + (8).to_bytes(8, "little")
            + (2).to_bytes(8, "little")
            + bytes(16)
        )
        image.write_bytes(header)
        report = {
            "term": 2,
            "index": 8,
            "size_bytes": len(header),
            "owner": self.profile.raft_wal(node, 7).owner,
            "sha256": hashlib.sha256(header).hexdigest(),
            "transfer_scope": self.profile.scope,
            "transfer_ciphers": {
                "payload": {"cipher": "aes256-gcm"},
                "primary": {"runs": 1, "aes256_gcm_runs": 1},
            },
            "transfer_dependencies": {},
        }
        for role in ("primary", "payload", "witness"):
            report[f"{role}_key_id"] = "return-transfer"
            report["transfer_dependencies"][role] = {
                "role": f"raft_transfer_{role}",
                "key_reference": "return-transfer",
            }
        primary = report["transfer_dependencies"]["primary"]
        primary["member"] = f"raft/native/{self.profile.scope}/group-7/index-8/primary"
        plan = {"target_group": 7, "cut": 8, "receipts_sha256": [0x4C] * 32}
        approved = {"plan": plan, "authorized": "1a" * 32}
        report["native_return"] = {
            "plan_sha256": approved["authorized"],
            "cut": 8,
            "receipt_count": 1,
            "receipt_set_sha256": "4c" * 32,
        }
        with patch("native_raft_return_live.subprocess.run") as run:

            def verify():
                run.return_value.stdout = json.dumps(report)
                self.profile.verify_snapshot(node, approved, 1)

            # Reject a mismatched first voter before any peer receipt is cached.
            with patch.dict(report["native_return"], receipt_set_sha256="5d" * 32):
                with self.assertRaises(AssertionError):
                    verify()
            self.assertIsNone(self.profile.imported)
            verify()
            for field, changed in (
                ("plan_sha256", "ef" * 32),
                ("cut", 7),
                ("receipt_count", True),
                ("receipt_count", 0),
                ("receipt_set_sha256", "5d" * 32),
            ):
                with (
                    self.subTest(field=field),
                    patch.dict(report["native_return"], {field: changed}),
                ):
                    with self.assertRaises(AssertionError):
                        verify()
            self.assertIn(self.profile.rings[node]["WAL"], run.call_args.args[0])
            self.assertIn(self.profile.transfer, run.call_args.args[0])
            member = primary["member"]
            primary["member"] = member.replace("raft/", "quepaxa/")
            with self.assertRaises(AssertionError):
                verify()
            primary["member"] = member
            image.write_bytes(header[:-1] + b"x")
            with self.assertRaises(AssertionError):
                verify()
            report["sha256"] = hashlib.sha256(image.read_bytes()).hexdigest()
            with self.assertRaises(AssertionError):
                verify()

    def test_active_checkpoint_never_uses_a_retained_or_partial_file(self):
        group, node = 9, TARGET[0]
        directory = self.root / f"voter-{node}/group-{group}/node-{node}/snapshots"
        retained = directory / "retained"
        retained.mkdir(parents=True)
        (retained / "state-51-4.snap").touch()
        (directory / "state-42-3.snap.tmp").touch()
        self.assertIsNone(self.profile.active_snapshot(node, group))
        (directory / "state-9-3.snap").touch()
        current = directory / "state-11-3.snap"
        current.touch()
        self.assertEqual(self.profile.active_snapshot(node, group), (11, 3, current))
        (directory / "state-12-3.snap").symlink_to(current.name)
        with self.assertRaises(AssertionError):
            self.profile.active_snapshot(node, group)

    def test_local_root_must_be_the_enrolled_target(self):
        node = TARGET[0]
        replica = self.root / f"voter-{node}"
        replica.mkdir()
        identity = replica / "root_identity.checkpoint"
        for incarnation in (node, node + 1):
            raw = incarnation.to_bytes(16, "little")
            identity.write_bytes(b"AFROOTI1" + bytes(4) + raw + bytes(4))
            if incarnation == node:
                with self.assertRaises(AssertionError):
                    self.profile.raft_wal(node, 7)
            else:
                wal = self.profile.raft_wal(node, 7)
                self.assertEqual(
                    wal.owner, f"antfly/data-raft/wal/v1/{raw.hex()}/7/{node}"
                )


if __name__ == "__main__":
    unittest.main()
