# SPDX-License-Identifier: Apache-2.0
"""Offline donor qualification using real collection and synthetic native receipts."""

import contextlib
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
import collect_quepaxa_data_inventory as collector  # noqa: E402
import native_raft_return_donors as donors  # noqa: E402
import verify_retained_backup_keys as auditor  # noqa: E402


def provision(profile, node, targets):
    disk = profile.root / f"voter-{node}"
    root_id = profile.root_id(node)
    for target in targets:
        path = disk / target.path
        path.mkdir(parents=True)
        (path / "wal").mkdir()
        tag = hashlib.sha256(target.owner.encode()).digest()
        (path / "wal.protection").write_bytes(bytes(32) + tag)
        (path / "wal/index").write_bytes(bytes(16) + bytes([1]) + bytes(19) + tag)
        if path.name == "change_journal":
            (path / "manifest.bin").write_bytes(b"AFDMCK03" + bytes(48) + tag)
        raw = target.owner.encode()
        (path / "directory.key").write_bytes(raw)
        profile.stores[path] = (
            hashlib.sha256(b"store" + raw).hexdigest()[:32],
            hashlib.sha256(raw).hexdigest(),
        )
    marker = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(root_id)
    (disk / "root_identity.checkpoint").write_bytes(
        marker + zlib.crc32(marker).to_bytes(4, "little")
    )


class DonorTests(unittest.TestCase):
    def setUp(self):
        scratch = (Path(__file__).resolve().parents[2] / ".zig-cache/tmp").resolve()
        scratch.mkdir(parents=True, exist_ok=True)
        temp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.incarnation = "ab" * 16
        plan = dict(
            migration=1,
            source_group=7,
            source_application=13,
            source_epoch=1,
            source_incarnation=self.incarnation,
            source_voters=[11, 12, 13],
            target_group=7,
            target_incarnation="fe" * 16,
            target_voters=[14, 15, 16],
            image_source=11,
            cut=8,
            capture_pin=[4] * 32,
            snapshot_sha256=[5] * 32,
            receipts_sha256=[6] * 32,
            scoped_outcomes_sha256=None,
            prefix_hash=[7] * 32,
            identified_rows=True,
            protected_native=True,
        )
        self.approved = {"plan": plan, "authorized": donors.plan_digest(plan)}
        (root / "approved.json").write_text(json.dumps([self.approved]))
        self.profile = SimpleNamespace(
            root=root,
            cli=root / "fake-cli",
            transfer=root / "transfer.json",
            scope="ac" * 16,
            rings={},
            stores={},
            root_id=lambda n: f"{n:032x}",
        )
        self.profile.cli.write_bytes(b"unexecuted fixture")
        for node in range(11, 17):
            rings = self.profile.rings[node] = {}
            for role in ("PRIMARY", "WAL", "DATA"):
                rings[role] = root / f"voter-{node}-{role.lower()}.json"
                rings[role].write_text("{}")
        for node in plan["source_voters"]:
            root_id = self.profile.root_id(node)
            stores = donors.data_directories(
                node, self.incarnation.encode().hex(), root_id, [donors.Shard(7, 13)]
            )
            provision(self.profile, node, stores)

    def native_receipt(self, copy, args, *_):
        key = copy["recovery_profile"]
        self.assertEqual(
            args.keyring_profiles[key]["keyring"], self.profile.root / f"{key}.json"
        )
        status = "requires_key" if key in args.retiring_keys else "verified_other_key"
        if copy["format"] != "directory_key":
            _, _, fields = auditor.directory_artifact_identity(copy)
            owner = Path(copy["envelope"]).parent
            return dict(
                status=status,
                object_id=self.profile.stores[owner][0],
                wrapping_key_id=key,
                **{field: copy[field] for field in fields},
            )
        parent = Path(copy["path"]).parent
        return dict(
            status=status,
            wrapping_key_id=key,
            object_id=self.profile.stores[parent][0],
            envelope_cipher="aes256-gcm",
            key_dependency=dict(
                version=1,
                revision=1,
                scope="antfly/directory-primary-key/v1",
                role="directory",
                member=copy["owner"],
                key_reference=key,
                key_version=None,
                cipher="aes256-gcm",
                recovery="cold_reopen_and_read",
            ),
        )

    def script(self, command, *, env, **kwargs):
        self.assertEqual(
            set(env),
            {
                "TMPDIR",
                "ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE",
                "ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING",
            },
        )
        self.assertEqual(env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"], self.profile.scope)
        self.assertEqual(
            Path(env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"]), self.profile.transfer
        )
        self.assertEqual(command[:2], [sys.executable, "-B"])
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            args = list(map(str, command[2:]))
            if Path(args[0]).name == "collect_quepaxa_data_inventory.py":
                with patch.object(sys, "argv", args):
                    try:
                        collector.main()
                        code = 0
                    except SystemExit as exc:
                        code = exc.code
            else:
                self.assertEqual(Path(args[0]).name, "verify_retained_backup_keys.py")
                with patch.object(auditor, "verify_with_deadline", self.native_receipt):
                    code = auditor.main(args[1:])
        return subprocess.CompletedProcess(
            command, code, out.getvalue().encode(), err.getvalue().encode()
        )

    def test_three_donor_register_and_both_key_decisions(self):
        with patch.object(subprocess, "run", self.script):
            summary = donors.verify_donors(
                self.profile, self.approved, self.incarnation
            )
        self.assertEqual(summary["registered_envelopes"], 18)
        self.assertGreater(summary["audited_copies"], 18)
        self.assertTrue(summary["missing_donor_rejected"])
        self.assertEqual(summary["donor_keys"], "retirement_dependency")
        self.assertEqual(summary["unrelated_key"], "voter_recovery_required")
        self.assertNotIn(str(self.profile.root), json.dumps(summary))

    def after_cutover(self):
        with patch.object(subprocess, "run", self.script):
            initial = donors.verify_donors(
                self.profile, self.approved, self.incarnation
            )
        for node in self.approved["plan"]["target_voters"]:
            # A restarted target is present in the live directory ledger but
            # is not evidence that a retained donor was successfully audited.
            self.profile.stores[self.profile.root / f"voter-{node}/table-db"] = (
                f"{node:032x}",
                f"{node:064x}",
            )
        return initial

    def test_interrupted_cold_recheck_restarts_both_audits_from_the_same_pins(self):
        prior = self.after_cutover()
        work = self.profile.root / "retained-donors"
        originals = {path: (path.stat(), path.read_bytes()) for path in work.iterdir()}
        calls = []

        def interrupted(command, **kwargs):
            result = self.script(command, **kwargs)
            calls.append(result.returncode)
            if len(calls) == 3:
                # Lose the second audit reply after the key dependency check.
                raise subprocess.TimeoutExpired(command[:3], 180)
            return result

        def retry():
            return donors.verify_donors(
                self.profile, self.approved, self.incarnation, previous=prior
            )

        with patch.object(subprocess, "run", interrupted):
            with self.assertRaises(subprocess.TimeoutExpired):
                retry()
            self.assertEqual(retry(), prior)
        self.assertEqual(calls, [0, 1, 2, 0, 1, 2])
        self.assertEqual(set(work.iterdir()), originals.keys())
        for path, (before, raw) in originals.items():
            self.assertEqual(path.read_bytes(), raw)
            self.assertEqual(path.stat().st_ino, before.st_ino)
            self.assertEqual(path.stat().st_mtime_ns, before.st_mtime_ns)

    def test_cold_recheck_cannot_replace_a_published_inventory(self):
        prior = self.after_cutover()
        work = self.profile.root / "retained-donors"
        for path in work.iterdir():
            with self.subTest(path=path.name):
                raw = path.read_bytes()
                path.write_bytes(b"{}")
                with (
                    patch.object(subprocess, "run", self.script),
                    self.assertRaises(AssertionError),
                ):
                    donors.verify_donors(
                        self.profile, self.approved, self.incarnation, previous=prior
                    )
                self.assertEqual(path.read_bytes(), b"{}")
                path.write_bytes(raw)

    def test_cold_recheck_rejects_late_inventory_replacement(self):
        prior = self.after_cutover()
        inventory = self.profile.root / "retained-donors/inventory.json"

        def late_swap(command, **kwargs):
            result = self.script(command, **kwargs)
            if result.returncode == 2:
                replacement = inventory.with_suffix(".next")
                replacement.write_bytes(inventory.read_bytes())
                replacement.replace(inventory)
            return result

        with (
            patch.object(subprocess, "run", late_swap),
            self.assertRaises(AssertionError),
        ):
            donors.verify_donors(
                self.profile, self.approved, self.incarnation, previous=prior
            )

    def test_cold_recheck_rejects_changed_donor_with_unchanged_envelopes(self):
        prior = self.after_cutover()
        root = self.profile.root
        inventory = root / "retained-donors/inventory.json"
        # A new control fits the same envelope roster and still collects.
        marker = root / "voter-13/data-apply-store/wal.protection"
        other = root / "voter-12/data-apply-store/wal.protection"
        marker.write_bytes(other.read_bytes())
        calls = []

        def record(command, **kwargs):
            result = self.script(command, **kwargs)
            calls.append(result.returncode)
            return result

        with patch.object(subprocess, "run", record), self.assertRaises(AssertionError):
            donors.verify_donors(
                self.profile, self.approved, self.incarnation, previous=prior
            )
        self.assertEqual(calls, [0])
        self.assertEqual(
            hashlib.sha256(inventory.read_bytes()).hexdigest(),
            prior["inventory_sha256"],
        )

    def test_collector_cannot_replace_a_prior_directory_verification(self):
        root = self.profile.root / "voter-13/data-apply-store"
        (root / "directory.key").write_bytes(b"changed")
        with (
            patch.object(subprocess, "run", self.script),
            self.assertRaises(AssertionError),
        ):
            donors.verify_donors(self.profile, self.approved, self.incarnation)

    def test_no_registered_receipt_can_be_silently_omitted(self):
        self.profile.stores[self.profile.root / "unaccounted"] = ("a" * 32, "b" * 64)
        with patch.object(subprocess, "run") as run, self.assertRaises(AssertionError):
            donors.verify_donors(self.profile, self.approved, self.incarnation)
        run.assert_not_called()

    def test_exit_code_alone_cannot_clear_an_incomplete_audit(self):
        with (
            patch.object(subprocess, "run", self.script),
            patch.object(donors, "_check_audit", wraps=donors._check_audit) as check,
        ):
            donors.verify_donors(self.profile, self.approved, self.incarnation)
        self.assertEqual(check.call_count, 2)
        for call in check.call_args_list:
            result, *inputs = call.args
            for fault in (
                "status",
                "missing_owner",
                "wrong_owner",
                "root",
                "approval",
                "inventory",
                "key",
                "store",
                "role",
                "stale_copy",
            ):
                with self.subTest(exit_code=result.returncode, fault=fault):
                    report = json.loads(result.stdout)
                    row = next(
                        r for r in report["copies"] if r["format"] == "directory_key"
                    )
                    if fault == "status":
                        report["status"] = "verified_clear"
                    elif fault == "missing_owner":
                        del row["key_dependency"]
                    elif fault == "wrong_owner":
                        row["key_dependency"]["member"] = "another-voter"
                    elif fault == "root":
                        report["directory_envelope_coverage"].pop()
                    elif fault == "approval":
                        report["retained_quepaxa_returns"] = ["e" * 64]
                    elif fault == "inventory":
                        report["inventory_sha256"] = "c" * 64
                    elif fault == "key":
                        report["retiring_key"] = "other-key"
                    elif fault == "store":
                        row["object_id"] = "9" * 32
                    elif fault == "role":
                        row["recovery_profile"] = "other-role"
                    elif fault == "stale_copy":
                        row["expected_sha256"] = "1" * 64
                    changed = subprocess.CompletedProcess(
                        result.args, result.returncode, json.dumps(report).encode(), b""
                    )
                    with self.assertRaises((ValueError, AssertionError)):
                        donors._check_audit(changed, *inputs, **call.kwargs)


if __name__ == "__main__":
    unittest.main()
