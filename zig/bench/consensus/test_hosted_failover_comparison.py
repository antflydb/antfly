# SPDX-License-Identifier: Apache-2.0
"""Regression tests for matched trials and ambiguous writes at the fault cut."""

import tempfile
import unittest
from pathlib import Path

from hosted_failover_comparison import PROFILES, arguments, retained_storage, verify


class ComparisonTests(unittest.TestCase):
    def test_retained_storage_counts_offline_voters_and_excludes_process_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for voter in range(1, 4):
                for name, role in (
                    (str(voter), "metadata"),
                    (f"data-{99 + voter}", "data"),
                ):
                    home = root / name / role / "replicas"
                    home.mkdir(parents=True)
                    (home / "wal").write_bytes(bytes(voter))
                    (root / name / "process.log").write_bytes(bytes(1000))
            (root / "data-before-mount" / "data").mkdir(parents=True)
            data = root / "data-102" / "data"
            (data / "snapshot").write_bytes(bytes(15))
            (data / "alias").symlink_to(data / "snapshot")
            result = retained_storage(root)
            self.assertEqual(result["metadata"]["total_bytes"], 6)
            self.assertEqual(result["data"]["total_bytes"], 21)
            self.assertEqual(result["data"]["voters"]["data-102"], 18)
            (data / "replicas" / "wal").unlink()
            (data / "snapshot").unlink()
            with self.assertRaisesRegex(ValueError, "Empty voter"):
                retained_storage(root)

    def test_only_engine_changes_within_pair(self):
        for profile in PROFILES:
            raft = arguments("antfly", "raft", profile)
            quepaxa = arguments("antfly", "quepaxa", profile)
            self.assertEqual(raft.count("raft"), 2)
            self.assertEqual(raft.count("antfly"), 2)
            self.assertEqual(
                ["quepaxa" if item == "raft" else item for item in raft], quepaxa
            )

    def test_ambiguous_writes_cannot_replace_missing_acknowledgements(self):
        measured = {
            "phase": "public_voter_crash",
            "data_backend": "raft",
            "metadata_backend": "raft",
            "default_full_text": True,
            "full_text_indexes": ["full_text_index_v0"],
            "clients": 16,
            "writes_per_client": 25,
            "voter_resources": {"samples": 2},
            "strong_read_latency": {"count": 400},
            "acknowledged_write_latency": {"count": 398},
            "pre_crash_acknowledged": 200,
            "post_crash_dispatched_and_acknowledged": 198,
            "write_attempts_in_flight_at_crash": 2,
        }
        cold = {
            "phase": "public_voter_crash_cold_verification",
            "cold_voters": 2,
            "acknowledged_recovered": 398,
            "unacknowledged_present": 1,
            "unacknowledged_absent": 1,
        }
        verify([measured, cold], "raft", measured["phase"])
        for change in (
            {"acknowledged_recovered": 397, "unacknowledged_present": 2},
            {"unacknowledged_absent": 0},
            {"cold_voters": 1},
            {"metadata_backend": "quepaxa"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify([measured, cold | change], "raft", measured["phase"])
