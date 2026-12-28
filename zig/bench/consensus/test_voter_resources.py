# SPDX-License-Identifier: Apache-2.0
"""Checks for sampling voters across the public workload's failure cut."""

import io
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from importlib.util import find_spec
from pathlib import Path
from types import SimpleNamespace

from hosted_agent_recovery import server_command
from voter_resources import (
    VoterSamples,
    append_sync_totals,
    append_sync_windows,
    sample_voters,
)


class VoterResourceTests(unittest.TestCase):
    def test_append_sync_keeps_killed_voter_but_excludes_setup_and_partial_events(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / "data.log"
            metadata = Path(directory) / "metadata.log"
            data.write_bytes(b"antfly_append_sync ns=999 ok=1\n")
            metadata.write_bytes(b"old line")
            groups = {"metadata": {1: object()}, "data": {2: object()}}
            logs = {"metadata": {1: metadata}, "data": {2: data}}
            windows = append_sync_windows(groups, logs)
            groups["data"].pop(2)
            logs["data"].pop(2)
            with data.open("ab") as log:
                log.write(b"antfly_append_sync ns=10 ok=1\nother log\n")
                log.write(
                    b"antfly_append_sync ns=7 ok=1\nantfly_append_sync ns=888 ok=1"
                )
            with metadata.open("ab") as log:
                log.write(
                    b"antfly_append_sync ns=777 ok=1\nantfly_append_sync ns=11 ok=1\n"
                )
            self.assertEqual(
                append_sync_totals(windows),
                {
                    "data": {"append_sync_calls": 2, "append_sync_ns": 17},
                    "metadata": {"append_sync_calls": 1, "append_sync_ns": 11},
                    "cluster": {"append_sync_calls": 3, "append_sync_ns": 28},
                },
            )

    def test_append_sync_rejects_invalid_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "voter.log"
            path.write_bytes(b"setup\n")
            logs = {"data": {1: path, 2: path}}
            with self.assertRaisesRegex(ValueError, "one log per voter"):
                append_sync_windows({"data": [1, 2]}, logs)
            windows = append_sync_windows({"data": [1]}, logs)
            for tail, reason in (
                (b"antfly_append_sync ns=100 ok=0\n", "Failed"),
                (b"antfly_append_sync ns=oops ok=1\n", "Invalid"),
            ):
                path.write_bytes(b"setup\n" + tail)
                with self.assertRaisesRegex(ValueError, reason):
                    append_sync_totals(windows)
            path.write_bytes(b"")
            with self.assertRaisesRegex(ValueError, "truncated"):
                append_sync_totals(windows)
            path.rename(path.with_suffix(".old"))
            path.write_bytes(b"setup\nantfly_append_sync ns=10 ok=1\n")
            with self.assertRaisesRegex(ValueError, "replaced"):
                append_sync_totals(windows)

    def test_role_selection(self):
        binary = Path("bin/antfly")
        for role in ("metadata", "data"):
            self.assertEqual(server_command(binary, role), [binary, role])
            dedicated = f"bin/antfly-{role}"
            self.assertEqual(server_command(dedicated, role), [dedicated])

    def test_dead_voter_keeps_cpu_and_cluster_peak_is_simultaneous(self):
        samples = VoterSamples()
        samples.record(
            {
                "data": {1: (8, 50, (1, 3), 2), 2: (1, 40, (2, 4), 3)},
                "metadata": {3: (0, 10, (3, 5), 4)},
            }
        )
        samples.record(
            {
                "data": {1: (9, 10, (3, 7), 3), 2: (3, 20, (3, 8), 5)},
                "metadata": {3: (1, 20, (4, 8), 3)},
            }
        )
        samples.record(
            {"data": {2: (4, 30, (5, 9), 2)}, "metadata": {3: (3, 60, (8, 10), 6)}}
        )
        result = samples.summary(1000)
        self.assertEqual(result["samples"], 3)
        self.assertEqual(
            result["cluster"]["initial"],
            {"rss_bytes": 100, "threads": 9, "live_voters": 3},
        )
        self.assertEqual(
            result["cluster"]["final"],
            {"rss_bytes": 90, "threads": 8, "live_voters": 2},
        )
        self.assertEqual(result["metadata"]["initial"]["rss_bytes"], 10)
        self.assertEqual(result["data"]["final"]["live_voters"], 1)
        self.assertEqual(result["cluster"]["sampled_peak_rss_bytes"], 100)
        self.assertEqual(result["cluster"]["threads_at_peak_rss"], 9)
        self.assertEqual(result["cluster"]["sampled_peak_threads"], 11)
        self.assertEqual(result["data"]["sampled_peak_threads"], 8)
        self.assertEqual(result["metadata"]["threads_at_peak_rss"], 6)
        self.assertEqual(result["cluster"]["sampled_cpu_s"], 7)
        self.assertEqual(result["data"]["sampled_cpu_s"], 4)
        self.assertEqual(result["metadata"]["sampled_cpu_s"], 3)

        self.assertEqual(result["cluster"]["sampled_disk_read_bytes"], 10)
        self.assertEqual(result["cluster"]["sampled_disk_write_bytes"], 14)
        self.assertEqual(result["data"]["sampled_disk_write_bytes"], 9)

    def test_incomplete_or_regressing_counters_omit_affected_totals(self):
        for missing in (None, (1, 10)):
            samples = VoterSamples()
            samples.record(
                {"data": {1: (0, 2, (2, 9), 1)}, "metadata": {2: (0, 1, (0, 0), 1)}}
            )
            samples.record(
                {"data": {1: (1, 2, missing, 1)}, "metadata": {2: (1, 1, (0, 1), 1)}}
            )
            result = samples.summary(1000)
            self.assertNotIn("sampled_disk_write_bytes", result["cluster"])
            self.assertNotIn("sampled_disk_read_bytes", result["data"])
            self.assertEqual(result["metadata"]["sampled_disk_write_bytes"], 1)

    def test_disabled(self):
        with sample_voters(None) as metrics:
            pass
        self.assertEqual(metrics, {})

    @unittest.skipUnless(find_spec("psutil"), "optional voter resource dependency")
    def test_interrupted_workload_preserves_exception_and_host_sample(self):
        diagnostics = io.StringIO()
        voters = {"data": {1: SimpleNamespace(pid=os.getpid())}}
        with (
            redirect_stderr(diagnostics),
            self.assertRaisesRegex(TimeoutError, "read"),
            sample_voters(voters) as metrics,
        ):
            raise TimeoutError("read")
        result = metrics["voter_resources"]
        self.assertGreaterEqual(result["samples"], 2)
        self.assertIn("Interrupted workload:", diagnostics.getvalue())
        self.assertTrue(0 <= result["host_busy_percent"] <= 100)
        self.assertGreater(result["host_logical_cpus"], 0)

    @unittest.skipUnless(find_spec("psutil"), "optional voter resource dependency")
    def test_process_removed_during_measurement(self):
        with subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"]
        ) as child:
            try:
                group = {1: child}
                with sample_voters({"data": group}) as metrics:
                    group.pop(1).kill()
                    child.wait(timeout=5)
                result = metrics["voter_resources"]
                self.assertGreaterEqual(result["samples"], 2)
                self.assertGreater(result["elapsed_ns"], 0)
                self.assertEqual(result["data"]["initial"]["live_voters"], 1)
                self.assertEqual(
                    result["data"]["final"],
                    {"rss_bytes": 0, "threads": 0, "live_voters": 0},
                )
                self.assertGreater(result["cluster"]["sampled_peak_threads"], 0)
            finally:
                child.kill()


if __name__ == "__main__":
    unittest.main()
