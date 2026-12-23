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

import json
import tempfile
import unittest
from pathlib import Path

from vdb_scale import checkpoint_summary, dense_ready, progress_summary, row


class NativeTests(unittest.TestCase):
    def test_native_matrix(self):
        from vdb_native_compare import validate_matrix
        from unittest.mock import patch

        def trial(binary, start, flags=False, rows=2000000):
            return dict(
                binary_sha256=binary,
                rows=rows,
                arm="candidate" if flags else "shipping",
                flags=["test"] if flags else [],
                native_macos=dict(
                    runs=[dict(launched_ns=start), dict(stopped_ns=start + 10)]
                ),
            )

        with patch("vdb_native_compare.match_native"):
            a, b, c = trial("base", 1), trial("pr", 11), trial("pr", 21, True)
            validate_matrix(a, b, c)
            validate_matrix(a, None, b)
            for invalid in (
                dict(b, flags=["test"]),
                dict(b, arm="candidate"),
                trial("pr", 10),
            ):
                with self.assertRaises(ValueError):
                    validate_matrix(a, None, invalid)
            for invalid in (
                None,
                trial("pr", 12),
                trial("other", 11),
                trial("pr", 11, True),
            ):
                with self.assertRaises(ValueError):
                    validate_matrix(a, invalid, c)
            with self.assertRaises(ValueError):
                validate_matrix(dict(a, binary_sha256="pr"), b, c)
            validate_matrix(
                dict(a, rows=5000000), None, trial("winner", 11, rows=5000000)
            )

    def test_native_lifecycle(self):
        import base64
        import math
        import os
        import struct
        import sys
        from unittest.mock import patch
        import vdb_scale as driver
        import vdb_scale_inputs as inputs
        import vdb_native_compare as compare

        if sys.platform != "darwin" or not os.environ.get("ANTFLY_NATIVE_SMOKE_BINARY"):
            self.skipTest("requires macOS and ANTFLY_NATIVE_SMOKE_BINARY")
        binary = Path(os.environ["ANTFLY_NATIVE_SMOKE_BINARY"]).resolve(strict=True)

        def vec(i):
            return [math.cos(i * 0.01), math.sin(i * 0.01)] + [0.0] * 1534

        def rows(path, count, *, offset=0):
            for i in range(offset, count):
                yield i, base64.b64encode(struct.pack("<1536f", *vec(i))).decode()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = root / "synthetic"
            manifest.write_text("512 synthetic unit vectors on a circular arc")
            oracle = root / "oracle.json"
            oracle.write_text(
                json.dumps(
                    {
                        "manifest": inputs.digest(manifest),
                        "rows": 512,
                        "neighbors": [
                            sorted(range(512), key=lambda j: abs(i * 0.51 - j))[:100]
                            for i in range(1000)
                        ],
                    }
                )
            )
            trial = root / "trial"
            args = driver.parse_args(
                [
                    "--native-macos",
                    "--prefix-oracle",
                    str(oracle),
                    "--binary",
                    str(binary),
                    "--output",
                    str(trial),
                    "--dataset",
                    str(root),
                    "--arm",
                    "shipping",
                    "--preload",
                    "256",
                    "--rows",
                    "512",
                    "--async-witness",
                    "--recovery-audit",
                    "vectors",
                ]
            )
            with (
                patch.object(driver, "training", rows),
                patch.object(
                    driver,
                    "queries",
                    return_value=[(vec(i * 0.51), []) for i in range(1000)],
                ),
                patch.object(inputs, "stage"),
                patch.object(inputs, "MANIFEST", manifest),
            ):
                driver.run(args)
            receipt = json.loads((trial / "summary.json").read_text())
            self.assertEqual(receipt["input_manifest_sha256"], inputs.digest(manifest))
            self.assertTrue(receipt["verified"])
            self.assertEqual(compare.recovery_evidence(receipt)["vectors"], 512)
            self.assertEqual(receipt["replacement_rankings"]["changed"], 0)
            compare.native_costs(receipt)
            compare._schedule(trial, receipt)
            compare.read_effort(trial, receipt)
            with self.assertRaisesRegex(ValueError, "unexpected native workload"):
                compare.read_native(trial)

    def test_native_options_are_independent_of_linux_limits(self):
        import contextlib
        import io
        from vdb_scale import parse_args

        args = [
            "--dataset",
            "inputs",
            "--output",
            "out",
            "--binary",
            "antfly",
            "--native-macos",
            "--arm",
            "shipping",
        ]
        self.assertTrue(parse_args(args).native_macos)
        for extra in (
            ["--snapshot", "seed"],
            ["--read-iops-device", "/dev/vdb"],
            ["--seed-only"],
            ["--replay-probe"],
        ):
            with (
                self.assertRaises(SystemExit),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                parse_args(args + extra)

    def test_native_metrics_reject_wrong_process_or_reset(self):
        from vdb_native_compare import process_delta

        def sample(t, **overrides):
            return {
                "monotonic_ns": t,
                "process": dict(
                    {
                        "pid": 3,
                        "start": 7,
                        "user_time": t,
                        "system_time": t,
                        "read_bytes": 5 * t,
                        "write_bytes": t,
                        "pageins": t,
                    },
                    **overrides,
                ),
            }

        self.assertEqual(process_delta(sample(2), sample(4))["read_bytes"], 10)
        for change in (dict(start=8), dict(pid=4), dict(read_bytes=0)):
            with self.assertRaises(ValueError):
                process_delta(sample(2), sample(4, **change))

    def test_native_start_is_loopback_and_drops_ambient_flags(self):
        from unittest.mock import patch
        from vdb_macos import NativeServer

        with (
            tempfile.TemporaryDirectory() as d,
            patch("vdb_macos.usage"),
            patch("vdb_macos.sysctl", return_value="1"),
            patch.dict("os.environ", {"ANTFLY_EXPERIMENT_UNKNOWN": "1"}),
        ):
            server = NativeServer(
                Path(d), "/bin/antfly", 2468, ["-e", "ANTFLY_EXPERIMENT_ONE=1"]
            )
            self.assertEqual(server.args[server.args.index("--host") + 1], "127.0.0.1")
            self.assertEqual(server.env["ANTFLY_EXPERIMENT_ONE"], "1")
            self.assertNotIn("ANTFLY_EXPERIMENT_UNKNOWN", server.env)
            with patch("vdb_macos.subprocess.Popen") as spawn:
                server.start()
                proc = spawn.return_value
                proc.poll.return_value = None
                with (
                    patch.object(server, "sample", side_effect=OSError),
                    self.assertRaises(OSError),
                ):
                    server.stop()
                proc.terminate.assert_called_once()
                proc.wait.assert_called_once_with(timeout=120)

    def test_native_mismatch_is_not_comparable(self):
        from copy import deepcopy
        from vdb_native_compare import match_native

        host = {
            k: "value"
            for k in (
                "boot_sha256",
                "os",
                "arch",
                "model",
                "cpu",
                "memory_bytes",
                "cpus",
                "volume",
                "adapter_sha256",
            )
        }
        trial = dict(
            native_macos=host,
            rows=2000000,
            preload=65536,
            batch=128,
            driver_sha256="a",
            input_manifest_sha256="b",
            oracle_sha256="c",
            audit_mode="documents",
            recovery_audit={"ids_sha256": "d"},
        )
        match_native(trial, deepcopy(trial))
        for key in host:
            other = deepcopy(trial)
            other["native_macos"][key] = "wrong"
            with self.assertRaises(ValueError):
                match_native(trial, other)
        with self.assertRaises(ValueError):
            match_native(trial, dict(trial, oracle_sha256="wrong"))


class ScaleTests(unittest.TestCase):
    def test_read_tier_requires_vm_device(self):
        import contextlib
        import io
        from vdb_scale import parse_args

        argv = [
            "--dataset",
            "inputs",
            "--output",
            "out",
            "--binary",
            "antfly",
            "--arm",
            "shipping",
        ]
        for rate in ("300", "3000", "6000"):
            options = [*argv, "--read-iops", rate]
            self.assertEqual(
                parse_args([*options, "--read-iops-device", "/dev/vdb"]).read_iops,
                int(rate),
            )
            with (
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                parse_args(options)
            with (
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                parse_args(
                    [*options, "--read-iops-device", "/dev/vdb", "--native-macos"]
                )

    def test_validation_reports_only_completed_calls(self):
        from vdb_scale import validation_pass

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "validation.jsonl"
            items = ["private"] * 4
            run = validation_pass(
                items, "recall", p, iter((1, 10, 31, 32, 33)).__next__
            )
            self.assertEqual(next(run), "private")
            self.assertEqual(json.loads(p.read_text())["completed"], 0)
            self.assertEqual(list(run), items[1:])
            records = [json.loads(row) for row in p.read_text().splitlines()]
            self.assertEqual([row["completed"] for row in records], [0, 2, 4])
            self.assertEqual(records[-1]["elapsed_s"], 32)
            stopped = validation_pass(items, "aborted", p)
            next(stopped)
            stopped.close()
            self.assertEqual(json.loads(p.read_text().splitlines()[-1])["completed"], 0)
            self.assertNotIn("private", p.read_text())

    def test_trace_batch_and_phases(self):
        import hashlib

        from vdb_scale import trace_token, write_phase_report

        token = trace_token(["key:2", "key:10"])
        self.assertEqual(token, int(hashlib.sha256(b"key:10").hexdigest()[:16], 16))
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "server.log"
            path.write_text(
                f"antfly_stall_phase batch={token} phase=owner_open at_ns=3000000\n"
                f"antfly_stall_phase batch={token + 1} phase=other at_ns=2000000\n"
                f"antfly_stall_phase batch={token} phase=invalid at_ns=123.5\n"
                f"antfly_stall_phase batch={token} at_ns=123\n"
                f"antfly_stall_phase batch={token} phase=group_admission at_ns=1000000\n"
            )
            report = write_phase_report(path, token, (3, 3.01))
            self.assertEqual(
                report["phase_gaps"],
                [{"from": "group_admission", "to": "owner_open", "ms": 2}],
            )
            self.assertFalse(report["span_exceeds_client_interval"])
            self.assertTrue(
                write_phase_report(path, token, (0, 0.0001))[
                    "span_exceeds_client_interval"
                ]
            )
            for missing in (token + 1, token + 2):
                self.assertIn("unavailable", write_phase_report(path, missing, (0, 1)))

    def test_probe_phase_overlap_bounds_and_unexposed_control(self):
        from vdb_scale import probe_phase_report

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            progress = root / "progress.jsonl"
            progress.write_text(
                '{"witness_scheduled":true,"witness_s":{"vector_probe":[1.5,4]}}\n'
            )
            (root / "server.log").write_text(
                "antfly_stall_phase batch=11 phase=apply_lock at_ns=50000000000\n"
                "antfly_stall_apply batch=11 lock=1 event=queued at_ns=50000000000\n"
                "antfly_stall_apply batch=11 lock=1 event=acquired at_ns=53000000000\n"
                "antfly_stall_reader lock=1 operation=dense start_ns=49000000000 end_ns=52900000000\n"
                "antfly_stall_reader lock=2 operation=unrelated start_ns=49000000000 end_ns=52900000000\n"
                "antfly_stall_last_reader lock=1 activity=storage at_ns=52900000000\n"
                "antfly_stall_phase batch=11 phase=apply_acquired at_ns=53000000000\n"
                "antfly_stall_phase batch=12 phase=owner_open at_ns=80000000000\n"
                "antfly_stall_phase batch=12 phase=apply_lock at_ns=85000000000\n"
            )
            spans = [(0, 1), (1, 5), (5, 11)]
            result = probe_phase_report(root, [10, 11, 12], spans)
            self.assertEqual(result["outside"]["request_ms"], 6000)
            self.assertEqual(result["overlap"]["overlap_ms"], 2500)
            self.assertEqual(
                result["overlap"]["apply_wait_readers"],
                {"reader.dense": 1, "last_reader.storage": 1},
            )
            self.assertEqual(result["outside"]["apply_wait_readers"], {})
            (gap,) = result["overlap"]["phase_gaps"]
            self.assertEqual(
                (gap["min_overlap_ms"], gap["max_overlap_ms"]), (2000, 2500)
            )
            result = probe_phase_report(root, [11], [(1, 3)])
            self.assertIn("probe_bounds_unavailable", result["overlap"])
            self.assertIsNone(result["outside"])
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                probe_phase_report(root, [10, 11, 11], spans)
            progress.write_text('{"witness_scheduled":true}\n')
            with self.assertRaisesRegex(ValueError, "probe window"):
                probe_phase_report(root, [10, 11, 12], spans)

    def test_trace_needs_capped_async_insert_prefix(self):
        import contextlib
        import io

        from vdb_scale import parse_args

        base = [
            "--dataset",
            "data",
            "--binary",
            "bin",
            "--output",
            "out",
            "--arm",
            "shipping",
            "--snapshot",
            "seed",
            "--rows",
            "1250000",
            "--prefix-oracle",
            "oracle",
            "--async-witness",
            "--read-iops-device",
            "/dev/vdb",
        ]
        trace = ["--trace-inserts", "16384"]
        self.assertEqual(parse_args(base + trace).trace_inserts, 16384)
        invalid = [
            base[:-2] + trace,
            base[:-3] + base[-2:] + trace,
            base + trace + ["--seed-only"],
            base + trace + ["--recovery-audit", "documents"],
            base + trace + ["--rows", "2000000"],
        ]
        invalid.extend(base + ["--trace-inserts", n] for n in ("0", "129", "65536"))
        for args in invalid:
            with (
                self.subTest(args=args),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                parse_args(args)

    def test_replay_oracle_preserves_query_order_and_cannot_replace_full_truth(self):
        from vdb_scale import prefix_questions
        from unittest.mock import patch
        from vdb_prefix import build
        import tempfile
        from pathlib import Path
        import json

        questions = [([1.0, float(i)], []) for i in range(1000)]
        batch = (list(range(100)), [[1.0, float(i)] for i in range(100)])
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("vdb_prefix.stage"),
            patch("vdb_prefix.queries", return_value=questions),
            patch("vdb_prefix.batches", return_value=[batch]),
        ):
            output = Path(tmp) / "oracle.json"
            build(Path(tmp), 1016384, output, replay_probe=True)
            data = json.loads(output.read_text())

        def read(probe=True):
            return prefix_questions(
                questions, data, 1016384, data["manifest"], replay_probe=probe
            )

        self.assertEqual([ids[0] for _, ids in read()], list(range(32)))
        with self.assertRaisesRegex(ValueError, "wrong prefix"):
            read(False)
        data["neighbors"].pop()
        with self.assertRaises(ValueError):
            read()
        data["neighbors"][0][0] = -1
        with self.assertRaisesRegex(ValueError, "invalid neighbors"):
            read()

    def test_short_replay_requires_an_isolated_exact_prefix(self):
        import contextlib
        import io
        from vdb_scale import parse_args

        base = [
            "--dataset",
            "data",
            "--binary",
            "bin",
            "--output",
            "out",
            "--arm",
            "shipping",
            "--snapshot",
            "seed",
            "--rows",
            "1016384",
            "--replay-probe",
            "--async-witness",
            "--prefix-oracle",
            "exact",
            "--read-iops-device",
            "/dev/vdb",
        ]
        self.assertTrue(parse_args(base + ["--quiet-drain"]).quiet_drain)
        for rows in ("1016384", "1032768"):
            self.assertTrue(parse_args(base + ["--rows", rows]).replay_probe)
        for args in (
            [a for a in base if a != "--replay-probe"] + ["--quiet-drain"],
            base[:-2],
            base[:-4] + base[-2:],
            base + ["--rows", "1250000"],
            base + ["--batch", "64"],
            base + ["--trace-inserts", "128"],
            base + ["--recovery-audit", "documents"],
            base + ["--skip-effort-sweep"],
            base + ["--scan-interference"],
            [a for a in base if a != "--async-witness"],
            [a for a in base if a != "--replay-probe"],
        ):
            with (
                self.subTest(args=args),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                parse_args(args)

    def test_pressure_totals(self):
        from vdb_scale import pressure_totals

        self.assertEqual(pressure_totals(""), {})
        self.assertEqual(
            pressure_totals("some avg10=45.11 total=701\nfull avg10=40.25 total=635"),
            {"some": 701, "full": 635},
        )
        for line in ("some total=-1", "some total=2\nsome total=3", "full avg10=5"):
            with self.assertRaises(ValueError):
                pressure_totals(line)

    def test_independent_witness_cannot_serialize_or_queue_batches(self):
        from threading import Event

        from vdb_scale import WitnessLane

        started, release = Event(), Event()

        def slow():
            started.set()
            if not release.wait(5):
                raise TimeoutError("writes blocked on diagnostic")
            return {"probe": {"rank": 1}, "observation_s": {"vector_probe": [2, 8]}}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "progress.jsonl"
            lane = WitnessLane()
            checkpoints = [{"elapsed": t} for t in (1, 3, 6)]
            try:
                lane.offer(checkpoints[0], slow)
                self.assertTrue(started.wait(2))
                for rec in checkpoints[1:]:
                    lane.offer(
                        rec, self.fail, "busy sample must not enqueue another probe"
                    )
                self.assertEqual(lane.busy, 2)
                path.write_text("".join(json.dumps(rec) + "\n" for rec in checkpoints))
                self.assertNotIn("probe", checkpoints[0])
            finally:
                release.set()
                lane.finish(path)
            first, middle, last = map(json.loads, path.read_text().splitlines())
            self.assertEqual(first["probe"]["rank"], 1)
            self.assertEqual(first["witness_s"]["vector_probe"], [2, 8])
            self.assertTrue(middle["witness_busy"] and last["witness_busy"])
            self.assertNotIn("probe", last)

    def test_restored_interference_keeps_control_slots_and_rechecks_order(self):
        from copy import deepcopy
        from unittest.mock import patch

        from vdb_compare import scan_comparison
        from vdb_scale import SCAN_FIELDS, arm_args, parse_args, scan_interference

        args = parse_args(
            [
                "--dataset",
                "d",
                "--binary",
                "b",
                "--output",
                "o",
                "--snapshot",
                "s",
                "--arm",
                "timed_rotation",
                "--rows",
                "1000000",
                "--scan-interference",
            ]
        )
        self.assertTrue(args.profile_scans)
        arrivals = []

        def serve(start, count):
            arrivals.extend(
                {"i": i, "ms": 100, "dispatch_ms": 0} for i in reversed(range(count))
            )

        def run(last):
            arrivals.clear()
            orders = iter([[3, 5], last])

            def replacement(obs):
                obs["scan"] = {}
                return next(orders)

            ticks = iter([0, 16, 16, 16.25, 16.25, 17.5, 32, 32, 48])
            guest = iter(range(10, 70, 10))
            with patch("vdb_scale.time.sleep"):
                return scan_interference(
                    serve,
                    arrivals,
                    replacement,
                    lambda: {"monotonic_ns": next(guest), "memory": 100, "peak": 120},
                    lambda: next(ticks),
                )

        waves = run([3, 5])
        self.assertEqual(waves["overlap"]["scheduled_during_probe"], 2)
        self.assertEqual(waves["overlap"]["requests_overlapping_probe"], 2)
        for wave in waves.values():
            self.assertEqual(wave["arrivals"], 32)
            self.assertEqual(wave["requests"][0]["i"], 0)
        with self.assertRaisesRegex(ValueError, "ranking changed"):
            run([5, 3])

        counters = dict.fromkeys(SCAN_FIELDS, 0)
        waves["overlap"]["probe_scan"] = counters.copy()
        for wave in waves.values():
            wave["device"] = {
                "8:0": dict.fromkeys(["rios", "wios", "rbytes", "wbytes"], 0)
            }
            for slot in wave["requests"]:
                slot["scan"] = counters.copy()
        cap = {"device": "8:0", "path": "/dev/sda", "riops": 300}
        trials = [
            {
                "arm": arm,
                "flags": arm_args(arm),
                "shutdown": [{"code": "0"}],
                "diagnostic_only": True,
                "complete": False,
                "profile_scans": True,
                "initial_rows": 1_000_000,
                "rows": 1_000_000,
                "acknowledged": 0,
                "preload": 10000,
                "batch": 128,
                "read_cap": {"initial": cap, "pre_restart": cap},
                "seed_sha256": "1" * 64,
                "input_manifest_sha256": "2" * 64,
                "binary_sha256": "3" * 64,
                "driver_sha256": "4" * 64,
                "ordered_sha256": "5" * 64,
                "scan_waves": deepcopy(waves),
            }
            for arm in ("shipping", "rotation", "timed_rotation")
        ]
        from vdb_scale import EXACT_ARMS, EXACT_FIELDS, scan_profile

        exact = []
        for idx, arm in enumerate(EXACT_ARMS):
            trial = deepcopy(trials[0])
            trial.update(arm=arm, flags=arm_args(arm))
            for wave in trial["scan_waves"].values():
                for slot in wave["requests"]:
                    profile = dict.fromkeys(EXACT_FIELDS, 0)
                    profile.update(
                        hbc_rerank_vector_block_hits=10,
                        hbc_rerank_read_mapped_requests=10 - idx,
                        hbc_rerank_read_mapped_bytes=(10 - idx) * 6144,
                    )
                    slot["scan"] = scan_profile(
                        {"profile": {"dense_search": profile}}, exact=True
                    )
            exact.append(trial)
        self.assertEqual(
            exact[1]["flags"],
            exact[0]["flags"] + ["-e", "ANTFLY_EXPERIMENT_EXACT_CACHE=1"],
        )

        def payload():
            return scan_comparison(exact, "8:0")["exact_payloads"]

        self.assertTrue(payload()["complete"])
        self.assertTrue(payload()["after"]["comparable"])
        self.assertEqual(payload()["after"]["mapped_request_difference"], -32)
        self.assertEqual(payload()["after"]["mapped_byte_difference"], -32 * 6144)
        partial = deepcopy(exact)
        wave = partial[1]["scan_waves"]["after"]
        wave["requests"][0] = {"i": 0, "skip": True, "reason": "client_limit"}
        wave["skips"] = 1
        wave["completed"] -= 1
        observed = scan_comparison(partial, "8:0")["exact_payloads"]
        self.assertEqual(observed["matched"], 31)
        self.assertFalse(observed["overlap"]["comparable"])
        scan = exact[1]["scan_waves"]["after"]["requests"][0]["scan"]
        scan["hbc_rerank_vector_block_hits"] += 1
        self.assertFalse(payload()["after"]["comparable"])
        del scan["hbc_rerank_read_mapped_bytes"]
        with self.assertRaisesRegex(ValueError, "invalid scan telemetry"):
            payload()
        with self.assertRaisesRegex(ValueError, "invalid scan profile"):
            scan_profile({"profile": {"dense_search": scan}}, exact=True)
        for ref, arm in ((trials[0], "refill"), (trials[-1], "timed_refill")):
            target = deepcopy(ref)
            target.update(arm=arm, flags=arm_args(arm))
            self.assertEqual(
                target["flags"],
                ref["flags"] + ["-e", "ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=1"],
            )
            control = deepcopy(ref)
            control_arm = arm.replace("refill", "no_refill")
            control.update(arm=control_arm, flags=arm_args(control_arm))
            self.assertEqual(
                control["flags"],
                ref["flags"] + ["-e", "ANTFLY_EXPERIMENT_REFILL_EVICTED_POSTINGS=0"],
            )
            scan_comparison([ref, control], "8:0")
            report = scan_comparison([ref, target], "8:0")
            self.assertFalse(report["arms"][arm]["after"]["observed_reuse"])
            target["flags"] = ref["flags"]
            with self.assertRaisesRegex(ValueError, "wrong scan policy"):
                scan_comparison([ref, target], "8:0")
        for ref, arm in ((trials[0], "protected"), (trials[-1], "timed_protected")):
            target = deepcopy(ref)
            target.update(arm=arm, flags=arm_args(arm))
            self.assertEqual(
                target["flags"],
                ref["flags"] + ["-e", "ANTFLY_EXPERIMENT_HOT_POSTING_MIB=256"],
            )
            pair = [deepcopy(ref), target]
            with self.assertRaisesRegex(ValueError, "unmatched scan policies"):
                scan_comparison(pair[::-1], "8:0")
            check_slot = target["scan_waves"]["after"]["requests"][0]["scan"]
            check_slot.update(
                hbc_native_directory_reuses=2, hbc_native_leaf_scan_hits=3
            )
            groups = scan_comparison(pair, "8:0")["arms"][arm]
            self.assertTrue(groups["after"]["observed_reuse"])
            self.assertFalse(groups["before"]["observed_reuse"])
            check_slot["hbc_native_directory_reuses"] = 4
            with self.assertRaisesRegex(ValueError, "invalid scan"):
                scan_comparison(pair, "8:0")
            check_slot["hbc_native_directory_reuses"] = 1
            pair[0]["scan_waves"]["before"]["requests"][0]["scan"] = check_slot
            with self.assertRaisesRegex(ValueError, "unexpected protected control"):
                scan_comparison(pair, "8:0")
        trial = trials[-1]
        probe = trial["scan_waves"]["overlap"]
        probe["probe_scan"]["hbc_timed_scan_yields"] = 2
        probe["requests"][1]["ms"] += 8
        probe["requests"][1]["scan"]["hbc_scan_bandwidth_queue_ns"] = 6_000_000
        trial["scan_waves"]["before"]["requests"][1]["ms"] += 2
        trial["_checkpoint_intervals"] = [(12, 41), (45, 52)]
        report = scan_comparison(trials, "8:0")["arms"]["timed_rotation"]
        self.assertEqual(report["before"]["checkpoint"]["worker_ns"], 8)
        self.assertEqual(report["overlap"]["checkpoint"]["worker_ns"], 10)
        self.assertEqual(report["after"]["checkpoint"]["worker_ns"], 2)
        with self.assertRaisesRegex(ValueError, "wave clock"):
            broken = deepcopy(trials)
            broken[-1]["scan_waves"]["after"]["guest_ns"] = [39, 60]
            scan_comparison(broken, "8:0")
        legacy = deepcopy(trials)
        del legacy[-1]["scan_waves"]["after"]["guest_ns"]
        self.assertIn(
            "unavailable",
            scan_comparison(legacy, "8:0")["arms"]["timed_rotation"]["after"][
                "checkpoint"
            ],
        )
        self.assertTrue(report["all_slots_verified"])
        self.assertTrue(report["overlap"]["timed_probe_yielded"])
        self.assertEqual(report["overlap"]["overlapping_scan"]["queries"], 2)
        paired = report["overlap"]["paired_scheduled"]
        self.assertEqual((paired["positions"], paired["matched"]), (2, 2))
        self.assertEqual(paired["latency_ms"]["mean"], 3.5)
        self.assertEqual(paired["latency_ms"]["overlap_minus_before"], 3)
        self.assertEqual(paired["latency_ms"]["after_minus_before"], -1)
        self.assertIsNone(paired["latency_ms"]["p95"])
        self.assertEqual(paired["scan_ms"]["hbc_scan_bandwidth_queue_ns"]["mean"], 3)
        self.assertEqual(report["overlap"]["paired_all"]["matched"], 32)
        # The faster probe ends before slot two, but must be scored against
        # the same two positions as the shipping arm, even out of order.
        probe.update(
            probe_end_s=0.75,
            probe_ms=500,
            scheduled_during_probe=1,
            requests_overlapping_probe=1,
        )
        probe["requests"].reverse()
        fixed = scan_comparison(trials, "8:0")["common_slots"]["shipping_exposure"]
        self.assertTrue(fixed["complete"])
        self.assertEqual(fixed["matched"], 2)
        self.assertEqual(fixed["arms"]["timed_rotation"]["latency_ms"]["mean"], 3.5)
        self.assertEqual(fixed["arms"]["shipping"]["latency_ms"]["mean"], 0)
        probe["requests"].reverse()
        lost = deepcopy(trials)
        flank = lost[1]["scan_waves"]["after"]
        flank["requests"][1] = {"i": 1, "error": "timeout"}
        flank.update(completed=31, errors=1)
        fixed = scan_comparison(lost, "8:0")["common_slots"]["shipping_exposure"]
        self.assertFalse(fixed["complete"])
        self.assertEqual((fixed["positions"], fixed["matched"]), (2, 1))
        self.assertTrue(all(a["matched"] == 1 for a in fixed["arms"].values()))
        self.assertEqual(fixed["arms"]["timed_rotation"]["latency_ms"]["mean"], 0)
        for key, value in (
            ("ordered_sha256", "6" * 64),
            ("read_cap", {"initial": cap}),
            ("flags", []),
        ):
            with self.assertRaises(ValueError):
                scan_comparison(trials[:2] + [{**trial, key: value}], "8:0")
        probe["requests"][0] = {"i": 0, "skip": True}
        probe.update(skips=1, completed=31)
        self.assertFalse(
            scan_comparison(trials, "8:0")["arms"]["timed_rotation"][
                "all_slots_verified"
            ]
        )
        probe["probe_order"] = "7" * 64
        with self.assertRaisesRegex(ValueError, "unmatched"):
            scan_comparison(trials, "8:0")

    def test_scan_memory_gauges_and_event_deltas(self):
        from vdb_scale import scan_memory

        first = {
            "memory": 200,
            "peak": 250,
            "memory_stat": {"file": 150, "pgmajfault": 100},
        }
        last = {
            "memory": 100,
            "peak": 260,
            "memory_stat": {
                "file": 20,
                "pgmajfault": 111,
                "workingset_refault_file": 30,
            },
        }
        memory = scan_memory(first, last)
        self.assertEqual(memory["file"], {"start": 150, "end": 20})
        self.assertEqual(memory["events"], {"pgmajfault": 11})
        with self.assertRaisesRegex(ValueError, "memory counters reset"):
            scan_memory(last, first)

    def test_restart_open_profiles_keep_only_current_stage_times(self):
        from vdb_scale import restart_profiles

        lines = [
            "2026-12-01T01:59:59.000000001Z db_open_profile total_ns=1",
            "2026-12-01T02:00:00.200000000Z something else total_ns=8",
            "2026-12-01T02:00:00.210000000Z db_open_profile path=/example primary_store_ns=9",
            "2026-12-01T02:00:01.500000000Z db_open_profile path=/example primary_store_ns=10 internal=42 total_ns=120",
            "2026-12-01T02:00:02.500000000Z db_open_profile load_indexes_ns=11 total_ns=140",
        ]
        self.assertEqual(
            restart_profiles(lines, "2026-12-01T02:00:00Z"),
            [
                {
                    "logged_s": 1.5,
                    "stages_ns": {"primary_store_ns": 10, "total_ns": 120},
                },
                {
                    "logged_s": 2.5,
                    "stages_ns": {"load_indexes_ns": 11, "total_ns": 140},
                },
            ],
        )
        self.assertEqual(restart_profiles([], "2026-12-01T02:00:00Z"), [])
        origin = "2026-12-01T02:00:00Z"
        event = " dense posting admission plan sequence=3 calls=2 bytes=16384"
        plans = []
        self.assertEqual(
            [],
            restart_profiles(
                ["2026-12-01T01:59:59Z" + event, origin + event], origin, plans
            ),
        )
        self.assertEqual(plans, [{"logged_s": 0, "calls": 2, "bytes": 16384}])
        for invalid in ("0", "4096", "16385", "4194304"):
            with self.assertRaises(ValueError):
                restart_profiles([origin + event.replace("16384", invalid)], origin, [])

    def test_restart_source_costs(self):
        from vdb_scale import restart_profiles

        start = "2026-12-01T02:00:00Z"
        line = " source_vector_open_profile path=/example blocks=128 receipt=false block_open_ns=100 inventory_ns=10 reclaim_ns=1 directory_ns=2 compact_blocks=64 compact_bytes=512"
        sources = []
        self.assertEqual(
            [],
            restart_profiles(
                ["2026-12-01T01:00:00Z" + line, start + line], start, [], sources
            ),
        )
        self.assertEqual(
            [
                {
                    "logged_s": 0,
                    "blocks": 128,
                    "block_open_ns": 100,
                    "inventory_ns": 10,
                    "reclaim_ns": 1,
                    "directory_ns": 2,
                    "compact_blocks": 64,
                    "compact_bytes": 512,
                }
            ],
            sources,
        )
        for invalid in ("129", "0", "-1"):
            with self.assertRaises(ValueError):
                restart_profiles(
                    [start + line.replace("=64", "=" + invalid)], start, [], []
                )

    def test_limit_requires_kernel_confirmation_on_backing_disk(self):
        from unittest.mock import patch

        from vdb_scale import read_cap, read_cap_args

        self.assertEqual(read_cap_args(None), [])
        self.assertEqual(
            read_cap_args("/dev/vdb"), ["--device-read-iops", "/dev/vdb:300"]
        )
        with self.assertRaises(ValueError):
            read_cap_args("/dev/vdb:500")
        with patch("vdb_scale.run_cmd") as run:
            prefix = "253:16\nvdb\n400000 100000\n8589934592\n0\n"
            run.return_value = (
                prefix + "253:0 riops=max\n253:16 rbps=max riops=300 wiops=max"
            )
            self.assertEqual(read_cap("fixture", "/dev/vdb")["device"], "253:16")
            for rate in (3000, 6000):
                self.assertEqual(
                    read_cap_args("/dev/vdb", rate),
                    ["--device-read-iops", f"/dev/vdb:{rate}"],
                )
                run.return_value = prefix + f"253:16 riops={rate}"
                self.assertEqual(read_cap("fixture", "/dev/vdb", rate)["riops"], rate)
                with self.assertRaises(ValueError):
                    read_cap("fixture", "/dev/vdb", 9000 - rate)
            for bad in (0, 300.0, 301, 12000):
                with self.assertRaises(ValueError):
                    read_cap_args("/dev/vdb", bad)
            with self.assertRaises(ValueError):
                read_cap_args(None, 3000)
            for output in (
                "",
                "253:17 riops=300",
                "253:16 riops=3000",
                "253:16 riops=max",
                "253:16 wiops=300",
                "253:16 riops=300 riops=max",
            ):
                run.return_value = prefix + output
                with self.assertRaises(ValueError):
                    read_cap("fixture", "/dev/vdb")
            for bad in (
                prefix.replace("400000", "200000"),
                prefix.replace("8589934592", "max"),
                prefix[:-2] + "1\n",
            ):
                run.return_value = bad + "253:16 riops=300"
                with self.assertRaises(ValueError):
                    read_cap("fixture", "/dev/vdb")
            run.return_value = prefix + "253:16 riops=300"
            with self.assertRaises(ValueError):
                read_cap("fixture", "/dev/vda")

    def test_restart_distinguishes_transport_unavailable_and_pending(self):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch

        from vdb_scale import wait

        class Status(Exception):
            def __init__(self, code):
                self.response = SimpleNamespace(status_code=code)

        http = SimpleNamespace(TransportError=ConnectionError, HTTPStatusError=Status)
        observed = {}
        probe = Mock(
            side_effect=[ConnectionError(), Status(503), Status(404), False, True]
        )
        with (
            patch.dict("sys.modules", {"httpx": http}),
            patch("vdb_scale.clock", side_effect=range(100)),
            patch("vdb_scale.time.sleep") as pause,
        ):
            self.assertEqual(wait(probe, 120, observations=observed), 10)
            self.assertEqual(pause.call_count, 4)
            self.assertEqual(
                list(observed), ["transport", "503", "404", "pending", "ready"]
            )
            self.assertEqual(observed["503"], {"count": 1, "max_s": 1, "seconds": 1})
            with self.assertRaises(Status):
                wait(Mock(side_effect=Status(403)), 120, observations=observed)

    def test_long_diagnostic_does_not_retrigger_every_batch(self):
        from vdb_scale import sample_load

        observed = []
        now = 0.0

        def cold_probe(rows):
            nonlocal now
            observed.append(rows)
            now += 33

        def current_time():
            return now

        mark = 0
        for now, rows in ((29, 128), (30, 256), (64, 384), (92, 512), (93, 640)):
            mark = sample_load(mark, False, current_time, cold_probe, rows)
        self.assertEqual(observed, [256, 640])
        self.assertEqual(mark, 126)
        sample_load(mark, True, lambda: now, cold_probe, 768)
        self.assertEqual(observed, [256, 640, 768])

    def test_seed_drain_records_backlog_and_final_readiness(self):
        from unittest.mock import patch

        from vdb_scale import wait_for_seed

        receipt = {}
        samples = []
        polls = iter([False, False, False, True])
        now = 10

        def poll(check, seconds):
            nonlocal now
            self.assertEqual(seconds, 7200)
            for now in (11, 40, 41, 42):
                self.assertEqual(check(), now == 42)

        with patch("vdb_scale.wait", side_effect=poll):
            wait_for_seed(
                receipt,
                lambda: next(polls),
                lambda: samples.append(now),
                timer=lambda: now,
                load_started=2,
            )
        self.assertEqual(samples, [11, 41, 42])
        self.assertEqual(receipt["drain_outcome"], "ready")
        self.assertEqual(receipt["seed_drain_s"], 32)
        self.assertEqual(receipt["seed_load_to_ready_s"], 40)

    def test_drain_outcome(self):
        from unittest.mock import patch

        from vdb_scale import ReadinessDeadline, wait_for_drain

        for error, expected in (
            (ReadinessDeadline(), "deadline"),
            (TimeoutError(), "interrupted"),
            (OSError(), "interrupted"),
            (None, "ready"),
        ):
            receipt = {}
            with patch("vdb_scale.wait", side_effect=error):
                if error:
                    with self.assertRaises(type(error)):
                        wait_for_drain(receipt, lambda: False)
                else:
                    wait_for_drain(receipt, lambda: True)
            self.assertEqual(receipt["drain_outcome"], expected)
            self.assertEqual(receipt["drain_budget_s"], 7200)

    def test_observe_brackets_failure_without_swallowing_it(self):
        from vdb_scale import observe

        times = iter([12, 15, 16, 26]).__next__
        rec = {}
        self.assertEqual(observe(rec, 10, "dense", lambda: 7, times), 7)
        with self.assertRaises(ValueError):
            observe(rec, 10, "vector_probe", lambda: int("invalid"), times)
        self.assertEqual(
            rec["observation_s"], {"dense": [2, 5], "vector_probe": [6, 16]}
        )

    def test_rotated_effort_preserves_query_position_for_uneven_passes(self):
        from vdb_scale import effort_sweep
        from vdb_compare import effort_query_order

        truth = list(range(100))

        def search(_, i, *, effort):
            return truth[i:] + list(range(100, 100 + i))

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "effort.json"
            result = effort_sweep(
                [(i, truth) for i in range(7)],
                search,
                iter(range(42)).__next__,
                output=path,
            )
            actual = json.loads(path.read_text())
        for key, rows in actual.items():
            self.assertEqual([r[2] for r in rows], list(range(100, 93, -1)))
            self.assertEqual(result[key]["better_at_100"], 0)
            self.assertEqual(result[key]["worse_at_100"], 0)
        self.assertEqual(effort_query_order(actual, "query_v1"), actual)
        legacy = {
            "0.50": [0, 3, 6, 2, 5, 1, 4],
            "0.55": [1, 4, 0, 3, 6, 2, 5],
            "0.60": [2, 5, 1, 4, 0, 3, 6],
        }
        self.assertEqual(
            effort_query_order(legacy, "pass_v0"), {k: list(range(7)) for k in actual}
        )
        with self.assertRaises(ValueError):
            effort_query_order(legacy, "unknown")

    def test_effort_balances_query_order_and_pairs_by_query(self):
        from vdb_scale import effort_sweep

        calls = []
        truth = list(range(100))

        def search(table, vec, *, effort):
            self.assertEqual(table, "replacement")
            calls.append((vec, effort))
            if effort == 0.55 and vec == 1:
                return [101] + truth[1:]
            if effort == 0.50 and vec == 2:
                return truth[:99] + [100]
            return truth

        result = effort_sweep(
            [(i, truth) for i in range(3)], search, iter(range(18)).__next__
        )
        for i in range(3):
            self.assertEqual({e for _, e in calls[i * 3 : i * 3 + 3]}, {0.5, 0.55, 0.6})
            self.assertEqual({v for v, _ in calls[i * 3 : i * 3 + 3]}, {0, 1, 2})
        self.assertEqual(result["0.55"]["better_at_100"], 1)
        self.assertEqual(result["0.55"]["worse_at_100"], 1)
        self.assertEqual(result["0.55"]["recall_at_10"], 29 / 30)
        self.assertEqual(result["0.50"]["recall_at_100"], 299 / 300)
        self.assertEqual(result["0.60"]["recall_at_100"], 1)
        self.assertEqual(result["0.60"]["query_ms"]["p95"], 1000)

    def test_restart_detects_reordering_at_identical_recall(self):
        from vdb_scale import effort_sweep, ranking_digest, restart_rankings

        def search(table, i, *, effort):
            ids = list(range(i, i + 100))
            if effort != 0.50 or i == 1:
                ids[:2] = ids[1::-1]
            return ids

        questions = [(i, list(range(i, i + 100))) for i in range(4)]
        before = [ranking_digest(truth) for _, truth in questions]
        recovered = []
        scores = effort_sweep(questions, search, recovered=recovered)
        self.assertEqual(scores["0.50"]["recall_at_100"], 1)
        self.assertEqual(restart_rankings(before, recovered, 4)["changed"], 1)
        with self.assertRaises(ValueError):
            restart_rankings(before, recovered[:-1], 4)

    def test_effort_receipt_integrity(self):
        from vdb_scale import EFFORTS, effort_summary

        samples = {e: [[2, 8, 92]] for e in EFFORTS}
        self.assertEqual(effort_summary(samples, 1)["0.55"]["query_per_s"], 500)
        for bad in [[], [[float("nan"), 8, 92]], [[2, 10, 9]], [[2, 9, 101]]]:
            with self.assertRaises(ValueError):
                effort_summary({**samples, 0.55: bad}, 1)

    def test_effort_rejects_duplicate_results(self):
        from vdb_scale import effort_sweep

        with self.assertRaisesRegex(ValueError, "invalid effort probe"):
            effort_sweep([(0, list(range(100)))], lambda *a, **kw: [1] * 100)

    def records(self, *values):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "progress"
        path.write_text(
            "".join(
                json.dumps(
                    {
                        "table": "replacement",
                        "dense": {
                            "dense_posting_frontier": dict(
                                zip(
                                    (
                                        "durable",
                                        "applied",
                                        "searchable",
                                        "consolidated",
                                    ),
                                    v,
                                )
                            )
                        },
                    }
                )
                + "\n"
                for v in values
            )
        )
        return path

    def test_layout_distinguishes_checkpointed_rows_from_zero_debt(self):
        path = self.records((7, 7, 7, 7), (8, 8, 8, 8))
        self.assertNotIn("peak_layout", progress_summary(path))
        records = [json.loads(line) for line in path.read_text().splitlines()]
        layout = {
            "segments": 3,
            "overlay_depth": 1,
            "debt_leaves": 1,
            "debt_chunks": 2,
            "debt_runs": 3,
        }
        records[0]["dense"]["dense_posting_frontier"]["layout"] = layout

        def read():
            path.write_text("".join(json.dumps(row) + "\n" for row in records))
            return progress_summary(path)

        self.assertEqual(read()["peak_layout"], layout)
        self.assertEqual(read()["layout_samples"], 1)
        old = dict(layout)
        layout.update(checkpoint_generation=43, scan_verified=False)
        self.assertEqual(read()["peak_layout"], old)
        for bad in (
            dict(checkpoint_generation=True),
            dict(checkpoint_generation=-1),
            dict(checkpoint_generation=2**64),
            dict(scan_verified=0),
            dict(scan_verified=None),
        ):
            layout.update(bad)
            with self.assertRaisesRegex(ValueError, "invalid posting generation proof"):
                read()
            layout.update(checkpoint_generation=43, scan_verified=True)
        del layout["scan_verified"]
        with self.assertRaisesRegex(ValueError, "invalid posting generation proof"):
            read()
        del layout["checkpoint_generation"]
        layout["debt_leaves"] = 0
        with self.assertRaisesRegex(ValueError, "inconsistent posting layout"):
            read()
        layout["debt_chunks"] = False
        with self.assertRaisesRegex(ValueError, "invalid posting layout"):
            read()

    def test_unknown_publication_is_not_zero(self):
        rec = progress_summary(self.records((45, 45, None, 0), (64, 64, 64, 64)))
        self.assertEqual(rec["searchable_advances"], 0)
        self.assertEqual(rec["unknown_searchable"], 1)
        self.assertIsNone(
            progress_summary(self.records((45, 45, None, None)))[
                "max_durable_searchable_gap"
            ]
        )

    def test_frontier_debt(self):
        rec = progress_summary(self.records((1, 1, 1, 1), (6, 5, 4, 1), (8, 8, 8, 8)))
        self.assertEqual(rec["advances_ahead_of_consolidation"], 1)
        self.assertEqual(rec["max_durable_searchable_gap"], 2)
        for bad in [(2, 3, None, None), (2, 1, 2, 1), (2, 1, 1, 2)]:
            with self.assertRaises(ValueError):
                progress_summary(self.records(bad))

    def test_acknowledgement_does_not_establish_visibility(self):
        s = {
            "total_indexed": 42,
            "query_visible_doc_count": 42,
            "publication": {"complete": True},
            "backfill_state": "ready",
            "dense_replay_applied_sequence": 5,
            "dense_replay_target_sequence": 5,
        }
        self.assertTrue(dense_ready(s, 42))
        for change in [
            {"query_visible_doc_count": 41},
            {"backfill_state": "rebuilding"},
            {"dense_publish_pending": True},
            {"publication": {}},
            {"dense_replay_applied_sequence": 4},
            {"repair_degraded": True},
        ]:
            self.assertFalse(dense_ready(s | change, 42))

    def test_checkpoint_completing_during_probe_does_not_certify_progress(self):
        path = self.records(
            (5, 5, None, 0), (6, 6, None, 4), (7, 7, None, 5), (8, 8, 8, 6)
        )
        records = [json.loads(line) for line in path.read_text().splitlines()]
        for r, after, key in zip(
            records, [5, 4, 4, None], [41, 42, 42, 43], strict=True
        ):
            r.update(
                rows=50,
                text={"total_indexed": 49},
                probe={
                    "rank": 1,
                    "term": True,
                    "row": key,
                    "target_before_insert": 4,
                    "consolidated_after_read": after,
                },
            )
            r["dense"]["total_indexed"] = key
        records[-1]["phase"] = "drain"
        path.write_text("".join(json.dumps(r) + "\n" for r in records))
        result = progress_summary(path)
        self.assertEqual(result["distinct_rank_one_ahead_of_checkpoint"], 1)
        self.assertEqual(result["matched_probes"], 4)
        self.assertEqual(result["peak_backlog_rows"], {"dense": 9, "text": 1})
        self.assertEqual(result["last_insert_backlog_rows"]["dense"], 8)

    def test_serving_phases_use_scheduled_time(self):
        from vdb_scale import serving_phases

        phases = serving_phases(
            [{"i": 2, "error": "read"}, {"i": 1, "skip": True}, {"i": 0, "ms": 2300}], 1
        )
        self.assertEqual(phases["ingestion"]["skips"], 1)
        self.assertEqual(phases["ingestion"]["ms"]["max"], 2300)
        self.assertEqual(phases["drain"]["errors"], 1)

    def test_device_accounting_keeps_layers_separate(self):
        from vdb_scale import device_counters, device_difference

        self.assertEqual(device_counters(["", "  "]), {})
        first = {
            "devices": device_counters(["253:16 rbytes=16 wbytes=25 wios=2 rios=1"])
        }
        last = {
            "devices": device_counters(
                [
                    "253:16 wbytes=100 rbytes=64 rios=3 wios=4 dbytes=0",
                    "8:1 wbytes=100 rbytes=64 rios=3 wios=4",
                ]
            )
        }
        self.assertEqual(
            device_difference(first, last),
            {"253:16": {"rbytes": 48, "wbytes": 75, "rios": 2, "wios": 2}},
        )
        self.assertEqual(device_difference({}, last), {})
        with self.assertRaises(ValueError):
            device_difference(last, first)

    def test_last_due_slot_uses_the_same_lag_limit(self):
        import threading

        from vdb_scale import serving_slots, skip_reason

        stop = threading.Event()

        def wait(event, due, tick):
            if due >= 13:
                event.set()
            return event.is_set()

        def schedule(end):
            stop.clear()
            return list(serving_slots(10, stop, None, lambda: end, wait_until=wait))

        self.assertEqual(schedule(13)[-1], (5, 12.5))
        self.assertEqual(schedule(13.000054)[-1], (6, 13))
        self.assertIsNone(skip_reason(0.000054, 0))
        self.assertEqual(skip_reason(0.000054, 8), "client_limit")
        self.assertEqual(
            [skip_reason(13.65 - due, 0) for _, due in schedule(13.65)[-2:]],
            ["scheduler_late", None],
        )

    def test_skips_and_dispatch_are_attributed_without_changing_latency(self):
        from vdb_scale import serving_phases, skip_reason

        self.assertEqual(skip_reason(0.5, 1), "scheduler_late")
        self.assertEqual(skip_reason(0.3, 8), "client_limit")
        self.assertIsNone(skip_reason(0.49, 7))
        phases = serving_phases(
            [
                {"i": 0, "dispatch_ms": 300, "request_ms": 10, "ms": 310},
                {"i": 1, "skip": True, "reason": "scheduler_late"},
            ],
            1,
        )
        load = phases["ingestion"]
        self.assertEqual(load["skip_reasons"], {"scheduler_late": 1})
        self.assertEqual(load["ms"]["p95"], 310)
        self.assertEqual(load["request_ms"]["p95"], 10)
        self.assertEqual(load["dispatch_ms"]["p95"], 300)

    def test_host_port_avoids_existing_listener(self):
        import socket

        from vdb_scale import available_loopback_port

        with socket.socket() as other:
            other.bind(("127.0.0.1", 0))
            other.listen()
            port = available_loopback_port()
            self.assertNotEqual(other.getsockname()[1], port)
            self.assertGreater(port, 0)

    def test_log_scope(self):
        p = self.records()
        p.write_text(
            "other written_bytes=10\ndense checkpoint handoff generation=2 completed_wait_ns=2000000 install_ns=500000 written_bytes=14\n"
        )
        s = checkpoint_summary(p)
        self.assertEqual(s["written_bytes"], 14)
        self.assertEqual(s["publication_wait_ms"]["max"], 2)
        self.assertEqual(s["install_ms"]["max"], 0.5)

    def test_optional_experiments_are_isolated(self):
        from vdb_scale import arm_args

        self.assertEqual(arm_args("shipping"), [])
        candidate = arm_args("candidate")
        experiment = arm_args("incremental")
        self.assertEqual(candidate, experiment[: len(candidate)])
        flag = "ANTFLY_EXPERIMENT_POSTING_ROW_DELTAS=1"
        self.assertNotIn(flag, candidate)
        self.assertIn(flag, experiment)
        with self.assertRaises(ValueError):
            arm_args("typo")

    def test_checkpoint_work_is_distinct_from_publication(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            path.write_text(
                "dense checkpoint worker build_wall_ns=70000000 build_pause_ns=5000000\n"
                "dense checkpoint handoff kind=delta completed_wait_ns=3000000 "
                "install_ns=1000000 written_bytes=99\n"
                "dense checkpoint delta scan rebuild_ns=40000000\n"
            )
            rec = checkpoint_summary(path)
            self.assertEqual(rec["by_kind"]["delta"]["written_bytes"], 99)
            self.assertEqual(rec["stages_ms"]["build_wall"]["max"], 70)
            self.assertEqual(rec["stages_ms"]["rebuild"]["max"], 40)
            self.assertEqual(rec["publication_wait_ms"]["max"], 3)
            self.assertNotIn("rebase", rec["stages_ms"])

    def test_schedule_accepts_reordering_and_rejects_partial_results(self):
        from vdb_scale import serving_counts

        samples = [
            {"i": 2, "skip": True},
            {"i": 0, "ms": 20},
            {"i": 1, "error": "read"},
        ]
        self.assertEqual(
            serving_counts(samples), {"arrivals": 3, "skips": 1, "errors": 1}
        )
        with self.assertRaisesRegex(ValueError, "final scheduled arrival"):
            serving_counts(samples, 1.51)
        self.assertEqual(serving_counts(samples, 1.5)["arrivals"], 3)
        for bad in [
            samples[:2],
            [samples[1]] * 2,
            [{"i": 0, "ms": 4, "error": "read"}],
        ]:
            with self.assertRaises(ValueError):
                serving_counts(bad)

    def test_checkpoint_ratio_excludes_ambiguous_empty_and_abandoned_builds(self):
        start = "dense posting checkpoint build started generation={} sequence=9 kind=delta wal_prefix_bytes={}\n"
        end = "dense checkpoint handoff generation={} sequence=9 kind=delta completed_wait_ns=0 install_ns=0 written_bytes={}\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            path.write_text(
                start.format(1, 20)
                + start.format(2, 1)
                + start.format(2, 2)
                + end.format(1, 80)
                + end.format(2, 900)
                + start.format(3, 0)
                + end.format(3, 7)
                + start.format(4, 1000)
                + end.format(5, 8)
            )
            rec = checkpoint_summary(path)
            self.assertEqual(rec["written_bytes"], 995)
            ratio = rec["wal_comparison"]
            self.assertEqual(ratio["pairs"], 1)
            self.assertEqual(ratio["excluded_handoffs"], 3)
            self.assertEqual(ratio["segment_per_wal_byte"], 4)

    def test_streamed_oracle_preserves_ties_across_blocks(self):
        import importlib.util

        if not importlib.util.find_spec("numpy"):
            self.skipTest("requires benchmark dependencies")
        from vdb_prefix import exact

        questions = [[1, 0], [0, 1]]
        blocks = [
            ([6, 2, 3], [[1, 0], [0, 3], [2, 0]]),
            ([1, 4, 7], [[5, 0], [0, 1], [-1, 0]]),
        ]
        self.assertEqual(exact(questions, blocks, 2), [[1, 3], [2, 4]])
        with self.assertRaises(ValueError):
            exact(questions, [([1], [[0, 0]])], 1)

    def test_segment_fixture_uses_stream_order_and_exhaustive_cosine(self):
        import importlib.util
        import struct

        if not importlib.util.find_spec("numpy"):
            self.skipTest("requires benchmark dependencies")
        from vdb_prefix import segment_fixture

        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "segments.bin"
            blocks = [(range(200, 400), [[1, 0]] * 200), (range(200), [[0, 1]] * 200)]
            with self.assertRaisesRegex(ValueError, "incomplete"):
                segment_fixture(output, 400, [[0, 1]], blocks[:1])
            self.assertFalse(output.exists())
            segment_fixture(output, 400, [[0, 1]], blocks)
            payload = output.read_bytes()
            self.assertEqual(
                struct.unpack("<4sIII", payload[:16]), (b"HBC1", 400, 2, 1)
            )
            self.assertEqual(len(payload), 16 + 401 * 8 + 800)
            self.assertEqual(
                struct.unpack("<100Q", payload[-800:]), tuple(range(201, 301))
            )

    def test_mixed_document(self):
        r = row(987, "abc")
        self.assertEqual(r["_embeddings"], {"vec": "abc"})
        self.assertIn("item987", r["body"])
        self.assertEqual(r, row(987, "abc"))

    def test_full_preflight_pins_both_digests_before_container_creation(self):
        import hashlib
        from types import SimpleNamespace
        from unittest.mock import patch

        import vdb_scale
        import vdb_scale_inputs

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "antfly"
            binary.write_bytes(b"fixture")
            args = SimpleNamespace(
                output=root / "run",
                binary=binary,
                dataset=root,
                arm="shipping",
                rows=vdb_scale.N,
                snapshot=None,
                seed_only=False,
                preload=65536,
                batch=128,
            )
            with (
                patch.dict("sys.modules", {"httpx": SimpleNamespace()}),
                patch.object(vdb_scale_inputs, "stage") as stage,
                patch.object(vdb_scale, "queries", return_value=[]),
                patch.object(
                    vdb_scale, "run_cmd", side_effect=RuntimeError("stop at creation")
                ),
                self.assertRaisesRegex(RuntimeError, "stop at creation"),
            ):
                vdb_scale.run(args)
            stage.assert_called_once_with(root)
            rec = json.loads((args.output / "summary.json").read_text())
            self.assertEqual(
                rec["binary_sha256"], hashlib.sha256(b"fixture").hexdigest()
            )
            self.assertEqual(
                rec["input_manifest_sha256"],
                hashlib.sha256(vdb_scale_inputs.MANIFEST.read_bytes()).hexdigest(),
            )
            self.assertFalse(rec["complete"])
