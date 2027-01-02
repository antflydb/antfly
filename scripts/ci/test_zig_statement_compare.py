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

import importlib.util
import io
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "compare", Path(__file__).with_name("zig-statement-compare.py")
)
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)


def release_report(arm, rounds=100, *, paced=False, read_clocks=False):
    def samples(route, n):
        clocks = dict(client=[20] * n, admission=[10] * n)
        if paced:
            clocks["dispatch_delay"] = [0] * n
        if read_clocks:
            clocks["start"] = [i % 100 * 100_000_000 for i in range(n)]
            clocks["delivery"] = list(clocks["client"])
            clocks["reader"] = [
                3 if route == "forced/scan" else i // 100 for i in range(n)
            ]
            clocks["advanced"] = [i % 100 != 0 for i in range(n)]
        return clocks

    counts = {"normal/materialized_temporal": 300, "forced/scan": 100}
    clocks = {
        "admission_" + phase: dict(samples=400)
        for phase in ("elapsed", "route", "route_lookup", "route_descriptors")
    }
    metrics = dict(
        arm=arm,
        size="release",
        workload="concurrent",
        layout="skewed",
        reader_mode="mixed",
        reader_period_ns=100_000_000 if paced else 0,
        data_control_tick_ms=5,
        rows=120000,
        shards=16,
        seed_rows_by_range=[30000] + [0] * 6 + [10000, 0, 20000] + [0] * 5 + [60000],
        unique_documents=False,
        replacement_sync="full_index",
        reader_streams=[
            dict(
                reader=i,
                kind="forced" if i == 3 else "normal",
                issued=100,
                scheduled=100 if paced else None,
                missed=0 if paced else None,
            )
            for i in range(4)
        ],
        requested=rounds,
        batches=rounds,
        initial="ok",
        final=["ok", "ok"],
        sentinel=["ok", "ok"],
        sentinel_receipts=[
            dict(batch=rounds + 1, rows=1, status="committed", ack_ns=1, confirmed_ns=2)
        ],
        completed=400,
        seconds=10,
        reader_drain_seconds=0,
        receipts=[
            dict(
                batch=i,
                rows=24 if i % 2 else 120,
                status="committed",
                start_ns=i * 10_000_000_000 // rounds - 2,
                ack_ns=1,
                confirmed_ns=2,
            )
            for i in range(1, rounds + 1)
        ],
        batch_latency={
            str(rows): {"confirmed": {"p99_ms": 0.000002}} for rows in (24, 120)
        },
        writer_window=dict(materialized=300),
        replacement_overlap=dict(advanced=counts, delivered=counts),
        read_samples_ns={key: samples(key, n) for key, n in counts.items()},
        latency_by_route={key: dict(count=n) for key, n in counts.items()},
        native_phases=dict(complete=400, samples=400, milliseconds=clocks),
        admission=dict(counts={}),
        workload_verified=True,
        outcomes={"ok": 400},
        convergence_only=False,
        host_samples=11,
        host_probe_failures={},
        host_longest_gap_seconds=1,
        competing_zig_by_batch={},
        competing_antfly_by_batch={},
    )
    if read_clocks:
        # All clients finish inside the writer window. Each reader's first
        # reply arrives before the first confirmation, even at 1,200 rounds.
        overlap = {"normal/materialized_temporal": 297, "forced/scan": 99}
        metrics.update(
            writer_start_ns=0,
            writer_seconds=10.0,
            confirmed_batches_s=rounds / 10,
            replacement_overlap=dict(delivered=overlap, advanced=overlap.copy()),
        )
        metrics["writer_window"].update(
            before=0, completed=400, correct=400, drained=0, correct_reads_s=40.0
        )
        for stream in metrics["reader_streams"]:
            stream.update(
                completed=100,
                correct=100,
                drained=0,
                started_after_window=0,
                overruns=0,
                slot_overruns=0,
            )
    if paced:
        metrics["pacing_by_intent"] = {
            kind: dict(
                scheduled=n,
                issued=n,
                offered_rank=n * 99 // 100,
                on_time=n,
                offered_target_met=True,
            )
            for kind, n in (("normal", 300), ("forced", 100))
        }
        metrics["admission_by_intent"] = dict(fixed_3_to_1_p99_ms=0.00001)
    if arm == "fresh":
        parts = {}
        starts = range(0, rounds, 200)
        for route, count in counts.items():

            def progress_samples(n):
                return dict(
                    worst_gap_revisions_per_reply=dict(samples=n),
                    shard_gap_revisions=dict(samples=16 * n),
                )

            share, extra = divmod(count, len(starts))
            window_counts = [share + int(i < extra) for i in range(len(starts))]
            if read_clocks:
                # This writer confirms evenly over ten seconds. Count each
                # reader's dispatches independently of the replay algorithm.
                window_counts = [0] * len(starts)
                for ns in metrics["read_samples_ns"][route]["start"]:
                    completed = ns * rounds // 10_000_000_000
                    window_counts[completed // 200] += 1
            parts[route] = dict(
                **progress_samples(count),
                windows=[
                    dict(
                        after_confirmed=start,
                        through_batch=min(start + 200, rounds),
                        reads_advanced=4,
                        stalled_with_new_target=0,
                        **progress_samples(window_counts[i]),
                    )
                    for i, start in enumerate(starts)
                ],
            )
        metrics["revision_progress"] = dict(
            evidence="by_dispatch", populated_shards=4, by_route=parts
        )
    metrics["p99_observations"] = compare.p99_observations(metrics)
    return metrics


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name).resolve()
        self.builds = []
        self.sources = {}
        self.launches = []
        self.changed = False
        self.report = None
        self.heads = {
            compare.ROOT: "candidate",
            self.root / "base": "base",
            self.root / "release": "release",
            self.root / "disabled": compare.DISABLED_COMMIT,
        }
        self.disabled_ancestors = {"base"}
        self.dirty = None
        self.ancestors = {"base", "release", compare.DISABLED_COMMIT}

    def test_build_cleanup_keeps_each_local_cache_in_its_source_worktree(self):
        # Simulate the wrapper. Never start a compiler from the harness tests.
        for success in (True, False):
            source = self.root / str(success)
            (source / "zig").mkdir(parents=True)
            dest = self.root / f"report-{success}"
            dest.mkdir()
            paths = []

            def run(command, *, cwd, env, **kwargs):
                self.assertEqual(cwd, source / "zig")
                cache = Path(env["ZIG_LOCAL_CACHE_DIR"])
                self.assertEqual(cache.parent.parent, cwd / ".zig-cache")
                prefix = Path(command[command.index("--prefix") + 1])
                self.assertEqual(prefix.parent, cache.parent)
                paths.append(cache.parent)
                cache.mkdir()
                if success:
                    (prefix / "bin").mkdir(parents=True)
                    (prefix / "bin/antfly").write_bytes(b"server")
                return SimpleNamespace(returncode=0 if success else 1)

            with (
                patch.object(compare.subprocess, "run", run),
                patch.object(compare, "copy_binary", shutil.copy2),
            ):
                self.assertEqual(
                    compare.build_arm(source, dest, ["wrapper"], {}), success
                )
            self.assertEqual(len(paths), 1)
            self.assertFalse(paths[0].exists())
            self.assertTrue((dest / "build.log").is_file())
            self.assertEqual((dest / "antfly").is_file(), success)

    def git(self, path, *args):
        if args[0] == "status":
            dirty = path == self.dirty or (
                self.changed and self.builds and path == self.root / "disabled"
            )
            return " M dirty" if dirty else ""
        if args[0] == "diff":
            return ""
        if args == ("rev-parse", "--show-toplevel"):
            return str(path)
        if args == ("rev-parse", "HEAD"):
            return self.heads[path]
        self.assertEqual(path, compare.ROOT)
        if args[0] == "merge-base":
            if args[2] == compare.DISABLED_COMMIT:
                if self.disabled_ancestors is None:
                    raise subprocess.CalledProcessError(1, ["git", *args])
                return args[1] if args[1] in self.disabled_ancestors else "fork"
            self.assertEqual(args[2], self.heads[compare.ROOT])
            return args[1] if args[1] in self.ancestors else "fork"
        self.assertEqual(args[:2], ("rev-parse", "--verify"))
        return {
            "0e5d52801b^{commit}": "0e5d52801b" + "0" * 30,
            "refs/remotes/origin/main^{commit}": "base",
            "refs/remotes/origin/v0.3.x^{commit}": "release",
        }[args[2]]

    def build(self, source, dest, cmd, env):
        self.builds.append(dest.name)
        self.sources[dest.name] = source
        (dest / "antfly").write_bytes(dest.name.encode())
        return True

    def measure(self, cmd, *, env, **kwargs):
        self.assertEqual(Path(cmd[1]), compare.ROOT / "scripts/ci/run_e2e_case.py")
        self.assertEqual(cmd[2], "--timeout")
        self.assertEqual(cmd[4:7], [sys.executable, "-m", "pytest"])
        progress = Path(env["ANTFLY_COMPARISON_PROGRESS"])
        output = progress.parents[1]
        manifest = json.loads((output / "manifest.json").read_text())
        self.assertEqual(
            manifest["running"]["arm"], Path(env["ANTFLY_BIN"]).parent.name
        )
        self.assertEqual(
            manifest["running"]["fixture_arm"], env["ANTFLY_COMPARISON_ARM"]
        )
        self.assertEqual(output / manifest["running"]["progress"], progress)
        self.assertEqual(manifest["measurement_timeout_s"], int(cmd[3]))
        self.launches.append(env)
        if self.report:
            report = self.report(env["ANTFLY_COMPARISON_ARM"])
            Path(env["ANTFLY_COMPARISON_REPORT"]).write_text(json.dumps(report))
            return SimpleNamespace(returncode=0)
        # An excluded measurement must not invalidate the build.
        return SimpleNamespace(returncode=1)

    def invoke(self, directory, *args, expected=1, disabled="disabled"):
        output = self.root / directory
        argv = ["compare", str(self.root / "base"), str(output), *args]
        if disabled is not None:
            argv.extend(["--disabled-root", str(self.root / disabled)])
        with (
            patch.object(sys, "argv", argv),
            patch.multiple(
                compare,
                git=self.git,
                build_arm=self.build,
                copy_binary=shutil.copy2,
                host_sample=lambda: dict(zig_processes=0, load=[0, 0, 0]),
                platform=SimpleNamespace(platform=lambda: "os", node=lambda: "node"),
                subprocess=SimpleNamespace(
                    check_output=lambda *a, **k: "version",
                    run=self.measure,
                    STDOUT=-2,
                    CalledProcessError=subprocess.CalledProcessError,
                ),
            ),
            patch.object(
                shutil, "disk_usage", return_value=SimpleNamespace(free=40 << 30)
            ),
            redirect_stderr(io.StringIO()),
            redirect_stdout(io.StringIO()) as message,
        ):
            self.assertEqual(compare.main(), expected)
            self.message = message.getvalue()
        return json.loads((output / "manifest.json").read_text())

    def test_native_main_uses_two_distinct_native_builds_and_mirrored_trials(self):
        # Native comparisons must also work without the historical checkout.
        del self.heads[self.root / "disabled"]
        self.ancestors.remove(compare.DISABLED_COMMIT)
        self.disabled_ancestors = None

        def report(profile):
            result = release_report(profile)
            # A measured control can miss the candidate budget.
            if Path(self.launches[-1]["ANTFLY_BIN"]).parent.name == "main":
                result["read_samples_ns"]["forced/scan"]["client"] = [201_000_000] * 100
                result["p99_observations"] = compare.p99_observations(result)
            return result

        self.report = report
        args = ("--native-main", "--size", "release")
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            first = self.invoke("native", *args, disabled=None, expected=0)
            repeat = self.invoke(
                "repeated",
                *args,
                "--reuse",
                str(self.root / "native"),
                disabled=None,
                expected=0,
            )
        self.assertEqual(self.builds, ["main", "fresh"])
        self.assertEqual(
            self.sources, {"main": self.root / "base", "fresh": compare.ROOT}
        )
        self.assertEqual(first["binaries"], repeat["binaries"])
        self.assertIsNone(first["disabled_commit"])
        self.assertIsNone(first["disabled_merge_base"])
        self.assertEqual(first["upstream"], "base")
        self.assertTrue(first["build_verified"])
        self.assertTrue(first["complete"])
        self.assertFalse(first["missing_comparisons"])
        self.assertEqual(
            [r["arm"] for r in first["runs"]], ["main", "fresh", "fresh", "main"]
        )
        self.assertEqual(len(self.launches), 8)
        for run in first["runs"]:
            self.assertEqual(run["fixture_arm"], "fresh")
            self.assertEqual(run["metrics"]["arm"], "fresh")
            self.assertEqual(run["commit"], self.heads[self.sources[run["arm"]]])
            self.assertEqual(run["issued_p99"], run["metrics"]["p99_observations"])
            self.assertEqual(
                run["unmet_targets"], ["exact"] if run["arm"] == "main" else []
            )
            command = first["binaries"][run["arm"]]["build"]
            for flag in (
                "-Dstrip=true",
                "-j1",
                "--release=fast",
                "-Dlocal-inference=false",
                "-Dstatement-terminal-trace=false",
            ):
                self.assertIn(flag, command)

    def test_native_main_rechecks_tracking_ref_with_clean_detached_checkouts(self):
        self.report = lambda arm: release_report(arm, rounds=1200, paced=True)
        for trials, actual in ((0, "moved"), (1, "moved"), (4, "moved"), (4, None)):
            self.builds.clear()
            self.launches.clear()

            def tracking_ref(ref):
                self.assertEqual(ref, "origin/main")
                if not self.builds or len(self.launches) < trials:
                    return "base"
                if actual is None:
                    raise subprocess.CalledProcessError(128, ["git", "rev-parse"])
                return actual

            with (
                self.subTest(trials=trials, actual=actual),
                patch.object(compare, "remote_commit", tracking_ref),
            ):
                result = self.invoke(
                    f"tracking-{trials}-{actual}",
                    "--native-main",
                    "--size",
                    "release",
                    "--reader-period-ms",
                    "100",
                    disabled=None,
                )
                self.assertFalse(result["complete"])
                self.assertEqual(result["base_commit"], "base")
                self.assertEqual(len(self.launches), trials)
                self.assertEqual(len(result["runs"]), trials)
                self.assertEqual(
                    result["baseline_mismatch"],
                    dict(
                        ref="origin/main",
                        expected="base",
                        actual=actual,
                        index=trials - 1 if trials else 0,
                        phase="after" if trials else "before",
                    ),
                )

    def test_engineering_misses_are_visible_below_strict_release_limits(self):
        metrics = release_report("fresh", paced=True)
        normal = metrics["read_samples_ns"]["normal/materialized_temporal"]
        exact = metrics["read_samples_ns"]["forced/scan"]
        for clocks, wall in ((normal, 100_000_000), (exact, 200_000_000)):
            n = len(clocks["client"])
            clocks.update(client=[wall - 1] * n, admission=[74_999_999] * n)
        for receipt in metrics["receipts"]:
            receipt["confirmed_ns"] = 349_999_999
        metrics["p99_observations"] = compare.p99_observations(metrics)
        self.assertEqual(
            compare.unmet_targets(metrics),
            ["acquisition", "materialized", "confirmed_commit"],
        )
        before = json.dumps(metrics)
        result = compare.release_assessment(metrics)
        self.assertEqual(result["unmet_targets"], [])
        self.assertTrue(all(result["workload_checks"].values()))
        self.assertEqual(before, json.dumps(metrics))

        normal.update(client=[100_000_000] * 300, admission=[75_000_000] * 300)
        exact.update(client=[200_000_000] * 100)
        for receipt in metrics["receipts"]:
            receipt["confirmed_ns"] += 1
        result = compare.release_assessment(metrics)
        self.assertEqual(result["unmet_targets"], list(compare.RELEASE_MS))
        self.assertFalse(result["workload_checks"]["offered_deadlines"])
        self.assertFalse(result["workload_checks"]["paced_mix_acquisition"])
        self.assertFalse(result["workload_checks"]["normal_including_fallbacks"])

    def test_release_deadlines_replay_original_start_and_completion_pairs(self):
        metrics = release_report("fresh", paced=True)
        normal = metrics["read_samples_ns"]["normal/materialized_temporal"]
        normal["client"][:4] = [61_000_000] * 4
        normal["dispatch_delay"][4:8] = [39_000_000] * 4
        # Each request meets 100 ms, although four miss the 50 ms objective.
        metrics["pacing_by_intent"]["normal"].update(
            on_time=296, offered_target_met=False
        )
        self.assertTrue(compare.release_window_ok(metrics, 100_000_000))
        self.assertTrue(
            compare.release_assessment(metrics)["workload_checks"]["offered_deadlines"]
        )
        normal["dispatch_delay"][:4] = [39_000_000] * 4
        result = compare.release_assessment(metrics)
        self.assertFalse(result["workload_checks"]["offered_deadlines"])
        self.assertEqual(result["pacing_by_intent"]["normal"]["on_time"], 296)
        self.assertEqual(result["unmet_targets"], [])
        normal["dispatch_delay"].pop()
        self.assertFalse(
            compare.release_assessment(metrics)["workload_checks"]["offered_deadlines"]
        )

    def test_release_series_never_pools_repeats_or_skips_a_contaminated_candidate(self):
        missing = dict(
            client="release_window",
            admission="release_window",
            reader="release_window",
            advanced="replacement_overlap",
        )

        def report(profile):
            result = release_report(profile, paced=True, read_clocks=True)
            normal = result["read_samples_ns"]["normal/materialized_temporal"]
            normal.update(
                client=[80_000_000] * 300,
                delivery=[70_000_000] * 300,
                admission=[60_000_000] * 300,
            )
            result["admission_by_intent"]["fixed_3_to_1_p99_ms"] = 60
            result["pacing_by_intent"]["normal"].update(
                on_time=0, offered_target_met=False
            )
            if len(self.launches) == 3:
                if failure == "overlap":
                    result["competing_zig_by_batch"] = {"522": 1}
                if failure == "tail":
                    # Miss the strict limit without overlapping the next slot.
                    normal["client"][:4] = [100_000_000] * 4
                if failure == "timeout":
                    result["admission"]["counts"]["read_index_timeout"] = 1
                if failure == "start":
                    for route in result["read_samples_ns"].values():
                        del route["start"]
            if len(self.launches) == 4 and failure == "delivery":
                for route in result["read_samples_ns"].values():
                    del route["delivery"]
            result["p99_observations"] = compare.p99_observations(result)
            if len(self.launches) == 3 and failure in missing:
                del normal[failure]
            return result

        self.report = report
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            for failure in (
                "clean",
                "overlap",
                "tail",
                "timeout",
                "start",
                "delivery",
                *missing,
            ):
                self.launches.clear()
                result = self.invoke(
                    failure,
                    "--native-main",
                    "--size",
                    "release",
                    "--release-series",
                    "--reader-period-ms",
                    "100",
                    disabled=None,
                    expected=int(failure != "clean"),
                )
                self.assertEqual(
                    result["order"], ["main", "fresh", "fresh", "main", "fresh", "main"]
                )
                self.assertEqual(result["three_clean_candidates"], failure == "clean")
                self.assertEqual(len(result["runs"]), 6)
                rejected = result["runs"][2]
                if failure in missing:
                    self.assertEqual(
                        rejected["workload_mismatches"],
                        [missing[failure]],
                    )
                    self.assertFalse(rejected["issued_p99"])
                    self.assertNotIn("release", rejected)
                if failure == "tail":
                    self.assertEqual(
                        rejected["release"]["unmet_targets"], ["materialized"]
                    )
                self.assertEqual(result["performance_review"], "pending")
                self.assertEqual(
                    result["runs"][1]["unmet_targets"], ["acquisition", "materialized"]
                )
                self.assertFalse(result["runs"][1]["release"]["unmet_targets"])
                self.assertEqual(
                    result["runs"][1]["release"]["pacing_by_intent"]["normal"][
                        "on_time"
                    ],
                    300,
                )

    def test_release_series_reuses_main_and_replays_all_six_dispatch_windows(self):
        args = ("--native-main", "--size", "release")
        self.invoke("stage", *args, "--build-main-only", disabled=None, expected=0)
        self.report = lambda arm: release_report(
            arm, rounds=1200, paced=True, read_clocks=True
        )
        series = self.invoke(
            "series",
            *args,
            "--reuse-main",
            str(self.root / "stage"),
            "--release-series",
            "--reader-period-ms",
            "100",
            disabled=None,
            expected=0,
        )
        self.assertEqual(self.builds, ["main", "fresh"])
        self.assertEqual(series["optimize"], "fast")
        self.assertTrue(series["complete"])
        self.assertTrue(series["three_clean_candidates"])
        self.assertEqual(len(series["runs"]), 6)
        for run in series["runs"]:
            self.assertEqual(len(run["metrics"]["receipts"]), 1200)
            self.assertEqual(run["issued_p99"], run["metrics"]["p99_observations"])

        report = series["runs"][1]["metrics"]
        windows = report["revision_progress"]["by_route"]["forced/scan"]["windows"]
        # The dispatch exactly at confirmation 600 belongs to window four.
        # Moving one sample back preserves every route and shard total.
        for i, delta in ((2, 1), (3, -1)):
            windows[i]["worst_gap_revisions_per_reply"]["samples"] += delta
            windows[i]["shard_gap_revisions"]["samples"] += 16 * delta
        self.assertEqual(
            compare.workload_mismatches(series, "fresh", report), ["revision_progress"]
        )

    def test_release_reader_concurrency_includes_validation_and_all_normal_routes(self):
        report = release_report("fresh", paced=True, read_clocks=True)
        period = report["reader_period_ns"]
        raw = report["read_samples_ns"]

        def valid():
            return compare.release_window_ok(report, period, require_read_clocks=True)

        # HTTP delivery is immediate, but the only forced reader is still
        # validating when the next slot starts. The 200 ms target still holds.
        forced = raw["forced/scan"]
        forced["client"][0] = 150_000_000
        report["reader_streams"][3].update(overruns=1, slot_overruns=1)
        self.assertFalse(valid())
        forced["start"][1] += 50_000_000
        forced["dispatch_delay"][1] = 50_000_000
        self.assertTrue(valid())

        # Move one normal read to a fallback route. The other two readers
        # can use the next slot immediately, but neither can use it twice.
        normal = raw["normal/materialized_temporal"]
        fallback = raw["normal/scan_stale_temporal_index"] = {
            key: [values.pop(0)] for key, values in normal.items()
        }
        fallback["client"][0] = period + 100
        report["reader_streams"][0].update(overruns=1, slot_overruns=1)
        report["pacing_by_intent"]["normal"]["on_time"] -= 1
        for delay, expected in ((0, False), (99, False), (100, True)):
            normal["start"][0] = period + delay
            normal["dispatch_delay"][0] = delay
            self.assertEqual(valid(), expected)

    def test_release_cannot_redistribute_missed_slots_between_normal_readers(self):
        report = release_report("fresh", paced=True, read_clocks=True)
        normal = report["read_samples_ns"]["normal/materialized_temporal"]
        streams = report["reader_streams"]

        def valid():
            return compare.release_window_ok(
                report, report["reader_period_ns"], require_read_clocks=True
            )

        # Swapping two dispatches keeps every reader's total but assigns
        # duplicate slots to two readers. Aggregate concurrency is unchanged.
        normal["reader"][0], normal["reader"][101] = 1, 0
        self.assertFalse(valid())
        normal["reader"][0], normal["reader"][101] = 0, 1
        self.assertTrue(valid())

        # Only reader zero was validating at both the 100 and 200 ms ticks.
        # It cannot furnish rank 99, even though the normal population can.
        normal["client"][0] = 250_000_000
        for values in normal.values():
            del values[1:3]
        report["pacing_by_intent"]["normal"].update(issued=298, on_time=297)
        streams[0].update(
            issued=98, missed=2, completed=98, correct=98, overruns=1, slot_overruns=1
        )
        self.assertTrue(valid())
        self.assertFalse(compare.offered_p99_observable(report))
        for stream in streams[:2]:
            stream.update(issued=99, missed=1, completed=99, correct=99)
        self.assertTrue(compare.offered_p99_observable(report))
        self.assertFalse(valid())

    def test_release_series_replays_writer_counts_and_each_route_overlap(self):
        report = release_report("fresh", rounds=1200, paced=True, read_clocks=True)
        manifest = dict(report, reader_period_ms=100, release_series=True)

        def issues():
            return compare.workload_mismatches(manifest, "main", report)

        self.assertEqual(issues(), [])
        window = report["writer_window"]
        for field in window:
            with (
                self.subTest(field=field),
                patch.dict(window, {field: window[field] + 1}),
            ):
                self.assertEqual(issues(), ["writer_window"])
        for field in ("writer_start_ns", "writer_seconds", "confirmed_batches_s"):
            with (
                self.subTest(field=field),
                patch.dict(report, {field: report[field] + 1}),
            ):
                self.assertEqual(issues(), ["writer_window"])
        for route, samples in report["read_samples_ns"].items():
            for counts in report["replacement_overlap"].values():
                with self.subTest(route=route), patch.dict(counts):
                    del counts[route]
                    self.assertEqual(issues(), ["replacement_overlap"])
            # Valid clock pairs alone do not prove advancement on either
            # required route. Even a matching zero count cannot qualify it.
            advanced = report["replacement_overlap"]["advanced"]
            with (
                patch.dict(advanced),
                patch.dict(samples, advanced=[False] * len(samples["start"])),
            ):
                del advanced[route]
                self.assertEqual(issues(), ["replacement_overlap"])
            for bad in (
                [],
                None,
                [1] * len(samples["start"]),
                [True] + samples["advanced"][:-1],
            ):
                with patch.dict(samples, advanced=bad):
                    self.assertEqual(issues(), ["replacement_overlap"])

    def test_release_writer_and_delivery_use_their_own_boundaries(self):
        report = release_report("fresh", rounds=1200, paced=True, read_clocks=True)
        manifest = dict(report, reader_period_ms=100, release_series=True)
        raw = report["read_samples_ns"]
        normal = raw["normal/materialized_temporal"]
        forced = raw["forced/scan"]
        # Validation exactly at writer start counts. Delivery exactly at
        # the first confirmation does not prove concurrent replacements.
        report["receipts"][0]["start_ns"] = 20
        forced["delivery"][0] = forced["client"][0] = 22
        normal["delivery"][0] = normal["client"][0] = 19
        # The last normal response and validation touch the final receipt.
        # It drains without extending the clock or contributing overlap.
        normal["delivery"][-1] = normal["client"][-1] = 100_000_000
        report["reader_streams"][2].update(completed=99, correct=99, drained=1)
        report["pacing_by_intent"]["normal"]["on_time"] -= 1
        elapsed = 10_000_000_000 - 20
        report.update(
            writer_start_ns=20,
            writer_seconds=elapsed / 1e9,
            confirmed_batches_s=1200 * 1e9 / elapsed,
        )
        report["writer_window"].update(
            before=1,
            completed=398,
            correct=398,
            materialized=298,
            drained=1,
            correct_reads_s=398 * 1e9 / elapsed,
        )
        for counts in report["replacement_overlap"].values():
            counts["normal/materialized_temporal"] -= 1
        self.assertEqual(compare.workload_mismatches(manifest, "fresh", report), [])
        normal["delivery"][-1] -= 1
        self.assertEqual(
            compare.workload_mismatches(manifest, "fresh", report),
            ["replacement_overlap"],
        )

    def test_release_read_clocks_preserve_dispatch_and_drain_boundaries(self):
        report = release_report("fresh", paced=True, read_clocks=True)
        period = report["reader_period_ns"]
        forced = report["read_samples_ns"]["forced/scan"]

        def valid():
            return compare.release_window_ok(report, period, require_read_clocks=True)

        self.assertTrue(valid())
        for field, bad in (
            ("reader", (-1, True, 0, 2, 4, 3.0)),
            ("start", (-1, True, 0, 99 * period + 1)),
            ("admission", (True, 0, 21)),
            ("delivery", (None, 9, 21)),
            ("client", (None, True, 0, 19)),
            ("dispatch_delay", (None, False, 1, period)),
        ):
            original = forced[field].pop()
            self.assertFalse(valid())
            for value in bad:
                with self.subTest(field=field, value=value):
                    forced[field].append(value)
                    self.assertFalse(valid())
                    forced[field].pop()
            forced[field].append(original)

        # Finishing exactly on the boundary needs no extra drain time.
        forced["client"][-1] = period
        stream = report["reader_streams"][3]
        stream.update(completed=99, correct=99, drained=1)
        self.assertTrue(valid())
        forced["client"][-1] += 1
        stream.update(overruns=1, slot_overruns=1)
        self.assertFalse(valid())
        report.update(host_samples=12, seconds=10.000000001, reader_drain_seconds=1e-9)
        self.assertTrue(valid())
        report.update(seconds=10.000000002, reader_drain_seconds=2e-9)
        self.assertFalse(valid())

        # A request can start one nanosecond before the receipt, but not
        # exactly at the receipt, even when both finishes fit the drain.
        report.update(seconds=10.000000020, reader_drain_seconds=20e-9)
        forced["start"][-1] = 100 * period - 1
        forced["dispatch_delay"][-1] = period - 1
        forced["client"][-1] = 21
        stream.update(overruns=0)
        self.assertTrue(valid())
        forced["start"][-1] = 100 * period
        forced["dispatch_delay"][-1] = 0
        forced["client"][-1] = 20
        self.assertFalse(valid())

    def test_release_series_rejects_an_incompatible_control(self):
        args = ("--release-series", "--size", "release", "--reader-period-ms", "100")
        for options in (
            (),
            ("--layout", "balanced"),
            ("--data-control-tick-ms", "100"),
            ("--unique-documents",),
            ("--reader-period-ms", "0"),
        ):
            with self.subTest(options=options), self.assertRaises(SystemExit):
                self.invoke(
                    "invalid",
                    *args,
                    *options,
                    *(["--native-main"] if options else []),
                    disabled=None if options else "disabled",
                )
        self.assertEqual(self.launches, [])

    def test_main_can_build_in_its_own_slot_before_the_candidate_is_ready(self):
        args = ("--native-main", "--size", "release")
        out = str(self.root / "stage")
        staged = self.invoke(
            "stage", *args, "--build-main-only", disabled=None, expected=0
        )
        self.assertEqual(self.builds, ["main"])
        self.assertTrue(staged["main_staged"])
        for field in ("complete", "build_verified", "qualification", "runs"):
            self.assertFalse(staged[field])
        self.assertFalse(self.launches)
        self.heads[compare.ROOT] = "qualified_candidate"
        with self.assertRaises(SystemExit):
            self.invoke("incomplete", *args, "--reuse", out, disabled=None)
        self.report = release_report
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            pair = self.invoke(
                "paired", *args, "--reuse-main", out, disabled=None, expected=0
            )
        self.assertEqual(self.builds, ["main", "fresh"])
        self.assertEqual(pair["binaries"]["main"], staged["binaries"]["main"])
        self.assertEqual(pair["binaries"]["fresh"]["commit"], "qualified_candidate")
        self.assertEqual(
            [run["arm"] for run in pair["runs"]], ["main", "fresh", "fresh", "main"]
        )
        self.assertTrue(pair["build_verified"])
        self.assertTrue(pair["complete"])

    def test_main_staging_checks_source_host_flags_and_binary_before_candidate(self):
        args = ("--native-main", "--optimized")
        out = self.root / "stage"
        stage = self.invoke(
            "stage", *args, "--build-main-only", disabled=None, expected=0
        )
        artifact = stage["binaries"]["main"]
        for obj, key, replacement in (
            (stage, "host_id", "another"),
            (stage, "main_staged", False),
            (stage, "base_commit", "another"),
            (artifact, "commit", "another"),
            (artifact, "build", ["zig", "build"]),
            (artifact, "sha256", "different"),
        ):
            with self.subTest(key=key), patch.dict(obj, {key: replacement}):
                (out / "manifest.json").write_text(json.dumps(stage))
                with self.assertRaises(SystemExit):
                    self.invoke(key, *args, "--reuse-main", str(out), disabled=None)
        (out / "manifest.json").write_text(json.dumps(stage))
        (out / "main" / "antfly").write_bytes(b"changed")
        with self.assertRaises(SystemExit):
            self.invoke("tampered", *args, "--reuse-main", str(out), disabled=None)
        with self.assertRaises(SystemExit):
            self.invoke("historic", "--build-main-only")
        self.assertEqual(self.builds, ["main"])
        self.assertFalse(self.launches)

    def test_native_reuse_rejects_a_server_built_with_local_inference(self):
        self.report = release_report
        args = ("--native-main", "--size", "release")
        prior = self.root / "previous"
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            result = self.invoke("previous", *args, disabled=None, expected=0)
            for arm in ("main", "fresh"):
                flags = result["binaries"][arm]["build"]
                index = flags.index("-Dlocal-inference=false")
                flags.pop(index)
                (prior / "manifest.json").write_text(json.dumps(result))
                with self.subTest(arm=arm), self.assertRaises(SystemExit):
                    self.invoke(arm, *args, "--reuse", str(prior), disabled=None)
                flags.insert(index, "-Dlocal-inference=false")
        self.assertEqual(len(self.launches), 4)

    def test_native_trials_ignore_unrequested_test_runners_and_data_paths(self):
        self.report = release_report
        overrides = {
            "PYTEST_ADDOPTS": "--count=3 -n auto",
            "PYTEST_PLUGINS": "rerunfailures",
            "PYTHONPATH": "other-worktree/zig/scripts",
            "ANTFLY_STATEFUL_URL": "http://localhost:12341",
        }
        with (
            patch.dict(compare.SIZES, release=(120000, 16, 100)),
            patch.dict(compare.os.environ, overrides),
        ):
            self.invoke(
                "isolated-env",
                "--native-main",
                "--size",
                "release",
                disabled=None,
                expected=0,
            )
        self.assertEqual(len(self.launches), 4)
        for env in self.launches:
            self.assertFalse(overrides.keys() & env.keys())

    def test_native_main_rejects_incompatible_controls_and_duplicate_binaries(self):
        for disabled, args in (
            ("disabled", ()),
            (None, ("--base-ref", "origin/v0.3.x")),
            (None, ("--base-ref", "0e5d52801b")),
            (None, ("--release-line", "release")),
        ):
            with self.subTest(args=args), self.assertRaises(SystemExit):
                self.invoke("bad", "--native-main", *args, disabled=disabled)
        for candidate in ("base", "unrelated"):
            self.heads[compare.ROOT] = candidate
            self.ancestors.discard("base")
            with self.subTest(candidate=candidate), self.assertRaises(SystemExit):
                self.invoke("bad", "--native-main", disabled=None)
        self.assertFalse(self.builds)
        self.heads[compare.ROOT] = "candidate"
        self.ancestors.add("base")

        def duplicate(source, dest, cmd, env):
            (dest / "antfly").write_bytes(b"same")
            return True

        self.build = duplicate
        result = self.invoke("duplicate", "--native-main", disabled=None)
        self.assertFalse(result["build_verified"])
        self.assertFalse(self.launches)

    def test_native_main_requires_native_proof_on_every_control_repeat(self):
        for issue in ("legacy", "progress", "clock", "timeout", "overlap", "probe"):
            self.launches.clear()

            def report(profile):
                result = release_report(profile)
                if len(self.launches) == 4:
                    if issue == "legacy":
                        result["arm"] = "upstream"
                    elif issue == "progress":
                        del result["revision_progress"]
                    elif issue == "clock":
                        del result["native_phases"]["milliseconds"][
                            "admission_route_lookup"
                        ]
                    elif issue == "timeout":
                        result["admission"]["counts"]["apply_timeout"] = 1
                    elif issue == "probe":
                        result["host_probe_failures"] = {"missing_fixture": 1}
                    else:
                        result["competing_zig_by_batch"] = {"42": 1}
                return result

            self.report = report
            with (
                self.subTest(issue=issue),
                patch.dict(compare.SIZES, release=(120000, 16, 100)),
            ):
                result = self.invoke(
                    issue, "--native-main", "--size", "release", disabled=None
                )
                self.assertIn("acquisition", result["missing_comparisons"]["main"])
                self.assertNotIn("acquisition", result["runs"][-1]["issued_p99"])
                self.assertTrue(result["comparison_coverage"]["fresh"]["covered"])

    def test_native_main_missed_offers_keep_issued_timings_only(self):
        def report(profile):
            result = release_report(profile, paced=True)
            if len(self.launches) == 1:
                # Two additional slots elapsed during the final replacement.
                result["receipts"][-1]["start_ns"] += 200_000_000
                result.update(seconds=10.2, host_samples=12)
                for stream in result["reader_streams"]:
                    stream.update(scheduled=102, missed=2)
                for kind, readers in (("normal", 3), ("forced", 1)):
                    scheduled = readers * 102
                    result["pacing_by_intent"][kind].update(
                        scheduled=scheduled,
                        offered_rank=(99 * scheduled + 99) // 100,
                        offered_target_met=None,
                    )
            return result

        self.report = report
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            result = self.invoke(
                "paced",
                "--native-main",
                "--size",
                "release",
                "--reader-period-ms",
                "100",
                disabled=None,
            )
        first = result["runs"][0]
        self.assertTrue(result["measured_all_arms"])
        self.assertFalse(first["offered_p99_observable"])
        self.assertEqual(first["issued_p99"], first["metrics"]["p99_observations"])
        self.assertFalse(result["comparison_coverage"]["main"]["covered"])
        self.assertFalse(result["complete"])

    def test_historical_control_only_for_diagnostics(self):
        revision = "0e5d52801b" + "0" * 30
        self.heads[self.root / "base"] = revision
        self.ancestors.add(revision)
        self.disabled_ancestors.add(revision)
        result = self.invoke("historical", "--base-ref", revision[:10])
        self.assertEqual(result["base_commit"], revision)
        self.assertEqual(self.builds, ["upstream", "off", "fresh"])
        with self.assertRaises(SystemExit):
            self.invoke("release", "--size", "release", "--base-ref", revision[:10])
        self.disabled_ancestors.clear()
        with self.assertRaises(SystemExit):
            self.invoke("unrelated", "--base-ref", revision[:10])

    def test_native_candidate_and_historical_control_have_separate_sources(self):
        self.report = release_report
        with (
            patch.dict(compare.SIZES, release=(120000, 16, 100)),
            patch.dict(compare.os.environ, ANTFLY_STATEMENT_PHASES="1"),
        ):
            result = self.invoke("ordered", "--size", "release", expected=0)
        self.assertEqual(
            self.sources,
            {
                "upstream": self.root / "base",
                "off": self.root / "disabled",
                "fresh": compare.ROOT,
            },
        )
        self.assertEqual(self.builds, list(compare.ARMS))
        self.assertEqual(result["disabled_commit"], compare.DISABLED_COMMIT)
        self.assertEqual(result["disabled_merge_base"], "base")
        self.assertIsNone(result["disabled_caveat"])
        self.assertEqual(
            [r["arm"] for r in result["runs"]], self.builds + self.builds[::-1]
        )
        expected = {
            "upstream": [],
            "off": [
                "-Dstatement-timeline=off",
                "-Dstatement-terminal-trace=false",
                "-Dstatement-ordered-apply=true",
            ],
            "fresh": ["-Dstatement-terminal-trace=false"],
        }
        for arm, artifact in result["binaries"].items():
            self.assertEqual(artifact["commit"], self.heads[self.sources[arm]])
            command = artifact["build"]
            self.assertNotIn("-Dlocal-inference=false", command)
            for flag in ("-Dstrip=true", "-j1", "--release=fast"):
                self.assertIn(flag, command)
            self.assertEqual(
                [flag for flag in command if flag.startswith("-Dstatement-")],
                expected[arm],
            )
        for run, env in zip(result["runs"], self.launches):
            self.assertEqual(run["commit"], self.heads[self.sources[run["arm"]]])
            self.assertEqual(run["arm"], env["ANTFLY_COMPARISON_ARM"])
            self.assertNotIn("ANTFLY_STATEMENT_PHASES", env)

    def test_disabled_control_requires_separate_clean_pinned_main_checkout(self):
        for root in (None, "base", compare.ROOT, "release"):
            with self.subTest(root=root), self.assertRaises(SystemExit):
                self.invoke("invalid", disabled=root)
        self.dirty = self.root / "disabled"
        with self.assertRaises(SystemExit):
            self.invoke("invalid")
        self.dirty = None
        self.heads[compare.ROOT] = compare.DISABLED_COMMIT
        with self.assertRaises(SystemExit):
            self.invoke("invalid")
        self.heads[compare.ROOT] = "candidate"
        for revision in ("base", compare.DISABLED_COMMIT):
            self.ancestors.remove(revision)
            with self.subTest(revision=revision), self.assertRaises(SystemExit):
                self.invoke("invalid")
            self.ancestors.add(revision)
        self.disabled_ancestors = None
        with self.assertRaises(SystemExit):
            self.invoke("invalid")
        self.assertFalse(self.builds)
        self.assertFalse((self.root / "invalid").exists())

    def test_main_can_advance_after_the_pinned_disabled_revision(self):
        self.disabled_ancestors.clear()
        self.report = release_report
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            result = self.invoke("advanced", "--size", "release", expected=0)
        self.assertEqual(result["disabled_merge_base"], "fork")
        self.assertIn("intervening upstream changes", result["disabled_caveat"])
        self.assertIn(result["disabled_caveat"], self.message)
        self.assertTrue(result["build_verified"])
        self.assertTrue(result["complete"])
        self.assertEqual(self.builds, list(compare.ARMS))

    def test_release_baseline_uses_v03_and_historical_control(self):
        self.heads[self.root / "base"] = "release"
        self.ancestors.remove("base")
        self.ancestors.remove(compare.DISABLED_COMMIT)
        self.report = release_report
        args = ("--size", "release", "--base-ref", "origin/v0.3.x")
        prior = self.root / "backport"
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            result = self.invoke("backport", *args, expected=0)
            reused = self.invoke("repeat", *args, "--reuse", str(prior), expected=0)
        self.assertEqual(reused["binaries"], result["binaries"])
        self.assertEqual(result["base_ref"], "origin/v0.3.x")
        self.assertEqual(result["base_arm"], "v03")
        self.assertEqual(result["base_commit"], "release")
        self.assertEqual(result["release_line"], "release")
        self.assertIsNone(result["upstream"])
        self.assertIsNone(result["disabled_merge_base"])
        self.assertTrue(result["enforce_targets"])
        self.assertTrue(result["build_verified"])
        self.assertEqual(self.builds, ["v03", "off", "fresh"])
        self.assertEqual(
            [run["arm"] for run in result["runs"]], self.builds + self.builds[::-1]
        )
        self.assertNotIn("upstream", result["comparison_coverage"])
        self.assertFalse(result["missing_comparisons"])
        # Reusing a mislabeled build must fail even with the same commit and arms.
        result["base_ref"] = "origin/main"
        (prior / "manifest.json").write_text(json.dumps(result))
        with self.assertRaises(SystemExit):
            self.invoke("wrong-profile", *args, "--reuse", str(prior))
        self.assertEqual(len(self.launches), 12)

    def test_main_upgrade_keeps_v03_as_an_additional_control(self):
        self.ancestors.remove("release")
        result = self.invoke("upgrade", "--release-line", str(self.root / "release"))
        self.assertEqual(result["base_ref"], "origin/main")
        self.assertEqual(result["base_arm"], "upstream")
        self.assertEqual(result["base_commit"], "base")
        self.assertEqual(result["upstream"], "base")
        self.assertEqual(result["release_line"], "release")
        self.assertEqual(self.builds, ["v03", "upstream", "off", "fresh"])

    def test_rejects_untrusted_duplicate_dirty_or_unrelated_controls(self):
        def reject(*args):
            with self.assertRaises(SystemExit) as error:
                self.invoke("rejected", "--size", "release", *args)
            self.assertEqual(error.exception.code, 2)
            self.assertFalse((self.root / "rejected").exists())

        for ref in ("HEAD", "base", "origin/v0.3.x~1", "origin/other"):
            with self.subTest(ref=ref):
                reject("--base-ref", ref)
        release = ("--base-ref", "origin/v0.3.x")
        reject(*release)  # Main checkout supplied for a release baseline.
        self.heads[self.root / "base"] = "release"
        reject()  # A release checkout does not change the default.
        reject(*release, "--release-line", str(self.root / "release"))
        for dirty in (self.root / "base", compare.ROOT):
            self.dirty = dirty
            reject(*release)
        self.dirty = None
        self.ancestors.remove("release")
        reject(*release)
        self.ancestors.add("release")
        self.heads[compare.ROOT] = "release"
        reject(*release)
        self.assertFalse(self.builds)

    def test_timeout_retains_progress_without_qualifying_even_a_finished_report(self):
        self.report = lambda arm: release_report(arm)
        measure = self.measure

        def stalled(cmd, *, env, **kwargs):
            result = measure(cmd, env=env, **kwargs)
            self.assertEqual(cmd[3], "37")
            if len(self.launches) == 1:
                Path(env["ANTFLY_COMPARISON_REPORT"]).write_text('{"incomplete":')
                phase, count = "workload", 42
            elif len(self.launches) == 2:
                phase, count = "teardown", 100
            else:
                return result
            Path(env["ANTFLY_COMPARISON_PROGRESS"]).write_text(
                json.dumps(dict(phase=phase, confirmed_batches=count))
            )
            return SimpleNamespace(returncode=124)

        self.measure = stalled
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            result = self.invoke(
                "stalled", "--size", "release", "--measurement-timeout-s", "37"
            )
        self.assertNotIn("running", result)
        self.assertTrue(result["build_verified"])
        self.assertFalse(result["complete"])
        self.assertFalse(result["measured_all_arms"])
        self.assertEqual(len(self.launches), 6)
        for run, count in zip(result["runs"], (42, 100)):
            self.assertEqual(run["timing_exclusions"], ["measurement_timeout"])
            self.assertEqual(run["last_progress"]["confirmed_batches"], count)
            self.assertNotIn("metrics", run)
            self.assertFalse(result["comparison_coverage"][run["arm"]]["covered"])
        self.assertTrue(result["comparison_coverage"]["fresh"]["covered"])

    def test_interrupted_measurement_stops_before_launching_another_server(self):
        measure = self.measure

        def interrupt(cmd, **kwargs):
            measure(cmd, **kwargs)
            return SimpleNamespace(returncode=130)

        self.measure = interrupt
        result = self.invoke("interrupted")
        self.assertEqual(len(self.launches), 1)
        self.assertFalse(result["complete"])
        self.assertEqual(result["runs"][0]["last_progress"]["phase"], "pytest_setup")
        self.assertEqual(
            result["runs"][0]["timing_exclusions"], ["measurement_interrupted"]
        )

    def test_changed_binary_invalidates_build_and_excludes_affected_timing(self):
        # The test runner stands in for an unrelated install during measurement.
        for when in ("before", "after"):
            with self.subTest(when=when):
                self.launches.clear()

                def replace(arm):
                    binary = Path(self.launches[-1]["ANTFLY_BIN"])
                    if when == "after":
                        binary.write_bytes(b"unexpected")
                    else:
                        # The next arm can disappear after its original build.
                        (binary.parents[1] / "off" / "antfly").unlink()
                    return release_report(arm)

                self.report = replace
                result = self.invoke(when, "--size", "release")
                self.assertFalse(result["build_verified"])
                self.assertFalse(result["complete"])
                self.assertEqual(result["artifact_mismatch"]["phase"], when)
                self.assertEqual(len(self.launches), 1)
                self.assertEqual(len(result["runs"]), int(when == "before"))

    def test_reuse_keeps_rejected_timing_out_of_next_cell(self):
        first = self.invoke("first", "--size", "release")
        self.assertFalse(first["complete"])
        self.assertTrue(first["build_verified"])
        self.assertEqual(len(self.launches), 6)
        self.launches.clear()
        second = self.invoke(
            "second",
            "--size",
            "release",
            "--reuse",
            str(self.root / "first"),
            "--layout",
            "balanced",
            "--reader-period-ms",
            "100",
            "--data-control-tick-ms",
            "100",
        )
        self.assertEqual(second["binaries"], first["binaries"])
        self.assertEqual(self.builds, list(compare.ARMS))
        self.assertEqual(len(self.launches), 6)
        for env in self.launches:
            self.assertEqual(env["ANTFLY_READER_PERIOD_MS"], "100")
            self.assertEqual(env["ANTFLY_COMPARISON_LAYOUT"], "balanced")
            self.assertEqual(env["ANTFLY_E2E_DATA_CONTROL_TICK_MS"], "100")
            self.assertEqual(
                Path(env["ANTFLY_BIN"]).parent.parent, self.root / "second"
            )

    def test_release_rejects_wrong_sources_platform_or_artifacts(self):
        prior = self.invoke("first", "--size", "release")
        sources = {arm: (root, self.heads[root]) for arm, root in self.sources.items()}
        self.assertTrue(compare.exact_build(prior, prior, sources))
        changes = dict(
            candidate="other",
            built_candidate="old",
            build_verified=False,
            base_ref="origin/v0.3.x",
            base_arm="v03",
            base_commit="old",
            upstream="old",
            disabled_commit="old",
            disabled_merge_base="wrong-fork",
            release_line="other",
            host_id="other",
            host="linux",
            cpu=0,
            zig="different",
            optimize="debug",
            binaries={},
        )
        for field, value in changes.items():
            with self.subTest(field=field):
                wrong = dict(prior, **{field: value})
                self.assertFalse(compare.exact_build(wrong, prior, sources))

        first = self.root / "first"
        reuse = ("--size", "release", "--reuse", str(first))
        (first / "fresh/antfly").write_bytes(b"other")
        with self.assertRaises(SystemExit):
            self.invoke("changed", *reuse)
        (first / "fresh/antfly").write_bytes(b"fresh")
        prior["binaries"]["off"]["commit"] = "candidate"
        self.assertFalse(compare.exact_build(prior, prior, sources))
        (first / "manifest.json").write_text(json.dumps(prior))
        with self.assertRaises(SystemExit):
            self.invoke("wrong-off", *reuse)
        prior["binaries"]["off"]["commit"] = compare.DISABLED_COMMIT
        prior["binaries"]["off"]["build"].remove("-Dstrip=true")
        (first / "manifest.json").write_text(json.dumps(prior))
        with self.assertRaises(SystemExit):
            self.invoke("flags", *reuse)
        self.assertEqual(len(self.launches), 6)

    def test_dirty_build_and_legacy_diagnostic_cannot_certify_release(self):
        self.changed = True
        failed = self.invoke("dirty", "--size", "release")
        self.assertFalse(failed["build_verified"])
        self.assertFalse(self.launches)
        self.changed = False
        old = self.root / "dirty"
        del failed["build_verified"]
        (old / "manifest.json").write_text(json.dumps(failed))
        rerun = self.invoke("diagnostic", "--optimized", "--reuse", str(old))
        self.assertFalse(rerun["build_verified"])
        with self.assertRaises(SystemExit):
            self.invoke(
                "release", "--size", "release", "--reuse", str(self.root / "diagnostic")
            )
        self.assertEqual(self.builds, list(compare.ARMS))
        self.assertEqual(len(self.launches), 3)

    def test_one_mislabeled_repeat_invalidates_the_comparison(self):
        def report(arm):
            metrics = release_report(arm)
            if len(self.launches) == 12:
                metrics["layout"] = "balanced"
            return metrics

        self.report = report
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            first = self.invoke("ok", "--size", "release", expected=0)
            self.assertTrue(first["complete"])
            self.assertIn(str(release_report("fresh")["batch_latency"]), self.message)
            bad = self.invoke(
                "bad", "--size", "release", "--reuse", str(self.root / "ok")
            )
        self.assertFalse(bad["measured_all_arms"])
        self.assertEqual(bad["runs"][-1]["workload_mismatches"], ["layout"])
        self.assertEqual(bad["comparison_coverage"]["upstream"]["covered"], [])
        self.assertIn("upstream", bad["missing_comparisons"])

    def test_fresh_release_requires_exact_per_window_read_coverage(self):
        for failure in ("stall", "count", "range", "missing", "partial"):
            with self.subTest(failure=failure):
                report = release_report("fresh", rounds=1200)
                self.assertTrue(compare.release_progress_ok(report, 16, 1200))
                routes = report["revision_progress"]["by_route"]
                windows = routes["forced/scan"]["windows"]
                if failure == "stall":
                    windows[2]["reads_advanced"] = 1
                elif failure == "count":
                    windows[3]["shard_gap_revisions"]["samples"] -= 1
                elif failure == "range":
                    windows[4]["after_confirmed"] = 0
                elif failure == "missing":
                    del routes["normal/materialized_temporal"]
                else:
                    windows.pop()
                self.assertFalse(compare.release_progress_ok(report, 16, 1200))

    def test_release_rejects_shortened_schedule_and_unmonitored_drain(self):
        def report(arm):
            metrics = release_report(arm, paced=True)
            if len(self.launches) == 7:
                # The control omitted the last 100 offers from all its counters.
                metrics["receipts"][-1]["start_ns"] += 10_000_000_000
                metrics.update(seconds=20, host_samples=21)
            return metrics

        self.report = report
        args = ("--size", "release", "--reader-period-ms", "100")
        with patch.dict(compare.SIZES, release=(120000, 16, 100)):
            self.invoke("control", *args, expected=0)
            bad = self.invoke("short", *args)
        self.assertEqual(bad["runs"][0]["workload_mismatches"], ["release_window"])
        self.assertFalse(bad["comparison_coverage"]["upstream"]["covered"])

        metrics = release_report("fresh", paced=True)
        metrics.update(seconds=11, reader_drain_seconds=1)
        self.assertFalse(compare.release_window_ok(metrics, 100_000_000))
        metrics["host_samples"] += 1
        self.assertTrue(compare.release_window_ok(metrics, 100_000_000))
        metrics["pacing_by_intent"]["forced"]["on_time"] = 98
        self.assertFalse(compare.release_window_ok(metrics, 100_000_000))
        metrics["pacing_by_intent"]["forced"]["on_time"] = 99
        self.assertFalse(compare.release_window_ok(metrics, 100_000_000))
        metrics["read_samples_ns"]["forced/scan"]["client"][0] = 200_000_000
        self.assertTrue(compare.release_window_ok(metrics, 100_000_000))
        metrics["read_samples_ns"]["forced/scan"]["client"][:2] = [200_000_000] * 2
        self.assertFalse(compare.release_window_ok(metrics, 100_000_000))

    def test_paced_evidence_pairs_each_request_with_its_dispatch_delay(self):
        report = release_report("fresh", paced=True)
        normal = report["read_samples_ns"]["normal/materialized_temporal"]
        # All 300 requests meet their service target but four miss the slot.
        normal["client"] = [10_000_000] * 300
        normal["dispatch_delay"][:4] = [45_000_000] * 4
        period = report["reader_period_ns"]
        self.assertFalse(compare.release_window_ok(report, period))
        report["pacing_by_intent"]["normal"].update(
            on_time=296, offered_target_met=False
        )
        self.assertTrue(compare.release_window_ok(report, period))
        for bad in (-1, None, True, period):
            normal["dispatch_delay"][0] = bad
            self.assertFalse(compare.release_window_ok(report, period))
        normal["dispatch_delay"].pop(0)
        self.assertFalse(compare.release_window_ok(report, period))
        del normal["dispatch_delay"]
        self.assertFalse(compare.release_window_ok(report, period))

    def test_paced_evidence_replays_the_fixed_mix_from_nanoseconds(self):
        report = release_report("fresh", paced=True)
        period = report["reader_period_ns"]
        report["read_samples_ns"]["forced/scan"]["admission"][-5:] = [17] * 5
        self.assertFalse(compare.release_window_ok(report, period))
        report["admission_by_intent"]["fixed_3_to_1_p99_ms"] = 17 / 1e6
        self.assertTrue(compare.release_window_ok(report, period))

    def test_admission_must_fit_its_own_buffered_http_time(self):
        report = release_report("fresh")

        def qualified():
            return compare.p99_observations(report)["acquisition"]["below_target"]

        self.assertTrue(qualified())  # Legacy reports have no delivery clocks.
        raw = report["read_samples_ns"]
        for samples in raw.values():
            samples["delivery"] = list(samples["client"])
        self.assertTrue(qualified())
        forced = raw["forced/scan"]
        for invalid in (9, None, 21, True):
            forced["delivery"][0] = invalid
            self.assertIsNone(qualified())
        forced["delivery"][0] = 10
        self.assertTrue(qualified())
        forced["delivery"].pop()
        self.assertIsNone(qualified())
        del forced["delivery"]
        self.assertIsNone(qualified())

    def test_release_requires_matching_seed_layout_on_all_arms(self):
        for arm in compare.ARMS:
            metrics = release_report(arm, rounds=1200)
            request = dict(metrics, reader_period_ms=0)
            metrics["seed_rows_by_range"] = [7500] * 16
            self.assertIn(
                "seed_rows_by_range", compare.workload_mismatches(request, arm, metrics)
            )

    def test_release_replays_the_last_changed_row_before_crediting_coverage(self):
        metrics = release_report("fresh", rounds=1200)
        receipt = metrics["sentinel_receipts"][0]
        request = dict(metrics, reader_period_ms=0)
        run = dict(arm="fresh", exit_code=0, compiler_overlap=False, metrics=metrics)
        self.assertTrue(compare.covered_metrics(run))
        for change in (
            dict(initial="failed"),
            dict(final=["ok"]),
            dict(sentinel=[dict(batch=1201, status=400)]),
            dict(sentinel_receipts=[]),
            dict(sentinel_receipts=[receipt, receipt]),
            dict(sentinel_receipts=[None]),
            *(
                dict(sentinel_receipts=[dict(receipt, **invalid)])
                for invalid in (
                    dict(rows=True),
                    dict(batch=1200),
                    dict(status="aborted"),
                    dict(ack_ns=0),
                    dict(confirmed_ns=None),
                    dict(confirmed_ns=0),
                )
            ),
        ):
            with self.subTest(change=change):
                bad = dict(metrics, **change)
                self.assertIn(
                    "read_probes", compare.workload_mismatches(request, "fresh", bad)
                )
                self.assertEqual(compare.covered_metrics(dict(run, metrics=bad)), set())
        receipt["status"] = "committed_pending"
        self.assertTrue(compare.covered_metrics(run))

    def test_workload_provenance_checks_each_replacement_and_reader(self):
        report = release_report("fresh", rounds=1200, paced=True)
        request = dict(report, reader_period_ms=100)
        check = compare.workload_mismatches
        self.assertEqual(check(request, "fresh", report), [])
        for key in (
            "arm",
            "size",
            "layout",
            "unique_documents",
            "reader_period_ns",
            "data_control_tick_ms",
            "replacement_sync",
            "reader_mode",
            "requested",
            "workload",
            "rows",
            "shards",
        ):
            with self.subTest(key=key):
                self.assertEqual(
                    check(request, "fresh", dict(report, **{key: None})), [key]
                )
        report["receipts"][-1]["rows"] = 24
        self.assertEqual(check(request, "fresh", report), ["receipt_rows"])
        report["reader_streams"][-1]["kind"] = "normal"
        self.assertIn("reader_streams", check(request, "fresh", report))
