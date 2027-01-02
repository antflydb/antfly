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

import argparse
import copy
import hashlib
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import passage_retained_pressure as pressure
from passage_retained_report import (
    admission_burst,
    comparison,
    filter_crossover,
    verified_latency,
    verified_layout,
    verified_warm_profile,
)


def fixture():
    history = pressure.PageHistory()
    samples = []
    for i, (name, mask) in enumerate(
        [
            ("start", 0),
            ("open", 0),
            ("idle", 0),
            ("pass1", 3),
            ("pass1", 1),
            ("pass2", 3),
            ("pass2", 2),
        ]
    ):
        samples.append(
            dict(
                phase=name,
                completed=1 + (i - 3) % 2 if i > 2 else 0,
                observer_s=0.05,
                db_anon=12,
                memory_io=dict(
                    anon=15,
                    file=32,
                    rios=i,
                    rbytes=4096 * i,
                    wios=0,
                    wbytes=0,
                    pgmajfault=i,
                    workingset_refault_file=i,
                ),
                groups={
                    k: history.observe(k, 2, mask) for k in pressure.KINDS.values()
                },
            )
        )
    q = dict(
        elapsed_ns=1500000,
        matched=True,
        leaves=100,
        reranked=21,
        leaf_ns=200,
        metadata_ns=101,
        artifact_ns=130,
        projection_ns=82,
        io=dict(reads=1, bytes=4096, writes=0, written=0),
    )
    rows = [pressure.summarize([q, q]) | {"digest": "private-order"} for _ in range(2)]
    return dict(
        stamp="private-inventory",
        open_ns=142000,
        passed=True,
        exit_code=0,
        page_size=4096,
        stride=1,
        idle_s=10,
        samples=samples,
        passes=rows,
    )


class RetainedPressureTest(unittest.TestCase):
    def test_peer_open_requires_overlap_and_exact_inventory(self):
        peer = dict(
            shards=128, open_ns=5000, validated_before_pass=1, validated_during_pass=127
        )
        pressure.validate_peer(peer)
        for bad in (
            {"shards": 127},
            {"validated_during_pass": 0},
            {"validated_before_pass": False},
            {"unexpected": 1},
            {"open_ns": -1},
        ):
            with self.assertRaises(ValueError):
                pressure.validate_peer(peer | bad)
        with self.assertRaisesRegex(ValueError, "separate device accounting"):
            comparison([dict(peer_open=peer)])
        with tempfile.TemporaryDirectory() as directory:
            mount = pathlib.Path(directory).resolve()
            a, b = mount / "a", mount / "b"
            a.mkdir()
            b.mkdir()
            vectors = b / "source-vectors"
            vectors.mkdir()
            (vectors / "CURRENT").write_bytes(b"x")
            for suffix in pressure.KINDS:
                ((vectors if suffix == ".afvb" else b) / ("test" + suffix)).write_bytes(
                    b"data"
                )
            peer_path, blocks, stamp = pressure.peer_inventory(a, mount, b)
            self.assertEqual(peer_path, b.resolve())
            self.assertEqual(len(blocks), 1)
            (vectors / "CURRENT").write_bytes(b"y")
            self.assertNotEqual(stamp, pressure.peer_inventory(a, mount, b)[2])
            link = mount / "link"
            link.symlink_to(b, target_is_directory=True)
            for unsafe in (a, mount, mount.parent, link):
                with self.assertRaises(ValueError):
                    pressure.peer_inventory(a, mount, unsafe)

    def test_warm_repeats_pool_requests_excluding_first_pass(self):
        self.assertEqual(pressure.warm_repeats([]), {})
        for bad in (0, True, -1, 1.25):
            with self.assertRaisesRegex(ValueError, "repeat duration"):
                pressure.warm_repeats([bad])
        # One slow request in 20 brings the pooled p95 below both the
        # slower pass p95 and the mean of the two p95s.
        result = pressure.warm_repeats([13_000_000] * 19 + [50_000_000])
        stats = result["repeat_latency"]
        self.assertEqual(stats["under_50_ms"], 19)
        self.assertEqual(stats["latency_ms"]["95"], 13.0)
        self.assertEqual(stats["latency_ms"]["99"], 50.0)
        original = fixture()
        self.assertNotIn("repeat_latency", comparison([original])[0])
        trial = original | pressure.warm_repeats([1_500_000] * 2)
        self.assertEqual(comparison([trial])[0]["repeat_latency"]["requests"], 2)
        for key, bad in (("requests", 4), ("under_50_ms", 1), ("id", "private")):
            record = copy.deepcopy(trial)
            record["repeat_latency"][key] = bad
            with self.assertRaisesRegex(ValueError, "repeat"):
                comparison([record])
        for bad in (None, True, float("nan"), 1.7):
            record = copy.deepcopy(trial)
            record["repeat_latency"]["latency_ms"]["95"] = bad
            with self.assertRaisesRegex(ValueError, "repeat"):
                comparison([record])

    def test_backing_validates_provenance_and_teardown(self):
        memory = [{"completed": i, "live": 50, "directory": 3} for i in (0, 20, 40)]
        rows = [
            {
                "domain": "owner",
                "phase": phase,
                "completed": completed,
                "anon": 100,
                "live": live,
                "slab_bytes": 8 if live else 0,
                "directory": 3 if live else 0,
            }
            for phase, completed, live in [
                ("opened", 0, 50),
                ("searched", 20, 50),
                ("searched", 40, 50),
                ("db_closed", 40, 9),
                ("cache_closed", 40, 1),
                ("closed", 40, 0),
            ]
        ]
        pressure.validate_backing("owner", rows, memory, 20, 2, True)
        for invalid in [
            rows[:-1],
            rows[:1] + rows[2:],
            rows[:-1] + [rows[-1] | {"private": "forbidden"}],
            rows[:-1] + [rows[-1] | {"slab_bytes": 1}],
            rows[:-1] + [rows[-1] | {"live": 1}],
            rows[:-1] + [rows[-1] | {"directory": 1}],
            [r | {"slab_bytes": 0} for r in rows],
            [r | {"domain": "control"} for r in rows],
            [r | {"completed": True} for r in rows],
            [rows[0] | {"live": 12}] + rows[1:],
        ]:
            with self.assertRaises(ValueError):
                pressure.validate_backing("owner", invalid, memory, 20, 2, True)
        with self.assertRaisesRegex(ValueError, "inconsistent backing instrumentation"):
            comparison([fixture(), fixture() | {"domain": "owner"}])

    def test_pressure_bands_respect_passes_and_fold_short_tails(self):
        def observation(phase, position):
            return {
                "domain": "control",
                "phase": phase,
                "completed": position,
                "anon": 100,
                "slab_bytes": 0,
                "live": None,
                "directory": 0,
            }

        def measurement(position):
            return {
                "completed": position,
                "charged": position,
                "lsm": None,
                "maps": None,
                "hbc": None,
                "postings": 0,
                "directory": 0,
                "workspace": 0,
                "live": None,
                "small": None,
                "medium": None,
                "large": None,
                "origins": None,
                "unclassified": None,
            }

        for n, sizes in [(9, []), (55, [55]), (68, [48, 20])]:
            row = fixture()
            row.update(stride=6, domain="control")
            row["samples"] = row["samples"][:3]
            memory = row["memory"] = []
            backing = row["backing"] = []

            memory.append(measurement(0))
            backing.append(observation("opened", 0))
            for i, p in enumerate(row["passes"]):
                p["requests"] = n
                for start in range(0, n, 6):
                    j = min(start + 6, n)
                    mark = i * n + j
                    memory.append(measurement(mark))
                    event = copy.deepcopy(row["samples"][2])
                    event.update(phase=f"pass{i + 1}", completed=j, db_anon=mark)
                    event["memory_io"].update(
                        rios=mark + 2, workingset_refault_file=mark + 2
                    )
                    row["samples"].append(event)
                backing.append(observation("searched", (i + 1) * n))
            for phase in ("db_closed", "cache_closed", "closed"):
                backing.append(observation(phase, 2 * n))
            result = comparison([row])[0]
            for i, p in enumerate(result["passes"]):
                bands = p["pressure_bands"]
                for k in ("requests", "reads", "file_refaults"):
                    self.assertEqual([b[k] for b in bands], sizes)
                if sizes:
                    for k in ("charged", "anonymous_bytes"):
                        self.assertEqual(bands[-1][k], (i + 1) * n)

    def test_layout_assignment_must_match_across_arms(self):
        a = fixture()
        for p in a["passes"]:
            p["layout"] = {}
        with self.assertRaisesRegex(ValueError, "different tree"):
            comparison([a | {"layout_digest": "one"}, a | {"layout_digest": "two"}])

    def test_do_not_compare_position_profile_against_uninstrumented_receipts(self):
        partial = fixture()
        partial["passes"][0]["by_position"] = {}
        with self.assertRaisesRegex(ValueError, "inconsistent position sampling"):
            comparison([fixture(), partial])

    def test_reverse_keeps_query_checks_in_canonical_order(self):
        digests = [hashlib.sha256(bytes([i])).digest() for i in range(23)]
        expected = hashlib.sha256(b"".join(digests)).hexdigest()
        self.assertEqual(pressure.ordered_digest(digests, False), expected)
        self.assertEqual(pressure.ordered_digest(digests[::-1], True), expected)
        self.assertNotEqual(pressure.ordered_digest(digests, True), expected)
        with tempfile.TemporaryDirectory() as root:
            plan = pathlib.Path(root) / "plan"
            layout = pathlib.Path(root) / "layout"
            source = list(range(47))
            plan.write_text(json.dumps(source))
            layout.write_text(
                json.dumps(
                    {
                        "plan_sha256": hashlib.sha256(plan.read_bytes()).hexdigest(),
                        "copies": [2, 2, 3, 3] * 11 + [2, 2, 3],
                    }
                )
            )
            args = argparse.Namespace(
                plan=plan, layout=layout, reverse=True, queries=23, pair_order=None
            )

            def check(_, path, copies):
                self.assertEqual(json.loads(path.read_text()), source[44::-2])
                self.assertEqual(copies, ([2, 3] * 11 + [2])[::-1])
                return path

            with mock.patch.dict(
                pressure.os.environ, ANTFLY_BENCH_RETAINED_STAGE_IO="1"
            ):
                with mock.patch.object(pressure, "run_probe", side_effect=check):
                    transient = pressure.measure(args)
                self.assertFalse(transient.exists())
                self.assertEqual(json.loads(plan.read_text()), source)
                args.layout = None
                with self.assertRaises(ValueError):
                    pressure.measure(args)

    def test_layout_bound_to_the_actual_subsample(self):
        with tempfile.TemporaryDirectory() as root:
            plan = pathlib.Path(root) / "plan"
            manifest = pathlib.Path(root) / "layout"
            plan.write_text(json.dumps([{}] * 40))
            manifest.write_text(
                json.dumps(
                    {
                        "plan_sha256": hashlib.sha256(plan.read_bytes()).hexdigest(),
                        "copies": [2, 2, 3, 2] * 10,
                    }
                )
            )
            self.assertEqual(
                pressure.selected_layout(plan.read_bytes(), manifest, 20)[1],
                [2, 3] * 10,
            )
            with self.assertRaises(ValueError):
                pressure.selected_layout(plan.read_bytes(), manifest, 10)
            plan.write_text(json.dumps([{"changed": True}] * 40))
            with self.assertRaises(ValueError):
                pressure.selected_layout(plan.read_bytes(), manifest, 20)

    def test_swap_filters_keeps_vector_order_and_results(self):
        with tempfile.TemporaryDirectory() as root:
            plan = pathlib.Path(root) / "plan"
            layout = pathlib.Path(root) / "layout"
            # Different first occurrence order, duplicate three-copy scope,
            # and one unmatched vector. Only ten questions can be paired.
            source = [
                {"vector": [i] * 768, "filter": str(c), "eligible": [str(c)]}
                for c, indices in ((3, range(11)), (2, reversed(range(10))), (3, [1]))
                for i in indices
            ]
            plan.write_text(json.dumps(source))
            layout.write_text(
                json.dumps(
                    {
                        "plan_sha256": hashlib.sha256(plan.read_bytes()).hexdigest(),
                        "copies": [int(q["filter"]) for q in source],
                    }
                )
            )
            args = argparse.Namespace(
                plan=plan, layout=layout, reverse=False, queries=len(source)
            )

            def check(opts, path, copies):
                selected = json.loads(path.read_text())
                self.assertEqual(
                    [q["vector"][0] for q in selected], [i // 2 for i in range(20)]
                )
                self.assertEqual([int(q["filter"]) for q in selected], copies)
                self.assertEqual(opts.queries, 20)
                digests = [
                    hashlib.sha256(json.dumps(q).encode()).digest() for q in selected
                ]
                return (
                    path,
                    copies,
                    opts.pair_digest,
                    pressure.ordered_digest(digests, False, opts.pair_order),
                )

            with (
                mock.patch.dict(
                    pressure.os.environ, ANTFLY_BENCH_RETAINED_STAGE_IO="1"
                ),
                mock.patch.object(pressure, "run_probe", side_effect=check),
            ):
                args.pair_order = "two-first"
                a = pressure.measure(args)
                args.pair_order = "three-first"
                b = pressure.measure(args)
                self.assertEqual(a[1], [2, 3] * 10)
                self.assertEqual(b[1], [3, 2] * 10)
                self.assertEqual(a[2:], b[2:])
                self.assertFalse(a[0].exists() or b[0].exists())
                self.assertEqual(json.loads(plan.read_text()), source)
                self.assertEqual(args.queries, len(source))
                args.reverse = True
                with self.assertRaises(ValueError):
                    pressure.measure(args)
            with self.assertRaisesRegex(ValueError, "insufficient shared"):
                pressure.filter_pairs(source[:11], [3] * 11)
            with self.assertRaisesRegex(ValueError, "indistinguishable"):
                pressure.filter_pairs(source[:1] * 2, [2, 3])

    def test_crossover_requires_the_same_work_and_resource_limits(self):
        def probe(order, labels):
            result = fixture()
            result.update(
                pair_order=order,
                pair_digest="a" * 64,
                pair_environment="b" * 64,
                layout_digest=hashlib.sha256(bytes(labels * 10)).hexdigest(),
                reversed_plan=False,
                cold=True,
                iops=6000,
                cache_mib=0,
                domain=None,
                stride=10,
            )
            for sample in result["samples"]:
                sample["completed"] *= 10
            row = self.layout_row()
            for sample in result["passes"]:
                sample.update(
                    pressure.location_profile([row] * 20, labels * 10),
                    requests=20,
                    stage_io=pressure.stage_totals([row] * 20),
                    io={k: v * 20 for k, v in row["io"].items()},
                )
            return result

        a = probe("two-first", [2, 3])
        b = probe("three-first", [3, 2])
        reports = filter_crossover(a, b)
        self.assertEqual(reports[1]["passes"][0]["layout"]["triple"]["requests"], 10)
        self.assertNotIn("private", json.dumps(reports))
        self.assertNotIn(a["pair_digest"], json.dumps(reports))
        with self.assertRaises(ValueError):
            comparison([a, b])
        for key, value in (
            ("pair_digest", "c" * 64),
            ("pair_environment", "d" * 64),
            ("layout_digest", a["layout_digest"]),
            ("pair_order", "two-first"),
            ("iops", 300),
            ("cold", False),
            ("stamp", "other"),
        ):
            with self.assertRaises(ValueError):
                filter_crossover(a, b | {key: value})
        b["passes"][1]["digest"] = "changed"
        with self.assertRaises(ValueError):
            filter_crossover(a, b)

    def layout_row(self):
        stages = {
            k: {"reads": 0, "bytes": 0, "spans": 0} for k in pressure.DEVICE_STAGES
        }
        stages["mapping"] = {"reads": 2, "bytes": 8192, "spans": 1}
        row = {
            "elapsed_ns": 1_000_000_000,
            "stage_io": stages,
            "io": {"reads": 2, "bytes": 8192, "writes": 0, "written": 0},
            "private": "private-query",
            "leaves": 105,
            "reranked": 102,
            "ordinal": {
                "positions": 512,
                "hits": 256,
                "ranges": 256,
                "windows": 512,
                "resolution_ns": 100,
                "hbc_ns": 200,
                "leaf_lookup_ns": 50,
                "rerank_ns": 50,
            },
        }
        return row

    def test_warm_costs_keep_cpu_and_nested_times_separate(self):
        raw = self.layout_row()
        self.assertEqual(pressure.warm_profile([raw]), {})
        warm = dict.fromkeys(pressure.WARM_TIMERS + pressure.WARM_COUNTERS, 0)
        warm.update(thread_cpu_ns=40_000_000, filter_ns=6_000_000)
        row = raw | {
            "warm": warm,
            "elapsed_ns": 48_000_000,
            "leaf_ns": 12_000_000,
            "projection_ns": 120_000,
        }
        slow = row | {"elapsed_ns": 200_000_000}
        result = pressure.warm_profile([row] * 387 + [slow] * 21)["warm"]
        self.assertEqual(result["under_50_ms"], 387)
        self.assertEqual(result["thread_cpu_ms"]["95"], 40)
        self.assertEqual(result["slowest"]["mean_ms"]["elapsed"], 200)
        self.assertEqual(result["slowest"]["mean_ms"]["filter"], 6)
        self.assertEqual(result["slowest"]["mean_ms"]["resolution"], 0.0001)
        self.assertEqual(result["remainder"]["requests"], 387)
        self.assertEqual(result["all"]["reads"], 816)
        self.assertNotIn("private", str(result))
        sample = dict(requests=408, io=dict(reads=816), warm=result)
        self.assertEqual(verified_warm_profile(sample), {"warm": result})
        self.assertEqual(verified_warm_profile({}), {})
        for field in ("predicate_hits", "predicate_lookups"):
            with self.assertRaisesRegex(ValueError, "warm"):
                pressure.warm_profile([row | {"warm": warm | {field: 1}}])
            bad = copy.deepcopy(sample)
            bad["warm"]["all"]["mean_counts"][field] = 1
            with self.assertRaisesRegex(ValueError, "warm"):
                verified_warm_profile(bad)
        for change in ({"private": "bad"}, {"reads": 0}, {"requests": 1}):
            bad = copy.deepcopy(sample)
            bad["warm"]["slowest"].update(change)
            with self.assertRaisesRegex(ValueError, "warm"):
                verified_warm_profile(bad)
        for bad_value in (True, -1, float("nan"), "bad"):
            bad = copy.deepcopy(sample)
            bad["warm"]["all"]["mean_ms"]["elapsed"] = bad_value
            with self.assertRaisesRegex(ValueError, "warm"):
                verified_warm_profile(bad)
        for invalid in (None, {}, warm | {"thread_cpu_ns": 0}, warm | {"id": 1}):
            with self.assertRaisesRegex(ValueError, "invalid warm profile"):
                pressure.warm_profile([row, row | {"warm": invalid}])

    def test_turnover_separates_new_returning_and_evicted_posting_pages(self):
        state = pressure.PageHistory()
        state.observe("posting", 4, 0b0101)
        bucket = dict(
            lookups=2,
            selected_calls=0,
            selected_bytes=0,
            charged_bytes=4096,
            major_faults=1,
        )
        row = self.layout_row() | {
            "routing": dict(
                calls=1,
                reads=1,
                bytes=4096,
                major_faults=1,
                elapsed_ns=75,
                advised_bytes=8192,
            ),
            "acquisition": dict(
                rows=500,
                cached=1,
                elapsed_ns=100,
                faulting=1,
                faulting_ns=50,
                longest_ns=50,
            ),
            "lookup_stats": {"singleton": bucket, "multi": dict.fromkeys(bucket, 0)},
        }
        with mock.patch.object(
            pressure, "file_pages", side_effect=[(4, 0b0110), (4, 0b0011)]
        ):
            first = pressure.turnover_counts(row, [], state)
            again = pressure.turnover_counts(row, [], state)
        self.assertEqual((first["new"], first["returned"], first["evicted"]), (1, 0, 1))
        self.assertEqual((again["new"], again["returned"], again["evicted"]), (0, 1, 1))
        self.assertEqual(first["charged_bytes"], 4096)
        self.assertEqual(first["major_faults"], 1)
        self.assertEqual(first["routing_advised_bytes"], 8192)
        self.assertEqual(first["routing_elapsed_ns"], 75)
        self.assertEqual(first["over_without_routing_ns"], 1)
        slow = row | {"routing": row["routing"] | {"elapsed_ns": 300_000_000}}
        with mock.patch.object(pressure, "file_pages", return_value=(4, 0b0011)):
            self.assertEqual(
                pressure.turnover_counts(slow, [], state)["over_without_routing_ns"], 0
            )
        for bad in (
            {"routing_calls": 0},
            {"routing_elapsed_ns": row["elapsed_ns"]},
            {"faulting": 2},
            {"id": "private"},
            {"cached": 3},
            {"lookup_ns": 49},
            {"new": True},
            {"returned": -1},
        ):
            with self.assertRaises(ValueError):
                pressure.validate_turnover(again | bad)

        rows = [row | {"turnover": group} for group in (first, again)] * 204
        profile = pressure.location_profile(rows, [2, 3] * 204)
        profile.update(
            requests=408,
            stage_io=pressure.stage_totals(rows),
            **pressure.turnover_totals(rows),
        )
        self.assertEqual(
            verified_layout(profile)["triple"]["turnover"]["returned"], 204
        )
        self.assertEqual(verified_layout(profile)["pair"]["turnover"]["returned"], 0)
        self.assertEqual(
            verified_layout(profile)["pair"]["turnover"]["routing_reads"], 204
        )
        self.assertEqual(
            verified_latency(profile)["slowest"]["turnover"]["lookups"], 42
        )
        self.assertNotIn("private-query", json.dumps(profile))
        for bad in ({"returned": 0}, {"private": "identifier"}):
            changed = copy.deepcopy(profile)
            changed["layout"]["triple"]["turnover"].update(bad)
            with self.assertRaises(ValueError):
                verified_layout(changed)
        with self.assertRaises(ValueError):
            pressure.turnover_totals([row, rows[1]])
        old = fixture()
        partial = copy.deepcopy(old)
        partial["passes"][0]["turnover"] = first
        with self.assertRaisesRegex(
            ValueError, "inconsistent posting turnover sampling"
        ):
            comparison([partial, old])

    def test_tail_attribution_uses_the_same_requests_for_all_stages(self):
        row = self.layout_row()
        rows = [row | {"elapsed_ns": 1_000} for _ in range(408)]
        for i in range(0, 408, 20):
            rows[i] = row
        # Tie for the last slot. The earlier request must win.
        rows[-1] = row | {"reranked": 9_999}
        profile = pressure.location_profile(rows, [2, 3] * 204)
        profile.update(requests=len(rows), stage_io=pressure.stage_totals(rows))
        tail = verified_latency(profile)
        self.assertNotIn("private-query", json.dumps(tail))
        self.assertEqual(tail["slowest"]["requests"], 21)
        self.assertEqual(tail["slowest"]["reranked"], 21 * 102)
        self.assertEqual(tail["slowest"]["stage_io"]["mapping"]["reads"], 42)
        self.assertEqual(tail["remainder"]["over_795_ms"], 1)
        self.assertEqual(rows[-1]["reranked"], 9_999)
        self.assertNotIn(
            "by_latency", pressure.location_profile(rows[:180], [2, 3] * 90)
        )
        for wrong in ({"requests": 20}, {"private": "id"}, {"over_795_ms": 0}):
            bad = copy.deepcopy(profile)
            bad["by_latency"]["slowest"].update(wrong)
            with self.assertRaises(ValueError):
                verified_latency(bad)
        profile["by_latency"]["remainder"]["stage_io"]["mapping"]["reads"] += 1
        with self.assertRaises(ValueError):
            verified_latency(profile)
        probe = fixture()
        self.assertIsNone(verified_latency(probe["passes"][0]))
        probe["passes"][0]["by_latency"] = {}
        with self.assertRaisesRegex(ValueError, "inconsistent latency sampling"):
            comparison([probe])

    def test_layout_attributes_ordinal_and_device_work_without_query_data(self):
        row = self.layout_row()
        rows = [row] * 20
        sample = {
            "requests": 20,
            "stage_io": pressure.stage_totals(rows),
            "layout": pressure.layout_totals(rows, [2, 3] * 10),
        }
        self.assertNotIn("private-query", json.dumps(verified_layout(sample)))
        self.assertEqual(sample["layout"]["triple"]["hits"], 2560)
        self.assertEqual(sample["layout"]["triple"]["leaves"], 1050)
        self.assertEqual(sample["layout"]["pair"]["reranked"], 1020)
        self.assertNotIn("by_position", pressure.location_profile(rows, [2, 3] * 10))
        short_rows = [row | {"elapsed_ns": 1000} for row in rows * 2]
        snapshot = pressure.location_profile(short_rows, [2, 3] * 20)
        snapshot.update(requests=40, stage_io=pressure.stage_totals(rows * 2))
        early = verified_layout(snapshot, by_position=True)
        self.assertEqual(early["first_quarter"]["stage_io"]["mapping"]["reads"], 20)
        self.assertEqual(early["remainder"]["requests"], 30)
        self.assertNotIn("private-query", json.dumps(early))
        counter = snapshot["by_position"]["remainder"]["stage_io"]["mapping"]
        counter["reads"] += 1
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            verified_layout(snapshot, by_position=True)
        counter["reads"] -= 1
        snapshot["by_position"]["first_quarter"]["requests"] += 1
        snapshot["by_position"]["remainder"]["requests"] -= 1
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            verified_layout(snapshot, by_position=True)
        self.assertEqual(sample["layout"]["pair"]["over_without_resolution_ns"], 10)
        row["ordinal"]["resolution_ns"] = 300_000_000
        self.assertEqual(
            pressure.layout_totals(rows, [2, 3] * 10)["pair"][
                "over_without_resolution_ns"
            ],
            0,
        )
        self.assertEqual(sample["layout"]["pair"]["stage_io"]["mapping"]["reads"], 20)
        for wrong in ({"hits": 2561}, {"private": "id"}, {"positions": -1}):
            broken = copy.deepcopy(sample)
            broken["layout"]["pair"].update(wrong)
            with self.assertRaises(ValueError):
                verified_layout(broken)
        sample["layout"]["pair"]["stage_io"]["mapping"]["reads"] -= 1
        with self.assertRaises(ValueError):
            verified_layout(sample)
        row["ordinal"]["hits"] += 1
        with self.assertRaises(ValueError):
            pressure.layout_totals(rows, [2, 3] * 10)

    def test_incomplete_probe_uses_oom_counter_delta_and_cannot_qualify(self):
        for before, after, kills in (
            (0, 1, 1),
            (4, 4, 0),
            (2, 0, None),
            (None, None, None),
        ):
            result = pressure.incomplete_receipt(-9, True, 0, 3, before, after)
            self.assertEqual(
                result,
                dict(
                    passed=False,
                    exit_code=-9,
                    opened=True,
                    complete_passes=0,
                    partial_requests=3,
                    oom_kills=kills,
                ),
            )
            with self.assertRaisesRegex(ValueError, "unverified"):
                comparison([fixture(), result])

    def test_navigation_receipt_requires_an_observed_bounded_table_cache(self):
        info = dict(enabled=True, compact=False, ceiling=448 * 2**20)
        observed = [{"table": {}}]
        pressure.validate_navigation(info, 128, observed)
        pressure.validate_navigation(None, 128, observed)
        for invalid in [
            info | {"enabled": False},
            info | {"ceiling": 0},
            info | {"ceiling": 641 * 2**20},
            info | {"enabled": 1},
            dict(enabled=False, compact=True, ceiling=1),
        ]:
            with self.assertRaises(ValueError):
                pressure.validate_navigation(invalid, 128, observed)
        with self.assertRaises(ValueError):
            pressure.validate_navigation(info, 0, observed)
        with self.assertRaises(ValueError):
            pressure.validate_navigation(info, 128, [{}])

    def test_release_requires_positive_cost_and_observed_pages(self):
        for observation in [
            dict(released_pages=1),
            dict(release_ns=1),
            dict(release_ns=1, released_pages=1),  # Nothing resident at open.
            dict(release_ns=-1, released_pages=0),
        ]:
            with self.assertRaises(ValueError):
                comparison([fixture() | observation])

    def test_psi_optional_but_monotonic_when_observed(self):
        def read(name):
            if name == "cpu.stat":
                return ["usage_usec 120", "system_usec 10"]
            if name == "memory.pressure":
                raise FileNotFoundError
            return ["some avg10=0.10 total=3", "full avg10=0.00 total=1"]

        self.assertEqual(
            {"cpu_us": 120, "io_stall_us": 1}, pressure.pressure_counters(read)
        )
        with self.assertRaises(ValueError):
            pressure.pressure_counters(lambda _: ["usage_usec invalid"])
        probe = fixture()
        for i, row in enumerate(probe["samples"]):
            row["memory_io"].update(cpu_us=100 * i, io_stall_us=i)
        interval = comparison([probe])[0]["passes"][0]["interval"]
        self.assertEqual((200, 2), (interval["cpu_us"], interval["io_stall_us"]))
        probe["samples"][3]["memory_io"]["cpu_us"] = 0
        with self.assertRaises(ValueError):
            comparison([probe])
        del probe["samples"][3]["memory_io"]["cpu_us"]
        with self.assertRaises(ValueError):
            comparison([probe])

    def test_before_bypass_excludes_open_and_partial_stride(self):
        samples = [
            dict(completed=6 * i, first=2, scan=int(i == 2), hits=3, misses=5 + 8 * i)
            for i in range(3)
        ]
        self.assertEqual(
            dict(activated=True, completed=6, hits=0, misses=8),
            admission_burst(samples),
        )
        self.assertFalse(admission_burst(samples[:2])["activated"])
        self.assertEqual(0, admission_burst(samples[1:])["misses"])

    def test_memory_boundaries_and_ledger(self):
        def sample(n):
            return dict(
                completed=n,
                small=13,
                medium=27,
                large=10,
                live=50,
                origins=[35] + [0] * 15,
                unclassified=2,
                charged=7,
                lsm=None,
                maps=0,
                hbc=3,
                workspace=n,
                postings=0,
                directory=2,
            )

        series = [sample(n) for n in (0, 3, 5, 8, 10)]
        pressure.validate_memory(series, 5, 2, 3, True)
        for bad in [series[1:], series[:-1], [*series, sample(11)]]:
            with self.assertRaises(ValueError):
                pressure.validate_memory(bad, 5, 2, 3, True)
        for changes in [
            dict(live=51),
            dict(origins=None),
            dict(origins=[35]),
            dict(maps=False),
            dict(large=None),
            dict(lsm=0),
            dict(directory=-1),
            dict(unclassified=1),
        ]:
            with self.assertRaises(ValueError):
                pressure.validate_memory(
                    [*series[:-1], series[-1] | changes], 5, 2, 3, True
                )
        probe = fixture() | {"memory": [sample(i) for i in range(5)]}
        report = comparison([probe])[0]["passes"]
        self.assertEqual(report[1]["allocation"]["before"]["completed"], 2)
        self.assertEqual(report[1]["allocation"]["sampled_peak"]["workspace"], 4)
        with self.assertRaises(ValueError):
            comparison([probe, fixture()])
        plain = [
            row
            | dict.fromkeys(
                ("live", "small", "medium", "large", "origins", "unclassified")
            )
            for row in probe["memory"]
        ]
        pressure.validate_memory(plain, 2, 2, 1, False)
        with self.assertRaises(ValueError):
            comparison([probe, probe | {"memory": plain}])

    def test_admission_counters_require_active_cache_and_monotonic_samples(self):
        memory = [dict(completed=i, lsm=8) for i in (0, 3)]
        counters = [
            dict(
                completed=i,
                high_io=1,
                high_memory=0,
                first=1,
                reuse=i,
                scan=i,
                hits=i,
                misses=i,
                transient=i,
            )
            for i in (0, 3)
        ]
        pressure.validate_admission(counters, memory, 64)
        for invalid in [
            [],
            counters[:1],
            [counters[0], counters[1] | {"first": 0}],
            [counters[0], counters[1] | {"completed": 2}],
        ]:
            with self.assertRaises(ValueError):
                pressure.validate_admission(invalid, memory, 64)
        with self.assertRaises(ValueError):
            pressure.validate_admission(counters, memory, 0)

        table = dict(hits=6, misses=8, loads=4, evictions=2, bytes=5, data_bytes=3)
        first = counters[0] | {"table": table}
        last = counters[1] | {"table": table | {"loads": 5, "bytes": 3}}
        pressure.validate_admission([first, last], memory, 64)
        for malformed in [
            counters[1],
            last | {"table": table | {"loads": 3}},
            last | {"table": table | {"data_bytes": 4}},
        ]:
            with self.assertRaises(ValueError):
                pressure.validate_admission([first, malformed], memory, 64)

    def test_logical_posting_reads_are_separate_from_device_io(self):
        meter = pressure.PostingActivity()
        for line in [
            "passage_ordered_reads calls=2 bytes=8192 span=262144\n",
            "passage_ordered_reads calls=0 bytes=0 span=262144",
            "passage_ordered_reads calls=1 bytes=8192 span=1048576",
            "passage_selected_read bytes=123",
        ]:
            meter.observe(line)
        counts = meter.totals()
        self.assertEqual(
            counts["windows"]["262144"], dict(frontiers=2, calls=2, bytes=8192)
        )
        self.assertEqual(counts["windows"]["1048576"]["calls"], 1)
        self.assertEqual(counts["selected_bytes"], 123)
        self.assertEqual(pressure.PostingActivity().totals()["windows"], {})
        for line in [
            "passage_ordered_reads calls=0 bytes=3 span=10",
            "passage_ordered_reads calls=1 bytes=3",
            "passage_selected_read bytes=-1",
        ]:
            with self.assertRaises(ValueError):
                meter.observe(line)

    def test_report_rejects_mixed_or_unexpected_posting_fields(self):
        measured = fixture()
        meter = pressure.PostingActivity()
        meter.observe("passage_ordered_reads calls=1 bytes=4096 span=1048576")
        for p in measured["passes"]:
            p["posting_requests"] = meter.totals()
        self.assertEqual(
            comparison([measured])[0]["passes"][0]["posting_requests"], meter.totals()
        )
        with self.assertRaisesRegex(ValueError, "posting instrumentation"):
            comparison([fixture(), measured])
        for invalid in (
            {"extra": 42},
            {"selected_bytes": 1},
            {"windows": {"1": {}}},
            {"selected_calls": True},
        ):
            measured["passes"][0]["posting_requests"] = meter.totals() | invalid
            with self.assertRaises(ValueError):
                comparison([measured])

    def test_lookup_stats_require_complete_aggregate_counters(self):
        empty = dict(
            lookups=0,
            selected_calls=0,
            selected_bytes=0,
            charged_bytes=0,
            major_faults=0,
        )
        single = dict(
            lookups=3,
            selected_calls=2,
            selected_bytes=301,
            charged_bytes=4096,
            major_faults=1,
        )
        row = dict(lookup_stats=dict(singleton=single, multi=empty))
        counts = pressure.lookup_totals([row, row])
        self.assertEqual(counts["singleton"]["selected_calls"], 4)
        self.assertEqual(counts["multi"], empty)
        changed = fixture()
        changed["passes"][0].update(row)
        with self.assertRaisesRegex(ValueError, "lookup instrumentation"):
            comparison([changed])
        for bad in [
            dict(lookups=1),
            dict(selected_bytes=0),
            dict(major_faults=-1),
            dict(unexpected=9),
        ]:
            with self.assertRaisesRegex(ValueError, "lookup counters"):
                pressure.lookup_totals(
                    [row, dict(lookup_stats=dict(singleton=single | bad, multi=empty))]
                )

    def test_live_filter_route_requires_current_counters_and_rejects_warm_scan(self):
        pressure.check_filter_route({}, False)
        with self.assertRaisesRegex(ValueError, "worker lacks"):
            pressure.check_filter_route({}, True)
        row = dict(
            io=dict(reads=0, bytes=0),
            stage_io={
                k: dict(reads=0, bytes=0, spans=0) for k in pressure.POSTING_STAGES
            },
        )
        with self.assertRaisesRegex(ValueError, "worker lacks"):
            pressure.check_filter_route(row, True)
        row["stage_io"]["primary_scan"] = dict(reads=0, bytes=0, spans=0)
        pressure.check_filter_route(row, True)
        row["stage_io"]["primary_scan"]["spans"] = 1
        with self.assertRaisesRegex(ValueError, "primary scan"):
            pressure.check_filter_route(row, True)

    def test_stage_accounting(self):
        row = dict(
            stage_io=dict(
                other=dict(spans=2, reads=1, bytes=4096),
                rerank=dict(spans=2, reads=2, bytes=8192),
                payload=dict(spans=1, reads=4, bytes=16384),
            ),
            io=dict(reads=7, bytes=28672),
        )
        self.assertIsNone(pressure.stage_totals([{}]))
        self.assertEqual(8, pressure.stage_totals([row, row])["payload"]["reads"])
        traced = fixture()
        for p in traced["passes"]:
            p["stage_io"] = row["stage_io"]
            p["io"].update(row["io"])
        self.assertEqual(
            4, comparison([traced])[0]["passes"][0]["stage_io"]["payload"]["reads"]
        )
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([fixture(), traced])
        detailed = fixture()
        for p in detailed["passes"]:
            p["io"].update(row["io"])
            p["stage_io"] = {
                k: dict(spans=1, reads=0, bytes=0) for k in pressure.DEVICE_STAGES
            } | row["stage_io"]
            p["stage_io"]["traversal"] = p["stage_io"]["other"]
            p["stage_io"]["other"] = dict(spans=1, reads=0, bytes=0)
            p["stage_io"]["primary_scan"]["spans"] = 0
        self.assertEqual(
            1, comparison([detailed])[0]["passes"][0]["stage_io"]["traversal"]["reads"]
        )
        measured = copy.deepcopy(detailed)
        for p in measured["passes"]:
            meter = pressure.PostingActivity()
            meter.observe("passage_ordered_reads calls=2 bytes=4096 span=1048576")
            p["posting_requests"] = meter.totals()
        profile = comparison([measured])[0]["posting_profile"]
        self.assertEqual(profile["leaves_per_query"], 100)
        self.assertEqual(profile["ordered_bytes_per_query"], 2048)
        self.assertEqual(profile["reads_per_query"]["traversal"], 0.5)
        self.assertEqual(profile["reads_per_query"]["vector_location"], 0)
        prior = copy.deepcopy(measured)
        for p in prior["passes"]:
            del p["stage_io"]["vector_location"]
        older = comparison([prior])[0]["posting_profile"]
        self.assertNotIn("vector_location", older["reads_per_query"])
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([measured, prior])
        self.assertIsNone(comparison([detailed])[0]["posting_profile"])
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([detailed, traced])
        scanned = copy.deepcopy(detailed)
        scanned["passes"][-1]["stage_io"]["primary_scan"]["spans"] = 1
        with self.assertRaisesRegex(ValueError, "primary scan"):
            comparison([detailed, scanned])
        old_postings = copy.deepcopy(detailed)
        for p in old_postings["passes"]:
            del p["stage_io"]["vector_location"]
            del p["stage_io"]["primary_scan"]
        comparison([old_postings])
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([old_postings, detailed])
        previous = copy.deepcopy(detailed)
        for p in previous["passes"]:
            p["stage_io"] = {k: p["stage_io"][k] for k in pressure.TRAVERSAL_STAGES}
        self.assertEqual(
            1, comparison([previous])[0]["passes"][0]["stage_io"]["traversal"]["reads"]
        )
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([previous, detailed])
        partial = copy.deepcopy(detailed)
        del partial["passes"][0]["stage_io"]["ordered_postings"]
        with self.assertRaisesRegex(ValueError, "incomplete stage"):
            comparison([partial])
        with self.assertRaises(ValueError):
            pressure.stage_totals([row, detailed["passes"][0]])
        del detailed["passes"][0]["stage_io"]["mapping"]
        with self.assertRaisesRegex(ValueError, "incomplete stage"):
            comparison([detailed])
        del traced["passes"][0]["stage_io"]
        with self.assertRaisesRegex(ValueError, "stage sampling"):
            comparison([traced])
        with self.assertRaises(ValueError):
            pressure.stage_totals([row, {}])
        with self.assertRaises(ValueError):
            pressure.stage_totals([row | {"io": {"reads": 8, "bytes": 28672}}])
        for key, bad in (("spans", 0), ("reads", -1), ("bytes", True)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                broken = row["stage_io"] | {
                    "payload": row["stage_io"]["payload"] | {key: bad}
                }
                pressure.stage_totals([row | {"stage_io": broken}])

    def test_index_report_subtracts_counters_but_preserves_gauges(self):
        probe = fixture() | dict(cache_mib=128, memory=[], admission=[])
        for i in range(5):
            probe["admission"].append(
                dict(
                    completed=i,
                    high_io=0,
                    high_memory=0,
                    first=0,
                    reuse=0,
                    scan=0,
                    hits=i,
                    misses=i,
                    transient=0,
                    table=dict(
                        hits=i,
                        misses=i * 2,
                        evictions=i,
                        loads=50 + i,
                        bytes=6 - i,
                        data_bytes=i,
                    ),
                )
            )
            probe["memory"].append(
                dict(
                    completed=i,
                    live=None,
                    small=None,
                    medium=None,
                    large=None,
                    origins=None,
                    unclassified=None,
                    charged=8,
                    lsm=8,
                    maps=0,
                    hbc=0,
                    workspace=0,
                    postings=0,
                    directory=0,
                )
            )
        report = comparison([probe])[0]["passes"]
        self.assertEqual(2, report[1]["table"]["loads"])
        self.assertEqual(2, report[1]["table"]["bytes"])
        self.assertEqual(4, report[1]["table"]["data_bytes"])
        self.assertEqual(2, report[1]["before_bypass"]["misses"])

    def test_returns_are_distinct_from_io(self):
        [report] = comparison([fixture()])
        self.assertNotIn("private", json.dumps(report))
        self.assertEqual(report["idle"]["rios"], 1)
        first, second = report["passes"]
        self.assertEqual(first["interval"]["pages"]["vector"]["returned"], 0)
        self.assertEqual(second["interval"]["pages"]["vector"]["returned"], 1)
        self.assertEqual(second["interval"]["pages"]["posting"]["evicted"], 1)
        self.assertEqual(second["request_io"]["bytes"], 8192)
        self.assertEqual(second["latency_ms"]["95"], 1.5)

    def test_refuse_incompatible_samples(self):
        for field, value in (
            ("stamp", "other"),
            ("exit_code", 1),
            ("passed", False),
            ("stride", 2),
            ("oom", 1),
            ("idle_s", 1),
            ("page_size", 16384),
            ("open_ns", 0),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                comparison([fixture(), fixture() | {field: value}])
        for field, value in (("digest", "different"), ("ordered_mismatches", 1)):
            probe = fixture()
            probe["passes"][1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                comparison([probe])

    def test_refuse_corrupt_counters(self):
        for field in ("returned", "resident", "evicted", "pages"):
            probe = fixture()
            probe["samples"][-1]["groups"]["posting"][field] += 1
            with self.subTest(field=field), self.assertRaises(ValueError):
                comparison([probe])
        probe = fixture()
        probe["samples"][4]["memory_io"]["rios"] = 0
        with self.assertRaises(ValueError):
            comparison([probe])

    def test_incomplete_series(self):
        probe = fixture()
        probe["samples"].pop()
        with self.assertRaises(ValueError):
            comparison([probe])
        history = pressure.PageHistory()
        history.observe("vec", 2, 1)
        with self.assertRaises(ValueError):
            history.observe("vec", 1, 1)

    def test_reject_impossible_returns_and_timings(self):
        probe = fixture()
        # Counts balance, but a page cannot return before its first appearance.
        probe["samples"][3]["groups"]["vector"].update(new=1, returned=1)
        with self.assertRaises(ValueError):
            comparison([probe])
        for value in (0, float("nan"), float("inf"), 3.5):
            probe = fixture()
            probe["passes"][0]["latency_ms"]["95"] = value
            with self.assertRaises(ValueError):
                comparison([probe])


if __name__ == "__main__":
    unittest.main()
