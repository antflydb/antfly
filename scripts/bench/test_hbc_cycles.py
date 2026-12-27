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

import hashlib
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from summarize_hbc_cycles import parse, summarize
from summarize_hbc_edges import Decision


def receipt():
    parts = [
        "254:0 rbps=max riops=300 wiops=max",
        "quota=400000 period=100000",
        "memory_limit=8589934592",
        "quick_allocator process=true",
        "quick_edges seed=false delta=true",
        "info: dense posting checkpoint published generation=2 kind=full seq=1 edge_hint_bytes=0 end",
    ]
    for end in (12288, 20480, 28672):
        parts.extend(
            [
                f"quick_cycle start={end - 8192} rows=8192",
                f"info: dense posting checkpoint published generation=3 sequence={end} bytes=2000 kind=delta wal=0 edge_hint_bytes=512 end",
                "quick_cpu phase=published queries=2048 cpu_ns=204800000",
                "quick_ingest rows=8192 ns=1000000000 rows_s=8192",
                "quick_memory phase=published rss_kib=2222 anon_kib=1111 peak_kib=3333",
                f"quick_cycle end={end} ordered_hash=ab{end}",
            ]
        )
        for stage in ("capture", "checkpoint"):
            parts.append(
                f"quick_io stage={stage} elapsed_ns=1000000000 loads=1 reads=2 read_bytes=8192 writes=1 written_bytes=2000"
            )
        for phase, n in (
            ("write_batch", 64),
            ("ingest", 14),
            ("fragmented", 2048),
            ("published", 2048),
            ("consolidating", 15),
        ):
            parts.append(f"quick phase={phase} queries={n} p95_us=102 p99_us=202")
    parts.extend(
        [
            "quick_reopen_and_search_us=12345 ordered_hash=ab28672",
            "oom_kill 0",
            "peak_bytes=9999999",
        ]
    )
    return "\n".join(parts)


class TestCycles(unittest.TestCase):
    def test_reused_full_pair_requires_matching_work_and_rankings(self):
        from summarize_hbc_nodes import compare_cut_pairs

        cycle = {
            "wal_bytes": 20,
            "changed_scan_keys": 70,
            "node_count": 100,
            "output_bytes": 42,
            "writer_work": [(10, 11, 2)],
        }
        row = {"reader drain ms": 0, "lifecycle reads": 43, "cycles": [cycle]}
        active = dict(
            row, sampled_refill=True, directory_plan=True, checkpoint_reader="active"
        )
        full = {
            "sample_sha256": "a",
            "binary_sha256": "b",
            "input_hash": "c",
            "ordered": ["d"],
            "trials": [active, active],
        }
        alternate = dict(cycle, output_bytes=32)
        delta = dict(full, trials=[dict(row, cycles=[alternate]) for _ in range(2)])
        self.assertFalse(compare_cut_pairs(full, delta)["interleaved"])
        for key in ("sample_sha256", "binary_sha256", "input_hash", "ordered"):
            with self.assertRaises(ValueError):
                compare_cut_pairs(full, dict(delta, **{key: "changed"}))
        for key in ("wal_bytes", "changed_scan_keys", "node_count", "writer_work"):
            with self.assertRaises(ValueError):
                compare_cut_pairs(
                    full,
                    dict(
                        delta,
                        trials=[dict(row, cycles=[dict(alternate, **{key: 99})])] * 2,
                    ),
                )
        with self.assertRaises(ValueError):
            compare_cut_pairs(
                dict(full, trials=[active, dict(active, checkpoint_reader="parked")]),
                delta,
            )

    def test_writer_windows_exclude_concurrent_reader_work(self):
        from summarize_hbc_nodes import batch_trace

        text = "quick_ingest rows=1024 ns=90 rows_s=1\n" + "\n".join(
            f"quick_batch batch={i} ns=10 mutation_ns=7 persist_ns=3 writer_loads=4 writer_faults={i} leaf_splits=1"
            for i in range(8)
        )
        self.assertEqual(7, batch_trace(text)[-1]["faults"])
        traced = (
            text
            + "\n"
            + "\n".join(
                f"quick_batch_phases batch={i} capture_ns=2 capture_faults=0 apply_faults={i} persist_faults=0 routing_ns=1 mutate_leaf_ns=4 split_ns=3 refresh_ns=2 split_load_ns=1 split_partition_ns=1 split_finalize_ns=1"
                for i in range(8)
            )
        )
        self.assertEqual(7, batch_trace(traced)[-1]["apply_faults"])
        for bad in (
            traced.replace("capture_ns=2", "capture_ns=8"),
            traced.replace("routing_ns=1", "routing_ns=0"),
            traced.replace("apply_faults=7", "apply_faults=4"),
            traced.rsplit("\n", 1)[0],
        ):
            with self.assertRaises(ValueError):
                batch_trace(bad)
        for bad in (
            text.replace("batch=7", "batch=3"),
            text.replace("ns=90", "ns=79"),
            text.replace("persist_ns=3", "persist_ns=4"),
            text.rsplit("\n", 1)[0],
        ):
            with self.assertRaises(ValueError):
                batch_trace(bad)

    def test_full_rewrite_hint_accounting(self):
        from summarize_hbc_nodes import flatten_hints

        line = "info: dense_flatten_plan sequence=26624 calls=2 hint_bytes=16384"
        self.assertEqual(flatten_hints([line], 26624, 240)["flatten_calls"], 2)
        for bad in (
            [],
            [line, line],
            [line.replace("26624", "25600")],
            [line.replace("calls=2", "calls=0")],
            [line.replace("16384", "8192")],
            [line.replace("16384", "16385")],
            [line.replace("16384", "3145728")],
        ):
            with self.assertRaises(ValueError):
                flatten_hints(bad, 26624, 240)

    def test_matrix_loader_requires_observed_matching_work(self):
        from summarize_hbc_nodes import attach_matrix

        rows = [{"loads": 42, "mutation_ns": 1200}]
        trace = "quick_matrix batch=0 rows=40 metadata_ns=500 external_ns=20"
        attach_matrix(trace, rows, True)
        self.assertEqual(500, rows[0]["matrix_metadata_ns"])
        with self.assertRaises(ValueError):
            attach_matrix(trace, rows, False)
        for bad in (
            "",
            trace.replace("rows=40", "rows=0"),
            trace.replace("40", "43"),
            trace.replace("500", "1200"),
        ):
            with self.assertRaises(ValueError):
                attach_matrix(bad, rows, True)

    def test_capture_advice_requires_bounded_matching_batches(self):
        from summarize_hbc_nodes import capture_hints

        section = "25600 rows=1024\n" + "\n".join(
            f"info: dense capture plan sequence={25600 + 128 * i} hints=2 hint_bytes=8192"
            for i in range(1, 9)
        )
        self.assertEqual(65536, capture_hints(section, True))
        with self.assertRaises(ValueError):
            capture_hints(section, False)
        for bad in (
            section.replace("25728", "25856"),
            section.replace("hints=2", "hints=0"),
            section.replace("8192", "3000000"),
            section.replace("2 hint_bytes=8192", "10 hint_bytes=10000000"),
        ):
            with self.assertRaises(ValueError):
                capture_hints(bad, True)

    def test_source_capture_must_match_batch_and_durable_interval(self):
        from summarize_hbc_nodes import attach_persistence

        text = "25600 rows=1024\ninfo: dense capture stages batch=4 sequence=25728 completed=true patch_ns=3 wal_ns=4 handoff_ns=1 publication_ns=2 cleanup_ns=1 total_ns=12"
        batches = [{"persist_ns": 14}]
        attach_persistence(text, batches)
        self.assertEqual(4, batches[0]["persistence"]["wal_ns"])
        for bad in (
            text.replace("25728", "25856"),
            text.replace("true", "false"),
            text.replace("total_ns=12", "total_ns=15"),
            text.replace("patch_ns=3", "patch_ns=9"),
            text.splitlines()[0],
        ):
            with self.assertRaises(ValueError):
                attach_persistence(bad, batches)

    def test_reopen_reports_require_consistent_phases(self):
        original = receipt()
        self.assertNotIn("reopen reads", parse(original, 1)[1])
        extra = "\nquick phase=reopened queries=64 p95_us=10\nquick_reopen open_ns=12000000 probes_ns=345099\nquick_io stage=reopen_and_search elapsed_ns=12345099 loads=10 reads=8 read_bytes=32768 writes=0 written_bytes=0"
        self.assertEqual(8, parse(original + extra, 1)[1]["reopen reads"])
        stages = "".join(
            f"quick_io stage={phase}_{run} elapsed_ns=1000 loads=0 reads=1 read_bytes=4096 writes=0 written_bytes=0\n"
            for phase in ("fragmented", "published")
            for run in ("first", "repeat")
        )
        body = original.replace("quick_cycle end=", stages + "quick_cycle end=")
        scope = "\nquick_io stage=insert_through_reopen elapsed_ns=7000000000 loads=16 reads=38 read_bytes=155648 writes=6 written_bytes=12000"
        full = body + extra + scope
        metrics = parse(full, 1)[1]
        self.assertEqual(38, metrics["lifecycle reads"])
        self.assertEqual(6, metrics["between stages reads"])
        for bad in (
            body + scope,
            full + scope,
            full.replace("reads=38", "reads=31"),
            full.replace("writes=6", "writes=5"),
            full.replace("fragmented_first", "missing", 1),
        ):
            with self.assertRaises(ValueError):
                parse(bad, 1)
        for bad in (
            extra.replace("345099", "345000", 1),
            extra.replace("queries=64", "queries=8"),
            extra + extra,
            extra.split("\nquick_io")[0],
        ):
            with self.assertRaises(ValueError):
                parse(original + bad, 1)

    def test_wal_recovery_uses_post_eviction_counters_and_requires_active_arm(self):
        from summarize_hbc_nodes import wal_trial

        data = [
            "254:0 rbps=max riops=300 wiops=max",
            "quota=400000 period=100000",
            "memory_limit=8589934592",
            "quick_allocator process=true",
            "quick_layout full=false",
            "delta_policy=0",
            "node_budget=0 node_cache=0",
            "quick_input rows=28672 dims=1536 queries=256 hash=d01",
            "info: dense_posting_activation_profile segments=3 immutable_changed=11 wal_ns=1 scan_blocks_ns=2 admission_ns=3 irrelevant",
            "info: dense_wal_patch_reads lane=0 calls=1 bytes=4096 warm=1 hints=0 hint_bytes=0",
        ]
        for i, kind in enumerate(("full", "delta", "delta")):
            data.append(
                f"info: dense posting checkpoint published generation={2 + i} sequence={25600 + i * 1024} bytes=16384 kind={kind} wal_tail_bytes=0 chain_deltas={i} patches=1"
            )
        data.extend(f"quick_evicted segment={i} pages=4 bytes=16384" for i in range(3))
        data.extend(
            [
                "info: dense_posting_activation_profile segments=3 immutable_changed=12 wal_ns=8000000 scan_blocks_ns=8 admission_ns=99 other",
                "quick_io stage=wal_reopen elapsed_ns=9000000 loads=0 reads=4 read_bytes=16384 writes=0 written_bytes=0",
                "quick_recovery rows=28672 queries=256 ordered_hash=abcd",
                "peak_bytes=100000",
                "oom_kill 0",
            ]
        )
        text = "\n".join(data)
        self.assertEqual(wal_trial(text, "control")[1]["wal_ms"], 8)
        with self.assertRaisesRegex(ValueError, "inactive"):
            wal_trial(text, "batched")
        hint = "info: dense_wal_page_plan ranges=20 hints=4 hint_bytes=16384"
        data.insert(-5, hint)
        planned = "\n".join(data)
        self.assertEqual(wal_trial(planned, "planned")[1]["hints"], 4)
        split = wal_trial(planned.replace(hint, hint + "\n" + hint), "planned")[1]
        self.assertEqual((split["hints"], split["waves"]), (8, 2))
        with self.assertRaisesRegex(ValueError, "multiple recovery waves"):
            wal_trial(planned, "short")
        self.assertEqual(
            wal_trial(planned.replace(hint, hint + "\n" + hint), "short")[1]["waves"], 2
        )
        with self.assertRaisesRegex(ValueError, "unexpected recovery plan"):
            wal_trial(planned, "control")
        for before, after in (
            ("hint_bytes=16384", "hint_bytes=67108865"),
            ("segment=1", "segment=0"),
            ("riops=300", "riops=3000"),
            ("elapsed_ns=9000000", "elapsed_ns=99"),
        ):
            with self.assertRaises(ValueError):
                wal_trial(planned.replace(before, after), "planned")

    def test_clustered_inserts_do_not_mutate_input(self):
        import numpy as np
        from hbc_locality import cluster

        rows = np.eye(8, dtype=np.float32)
        localized = cluster(rows, 4, 2)
        np.testing.assert_array_equal(rows, np.eye(8))
        np.testing.assert_array_equal(localized.argmax(axis=1), [0, 1, 0, 1])
        np.testing.assert_allclose(np.linalg.norm(localized, axis=1), 1, atol=1e-6)
        self.assertEqual(len(np.unique(localized, axis=0)), 4)
        for bad in (0, 5):
            with self.assertRaises(ValueError):
                cluster(rows, 4, bad)

    def test_mixed_inserts_preserve_exact_counts_and_order(self):
        import numpy as np
        from hbc_locality import cluster, mix_inserts

        data = np.eye(16, dtype=np.float32)
        hot = cluster(data, 4, 2)
        np.testing.assert_array_equal(mix_inserts(data, 4, 2, 0), hot)
        np.testing.assert_array_equal(mix_inserts(data, 4, 2, 4), data[4:])
        mixed = mix_inserts(data, 4, 2, 2)
        np.testing.assert_array_equal(mixed, mix_inserts(data, 4, 2, 2))
        original = (mixed == data[4:]).all(axis=1)
        np.testing.assert_array_equal(original.reshape(3, 4).sum(axis=1), [2, 2, 2])
        np.testing.assert_array_equal(mixed[~original], hot[~original])
        for invalid in (-1, 5):
            with self.assertRaises(ValueError):
                mix_inserts(data, 4, 2, invalid)

    def test_query_coverage_counts_latest_rows_and_reports_ties(self):
        import numpy as np
        from hbc_locality import coverage

        basis = np.eye(6, dtype=np.float32)
        queries = np.array([basis[3], basis[4], basis[5], basis[0] + basis[5]])
        metrics = coverage(basis[:3], basis[3:], queries, k=1)
        self.assertEqual(metrics["hits_by_increment"], [1, 1, 1])
        self.assertEqual(metrics["queries_reaching_inserts"], 3)
        self.assertEqual(metrics["cutoff_ties"], 1)
        with self.assertRaises(ValueError):
            coverage(basis[:3], basis[3:], np.zeros((1, 6)), k=1)

    def pinned_receipt(self, text):
        return text.replace(
            "quick phase=consolidating queries=15 p95_us=102",
            "quick_publication pinned=true installed_ns=100000000 drain_ns=900000000 queries=1\nquick phase=consolidating queries=1 p95_us=1000000 max_us=1000000",
        )

    def test_parked_snapshot_proves_pin_without_reporting_reader_latency(self):
        source = receipt()
        for end in (12288, 20480, 28672):
            source = source.replace(
                "quick phase=consolidating queries=15 p95_us=102 p99_us=202",
                f"quick_parked pinned=true installed_ns=500000000 sequence={end}",
                1,
            )
        _, stats = parse(source, 1, parked=True)
        self.assertEqual(stats["to publication ms"], 1500)
        self.assertNotIn("reader drain ms", stats)
        self.assertNotIn("1 consolidating p95 us", stats)
        for invalid in (
            source.replace("sequence=12288", "sequence=42"),
            source.replace("500000000", "1000000001"),
            source + "\nquick phase=consolidating queries=1",
            receipt(),
        ):
            with self.assertRaises(ValueError):
                parse(invalid, 1, parked=True)
        with self.assertRaises(ValueError):
            parse(source, 1)

    def test_worker_samples_must_fit_one_checkpoint(self):
        from summarize_hbc_nodes import worker_io

        rows = [
            f"quick_worker sequence=42 phase={name} reads={i} bytes={i * 4096} writes=2 written=8192"
            for i, name in enumerate(
                ("begin", "overlay", "topology", "scans", "directory"), 1
            )
        ]
        rows.append(
            "quick_io stage=checkpoint elapsed_ns=1234 loads=7 reads=5 read_bytes=20480 writes=1 written_bytes=400"
        )
        values, loads = worker_io(rows, 42)
        self.assertEqual(loads, 7)
        self.assertEqual(values["scans"]["reads"], 1)
        self.assertEqual(
            values["outside"], {"reads": 1, "bytes": 4096, "writes": 1, "written": 400}
        )
        for invalid in (
            rows[1:],
            rows + [rows[2]],
            rows[::-1],
            [s.replace("reads=4 ", "reads=0 ") for s in rows],
            [*rows[:-1], rows[-1].replace("reads=5 ", "reads=3 ")],
        ):
            with self.assertRaises(ValueError):
                worker_io(invalid, 42)
        with self.assertRaises(ValueError):
            worker_io(rows, 43)

    def test_pinned_search_outlives_publication(self):
        source = self.pinned_receipt(receipt())
        _, m = parse(source, 1)
        self.assertEqual(m["reader drain ms"], 2700)
        self.assertEqual(m["to publication ms"], 300)
        self.assertEqual(m["3 checkpoint queries"], 1)
        self.assertEqual(m["3 consolidating max us"], 1000000)
        self.assertGreater(m["through publication/s"], m["incl checkpoint/s"])
        for a, b in (
            ("drain_ns=900000000", "drain_ns=900000001"),
            ("pinned=true", "pinned=false"),
            ("queries=1\nquick", "queries=2\nquick"),
        ):
            with self.subTest(a=a), self.assertRaises(ValueError):
                parse(source.replace(a, b, 1), 1)

    def budget_receipt(self):
        source = receipt().replace(
            "quick_edges seed=false delta=true",
            "delta_policy=0\nnode_budget=1 node_cache=0\n"
            "quick_input rows=28672 dims=1536 queries=256 hash=abc",
        )
        for i, end in enumerate((12288, 20480, 28672), 1):
            publish = (
                f"info: dense posting checkpoint published generation=3 sequence={end} "
            )
            source = source.replace(
                publish,
                "".join(
                    f"quick_evicted segment={j} pages=1 bytes=4096\n" for j in range(i)
                )
                + f"info: dense checkpoint patch costs sequence={end} hits=0 "
                f"node_lookup_ns=1000000 quantized_lookup_ns=3000000 encode_ns=4000000 node_bases=2 node_saved=30 quantized_saved=150 generation=3 "
                f"kind=delta attempt=10_{i} node_hits=1\n" + publish,
            ).replace(
                "wal=0 edge_hint_bytes=512",
                f"wal_prefix_bytes=1600 attempt=10_{i} edge_hint_bytes=0 direct_node_bytes=100",
                1,
            )
        return source

    def window_receipt(self, *, invalid_first=False):
        source = (
            self.budget_receipt()
            .replace("node_budget=1", "quick_layout full=false\nnode_budget=0")
            .replace(
                "direct_node_bytes=100",
                "direct_node_bytes=0 delta_prime_calls=2 delta_prime_bytes=8192 delta_group_calls=1",
            )
            .replace(
                "edge_hint_bytes=0 direct_node",
                "window_calls=1 edge_hint_bytes=0 direct_node",
            )
        )
        for i, end in enumerate((12288, 20480, 28672), 1):
            trigger = f"info: dense checkpoint patch costs sequence={end}"
            source = source.replace(
                trigger,
                f"info: dense posting checkpoint build started generation=3 sequence={end} wal_prefix_bytes=1600 kind=delta chain_deltas={i - 1} trigger=explicit changed_scan_keys=3 node_count=4 attempt=10_{i}\n"
                + trigger,
            )
        if invalid_first:
            return source
        return source.replace(
            "delta_prime_calls=2 delta_prime_bytes=8192 delta_group_calls=1",
            "delta_prime_calls=0 delta_prime_bytes=0 delta_group_calls=0",
            1,
        )

    def test_grouped_reads_must_execute_and_match_the_chain(self):
        from summarize_hbc_nodes import node_trial

        with self.assertRaises(ValueError):
            node_trial(self.window_receipt(invalid_first=True), "window", True)
        source = self.window_receipt()
        self.assertEqual(node_trial(source, "window", True)[2]["delta_group_calls"], 2)
        with self.assertRaises(ValueError):
            node_trial(source, "delta", True)
        with self.assertRaises(ValueError):
            node_trial(
                source.replace("delta_group_calls=1", "delta_group_calls=0"),
                "window",
                True,
            )

    def test_publication_io_requires_both_successor_waves(self):
        from summarize_hbc_nodes import publication_io

        text = receipt()
        with self.assertRaises(ValueError):
            publication_io(text)
        stage = "quick_io stage=published_first elapsed_ns=1000000 loads=2 reads=3 read_bytes=12288 writes=0 written_bytes=0"
        text = text.replace(
            "quick_io stage=checkpoint",
            stage
            + "\n"
            + stage.replace("first", "repeat")
            + "\nquick_io stage=checkpoint",
        )
        self.assertEqual(
            publication_io(text), {"reads": 24, "bytes": 98304, "stage_ms": 3006.0}
        )
        with self.assertRaises(ValueError):
            publication_io(text.replace("published_repeat", "published_first", 1))

    def test_sampled_checkpoint_refill_matches_control_receipts(self):
        from summarize_hbc_nodes import compare_sampling

        control = (
            self.pinned_receipt(self.small_receipt(self.window_receipt()))
            .replace("window_calls=1", "window_calls=0")
            .replace("delta_prime_calls=2", "delta_prime_calls=0")
            .replace("delta_group_calls=1", "delta_group_calls=0")
        )
        for stage in ("published_first", "published_repeat"):
            control = control.replace(
                "quick_io stage=checkpoint",
                f"quick_io stage={stage} elapsed_ns=1 loads=2 reads=0 read_bytes=0 writes=0 written_bytes=0\nquick_io stage=checkpoint",
            )
        planned = control
        for end in (26624, 27648, 28672):
            trigger = f"info: dense checkpoint patch costs sequence={end}"
            planned = planned.replace(
                trigger,
                f"info: dense_checkpoint_page_plan sequence={end} calls=1 hint_bytes=8192\n"
                + trigger,
            )
        combo = "sample_residency=1\nrefill_evicted=1\n" + planned
        with tempfile.TemporaryDirectory() as tmp:
            direct = (
                combo.replace("node_budget=0", "node_budget=1")
                .replace("direct_node_bytes=0", "direct_node_bytes=100")
                .replace("bytes=2000 kind=", "bytes=2100 kind=")
            )

            def write(
                name, order, binary="a", sample="b", coupled=combo, candidate=direct
            ):
                root = Path(tmp) / name
                root.mkdir(exist_ok=True)
                files = {
                    "binary.sha256": binary * 64 + "  bin",
                    "sample.sha256": sample * 64 + "  input",
                    "order": order,
                }
                for i, arm in enumerate(order.split(), 1):
                    files[f"{i}-{arm}.log"] = {
                        "delta": control,
                        "prefetch": planned,
                        "coupled": coupled,
                        "direct": candidate,
                    }[arm]
                for k, v in files.items():
                    (root / k).write_text(v)
                (root / "SHA256SUMS").write_text(
                    "".join(
                        f"{hashlib.sha256(v.encode()).hexdigest()}  {k}\n"
                        for k, v in files.items()
                    )
                )
                return root

            def projected(candidate):
                return compare_sampling(
                    write(
                        "projected",
                        "coupled direct direct coupled",
                        candidate=candidate,
                    ),
                    direct=True,
                )

            self.assertEqual(projected(direct)["trials"][1]["direct_bytes"], 300)
            for bad in (
                combo,
                direct.replace("direct_node_bytes=100", "direct_node_bytes=0", 1),
                direct.replace("direct_node_bytes=100", "direct_node_bytes=101", 1),
                direct.replace("calls=1 hint_bytes=8192", "calls=0 hint_bytes=0", 1),
            ):
                with self.assertRaises(ValueError):
                    projected(bad)
            prior = write("plan", "delta prefetch prefetch delta")

            def verify(**kw):
                return compare_sampling(
                    prior, prefetch=True, coupled=write("new", "coupled coupled", **kw)
                )

            self.assertEqual(len(verify()["trials"]), 6)
            for kw in (
                {"binary": "c"},
                {"sample": "c"},
                {"coupled": planned},
                {"coupled": combo.replace("bytes=2000 kind=", "bytes=2100 kind=", 1)},
            ):
                with self.assertRaises(ValueError):
                    verify(**kw)

    def test_checkpoint_dispatch_separates_nested_durability_costs(self):
        from summarize_hbc_nodes import checkpoint_start

        lines = [
            "info: dense_checkpoint_start sequence=26624 attempt=101_2 rotated=true lock_ns=100 select_ns=110 metadata_ns=50 seal_ns=700 sync_ns=250 next_ns=240 current_ns=200 setup_ns=30",
            "quick_boundaries full=false prequeue_ns=1000 queued_to_done_ns=2300 postcompletion_ns=50 start_call_ns=1100",
            "quick_checkpoint full=false build_us=3 publish_us=1",
        ]
        stats = checkpoint_start(lines, 26624, "101_2")
        self.assertEqual(stats.pop("prequeue"), 1000)
        self.assertEqual(sum(stats.values()), 1000)
        self.assertEqual(stats["outside"], 10)
        self.assertEqual(stats["seal_other"], 10)
        for old, new in (
            ("101_2", "101_3"),
            ("rotated=true", "rotated=false"),
            ("sync_ns=250", "sync_ns=280"),
            ("metadata_ns=50", "metadata_ns=70"),
            ("build_us=3", "build_us=4"),
            ("start_call_ns=1100", "start_call_ns=10"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                checkpoint_start(
                    [line.replace(old, new) for line in lines], 26624, "101_2"
                )

    def test_checkpoint_plans_require_bounded_activity_per_cycle(self):
        from summarize_hbc_nodes import node_trial

        source = (
            self.small_receipt(self.window_receipt())
            .replace("window_calls=1", "window_calls=0")
            .replace("delta_prime_calls=2", "delta_prime_calls=0")
            .replace("delta_group_calls=1", "delta_group_calls=0")
        )
        for end in (26624, 27648, 28672):
            trigger = f"info: dense checkpoint patch costs sequence={end}"
            source = source.replace(
                trigger,
                f"info: dense_checkpoint_page_plan sequence={end} calls=2 hint_bytes=8192\n"
                + trigger,
            )

        def parse_plan(text):
            return node_trial(text, "delta", True, small_delta=True, prefetch=True)[2]

        self.assertEqual(
            [c["plan_calls"] for c in parse_plan(source)["cycles"]], [2] * 3
        )

        def scaled(text):
            return node_trial(
                text, "delta", True, small_delta=True, prefetch=True, reserve=True
            )[2]["cycles"]

        budget = source.replace(
            "delta_policy=0", "delta_policy=1\nreserve_scan_edges=1"
        ).replace(
            "edge_hint_bytes=0 direct_node_bytes=0",
            "edge_hint_bytes=1048576 direct_node_bytes=0 scan_edge_bytes=65536 scan_padding_bytes=0",
        )
        for i, end in enumerate((26624, 27648, 28672), 1):
            marker = f"info: dense_checkpoint_page_plan sequence={end}"
            budget = budget.replace(
                marker,
                "quick_edge_limit bytes=1048576\n"
                + f"info: dense checkpoint worker generation=3 sequence={end} kind=delta admission_ns=100 success=true readers_staged=true delta_open_ns=0 attempt=10_{i} reader_open_ns=10 reader_blocks_ns=12000 reader_scan_ns=1000 reader_pause_ns=0 reader_latest_rows=20 reader_prior_rows=2 reader_hint_bytes=0\n"
                + marker,
            )
        self.assertEqual([c["directory_bytes"] for c in scaled(budget)], [65536] * 3)
        for invalid in (
            "reserve_scan_edges=1",
            "quick_edge_limit bytes=1048576",
            "reader_blocks_ns=12000",
            "scan_padding_bytes=0",
        ):
            with self.assertRaises(ValueError):
                scaled(budget.replace(invalid, "missing", 1))
        for n in (0, 1048577):
            with self.assertRaises(ValueError):
                scaled(
                    budget.replace("scan_edge_bytes=65536", f"scan_edge_bytes={n}", 1)
                )

        def interrupted(text, arm="resume"):
            return node_trial(
                text, "delta", True, small_delta=True, prefetch=True, interruption=arm
            )[2]["cycles"]

        trace = source
        for end in (26624, 27648, 28672):
            plan = f"info: dense_checkpoint_page_plan sequence={end}"
            trace = trace.replace(
                plan,
                f"info: dense_checkpoint_hints sequence={end} interrupted=1 resumed_calls=1\n"
                + plan,
            )
        self.assertEqual([c["resumed_calls"] for c in interrupted(trace)], [1] * 3)
        drop = trace.replace("resumed_calls=1", "resumed_calls=0")
        self.assertEqual([c["interrupted"] for c in interrupted(drop, "drop")], [1] * 3)
        with self.assertRaises(ValueError):
            interrupted(trace, "drop")
        for invalid in (
            source,
            drop,
            trace.replace("interrupted=1", "interrupted=2", 1),
        ):
            with self.assertRaises(ValueError):
                interrupted(invalid)
        with self.assertRaisesRegex(ValueError, "unexpected checkpoint"):
            node_trial(source, "delta", True, small_delta=True)
        for value in ("calls=0 hint_bytes=0", "calls=1 hint_bytes=1048577", "missing"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_plan(source.replace("calls=2 hint_bytes=8192", value, 1))

    def test_window_candidate_requires_distinct_build_and_equal_cycle_sizes(self):
        from summarize_hbc_nodes import append_windows, node_trial

        text = self.small_receipt(self.window_receipt())
        _, stamps, metrics = node_trial(text, "window", True, small_delta=True)
        result = {
            "trials": [metrics],
            "binary_sha256": "a" * 64,
            "sample_sha256": "b" * 64,
            "ordered": stamps,
        }
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            files = {
                "binary.sha256": "c" * 64 + "  binary",
                "sample.sha256": "b" * 64 + "  sample",
                "order": "window window",
                "1-window.log": text,
                "2-window.log": text,
                "1-delta.log": text,
            }
            for name, data in files.items():
                (folder / name).write_text(data)
            (folder / "SHA256SUMS").write_text(
                "".join(
                    f"{hashlib.sha256(data.encode()).hexdigest()}  {name}\n"
                    for name, data in files.items()
                )
            )
            with self.assertRaisesRegex(ValueError, "binary identity"):
                append_windows(result, folder, folder)
            append_windows(result, folder, folder, comparison_build=True)
            self.assertEqual(result["trials"][-1]["binary_sha256"], "c" * 64)
            with self.assertRaisesRegex(
                ValueError, "pinned publication reader|refill_evicted"
            ):
                append_windows(
                    dict(result, refill=True), folder, folder, comparison_build=True
                )
            metrics["cycles"][0]["output_bytes"] += 1
            metrics["cycles"][1]["output_bytes"] -= 1
            with self.assertRaisesRegex(ValueError, "output size"):
                append_windows(result, folder, folder, comparison_build=True)

    def test_node_screen_requires_residency_and_matching_attempt(self):
        from summarize_hbc_nodes import node_trial

        source = self.budget_receipt()
        sample, _, data = node_trial(source, "budget", True)
        self.assertEqual(sample, "abc")
        self.assertEqual(data["node_hits"], 3)
        self.assertEqual(data["node_lookup_ms"], 3)
        self.assertEqual(data["direct_bytes"], 300)
        self.assertEqual(data["quantized_lookup_ms"], 9)
        self.assertEqual(data["checkpoint_read_bytes"], 24576)
        self.assertEqual(data["encode_ms"], 12)
        self.assertEqual(data["quantized_saved"], 450)
        self.assertEqual(data["wal_bytes"], 4800)
        early = source.replace("pages=1 bytes=4096\n", "pages=1 bytes=4096\\n")
        self.assertEqual(node_trial(early, "budget", True)[2], data)
        with self.assertRaises(ValueError):
            node_trial(source, "budget", False)
        for old, new in (
            ("quick_evicted segment=0", "quick_evicted segment=2"),
            ("pages=1", "pages=0"),
            ("attempt=10_1", "attempt=11_2"),
            ("direct_node_bytes=100", "direct_node_bytes=101"),
            ("node_hits=1", "node_hits=3"),
            ("node_budget=1", "node_budget=0"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                node_trial(source.replace(old, new, 1), "budget", True)

    def small_receipt(self, source=None):
        text = (source or receipt()).replace(
            "quick_allocator process=true",
            "quick_allocator process=true\nquick_tree prefix=25600 leaf=168 branch=168 rerank=boundary width=1008 epsilon=7",
        )
        text = text.replace("rows=8192", "rows=1024").replace(
            "write_batch queries=64", "write_batch queries=8"
        )
        for i in range(3):
            text = text.replace(f"start={4096 + i * 8192}", f"start={25600 + i * 1024}")
            text = text.replace(f"end={12288 + i * 8192}", f"end={26624 + i * 1024}")
            text = text.replace(
                f"sequence={12288 + i * 8192}", f"sequence={26624 + i * 1024}"
            )
        return text

    def test_full_layout_requires_each_physical_rebuild(self):
        from summarize_hbc_nodes import node_trial

        source = (
            self.small_receipt()
            .replace(
                "quick_edges seed=false delta=true",
                "delta_policy=0\nnode_budget=0 node_cache=0\nquick_layout full=true\n"
                "quick_input rows=28672 dims=1536 queries=256 hash=abc",
            )
            .replace(
                "kind=delta wal=0 edge_hint_bytes=512 end",
                "kind=full wal_prefix_bytes=1600 attempt=10_1 edge_hint_bytes=0 direct_node_bytes=0 end",
            )
            .replace(
                "quick_ingest rows=",
                "quick_evicted segment=0 pages=10 bytes=40960\nquick_ingest rows=",
            )
        )
        for end in (26624, 27648, 28672):
            trigger = (
                f"info: dense posting checkpoint published generation=3 sequence={end}"
            )
            source = source.replace(
                trigger,
                f"info: dense posting checkpoint build started generation=3 sequence={end} wal_prefix_bytes=1600 kind=full chain_deltas=0 trigger=explicit changed_scan_keys=3 node_count=4 attempt=10_1\n"
                + trigger,
            )
        with self.assertRaisesRegex(ValueError, "pinned publication reader"):
            node_trial(source, "full", True, small_delta=True, localized=True)
        source = self.pinned_receipt(source)
        with self.assertRaisesRegex(ValueError, "not a localized"):
            node_trial(source, "full", True, small_delta=True, localized=True)
        localized = source.replace("changed_scan_keys=3", "changed_scan_keys=2")
        with self.assertRaises(ValueError):
            node_trial(
                localized, "full", True, small_delta=True, localized=True, refill=True
            )
        refilled = "refill_evicted=1\n" + localized
        sampled = "sample_residency=1\n" + refilled
        with self.assertRaisesRegex(ValueError, "unexpected residency sampling"):
            node_trial(
                sampled, "full", True, small_delta=True, localized=True, refill=True
            )
        with self.assertRaisesRegex(ValueError, "sampling requires refill"):
            node_trial(
                sampled, "full", True, small_delta=True, localized=True, sampled=True
            )
        node_trial(
            sampled,
            "full",
            True,
            small_delta=True,
            localized=True,
            refill=True,
            sampled=True,
        )
        with self.assertRaisesRegex(ValueError, "unexpected eviction refill"):
            node_trial(refilled, "full", True, small_delta=True, localized=True)
        node_trial(
            refilled, "full", True, small_delta=True, localized=True, refill=True
        )
        _, _, local_metrics = node_trial(
            localized, "full", True, small_delta=True, localized=True
        )
        self.assertEqual(local_metrics["cycles"][0]["changed_scan_keys"], 2)
        with self.assertRaisesRegex(ValueError, "not a broad"):
            node_trial(localized, "full", True, small_delta=True)
        sample, _, metrics = node_trial(source, "full", True, small_delta=True)
        self.assertEqual(sample, "abc")
        self.assertEqual(metrics["wal_bytes"], 4800)
        self.assertEqual(metrics["output bytes"], 6000)
        self.assertEqual(metrics["output_per_wal_byte"], 1.25)
        self.assertEqual(
            [c["through"] for c in metrics["cycles"]], [26624, 27648, 28672]
        )
        for old, new in (
            ("changed_scan_keys=3", "changed_scan_keys=2"),
            ("attempt=10_1", "attempt=20_1"),
            ("quick_layout full=true", "quick_layout full=false"),
            ("kind=full wal_prefix", "kind=delta wal_prefix"),
            ("quick_evicted segment=0", "quick_evicted segment=1"),
            ("wal_prefix_bytes=1600", "wal_prefix_bytes=0"),
            ("direct_node_bytes=0", "direct_node_bytes=1"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                node_trial(source.replace(old, new, 1), "full", True, small_delta=True)

    def test_small_increment_profile_requires_matching_tree_and_counts(self):
        text = self.small_receipt()
        _, metrics = parse(text, 1, small_delta=True)
        self.assertEqual(metrics["inserts/s"], 1024)
        self.assertEqual(metrics["next inserts/s"], 1024)
        self.assertEqual(metrics["incl checkpoint/s"], 512)
        with self.assertRaises(ValueError):
            parse(text, 1)
        for old in ("leaf=168", "start=25600", "write_batch queries=8"):
            with self.assertRaises(ValueError):
                parse(text.replace(old, "invalid", 1), 1, small_delta=True)

    def test_totals(self):
        stamps, metrics = parse(receipt(), 1)
        self.assertEqual(stamps, ["ab12288", "ab20480", "ab28672"])
        self.assertEqual(metrics["next inserts/s"], 8192)
        self.assertEqual(metrics["incl checkpoint/s"], 4096)
        self.assertEqual(metrics["checkpoint reads"], 6)

    def test_incomplete_or_incompatible_trial(self):
        for a, b in (
            ("start=12288", "start=8192"),
            ("end=20480", "end=9000"),
            ("sequence=28672", "sequence=1"),
            ("edge_hint_bytes=512", "edge_hint_bytes=0"),
            ("queries=2048", "queries=2047"),
            ("consolidating", "missing"),
            ("oom_kill 0", "oom_kill 1"),
            ("12345 ordered_hash=ab28672", "12345 ordered_hash=ab"),
        ):
            with self.subTest(a=a), self.assertRaises(ValueError):
                parse(receipt().replace(a, b), 1)

    def test_manifest_and_candidate_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            order = [0, 1, 1, 0] * 2
            files = {
                "binary.sha256": "a" * 64 + "  /fixture",
                "order": " ".join(map(str, order)),
            }
            for i, arm in enumerate(order, 1):
                text = receipt().replace(
                    "quick_edges seed=false delta=true", f"delta_policy={arm}"
                )
                if not arm:
                    text = text.replace(
                        "edge_hint_bytes=512", "edge_hint_bytes=0"
                    ).replace("reads=2 ", "reads=3 ")
                files[f"{i}-{arm}.log"] = text

            def evaluate():
                sums = []
                for name, data in files.items():
                    (folder / name).write_text(data)
                    sums.append(f"{hashlib.sha256(data.encode()).hexdigest()}  {name}")
                (folder / "SHA256SUMS").write_text("\n".join(sums))
                with redirect_stdout(io.StringIO()):
                    return summarize(folder)

            self.assertEqual(evaluate(), Decision.INCONCLUSIVE)
            (folder / "2-1.log").write_text("truncated")
            with self.assertRaises(ValueError):
                summarize(folder)
            for name in list(files):
                if name.endswith("-1.log"):
                    files[name] = files[name].replace(
                        "published queries=2048 p95_us=102",
                        "published queries=2048 p95_us=115",
                    )
            self.assertEqual(evaluate(), Decision.INCONCLUSIVE)
            files["2-1.log"] = files["2-1.log"].replace(
                "ordered_hash=ab12288", "ordered_hash=cd12288"
            )
            with self.assertRaisesRegex(ValueError, "ordered IDs"):
                evaluate()
