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

import io
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock

from check_hbc_split import compare_lifecycle, lifecycle, verify_checkpoint_quality
from summarize_hbc_edges import (
    Decision,
    classify,
    paired_interval,
    paired_order,
    validate_trial,
)


def receipt(arm=0, overlap=2, hits=8):
    lines = ["revision=abc driver=1"]
    for phase, rows, count in (
        ("ingest_pinned", 4096, 1),
        ("ingest_tip", 6144, 256),
        ("fragmented", 8192, 256),
        ("consolidating", 8192, overlap),
        ("published", 8192, 256),
        ("settled", 8192, 256),
        ("reopened", 8192, 256),
    ):
        if phase == "settled":
            lines.append(
                "life_debt pass=1 durable=8192 applied=8192 searchable=8192 consolidated=8192 segments=1 overlays=0 debt_leaves=0 dirty=0"
            )
        lines.extend(
            f"life_query phase={phase} query={q} hits={hits}" for q in range(count)
        )
        lines.append(
            f"life_recall phase={phase} rows={rows} queries={count} hits={hits * count} possible={10 * count} ordered_hash=abc"
        )
    lines.append(f"life_complete immediate={arm}")
    return "\n".join(lines)


def log(text):
    result = Mock()
    result.read_text.return_value = text
    return result


class LifecycleRecall(unittest.TestCase):
    def test_checkpoint_quality_requires_full_convergence_and_stable_hits(self):
        data = "\n".join(
            [
                f"quick_quality through={rows} ordered_hash=abc"
                for rows in (26624, 27648, 28672)
            ]
            + [
                line.replace("8192", "28672")
                for line in receipt().splitlines()
                if line.startswith("life_debt ")
                or any(
                    "phase=" + p + " " in line
                    for p in ("published", "settled", "reopened")
                )
            ]
        )
        scores, digest = verify_checkpoint_quality("fixture", data)
        self.assertEqual((sum(scores), digest), (2048, "abc"))
        for before, after in (
            ("dirty=0", "dirty=1"),
            ("through=26624", "through=26625"),
            ("phase=settled query=0 hits=8", "phase=settled query=0 hits=7"),
            ("through=28672 ordered_hash=abc", "through=28672 ordered_hash=def"),
        ):
            with self.subTest(before=before), self.assertRaises(ValueError):
                verify_checkpoint_quality("fixture", data.replace(before, after))

    def test_cold_plan_matches_each_publication(self):
        from check_hbc_split import verify_cold_checkpoint_plan

        lines = ["node_budget=1 node_cache=0"]
        for i, end in enumerate((26624, 27648, 28672), 1):
            pages = [
                f"quick_evicted segment={j} pages=1 bytes=20" for j in range(i + 1)
            ]
            lines.extend(pages[:-1])
            lines.append(
                f"info: dense_checkpoint_page_plan sequence={end} calls=2 hint_bytes=8192"
            )
            lines.append(
                f"info: dense posting checkpoint published sequence={end} kind=delta "
                "page_plan_calls=2 page_plan_bytes=8192 direct_node_bytes=10 wal_prefix_bytes=160"
            )
            lines.extend(pages)
            lines.append(f"quick_quality through={end} ordered_hash=a")
        data = "\n".join(lines)
        verify_cold_checkpoint_plan("fixture", data, direct=True)
        for before, after in (
            ("node_budget=1", "node_budget=0"),
            ("direct_node_bytes=10", "direct_node_bytes=0"),
            ("direct_node_bytes=10", "direct_node_bytes=11"),
            ("segment=0", "segment=1"),
            ("page_plan_calls=2", "page_plan_calls=1"),
            ("page_plan_bytes=8192", "page_plan_bytes=4096"),
            ("sequence=27648", "sequence=26624"),
        ):
            with self.subTest(before=before), self.assertRaises(ValueError):
                verify_cold_checkpoint_plan(
                    "fixture", data.replace(before, after, 1), direct=True
                )

    def test_steady_regression_budget(self):
        for low, high, expected in (
            (-0.03, 0.049, Decision.PASS),
            (0.051, 0.12, Decision.CONFIRMED_REGRESSION),
            (-0.035, 0.083, Decision.INCONCLUSIVE),
            (0.05, 0.07, Decision.INCONCLUSIVE),
            (-0.01, 0.05, Decision.INCONCLUSIVE),
            (1.05 - 1, 1.05 - 1, Decision.INCONCLUSIVE),
        ):
            self.assertEqual(classify(low, high), expected)
            self.assertEqual(classify(-high, -low, throughput=True), expected)
        with self.assertRaises(ValueError):
            classify(0.10, 0.01)
        self.assertEqual([d.exit_code() for d in Decision], [0, 2, 1])

    def test_paired_gate(self):
        order = paired_order("0 1 1 0 " * 10)
        values = [
            (100 + 2 * (i // 2)) * (1.06 if arm else 1) for i, arm in enumerate(order)
        ]
        low, high = paired_interval(values, order)
        self.assertAlmostEqual(low, 0.06)
        self.assertAlmostEqual(high, 0.06)
        for bad in ("0 1 " * 20, "1 0 0 1 " * 9, "1 1 0 0 " * 10):
            with self.assertRaises(ValueError):
                paired_order(bad)
        with self.assertRaises(ValueError):
            paired_interval(values[:-1], order)

    def test_paired_timing_excludes_diagnostic_and_wrong_seed(self):
        text = (
            "info: dense posting checkpoint published generation=2 kind=full "
            "wal_tail_bytes=0 edge_hint_bytes=4096 compact_hint_bytes=0\n"
            "benchmark_exit=0\n"
        )
        validate_trial(text, 1)
        with self.assertRaises(ValueError):
            validate_trial(text, 0)
        for bad in (
            text.replace("exit=0", "exit=1"),
            text + "quick_live phase=closed bytes=0",
            text + "quick_edges seed=true delta=true",
        ):
            with self.assertRaises(ValueError):
                validate_trial(bad, 1)

    def test_invalid_receipts(self):
        good = receipt()
        for bad in (
            good.replace("consolidated=8192", "consolidated=8191"),
            good.replace("debt_leaves=0", "debt_leaves=1"),
            good.replace("rows=6144", "rows=8192"),
            good.replace("life_complete", "incomplete"),
            good.replace(
                "ordered_hash=abc\nlife_complete", "ordered_hash=cab\nlife_complete"
            ),
            good.replace("query=2 hits=", "query=3 hits="),
            receipt(1),
            receipt(overlap=0),
        ):
            with self.assertRaises(ValueError):
                lifecycle(log(bad), 4096, 0)

    def test_real_inputs_must_match(self):
        def real(arm, digest):
            return log(
                receipt(arm).replace(
                    "driver=1",
                    f"driver=1 dims=1536\nquick_input rows=8192 dims=1536 queries=256 hash={digest}",
                )
            )

        with self.assertRaises(ValueError):
            lifecycle(log(receipt().replace("driver=1", "driver=1 dims=1536")), 4096, 0)
        with self.assertRaises(ValueError):
            compare_lifecycle(
                SimpleNamespace(
                    control=real(0, "ab"),
                    candidate=real(1, "cd"),
                    rows=4096,
                    rollback=None,
                    budget_pp=0.5,
                )
            )

    def test_invalid_instrumentation(self):
        for header in (
            " dims=1536\nquick_input rows=8192 dims=128 queries=256 hash=aa",
            "\nquick_allocator process=unknown",
            "\nquick_allocator process=true\nquick_allocator process=true",
        ):
            with self.assertRaises(ValueError):
                lifecycle(
                    log(receipt().replace("driver=1", "driver=1" + header)), 4096, 0
                )

    def test_pair_only_overlapping_queries(self):
        args = SimpleNamespace(
            control=log(receipt()),
            candidate=log(receipt(1, 5)),
            rows=4096,
            rollback=None,
            budget_pp=0.5,
        )
        with redirect_stdout(io.StringIO()) as out:
            compare_lifecycle(args)
        self.assertIn("consolidating paired_queries=2 ", out.getvalue())
        with self.assertRaises(ValueError):
            args.candidate = log(receipt(1).replace("driver=1", "driver=2"))
            compare_lifecycle(args)
        with (
            redirect_stdout(io.StringIO()),
            self.assertRaisesRegex(SystemExit, "settled"),
        ):
            args.candidate = log(receipt(1, hits=7))
            compare_lifecycle(args)
