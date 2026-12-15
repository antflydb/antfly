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
import json
import tempfile
import unittest
from pathlib import Path

from passage_eligibility_plan import extract
from passage_refinement_plan import footprint, plan, rankings, validate_replay


class RefinementPlanTest(unittest.TestCase):
    def setUp(self):
        self.lines = ["1 passed; 0 skipped; 0 failed; 0 leaked."]
        for q in range(8):
            self.lines.extend(
                [
                    f"passage_leaf ordinal={q} slot=5 posting=3 directory_rows=9",
                    f"passage_plane ordinal={q} posting=3 rows=11 bits=4 code_bytes=4224 factor_bytes=88",
                    f"passage_refine ordinal={q} posting=3 row=10",
                    f"passage_refine_total ordinal={q} scored=11 refined=1 reranked=1 fallbacks=0",
                    f'passage_frozen_phases ordinal={q} warm=false profile={{"hbc_native_leaf_scan_hits":1}}',
                ]
            )
            for warm in ("true", "false"):
                self.lines.append(
                    f"passage_frozen_query ordinal={q} warm={warm} outcome=ok"
                )
                self.lines.append(
                    f"passage_db_recall ordinal={q} bits=4 warm={warm} overlap=97 digest=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                )

    def test_extent_requires_consistent_pinned_slots(self):
        for q in range(8):
            self.lines.extend(
                [
                    f"passage_eligible ordinal={q} posting=3 start=0 mask=400",
                    f"passage_filter_total ordinal={q} eligible=1 candidates=11 rejected=10",
                    f"passage_extent ordinal={q} posting=3 slot=5 offset=750 bytes=6800",
                ]
            )
        data, _ = extract(self.lines)
        self.assertEqual(data["queries"][0]["extents"], [[3, 5, 750, 6800]])
        with self.assertRaises(ValueError):
            extract(self.lines[:-1])
        with self.assertRaises(ValueError):
            extract(
                [line.replace("slot=5 offset", "slot=2 offset") for line in self.lines]
            )

    def test_overlay_extents_are_relative_to_independent_directories(self):
        for q in range(8):
            self.lines.extend(
                [
                    f"passage_eligible ordinal={q} posting=3 start=0 mask=400",
                    f"passage_filter_total ordinal={q} eligible=1 candidates=11 rejected=10",
                    f"passage_extent ordinal={q} posting=3 slot=0 offset=64 bytes=6800",
                ]
            )
        lines = [
            line.replace("slot=5", "slot=0")
            .replace("directory_rows=9", "directory_rows=1")
            .replace("posting=3", "posting=4" if "ordinal=0 " in line else "posting=3")
            for line in self.lines
        ]
        data, _ = extract(lines)
        self.assertEqual(data["rows"], 22)
        self.assertEqual(data["queries"][0]["extents"], [[4, 0, 64, 6800]])

    def test_shared_straddling_row(self):
        data, _ = plan(self.lines)
        self.assertEqual(11, data["rows"])
        self.assertEqual(2, footprint(data, 4)["blocks"])
        self.assertEqual(4312, footprint(data, 4)["touched_bytes"])
        self.assertEqual(16, len(rankings(self.lines)))

    def test_inconsistent_capture(self):
        for before, after in [
            ("row=10", "row=11"),
            ("refined=1", "refined=2"),
            ("code_bytes=4224", "code_bytes=3168"),
            ("fallbacks=0", "fallbacks=1"),
            ("slot=5", "slot=4"),
            ("outcome=ok", "outcome=error"),
        ]:
            lines = self.lines.copy()
            i = next(i for i, line in enumerate(lines) if before in line)
            lines[i] = lines[i].replace(before, after)
            with self.subTest(before=before), self.assertRaises(ValueError):
                plan(lines)

    def test_order_mismatch(self):
        self.lines[-1] = self.lines[-1].replace(
            "digest=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "digest=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        )
        with self.assertRaises(ValueError):
            rankings(self.lines)

    def test_replay_rejects_different_plans_and_extra_warm_io(self):
        data, _ = plan(self.lines)
        for query in data["queries"]:
            query["selected"].insert(0, 1)
        other_data = {
            **data,
            "queries": [{**query, "selected": [2, 10]} for query in data["queries"]],
        }
        self.assertEqual(footprint(data, 4), footprint(other_data, 4))
        digest = hashlib.sha256(json.dumps(data).encode()).hexdigest()
        other_digest = hashlib.sha256(json.dumps(other_data).encode()).hexdigest()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for width, mode in (
                (8, "eager"),
                (8, "selective"),
                (1, "selective"),
                (8, "sparse"),
            ):
                for kib in (4, 16, 64, 256):
                    log = root / f"replay-{width}-{mode}-{kib}.log"
                    tag = f"REFINE mode={mode} kib={kib} callers={width}"
                    checked = 4096 if mode == "sparse" and kib == 4 else 4312
                    log.write_text(
                        f"REFINE_PLAN sha256={digest} column=refinement\n"
                        f"{tag} warm=false checked={checked} reads=1 bytes=8192\n"
                        f"{tag} warm=true checked=0 reads=0 bytes=0\n"
                        f"REFINE_HASH bytes={checked}\nAll 1 tests passed.\n"
                    )
            self.assertEqual(len(validate_replay(root, data, digest)), 16)
            with self.assertRaisesRegex(ValueError, "plan identity or column"):
                validate_replay(root, other_data, other_digest)
            receipt = log.read_text()
            log.write_text(receipt.replace("column=refinement", "column=sign"))
            with self.assertRaisesRegex(ValueError, "plan identity or column"):
                validate_replay(root, data, digest)
            log.write_text(receipt.replace("reads=0", "reads=1"))
            with self.assertRaisesRegex(ValueError, "physical reads"):
                validate_replay(root, data, digest)

    def test_eligibility_masks(self):
        from passage_eligibility_plan import extract, groups

        lines = self.lines.copy()
        for q in range(8):
            lines += [
                f"passage_filter_total ordinal={q} eligible=1 candidates=11 rejected=10",
                f"passage_eligible ordinal={q} posting=3 start=0 mask=400",
            ]
        data, _ = extract(lines)
        g = groups(data, 4)
        self.assertEqual(
            (g["visits"], g["empty"], g["unique_skipped_rows"]), (24, 16, 8)
        )
        for bad in ("800", "200", "0"):
            with self.assertRaises(ValueError):
                extract(lines[:-1] + [lines[-1].replace("mask=400", "mask=" + bad)])
        with self.assertRaises(ValueError):
            extract(lines[:-1])
        with self.assertRaises(ValueError):
            extract(lines + [lines[-1]])

    def test_subgroup_union_preserves_leaf_boundaries(self):
        from passage_eligibility_plan import expand_groups, groups

        spans = [[0, 17], [17, 4]]
        queries = [
            {"spans": spans, "eligible": [16]},
            {"spans": spans, "eligible": [17]},
        ]
        data = {"queries": queries}
        stats = groups(data, 16)
        self.assertEqual(stats["unique_skipped_rows"], 16)
        self.assertEqual(stats["skipped_rows"], 37)
        expand_groups(data, 16)
        self.assertEqual(queries[0]["eligible"], [16])
        self.assertEqual(queries[1]["eligible"], [17, 18, 19, 20])

    def test_four_bit_oracle_uses_rerank_counts_and_rejects_duplicates(self):
        from passage_scope_oracle import four_bit_capture

        manifest = [{"ordinal": q, "candidates": 2, "vector": [1]} for q in range(8)]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace"
            lines = self.lines + [
                f"passage_shortlist ordinal={q} ids=[7]" for q in range(8)
            ]
            path.write_text("\n".join(lines))
            capture, ranked = four_bit_capture(manifest, path)
            self.assertEqual(capture["queries"][0]["rows"], [{"id": 7}])
            self.assertEqual(ranked["0"], "a" * 64)
            self.assertEqual(manifest[0]["candidates"], 2)
            path.write_text("\n".join(lines + [lines[-1]]))
            with self.assertRaisesRegex(ValueError, "duplicate"):
                four_bit_capture(manifest, path)
            path.write_text("\n".join(lines[:-1]))
            with self.assertRaisesRegex(ValueError, "incomplete shortlist"):
                four_bit_capture(manifest, path)
