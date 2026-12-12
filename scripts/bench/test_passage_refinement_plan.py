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

import tempfile
import unittest
from pathlib import Path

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

    def test_replay_rejects_extra_warm_io(self):
        data, _ = plan(self.lines)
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
                    log.write_text(
                        f"{tag} warm=false checked=4312 reads=1 bytes=8192\n"
                        f"{tag} warm=true checked=0 reads=0 bytes=0\n"
                        "REFINE_HASH bytes=4312\nAll 1 tests passed.\n"
                    )
            self.assertEqual(len(validate_replay(root, data)), 16)
            log.write_text(log.read_text().replace("reads=0", "reads=1"))
            with self.assertRaises(ValueError):
                validate_replay(root, data)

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
