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

from check_hbc_split import compare_lifecycle, lifecycle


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
