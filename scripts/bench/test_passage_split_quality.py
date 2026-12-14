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

import unittest
from passage_split_quality import compare, receipts


def make_log(seed, reuse):
    lines = ["split_reuse members=10 decoded=8 exact_suffix=2"] if reuse else []
    for phase in range(2):
        for index in range(72):
            scope = index // 9
            lines.append(
                f"split_quality order={seed} pass={phase} ordinal={index} scope={scope} "
                f"tenant={scope % 2} held_out={str(index % 9 != 0).lower()} hits10=7 hits100={84 + reuse}"
            )
    return "\n".join(lines + ["1 passed; 0 skipped; 0 failed; 0 leaked."])


class SplitQuality(unittest.TestCase):
    def test_mutations_require_both_targeted_passes(self):
        log = make_log(17, True)
        changes = "".join(
            f"split_mutations pass={phase} moved_tenant=128 deleted=64 inserted=64 targeted=512\n"
            for phase in range(2)
        )
        self.assertEqual(receipts(changes + log, 17, True, mutations=True)[0], 1)
        for bad in (
            log,
            changes.splitlines(keepends=True)[0] + log,
            changes.replace("targeted=512", "targeted=510") + log,
        ):
            with self.assertRaises(ValueError):
                receipts(bad, 17, True, mutations=True)
        with self.assertRaises(ValueError):
            receipts(changes + log, 17, True)

    def test_paired_orders_and_probe_groups(self):
        result = compare({k: (make_log(k, False), make_log(k, True)) for k in (17, 31)})
        self.assertEqual(result[17]["questions"]["at100"], [672, 680])
        self.assertEqual(result[31]["held_out_pages"]["n"], 64)
        self.assertEqual(result[31]["tenant_0"]["n"], 36)
        self.assertEqual(result[17]["scope_7"]["n"], 9)

    def test_reject_bad_control_and_reopen(self):
        text = make_log(17, True)
        for bad in (
            text.replace("hits100=85", "hits100=84", 1),
            text.replace("split_reuse", "skipped"),
            text.replace("pass=1", "pass=2"),
            text.replace("ordinal=7 ", "ordinal=6 "),
            text.replace("hits10=7", "hits10=11"),
            text.replace("1 passed", "0 passed"),
        ):
            with self.assertRaises(ValueError):
                receipts(bad, 17, True)
        with self.assertRaises(ValueError):
            receipts(text, 17, False)

    def test_reject_unpaired_tenant(self):
        pairs = {k: (make_log(k, False), make_log(k, True)) for k in (17, 31)}
        a, b = pairs[31]
        pairs[31] = (a, b.replace("tenant=0", "tenant=1"))
        with self.assertRaises(ValueError):
            compare(pairs)
