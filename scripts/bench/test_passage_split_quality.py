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
from passage_split_mirror import require_matching, verify as verify_mirrors
from passage_split_quality import (
    boundary_ties,
    clustered_recall,
    compare,
    expand_questions,
    guarded_routing,
    matching_budget,
    receipts,
    synthetic,
)


def make_log(seed, reuse):
    lines = ["split_reuse members=10 decoded=8 exact_suffix=2"] if reuse else []
    lines.append("split_quality_fixture sha256=" + "a" * 64)
    for phase in range(2):
        for index in range(72):
            scope = index // 9
            lines.append(
                f"split_rank order={seed} pass={phase} ordinal={index} sha256="
                + "b" * 64
            )
            lines.append(
                f"split_quality order={seed} pass={phase} ordinal={index} scope={scope} "
                f"tenant={scope % 2} held_out={str(index % 9 != 0).lower()} hits10=7 hits100={84 + reuse}"
            )
    return "\n".join(lines + ["1 passed; 0 skipped; 0 failed; 0 leaked.", ""])


class SplitQuality(unittest.TestCase):
    def test_guarded_routing_requires_eligible_split(self):
        reuse = "split_reuse members=10 decoded=8 exact_suffix=2\n"
        guard = "split_exact_routing members=10\n"
        self.assertEqual(
            guarded_routing(reuse + guard + reuse),
            {"eligible": 2, "guarded": 1, "prefix": 16, "requested": 8},
        )
        for bad in (guard, reuse + guard * 2, reuse + guard.replace("10", "9")):
            with self.assertRaises(ValueError):
                guarded_routing(bad)
        with self.assertRaises(ValueError):
            guarded_routing(reuse + guard, diagnostic="unguarded_route")

    def test_effort_requires_exactly_one_explicit_marker(self):
        base = make_log(17, True)
        marker = "split_effort value=0.55\n"
        self.assertEqual(receipts(marker + base, 17, True, effort=0.55)[0], 1)
        with self.assertRaisesRegex(ValueError, "effort"):
            receipts(marker + base, 17, True)
        for bad in (base, marker * 2 + base, marker.replace("55", "56") + base):
            with self.assertRaisesRegex(ValueError, "effort"):
                receipts(bad, 17, True, effort=0.55)

    def test_mirrored_oracles_separate_foreign_exact_ties(self):
        sample = synthetic(7, mirrored=True)
        rows = sample["rows"]
        for scope in range(0, 8, 2):
            left, right = sample["probes"][scope : scope + 2]
            self.assertEqual(left["vector"], right["vector"])
            self.assertNotEqual(left["tenant"], right["tenant"])
            for key in ("oracle", "ties10", "ties100"):
                self.assertTrue(set(left[key]).isdisjoint(right[key]))
                for probe in (left, right):
                    self.assertTrue(
                        all(rows[i]["tenant"] == probe["tenant"] for i in probe[key])
                    )
                self.assertEqual(
                    [rows[i]["vector"] for i in left[key]],
                    [rows[i]["vector"] for i in right[key]],
                )

    def test_synthetic_scopes_and_cutoffs(self):
        sample = synthetic(512)
        self.assertEqual(len(sample["rows"]), 4096)
        self.assertEqual(len(sample["probes"]), 8)
        for p in sample["probes"]:
            expected = [
                i
                for i, r in enumerate(sample["rows"])
                if r["scopes"] == 1 << p["scope"]
            ]
            self.assertEqual(len(expected), 512)
            self.assertEqual(expected, p["ties10"])
            self.assertEqual(expected, p["ties100"])
            self.assertEqual(expected[:100], p["oracle"])
            self.assertTrue(
                all(sample["rows"][i]["tenant"] == p["tenant"] for i in expected)
            )
        for invalid in (0, 513):
            with self.assertRaises(ValueError):
                synthetic(invalid)

    def test_mirrored_comparison_requires_three_distinct_treatments(self):
        log = make_log(17, True)
        logs = {
            "exact": make_log(17, False),
            "default": log + "split_exact_routing members=10\n",
            "matching_rows": log
            + "split_routing_check members=10 mismatches=0\n"
            + "split_matching members=10 guarded=true groups=4 prefix=8 requested=2\nsplit_diagnostic matching_rows\n",
        }

        def check():
            return verify_mirrors(logs, 17, False, None, "a" * 64)

        require_matching(check())
        self.assertEqual(check()["verified_routing_rows"], 10)
        self.assertEqual(check()["changed_from_default"], 0)
        self.assertEqual(check()["ordered_changes_from_default"]["matching_rows"], 0)
        original = logs["matching_rows"]
        tag = "ordinal=0 sha256=" + "b" * 64
        changed = "ordinal=0 sha256=" + "c" * 64
        logs["matching_rows"] = original.replace(tag, changed)
        self.assertEqual(check()["changed_from_default"], 0)
        self.assertEqual(check()["ordered_changes_from_default"]["matching_rows"], 1)
        with self.assertRaisesRegex(ValueError, "changed scoped"):
            require_matching(check())
        logs["matching_rows"] = original.replace("hits10=7", "hits10=6")
        self.assertEqual(check()["changed_from_default"], 72)
        for bad in (
            logs["default"],
            original.replace("mismatches=0", "mismatches=1"),
            original.replace(
                "split_routing_check members=10", "split_routing_check members=9"
            ),
            original.replace("split_routing_check", "unchecked"),
            original.replace(tag, changed, 1),
            original.replace(tag, "ordinal=1 sha256=" + "b" * 64),
            original.replace(tag, ""),
            original + "split_rank truncated\n",
            original.replace("a" * 64, "f" * 64),
            original.replace(
                "guarded=true groups=4", "guarded=false groups=10"
            ).replace("requested=2", "requested=0"),
        ):
            logs["matching_rows"] = bad
            with self.assertRaises(ValueError):
                check()

    def test_matching_rows_are_never_default_receipts(self):
        log = make_log(17, True)
        row = "split_matching members=10 guarded=true groups=4 prefix=8 requested=2\n"
        marker = "split_diagnostic matching_rows\n"
        receipts(log + row + marker, 17, True, diagnostic="matching_rows")
        self.assertEqual(matching_budget(log + row)["requested"], 2)
        with self.assertRaises(ValueError):
            receipts(log + row, 17, True)
        for invalid in (
            "",
            row + row,
            row.replace("true", "false"),
            row.replace("requested=2", "requested=1"),
            row.replace("groups=4", "groups=2"),
        ):
            with self.assertRaises(ValueError):
                receipts(log + invalid + marker, 17, True, diagnostic="matching_rows")
        receipts(
            log
            + row.replace("true groups=4", "false groups=10").replace(
                "requested=2", "requested=0"
            )
            + marker,
            17,
            True,
            diagnostic="matching_rows",
        )

    def test_routing_requests_must_match_the_declared_mode(self):
        log = make_log(17, True)
        for mode, reads in [
            ("batch_route", 0),
            ("guard_route", 8),
            ("representative_route", 5),
            ("all_groups", 5),
        ]:
            diagnostic = (
                f"split_route_budget members=10 groups=7 prefix=8 requested={reads}\n"
                f"split_diagnostic {mode}\n"
            )
            self.assertEqual(
                receipts(log + diagnostic, 17, True, diagnostic=mode)[0], 1
            )
            for bad in (
                diagnostic.replace("prefix=8", "prefix=9"),
                diagnostic.replace(f"requested={reads}", "requested=9"),
                diagnostic.splitlines(keepends=True)[1],
            ):
                with self.assertRaises(ValueError):
                    receipts(log + bad, 17, True, diagnostic=mode)

    def test_low_duplication_keeps_threshold_control_inactive(self):
        log = make_log(17, True)
        for mode, reads in [("representative_route", 0), ("all_groups", 7)]:
            row = (
                f"split_route_budget members=10 groups=9 prefix=8 requested={reads}\n"
                f"split_diagnostic {mode}\n"
            )
            receipts(log + row, 17, True, diagnostic=mode)
            with self.assertRaises(ValueError):
                receipts(
                    log + row.replace(f"requested={reads}", f"requested={7 - reads}"),
                    17,
                    True,
                    diagnostic=mode,
                )

    def test_diagnostic_is_separate_from_default(self):
        normal = make_log(17, True)
        marker = "split_diagnostic exact_route\n"
        self.assertEqual(
            receipts(marker + normal, 17, True, diagnostic="exact_route")[0], 1
        )
        for prefix, mode in [
            ("", "exact_route"),
            (marker, None),
            (marker, "fresh_children"),
            (marker * 2, "exact_route"),
        ]:
            with self.assertRaises(ValueError):
                receipts(prefix + normal, 17, True, diagnostic=mode)

    def test_boundary_ties_include_both_sides_of_cutoff(self):
        ranked = [(0, 3), (1, 5), (1, 8), (1, 9), (2, 1)]
        for k in (1, 4, 5):
            self.assertEqual(boundary_ties(ranked, k), [])
        for k in (2, 3):
            self.assertEqual(boundary_ties(ranked, k), [5, 8, 9])

    def test_clustered_recall_pairs_all_variants_and_orders(self):
        probes = [
            dict(
                scope=i // 9,
                tenant=i // 9 % 2,
                held_out=False,
                vector=[float(i % 3)] * 768,
            )
            for i in range(72)
        ]
        pairs = {
            k: tuple(
                make_log(k, reuse).replace("held_out=true", "held_out=false")
                for reuse in (False, True)
            )
            for k in (17, 31)
        }
        report = clustered_recall(pairs, probes, draws=100)
        self.assertEqual(report[100]["questions"], 3)
        self.assertEqual(report[100]["paired_pp_95"], [1.0, 1.0])
        self.assertEqual(report[10]["paired_pp_95"], [0.0, 0.0])
        raised = {
            k: (a, "split_effort value=0.55\n" + b) for k, (a, b) in pairs.items()
        }
        with self.assertRaisesRegex(ValueError, "effort"):
            clustered_recall(raised, probes, draws=100)
        tuned = clustered_recall(raised, probes, draws=100, efforts=(None, 0.55))
        self.assertEqual(tuned[10]["efforts"], [0.5, 0.55])
        self.assertNotIn("default_pct", tuned[10])
        self.assertEqual(tuned[10]["reuse_pct"], report[10]["default_pct"])
        diagnostics = {
            k: (a, "split_diagnostic exact_route\n" + b) for k, (a, b) in pairs.items()
        }
        with self.assertRaises(ValueError):
            clustered_recall(diagnostics, probes, draws=100)
        result = clustered_recall(
            diagnostics, probes, diagnostic="exact_route", draws=100
        )
        self.assertNotIn("default_pct", result[10])
        self.assertEqual(result[100]["exact_route_pct"], report[100]["default_pct"])

    def test_expanded_questions_require_known_predicates_and_anchors(self):
        queries = [
            dict(
                phase="after-schema-change",
                a=[float(i % 90 + 1)] + [1.0] * 767,
                tenant="public",
                filter=None,
            )
            for i in range(408)
        ]
        scoped = dict(
            queries=[dict(tenant="public", ordinal=0, vector=queries[0]["a"])]
        )
        fixture = dict(
            rows=[
                dict(tenant=0, scopes=1, vector=[1.0] + [float(i + 2)] * 767)
                for i in range(100)
            ],
            probes=[dict(vector=queries[0]["a"], scope=0, tenant=0, held_out=False)],
        )
        queries[0]["tenant"] = "other"
        with self.assertRaisesRegex(ValueError, "anchor"):
            expand_questions(fixture, scoped, queries)
        queries[0]["tenant"] = "public"
        queries[1]["filter"] = {"field": "extra", "equals": 1}
        with self.assertRaisesRegex(ValueError, "unrepresented"):
            expand_questions(fixture, scoped, queries)

    def test_receipt_matches_each_planned_scope_on_both_passes(self):
        probes = [dict(scope=i, tenant=i % 2, held_out=False) for i in range(8)]
        log = (
            "\n".join(
                f"split_quality order=17 pass={phase} ordinal={i} scope={i} "
                f"tenant={i % 2} held_out=false hits10=8 hits100=80"
                for phase in range(2)
                for i in range(8)
            )
            + "\n1 passed; 0 skipped; 0 failed; 0 leaked."
        )
        self.assertEqual(len(receipts(log, 17, False, probes=probes)[1]), 8)
        for bad in (
            log.replace("tenant=0", "tenant=1"),
            log.replace("scope=0", "scope=1"),
            log.replace("held_out=false", "held_out=true"),
            "\n".join(log.splitlines()[:-2] + log.splitlines()[-1:]),
        ):
            with self.assertRaises(ValueError):
                receipts(bad, 17, False, probes=probes)
        with self.assertRaises(ValueError):
            receipts(log, 17, False, probes=probes + probes)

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
            "split_quality order=truncated\n" + text,
            text.replace("hits100=85", "hits100=84", 1),
            text.replace("split_reuse", "skipped"),
            text.replace("pass=1", "pass=2"),
            text.replace("ordinal=7 ", "ordinal=6 "),
            text.replace("hits10=7", "hits10=11"),
            text.replace("1 passed", "0 passed"),
            text.replace("1 passed", "11 passed"),
            text + "\n1 passed; 0 skipped; 0 failed; 0 leaked.",
        ):
            with self.assertRaises(ValueError):
                receipts(bad, 17, True)
        with self.assertRaises(ValueError):
            receipts(text, 17, False)

    def test_reject_mismatched_corpora_and_oracles(self):
        pairs = {k: (make_log(k, False), make_log(k, True)) for k in (17, 31)}
        a, b = pairs[31]
        changed = b.replace("a" * 64, "b" * 64)
        for other in (a, a.replace("a" * 64, "b" * 64)):
            with self.assertRaisesRegex(ValueError, "unpaired quality fixtures"):
                compare({**pairs, 31: (other, changed)})

    def test_reject_unpaired_tenant(self):
        pairs = {k: (make_log(k, False), make_log(k, True)) for k in (17, 31)}
        a, b = pairs[31]
        pairs[31] = (a, b.replace("tenant=0", "tenant=1"))
        with self.assertRaises(ValueError):
            compare(pairs)
