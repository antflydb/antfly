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
from passage_replacement_audit import (
    audit,
    compare_images,
    compare_matching,
    compare_proof,
)


def trial():
    summary = "1 passed; 0 skipped; 0 failed; 0 leaked."
    return f"""passage_replacement_quantization role=active bits=4
passage_replacement_quantization role=replacement bits=4
passage_replacement_schedule maintenance=true batch_size=128 batches=128
passage_reader_source replacement_seed
passage_scheduled_maintenance repair_turns=1 max_turn_ns=5
split_reuse members=10 decoded=8 exact_suffix=2
split_matching members=10 guarded=true groups=4 prefix=8 requested=3
split_diagnostic matching_rows
PASSAGE_REPLACEMENT batches=128 rows=16384 dims=768 frozen_shard=true accumulated=true applied_at_ack=20 writes_ns=1000 overlapping_reads=3 target=148 targeted_ns=108 catch_up_ns=110 broad_rank_one_ns=113
passage_write_acks batch_ns=[{",".join(["1"] * 128)}] p95_ns=1 p99_ns=1 max_ns=1
passage_replay_progress initial=20 last=148 target=148 advances=1 observed_ns=110 active_reads_to_last_advance=4
passage_freshness_probe kind=targeted_read attempts=2 first_match_ns=108
passage_freshness_probe kind=applied_sequence attempts=3 first_match_ns=110
passage_freshness_probe kind=broad_read attempts=2 first_match_ns=113
passage_active_reader successes=5 error=none
passage_replacement_verified projected_hits=100
passage_replay_io reads=123 bytes=503808
passage_process_close evicted_pages=10
passage_process_reopen open_ns=15 document_ns=10 applied=148 ordered_hbc_hits=100 default_hits=100
{summary}
{summary}
"""


def images(control):
    base = (
        trial()
        .replace(
            "split_matching members=10 guarded=true groups=4 prefix=8 requested=3",
            "split_exact_routing members=10",
        )
        .replace("split_diagnostic matching_rows", "")
    )
    if control:
        for t in ("108", "110", "113"):
            base = base.replace(t, t + "0")
        base = base.replace("reads=123", "reads=250")
    return (
        base
        + f"""passage_replay_cuts pre_dispatch=20 ack=148 after_resume=148
passage_write_sequences committed=[{",".join(map(str, range(21, 149)))}]
passage_replacement_images bytes=12 ns=15
passage_image_admission blocks=8 compact=8 redirect_directories={0 if control else 5} control={str(control).lower()}
antfly_bench_dense_matrix_load index=vec generation_vectors=10 native_payload_ns=40 native_redirects={0 if control else 5}
passage_image_results ordered_hbc={"a" * 64} timed={"b" * 64}
"""
    )


class AuditTest(unittest.TestCase):
    def test_proof_requires_order_even_at_equal_recall(self):
        base = images(False).split("passage_replacement_images")[0]
        base += "passage_source_deferrals counts=[" + ",".join(["0"] * 128) + "]\n"
        base += "passage_replacement_route timed=hbc\n"
        base += f"passage_replacement_order ordered_hbc={'a' * 64} timed={'b' * 64}\n"
        base += f"passage_oracle_order queries=32 digest={'c' * 64}\n"
        for i in range(32):
            base += f"split_recall ordinal={i} eligible={7680 if i % 2 else 8704} returned=100 hits10=1 hits100=3 search_ns=10\n"
        base += "split_recall_total queries=32 hits10=32 hits100=96\n"
        control = base + "passage_split_proof disabled=true\n"
        enabled = base + "antfly_bench_split_proof attempts=2 hits=1\n"
        self.assertTrue(compare_proof(control, enabled)["same_replay_window"])
        with self.assertRaises(ValueError):
            compare_proof(enabled, control)
        for bad in (
            *(enabled.replace(ch * 64, "d" * 64) for ch in "abc"),
            enabled.replace("ordinal=31 ", "ordinal=30 "),
            enabled.replace("timed=hbc", "timed=exact_native_filter"),
            enabled.replace("timed=hbc", "timed=unknown"),
            enabled.replace("attempts=2 hits=1", "attempts=2 hits=0"),
            enabled.replace("attempts=2 hits=1", "attempts=0 hits=1"),
            enabled.replace("hits100=96", "hits100=95"),
            enabled.replace("queries=32 digest", "queries=31 digest"),
        ):
            with self.assertRaises(ValueError):
                compare_proof(control, bad)

    def test_image_comparison_requires_matched_work_and_repeats(self):
        control, shared = images(True), images(False)
        pair = compare_images([control], [shared])
        self.assertTrue(pair["same_replay_window"])
        self.assertFalse(pair["repeated_improvement"])
        self.assertNotIn("a" * 64, str(pair))
        controls = [control, control.replace("reads=250", "reads=255")]
        for reads, success in ((124, True), (250, False)):
            second = shared.replace("reads=123", f"reads={reads}")
            result = compare_images(controls, [shared, second])
            self.assertEqual(result["repeated_improvement"], success)
        later = second.replace("148", "149")
        self.assertFalse(
            compare_images(controls, [shared, later])["same_replay_window"]
        )
        for bad in (control, shared):
            with self.assertRaisesRegex(ValueError, "storage treatment"):
                audit(bad, "default")
        for bad in (
            shared.replace("compact=8", "compact=7"),
            shared.replace("redirects=5", "redirects=0"),
            shared.replace("redirects=5", "redirects=11"),
            shared.replace("control=false", "control=true"),
            shared.replace("a" * 64, "c" * 64),
            shared.replace("b" * 64, "c" * 64),
            shared.replace("generation_vectors=10", "generation_vectors=11"),
            shared.replace("bytes=12 ", "bytes=11 "),
            shared.replace("passage_write_sequences", "unverified"),
            shared.replace("antfly_bench_dense_matrix_load", "absent"),
            shared + "passage_image_results truncated\n",
        ):
            with self.assertRaises(ValueError):
                compare_images([control], [bad])
        with self.assertRaises(ValueError):
            compare_images([control, control], [shared, shared])

    def test_matching_gap_totals_cannot_hide_distinct_commit_windows(self):
        def gap(log, position):
            rows = ",".join(str(i) for i in range(21, 150) if i != position)
            return log.replace("148", "149").replace(
                ",".join(map(str, range(21, 148))) + ",149", rows
            )

        control, shared = images(True), images(False)
        self.assertTrue(
            compare_images([gap(control, 40)], [gap(shared, 40)])["same_replay_window"]
        )
        self.assertFalse(
            compare_images([gap(control, 40)], [gap(shared, 41)])["same_replay_window"]
        )

    def test_routing_oracle_cannot_qualify(self):
        with self.assertRaisesRegex(ValueError, "routing oracle"):
            audit(
                trial() + "split_routing_check members=10 mismatches=0\n",
                "matching_rows",
            )

    def test_incomplete_split_population_cannot_qualify(self):
        for mode in ("matching_rows", "all_groups"):
            log = (
                trial()
                .replace("matching_rows", mode)
                .replace(
                    "split_matching members=10 guarded=true",
                    "split_route_budget members=10"
                    if mode == "all_groups"
                    else "split_matching members=10 guarded=true",
                )
            )
            audit(log, mode)
            truncated = f"split_reuse members=10 decoded=8\nsplit_diagnostic {mode}\n"
            with self.assertRaises(ValueError):
                audit(log + truncated, mode)

    def test_images_require_same_reopen_and_write_source(self):
        for field in ("cold_reopen", "supplied_plan"):
            control = images(True).replace("frozen_shard", f"{field}=true frozen_shard")
            shared = images(False).replace(
                "frozen_shard", f"{field}=false frozen_shard"
            )
            with self.assertRaises(ValueError):
                compare_images([control], [shared])

    def test_matrix_diagnostics_cannot_qualify(self):
        for marker in (
            "passage_split_proof disabled=true",
            "antfly_bench_split_member index=vec load=1 row=0",
        ):
            with self.assertRaises(ValueError):
                audit(trial() + marker + "\n", "matching_rows")
            with self.assertRaises(ValueError):
                compare_images([images(True)], [images(False) + marker + "\n"])

    def test_inventory_probe_cannot_qualify(self):
        with self.assertRaisesRegex(ValueError, "journal inventory"):
            audit(trial() + "passage_replay_inventory foreground=2\n", "matching_rows")

    def test_diagnostic_is_never_default(self):
        rows = trial()
        self.assertEqual(audit(rows, "matching_rows")["budget"]["requested"], 3)
        with self.assertRaises(ValueError):
            audit(rows, "default")
        default = rows.replace(
            "split_matching members=10 guarded=true groups=4 prefix=8 requested=3",
            "split_exact_routing members=10",
        ).replace("split_diagnostic matching_rows", "")
        self.assertEqual(audit(default, "default")["budget"]["requested"], 8)

    def test_exact_fallback_cannot_qualify_either_arm(self):
        fallback = (
            trial()
            .replace(
                "split_matching members=10 guarded=true groups=4 prefix=8 requested=3",
                "split_exact_routing members=10",
            )
            .replace(
                "split_diagnostic matching_rows",
                "split_diagnostic matching_rows_fallback",
            )
        )
        for mode in ("default", "matching_rows"):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                audit(fallback, mode)

    def test_deadline_controls_still_fail_release_audit(self):
        sample = trial()
        control = sample.replace(
            "split_matching members=10 guarded=true groups=4 prefix=8 requested=3",
            "split_exact_routing members=10",
        ).replace("split_diagnostic matching_rows", "")
        for t in ("108", "110", "113"):
            control = control.replace(t, "90000000" + t)
        control = control.replace("reads=123", "reads=245")
        control = (
            control.rstrip().rsplit("\n", 1)[0]
            + "\nFAIL (ReplacementObservationExceededDeadline)\n0 passed; 0 skipped; 1 failed; 0 leaked.\n"
        )
        controls = [control, control.replace("reads=245", "reads=246")]
        repeat = sample.replace("reads=123", "reads=124")
        with self.assertRaises(ValueError):
            audit(control, "default")
        checks = compare_matching(controls, [sample, repeat])
        self.assertFalse(checks["failed_controls"][0]["deadline_passed"])
        for bad in (
            sample,
            repeat.replace("reads=124", "reads=245"),
            repeat.replace("148", "149"),
            repeat.replace("frozen_shard", "cold_reopen=true frozen_shard"),
            repeat.replace("guarded=true groups=4", "guarded=false groups=10").replace(
                "requested=3", "requested=0"
            ),
        ):
            with self.assertRaises(ValueError):
                compare_matching(controls, [sample, bad])
        with self.assertRaises(ValueError):
            compare_matching(
                [control, control.replace("ExceededDeadline", "Other")],
                [sample, repeat],
            )

    def test_validate_primary_cut_when_present(self):
        sample = trial()
        cuts = "passage_replay_cuts pre_dispatch=20 ack=148 after_resume=148\n"
        with self.assertRaisesRegex(ValueError, "insufficient replay window"):
            audit(sample.replace("148", "147"), "matching_rows")
        self.assertIsNone(audit(sample, "matching_rows")["primary_cuts"])
        self.assertEqual(
            audit(sample + cuts, "matching_rows")["primary_cuts"]["ack"], 148
        )
        for bad in (
            cuts + cuts,
            cuts.replace("=20", "=19"),
            cuts.replace("ack=148", "ack=147"),
            cuts.replace("ack=148", "ack=149"),
            cuts.replace("after_resume=148", "after_resume=149"),
        ):
            with self.assertRaises(ValueError):
                audit(sample + bad, "matching_rows")

    def test_committed_writes_must_fit_replay_boundaries(self):
        log = (
            trial()
            .replace("target=148", "target=155")
            .replace("last=148", "last=155")
            .replace("applied=148", "applied=155")
        )
        cuts = "passage_replay_cuts pre_dispatch=20 ack=152 after_resume=155\n"
        seq = [*range(22, 86), *range(88, 152)]

        def record(values):
            return (
                "passage_write_sequences committed=["
                + ",".join(map(str, values))
                + "]\n"
            )

        observed = audit(log + cuts + record(seq), "matching_rows")
        self.assertEqual(
            observed["foreground"],
            dict(
                first=22, last=151, before_first=1, between=2, after_last=1, after_ack=3
            ),
        )

        def with_counts(counts):
            import json

            return audit(
                log
                + cuts
                + record(seq)
                + "passage_source_deferrals counts="
                + json.dumps(counts, separators=(",", ":"))
                + "\n",
                "matching_rows",
            )

        counts = [0] * 128
        counts[0], counts[64] = 1, 2
        self.assertEqual(
            with_counts(counts)["reservation_summary"],
            dict(deferred=3, deferred_batches=2, unassigned=4),
        )
        for invalid in (
            counts[1:],
            [False, *counts[1:]],
            [-1, *counts[1:]],
            [2, *counts[1:]],
            [1, 1, *counts[2:]],
        ):
            with self.assertRaisesRegex(ValueError, "deferrals"):
                with_counts(invalid)
        for invalid in (
            seq[:-1],
            [20, *seq[1:]],
            [*seq[:-1], 153],
            [*seq[:-1], 150],
            seq[::-1],
            ["true", *seq[1:]],
        ):
            with self.assertRaises(ValueError):
                audit(log + cuts + record(invalid), "matching_rows")
        with self.assertRaises(ValueError):
            audit(log + record(seq), "matching_rows")

    def test_fail_closed(self):
        for before, after in [
            ("last=148", "last=21"),
            ("replacement_seed", "other"),
            ("repair_turns=1", "repair_turns=0"),
            ("applied=148", "applied=20"),
            ("overlapping_reads=3", "overlapping_reads=0"),
            ("active_reads_to_last_advance=4", "active_reads_to_last_advance=0"),
            ("error=none", "error=timeout"),
            ("113", "90000000001"),
            ("bits=4", "bits=1"),
            ("ordered_hbc_hits=100", "ordered_hbc_hits=99"),
            ("projected_hits=100", "projected_hits=99"),
            ("p95_ns=1", "p95_ns=0"),
            ("[1,1,", "[1,"),
            ("1 passed;", "FAIL (Deadline)"),
        ]:
            with self.subTest(before=before), self.assertRaises(ValueError):
                audit(trial().replace(before, after), "matching_rows")
