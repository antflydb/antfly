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

"""Unit tests for score.py against tiny hand-computed RTTMs.

Every expected DER/JER value in this file is derived by hand in a comment
next to the test, following the definitions documented in score.py's module
docstring, so a regression in the scoring math is caught even though there is
no independent reference implementation in the dependency set.
"""

import math

import pytest

from score import Segment, parse_rttm, parse_uem, score_uri, write_rttm


def seg(speaker, start, end):
    return Segment(speaker, start, end)


def approx(value, expected, tol=1e-6):
    assert math.isclose(value, expected, abs_tol=tol), (value, expected)


def test_perfect_match_zero_der_zero_jer():
    ref = [seg("A", 0, 10), seg("B", 10, 20)]
    hyp = [seg("X", 0, 10), seg("Y", 10, 20)]
    result = score_uri("f", ref, hyp, collar=0.0)
    approx(result.der, 0.0)
    approx(result.jer, 0.0)
    assert result.num_ref_speakers == 2
    assert result.num_hyp_speakers == 2
    assert result.speakers_matched == 2


def test_missed_speech_tail_of_each_turn():
    # Hypothesis only covers the first half of each 10 s reference turn.
    # Missed = 5s (end of A) + 5s (end of B) = 10s out of a 20s total.
    ref = [seg("A", 0, 10), seg("B", 10, 20)]
    hyp = [seg("X", 0, 5), seg("Y", 10, 15)]
    result = score_uri("f", ref, hyp, collar=0.0)
    approx(result.total, 20.0)
    approx(result.missed, 10.0)
    approx(result.false_alarm, 0.0)
    approx(result.confusion, 0.0)
    approx(result.der, 0.5)
    # Jaccard(A,X) = 5/10 = 0.5, Jaccard(B,Y) = 5/10 = 0.5 -> JER = 0.5.
    approx(result.jer, 0.5)


def test_false_alarm_outside_reference_extent():
    # A spurious hypothesis speaker fires after the reference ends; the
    # default scoring region spans the union of ref and hyp, so it counts.
    ref = [seg("A", 0, 10), seg("B", 10, 20)]
    hyp = [seg("X", 0, 10), seg("Y", 10, 20), seg("Z", 20, 25)]
    result = score_uri("f", ref, hyp, collar=0.0)
    approx(result.total, 20.0)
    approx(result.missed, 0.0)
    approx(result.false_alarm, 5.0)
    approx(result.confusion, 0.0)
    approx(result.der, 0.25)
    # Z never matches a reference speaker, so it does not affect JER.
    approx(result.jer, 0.0)


def test_speaker_confusion_mid_turn():
    # One reference turn, two hypothesis speakers split it unevenly.
    # Mapping (by overlap) sends A -> P (7s > 3s); the last 3s score as
    # confusion: 3 / 10 = 0.3 DER.
    ref = [seg("A", 0, 10)]
    hyp = [seg("P", 0, 7), seg("Q", 7, 10)]
    result = score_uri("f", ref, hyp, collar=0.0)
    approx(result.total, 10.0)
    approx(result.missed, 0.0)
    approx(result.false_alarm, 0.0)
    approx(result.confusion, 3.0)
    approx(result.der, 0.3)
    # Jaccard(A,P) = 7/10 = 0.7 is the better JER mapping than Jaccard(A,Q)
    # = 3/10 = 0.3, so JER = 1 - 0.7 = 0.3.
    approx(result.jer, 0.3)


def test_collar_removes_a_boundary_only_error():
    # A single turn boundary at t=10 where the hypothesis switches speaker
    # 0.1s late. Without a collar that 0.1s is pure confusion: 0.1/20=0.005.
    ref = [seg("A", 0, 10), seg("B", 10, 20)]
    hyp = [seg("X", 0, 10.1), seg("Y", 10.1, 20)]

    uncollared = score_uri("f", ref, hyp, collar=0.0)
    approx(uncollared.der, 0.1 / 20)

    # A 0.25s collar excludes [9.875, 10.125], which fully contains the
    # error, and also trims collar windows at the file start/end
    # ([0,0.125] and [19.875,20]). Remaining scored region: 20 - 0.125
    # (start) - 0.25 (middle) - 0.125 (end) = 19.5s, with every remaining
    # instant correctly matched, so DER and JER are both exactly 0.
    collared = score_uri("f", ref, hyp, collar=0.25)
    approx(collared.total, 19.5)
    approx(collared.der, 0.0)
    approx(collared.jer, 0.0)


def test_overlap_scored_by_default_and_correctly_matched():
    # Two reference speakers overlap for 5s; hypothesis predicts the overlap
    # exactly with two speakers of its own. No errors should be introduced
    # by handling N_ref(t) == 2.
    ref = [seg("A", 0, 10), seg("B", 5, 15)]
    hyp = [seg("P", 0, 10), seg("Q", 5, 15)]
    result = score_uri("f", ref, hyp, collar=0.0)
    approx(result.total, 20.0)  # 10 + 10, overlap double-counted
    approx(result.der, 0.0)
    approx(result.jer, 0.0)


def test_overlap_with_one_missed_concurrent_speaker():
    # Same overlapping reference, but the hypothesis only ever emits one
    # speaker (it never predicts the second, concurrent voice).
    ref = [seg("A", 0, 10), seg("B", 5, 15)]
    hyp = [seg("P", 0, 10)]
    result = score_uri("f", ref, hyp, collar=0.0)
    approx(result.total, 20.0)
    # [0,5): A alone, matched by P -> 0 error.
    # [5,10): A and B both active, only P (==A's match) active -> B's 5s
    #         of concurrent speech is missed.
    # [10,15): B alone, no hyp active -> another 5s missed.
    approx(result.missed, 10.0)
    approx(result.false_alarm, 0.0)
    approx(result.confusion, 0.0)
    approx(result.der, 0.5)
    # JER mapping has only one hypothesis speaker to assign; it is better
    # spent on A (Jaccard 1.0) than B (Jaccard 5/15), so B is unmatched
    # (Jaccard 0, error 1). JER = mean(0, 1) = 0.5.
    approx(result.jer, 0.5)


def test_no_overlap_scored_drops_concurrent_intervals():
    ref = [seg("A", 0, 10), seg("B", 5, 15)]
    hyp = [seg("P", 0, 10), seg("Q", 5, 15)]
    result = score_uri("f", ref, hyp, collar=0.0, overlap_scored=False)
    # Only [0,5) and [10,15) remain scored (5s of A alone, 5s of B alone);
    # both are perfectly matched.
    approx(result.total, 10.0)
    approx(result.der, 0.0)


def test_empty_hypothesis_is_all_missed():
    ref = [seg("A", 0, 10)]
    result = score_uri("f", ref, [], collar=0.0)
    approx(result.total, 10.0)
    approx(result.missed, 10.0)
    approx(result.der, 1.0)
    approx(result.jer, 1.0)


def test_uem_restricts_scoring_region():
    # A false alarm outside the UEM must not be scored.
    ref = [seg("A", 0, 10)]
    hyp = [seg("A", 0, 10), seg("B", 20, 25)]
    restricted = score_uri("f", ref, hyp, uem=[(0.0, 10.0)], collar=0.0)
    approx(restricted.der, 0.0)
    unrestricted = score_uri("f", ref, hyp, collar=0.0)
    approx(unrestricted.der, 0.5)  # 5s false alarm / 10s total


def test_rttm_roundtrip(tmp_path):
    segments = [seg("SPEAKER_00", 0.5, 2.25), seg("SPEAKER_01", 2.25, 4.0)]
    path = tmp_path / "hyp.rttm"
    write_rttm(path, "rec1", segments)
    parsed = parse_rttm(path)
    assert set(parsed) == {"rec1"}
    got = sorted((s.speaker, s.start, s.end) for s in parsed["rec1"])
    want = sorted((s.speaker, s.start, s.end) for s in segments)
    for (ga, gs, ge), (wa, ws, we) in zip(got, want):
        assert ga == wa
        approx(gs, ws)
        approx(ge, we)


def test_parse_rttm_multi_uri_and_uem(tmp_path):
    rttm = tmp_path / "ref.rttm"
    rttm.write_text(
        "SPEAKER rec1 1 0.0 5.0 <NA> <NA> SPEAKER_00 <NA> <NA>\n"
        "SPEAKER rec2 1 1.0 2.0 <NA> <NA> SPEAKER_00 <NA> <NA>\n"
    )
    by_uri = parse_rttm(rttm)
    assert set(by_uri) == {"rec1", "rec2"}
    approx(by_uri["rec1"][0].end - by_uri["rec1"][0].start, 5.0)

    uem = tmp_path / "all.uem"
    uem.write_text("rec1 1 0.0 5.0\nrec2 1 0.0 3.0\n")
    by_uri_uem = parse_uem(uem)
    assert by_uri_uem == {"rec1": [(0.0, 5.0)], "rec2": [(0.0, 3.0)]}


def test_rejects_malformed_rttm_line(tmp_path):
    bad = tmp_path / "bad.rttm"
    bad.write_text("SPEAKER rec1 1 0.0\n")
    with pytest.raises(ValueError):
        parse_rttm(bad)
