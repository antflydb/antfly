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

"""Unit tests for postprocess.py binarization."""

import numpy as np

from postprocess import (
    PostprocessConfig,
    _hysteresis_active,
    binarize,
    binarize_speaker,
)


def test_simple_threshold_no_hysteresis():
    probs = np.array([0.1, 0.6, 0.7, 0.2, 0.9])
    config = PostprocessConfig(onset=0.5, offset=0.5)
    spans = binarize_speaker(probs, frame_seconds=1.0, config=config)
    # frames 1-2 active ([1,3)), frame 3 inactive, frame 4 active ([4,5))
    assert spans == [(1.0, 3.0), (4.0, 5.0)]


def test_hysteresis_keeps_run_alive_between_onset_and_offset():
    # Onset 0.6 triggers at frame 1; offset 0.3 keeps it alive through the
    # dip at frame 3 (0.4 >= 0.3), ending only when frame 5 drops below 0.3.
    probs = np.array([0.1, 0.7, 0.8, 0.4, 0.5, 0.2])
    config = PostprocessConfig(onset=0.6, offset=0.3)
    spans = binarize_speaker(probs, frame_seconds=0.01, config=config)
    assert spans == [(0.01, 0.05)]


def test_padding_extends_and_merges():
    probs = np.array([0.0, 1.0, 0.0, 0.0, 1.0, 0.0])
    config = PostprocessConfig(onset=0.5, offset=0.5, onset_pad=1.0, offset_pad=1.0)
    # Raw runs at frame-seconds [1,2) and [4,5); padding by 1s on each side
    # makes them [0,3) and [3,6), which touch and merge into [0,6).
    spans = binarize_speaker(probs, frame_seconds=1.0, config=config)
    assert spans == [(0.0, 6.0)]


def test_min_silence_fills_short_gap():
    probs = np.array([1.0, 1.0, 0.0, 1.0, 1.0])
    config = PostprocessConfig(onset=0.5, offset=0.5, min_silence=2.0)
    # Runs [0,2) and [3,5) with a 1s gap; min_silence=2 bridges it.
    spans = binarize_speaker(probs, frame_seconds=1.0, config=config)
    assert spans == [(0.0, 5.0)]


def test_min_speech_drops_short_run():
    probs = np.array([1.0, 0.0, 1.0, 1.0, 1.0])
    config = PostprocessConfig(onset=0.5, offset=0.5, min_speech=1.5)
    # First run is 1s (dropped), second is 3s (kept).
    spans = binarize_speaker(probs, frame_seconds=1.0, config=config)
    assert spans == [(2.0, 5.0)]


def test_binarize_labels_in_order_of_first_appearance():
    # Slot 1 starts speaking before slot 0.
    probs = np.zeros((6, 2))
    probs[2:5, 1] = 1.0
    probs[3:6, 0] = 1.0
    config = PostprocessConfig(onset=0.5, offset=0.5)
    segments = binarize(probs, frame_seconds=1.0, config=config)
    speakers = {s.speaker for s in segments}
    assert speakers == {"SPEAKER_00", "SPEAKER_01"}
    first_speaker = min(segments, key=lambda s: s.start)
    assert first_speaker.speaker == "SPEAKER_00"  # slot 1's run starts first


def test_hysteresis_lead_in_above_offset_but_below_onset_stays_off():
    # Regression test for a wrong-but-tempting vectorization: "the whole
    # above-offset run is active if its max reaches onset" is NOT the same
    # as the sequential state machine. Here the run [1,5) never drops below
    # offset (0.3), but onset (0.6) is only reached at index 3, so indices
    # 1-2 (above offset, below onset, state was off coming in) must stay
    # off; only [3,5) is active.
    probs = np.array([0.1, 0.35, 0.4, 0.7, 0.3, 0.1])
    active = _hysteresis_active(probs, onset=0.6, offset=0.3)
    np.testing.assert_array_equal(active, [False, False, False, True, True, False])


def test_hysteresis_active_matches_naive_state_machine_on_random_inputs():
    rng = np.random.default_rng(0)
    for _ in range(200):
        probs = rng.random(50)
        onset = rng.uniform(0.2, 0.8)
        offset = rng.uniform(0.0, onset)

        state = False
        expected = np.zeros(len(probs), dtype=bool)
        for i, p in enumerate(probs):
            state = (p >= offset) if state else (p >= onset)
            expected[i] = state

        np.testing.assert_array_equal(
            _hysteresis_active(probs, onset, offset), expected
        )


def test_binarize_rejects_wrong_shape():
    import pytest

    with pytest.raises(ValueError):
        binarize(np.zeros(5), frame_seconds=0.01, config=PostprocessConfig())
