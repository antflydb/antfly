#!/usr/bin/env python3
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

"""Turn per-frame, per-speaker-slot activity probabilities into speaker spans.

This is the post-processing step described in
`docs/design/audio/speaker-diarization.md` ("Post-processing defaults"):
hysteresis (onset/offset thresholds), onset/offset padding, and minimum
speech/silence durations, tuned per latency profile. It operates on a saved
``[frames, speaker_slots]`` probability array (the ``--format probs`` output
of the systems in run.py), independent of any model, so tune.py can grid
search these parameters without re-running inference.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from score import Segment


@dataclass(frozen=True)
class PostprocessConfig:
    onset: float = 0.5
    offset: float = 0.5
    onset_pad: float = 0.0
    offset_pad: float = 0.0
    min_speech: float = 0.0
    min_silence: float = 0.0

    def to_dict(self) -> dict:
        return {
            "onset": self.onset,
            "offset": self.offset,
            "onset_pad": self.onset_pad,
            "offset_pad": self.offset_pad,
            "min_speech": self.min_speech,
            "min_silence": self.min_silence,
        }


def _hysteresis_runs(active: np.ndarray) -> list[tuple[int, int]]:
    """Contiguous True runs in a 1D boolean array, as [start, end) frame indices."""
    if active.size == 0 or not active.any():
        return []
    edges = np.flatnonzero(np.diff(np.concatenate(([0], active.view(np.int8), [0]))))
    return [(int(edges[i]), int(edges[i + 1])) for i in range(0, len(edges), 2)]


def _hysteresis_active(probs: np.ndarray, onset: float, offset: float) -> np.ndarray:
    """Vectorized Schmitt-trigger hysteresis, exact for every input.

    Between offset-crossings, state is forced off (the sequential state
    machine always turns off once probability drops below offset,
    regardless of its prior state), so within each maximal run of
    `probs >= offset`, state is off until that run's *first* index where
    `probs >= onset` (if any), then on through the end of the run. This is
    the vectorized equivalent of the per-frame state machine:

        state = False
        for p in probs:
            state = (p >= offset) if state else (p >= onset)

    not the cheaper-but-wrong "whole run is active if its max >= onset"
    shortcut, which would also activate the part of a run before its first
    onset crossing.
    """
    n = probs.shape[0]
    active = np.zeros(n, dtype=bool)
    if n == 0:
        return active
    above_offset = probs >= offset
    padded = np.concatenate(([False], above_offset, [False])).astype(np.int8)
    diffs = np.diff(padded)
    run_starts = np.flatnonzero(diffs == 1)
    run_ends = np.flatnonzero(diffs == -1)  # exclusive
    for start, end in zip(run_starts, run_ends):
        onset_hits = np.flatnonzero(probs[start:end] >= onset)
        if onset_hits.size:
            active[start + onset_hits[0] : end] = True
    return active


def binarize_speaker(
    probs: np.ndarray, frame_seconds: float, config: PostprocessConfig
) -> list[tuple[float, float]]:
    """Binarize one speaker slot's per-frame probability into spans.

    Hysteresis: once a run is triggered by crossing `onset`, it continues
    until the probability drops below `offset` (offset <= onset is the
    normal case; equal thresholds degrade to simple thresholding).
    """
    n = probs.shape[0]
    if n == 0:
        return []
    active = _hysteresis_active(probs, config.onset, config.offset)

    spans = [
        (start * frame_seconds, end * frame_seconds)
        for start, end in _hysteresis_runs(active)
    ]

    # Padding: extend each run, then merge runs that now touch or overlap.
    if config.onset_pad or config.offset_pad:
        spans = [
            (max(0.0, s - config.onset_pad), e + config.offset_pad) for s, e in spans
        ]
        spans = _merge_touching(spans)

    # Fill short silence gaps between same-speaker runs.
    if config.min_silence > 0:
        spans = _fill_short_gaps(spans, config.min_silence)

    # Drop runs shorter than the minimum speech duration.
    if config.min_speech > 0:
        spans = [(s, e) for s, e in spans if e - s >= config.min_speech]

    return spans


def _merge_touching(spans: list[tuple[float, float]]) -> list[tuple[float, float]]:
    spans = sorted(spans)
    merged: list[tuple[float, float]] = []
    for start, end in spans:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _fill_short_gaps(
    spans: list[tuple[float, float]], min_silence: float
) -> list[tuple[float, float]]:
    spans = sorted(spans)
    filled: list[tuple[float, float]] = []
    for start, end in spans:
        if filled and start - filled[-1][1] < min_silence:
            filled[-1] = (filled[-1][0], max(filled[-1][1], end))
        else:
            filled.append((start, end))
    return filled


def binarize(
    probs: np.ndarray, frame_seconds: float, config: PostprocessConfig
) -> list[Segment]:
    """Binarize a [frames, speaker_slots] array into labeled Segments.

    Speaker slots are numbered in arrival order of their first active frame,
    matching the SPEAKER_NN convention (NVIDIA Nemotron 3's own numbering
    already matches it, per the design doc; we re-derive it here so a
    reordered or sparse slot axis still gets stable, order-of-appearance
    labels).
    """
    probs = np.asarray(probs)
    if probs.ndim != 2:
        raise ValueError(f"expected [frames, speaker_slots], got shape {probs.shape}")
    num_slots = probs.shape[1]
    per_slot = [
        binarize_speaker(probs[:, k], frame_seconds, config) for k in range(num_slots)
    ]

    first_onset = [spans[0][0] if spans else float("inf") for spans in per_slot]
    order = sorted(range(num_slots), key=lambda k: first_onset[k])

    segments: list[Segment] = []
    label_index = 0
    for slot in order:
        if not per_slot[slot]:
            continue
        label = f"SPEAKER_{label_index:02d}"
        label_index += 1
        for start, end in per_slot[slot]:
            segments.append(Segment(label, start, end))
    return segments
