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

"""Diarization error rate (DER) and Jaccard error rate (JER) from RTTM.

Implements the metrics ourselves (NIST md-eval / DIHARD definitions) with
numpy/scipy, rather than depending on pyannote.metrics, so the harness has no
heavy dependency and the exact collar/overlap conventions are explicit and
tested here.

DER, for a scoring region with reference speaker-activity N_ref(t) and
(optimally speaker-mapped) hypothesis activity N_hyp(t), integrated over
elementary intervals where both are constant:

    total     = integral of N_ref(t) dt
    missed    = integral of max(0, N_ref(t) - N_hyp(t)) dt
    false_alarm = integral of max(0, N_hyp(t) - N_ref(t)) dt
    confusion = integral of (min(N_ref(t), N_hyp(t)) - correct(t)) dt
    DER = (missed + false_alarm + confusion) / total

where correct(t) counts reference speakers active at t whose optimal mapping
partner (chosen once per recording, by the Hungarian algorithm maximizing
total overlap duration) is also active at t.

JER (DIHARD/dscore definition) uses a *separate* one-to-one mapping, chosen to
maximize summed Jaccard index (intersection-over-union of speech regions)
rather than overlap duration. Every reference speaker without an assigned
hypothesis speaker scores a Jaccard index of 0. JER is the mean, over
reference speakers, of (1 - Jaccard index).

A 0.25 s default collar excludes a +/- collar/2 window around every reference
segment boundary from scoring, for both reference and hypothesis; this models
annotator uncertainty about exact turn boundaries. Overlapping reference
speech is scored by default (N_ref(t) can exceed 1); pass
``overlap_scored=False`` to discard elementary intervals where it does.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass, field
import json
from pathlib import Path
import sys

import numpy as np
from scipy.optimize import linear_sum_assignment

EPS = 1e-9


# --------------------------------------------------------------------------
# RTTM / UEM parsing
# --------------------------------------------------------------------------


@dataclass
class Segment:
    speaker: str
    start: float
    end: float

    def __post_init__(self):
        if self.end < self.start - EPS:
            raise ValueError(f"segment end before start: {self}")
        self.end = max(self.end, self.start)


def parse_rttm(path) -> dict[str, list[Segment]]:
    """Parse an RTTM file into {uri: [Segment, ...]}.

    Only ``SPEAKER`` lines are read; other RTTM line types (e.g. ``SEGMENT``,
    ``NOSCORE``) are ignored. Fields follow the NIST RTTM convention:
    ``SPEAKER <uri> <channel> <start> <dur> <ortho> <stype> <speaker> <conf> <slat>``.
    """
    by_uri: dict[str, list[Segment]] = defaultdict(list)
    with Path(path).open() as handle:
        for lineno, raw in enumerate(handle, 1):
            line = raw.strip()
            if not line or line.startswith(";"):
                continue
            fields = line.split()
            if fields[0] != "SPEAKER":
                continue
            if len(fields) < 8:
                raise ValueError(
                    f"{path}:{lineno}: malformed RTTM SPEAKER line: {line!r}"
                )
            uri = fields[1]
            start = float(fields[3])
            dur = float(fields[4])
            speaker = fields[7]
            if dur < 0:
                raise ValueError(f"{path}:{lineno}: negative duration: {line!r}")
            by_uri[uri].append(Segment(speaker, start, start + dur))
    return dict(by_uri)


def parse_uem(path) -> dict[str, list[tuple[float, float]]]:
    """Parse a UEM file into {uri: [(start, end), ...]}.

    Lines are ``<uri> <channel> <start> <end>``.
    """
    by_uri: dict[str, list[tuple[float, float]]] = defaultdict(list)
    with Path(path).open() as handle:
        for lineno, raw in enumerate(handle, 1):
            line = raw.strip()
            if not line or line.startswith(";"):
                continue
            fields = line.split()
            if len(fields) < 4:
                raise ValueError(f"{path}:{lineno}: malformed UEM line: {line!r}")
            uri = fields[0]
            start, end = float(fields[2]), float(fields[3])
            if end < start - EPS:
                raise ValueError(f"{path}:{lineno}: UEM end before start: {line!r}")
            by_uri[uri].append((start, max(start, end)))
    return dict(by_uri)


def write_rttm(path, uri: str, segments: list[Segment]) -> None:
    lines = []
    for segment in sorted(segments, key=lambda s: (s.start, s.end, s.speaker)):
        dur = segment.end - segment.start
        lines.append(
            f"SPEAKER {uri} 1 {segment.start:.3f} {dur:.3f} <NA> <NA> "
            f"{segment.speaker} <NA> <NA>"
        )
    Path(path).write_text("\n".join(lines) + ("\n" if lines else ""))


# --------------------------------------------------------------------------
# Interval algebra
# --------------------------------------------------------------------------


def _merge_intervals(intervals: list[tuple[float, float]]) -> list[tuple[float, float]]:
    """Merge overlapping/touching intervals; drop zero-length ones."""
    cleaned = sorted((s, e) for s, e in intervals if e - s > EPS)
    merged: list[tuple[float, float]] = []
    for start, end in cleaned:
        if merged and start <= merged[-1][1] + EPS:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _subtract(
    regions: list[tuple[float, float]], holes: list[tuple[float, float]]
) -> list[tuple[float, float]]:
    """regions - holes; both merged/sorted internally first."""
    regions = _merge_intervals(regions)
    holes = _merge_intervals(holes)
    result: list[tuple[float, float]] = []
    for start, end in regions:
        cur = start
        for hole_start, hole_end in holes:
            if hole_end <= cur + EPS:
                continue
            if hole_start >= end - EPS:
                break
            if hole_start > cur + EPS:
                result.append((cur, min(hole_start, end)))
            cur = max(cur, hole_end)
            if cur >= end - EPS:
                break
        if cur < end - EPS:
            result.append((cur, end))
    return [(s, e) for s, e in result if e - s > EPS]


def _crop_segments(
    segments: list[Segment], allowed: list[tuple[float, float]]
) -> list[Segment]:
    """Restrict each segment to the allowed regions, splitting as needed."""
    out: list[Segment] = []
    for segment in segments:
        for a_start, a_end in allowed:
            start = max(segment.start, a_start)
            end = min(segment.end, a_end)
            if end - start > EPS:
                out.append(Segment(segment.speaker, start, end))
    return out


# --------------------------------------------------------------------------
# Scoring core
# --------------------------------------------------------------------------


@dataclass
class AtomicInterval:
    start: float
    end: float
    ref: frozenset[str]
    hyp: frozenset[str]

    @property
    def duration(self) -> float:
        return self.end - self.start


def _atomic_intervals(ref: list[Segment], hyp: list[Segment]) -> list[AtomicInterval]:
    boundaries = {0.0}
    for segment in ref + hyp:
        boundaries.add(segment.start)
        boundaries.add(segment.end)
    points = sorted(boundaries)
    atoms: list[AtomicInterval] = []
    for t0, t1 in zip(points, points[1:]):
        if t1 - t0 <= EPS:
            continue
        # A segment covers this elementary interval iff it spans both its
        # endpoints; all elementary-interval endpoints are themselves
        # segment endpoints, so this is exact up to floating-point slop.
        ref_active = frozenset(
            s.speaker for s in ref if s.start <= t0 + EPS and s.end >= t1 - EPS
        )
        hyp_active = frozenset(
            s.speaker for s in hyp if s.start <= t0 + EPS and s.end >= t1 - EPS
        )
        atoms.append(AtomicInterval(t0, t1, ref_active, hyp_active))
    return atoms


def _overlap_matrix(
    atoms: list[AtomicInterval], ref_speakers: list[str], hyp_speakers: list[str]
) -> np.ndarray:
    ref_index = {s: i for i, s in enumerate(ref_speakers)}
    hyp_index = {s: i for i, s in enumerate(hyp_speakers)}
    matrix = np.zeros((len(ref_speakers), len(hyp_speakers)))
    for atom in atoms:
        if not atom.ref or not atom.hyp:
            continue
        for r in atom.ref:
            ri = ref_index[r]
            for h in atom.hyp:
                matrix[ri, hyp_index[h]] += atom.duration
    return matrix


def _optimal_mapping(
    overlap: np.ndarray, ref_speakers: list[str], hyp_speakers: list[str]
) -> dict[str, str]:
    """Hungarian assignment maximizing total matched overlap duration."""
    if overlap.size == 0:
        return {}
    row_ind, col_ind = linear_sum_assignment(-overlap)
    mapping = {}
    for r, c in zip(row_ind, col_ind):
        if overlap[r, c] > 0:
            mapping[ref_speakers[r]] = hyp_speakers[c]
    return mapping


@dataclass
class ScoreResult:
    uri: str
    collar: float
    overlap_scored: bool
    total: float = 0.0
    missed: float = 0.0
    false_alarm: float = 0.0
    confusion: float = 0.0
    der: float = 0.0
    jer: float = 0.0
    num_ref_speakers: int = 0
    num_hyp_speakers: int = 0
    speakers_matched: int = 0

    def to_dict(self) -> dict:
        return {
            "uri": self.uri,
            "collar": self.collar,
            "overlap_scored": self.overlap_scored,
            "total_seconds": self.total,
            "missed_seconds": self.missed,
            "false_alarm_seconds": self.false_alarm,
            "confusion_seconds": self.confusion,
            "der": self.der,
            "jer": self.jer,
            "num_ref_speakers": self.num_ref_speakers,
            "num_hyp_speakers": self.num_hyp_speakers,
            "speakers_matched": self.speakers_matched,
        }


def _default_region(
    ref: list[Segment], hyp: list[Segment]
) -> list[tuple[float, float]]:
    bounds = [(s.start, s.end) for s in ref + hyp]
    if not bounds:
        return []
    return [(min(b[0] for b in bounds), max(b[1] for b in bounds))]


def score_uri(
    uri: str,
    ref: list[Segment],
    hyp: list[Segment],
    uem: list[tuple[float, float]] | None = None,
    collar: float = 0.25,
    overlap_scored: bool = True,
) -> ScoreResult:
    region = list(uem) if uem is not None else _default_region(ref, hyp)
    region = _merge_intervals(region)

    holes: list[tuple[float, float]] = []
    half = collar / 2.0
    if half > 0:
        for segment in ref:
            holes.append((segment.start - half, segment.start + half))
            holes.append((segment.end - half, segment.end + half))
    evaluated = _subtract(region, holes) if half > 0 else region

    ref_cropped = _crop_segments(ref, evaluated)
    hyp_cropped = _crop_segments(hyp, evaluated)

    ref_speakers = sorted({s.speaker for s in ref_cropped})
    hyp_speakers = sorted({s.speaker for s in hyp_cropped})

    atoms = _atomic_intervals(ref_cropped, hyp_cropped)
    if not overlap_scored:
        atoms = [a for a in atoms if len(a.ref) <= 1]

    overlap = _overlap_matrix(atoms, ref_speakers, hyp_speakers)
    der_mapping = _optimal_mapping(overlap, ref_speakers, hyp_speakers)

    total = missed = false_alarm = confusion = 0.0
    for atom in atoms:
        n_ref, n_hyp = len(atom.ref), len(atom.hyp)
        total += atom.duration * n_ref
        correct = sum(
            1
            for r in atom.ref
            if der_mapping.get(r) is not None and der_mapping[r] in atom.hyp
        )
        missed += atom.duration * max(0, n_ref - n_hyp)
        false_alarm += atom.duration * max(0, n_hyp - n_ref)
        confusion += atom.duration * (min(n_ref, n_hyp) - correct)

    der = (missed + false_alarm + confusion) / total if total > EPS else 0.0

    # JER: a separate one-to-one mapping maximizing summed Jaccard index.
    ref_durations = {
        speaker: sum(s.end - s.start for s in ref_cropped if s.speaker == speaker)
        for speaker in ref_speakers
    }
    hyp_durations = {
        speaker: sum(s.end - s.start for s in hyp_cropped if s.speaker == speaker)
        for speaker in hyp_speakers
    }
    jaccard = np.zeros((len(ref_speakers), len(hyp_speakers)))
    for i, r in enumerate(ref_speakers):
        for j, h in enumerate(hyp_speakers):
            inter = overlap[i, j]
            union = ref_durations[r] + hyp_durations[h] - inter
            jaccard[i, j] = inter / union if union > EPS else 0.0

    jer_mapping: dict[str, float] = {}
    if ref_speakers and hyp_speakers:
        row_ind, col_ind = linear_sum_assignment(-jaccard)
        for r, c in zip(row_ind, col_ind):
            jer_mapping[ref_speakers[r]] = jaccard[r, c]
    if ref_speakers:
        errors = [1.0 - jer_mapping.get(r, 0.0) for r in ref_speakers]
        jer = float(np.mean(errors))
    else:
        jer = 0.0

    return ScoreResult(
        uri=uri,
        collar=collar,
        overlap_scored=overlap_scored,
        total=total,
        missed=missed,
        false_alarm=false_alarm,
        confusion=confusion,
        der=der,
        jer=jer,
        num_ref_speakers=len(ref_speakers),
        num_hyp_speakers=len(hyp_speakers),
        speakers_matched=len(der_mapping),
    )


@dataclass
class CorpusScore:
    collar: float
    overlap_scored: bool
    per_uri: list[ScoreResult] = field(default_factory=list)

    @property
    def total(self) -> float:
        return sum(r.total for r in self.per_uri)

    @property
    def missed(self) -> float:
        return sum(r.missed for r in self.per_uri)

    @property
    def false_alarm(self) -> float:
        return sum(r.false_alarm for r in self.per_uri)

    @property
    def confusion(self) -> float:
        return sum(r.confusion for r in self.per_uri)

    @property
    def der(self) -> float:
        total = self.total
        return (
            (self.missed + self.false_alarm + self.confusion) / total
            if total > EPS
            else 0.0
        )

    @property
    def jer(self) -> float:
        with_speakers = [r for r in self.per_uri if r.num_ref_speakers > 0]
        if not with_speakers:
            return 0.0
        return float(np.mean([r.jer for r in with_speakers]))

    def to_dict(self) -> dict:
        return {
            "collar": self.collar,
            "overlap_scored": self.overlap_scored,
            "der": self.der,
            "jer": self.jer,
            "total_seconds": self.total,
            "missed_seconds": self.missed,
            "false_alarm_seconds": self.false_alarm,
            "confusion_seconds": self.confusion,
            "num_files": len(self.per_uri),
            "per_uri": [r.to_dict() for r in self.per_uri],
        }


def score_corpus(
    ref_by_uri: dict[str, list[Segment]],
    hyp_by_uri: dict[str, list[Segment]],
    uem_by_uri: dict[str, list[tuple[float, float]]] | None = None,
    collar: float = 0.25,
    overlap_scored: bool = True,
) -> CorpusScore:
    uris = sorted(set(ref_by_uri) | set(hyp_by_uri))
    result = CorpusScore(collar=collar, overlap_scored=overlap_scored)
    for uri in uris:
        ref = ref_by_uri.get(uri, [])
        hyp = hyp_by_uri.get(uri, [])
        uem = uem_by_uri.get(uri) if uem_by_uri else None
        result.per_uri.append(score_uri(uri, ref, hyp, uem, collar, overlap_scored))
    return result


def score_files(
    ref_rttm,
    hyp_rttm,
    uem=None,
    collars: tuple[float, ...] = (0.25, 0.0),
    overlap_scored: bool = True,
) -> dict[str, dict]:
    ref_by_uri = parse_rttm(ref_rttm)
    hyp_by_uri = parse_rttm(hyp_rttm)
    uem_by_uri = parse_uem(uem) if uem else None
    return {
        f"collar_{collar}": score_corpus(
            ref_by_uri, hyp_by_uri, uem_by_uri, collar, overlap_scored
        ).to_dict()
        for collar in collars
    }


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ref", required=True, help="Reference RTTM file")
    parser.add_argument("--hyp", required=True, help="Hypothesis RTTM file")
    parser.add_argument("--uem", default=None, help="Optional UEM file")
    parser.add_argument(
        "--collars",
        default="0.25,0.0",
        help="Comma-separated collar values in seconds (default: 0.25,0.0)",
    )
    parser.add_argument(
        "--no-overlap",
        action="store_true",
        help="Discard elementary intervals with more than one active reference speaker",
    )
    parser.add_argument("--json", default=None, help="Write the JSON report here")
    args = parser.parse_args(argv)

    collars = tuple(float(c) for c in args.collars.split(","))
    report = score_files(
        args.ref, args.hyp, args.uem, collars, overlap_scored=not args.no_overlap
    )
    text = json.dumps(report, indent=2)
    if args.json:
        Path(args.json).write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
