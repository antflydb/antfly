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

"""Grid-search post-processing settings on a dev split, report on eval only.

Per `docs/design/audio/speaker-diarization.md` ("Post-processing defaults"),
onset/offset thresholds, onset/offset padding, and minimum speech/silence
durations are tuned per latency profile on a development split, and only the
evaluation-split numbers are reported.

This operates on saved `[frames, 8]` per-frame speaker-slot probabilities
(`--format probs` in the CLI contract, written as `.npy` files at 10 ms
frames by `run.py`'s antfly/transformers systems) rather than re-running the
model, so a grid search over dozens of configurations costs binarization
time only.

Probs directories are expected to contain one `<uri>.npy` per manifest file
entry.
"""

from __future__ import annotations

import argparse
import itertools
import json
from pathlib import Path
import sys

import numpy as np

from postprocess import PostprocessConfig, binarize
from run import build_report, load_manifest

DEFAULT_GRID = {
    "onset": [0.4, 0.5, 0.6],
    "offset": [0.3, 0.4, 0.5],
    "onset_pad": [0.0, 0.1],
    "offset_pad": [0.0, 0.1],
    "min_speech": [0.0, 0.1],
    "min_silence": [0.0, 0.1],
}


def grid_configs(grid: dict[str, list[float]]):
    keys = list(grid)
    for values in itertools.product(*(grid[k] for k in keys)):
        config = dict(zip(keys, values))
        if config["offset"] > config["onset"]:
            continue  # offset above onset is not a hysteresis band
        yield PostprocessConfig(**config)


def load_probs(probs_dir, uri: str) -> np.ndarray:
    return np.load(Path(probs_dir) / f"{uri}.npy")


def hyp_segments_for_split(
    files: list[dict], probs_dir, frame_seconds: float, config: PostprocessConfig
) -> dict[str, list]:
    hyp_by_uri = {}
    for entry in files:
        probs = load_probs(probs_dir, entry["uri"])
        hyp_by_uri[entry["uri"]] = binarize(probs, frame_seconds, config)
    return hyp_by_uri


def corpus_der(files: list[dict], hyp_by_uri: dict[str, list], collar: float) -> float:
    from score import parse_rttm, score_corpus

    ref_by_uri = {}
    for entry in files:
        ref_by_uri[entry["uri"]] = parse_rttm(entry["rttm_path"]).get(entry["uri"], [])
    result = score_corpus(ref_by_uri, hyp_by_uri, collar=collar)
    return result.der


def tune(
    dev_files: list[dict],
    dev_probs_dir,
    frame_seconds: float,
    grid: dict[str, list[float]],
    selection_collar: float = 0.25,
) -> tuple[PostprocessConfig, float, list[dict]]:
    """Return (best_config, best_dev_der, all_results) from a grid search."""
    results = []
    best_config, best_der = None, float("inf")
    for config in grid_configs(grid):
        hyp_by_uri = hyp_segments_for_split(
            dev_files, dev_probs_dir, frame_seconds, config
        )
        der = corpus_der(dev_files, hyp_by_uri, selection_collar)
        results.append({"config": config.to_dict(), "dev_der": der})
        if der < best_der:
            best_config, best_der = config, der
    if best_config is None:
        raise ValueError("empty grid: no configuration satisfied offset <= onset")
    return best_config, best_der, results


def evaluate_on_eval_split(
    eval_corpus_name: str,
    eval_files: list[dict],
    eval_probs_dir,
    frame_seconds: float,
    config: PostprocessConfig,
    collars: tuple[float, ...],
    profile: str,
) -> dict:
    hyp_by_uri = hyp_segments_for_split(
        eval_files, eval_probs_dir, frame_seconds, config
    )
    per_file = {
        entry["uri"]: {"num_ref_speakers": entry.get("num_speakers")}
        for entry in eval_files
    }
    report = build_report(
        eval_corpus_name,
        f"tuned_postprocess[{profile}]",
        eval_files,
        hyp_by_uri,
        per_file,
        collars,
        device=None,
    )
    report["profile"] = profile
    report["postprocess_config"] = config.to_dict()
    return report


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--dev-corpus", required=True, help="e.g. voxconverse_dev")
    parser.add_argument("--dev-probs-dir", required=True)
    parser.add_argument("--eval-corpus", required=True, help="e.g. voxconverse_test")
    parser.add_argument("--eval-probs-dir", required=True)
    parser.add_argument(
        "--profile",
        required=True,
        choices=["offline", "low_latency", "very_low_latency", "ultra_low_latency"],
    )
    parser.add_argument("--frame-seconds", type=float, default=0.01)
    parser.add_argument("--selection-collar", type=float, default=0.25)
    parser.add_argument("--collars", default="0.25,0.0")
    parser.add_argument(
        "--grid-json",
        default=None,
        help='JSON file overriding DEFAULT_GRID, e.g. {"onset": [0.5]}',
    )
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    manifest = load_manifest(args.manifest)
    dev_files = manifest["corpora"][args.dev_corpus]["files"]
    eval_files = manifest["corpora"][args.eval_corpus]["files"]

    grid = dict(DEFAULT_GRID)
    if args.grid_json:
        grid.update(json.loads(Path(args.grid_json).read_text()))

    best_config, best_dev_der, all_results = tune(
        dev_files, args.dev_probs_dir, args.frame_seconds, grid, args.selection_collar
    )

    collars = tuple(float(c) for c in args.collars.split(","))
    eval_report = evaluate_on_eval_split(
        args.eval_corpus,
        eval_files,
        args.eval_probs_dir,
        args.frame_seconds,
        best_config,
        collars,
        args.profile,
    )
    eval_report["dev_corpus"] = args.dev_corpus
    eval_report["dev_der_at_selection"] = best_dev_der
    eval_report["grid_size"] = len(all_results)

    Path(args.out).write_text(json.dumps(eval_report, indent=2) + "\n")
    print(
        json.dumps({k: v for k, v in eval_report.items() if k != "per_file"}, indent=2)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
