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

"""Grid-search post-processing settings on dev splits, report eval only.

Per `docs/design/audio/speaker-diarization.md` ("Post-processing defaults"),
onset/offset thresholds, onset/offset padding, and minimum speech/silence
durations are tuned per latency profile on development splits, and only the
evaluation-split numbers are reported.

This operates on saved `[frames, 8]` per-frame speaker-slot probabilities
(`--format probs` in run.py / the antfly CLI contract) rather than re-running
the model, so a grid search over thousands of configurations costs
binarization time only. Dev probabilities are loaded once and reused across
every grid point (`load_corpus`).

Supports multiple dev corpora (e.g. AMI SDM dev + VoxConverse dev): one grid
pass computes, for every configuration, each dev corpus's own DER *and* a
pooled DER (micro-averaged: summed missed+false-alarm+confusion over summed
total across every dev file of every corpus). The config minimizing pooled
DER at `--selection-collar` is the one evaluated on the eval corpora; each
individual corpus's own best config is reported alongside it for comparison,
but is not what gets evaluated.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import itertools
import json
from pathlib import Path
import sys

import numpy as np

from postprocess import PostprocessConfig, binarize
from run import build_report, load_manifest
from score import Segment, parse_rttm, parse_uem, score_corpus

DEFAULT_GRID = {
    "onset": [0.25, 0.3, 0.4, 0.5, 0.6],
    "offset": [0.25, 0.3, 0.4, 0.5, 0.6],
    "onset_pad": [0.0, 0.1, 0.2],
    "offset_pad": [0.0, 0.1, 0.2],
    "min_speech": [0.0, 0.2, 0.5],
    "min_silence": [0.0, 0.2, 0.5],
}


def grid_configs(grid: dict[str, list[float]]):
    keys = list(grid)
    for values in itertools.product(*(grid[k] for k in keys)):
        config = dict(zip(keys, values))
        if config["offset"] > config["onset"]:
            continue  # offset above onset is not a hysteresis band
        yield PostprocessConfig(**config)


@dataclass
class CachedFile:
    uri: str
    probs: np.ndarray
    ref: list[Segment]
    uem: list[tuple[float, float]] | None
    num_speakers: int | None


def load_corpus(files: list[dict], probs_dir) -> list[CachedFile]:
    """Load every file's saved probs + parsed reference once, up front."""
    probs_dir = Path(probs_dir)
    cached = []
    for entry in files:
        uri = entry["uri"]
        probs = np.load(probs_dir / f"{uri}.npy")
        ref = parse_rttm(entry["rttm_path"]).get(uri, [])
        uem = entry.get("uem")
        cached.append(CachedFile(uri, probs, ref, uem, entry.get("num_speakers")))
    return cached


def _hyp_by_uri(
    cached: list[CachedFile], frame_seconds: float, config: PostprocessConfig
):
    return {c.uri: binarize(c.probs, frame_seconds, config) for c in cached}


def _score(cached: list[CachedFile], hyp_by_uri: dict, collar: float):
    ref_by_uri = {c.uri: c.ref for c in cached}
    uem_by_uri = {c.uri: c.uem for c in cached if c.uem} or None
    return score_corpus(ref_by_uri, hyp_by_uri, uem_by_uri, collar=collar)


def multi_corpus_tune(
    dev_sets: dict[str, list[CachedFile]],
    grid: dict[str, list[float]],
    frame_seconds: float,
    selection_collar: float = 0.25,
) -> dict:
    """One grid pass; per-corpus and pooled DER at every configuration.

    Returns {"per_corpus": {name: {"best_config", "best_der", "results": [...]}},
             "pooled": {"best_config", "best_der", "results": [...]}}.
    `results` entries are {"config": ..., "der": ...} for every grid point,
    in grid order, for every one of the per-corpus and pooled selections.
    """
    names = list(dev_sets)
    per_corpus_results: dict[str, list[dict]] = {name: [] for name in names}
    pooled_results: list[dict] = []
    best = {name: (None, float("inf")) for name in names}
    best_pooled = (None, float("inf"))

    for config in grid_configs(grid):
        pooled_ref: dict[str, list[Segment]] = {}
        pooled_hyp: dict[str, list[Segment]] = {}
        pooled_uem: dict[str, list[tuple[float, float]]] = {}

        for name in names:
            cached = dev_sets[name]
            hyp_by_uri = _hyp_by_uri(cached, frame_seconds, config)
            der = _score(cached, hyp_by_uri, selection_collar).der
            per_corpus_results[name].append({"config": config.to_dict(), "der": der})
            if der < best[name][1]:
                best[name] = (config, der)

            for c in cached:
                key = f"{name}::{c.uri}"
                pooled_ref[key] = c.ref
                pooled_hyp[key] = hyp_by_uri[c.uri]
                if c.uem:
                    pooled_uem[key] = c.uem

        pooled_der = score_corpus(
            pooled_ref, pooled_hyp, pooled_uem or None, collar=selection_collar
        ).der
        pooled_results.append({"config": config.to_dict(), "der": pooled_der})
        if pooled_der < best_pooled[1]:
            best_pooled = (config, pooled_der)

    return {
        "per_corpus": {
            name: {
                "best_config": best[name][0].to_dict() if best[name][0] else None,
                "best_der": best[name][1],
                "grid_size": len(per_corpus_results[name]),
            }
            for name in names
        },
        "pooled": {
            "best_config": best_pooled[0].to_dict() if best_pooled[0] else None,
            "best_der": best_pooled[1],
            "grid_size": len(pooled_results),
        },
    }


def evaluate_config_on_corpus(
    corpus_name: str,
    files: list[dict],
    probs_dir,
    frame_seconds: float,
    config: PostprocessConfig,
    collars: tuple[float, ...],
    profile: str,
) -> dict:
    """Score one eval corpus under a fixed, already-chosen config."""
    cached = load_corpus(files, probs_dir)
    hyp_by_uri = _hyp_by_uri(cached, frame_seconds, config)
    per_file = {c.uri: {"num_ref_speakers": c.num_speakers} for c in cached}
    report = build_report(
        corpus_name,
        f"tuned_postprocess[{profile}]",
        files,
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
    parser.add_argument(
        "--dev-corpora",
        required=True,
        help="Comma-separated manifest corpus keys, e.g. ami_sdm_dev,voxconverse_dev",
    )
    parser.add_argument(
        "--eval-corpora",
        required=True,
        help="Comma-separated manifest corpus keys, e.g. ami_sdm_test,voxconverse_test",
    )
    parser.add_argument(
        "--probs-root",
        required=True,
        help="Directory containing <probs-root>/<corpus>/<uri>.npy for every "
        "dev and eval corpus named above",
    )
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
    parser.add_argument(
        "--available-only",
        action="store_true",
        help="Use only manifest files that have saved probs (a subset run); "
        "the output records how many files each corpus used",
    )
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)

    manifest = load_manifest(args.manifest)
    dev_names = [n.strip() for n in args.dev_corpora.split(",") if n.strip()]
    eval_names = [n.strip() for n in args.eval_corpora.split(",") if n.strip()]
    probs_root = Path(args.probs_root)

    grid = dict(DEFAULT_GRID)
    if args.grid_json:
        grid.update(json.loads(Path(args.grid_json).read_text()))

    def corpus_files(name: str) -> list[dict]:
        files = manifest["corpora"][name]["files"]
        if not args.available_only:
            return files
        return [f for f in files if (probs_root / name / f"{f['uri']}.npy").exists()]

    files_used = {
        name: {
            "used": len(corpus_files(name)),
            "total": len(manifest["corpora"][name]["files"]),
        }
        for name in dev_names + eval_names
    }
    dev_sets = {
        name: load_corpus(corpus_files(name), probs_root / name) for name in dev_names
    }
    tuning = multi_corpus_tune(
        dev_sets, grid, args.frame_seconds, args.selection_collar
    )

    pooled_config_dict = tuning["pooled"]["best_config"]
    if pooled_config_dict is None:
        raise ValueError("empty grid: no configuration satisfied offset <= onset")
    chosen_config = PostprocessConfig(**pooled_config_dict)

    collars = tuple(float(c) for c in args.collars.split(","))
    eval_reports = {
        name: evaluate_config_on_corpus(
            name,
            corpus_files(name),
            probs_root / name,
            args.frame_seconds,
            chosen_config,
            collars,
            args.profile,
        )
        for name in eval_names
    }

    output = {
        "profile": args.profile,
        "dev_corpora": dev_names,
        "eval_corpora": eval_names,
        "selection_collar": args.selection_collar,
        "files_used": files_used,
        "tuning": tuning,
        "chosen_config": pooled_config_dict,
        "eval": eval_reports,
    }
    Path(args.out).write_text(json.dumps(output, indent=2) + "\n")

    summary = {
        "profile": args.profile,
        "chosen_config": pooled_config_dict,
        "files_used": files_used,
        "tuning_summary": {
            name: {"best_config": v["best_config"], "best_der": v["best_der"]}
            for name, v in tuning["per_corpus"].items()
        }
        | {
            "pooled": {
                "best_config": tuning["pooled"]["best_config"],
                "best_der": tuning["pooled"]["best_der"],
            }
        },
        "eval_der": {
            name: {collar: r["collars"][collar]["der"] for collar in r["collars"]}
            for name, r in eval_reports.items()
        },
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
