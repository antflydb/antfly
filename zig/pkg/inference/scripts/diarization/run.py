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

"""Run a diarization system over a manifest and score it.

Writes one hypothesis RTTM per file under `<out-dir>/rttm/`, plus
`<out-dir>/report.json` with DER/JER at each requested collar (overlap
scored), the missed/false-alarm/confusion split, real-time factor, and
per-reference-speaker-count-bucket (1-4, 5-8, 9+) numbers. Also reports how
often `speakers_saturated` fires on files with at most 8 reference speakers.

See corpora.py for the manifest format and systems.py for the antfly,
transformers, and cam_baseline systems this can drive.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import json
import logging
from pathlib import Path
import statistics
import sys
import time

import numpy as np

from score import Segment, score_corpus, write_rttm
from systems import SYSTEMS, RunResult

LOG = logging.getLogger("diarization.run")

SPEAKER_BUCKETS = [("1-4", 1, 4), ("5-8", 5, 8), ("9+", 9, None)]


def bucket_for(num_speakers: int) -> str:
    for name, low, high in SPEAKER_BUCKETS:
        if num_speakers >= low and (high is None or num_speakers <= high):
            return name
    raise AssertionError(
        f"unreachable for num_speakers={num_speakers}"
    )  # pragma: no cover


def load_manifest(path) -> dict:
    return json.loads(Path(path).read_text())


def build_system(args):
    if args.system == "antfly":
        return SYSTEMS["antfly"](
            model=args.model,
            antfly_inference=args.antfly_inference,
            backend=args.backend,
            profile=args.profile,
        )
    if args.system == "transformers":
        return SYSTEMS["transformers"](
            model=args.model,
            device=args.device,
            threshold=args.threshold,
            profile=args.profile,
        )
    if args.system == "cam_baseline":
        return SYSTEMS["cam_baseline"](server_url=args.server_url, model=args.model)
    raise ValueError(f"unknown system: {args.system}")


def run_corpus(system, files: list[dict], rttm_dir: Path) -> tuple[dict, dict]:
    """Run `system` over every manifest file entry.

    Returns (hyp_segments_by_uri, per_file_meta) where per_file_meta carries
    real-time factor, speakers_saturated, and reference speaker count for
    the subset/saturation breakdowns.
    """
    rttm_dir.mkdir(parents=True, exist_ok=True)
    hyp_by_uri: dict[str, list[Segment]] = {}
    per_file: dict[str, dict] = {}
    for entry in files:
        uri = entry["uri"]
        audio_path = entry["audio_path"]
        LOG.info("running %s on %s", system.name, uri)
        start = time.perf_counter()
        try:
            result: RunResult = system.run(
                audio_path, audio_seconds=entry.get("audio_seconds")
            )
        except Exception as error:  # noqa: BLE001 - one failing file must not kill the run
            LOG.error("system failed on %s: %s", uri, error)
            per_file[uri] = {
                "error": str(error),
                "num_ref_speakers": entry.get("num_speakers"),
            }
            hyp_by_uri[uri] = []
            continue
        wall = time.perf_counter() - start
        hyp_by_uri[uri] = result.segments
        write_rttm(rttm_dir / f"{uri}.rttm", uri, result.segments)
        per_file[uri] = {
            "num_ref_speakers": entry.get("num_speakers"),
            "audio_seconds": result.audio_seconds,
            "wall_seconds": result.wall_seconds if result.wall_seconds > 0 else wall,
            "real_time_factor": result.real_time_factor
            if result.wall_seconds > 0
            else (result.audio_seconds / wall if wall > 0 else 0.0),
            "speakers_saturated": result.speakers_saturated,
            "num_hyp_speakers": len({s.speaker for s in result.segments}),
        }
    return hyp_by_uri, per_file


def dump_probs(system, files: list[dict], probs_dir: Path) -> dict:
    """Write one `<uri>.npy` `[frames, 8]` float32 probs array per file.

    This is the `--format probs` path of the CLI contract in README.md: the
    model's own offline (non-streaming) per-frame speaker-slot sigmoid
    activity at 10 ms frames, with no post-processing applied, so tune.py's
    grid search never re-runs the model. Works with any system exposing
    `frame_probabilities()` (currently `transformers`); `antfly`'s
    `run_probs()` writes the .npy itself via the CLI, so is called directly
    instead.
    """
    probs_dir.mkdir(parents=True, exist_ok=True)
    timings: dict[str, dict] = {}
    for entry in files:
        uri = entry["uri"]
        audio_path = entry["audio_path"]
        out_path = probs_dir / f"{uri}.npy"
        LOG.info("dumping probs for %s on %s", system.name, uri)
        start = time.perf_counter()
        try:
            if hasattr(system, "frame_probabilities"):
                probs, audio_seconds = system.frame_probabilities(audio_path)
                np.save(out_path, np.asarray(probs, dtype=np.float32))
            elif hasattr(system, "run_probs"):
                system.run_probs(audio_path, out_path)
                audio_seconds = entry.get("audio_seconds")
            else:
                raise ValueError(f"{system.name} does not support probability dumping")
        except Exception as error:  # noqa: BLE001 - one failing file must not kill the run
            LOG.error("probs dump failed on %s: %s", uri, error)
            timings[uri] = {"error": str(error)}
            continue
        wall = time.perf_counter() - start
        timings[uri] = {
            "audio_seconds": audio_seconds,
            "wall_seconds": wall,
            "real_time_factor": audio_seconds / wall
            if audio_seconds and wall > 0
            else None,
            "probs_path": str(out_path),
        }
    return timings


def _mean(values: list[float]) -> float | None:
    return statistics.fmean(values) if values else None


def _median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def build_report(
    corpus_name: str,
    system_name: str,
    files: list[dict],
    hyp_by_uri: dict[str, list[Segment]],
    per_file: dict[str, dict],
    collars: tuple[float, ...],
    device: str | None,
) -> dict:
    ref_by_uri = {entry["uri"]: _load_ref(entry) for entry in files}
    uem_by_uri = {
        entry["uri"]: entry["uem"] for entry in files if entry.get("uem")
    } or None

    report: dict = {
        "corpus": corpus_name,
        "system": system_name,
        "device": device,
        "num_files": len(files),
        "collars": {},
    }

    for collar in collars:
        corpus_score = score_corpus(ref_by_uri, hyp_by_uri, uem_by_uri, collar=collar)
        by_bucket: dict[str, list] = defaultdict(list)
        for result in corpus_score.per_uri:
            num_ref = per_file.get(result.uri, {}).get("num_ref_speakers")
            if num_ref:
                by_bucket[bucket_for(num_ref)].append(result)
        bucket_report = {}
        for name, _, _ in SPEAKER_BUCKETS:
            results = by_bucket.get(name, [])
            if not results:
                continue
            total = sum(r.total for r in results)
            bucket_report[name] = {
                "num_files": len(results),
                "der": (
                    sum(r.missed + r.false_alarm + r.confusion for r in results) / total
                    if total > 0
                    else 0.0
                ),
                "jer": _mean([r.jer for r in results]),
            }
        report["collars"][str(collar)] = {
            **corpus_score.to_dict(),
            "by_speaker_count": bucket_report,
        }

    rtfs = [
        meta["real_time_factor"]
        for meta in per_file.values()
        if meta.get("real_time_factor")
    ]
    saturation_eligible = [
        meta
        for meta in per_file.values()
        if meta.get("num_ref_speakers") and meta["num_ref_speakers"] <= 8
    ]
    saturated = [m for m in saturation_eligible if m.get("speakers_saturated")]
    report["real_time_factor"] = {"mean": _mean(rtfs), "median": _median(rtfs)}
    report["speakers_saturated"] = {
        "eligible_files": len(saturation_eligible),
        "saturated_files": len(saturated),
        "rate": (
            len(saturated) / len(saturation_eligible) if saturation_eligible else None
        ),
    }
    report["per_file"] = per_file
    report["errors"] = {
        uri: meta["error"] for uri, meta in per_file.items() if "error" in meta
    }
    return report


def _load_ref(entry: dict) -> list[Segment]:
    from score import parse_rttm

    by_uri = parse_rttm(entry["rttm_path"])
    return by_uri.get(entry["uri"], [])


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, help="corpora.py manifest JSON")
    parser.add_argument(
        "--corpus", required=True, help="Manifest corpus key, e.g. voxconverse_test"
    )
    parser.add_argument("--system", required=True, choices=sorted(SYSTEMS))
    parser.add_argument(
        "--out-dir", default=None, help="Required unless --format probs"
    )
    parser.add_argument(
        "--model", required=True, help="Model name/dir/reference for the system"
    )
    parser.add_argument("--antfly-inference", default="antfly-inference")
    parser.add_argument(
        "--backend", default=None, choices=[None, "native", "metal", "cuda"]
    )
    parser.add_argument(
        "--profile",
        default=None,
        choices=[
            None,
            "offline",
            "low_latency",
            "very_low_latency",
            "ultra_low_latency",
        ],
    )
    parser.add_argument(
        "--server-url", default="http://localhost:8080", help="cam_baseline server"
    )
    parser.add_argument(
        "--device", default="cpu", help="transformers device (cpu, mps, cuda)"
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.5,
        help="transformers extract_speaker_dict threshold",
    )
    parser.add_argument("--collars", default="0.25,0.0")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Only run the first N files (smoke/subset runs)",
    )
    parser.add_argument(
        "--format",
        default="segments",
        choices=["segments", "probs"],
        help="'segments' scores the usual way; 'probs' dumps --probs-dir "
        "<uri>.npy frame probabilities instead (no scoring), for tune.py",
    )
    parser.add_argument(
        "--probs-dir", default=None, help="Output dir for --format probs"
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)

    manifest = load_manifest(args.manifest)
    corpus = manifest["corpora"][args.corpus]
    files = corpus["files"]
    if args.limit:
        files = files[: args.limit]

    system = build_system(args)

    if args.format == "probs":
        if not args.probs_dir:
            raise SystemExit("--format probs requires --probs-dir")
        timings = dump_probs(system, files, Path(args.probs_dir))
        print(
            json.dumps(
                {"corpus": args.corpus, "system": args.system, "files": timings},
                indent=2,
            )
        )
        return 0

    if not args.out_dir:
        raise SystemExit("--out-dir is required for --format segments")
    out_dir = Path(args.out_dir)
    hyp_by_uri, per_file = run_corpus(system, files, out_dir / "rttm")

    collars = tuple(float(c) for c in args.collars.split(","))
    device = args.device if args.system == "transformers" else args.backend
    report = build_report(
        args.corpus, args.system, files, hyp_by_uri, per_file, collars, device
    )
    report["corpus_license"] = corpus.get("license")
    report["model"] = args.model

    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "report.json"
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "per_file"}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
