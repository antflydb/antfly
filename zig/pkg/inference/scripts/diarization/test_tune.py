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

"""tune.py grid search against synthetic per-frame probabilities.

Builds dev files whose ground truth needs a *low* onset threshold to recover
a quiet speaker, checks that the grid search picks a low-onset config on
dev, and that multi-corpus pooling reports each corpus's own optimum
alongside a pooled choice that is evaluated on eval splits.
"""

import json

import numpy as np
import pytest

import tune as tune_module
from postprocess import PostprocessConfig


def write_rttm(path, uri, segments):
    lines = [
        f"SPEAKER {uri} 1 {start:.3f} {end - start:.3f} <NA> <NA> {speaker} <NA> <NA>"
        for speaker, start, end in segments
    ]
    path.write_text("\n".join(lines) + "\n")


def make_probs(num_frames, speaker_prob):
    """One speaker slot (0) active at `speaker_prob` for the whole clip."""
    probs = np.zeros((num_frames, 8), dtype=np.float32)
    probs[:, 0] = speaker_prob
    return probs


def _manifest_entry(tmp_path, uri, rttm_segments, num_speakers=1):
    rttm = tmp_path / f"{uri}.rttm"
    write_rttm(rttm, uri, rttm_segments)
    return {"uri": uri, "rttm_path": str(rttm), "num_speakers": num_speakers}


def test_grid_configs_filters_offset_above_onset():
    grid = {
        "onset": [0.5],
        "offset": [0.4, 0.6],
        "onset_pad": [0.0],
        "offset_pad": [0.0],
        "min_speech": [0.0],
        "min_silence": [0.0],
    }
    configs = list(tune_module.grid_configs(grid))
    assert len(configs) == 1
    assert configs[0].offset == 0.4


def test_load_corpus_caches_probs_and_ref(tmp_path):
    probs_dir = tmp_path / "probs"
    probs_dir.mkdir()
    np.save(probs_dir / "f1.npy", make_probs(50, 0.9))
    entry = _manifest_entry(tmp_path, "f1", [("SPEAKER_00", 0.0, 0.5)])

    cached = tune_module.load_corpus([entry], probs_dir)
    assert len(cached) == 1
    assert cached[0].uri == "f1"
    assert cached[0].probs.shape == (50, 8)
    assert [(s.speaker, s.start, s.end) for s in cached[0].ref] == [
        ("SPEAKER_00", 0.0, 0.5)
    ]


def test_multi_corpus_tune_prefers_lower_onset_for_quiet_speaker(tmp_path):
    frame_seconds = 0.01
    num_frames = 200  # 2.0s, quiet speaker at 0.45 confidence throughout

    probs_dir = tmp_path / "probs"
    probs_dir.mkdir()
    np.save(probs_dir / "dev1.npy", make_probs(num_frames, 0.45))
    entry = _manifest_entry(tmp_path, "dev1", [("SPEAKER_00", 0.0, 2.0)])
    cached = tune_module.load_corpus([entry], probs_dir)

    grid = {
        "onset": [0.4, 0.5],
        "offset": [0.4, 0.5],
        "onset_pad": [0.0],
        "offset_pad": [0.0],
        "min_speech": [0.0],
        "min_silence": [0.0],
    }
    result = tune_module.multi_corpus_tune(
        {"only_corpus": cached}, grid, frame_seconds, selection_collar=0.0
    )
    best = result["per_corpus"]["only_corpus"]
    assert best["best_config"]["onset"] <= 0.45
    assert best["best_der"] == pytest.approx(0.0)
    # offset<=onset keeps (0.4,0.4), (0.5,0.4), (0.5,0.5).
    assert best["grid_size"] == 3
    # With one dev corpus, pooled matches the single corpus exactly.
    assert result["pooled"]["best_der"] == pytest.approx(0.0)
    assert result["pooled"]["best_config"]["onset"] <= 0.45


def test_multi_corpus_tune_reports_each_corpus_and_a_pooled_compromise(tmp_path):
    frame_seconds = 0.01
    probs_dir = tmp_path / "probs"
    probs_dir.mkdir()

    # Corpus A only works well with a low onset (quiet speaker).
    np.save(probs_dir / "a1.npy", make_probs(100, 0.42))
    entry_a = _manifest_entry(tmp_path, "a1", [("SPEAKER_00", 0.0, 1.0)])
    # Corpus B only works well with a high onset (a corpus where a low
    # onset would hallucinate speech from a louder noise floor): give it a
    # a speaker active for the whole clip at high confidence, so either
    # onset recovers it fine, but pair it with false-positive-prone probs
    # at low onset by using a non-speaker slot sitting just above a low
    # onset throughout.
    probs_b = make_probs(100, 0.9)
    probs_b[:, 1] = 0.5  # a second slot a low (0.4) onset wrongly fires on
    np.save(probs_dir / "b1.npy", probs_b)
    entry_b = _manifest_entry(tmp_path, "b1", [("SPEAKER_00", 0.0, 1.0)])

    cached_a = tune_module.load_corpus([entry_a], probs_dir)
    cached_b = tune_module.load_corpus([entry_b], probs_dir)

    grid = {
        "onset": [0.4, 0.8],
        "offset": [0.4, 0.8],
        "onset_pad": [0.0],
        "offset_pad": [0.0],
        "min_speech": [0.0],
        "min_silence": [0.0],
    }
    result = tune_module.multi_corpus_tune(
        {"corpus_a": cached_a, "corpus_b": cached_b},
        grid,
        frame_seconds,
        selection_collar=0.0,
    )
    assert set(result["per_corpus"]) == {"corpus_a", "corpus_b"}
    # Corpus A's own optimum needs the low onset to recover its speaker.
    assert result["per_corpus"]["corpus_a"]["best_config"]["onset"] == 0.4
    # Corpus B's own optimum needs the high onset to avoid the false alarm.
    assert result["per_corpus"]["corpus_b"]["best_config"]["onset"] == 0.8
    # The pooled choice is a single config scored against both corpora at
    # once, not required to match either individual optimum.
    assert result["pooled"]["best_config"] is not None
    assert result["pooled"]["grid_size"] == 3  # offset<=onset: (.4,.4)(.8,.4)(.8,.8)


def test_evaluate_config_on_corpus_scores_under_fixed_config(tmp_path):
    frame_seconds = 0.01
    probs_dir = tmp_path / "probs"
    probs_dir.mkdir()
    np.save(probs_dir / "e1.npy", make_probs(100, 0.9))
    files = [_manifest_entry(tmp_path, "e1", [("SPEAKER_00", 0.0, 1.0)])]

    config = PostprocessConfig(onset=0.5, offset=0.5)
    report = tune_module.evaluate_config_on_corpus(
        "eval_corpus",
        files,
        probs_dir,
        frame_seconds,
        config,
        collars=(0.0,),
        profile="offline",
    )
    assert report["profile"] == "offline"
    assert report["postprocess_config"]["onset"] == 0.5
    assert report["collars"]["0.0"]["der"] == pytest.approx(0.0)


def test_main_writes_report_with_tuning_and_eval(tmp_path):
    frame_seconds = 0.01
    probs_dir_a = tmp_path / "probs" / "dev_a"
    probs_dir_a.mkdir(parents=True)
    probs_dir_b = tmp_path / "probs" / "dev_b"
    probs_dir_b.mkdir(parents=True)
    probs_dir_eval_a = tmp_path / "probs" / "eval_a"
    probs_dir_eval_a.mkdir(parents=True)
    probs_dir_eval_b = tmp_path / "probs" / "eval_b"
    probs_dir_eval_b.mkdir(parents=True)

    np.save(probs_dir_a / "da.npy", make_probs(50, 0.9))
    np.save(probs_dir_b / "db.npy", make_probs(50, 0.9))
    np.save(probs_dir_eval_a / "ea.npy", make_probs(50, 0.9))
    np.save(probs_dir_eval_b / "eb.npy", make_probs(50, 0.9))

    rttm_da = tmp_path / "da.rttm"
    rttm_db = tmp_path / "db.rttm"
    rttm_ea = tmp_path / "ea.rttm"
    rttm_eb = tmp_path / "eb.rttm"
    write_rttm(rttm_da, "da", [("SPEAKER_00", 0.0, 0.5)])
    write_rttm(rttm_db, "db", [("SPEAKER_00", 0.0, 0.5)])
    write_rttm(rttm_ea, "ea", [("SPEAKER_00", 0.0, 0.5)])
    write_rttm(rttm_eb, "eb", [("SPEAKER_00", 0.0, 0.5)])

    manifest = {
        "corpora": {
            "dev_a": {
                "files": [{"uri": "da", "rttm_path": str(rttm_da), "num_speakers": 1}]
            },
            "dev_b": {
                "files": [{"uri": "db", "rttm_path": str(rttm_db), "num_speakers": 1}]
            },
            "eval_a": {
                "files": [{"uri": "ea", "rttm_path": str(rttm_ea), "num_speakers": 1}]
            },
            "eval_b": {
                "files": [{"uri": "eb", "rttm_path": str(rttm_eb), "num_speakers": 1}]
            },
        }
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    # Probs-root layout: <probs-root>/<corpus>/<uri>.npy
    probs_root = tmp_path / "probs"

    grid_path = tmp_path / "grid.json"
    grid_path.write_text(
        json.dumps(
            {
                "onset": [0.5],
                "offset": [0.5],
                "onset_pad": [0.0],
                "offset_pad": [0.0],
                "min_speech": [0.0],
                "min_silence": [0.0],
            }
        )
    )

    out_path = tmp_path / "report.json"
    code = tune_module.main(
        [
            "--manifest",
            str(manifest_path),
            "--dev-corpora",
            "dev_a,dev_b",
            "--eval-corpora",
            "eval_a,eval_b",
            "--probs-root",
            str(probs_root),
            "--profile",
            "offline",
            "--grid-json",
            str(grid_path),
            "--out",
            str(out_path),
        ]
    )
    assert code == 0
    report = json.loads(out_path.read_text())
    assert report["profile"] == "offline"
    assert report["dev_corpora"] == ["dev_a", "dev_b"]
    assert report["eval_corpora"] == ["eval_a", "eval_b"]
    assert set(report["tuning"]["per_corpus"]) == {"dev_a", "dev_b"}
    assert report["tuning"]["pooled"]["best_config"]["onset"] == 0.5
    assert report["chosen_config"]["onset"] == 0.5
    assert report["eval"]["eval_a"]["collars"]["0.25"]["der"] == pytest.approx(0.0)
    assert report["eval"]["eval_b"]["collars"]["0.0"]["der"] == pytest.approx(0.0)


def test_main_rejects_empty_grid(tmp_path):
    probs_dir = tmp_path / "probs" / "dev_a"
    probs_dir.mkdir(parents=True)
    np.save(probs_dir / "da.npy", make_probs(10, 0.9))
    rttm = tmp_path / "da.rttm"
    write_rttm(rttm, "da", [("SPEAKER_00", 0.0, 0.1)])

    manifest = {
        "corpora": {
            "dev_a": {
                "files": [{"uri": "da", "rttm_path": str(rttm), "num_speakers": 1}]
            },
        }
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    grid_path = tmp_path / "grid.json"
    # Every combination has offset > onset, so grid_configs yields nothing.
    grid_path.write_text(
        json.dumps(
            {
                "onset": [0.2],
                "offset": [0.9],
                "onset_pad": [0.0],
                "offset_pad": [0.0],
                "min_speech": [0.0],
                "min_silence": [0.0],
            }
        )
    )

    with pytest.raises(ValueError):
        tune_module.main(
            [
                "--manifest",
                str(manifest_path),
                "--dev-corpora",
                "dev_a",
                "--eval-corpora",
                "dev_a",
                "--probs-root",
                str(tmp_path / "probs"),
                "--profile",
                "offline",
                "--grid-json",
                str(grid_path),
                "--out",
                str(tmp_path / "out.json"),
            ]
        )
