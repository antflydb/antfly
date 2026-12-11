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

Builds a dev file whose ground truth needs a *low* onset threshold to
recover a quiet speaker, and an eval file sharing that property, then checks
that the grid search picks a low-onset config on dev and that the reported
eval numbers reflect that choice (while a bad config, mismatched to the
signal, would not).
"""

import json

import numpy as np
import pytest

import tune as tune_module
from postprocess import PostprocessConfig
from systems import wav_duration_seconds  # noqa: F401  (import smoke check)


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


def test_grid_search_prefers_lower_onset_for_quiet_speaker(tmp_path):
    frame_seconds = 0.01
    num_frames = 200  # 2.0s

    dev_probs_dir = tmp_path / "dev_probs"
    eval_probs_dir = tmp_path / "eval_probs"
    dev_probs_dir.mkdir()
    eval_probs_dir.mkdir()

    # The model is only 45% confident throughout (e.g. a soft-spoken
    # speaker); a 0.5 onset threshold never fires, a 0.4 one recovers it
    # fully.
    np.save(dev_probs_dir / "dev1.npy", make_probs(num_frames, 0.45))
    np.save(eval_probs_dir / "eval1.npy", make_probs(num_frames, 0.45))

    dev_rttm = tmp_path / "dev1.rttm"
    eval_rttm = tmp_path / "eval1.rttm"
    write_rttm(dev_rttm, "dev1", [("SPEAKER_00", 0.0, 2.0)])
    write_rttm(eval_rttm, "eval1", [("SPEAKER_00", 0.0, 2.0)])

    dev_files = [{"uri": "dev1", "rttm_path": str(dev_rttm), "num_speakers": 1}]
    eval_files = [{"uri": "eval1", "rttm_path": str(eval_rttm), "num_speakers": 1}]

    grid = {
        "onset": [0.4, 0.5],
        "offset": [0.4, 0.5],
        "onset_pad": [0.0],
        "offset_pad": [0.0],
        "min_speech": [0.0],
        "min_silence": [0.0],
    }

    best_config, best_dev_der, all_results = tune_module.tune(
        dev_files, dev_probs_dir, frame_seconds, grid, selection_collar=0.0
    )
    assert best_config.onset <= 0.45
    assert best_dev_der == pytest.approx(0.0)
    # offset<=onset keeps (0.4,0.4), (0.5,0.4), (0.5,0.5); (0.4,0.5) is
    # dropped since offset > onset is not a valid hysteresis band.
    assert len(all_results) == 3

    report = tune_module.evaluate_on_eval_split(
        "eval_corpus",
        eval_files,
        eval_probs_dir,
        frame_seconds,
        best_config,
        collars=(0.0,),
        profile="offline",
    )
    assert report["collars"]["0.0"]["der"] == pytest.approx(0.0)
    assert report["postprocess_config"]["onset"] <= 0.45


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


def test_main_writes_report(tmp_path):
    frame_seconds = 0.01
    probs_dir = tmp_path / "probs"
    probs_dir.mkdir()
    np.save(probs_dir / "f1.npy", make_probs(50, 0.9))

    rttm = tmp_path / "f1.rttm"
    write_rttm(rttm, "f1", [("SPEAKER_00", 0.0, 0.5)])

    manifest = {
        "corpora": {
            "dev": {
                "files": [{"uri": "f1", "rttm_path": str(rttm), "num_speakers": 1}]
            },
            "eval": {
                "files": [{"uri": "f1", "rttm_path": str(rttm), "num_speakers": 1}]
            },
        }
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    out_path = tmp_path / "report.json"
    code = tune_module.main(
        [
            "--manifest",
            str(manifest_path),
            "--dev-corpus",
            "dev",
            "--dev-probs-dir",
            str(probs_dir),
            "--eval-corpus",
            "eval",
            "--eval-probs-dir",
            str(probs_dir),
            "--profile",
            "offline",
            "--grid-json",
            str(_write_small_grid(tmp_path)),
            "--out",
            str(out_path),
        ]
    )
    assert code == 0
    report = json.loads(out_path.read_text())
    assert report["profile"] == "offline"
    assert "dev_der_at_selection" in report
    assert report["collars"]["0.25"]["der"] == pytest.approx(0.0)


def _write_small_grid(tmp_path):
    path = tmp_path / "grid.json"
    path.write_text(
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
    return path
