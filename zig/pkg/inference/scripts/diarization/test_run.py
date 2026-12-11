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

"""End-to-end test of run.py's antfly path against a fake executable and a
tiny two-file manifest, checking RTTM output, the report shape, speaker-count
bucketing, and speakers_saturated accounting."""

import json
import stat
import wave

import pytest

import run as run_module
from score import parse_rttm


def write_silence_wav(path, seconds, rate=16000):
    with wave.open(str(path), "wb") as handle:
        handle.setnchannels(1)
        handle.setsampwidth(2)
        handle.setframerate(rate)
        handle.writeframes(b"\x00\x00" * int(seconds * rate))


def write_rttm_file(path, uri, segments):
    lines = [
        f"SPEAKER {uri} 1 {start:.3f} {end - start:.3f} <NA> <NA> {speaker} <NA> <NA>"
        for speaker, start, end in segments
    ]
    path.write_text("\n".join(lines) + "\n")


@pytest.fixture
def fake_antfly_inference(tmp_path):
    """A fake executable keyed by audio basename -> canned JSON response."""
    responses_path = tmp_path / "responses.json"
    script_path = tmp_path / "antfly-inference"
    script = f"""#!/usr/bin/env python3
import json, sys
from pathlib import Path

audio = sys.argv[2]
responses = json.loads(Path({str(responses_path)!r}).read_text())
key = Path(audio).name
sys.stdout.write(json.dumps(responses[key]))
"""
    script_path.write_text(script)
    script_path.chmod(script_path.stat().st_mode | stat.S_IEXEC)

    def set_responses(mapping):
        responses_path.write_text(json.dumps(mapping))

    return script_path, set_responses


def test_run_antfly_end_to_end(tmp_path, fake_antfly_inference):
    script_path, set_responses = fake_antfly_inference

    # Two files: one 2-speaker (bucket 1-4) perfectly predicted, one
    # 6-speaker (bucket 5-8) with a missed speaker and speakers_saturated.
    audio_a = tmp_path / "a.wav"
    audio_b = tmp_path / "b.wav"
    write_silence_wav(audio_a, seconds=4.0)
    write_silence_wav(audio_b, seconds=6.0)

    ref_a = tmp_path / "a.rttm"
    ref_b = tmp_path / "b.rttm"
    write_rttm_file(
        ref_a,
        "a",
        [("SPEAKER_00", 0.0, 2.0), ("SPEAKER_01", 2.0, 4.0)],
    )
    write_rttm_file(
        ref_b,
        "b",
        [(f"SPEAKER_{i:02d}", i, i + 1) for i in range(6)],
    )

    set_responses(
        {
            "a.wav": {
                "speakers_saturated": False,
                "segments": [
                    {"start": 0.0, "end": 2.0, "speaker": "SPEAKER_00"},
                    {"start": 2.0, "end": 4.0, "speaker": "SPEAKER_01"},
                ],
                "audio_seconds": 4.0,
                "timing_ms": {"total": 10},
            },
            "b.wav": {
                "speakers_saturated": True,
                # Missing the last reference speaker entirely (5 of 6
                # covered) to exercise the missed-speech path.
                "segments": [
                    {"start": i, "end": i + 1, "speaker": f"SPEAKER_{i:02d}"}
                    for i in range(5)
                ],
                "audio_seconds": 6.0,
                "timing_ms": {"total": 20},
            },
        }
    )

    manifest = {
        "corpora": {
            "tiny": {
                "license": "CC BY 4.0",
                "files": [
                    {
                        "uri": "a",
                        "audio_path": str(audio_a),
                        "rttm_path": str(ref_a),
                        "num_speakers": 2,
                        "audio_seconds": 4.0,
                    },
                    {
                        "uri": "b",
                        "audio_path": str(audio_b),
                        "rttm_path": str(ref_b),
                        "num_speakers": 6,
                        "audio_seconds": 6.0,
                    },
                ],
            }
        }
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    out_dir = tmp_path / "out"
    code = run_module.main(
        [
            "--manifest",
            str(manifest_path),
            "--corpus",
            "tiny",
            "--system",
            "antfly",
            "--out-dir",
            str(out_dir),
            "--model",
            "nvidia/Nemotron-3-Diarization",
            "--antfly-inference",
            str(script_path),
            "--collars",
            "0.0",
        ]
    )
    assert code == 0

    # Per-file RTTM was written for both files.
    rttm_a = parse_rttm(out_dir / "rttm" / "a.rttm")
    assert len(rttm_a["a"]) == 2
    rttm_b = parse_rttm(out_dir / "rttm" / "b.rttm")
    assert len(rttm_b["b"]) == 5

    report = json.loads((out_dir / "report.json").read_text())
    assert report["num_files"] == 2
    assert report["corpus_license"] == "CC BY 4.0"

    collar0 = report["collars"]["0.0"]
    # File a: perfect match, DER 0. File b: 1/6 of a second-granularity ref
    # missed entirely (the last speaker's 1s span), so b's DER is 1/6.
    by_uri = {entry["uri"]: entry for entry in collar0["per_uri"]}
    assert by_uri["a"]["der"] == pytest.approx(0.0)
    assert by_uri["b"]["der"] == pytest.approx(1.0 / 6.0)

    buckets = collar0["by_speaker_count"]
    assert buckets["1-4"]["num_files"] == 1
    assert buckets["5-8"]["num_files"] == 1
    assert buckets["1-4"]["der"] == pytest.approx(0.0)
    assert buckets["5-8"]["der"] == pytest.approx(1.0 / 6.0)

    saturation = report["speakers_saturated"]
    assert saturation["eligible_files"] == 2  # both files have <= 8 speakers
    assert saturation["saturated_files"] == 1  # only file b reported it
    assert saturation["rate"] == pytest.approx(0.5)

    rtf = report["real_time_factor"]
    assert rtf["mean"] > 0


def test_bucket_for():
    assert run_module.bucket_for(1) == "1-4"
    assert run_module.bucket_for(4) == "1-4"
    assert run_module.bucket_for(5) == "5-8"
    assert run_module.bucket_for(8) == "5-8"
    assert run_module.bucket_for(9) == "9+"
    assert run_module.bucket_for(50) == "9+"


def test_run_records_system_failure_without_aborting(tmp_path, fake_antfly_inference):
    script_path, set_responses = fake_antfly_inference
    audio_a = tmp_path / "a.wav"
    write_silence_wav(audio_a, seconds=1.0)
    ref_a = tmp_path / "a.rttm"
    write_rttm_file(ref_a, "a", [("SPEAKER_00", 0.0, 1.0)])

    # No "a.wav" key in responses -> the fake executable raises a KeyError,
    # which prints a traceback and exits nonzero, which AntflySystem must
    # surface as a per-file error rather than crashing run.py.
    set_responses({})

    manifest = {
        "corpora": {
            "tiny": {
                "files": [
                    {
                        "uri": "a",
                        "audio_path": str(audio_a),
                        "rttm_path": str(ref_a),
                        "num_speakers": 1,
                    }
                ]
            }
        }
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))

    out_dir = tmp_path / "out"
    code = run_module.main(
        [
            "--manifest",
            str(manifest_path),
            "--corpus",
            "tiny",
            "--system",
            "antfly",
            "--out-dir",
            str(out_dir),
            "--model",
            "m",
            "--antfly-inference",
            str(script_path),
            "--collars",
            "0.0",
        ]
    )
    assert code == 0
    report = json.loads((out_dir / "report.json").read_text())
    assert "a" in report["errors"]
