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

"""Tests for systems.py against a fake antfly-inference executable and a
mocked /chunk HTTP response, since the real binary and server are not
available to this harness yet."""

import json
import os
import stat
import wave

import pytest

from systems import (
    AntflySystem,
    AntflySystemError,
    CamBaselineSystem,
    _segments_from_chunk_response,
    _segments_from_speaker_dict,
)


def write_silence_wav(path, seconds=1.0, rate=16000):
    with wave.open(str(path), "wb") as handle:
        handle.setnchannels(1)
        handle.setsampwidth(2)
        handle.setframerate(rate)
        handle.writeframes(b"\x00\x00" * int(seconds * rate))


def write_fake_antfly_inference(path, stdout_json=None, stdout_text=None, exit_code=0):
    body = stdout_text if stdout_text is not None else json.dumps(stdout_json)
    script = f"""#!/usr/bin/env python3
import sys
sys.stdout.write({body!r})
sys.exit({exit_code})
"""
    path.write_text(script)
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def test_antfly_system_parses_json_output(tmp_path):
    audio = tmp_path / "a.wav"
    write_silence_wav(audio)
    fake = tmp_path / "antfly-inference"
    write_fake_antfly_inference(
        fake,
        stdout_json={
            "speakers_saturated": False,
            "segments": [
                {"start": 0.0, "end": 1.5, "speaker": "SPEAKER_00"},
                {"start": 1.5, "end": 3.0, "speaker": "SPEAKER_01"},
            ],
            "audio_seconds": 3.0,
            "timing_ms": {"total": 42},
        },
    )
    system = AntflySystem(
        model="nvidia/Nemotron-3-Diarization", antfly_inference=str(fake)
    )
    result = system.run(audio)
    assert [(s.speaker, s.start, s.end) for s in result.segments] == [
        ("SPEAKER_00", 0.0, 1.5),
        ("SPEAKER_01", 1.5, 3.0),
    ]
    assert result.audio_seconds == 3.0
    assert result.speakers_saturated is False
    assert result.extra["timing_ms"] == {"total": 42}
    assert result.wall_seconds > 0


def test_antfly_system_passes_backend_and_profile(tmp_path):
    audio = tmp_path / "a.wav"
    write_silence_wav(audio)
    fake = tmp_path / "antfly-inference"
    # Echo argv back as JSON so we can assert on the constructed command.
    script = """#!/usr/bin/env python3
import json, sys
print(json.dumps({"segments": [], "audio_seconds": 1.0, "argv": sys.argv[1:]}))
"""
    fake.write_text(script)
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    system = AntflySystem(
        model="m", antfly_inference=str(fake), backend="metal", profile="offline"
    )
    command = system._command(audio, "json")
    assert command == [
        str(fake),
        "diarize",
        str(audio),
        "--model",
        "m",
        "--format",
        "json",
        "--backend",
        "metal",
        "--profile",
        "offline",
    ]
    result = system.run(audio)
    assert result.segments == []


def test_antfly_system_raises_on_nonzero_exit(tmp_path):
    audio = tmp_path / "a.wav"
    write_silence_wav(audio)
    fake = tmp_path / "antfly-inference"
    write_fake_antfly_inference(fake, stdout_text="boom", exit_code=1)
    system = AntflySystem(model="m", antfly_inference=str(fake))
    with pytest.raises(AntflySystemError):
        system.run(audio)


def test_antfly_system_raises_on_invalid_json(tmp_path):
    audio = tmp_path / "a.wav"
    write_silence_wav(audio)
    fake = tmp_path / "antfly-inference"
    write_fake_antfly_inference(fake, stdout_text="not json")
    system = AntflySystem(model="m", antfly_inference=str(fake))
    with pytest.raises(AntflySystemError):
        system.run(audio)


def test_segments_from_speaker_dict_matches_extract_speaker_dict_shape():
    # Observed shape from transformers 5.27's
    # Nemotron3DiarizationProcessor.extract_speaker_dict: one flat,
    # chronological list of {"Start", "End", "Speaker"} dicts per batch item.
    speaker_dict = [
        [
            {"Start": 0.0, "End": 1.0, "Speaker": 0},
            {"Start": 1.0, "End": 2.0, "Speaker": 1},
            {"Start": 2.0, "End": 3.0, "Speaker": 0},
        ]
    ]
    segments = _segments_from_speaker_dict(speaker_dict)
    labels = sorted({s.speaker for s in segments})
    assert labels == ["SPEAKER_00", "SPEAKER_01"]
    assert len(segments) == 3
    assert segments[1].speaker == "SPEAKER_01"
    assert segments[1].start == 1.0 and segments[1].end == 2.0


def test_segments_from_speaker_dict_flattens_multiple_batch_items():
    speaker_dict = [
        [{"Start": 0.0, "End": 1.0, "Speaker": 0}],
        [{"Start": 0.0, "End": 1.0, "Speaker": 0}],
    ]
    segments = _segments_from_speaker_dict(speaker_dict)
    assert len(segments) == 2


def test_segments_from_speaker_dict_accepts_dict_keyed_by_speaker():
    # Also accepted in case a future processor version groups by speaker.
    speaker_dict = {0: [(0.0, 1.0), (2.0, 3.0)], 1: [(1.0, 2.0)]}
    segments = _segments_from_speaker_dict(speaker_dict)
    labels = sorted({s.speaker for s in segments})
    assert labels == ["SPEAKER_00", "SPEAKER_01"]
    assert len(segments) == 3

    speaker_dict_dicts = {"SPEAKER_00": [{"start": 0.0, "end": 1.0}]}
    segments = _segments_from_speaker_dict(speaker_dict_dicts)
    assert segments == [__import__("score").Segment("SPEAKER_00", 0.0, 1.0)]


def test_cam_baseline_mocked_response(monkeypatch, tmp_path):
    audio = tmp_path / "a.wav"
    write_silence_wav(audio, seconds=2.0)

    mocked_payload = {
        "object": "chunk.embedding.list",
        "data": [
            {
                "descriptor": {},
                "mime_type": "audio/wav",
                "outputs": [
                    {
                        "name": "diarize",
                        "kind": "diarize",
                        "speaker_spans": [
                            {
                                "start_ns": 0,
                                "end_ns": 1_000_000_000,
                                "speaker_index": 0,
                            },
                            {
                                "start_ns": 1_000_000_000,
                                "end_ns": 2_000_000_000,
                                "speaker_index": 1,
                            },
                            {
                                "start_ns": 2_000_000_000,
                                "end_ns": 2_500_000_000,
                            },  # unassigned/silence: no speaker_index
                        ],
                    }
                ],
            }
        ],
    }

    class FakeResponse:
        status_code = 200

        def json(self):
            return mocked_payload

        text = "ok"

    captured = {}

    def fake_post(url, json=None, timeout=None):
        captured["url"] = url
        captured["json"] = json
        return FakeResponse()

    system = CamBaselineSystem(
        server_url="http://localhost:8080", model="campplus.onnx"
    )
    # requests is imported inside run(); patch sys.modules so that import
    # resolves to our fake module instead of hitting the network.
    import sys

    sys.modules["requests"] = _FakeRequestsModule(fake_post)
    try:
        result = system.run(audio)
    finally:
        del sys.modules["requests"]

    assert captured["url"] == "http://localhost:8080/chunk"
    assert captured["json"]["outputs"]["targets"][0]["kind"] == "diarize"
    # The server rejects a boundary that names a model instead of a target.
    assert (
        captured["json"]["outputs"]["boundary_model"]
        == captured["json"]["outputs"]["targets"][0]["name"]
    )
    assert [(s.speaker, s.start, s.end) for s in result.segments] == [
        ("SPEAKER_00", 0.0, 1.0),
        ("SPEAKER_01", 1.0, 2.0),
    ]
    assert result.speakers_saturated is None


class _FakeRequestsModule:
    def __init__(self, post_fn):
        self.post = post_fn


def test_segments_from_chunk_response_skips_unassigned_and_other_targets():
    payload = {
        "data": [
            {
                "outputs": [
                    {
                        "name": "other",
                        "speaker_spans": [
                            {"start_ns": 0, "end_ns": 1, "speaker_index": 0}
                        ],
                    },
                    {
                        "name": "diarize",
                        "speaker_spans": [
                            {
                                "start_ns": 0,
                                "end_ns": 1_000_000_000,
                                "speaker_index": 0,
                            },
                            {"start_ns": 1_000_000_000, "end_ns": 2_000_000_000},
                        ],
                    },
                ]
            }
        ]
    }
    segments = _segments_from_chunk_response(payload, "diarize")
    assert len(segments) == 1
    assert segments[0].speaker == "SPEAKER_00"
