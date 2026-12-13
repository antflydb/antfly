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

"""Diarization systems that run.py can qualify.

Each system exposes a single ``run(audio_path, audio_seconds) -> RunResult``.
``audio_seconds`` is passed in (from the manifest or a local probe) so a
system that cannot report it itself still yields a usable real-time factor.

Systems:

- ``AntflySystem``: shells out to the Antfly inference CLI contract described
  in the runtime plan (`antfly-inference diarize <audio> --model <dir>
  [--backend] [--profile] --format json`). That binary is being written in
  parallel; this is tested against a fake executable (test_systems.py).
- ``TransformersSystem``: the Hugging Face `nvidia/Nemotron-3-Diarization`
  reference implementation, used to produce the first real numbers.
- ``CamBaselineSystem``: the current CAM++ media-pass path via a running
  Antfly inference server's `/chunk` diarize output target. Written and
  unit-tested against a mocked HTTP response only; not run for real here.
"""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
import json
from pathlib import Path
import subprocess
import time
import wave

from score import Segment


def wav_duration_seconds(path) -> float:
    with wave.open(str(path), "rb") as handle:
        frames = handle.getnframes()
        rate = handle.getframerate()
        return frames / float(rate) if rate else 0.0


@dataclass
class RunResult:
    segments: list[Segment]
    audio_seconds: float
    wall_seconds: float
    speakers_saturated: bool | None = None
    extra: dict = field(default_factory=dict)

    @property
    def real_time_factor(self) -> float:
        return self.audio_seconds / self.wall_seconds if self.wall_seconds > 0 else 0.0


class AntflySystemError(RuntimeError):
    pass


@dataclass
class AntflySystem:
    model: str
    antfly_inference: str = "antfly-inference"
    backend: str | None = None
    profile: str | None = None

    name = "antfly"

    def _command(
        self, audio_path, fmt: str, extra_args: list[str] | None = None
    ) -> list[str]:
        command = [
            self.antfly_inference,
            "diarize",
            str(audio_path),
            "--model",
            self.model,
            "--format",
            fmt,
        ]
        if self.backend:
            command += ["--backend", self.backend]
        if self.profile:
            command += ["--profile", self.profile]
        if extra_args:
            command += extra_args
        return command

    def run(self, audio_path, audio_seconds: float | None = None) -> RunResult:
        command = self._command(audio_path, "json")
        start = time.perf_counter()
        completed = subprocess.run(command, capture_output=True, text=True)
        wall = time.perf_counter() - start
        if completed.returncode != 0:
            raise AntflySystemError(
                f"{self.antfly_inference} exited {completed.returncode}: {completed.stderr.strip()}"
            )
        try:
            payload = json.loads(completed.stdout)
        except json.JSONDecodeError as error:
            raise AntflySystemError(
                f"non-JSON output from {self.antfly_inference}: {error}"
            ) from error
        segments = [
            Segment(item["speaker"], float(item["start"]), float(item["end"]))
            for item in payload.get("segments", [])
        ]
        resolved_audio_seconds = float(
            payload.get("audio_seconds", audio_seconds or 0.0)
        )
        return RunResult(
            segments=segments,
            audio_seconds=resolved_audio_seconds,
            wall_seconds=wall,
            speakers_saturated=payload.get("speakers_saturated"),
            extra={"timing_ms": payload.get("timing_ms", {})},
        )

    def run_probs(self, audio_path, output_npy_path) -> None:
        """Invoke `--format probs --output <path>` per the probs CLI extension."""
        command = self._command(
            audio_path, "probs", extra_args=["--output", str(output_npy_path)]
        )
        completed = subprocess.run(command, capture_output=True, text=True)
        if completed.returncode != 0:
            raise AntflySystemError(
                f"{self.antfly_inference} exited {completed.returncode}: {completed.stderr.strip()}"
            )


@dataclass
class TransformersSystem:
    model: str
    device: str = "cpu"
    threshold: float = 0.5
    # A streaming latency profile runs the whole recording with that
    # profile's chunking (chunk/right context from the processor's streaming
    # modes, FIFO and update period from `streaming_config`), which is what
    # a live session computes; None keeps the offline chunking.
    profile: str | None = None

    name = "transformers"

    def __post_init__(self):
        self._model = None
        self._processor = None

    def _load(self):
        if self._model is not None:
            return
        # Imported lazily: torch/transformers/soundfile are optional extras
        # (`uv sync --extra transformers`), not needed by score.py/run.py's
        # antfly or cam_baseline paths.
        import torch
        from transformers import AutoModelForAudioFrameClassification, AutoProcessor

        self._torch = torch
        self._processor = AutoProcessor.from_pretrained(self.model)
        self._model = AutoModelForAudioFrameClassification.from_pretrained(self.model)
        self._model.to(self.device)
        self._model.eval()
        if self.profile and self.profile != "offline":
            chunk, right = self._processor.streaming_modes[self.profile]
            config = self._model.config
            streaming = config.streaming_config
            get = (
                (lambda key: streaming[key])
                if isinstance(streaming, dict)
                else (lambda key: getattr(streaming, key))
            )
            config.chunk_length = chunk
            config.chunk_right_context = right
            config.chunk_left_context = 0
            config.fifo_length = get("fifo_length")
            config.speaker_cache_update_period = get("speaker_cache_update_period")

    def _load_audio(self, audio_path):
        import soundfile as sf

        audio, rate = sf.read(str(audio_path), dtype="float32", always_2d=False)
        if audio.ndim > 1:
            audio = audio.mean(axis=1)
        return audio, rate

    def _logits(self, audio_path):
        self._load()
        audio, rate = self._load_audio(audio_path)
        inputs = self._processor(audio, sampling_rate=rate, return_tensors="pt")
        inputs = {k: v.to(self.device) for k, v in inputs.items()}
        with self._torch.no_grad():
            outputs = self._model(**inputs)
        return outputs.logits[0].to("cpu"), len(audio) / float(rate)

    def run(self, audio_path, audio_seconds: float | None = None) -> RunResult:
        start = time.perf_counter()
        logits, measured_audio_seconds = self._logits(audio_path)
        speaker_dict = self._processor.extract_speaker_dict(
            logits.unsqueeze(0), threshold=self.threshold
        )
        wall = time.perf_counter() - start
        segments = _segments_from_speaker_dict(speaker_dict)
        saturated = len({s.speaker for s in segments}) >= 8
        return RunResult(
            segments=segments,
            audio_seconds=audio_seconds or measured_audio_seconds,
            wall_seconds=wall,
            # Not reported by extract_speaker_dict; inferred from whether all
            # 8 speaker slots appear at all in this file's output. A weaker
            # proxy than the design doc's cache-level signal, but honestly
            # labeled as such via `extra`.
            speakers_saturated=saturated,
            extra={
                "threshold": self.threshold,
                "device": self.device,
                "speakers_saturated_is_inferred": True,
            },
        )

    def frame_probabilities(self, audio_path):
        """Raw [frames, speaker_slots] sigmoid activity, for `--format probs`."""
        logits, audio_seconds = self._logits(audio_path)
        probs = logits.sigmoid().numpy()
        return probs, audio_seconds


def _segments_from_speaker_dict(speaker_dict) -> list[Segment]:
    """Normalize `Nemotron3DiarizationProcessor.extract_speaker_dict`'s
    return shape to Segments.

    Observed shape (transformers 5.27, nvidia/Nemotron-3-Diarization): a
    list with one entry per batch item, each entry a flat list of
    `{"Start": float, "End": float, "Speaker": int}` dicts in chronological
    order (not grouped by speaker). We flatten across the batch dimension
    (run.py always calls with batch size 1) and also accept a dict keyed by
    speaker id, each mapping to a list of (start, end) tuples or dicts, in
    case a future processor version groups by speaker instead.
    """
    segments: list[Segment] = []

    def label_for(speaker_id) -> str:
        if isinstance(speaker_id, str) and speaker_id.startswith("SPEAKER_"):
            return speaker_id
        try:
            return f"SPEAKER_{int(speaker_id):02d}"
        except (TypeError, ValueError):
            return f"SPEAKER_{speaker_id}"

    if isinstance(speaker_dict, dict):
        for speaker_id, spans in speaker_dict.items():
            label = label_for(speaker_id)
            for span in spans:
                start, end = (
                    (span["start"], span["end"]) if isinstance(span, dict) else span
                )
                segments.append(Segment(label, float(start), float(end)))
        return segments

    for batch_item in speaker_dict:
        for entry in batch_item:
            start = entry.get("Start", entry.get("start"))
            end = entry.get("End", entry.get("end"))
            speaker_id = entry.get("Speaker", entry.get("speaker"))
            segments.append(Segment(label_for(speaker_id), float(start), float(end)))
    return segments


class CamBaselineError(RuntimeError):
    pass


@dataclass
class CamBaselineSystem:
    """The pre-removal CAM++ media-pass path, via POST /chunk on origin/main.

    Request/response shapes follow `specs/openapi/shared/chunking.yaml`
    (`ChunkOutputTarget` with `kind: diarize`, `ChunkOutputResult.speaker_spans`)
    and `specs/openapi/inference/api.yaml` `/chunk`. Written and unit-tested
    against a mocked response only (test_systems.py); the caller is expected
    to run this against a real server.
    """

    server_url: str
    model: str = "3dspeaker_speech_campplus_sv_en_voxceleb_16k.onnx"
    target_name: str = "diarize"
    timeout_seconds: float = 300.0

    name = "cam_baseline"

    def _request_body(self, audio_bytes: bytes, mime_type: str) -> dict:
        return {
            "input": {
                "type": "media",
                "data": base64.b64encode(audio_bytes).decode("ascii"),
                "mime_type": mime_type,
            },
            "outputs": {
                # The boundary names a target, not a model.
                "boundary_model": self.target_name,
                "targets": [
                    {"name": self.target_name, "kind": "diarize", "model": self.model}
                ],
            },
        }

    def run(self, audio_path, audio_seconds: float | None = None) -> RunResult:
        import requests

        audio_bytes = Path(audio_path).read_bytes()
        mime_type = (
            "audio/wav" if str(audio_path).lower().endswith(".wav") else "audio/flac"
        )
        body = self._request_body(audio_bytes, mime_type)
        start = time.perf_counter()
        response = requests.post(
            f"{self.server_url}/chunk", json=body, timeout=self.timeout_seconds
        )
        wall = time.perf_counter() - start
        if response.status_code != 200:
            raise CamBaselineError(
                f"/chunk returned {response.status_code}: {response.text}"
            )
        payload = response.json()
        segments = _segments_from_chunk_response(payload, self.target_name)
        return RunResult(
            segments=segments,
            audio_seconds=audio_seconds or wav_duration_seconds(audio_path),
            wall_seconds=wall,
            speakers_saturated=None,  # not a concept CAM++'s 64-speaker registry reports
        )


def _segments_from_chunk_response(payload: dict, target_name: str) -> list[Segment]:
    segments: list[Segment] = []
    for item in payload.get("data", []):
        for output in item.get("outputs", []):
            if output.get("name") != target_name:
                continue
            for span in output.get("speaker_spans", []):
                index = span.get("speaker_index")
                if index is None:
                    continue  # unassigned/silence interval
                start = span["start_ns"] / 1e9
                end = span["end_ns"] / 1e9
                segments.append(Segment(f"SPEAKER_{index:02d}", start, end))
    return segments


SYSTEMS = {
    "antfly": AntflySystem,
    "transformers": TransformersSystem,
    "cam_baseline": CamBaselineSystem,
}
