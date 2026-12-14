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

"""Reference outputs of an NVIDIA streaming Sortformer checkpoint (`.nemo`) for the
native tests in `src/native_nemotron3_diarization.zig`.

    uv run reference.py <model.nemo> <out_dir>

Writes little-endian f32 files: `<clip>_audio.f32` (16 kHz mono),
`<clip>_features.f32` (`[frames, mels]`), `<clip>_embeds.f32` (pre-encode
output, `[frames / 8, d_model]`), `<clip>_step_probs.f32` (one step over
every embedding, `[frames / 8, speakers]`) and `<clip>_<profile>_probs.f32`
(NeMo's streaming inference with that latency profile),
`<clip>_<profile>_exact_probs.f32` (the same with each chunk's embeddings
taken from the whole recording, as Antfly computes them), plus
`reference.json` with the shapes and profiles.
"""

import json
import sys
from pathlib import Path

import numpy as np
import soundfile as sf
import torch
from scipy.signal import resample_poly

from nemo.collections.asr.models import SortformerEncLabelModel

TESTDATA = Path(__file__).resolve().parents[4] / "e2e" / "inference" / "testdata"

# (chunk, right context, FIFO, update period) in 80 ms frames: NVIDIA's
# published streaming Sortformer configurations.
PROFILES = {
    "offline": (340, 40, 40, 300),
    "low_latency": (6, 7, 188, 144),
    "ultra_low_latency": (3, 1, 188, 144),
}


def load(name: str) -> np.ndarray:
    audio, rate = sf.read(TESTDATA / name, dtype="float32")
    if rate != 16000:
        audio = resample_poly(audio, 16000, rate).astype(np.float32)
    return audio


def clips() -> dict[str, np.ndarray]:
    english, spanish = load("whisper_quality.wav"), load("whisper_spanish_quality.wav")
    pause = np.zeros(6400, dtype=np.float32)
    short = np.concatenate([english, pause, spanish, pause, english, pause, spanish])
    return {"short": short, "long": np.concatenate([short, pause] * 4)}


def save(out: Path, name: str, tensor) -> list[int]:
    array = np.ascontiguousarray(np.asarray(tensor, dtype=np.float32))
    array.tofile(out / f"{name}.f32")
    return list(array.shape)


def streaming_with_exact_embeddings(model, features, feature_length, embeds):
    """NeMo's streaming inference, except that each chunk's embeddings are
    the matching rows of the whole recording's pre-encode output rather than
    a pre-encode of the chunk's features alone, whose edges see zero padding
    instead of the neighbouring frames. Antfly computes these exact
    embeddings, so it matches this run to rounding; the default run differs
    near chunk edges."""
    factor = model.encoder.subsampling_factor
    pre_encode = model.encoder.pre_encode
    step = model.forward_streaming_step

    def exact_step(
        processed_signal,
        processed_signal_length,
        streaming_state,
        total_preds,
        drop_extra_pre_encoded=0,
        left_offset=0,
        right_offset=0,
    ):
        first = (total_preds.shape[1] * factor - left_offset) // factor
        rows = -(-processed_signal.shape[1] // factor)
        pre_encode.forward = lambda x, lengths: (
            embeds[:, first : first + rows],
            torch.tensor([rows]),
        )
        try:
            return step(
                processed_signal,
                processed_signal_length,
                streaming_state,
                total_preds,
                drop_extra_pre_encoded,
                left_offset,
                right_offset,
            )
        finally:
            del pre_encode.forward

    model.forward_streaming_step = exact_step
    try:
        return model.forward_streaming(features, feature_length)
    finally:
        del model.forward_streaming_step


@torch.no_grad()
def main() -> None:
    model_path, out = Path(sys.argv[1]), Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    model = SortformerEncLabelModel.restore_from(str(model_path), map_location="cpu")
    model.eval()
    modules = model.sortformer_modules
    meta = {
        "model": model_path.name,
        "streaming_mode": bool(model.streaming_mode),
        "chunk_left_context": modules.chunk_left_context,
        "shapes": {},
        "profiles": PROFILES,
    }
    for clip, audio in clips().items():
        meta["shapes"][f"{clip}_audio"] = save(out, f"{clip}_audio", audio)
        signal = torch.from_numpy(audio)[None]
        length = torch.tensor([audio.shape[0]])
        features, feature_length = model.preprocessor(
            input_signal=signal, length=length
        )
        features = features[:, :, : feature_length.max()]
        meta["shapes"][f"{clip}_features"] = save(
            out, f"{clip}_features", features[0].T
        )
        embeds, embed_length = model.encoder.pre_encode(
            x=features.transpose(1, 2), lengths=feature_length
        )
        meta["shapes"][f"{clip}_embeds"] = save(out, f"{clip}_embeds", embeds[0])
        encoded, encoded_length = model.frontend_encoder(
            processed_signal=embeds,
            processed_signal_length=embed_length,
            bypass_pre_encode=True,
        )
        meta["shapes"][f"{clip}_step_probs"] = save(
            out, f"{clip}_step_probs", model.forward_infer(encoded, encoded_length)[0]
        )
        model.streaming_mode = True
        for profile, (chunk, right, fifo, update) in PROFILES.items():
            modules.chunk_len, modules.chunk_right_context = chunk, right
            modules.fifo_len, modules.spkcache_update_period = fifo, update
            modules.spkcache_len = 188
            probs = model.forward_streaming(features, feature_length)
            meta["shapes"][f"{clip}_{profile}_probs"] = save(
                out, f"{clip}_{profile}_probs", probs[0]
            )
            exact = streaming_with_exact_embeddings(
                model, features, feature_length, embeds
            )
            meta["shapes"][f"{clip}_{profile}_exact_probs"] = save(
                out, f"{clip}_{profile}_exact_probs", exact[0]
            )
    (out / "reference.json").write_text(json.dumps(meta, indent=1))


if __name__ == "__main__":
    main()
