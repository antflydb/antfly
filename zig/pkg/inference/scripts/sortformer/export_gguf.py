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

"""Export an NVIDIA Sortformer `.nemo` checkpoint to GGUF in the layout of
NVIDIA's own export (`diar_streaming_sortformer_4spk-v2.q8_0.gguf`): NeMo
tensor names with the Transformer under `transformer.`, the head under
`head.`, the configuration as `sortformer.*` metadata, Q8_0 linear weights,
F16 convolution kernels and F32 everything else.

    uv run export_gguf.py <model.nemo> <out.gguf> [--f32]
    uv run export_gguf.py --compare <ours.gguf> <nvidia.gguf>

`--f32` keeps every tensor in F32, for exact comparisons with NeMo.

`--compare` checks an export against NVIDIA's: the same metadata, tensor
names, shapes and types, and the same dequantized values.
"""

import sys
from pathlib import Path

import numpy as np
import torch
import gguf
from gguf import GGMLQuantizationType as Q

ARCH = "sortformer"


def tensor_name(name: str) -> str | None:
    if name.endswith(".num_batches_tracked"):
        return None
    if name.startswith("preprocessor.featurizer.fb"):
        return "preprocessor.fb"
    if name.startswith("preprocessor.") or name.startswith(
        "sortformer_modules.hidden_to_spks."
    ):
        return None
    if name.startswith("transformer_encoder."):
        return "transformer." + name[len("transformer_encoder.") :]
    if name.startswith("sortformer_modules.encoder_proj."):
        return name[len("sortformer_modules.") :]
    if name.startswith("sortformer_modules."):
        return "head." + name[len("sortformer_modules.") :]
    return name


def tensor_type(name: str, array: np.ndarray) -> Q:
    if array.ndim >= 3:
        return Q.F16
    if (
        array.ndim == 2
        and name.endswith(".weight")
        and not name.startswith("head.")
        and array.shape[1] % 32 == 0
    ):
        return Q.Q8_0
    return Q.F32


def metadata(model) -> list[tuple[str, object]]:
    # Scoring and streaming values come from the module, which fills in
    # defaults older configurations omit.
    cfg, mod = model.cfg, model.sortformer_modules
    enc, tf, pre = cfg.encoder, cfg.transformer_encoder, cfg.preprocessor
    return [
        ("encoder.d_model", int(enc.d_model)),
        ("encoder.n_layers", int(enc.n_layers)),
        ("encoder.n_heads", int(enc.n_heads)),
        ("encoder.d_ff", int(enc.d_model * enc.ff_expansion_factor)),
        ("encoder.conv_kernel_size", int(enc.conv_kernel_size)),
        ("encoder.subsampling_factor", int(enc.subsampling_factor)),
        ("encoder.subsampling_conv_channels", int(enc.subsampling_conv_channels)),
        ("encoder.feat_in", int(enc.feat_in)),
        ("encoder.xscaling", bool(enc.xscaling)),
        ("encoder.use_bias", bool(enc.get("use_bias", True))),
        ("encoder.pos_emb_max_len", int(enc.pos_emb_max_len)),
        ("encoder.conv_norm", str(enc.conv_norm_type)),
        (
            "encoder.conv_context",
            "symmetric"
            if enc.get("conv_context_size") is None
            else str(enc.conv_context_size),
        ),
        ("encoder.att_context_style", str(enc.att_context_style)),
        ("transformer.n_layers", int(tf.num_layers)),
        ("transformer.hidden_size", int(tf.hidden_size)),
        ("transformer.inner_size", int(tf.inner_size)),
        ("transformer.n_heads", int(tf.num_attention_heads)),
        ("transformer.pre_ln", bool(tf.pre_ln)),
        ("num_speakers", int(mod.n_spk)),
        ("preprocessor.sample_rate", int(pre.sample_rate)),
        ("preprocessor.window_size", float(pre.window_size)),
        ("preprocessor.window_stride", float(pre.window_stride)),
        ("preprocessor.n_fft", int(pre.n_fft)),
        ("preprocessor.features", int(pre.features)),
        ("preprocessor.normalize", str(pre.normalize)),
        ("preprocessor.preemph", float(pre.get("preemph", 0.97))),
        ("preprocessor.dither", float(pre.get("dither", 1e-5))),
        (
            "preprocessor.log_zero_guard",
            float(pre.get("log_zero_guard_value", 2.0**-24)),
        ),
        ("scoring.spkcache_sil_frames_per_spk", int(mod.spkcache_sil_frames_per_spk)),
        ("scoring.pred_score_threshold", float(mod.pred_score_threshold)),
        ("scoring.scores_boost_latest", float(mod.scores_boost_latest)),
        ("scoring.sil_threshold", float(mod.sil_threshold)),
        ("scoring.strong_boost_rate", float(mod.strong_boost_rate)),
        ("scoring.weak_boost_rate", float(mod.weak_boost_rate)),
        ("scoring.min_pos_scores_rate", float(mod.min_pos_scores_rate)),
        ("streaming.spkcache_len", int(mod.spkcache_len)),
        ("streaming.fifo_len", int(mod.fifo_len)),
        ("streaming.chunk_len", int(mod.chunk_len)),
        ("streaming.spkcache_update_period", int(mod.spkcache_update_period)),
        ("streaming.chunk_left_context", int(mod.chunk_left_context)),
        ("streaming.chunk_right_context", int(mod.chunk_right_context)),
    ]


def export(model_path: Path, out: Path, f32: bool = False) -> None:
    from nemo.collections.asr.models import SortformerEncLabelModel

    model = SortformerEncLabelModel.restore_from(str(model_path), map_location="cpu")
    writer = gguf.GGUFWriter(str(out), ARCH)
    writer.add_name(
        f"{ARCH}-{model_path.stem.split('_')[-1]}-{'f32' if f32 else 'q8_0'}"
    )
    writer.add_file_type(
        gguf.LlamaFileType.ALL_F32 if f32 else gguf.LlamaFileType.MOSTLY_Q8_0
    )
    for key, value in metadata(model):
        full = f"{ARCH}.{key}"
        if isinstance(value, bool):
            writer.add_bool(full, value)
        elif isinstance(value, int):
            writer.add_uint32(full, value)
        elif isinstance(value, float):
            writer.add_float32(full, value)
        else:
            writer.add_string(full, value)
    state = model.state_dict()
    state["encoder.pos_enc.pe"] = model.encoder.pos_enc.pe
    for name, tensor in state.items():
        out_name = tensor_name(name)
        if out_name is None:
            continue
        array = tensor.detach().float().cpu().numpy()
        # Pointwise convolutions are linears; buffers drop their batch axis.
        if ".pointwise_conv" in out_name and out_name.endswith(".weight"):
            array = array[:, :, 0]
        elif out_name in ("encoder.pos_enc.pe", "preprocessor.fb"):
            array = array[0]
        qtype = Q.F32 if f32 else tensor_type(out_name, array)
        if qtype == Q.Q8_0:
            writer.add_tensor(
                out_name, gguf.quants.quantize(array, qtype), raw_dtype=qtype
            )
        elif qtype == Q.F16:
            writer.add_tensor(out_name, array.astype(np.float16))
        else:
            writer.add_tensor(out_name, array.astype(np.float32))
    writer.write_header_to_file()
    writer.write_kv_data_to_file()
    writer.write_tensors_to_file()
    writer.close()


def read(path: Path):
    reader = gguf.GGUFReader(str(path))
    fields = {
        f.name: f.contents() for f in reader.fields.values() if f.name.startswith(ARCH)
    }
    tensors = {t.name: t for t in reader.tensors}
    return fields, tensors


def compare(ours: Path, theirs: Path) -> None:
    our_fields, our_tensors = read(ours)
    their_fields, their_tensors = read(theirs)
    problems = []
    for key in sorted(set(our_fields) | set(their_fields)):
        a, b = our_fields.get(key), their_fields.get(key)
        if (
            isinstance(a, float)
            and isinstance(b, float)
            and abs(a - b) <= 1e-6 * max(1.0, abs(b))
        ):
            continue
        if a != b:
            problems.append(f"metadata {key}: {a!r} != {b!r}")
    for name in sorted(set(our_tensors) | set(their_tensors)):
        a, b = our_tensors.get(name), their_tensors.get(name)
        if a is None or b is None:
            problems.append(
                f"tensor {name}: only in {'ours' if b is None else 'theirs'}"
            )
            continue
        if list(a.shape) != list(b.shape) or a.tensor_type != b.tensor_type:
            problems.append(
                f"tensor {name}: {list(a.shape)} {a.tensor_type.name} != {list(b.shape)} {b.tensor_type.name}"
            )
            continue
        x = gguf.quants.dequantize(a.data, a.tensor_type).astype(np.float32)
        y = gguf.quants.dequantize(b.data, b.tensor_type).astype(np.float32)
        diff = float(np.max(np.abs(x - y))) if x.size else 0.0
        scale = float(np.max(np.abs(y))) if y.size else 0.0
        # The sinusoidal table is recomputed by every reader; NVIDIA's copy
        # rounds differently.
        tolerance = 1e-3 if name == "encoder.pos_enc.pe" else 1e-6
        if diff > tolerance * max(1.0, scale):
            problems.append(
                f"tensor {name}: max |diff| {diff:.3g} (max |value| {scale:.3g})"
            )
    print(
        "\n".join(problems)
        if problems
        else f"identical: {len(our_tensors)} tensors, {len(our_fields)} metadata keys"
    )
    if problems:
        sys.exit(1)


if __name__ == "__main__":
    if sys.argv[1] == "--compare":
        compare(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        export(Path(sys.argv[1]), Path(sys.argv[2]), f32="--f32" in sys.argv[3:])
