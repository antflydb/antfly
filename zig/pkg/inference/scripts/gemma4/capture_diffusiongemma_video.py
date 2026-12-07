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

"""Capture native-comparable BF16 frame embeddings from decoded, constant-rate video frames."""

import argparse
from pathlib import Path

import numpy as np
from PIL import Image
from safetensors.torch import save_file
import torch
from transformers import AutoProcessor
from transformers.video_utils import VideoMetadata

from capture_diffusiongemma_image import capture_stages, load_vision


def capture(
    checkpoint,
    paths,
    fps,
    prompt,
    output,
    device="cpu",
    stages=None,
    full=(),
    detail_layer=0,
):
    config, vision, projector = load_vision(checkpoint, device)
    processor = AutoProcessor.from_pretrained(checkpoint, local_files_only=True)
    frames = []
    for path in paths:
        with Image.open(path) as image:
            frames.append(np.asarray(image.convert("RGB")))
    clip = np.stack(frames)
    count, height, width, _ = clip.shape
    metadata = VideoMetadata(
        total_num_frames=count,
        fps=fps,
        duration=count / fps,
        height=height,
        width=width,
        frames_indices=list(range(count)),
    )
    messages = [
        {
            "role": "user",
            "content": [{"type": "video"}, {"type": "text", "text": prompt}],
        }
    ]
    text = processor.apply_chat_template(
        messages, tokenize=False, add_generation_prompt=True
    )
    inputs = processor(
        text=text,
        videos=[clip],
        video_metadata=[metadata],
        do_sample_frames=False,
        return_tensors="pt",
    )
    positions = inputs["video_position_ids"].to(device)
    with (
        torch.inference_mode(),
        capture_stages(vision, positions, stages, full, projector, detail_layer),
    ):
        features = vision(
            pixel_values=inputs["pixel_values_videos"].to(
                device=device, dtype=torch.bfloat16
            ),
            pixel_position_ids=positions,
        ).last_hidden_state
        rows = projector(features).reshape(-1, config.text_config.hidden_size)
    save_file(
        {"embeddings": rows.float().cpu().contiguous(), "prompt_ids": inputs.input_ids},
        output,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "frames", type=Path, nargs="+", help="Selected RGB frames in display order"
    )
    parser.add_argument("--fps", type=float, required=True)
    parser.add_argument("--prompt", required=True)
    parser.add_argument(
        "--device", default="cpu", help="PyTorch device for the BF16 vision tower"
    )
    parser.add_argument(
        "--stages", type=Path, help="Save sampled valid frame activations"
    )
    parser.add_argument(
        "--detail-layer",
        type=int,
        default=0,
        help="Vision layer for attention and MLP intermediate capture",
    )
    parser.add_argument(
        "--full-stage",
        action="append",
        default=[],
        metavar="STAGE",
        help="Save all valid coefficients for this stage with --stages",
    )
    args = parser.parse_args()
    if args.full_stage and not args.stages:
        parser.error("--full-stage needs --stages")
    if not np.isfinite(args.fps) or args.fps <= 0:
        parser.error("fps must be finite and positive")
    capture(
        args.checkpoint,
        args.frames,
        args.fps,
        args.prompt,
        args.output,
        args.device,
        args.stages,
        args.full_stage,
        args.detail_layer,
    )
