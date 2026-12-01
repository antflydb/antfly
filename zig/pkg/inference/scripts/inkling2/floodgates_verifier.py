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

"""Layer-order scalar arithmetic oracle for the offline Floodgates pilot."""

from contextlib import ExitStack, contextmanager
from copy import copy
from unittest.mock import patch

import torch


def _row(value, index):
    if isinstance(value, torch.Tensor):
        return value.narrow(1, index, 1).contiguous()
    return value


def _join(rows):
    if isinstance(rows[0], tuple):
        return tuple(_join(field) for field in zip(*rows, strict=True))
    return torch.cat(rows, dim=1)


@contextmanager
def _scalar_schedule(base, layers, width, snapshots, batch_head):
    # Each visit advances only its own cache slot. Both attention and the
    # convolutions see the same one-row inputs and history as scalar decode.
    text = base.model.language_model

    def rowwise(call):
        def forward(*args, **kwargs):
            return _join([call(*(_row(value, i) for value in args), **kwargs) for i in range(width)])
        return forward

    def visit(call, layer):
        def forward(*args, **kwargs):
            index = layer.self_attn.layer_idx + kwargs.get("cache_offset", 0)
            active = layers[index]
            distances = kwargs["relative_distance"]
            attention = kwargs["attention_mask"]
            convolution = kwargs["conv_mask"]
            prefix = distances.shape[-1] - width
            sliding = layer.attention_type == "sliding_attention"
            rows = []
            history = []
            if snapshots[index] is not None:
                raise ValueError("Verifier visited the same cache slot twice")
            for i in range(width):
                end = prefix + i + 1
                start = max(0, end - active.sliding_window) if sliding else 0
                row_kwargs = dict(kwargs)
                row_kwargs["position_ids"] = _row(kwargs["position_ids"], i)
                row_kwargs["relative_distance"] = distances[i:i + 1, start:end].contiguous()
                row_kwargs["attention_mask"] = (
                    attention[..., i:i + 1, start:end].contiguous() if attention is not None else None
                )
                row_kwargs["conv_mask"] = _row(convolution, i)
                rows.append(call(*(_row(value, i) for value in args), **row_kwargs))
                active.crop(0)
                # The recording cache replaces tensors on append. Each
                # possible commit keeps its own convolution map.
                saved = copy(active)
                saved.conv_states = active.conv_states.copy()
                history.append(saved)
            snapshots[index] = history
            return _join(rows)
        return forward

    with ExitStack() as overrides:
        for layer in text.layers:
            overrides.enter_context(patch.object(layer, "forward", visit(layer.forward, layer)))
        leaves = (text.embed_tokens, text.message_input, text.final_input, text.norm)
        if not batch_head:
            leaves += (base.lm_head,)
        for leaf in leaves:
            overrides.enter_context(patch.object(leaf, "forward", rowwise(leaf.forward)))
        yield


def verify_layers(base, input_ids, branch, *, batch_head=False):
    """Return logits and per-slot commit choices for one unpadded text block."""
    if input_ids.ndim != 2 or input_ids.shape[0] != 1 or input_ids.shape[1] == 0:
        raise ValueError("Layer oracle expects one nonempty text request")
    if not branch.layers or any(not layer.record_past for layer in branch.layers):
        raise ValueError("Layer oracle requires a recording-enabled branch")
    width = input_ids.shape[1]
    snapshots = [None] * len(branch.layers)
    with _scalar_schedule(base, branch.layers, width, snapshots, batch_head):
        result = base(input_ids=input_ids, cache=branch, use_cache=True, logits_to_keep=width)
    if any(history is None or len(history) != width for history in snapshots):
        raise ValueError("Verifier did not record every cache slot")
    return result.logits, snapshots


def commit_layers(branch, snapshots, rows):
    if not snapshots or not 1 <= rows <= len(snapshots[0]):
        raise ValueError("Invalid verifier commit length")
    branch.layers = [visit[rows - 1] for visit in snapshots]
    return branch
