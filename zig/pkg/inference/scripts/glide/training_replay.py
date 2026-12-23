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

"""PyTorch arithmetic controls for the two resident CUDA training optimizers.

These use only gradients from autograd in independent replay. The ordinary
torch.optim.AdamW trajectory remains a separate cross-implementation check.
"""

import math

import torch


def _power(base, exponent):
    # Zig std.math.pow uses repeated squaring for positive integer powers.
    # In FP32, rounding each product matters for 1 - beta2**step.
    result = torch.ones_like(base)
    while exponent:
        if exponent & 1:
            result = result * base
        exponent >>= 1
        base = base * base
    return result


class ReplayAdamW:
    """Fixed-rate, zero-decay AdamW for dense FP32 readout and LoRA captures."""

    def __init__(self, params, lr, *, adapter):
        self.state = [(p, torch.zeros_like(p), torch.zeros_like(p)) for p in params]
        self.lr = lr
        self.step_number = 0
        self.adapter = adapter
        self.device = self.state[0][0].device
        dtype = torch.float64 if adapter else torch.float32
        self.betas = torch.tensor([0.9, 0.999], dtype=dtype, device=self.device)

    def zero_grad(self, *, set_to_none):
        for p, _, _ in self.state:
            if set_to_none:
                p.grad = None
            elif p.grad is not None:
                p.grad.zero_()

    @torch.no_grad()
    def step(self):
        self.step_number += 1
        if self.adapter:
            self._adapter_step()
        else:
            self._readout_step()

    def _readout_step(self):
        # trainingAdamWManyF32: FP32 bias corrections and fused updates.
        b1, b2 = self.betas
        c1, c2 = 1 - _power(self.betas, self.step_number)
        for p, m, v in self.state:
            g = p.grad
            m.copy_(torch.addcmul((1 - b1) * g, m, b1))
            v.copy_(torch.addcmul((1 - b2) * g * g, v, b2))
            direction = (m / c1) / ((v / c2).sqrt() + 1e-8)
            p.add_(direction, alpha=-self.lr)

    def _adapter_step(self):
        # The fused profile uses FP64 configuration and moment FMAs. Round
        # the corrections and updated moments to FP32 before normalization.
        b1, b2 = self.betas
        t = self.step_number
        c1 = torch.tensor(1 - 0.9**t, dtype=torch.float32).item()
        c2_sqrt = torch.tensor(
            math.sqrt(1 - 0.999**t), dtype=torch.float32, device=self.device
        )
        for p, m, v in self.state:
            g = p.grad.double()
            m.copy_(torch.addcmul((1 - b1) * g, m.double(), b1))
            v.copy_(torch.addcmul((1 - b2) * g * g, v.double(), b2))
            denom = ((v.sqrt() / c2_sqrt).double() + 1e-8).float()
            p.sub_((self.lr / c1) * m / denom)
