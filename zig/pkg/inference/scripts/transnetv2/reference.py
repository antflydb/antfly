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

"""onnxruntime reference for the native TransNet V2 parity test.

Builds the synthetic three-shot window used by `native_transnetv2.zig`
("transnetv2 matches onnxruntime on a three-shot window") and prints the
cut ("single") and transition ("many") probabilities of the pinned export
(edgetools/transnetv2 transnetv2.onnx @ 4b2cef0e4f246904228785e9f0a693a2363e0a6b).

    uv run --with onnxruntime --with numpy python reference.py transnetv2.onnx [out.npy]
"""

import sys

import numpy as np
import onnxruntime as ort


def frames(n=100, cuts=(30, 64)):
    """The integer formula shared with the Zig test's syntheticWindow."""
    out = np.zeros((n, 27, 48, 3), dtype=np.uint8)
    bases = [(200, 40, 30), (20, 160, 220), (90, 210, 60)]
    for t in range(n):
        s = sum(t >= c for c in cuts)
        br, bg, bb = bases[s]
        for y in range(27):
            for x in range(48):
                v = (x * (3 + s) + y * (5 - s) + t * 2) & 63
                out[t, y, x] = (
                    min(255, br + v),
                    min(255, bg + (v >> 1)),
                    min(255, bb + ((x + y + s * 7) & 31)),
                )
    return out


def main():
    session = ort.InferenceSession(sys.argv[1])
    single, many = session.run(None, {"input": frames()[None].astype(np.float32)})
    single = single[0, :, 0]
    many = many[0, :, 0]
    np.set_printoptions(precision=6, suppress=True, linewidth=200)
    print("single", single)
    print("many", many)
    if len(sys.argv) > 2:
        np.save(sys.argv[2], np.stack([single, many]))


if __name__ == "__main__":
    main()
