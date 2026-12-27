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

"""Optional CPU detector. Loading weights is explicit and offline."""

import hashlib
from pathlib import Path

from page_routing import Detection

MOBILE_V5 = "4d97c44a20d30a81aad087d6a396b08f786c4635742afc391f6621f5c6ae78ae"


# Native registry exports and their DB decoding defaults. The reference
# adapter stays in the offline harness and verifies the file before loading.
EXPORTS = {
    "rapidocr-v5": (MOBILE_V5, 0.3, 0.5, 1.6, 1000),
    "v5-mobile": (
        "a431985659dc921974177a95adcfbb90fd9e51989a5e04d70d0b75f597b6e61d",
        0.3,
        0.6,
        1.5,
        1000,
    ),
    "v6-tiny": (
        "193bab7a04fca699a6c82e6abb5b81bdb28177f0abd4062552b04908dafb19f8",
        0.2,
        0.4,
        1.4,
        3000,
    ),
    "v6-small": (
        "d73e0058b7a8086bbd57f3d10b8bcd4ff95363f67e06e2762b5e814fe9c9410e",
        0.2,
        0.45,
        1.4,
        3000,
    ),
}


class PaddleDetector:
    """One reusable, bounded CPU session per worker. Uses pinned DB weights."""

    def __init__(self, path, *, variant="rapidocr-v5", side=960, threads=4):
        import onnxruntime as ort
        from rapidocr.ch_ppocr_det.utils import DBPostProcess, DetPreProcess

        if not 128 <= side <= 1536 or not 1 <= threads <= 16:
            raise ValueError("invalid detector limits")
        sha256, threshold, box_threshold, ratio, limit = EXPORTS[variant]
        with Path(path).open("rb") as file:
            weights = file.read(64 * 1024 * 1024 + 1)
        if (
            len(weights) > 64 * 1024 * 1024
            or hashlib.sha256(weights).hexdigest() != sha256
        ):
            raise ValueError("invalid detector weights")
        self.model = f"paddleocr/db@{sha256}:{side}"
        options = ort.SessionOptions()
        options.intra_op_num_threads = threads
        options.inter_op_num_threads = 1
        self.session = ort.InferenceSession(
            weights, options, providers=["CPUExecutionProvider"]
        )
        self.pre = DetPreProcess(
            side, "max", mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225]
        )
        self.post = DBPostProcess(
            thresh=threshold,
            box_thresh=box_threshold,
            unclip_ratio=ratio,
            max_candidates=limit,
        )
        self.name = self.session.get_inputs()[0].name

    def __call__(self, image):
        tensor = self.prepare(image)
        heatmap = self.execute(tensor)
        return self.decode(heatmap, image)

    def prepare(self, image):
        import cv2
        import numpy as np

        if image.width * image.height > 4_194_304:
            raise ValueError("page too large")
        if image.mode not in ("RGB", "RGBA"):
            raise ValueError("expected RGB or opaque RGBA")
        small = self.pre.resize(np.asarray(image))
        if small is None:
            raise ValueError("invalid detector dimensions")
        bgr = cv2.cvtColor(
            small, cv2.COLOR_RGBA2BGR if image.mode == "RGBA" else cv2.COLOR_RGB2BGR
        )
        return self.pre.permute(self.pre.normalize(bgr))[None]

    def execute(self, tensor):
        return self.session.run(None, {self.name: tensor})[0]

    def decode(self, heatmap, image):
        polygons, scores = self.post(heatmap, (image.height, image.width))
        return tuple(
            Detection(
                (
                    int(p[:, 0].min()),
                    int(p[:, 1].min()),
                    int(p[:, 0].max()) + 1,
                    int(p[:, 1].max()) + 1,
                ),
                float(score),
                tuple(tuple(map(int, point)) for point in p),
            )
            for p, score in zip(polygons, scores, strict=True)
        )
