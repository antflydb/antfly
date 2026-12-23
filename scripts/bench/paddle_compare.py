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

"""Compare native ONNX and ORT CPU graph execution on identical tensors."""

import argparse
import hashlib
import json
import math
import os
import re
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

from paddle_reference import EXPORTS


def native_samples(log):
    rows = re.findall(r"DB run (\d+) ns (\d+) diff (\S+) flips (\d+)", log)
    if [int(row[0]) for row in rows] != list(range(16)):
        raise ValueError("missing or duplicate native runs")
    for _, duration, err, flips in rows:
        if int(duration) <= 0 or not 0 <= float(err) < 1e-4 or int(flips):
            raise ValueError("native detector failed conformance")
    return [int(row[1]) for row in rows[3:]], max(float(row[2]) for row in rows)


def trial(binary, model, variant, source, threads):
    import numpy as np
    import onnxruntime as ort

    digest, threshold, *_ = EXPORTS[variant]
    with model.open("rb") as stream:
        weights = stream.read(64 * 1024 * 1024 + 1)
    if hashlib.sha256(weights).hexdigest() != digest:
        raise ValueError(f"unexpected weights for {variant}")
    shape = (1, 3, 512, 384)
    if source.stat().st_size != math.prod(shape) * 4:
        raise ValueError("expected a contiguous 1x3x512x384 float32 tensor")
    x = np.fromfile(source, dtype="<f4", count=math.prod(shape)).reshape(shape)
    if not np.isfinite(x).all():
        raise ValueError("nonfinite input")
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = threads
    opts.inter_op_num_threads = 1
    sess = ort.InferenceSession(
        weights, sess_options=opts, providers=["CPUExecutionProvider"]
    )
    inputs = {sess.get_inputs()[0].name: x}
    (expected,) = sess.run(None, inputs)
    if expected.size != 512 * 384 or not np.isfinite(expected).all():
        raise ValueError("invalid reference heatmap")

    def reference(session):
        samples = []
        for _ in range(16):
            start = time.perf_counter_ns()
            (out,) = session.run(None, inputs)
            samples.append(time.perf_counter_ns() - start)
            if not np.array_equal(out, expected):
                raise ValueError("unstable ORT reference")
            del out
        return samples[3:]

    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        # Freeze both runners' input and weights even if the caller replaces a file.
        (root / "model.onnx").write_bytes(weights)
        x.tofile(root / "input")
        expected.astype("<f4", copy=False).tofile(root / "ref")
        env = dict(
            os.environ,
            ANTFLY_PROFILE_DB_INPUT=str(root / "input"),
            ANTFLY_PROFILE_DB_MODEL=str(root / "model.onnx"),
            ANTFLY_PROFILE_DB_REF=str(root / "ref"),
            ANTFLY_PROFILE_DB_THRESHOLD=str(threshold),
            ANTFLY_INFERENCE_CPU_THREADS=str(threads),
            VECLIB_MAXIMUM_THREADS=str(threads),
            OPENBLAS_NUM_THREADS=str(threads),
            OMP_NUM_THREADS=str(threads),
        )
        env.pop("ANTFLY_GRAPH_OP_PROFILE", None)

        def native():
            p = subprocess.run(
                [
                    str(binary.resolve()),
                    "--test-filter",
                    "native detector ONNX conformance",
                ],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=True,
                timeout=180,
            )
            return native_samples(p.stdout)

        time.sleep(0.1)
        left, err1 = native()
        ref = reference(sess) + reference(sess)
        del sess
        right, err2 = native()
    ns = statistics.median(left + right)
    ort_ns = statistics.median(ref)
    return {
        "variant": variant,
        "threads": threads,
        "ort": ort.__version__,
        "native_ms": ns / 1e6,
        "ort_ms": ort_ns / 1e6,
        "speedup": ort_ns / ns,
        "max_abs_error": max(err1, err2),
        "threshold_flips": 0,
        "input_hash": hashlib.sha256(x.tobytes()).hexdigest(),
        "weights": digest,
        "samples": len(ref),
        "faster": ns < ort_ns,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("tensor", type=Path)
    variants = ("v5-mobile", "v6-tiny", "v6-small")
    for variant in variants:
        parser.add_argument("--" + variant, dest=variant, type=Path, required=True)
    parser.add_argument(
        "--threads", type=int, nargs="+", choices=range(1, 9), default=[1, 4]
    )
    args = parser.parse_args()
    ok = True
    for threads in args.threads:
        for variant in variants:
            result = trial(
                args.binary, vars(args)[variant], variant, args.tensor, threads
            )
            print(json.dumps(result), flush=True)
            ok &= result["faster"]
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
