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

"""Exhaustive cosine neighbors for a shuffled VectorDBBench prefix."""

import argparse
import json
from pathlib import Path

from vdb_scale import D, N, REPLAY_QUERIES, REPLAY_ROWS, queries
from vdb_scale_inputs import MANIFEST, digest, stage


def exact(questions, batches, k):
    import numpy as np

    def unit(x):
        rows = np.asarray(x, dtype=np.float32).astype(np.float64)
        norms = np.linalg.norm(rows, axis=1)
        if not np.isfinite(norms).all() or (norms == 0).any():
            raise ValueError("invalid vector")
        return rows / norms[:, None]

    q = unit(questions)
    scores = np.empty((len(q), 0))
    ids = np.empty((len(q), 0), dtype=np.int64)
    for keys, vectors in batches:
        dots = q @ unit(vectors).T
        if len(keys) != dots.shape[1]:
            raise ValueError("mismatched ids")
        scores = np.concatenate((scores, dots), axis=1)
        ids = np.concatenate((ids, np.broadcast_to(keys, dots.shape)), axis=1)
        if scores.shape[1] <= k:
            continue
        best = np.argpartition(scores, -k, axis=1)[:, -k:]
        # Include tied candidates deterministically by ascending document ID.
        for i, row in enumerate(scores):
            cutoff = row[best[i, 0]]
            ties = np.flatnonzero(row == cutoff)
            if len(ties) > 1:
                higher = np.flatnonzero(row > cutoff)
                ordered = ties[np.argsort(ids[i, ties])]
                best[i] = np.concatenate((higher, ordered[: k - len(higher)]))
        scores = np.take_along_axis(scores, best, axis=1)
        ids = np.take_along_axis(ids, best, axis=1)
    if scores.shape[1] < k:
        raise ValueError("short input")
    return np.take_along_axis(ids, np.lexsort((ids, -scores)), axis=1).tolist()


def batches(root, count):
    import numpy as np
    import pyarrow.parquet as pq

    seen = np.zeros(N, dtype=bool)
    left = count
    for part in range(10):
        if left == 0:
            return
        src = pq.ParquetFile(root / f"shuffle_train-{part:02}-of-10.parquet")
        for chunk in src.iter_batches(batch_size=8192, columns=["id", "emb"]):
            n = min(left, len(chunk))
            keys = chunk.column(0).to_numpy()[:n].astype(np.int64)
            if (
                (keys < 0).any()
                or (keys >= N).any()
                or seen[keys].any()
                or len(np.unique(keys)) != n
            ):
                raise ValueError("bad training IDs")
            seen[keys] = True
            vectors = chunk.column(1).flatten().to_numpy().reshape(len(chunk), D)
            yield keys, vectors[:n]
            left -= n
            if not left:
                return
        print("scored", count - left, flush=True)
    raise ValueError("short training prefix")


def segment_fixture(output, rows, questions, blocks):
    """Write the exact float32 input used by Zig and score its one-based row IDs."""
    import numpy as np
    import struct
    import tempfile

    q = np.asarray(questions, dtype="<f4")
    if q.ndim != 2 or not (
        400 <= rows <= N and 1 <= len(q) <= 1000 and 2 <= q.shape[1] <= D
    ):
        raise ValueError("invalid segment shape")
    import os

    with tempfile.NamedTemporaryFile(dir=output.parent) as f:
        f.write(struct.pack("<4sIII", b"HBC1", rows, q.shape[1], len(q)))

        def feed():
            seen = 0
            for keys, batch in blocks:
                v = np.asarray(batch, dtype="<f4")
                if v.shape != (len(keys), q.shape[1]) or seen + len(v) > rows:
                    raise ValueError("invalid segment block")
                f.write(v.tobytes())
                yield np.arange(seen + 1, seen + 1 + len(v), dtype=np.int64), v
                seen += len(v)
            if seen != rows:
                raise ValueError("incomplete segment fixture")

        truth = exact(q, feed(), 100)
        f.write(q.tobytes())
        f.write(np.asarray(truth, dtype="<u8").tobytes())
        # Publish only a complete input without a second multi-GiB copy.
        f.flush()
        os.link(f.name, output)


def build(root, rows, output, *, replay_probe=False):
    if replay_probe and rows not in REPLAY_ROWS:
        raise ValueError("invalid replay prefix")
    if not 100 <= rows < N:
        raise ValueError("invalid prefix")
    stage(root, rows)
    questions = queries(root)
    if replay_probe:
        questions = questions[:REPLAY_QUERIES]
    truth = exact([v for v, _ in questions], batches(root, rows), 100)
    payload = {"rows": rows, "manifest": digest(MANIFEST), "neighbors": truth}
    if replay_probe:
        payload["replay_probe"] = True
    tmp = output.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload))
    tmp.replace(output)
    print("oracle", rows, len(truth), digest(output), flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("dataset", type=Path)
    p.add_argument("rows", type=int)
    p.add_argument("output", type=Path)
    mode = p.add_mutually_exclusive_group()
    mode.add_argument(
        "--replay-probe",
        action="store_true",
        help="Compute exact top 100 only for the 32 fixed diagnostic queries",
    )
    mode.add_argument(
        "--segment-queries",
        type=int,
        help="Write a Zig HBC fixture using the first 1–1000 queries",
    )
    a = p.parse_args()
    if a.segment_queries is None:
        build(a.dataset, a.rows, a.output, replay_probe=a.replay_probe)
    else:
        if not 1 <= a.segment_queries <= 1000 or not 400 <= a.rows <= N:
            p.error("segment fixture requires 400–5M rows and 1–1000 queries")
        stage(a.dataset, a.rows)
        segment_fixture(
            a.output,
            a.rows,
            [v for v, _ in queries(a.dataset)[: a.segment_queries]],
            batches(a.dataset, a.rows),
        )
        print("segment fixture", a.rows, a.segment_queries, digest(a.output))
