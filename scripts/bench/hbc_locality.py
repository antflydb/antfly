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

"""Control insert and query locality of the public HBC layout fixture."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np


def cluster(training, prefix, anchors):
    if not 1 <= anchors <= prefix < len(training):
        raise ValueError("invalid anchor count or prefix")
    return perturb(training[:anchors], training[prefix:])


def mix_inserts(training, prefix, anchors, original_per_round):
    """Keep an exact number of original embeddings in each of three increments."""
    suffix = cluster(training, prefix, anchors)
    count, remainder = divmod(len(suffix), 3)
    if remainder or not 0 <= original_per_round <= count:
        raise ValueError("invalid mix or unequal increments")
    # Shuffle positions independently so the original rows do not always
    # replace the same anchors. Preserve order and row identities.
    rng = np.random.Generator(np.random.PCG64(20261217))
    for start in range(0, len(suffix), count):
        pos = start + rng.permutation(count)[:original_per_round]
        suffix[pos] = training[prefix + pos]
    return suffix


def perturb(centers, suffix):
    # Distinct perturbations retain individual document identities. Fixed
    # arithmetic and row order avoid dependence on random generators.
    hot = centers[np.arange(len(suffix)) % len(centers)]
    mixed = hot + suffix * np.float32(0.0625)
    norms = np.sqrt(np.sum(mixed.astype(np.float64) ** 2, axis=1, keepdims=True))
    if not np.isfinite(norms).all() or (norms == 0).any():
        raise ValueError("invalid mixed vectors")
    return (mixed / norms).astype("<f4")


def coverage(base, suffix, queries, k=10):
    """Measure whether the oracle actually tests recently inserted rows."""
    if not 0 < k < len(base) + len(suffix) or len(suffix) % 3:
        raise ValueError("expected three equal increments and a valid cutoff")
    # Keep float64 scratch bounded to one prefix-sized matrix. Use the
    # same cosine ordering as the Zig exhaustive oracle (constant query norm).
    vectors = np.empty((len(base) + len(suffix), base.shape[1]), dtype=np.float64)
    vectors[: len(base)] = base
    vectors[len(base) :] = suffix
    norms = np.sqrt(np.einsum("ij,ij->i", vectors, vectors))
    if not np.isfinite(norms).all() or (norms == 0).any():
        raise ValueError("invalid corpus vector")
    vectors /= norms[:, None]
    counts = np.zeros(3, dtype=np.int64)
    touched = 0
    ties = 0
    for start in range(0, len(queries), 16):
        batch = queries[start : start + 16]
        if not np.isfinite(batch).all() or not np.all(np.any(batch, axis=1)):
            raise ValueError("invalid query vector")
        scores = batch @ vectors.T
        # Deterministic row order at a tie. Report ambiguous cutoffs
        # separately because the recall calculation accepts ties.
        ordered = np.argsort(-scores, axis=1, kind="stable")[:, : k + 1]
        edges = np.take_along_axis(scores, ordered[:, -2:], axis=1)
        ties += int(np.count_nonzero(edges[:, 0] == edges[:, 1]))
        positions = ordered[:, :k] - len(base)
        touched += int((positions >= 0).any(axis=1).sum())
        counts += np.bincount(
            positions[positions >= 0] // (len(suffix) // 3), minlength=3
        )
    return {
        "queries": len(queries),
        "queries_reaching_inserts": touched,
        "top_k": k,
        "hits_by_increment": counts.tolist(),
        "cutoff_ties": ties,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sample", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--anchors", type=int, default=16)
    parser.add_argument(
        "--original-per-round",
        type=int,
        choices=range(1025),
        metavar="0..1024",
        default=0,
    )
    parser.add_argument(
        "--cluster-queries",
        action="store_true",
        help="Use independent perturbations around the insert anchors for quality testing.",
    )
    parser.add_argument(
        "--audit",
        action="store_true",
        help="Count exhaustive top-ten positions from each increment.",
    )
    args = parser.parse_args()
    if args.sample.stat().st_size != (28672 + 256) * 1536 * 4:
        parser.error("expected the 28672-row prefix and 256 queries")
    data = np.memmap(args.sample, mode="r", dtype="<f4", shape=(28672 + 256, 1536))
    suffix = mix_inserts(data[:28672], 25600, args.anchors, args.original_per_round)
    queries = data[28672:]
    if args.cluster_queries:
        queries = perturb(data[: args.anchors], queries)
    if args.audit:
        print(json.dumps(coverage(data[:25600], suffix, queries)))
    digest = hashlib.sha256()
    with args.output.open("xb") as f:
        for part in (data[:25600], suffix, queries):
            f.write(part)
            digest.update(part)
    print(digest.hexdigest(), args.output)


if __name__ == "__main__":
    main()
