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

"""Extract the public OpenAI 5M prefix and independent query vectors for HBC."""

import argparse
import hashlib
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq


def prefix(path, count):
    table = pq.ParquetFile(path, memory_map=True, pre_buffer=False)
    rows = next(
        table.iter_batches(batch_size=count, columns=["emb"], use_threads=False)
    )
    vectors = rows.column(0)
    lengths = vectors.value_lengths().to_numpy(zero_copy_only=False)
    if len(vectors) != count or vectors.null_count or not np.all(lengths == 1536):
        raise ValueError(f"Unexpected vector shape in {path}")
    block = vectors.flatten().to_numpy().astype("<f4").reshape(count, 1536)
    if not np.isfinite(block).all() or not (block != 0).any(axis=1).all():
        raise ValueError(f"Invalid cosine vector in {path}")
    return block.tobytes()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("train", type=Path)
    parser.add_argument("test", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--inserts", type=int, default=4096)
    args = parser.parse_args()
    if args.inserts % 128 or not 256 <= args.inserts <= 65536:
        parser.error("expected 256–65536 inserts in complete batches of 128")
    if args.train.samefile(args.test):
        parser.error("use a separate test shard")
    data = prefix(args.train, 4096 + args.inserts)
    queries = prefix(args.test, 256)
    digest = hashlib.sha256(data)
    digest.update(queries)
    with args.output.open("xb") as f:
        f.write(data)
        f.write(queries)
    print(digest.hexdigest(), args.output)


if __name__ == "__main__":
    main()
