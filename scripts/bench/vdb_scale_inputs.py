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

"""Fetch and verify the VectorDBBench OpenAI 5M Parquet inputs."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess

SOURCE = "https://assets.zilliz.com/benchmark/openai_large_5m/"
MANIFEST = Path(__file__).with_name("vdb_scale_sha256.json")


def digest(path):
    with path.open("rb") as f:
        h = hashlib.sha256()
        while block := f.read(1024 * 1024):
            h.update(block)
        return h.hexdigest()


def stage(root):
    root.mkdir(exist_ok=True, parents=True)
    for name, expected in json.loads(MANIFEST.read_text()).items():
        path = root / name
        if not path.exists():
            pending = path.with_suffix(".part")
            subprocess.run(
                [
                    "curl",
                    "-fsSL",
                    "--retry",
                    "4",
                    "-C",
                    "-",
                    "-o",
                    str(pending),
                    SOURCE + name,
                ],
                check=True,
            )
            if digest(pending) != expected:
                raise ValueError(f"download mismatch for {name}")
            pending.replace(path)
        elif digest(path) != expected:
            raise ValueError(f"existing file mismatch for {name}")
        print(f"verified {name}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    stage(parser.parse_args().root)
