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

"""Compare paired native and pinned llama.cpp outputs saved by benchmark_a4b_media."""

import argparse
import csv
import json
import re
import sys
from pathlib import Path

from benchmark_a4b_media import llama_receipt, token_digest, token_lines


def compare_pair(
    native_path, llama_path, modality, length, rep, expected_prompt_sha256=None
):
    native = json.loads(native_path.read_text())["token_ids"]
    log = llama_path.read_text()
    receipt = llama_receipt(log, modality, expected_prompt_sha256)
    header = re.search(r"qualify expanded_positions=(\d+) requested=(\d+)", log)
    if not header or (int(header[1]), int(header[2])) != (
        receipt["prompt_positions"],
        length,
    ):
        raise ValueError(f"{llama_path}: inconsistent prompt or requested length")
    reference = token_lines(log[header.end() :])
    if len(native) != length or len(reference) != length:
        raise ValueError(f"{native_path}: expected {length} tokens from both engines")
    paired = list(zip(native, reference))
    prefix = next((i for i, (a, b) in enumerate(paired) if a != b), length)
    return dict(
        input=modality,
        output_tokens=length,
        rep=rep,
        matching_prefix=prefix,
        matching_positions=sum(a == b for a, b in paired),
        first_native_id=native[prefix] if prefix < length else "",
        first_llama_id=reference[prefix] if prefix < length else "",
        native_sha256=token_digest(native),
        llama_sha256=receipt["output_sha256"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--native-label", default="antfly", help="Native engine label in run filenames"
    )
    parser.add_argument(
        "--video-prompt-sha256",
        help="Expected digest of a custom expanded video prompt",
    )
    args = parser.parse_args()
    if args.video_prompt_sha256 and not re.fullmatch(
        r"[0-9a-f]{64}", args.video_prompt_sha256
    ):
        parser.error("--video-prompt-sha256 requires 64 lowercase hexadecimal digits")
    # Check both directions so an incomplete pair cannot silently disappear.
    cases = set()
    for pattern in (f"*-{args.native_label}.json", "*-llama.stderr"):
        for path in args.directory.glob(pattern):
            modality, length, rep, _ = path.stem.split("-", 3)
            cases.add((modality, int(length), int(rep)))
    if not cases:
        parser.error("no benchmark pairs in the specified directory")
    writer = None
    for modality, length, rep in sorted(cases):
        stem = f"{modality}-{length}-{rep}"
        row = compare_pair(
            args.directory / f"{stem}-{args.native_label}.json",
            args.directory / f"{stem}-llama.stderr",
            modality,
            length,
            rep,
            args.video_prompt_sha256 if modality == "video" else None,
        )
        if writer is None:
            writer = csv.DictWriter(sys.stdout, fieldnames=row, lineterminator="\n")
            writer.writeheader()
        writer.writerow(row)


if __name__ == "__main__":
    main()
