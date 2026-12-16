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

"""Exercise default and disabled split reuse in independent synthetic DBs."""

import argparse
import os
import re
import subprocess
from pathlib import Path


def check(binary, exact):
    # Do not inherit benchmark overrides, retained paths or restart inputs.
    env = {k: v for k, v in os.environ.items() if not k.startswith("ANTFLY_")}
    env.update(
        ANTFLY_BENCH_REPLACEMENT_PROCESS_RESTART="1",
        ANTFLY_BENCH_REPLACEMENT_BACKLOG="1",
        ANTFLY_BENCH_REPLACEMENT_COMPACT_TREE="1",
        ANTFLY_BENCH_REPLACEMENT_SEED_ROWS="512",
        ANTFLY_BENCH_METRICS="1",
    )
    if exact:
        env["ANTFLY_HBC_SPLIT_REUSE"] = "0"
    result = subprocess.run(
        [
            binary,
            "--require-no-skips",
            "--suite-filter",
            "passage replacement times final acknowledgement",
        ],
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    log = result.stdout
    if result.returncode:
        raise RuntimeError(log[-4000:])
    count = len(
        re.findall(
            r"split_reuse members=\d+ decoded=[1-9]\d* exact_suffix=[1-9]\d*", log
        )
    )
    if (count == 0) != exact:
        raise ValueError(f"unexpected activation for exact={exact}, reused={count}")
    checks = [
        "passage_replacement_quantization role=active bits=4",
        "passage_replacement_quantization role=replacement bits=4",
        "PASSAGE_REPLACEMENT batches=32 rows=1024",
        "extra_seed_rows=512",
        "passage_replacement_verified projected_hits=100",
        "passage_process_reopen .* ordered_hbc_hits=100 default_hits=100",
    ]
    for pattern in checks:
        if len(re.findall(pattern, log)) != 1:
            raise ValueError(f"missing or ambiguous receipt for {pattern}")
    print(f"exact={exact} reused={count} ordered_reopened_hits=100")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    for control in (False, True):
        check(args.binary.resolve(strict=True), control)
