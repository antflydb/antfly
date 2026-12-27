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

"""Prompts shared by the CUDA reference comparison scripts in this directory.

LONG is the 3,481-token (Gemma 4 chat template) prompt every table in
docs/design/inference/plan-execution.md "Gemma 4 CUDA prefill on the GB10"
uses; the shorter lengths are prefixes of it.

    python3 prompts.py <dir>    # writes long.txt, p200.txt and p800.txt
"""

import os
import sys

PARAGRAPH = (
    "The history of Paris spans more than two thousand years, from a Celtic settlement on an island in the Seine "
    "to a Roman town, a medieval capital, the center of revolutions, and a modern metropolis of art, science and trade."
)
LONG = (
    " ".join([PARAGRAPH] * 75)
    + "\n\nSummarize the history of Paris described above in a few sentences."
)


def deep(paragraphs):
    """LONG with `paragraphs` copies of the paragraph, about 46 tokens each: the depths of depth_bench.py."""
    return (
        " ".join([PARAGRAPH] * paragraphs)
        + "\n\nSummarize the history of Paris described above in a few sentences."
    )


SHORT = "Write a detailed 500 word essay about the history of Paris."
# Request lengths by name: prompt tokens are 31, 198, 801 and 3,481 on E4B.
BY_LENGTH = {"15": SHORT, "200": LONG[:880], "800": LONG[:3800], "3000": LONG}

if __name__ == "__main__":
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    for name, text in (("long", LONG), ("p200", LONG[:880]), ("p800", LONG[:3800])):
        with open(os.path.join(out, name + ".txt"), "w") as handle:
            handle.write(text)
