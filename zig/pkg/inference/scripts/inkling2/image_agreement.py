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

"""Agreement of image_bench texts against vLLM's greedy tokens.

    agree.py <tokenizer.json> <vllm.json> <other.json>...

For each case and each other engine's last repetition: equal prompt token
counts, identical text, and else the first differing vLLM token with
vLLM's two best candidates there (logprobs), which shows a near tie.
"""

import json, sys
from tokenizers import Tokenizer

tok = Tokenizer.from_file(sys.argv[1])
ref = json.load(open(sys.argv[2]))


def piece(t):
    tid = (
        int(t.split(":")[1])
        if isinstance(t, str) and t.startswith("token_id:")
        else None
    )
    return tid, (tok.decode([tid], skip_special_tokens=False) if tid is not None else t)


for path in sys.argv[3:]:
    other = json.load(open(path))
    for case, arms in other.items():
        if case not in ref:
            continue
        r = ref[case]["vllm"]
        for name, runs in arms.items():
            rows = []
            for rep, (o, v) in enumerate(zip(runs, r)):
                vt = v["text"].replace("<|end_message|>", "")
                if o["text"] == vt:
                    rows.append("same")
                    continue
                out, first = "", None
                for i, t in enumerate(v.get("tokens", [])):
                    tid, s = piece(t["t"])
                    if first is None and not o["text"].startswith(out + s):
                        first = (
                            i,
                            s,
                            [(piece(k)[1], round(lp, 3)) for k, lp in t["top"]],
                        )
                    out += s
                rows.append(
                    f"diff@{first[0]} vllm={first[1]!r} top2={first[2]}"
                    if first
                    else "diff(prefix)"
                )
            print(
                f"{case:22s} {name:5s} ptok {runs[-1].get('ptok')}/{r[-1].get('ptok')} | "
                + " | ".join(rows)
            )
