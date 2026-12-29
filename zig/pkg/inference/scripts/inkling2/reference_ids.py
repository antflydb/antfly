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

"""Greedy token ids of `antfly-inference-dev inkling2 generate` against an OpenAI-compatible reference server.

    reference_ids.py <url> <model> <max tokens> <prompt> <inkling2 generate output file>

<model> `llama` reads a llama-server (the GGUF reference, the one on Metal)
through its own endpoints; any other name is a vLLM served model. The
reference (vLLM serving the same checkpoint, or llama.cpp) renders the same user
message with its chat template at thinking effort 0 and continues it at
temperature 0, returning its tokens as ids (`return_tokens_as_token_ids`).
The checkpoint's template ends at the user turn and lets the model open its
own turn, where it still thinks at effort 0; our prompt at effort 0 opens the
model turn in the text channel (`<|message_model|><|content_text|>`), so the
reference is given those two tokens as well and continues the same ids.
Prints `IDS prompt_tokens=<ref>/<ours> ours=<n> ref=<n> same_prefix=<n>
first_diff=<ours>/<ref> ref_top2=<id:logprob,id:logprob>`: the lists agree
while same_prefix advances, and ref_top2 is the reference's two best tokens
at the first differing position, which shows whether that position is a near
tie.
"""

import json
import re
import sys
import urllib.request

url, model, n, prompt, ours_path = sys.argv[1:6]


def post(path, body):
    request = urllib.request.Request(
        url + path, json.dumps(body).encode(), {"Content-Type": "application/json"}
    )
    return json.loads(urllib.request.urlopen(request, timeout=1800).read())


opening = "<|message_model|><|content_text|>"
if model == "llama":
    rendered = post(
        "/apply-template",
        {
            "messages": [{"role": "user", "content": prompt}],
            "chat_template_kwargs": {"reasoning_effort": 0},
        },
    )["prompt"]
    ids = post(
        "/tokenize",
        {"content": rendered + opening, "add_special": False, "parse_special": True},
    )["tokens"]
    answer = post(
        "/completion",
        {
            "prompt": ids,
            "n_predict": int(n),
            "temperature": 0,
            "n_probs": 2,
            "cache_prompt": False,
            "return_tokens": True,
        },
    )
    ref = answer["tokens"]
    tops = [
        # llama-server names the list top_logprobs (top_probs before).
        {
            str(t["id"]): t["logprob"]
            for t in step.get("top_logprobs") or step.get("top_probs") or []
        }
        for step in answer.get("completion_probabilities", [])
    ]
else:
    ids = post(
        "/tokenize",
        {
            "model": model,
            "messages": [{"role": "user", "content": prompt}],
            "add_generation_prompt": False,
            "chat_template_kwargs": {"reasoning_effort": 0},
        },
    )["tokens"]
    ids += post(
        "/tokenize",
        {"model": model, "prompt": opening, "add_special_tokens": False},
    )["tokens"]
    answer = post(
        "/v1/completions",
        {
            "model": model,
            "prompt": ids,
            "temperature": 0,
            "max_tokens": int(n),
            "logprobs": 2,
            "return_tokens_as_token_ids": True,
            "skip_special_tokens": False,
        },
    )
    ref = [int(t.split(":")[1]) for t in answer["choices"][0]["logprobs"]["tokens"]]
    tops = [
        {k.split(":")[1]: v for k, v in top.items()}
        for top in answer["choices"][0]["logprobs"]["top_logprobs"]
    ]
text = open(ours_path, errors="replace").read()
ours = [int(x) for x in re.search(r"^ids:((?: \d+)*)", text, re.M).group(1).split()]
ours_prompt = int(re.search(r"prompt_tokens=(\d+)", text).group(1))
same = 0
while same < min(len(ours), len(ref)) and ours[same] == ref[same]:
    same += 1
diff = "%d/%d" % (ours[same], ref[same]) if same < min(len(ours), len(ref)) else "none"
top2 = "none"
if diff != "none":
    top2 = ",".join(
        "%s:%.4f" % (k, v) for k, v in sorted(tops[same].items(), key=lambda kv: -kv[1])
    )
print(
    "IDS prompt_tokens=%d/%d ours=%d ref=%d same_prefix=%d first_diff=%s ref_top2=%s"
    % (len(ids), ours_prompt, len(ours), len(ref), same, diff, top2)
)
