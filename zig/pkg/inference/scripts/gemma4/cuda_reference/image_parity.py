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

"""Greedy image answers of Gemma 4 servers against a llama.cpp server.

    image_parity.py <out.json> <tokens> <image,image,...> ref=url name=url [name=url...]

Each image is asked the twelve PROMPTS below, one image a request, greedy
(temperature 0) for <tokens> tokens with end of turn honored. `ref` is the
llama.cpp server (llama-server with --mmproj, OpenAI chat); every other arm
is our server (/ai/v1/generate). For every arm the report counts requests
whose text equals the reference's, the characters the two share from the
start, and requests whose prompt token count differs from the reference's.
MODEL names the model in the requests (our server resolves it).
"""

import base64, json, os, sys, urllib.request

PROMPTS = [
    "Describe this image in one paragraph.",
    "What is the main subject of this image?",
    "List every number you can read in this image.",
    "What colors dominate this image?",
    "Transcribe any text in this image.",
    "What kind of document or scene is this?",
    "Summarize this image in one sentence.",
    "What is in the top left corner of this image?",
    "Count the distinct objects or items you can see.",
    "What is the largest number shown in this image?",
    "Is there a date in this image? If so, give it.",
    "Write a short title for this image.",
]


def call(kind, url, uri, prompt, tokens):
    body = {
        "model": os.environ.get("MODEL", "x"),
        "max_tokens": tokens,
        "temperature": 0,
        "stream": False,
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "image_url", "image_url": {"url": uri}},
                    {"type": "text", "text": prompt},
                ],
            }
        ],
    }
    if kind == "ref":
        # Our server answers without a thought; ask llama.cpp the same.
        body["cache_prompt"] = False
        body["chat_template_kwargs"] = {"enable_thinking": False}
    path = "/v1/chat/completions" if kind == "ref" else "/ai/v1/generate"
    request = urllib.request.Request(
        url + path, json.dumps(body).encode(), {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=3600) as response:
        j = json.loads(response.read())
    message = j["choices"][0]["message"]
    text = (message.get("reasoning_content") or "") + (message.get("content") or "")
    usage = j.get("usage") or {}
    return {
        "text": text,
        "ptok": usage.get("prompt_tokens"),
        "ctok": usage.get("completion_tokens"),
    }


def main():
    out, tokens, images = sys.argv[1], int(sys.argv[2]), sys.argv[3].split(",")
    arms = [a.split("=", 1) for a in sys.argv[4:]]
    results = {name: [] for name, _ in arms}
    for path in images:
        with open(path, "rb") as f:
            uri = "data:image/png;base64," + base64.b64encode(f.read()).decode()
        for prompt in PROMPTS:
            for name, url in arms:
                r = call("ref" if name == "ref" else "ours", url, uri, prompt, tokens)
                r.update(image=os.path.basename(path), prompt=prompt)
                results[name].append(r)
    ref = results["ref"]
    report = {}
    for name, rows in results.items():
        if name == "ref":
            continue
        same = sum(a["text"] == b["text"] for a, b in zip(rows, ref))
        shared = total = 0
        for a, b in zip(rows, ref):
            n = 0
            while (
                n < min(len(a["text"]), len(b["text"])) and a["text"][n] == b["text"][n]
            ):
                n += 1
            shared += n
            total += len(b["text"])
        ptok = sum(a["ptok"] != b["ptok"] for a, b in zip(rows, ref))
        report[name] = {
            "requests": len(rows),
            "same_text": same,
            "shared_chars": shared,
            "reference_chars": total,
            "prompt_token_mismatch": ptok,
        }
        print(
            "PARITY %s same=%d/%d shared=%d/%d (%.0f%%) ptok_mismatch=%d"
            % (
                name,
                same,
                len(rows),
                shared,
                total,
                100.0 * shared / max(total, 1),
                ptok,
            ),
            flush=True,
        )
    with open(out, "w") as f:
        json.dump({"report": report, "results": results}, f, indent=1)


main()
