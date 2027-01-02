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

"""Decode steps after a resumed native KV checkpoint, against a running server.

    checkpoint_resume_steps.py <port> <model> <checkpoint file> [reps] [tokens]

Prepares the `fact` fixture's checkpoint once (742 padding lines, about
8,200 tokens, f16 encoding, the qualification's request), then resumes it
<reps> times with <tokens> tokens and end of turn ignored, and for
comparison runs the same prompt as an ordinary request with the same
tokens. Prints each request's server timing (`generate_timing_ms` when the
server reports it) and wall time. The server is started and stopped by the
caller (server.sh), so this script signals no process.
"""

import copy, http.client, json, sys, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from qualify_attention_match_queries import requests, read_response
from native_checkpoint_transport import receive_checkpoint, send_resume

port, model, checkpoint = int(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
reps = int(sys.argv[4]) if len(sys.argv) > 4 else 3
tokens = int(sys.argv[5]) if len(sys.argv) > 5 else 128

original = next(iter(requests(model, "f16", [742], False, "fact")))
# A checkpoint request takes no context management (the server refuses it).
original.pop("context_management")


def post(path, body, headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3600)
    connection.request(
        "POST",
        path,
        json.dumps(body).encode(),
        {"Content-Type": "application/json", **(headers or {})},
    )
    return connection, connection.getresponse()


start = time.monotonic()
connection, response = post(
    "/ai/v1/generate/context/checkpoint", original, {"X-Antfly-KV-Encoding": "f16"}
)
if response.status != 200:
    sys.exit(f"prepare HTTP {response.status}: {response.read(4096)!r}")
prepared = receive_checkpoint(response, checkpoint)
connection.close()
meta = prepared["metadata"]
print(
    "prepare s=%.2f outcome=%s logical_tokens=%s savings=%s"
    % (
        time.monotonic() - start,
        meta.get("outcome"),
        meta.get("logical_tokens"),
        meta.get("global_savings_ratio"),
    ),
    flush=True,
)

public = copy.deepcopy(original)
public.pop("cache_dtype")
public["max_tokens"] = tokens
public["ignore_eos"] = True


def timing(result):
    t = result.get("generate_timing_ms") or result.get("timing") or {}
    return json.dumps(t)[:400]


for rep in range(reps):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3600)
    start = time.monotonic()
    response = send_resume(
        connection, "/ai/v1/generate/context/resume", public, checkpoint
    )
    result = (
        read_response(response, False)
        if response.status == 200
        else {"error": response.read(4096).decode("utf8", "replace")}
    )
    connection.close()
    usage = result.get("usage", {})
    print(
        "resume %d status=%d s=%.3f completion=%s cached=%s timing=%s"
        % (
            rep,
            response.status,
            time.monotonic() - start,
            usage.get("completion_tokens"),
            usage.get("cached_prompt_tokens"),
            timing(result),
        ),
        flush=True,
    )

plain = copy.deepcopy(public)
for rep in range(reps):
    start = time.monotonic()
    connection, response = post("/ai/v1/generate", plain)
    result = (
        read_response(response, False)
        if response.status == 200
        else {"error": response.read(4096).decode("utf8", "replace")}
    )
    connection.close()
    usage = result.get("usage", {})
    print(
        "plain %d status=%d s=%.3f prompt=%s completion=%s timing=%s"
        % (
            rep,
            response.status,
            time.monotonic() - start,
            usage.get("prompt_tokens"),
            usage.get("completion_tokens"),
            timing(result),
        ),
        flush=True,
    )
