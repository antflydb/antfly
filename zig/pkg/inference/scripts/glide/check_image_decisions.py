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

"""Capture image decisions with the publisher and compare a native CUDA HTTP server.

From the repository root, download the checkpoint and install its requirements
in a CUDA PyTorch environment. Install flash-linear-attention and causal-conv1d
for the optimized publisher baseline. Then run the capture and HTTP checks.

  hf download fastino/GLiDE-27B --revision 061c7d4312670f98261c007f5fd24851a64124dc --local-dir models/GLiDE-27B
  python zig/pkg/inference/scripts/glide/check_image_decisions.py --capture-model models/GLiDE-27B --fixture image-reference.json
  python zig/pkg/inference/scripts/glide/check_image_decisions.py --url http://127.0.0.1:18090/ai/v1 --model GLiDE-27B --fixture image-reference.json

With the publisher's own service running, time the same image cases over HTTP.
Start the publisher with a resident BF16 model, vision enabled and batch_wait_ms=0.

  python zig/pkg/inference/scripts/glide/check_image_decisions.py --publisher-url http://127.0.0.1:18130/v1/systemone --fixture image-reference.json

In an existing publisher process use capture(model, output_path) to reuse a
loaded checkpoint. --text-fixture additionally checks a text-only reference.
"""

import argparse
import base64
import io
import json
import math
import statistics
import time
import urllib.error
import urllib.request
from pathlib import Path

from check_cuda_http import check_answers, public_question


def requests():
    from PIL import Image

    def picture(size, color):
        source = io.BytesIO()
        Image.new("RGB", size, color).save(source, format="PNG")
        data = base64.b64encode(source.getvalue()).decode("ascii")
        return {
            "type": "image_url",
            "image_url": {"url": "data:image/png;base64," + data},
        }

    red = picture((160, 80), (240, 12, 30))
    blue = picture((80, 160), (12, 30, 240))
    question = {
        "type": "choice",
        "instructions": "What is the color of the first image?",
        "criteria": {"red": "Red", "blue": "Blue"},
    }
    return [
        {"state": [red], "questions": {"color": question}},
        {"state": [blue], "questions": {"color": question}},
        {
            "state": [blue, "Inspect both images.", red],
            "questions": {
                "color": question,
                "last": dict(
                    question, instructions="What is the color of the last image?"
                ),
            },
        },
    ]


def receipt_request(*, maximum_image=False):
    """Use the original receipt or center it on a 4096-patch JPEG canvas."""
    path = Path(__file__).resolve().parents[1] / "lightonocr3/corpus/receipt.png"
    if maximum_image:
        from PIL import Image

        with Image.open(path) as receipt:
            page = Image.new("RGB", (1024, 1024), "white")
            page.paste(
                receipt, ((1024 - receipt.width) // 2, (1024 - receipt.height) // 2)
            )
            encoded = io.BytesIO()
            page.save(encoded, format="JPEG", quality=90)
        mime, payload = "image/jpeg", encoded.getvalue()
    else:
        mime, payload = "image/png", path.read_bytes()
    data = base64.b64encode(payload).decode("ascii")
    return {
        "state": [
            {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{data}"}}
        ],
        "questions": {
            "total": {
                "type": "choice",
                "instructions": "What is the total charge including tax on this receipt?",
                "criteria": {
                    "4.50": "USD 4.50",
                    "7.25": "USD 7.25",
                    "11.75": "USD 11.75",
                    "12.69": "USD 12.69",
                },
            }
        },
    }


def public_input(state):
    parts = [
        {"type": "input_text", "text": part}
        if isinstance(part, str)
        else {"type": "input_image", "image_url": part["image_url"]["url"]}
        for part in state
    ]
    return [{"role": "user", "content": parts}]


def capture(model, output_path, warmup=1, measure=3):
    """Run singleton publisher forwards and save decisions, token counts, and wall times."""
    import torch

    cases = []
    for request in [
        *requests(),
        receipt_request(),
        receipt_request(maximum_image=True),
    ]:
        times = []
        for iteration in range(warmup + measure):
            torch.cuda.synchronize()
            start = time.perf_counter()
            answer = model.decide_batch([request])[0]
            torch.cuda.synchronize()
            elapsed = (time.perf_counter() - start) * 1000
            if isinstance(answer, Exception):
                raise answer
            if iteration >= warmup:
                times.append(elapsed)
        cases.append({"request": request, "publisher": answer, "publisher_ms": times})
    if (
        cases[0]["publisher"]["answers"]["color"]["choice"]
        == cases[1]["publisher"]["answers"]["color"]["choice"]
    ):
        raise ValueError("publisher did not distinguish the opposite-color controls")
    Path(output_path).write_text(json.dumps(cases))


def post_json(url, body):
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=600) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"HTTP {error.code}: {error.read().decode()}") from error


def post(url, model, body):
    return post_json(url + "/decisions", dict(model=model, **body))


def check_publisher_http(args, cases):
    for index, case in enumerate(cases):
        reference = case["publisher"]
        samples = []
        for iteration in range(args.warmup + args.measure):
            start = time.perf_counter()
            result = post_json(args.publisher_url, case["request"])
            elapsed = (time.perf_counter() - start) * 1000
            assert result["usage"]["input_tokens"] == reference["usage"]["input_tokens"]
            for name, answer in reference["answers"].items():
                assert result["answers"][name]["choice"] == answer["choice"]
            if iteration >= args.warmup:
                samples.append(elapsed)
        print(
            json.dumps(
                {"case": index, "ms": samples, "median_ms": statistics.median(samples)}
            ),
            flush=True,
        )


def check_text_case(args):
    fixture = json.loads(args.text_fixture.read_text())
    row = fixture["prompts"][0]
    request = fixture["requests"][0]
    name, question = next(iter(request["questions"].items()))
    labels = list(question["criteria"])
    assert row["n"] == len(labels) and question["type"] == "choice"
    logits = row["logits"][: len(labels)]
    exp = [math.exp(value - max(logits)) for value in logits]
    probabilities = dict(zip(labels, (v / sum(exp) for v in exp)))
    gold = {
        name: {
            "type": "choice",
            "choice": max(probabilities, key=probabilities.get),
            "probabilities": probabilities,
        }
    }
    result = post(
        args.url,
        args.model,
        {"input": request["state"], "questions": [public_question(name, question)]},
    )
    assert result["usage"]["input_tokens"] == len(row["ids"])
    maximum = check_answers(result["answers"], gold, args.max_dprob)
    print(json.dumps({"text_case": 0, "max_dprob": maximum}), flush=True)


def check_mixed(args, cases):
    first, second = cases[:2]
    question = public_question("color", first["request"]["questions"]["color"])
    text = "The first image is red."
    singleton = post(args.url, args.model, {"input": text, "questions": [question]})
    text_message = public_input([text])
    message_result = post(
        args.url, args.model, {"input": text_message, "questions": [question]}
    )
    assert message_result["usage"]["input_tokens"] == singleton["usage"]["input_tokens"]
    answer = singleton["answers"][0]
    text_gold = {
        "color": {
            "type": "choice",
            "choice": answer["choice"],
            "probabilities": {
                p["value"]: p["probability"] for p in answer["probabilities"]
            },
        }
    }
    check_answers(message_result["answers"], text_gold, args.max_dprob)
    inputs = [
        {"input": public_input(second["request"]["state"]), "id": "blue"},
        {"input": text_message, "id": "text"},
        {"input": public_input(first["request"]["state"]), "id": "red"},
    ]
    result = post(args.url, args.model, {"inputs": inputs, "questions": [question]})
    expected = [
        second["publisher"]["answers"],
        text_gold,
        first["publisher"]["answers"],
    ]
    errors = []
    assert len(result["data"]) == len(inputs)
    for index, (row, item, gold) in enumerate(zip(result["data"], inputs, expected)):
        assert row["id"] == item["id"] and row["input_index"] == index, row
        errors.append(check_answers(row["answers"], gold, args.max_dprob))
    tokens = sum(case["publisher"]["usage"]["input_tokens"] for case in cases[:2])
    assert (
        result["usage"]["input_tokens"] == tokens + singleton["usage"]["input_tokens"]
    )
    print(
        json.dumps({"mixed_image_text_items": len(inputs), "max_dprob": max(errors)}),
        flush=True,
    )


def check_invalid_padding(args):
    image = {"type": "image_url", "image_url": {"url": "data:image/png;base64,YR=="}}
    body = {
        "input": public_input([image]),
        "questions": [
            {
                "name": "visible",
                "type": "predicate",
                "instructions": "Is an image visible?",
            }
        ],
    }
    try:
        post(args.url, args.model, body)
    except RuntimeError as exc:
        if (
            not isinstance(exc.__cause__, urllib.error.HTTPError)
            or exc.__cause__.code != 400
        ):
            raise
        assert '"INVALID_IMAGE"' in str(exc), str(exc)
    else:
        raise AssertionError("Native server accepted malformed base64 padding")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18090/ai/v1")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--model", help="Model name on the native HTTP server")
    mode.add_argument(
        "--publisher-url",
        help="Full /v1/systemone endpoint of a running publisher reference",
    )
    mode.add_argument(
        "--capture-model",
        type=Path,
        help="Local pinned Fastino checkout with weights and the glide package",
    )
    parser.add_argument(
        "--pread",
        action="store_true",
        help="Read publisher tensors with safetensors pread on unified memory",
    )
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument(
        "--text-fixture",
        type=Path,
        help="Publisher prompts and requests, including a choice question in row 0",
    )
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--measure", type=int, default=3)
    parser.add_argument("--max-dprob", type=float, default=0.01)
    args = parser.parse_args()
    if args.warmup < 1 or args.measure < 1:
        parser.error("warmup and measure must be positive")
    if args.capture_model:
        import torch
        from capture_reference import import_reference

        if args.pread:
            import functools
            import safetensors

            safetensors.safe_open = functools.partial(
                safetensors.safe_open, backend="pread"
            )
        model_dir = args.capture_model.resolve()
        glide, _ = import_reference(model_dir)
        model = glide.Glide.from_pretrained(
            str(model_dir), device="cuda", dtype=torch.bfloat16, vision=True
        )
        capture(model, args.fixture, args.warmup, args.measure)
        return
    if args.pread:
        parser.error("--pread requires --capture-model")
    cases = json.loads(args.fixture.read_text())
    if args.publisher_url:
        check_publisher_http(args, cases)
        return
    if args.text_fixture:
        check_text_case(args)
    for index, case in enumerate(cases):
        request, reference = case["request"], case["publisher"]
        body = {
            "input": public_input(request["state"]),
            "questions": [
                public_question(name, q) for name, q in request["questions"].items()
            ],
        }
        ms = []
        max_error = 0.0
        for iteration in range(args.warmup + args.measure):
            start = time.perf_counter()
            result = post(args.url, args.model, body)
            elapsed = (time.perf_counter() - start) * 1000
            max_error = max(
                max_error,
                check_answers(result["answers"], reference["answers"], args.max_dprob),
            )
            assert (
                result["usage"]["input_tokens"] == reference["usage"]["input_tokens"]
            ), (result["usage"], reference["usage"])
            if iteration >= args.warmup:
                ms.append(elapsed)
        print(
            json.dumps(
                {
                    "image_case": index,
                    "native_http_ms": ms,
                    "native_median_ms": statistics.median(ms),
                    "publisher_ms": case["publisher_ms"],
                    "max_dprob": max_error,
                }
            ),
            flush=True,
        )
    check_mixed(args, cases)
    check_invalid_padding(args)


if __name__ == "__main__":
    main()
