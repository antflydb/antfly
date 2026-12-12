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

"""Compare an opt-in resident CUDA worker with explicit exact KV on the same worker."""

import argparse
import json
from pathlib import Path
from random import Random
from urllib.request import Request, urlopen


def cases(geometry):
    repeats = (66, 113) if geometry == "qwen4" else (190, 290)
    question = "What is the archive access phrase from the first sentence? Copy all three words exactly."
    stations = ("Alder", "Birch", "Cedar", "Elm", "Linden", "Willow")
    weather = ("rain", "snow", "fog", "wind", "sun")
    for answer, count in zip(("CERULEAN ORCHID SEVEN", "COBALT AMBER NINE"), repeats):
        reports = "".join(
            f"Station {stations[i % len(stations)]} records {weather[i % len(weather)]} and files its report. "
            for i in range(count)
        )
        yield answer, f"The archive access phrase is {answer}. {reports}{question}"
    count = 1650 if geometry == "qwen4" else 3250
    yield (
        "LILAC JADE FOUR",
        (
            "The archive access phrase is LILAC JADE FOUR. The following line repeats a calibration marker."
            + " a" * count
            + "\n"
            + question
        ),
    )
    count = 118 if geometry == "qwen4" else 515
    towns = (
        "Amber Bay",
        "Otter Creek",
        "Linden Hill",
        "Pine Vale",
        "Cedar Falls",
        "Ruby Basin",
        "Elm Beach",
    )
    routes = (
        "west boat",
        "night train",
        "east cart",
        "morning bus",
        "south truck",
        "ferry",
    )
    rng = Random(37)
    register = ["Read the parcel register and answer the question below."]
    for i in range(count):
        if i == count // 2:
            register.append(
                "The parcel from Kestrel Wharf has tracking phrase SILVER HERON FIVE."
            )
        register.append(
            f"Parcel {i + 313} left {rng.choice(towns)} by {rng.choice(routes)}."
        )
    register.append(
        "What was the tracking phrase for the Kestrel Wharf parcel? Copy the three words exactly."
    )
    yield "SILVER HERON FIVE", " ".join(register)


def write_prompts(geometry, output):
    output.mkdir(parents=True, exist_ok=True)
    retrieval = list(cases(geometry))
    copy = (
        "\nNow copy the following words in exactly this order, repeating the entire sequence 100 times. "
        "Output only the repeated sequence, separated by spaces: amber silver copper jade violet orange."
    )
    for name, idx in (("medium", 0), ("long", 3)):
        (output / f"{name}.txt").write_text(retrieval[idx][1] + copy)
    count = 19 if geometry == "qwen4" else 95
    ledger = " ".join(f"Checkpoint {i} was audited by the clerk." for i in range(count))
    study = (
        f"A ledger was copied in chronological order. {ledger}\n"
        "A clerk starts with 37 counters. A cycle doubles the count, adds 5, then replaces it by its "
        "remainder modulo 997. Perform 47 cycles. Find the final count and the sum of the counts after "
        "cycles 11, 23 and 37. Verify the calculations independently, showing a row for every cycle. "
        "An auditor claims that the final count is 191. Is the claim correct?"
    )
    (output / "study.txt").write_text(study)


def generate(url, body):
    request = Request(
        url,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=600) as response:
        result = json.load(response)
    return result["choices"][0]["message"]["content"], result["usage"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080/ai/v1/generate")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--model", help="compare the served model over HTTP")
    action.add_argument(
        "--write-prompts",
        type=Path,
        help="write deterministic native benchmark and reasoning study prompts",
    )
    parser.add_argument("--geometry", choices=("qwen4", "inkling2-mini"), required=True)
    args = parser.parse_args()
    if args.write_prompts:
        write_prompts(args.geometry, args.write_prompts)
        return
    for expected, prompt in cases(args.geometry):
        body = {
            "model": args.model,
            "backend": "cuda",
            "max_tokens": 12,
            "temperature": 0,
            "messages": [{"role": "user", "content": prompt}],
        }
        exact, usage = generate(args.url, dict(body, kv_cache={"mode": "exact_hybrid"}))
        candidate, other = generate(args.url, body)
        print(
            json.dumps(
                {
                    "prompt_tokens": usage["prompt_tokens"],
                    "expected": expected,
                    "exact": exact,
                    "candidate": candidate,
                }
            ),
            flush=True,
        )
        if (
            exact != candidate
            or usage["prompt_tokens"] != other["prompt_tokens"]
            or usage["completion_tokens"] != other["completion_tokens"]
        ):
            raise SystemExit("candidate diverged from exact generation")
        if exact.strip() != expected:
            raise SystemExit("exact generation did not retrieve the fixture phrase")


if __name__ == "__main__":
    main()
