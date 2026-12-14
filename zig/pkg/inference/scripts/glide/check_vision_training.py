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

"""Check a GLiDE vision LoRA trajectory against dense-weight gradients, then verify serving.

Use updates for native captures. This checks the factor chain rule and optimizer
independently of the frozen decoder's precision. Run replay in the pinned publisher's CUDA environment. It enables autograd only on
the adapted vision projections and compares their implied low-rank gradients. A
second check derives both low-rank gradients from the trainer's captured dL/dW
from the same backward pass and replays the captured factor gradients in CPU
AdamW. The resulting fixture includes held-out publisher decisions before and
after the updates.

    python check_vision_training.py replay job.json reference.json --pread
    python check_vision_training.py serve reference.json --stage final --model merged
"""

import argparse
import base64
import functools
import json
import math
import io
from pathlib import Path
import re

from check_image_decisions import post, public_input, public_question


def requests_from(path):
    from PIL import Image

    rows = []
    # The trainers separate rows at CR and LF only.
    for line in re.split(r"[\r\n]", path.read_text(encoding="utf-8")):
        if not line.strip():
            continue
        row = json.loads(line)
        text = row.get("text", "")
        images = []
        for name in row.get("image_paths", []):
            image = path.parent / name
            raw = image.read_bytes()
            with Image.open(io.BytesIO(raw)) as opened:
                mime = Image.MIME[opened.format]
            data = base64.b64encode(raw).decode("ascii")
            images.append(
                {
                    "type": "image_url",
                    "image_url": {"url": f"data:{mime};base64,{data}"},
                }
            )
        question = {
            "type": "choice",
            "instructions": row["instruction"],
            "criteria": {
                option["key"]: option["description"] for option in row["options"]
            },
        }
        # Every image precedes the text in the prompt, whatever the part order.
        state = [*([text] if text else []), *images] if images else text
        rows.append(({"state": state, "questions": {"route": question}}, row["target"]))
    return rows


def check_local_updates(job, report, run, scale):
    """Check the exact same-backward chain rule, then replay AdamW on CPU."""
    import torch
    from safetensors.torch import load_file

    targets = report["target_weights"]
    names = [f"{target}.lora_{letter}" for target in targets for letter in "AB"]
    initial = load_file(run / "initial.safetensors")
    if set(initial) != set(names):
        raise ValueError("incorrect initial adapter tensor set")
    params = {name: initial[name].requires_grad_() for name in names}
    for target in targets:
        assert torch.count_nonzero(params[target + ".lora_B"]) == 0
    optimizer = torch.optim.AdamW(
        list(params.values()), lr=job.get("learning_rate", 0.0001), weight_decay=0
    )
    maxima = {"gradient": 0.0, "weight": 0.0}
    for step in range(1, report["updates"] + 1):
        snapshot = load_file(run / f"step-{step}.safetensors")
        for target in targets:
            a, b = params[target + ".lora_A"], params[target + ".lora_B"]
            dw = snapshot["grad." + target].float()
            with torch.no_grad():
                chain = {
                    target + ".lora_A": scale * (b.T @ dw),
                    target + ".lora_B": scale * (dw @ a.T),
                }
            for name, expected in chain.items():
                actual = snapshot["grad." + name]
                torch.testing.assert_close(actual, expected, atol=2e-5, rtol=2e-4)
                maxima["gradient"] = max(
                    maxima["gradient"], (actual - expected).abs().max().item()
                )
                params[name].grad = actual
        optimizer.step()
        for name, param in params.items():
            expected = snapshot[name]
            torch.testing.assert_close(param.detach(), expected, atol=2e-5, rtol=2e-4)
            maxima["weight"] = max(
                maxima["weight"], (param.detach() - expected).abs().max().item()
            )
    exported = load_file(run / "adapter_model.safetensors")
    assert set(exported) == set(names)
    for name in names:
        torch.testing.assert_close(exported[name], snapshot[name], atol=0, rtol=0)
    return maxima


def replay(job, fixture, pread):
    import numpy as np
    import torch
    from safetensors.torch import load_file
    from torch.utils.checkpoint import checkpoint

    from capture_reference import import_reference

    if not job.get("capture_trajectory"):
        raise ValueError("the completed training job must enable capture_trajectory")
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    report = json.loads((run / "report.json").read_text())
    targets = report["target_weights"]
    if (
        not targets
        or report["projection_dtype"] != "bf16"
        or report.get("readout_dtype") != "f32"
        or report.get("attention_kernel") != "math"
        or any(
            not t.startswith("model.visual.") or not t.endswith(".weight")
            for t in targets
        )
    ):
        raise ValueError("unexpected vision adapter targets or precision")
    if pread:
        import safetensors

        safetensors.safe_open = functools.partial(
            safetensors.safe_open, backend="pread"
        )
    torch.set_float32_matmul_precision("highest")
    # A captured run uses the reproducible math attention kernel. The default
    # memory-efficient backward varies between runs of identical inputs.
    torch.backends.cuda.enable_flash_sdp(False)
    torch.backends.cuda.enable_mem_efficient_sdp(False)
    publisher, _ = import_reference(base.resolve())
    model = publisher.Glide.from_pretrained(
        str(base), device="cuda", dtype=torch.bfloat16, vision=True
    )
    from glide.model import left_pad

    # Preserve the producer's recomputation boundary across the frozen hybrid
    # decoder. Retaining all visits of the recurrent blocks can exceed GPU RAM
    # for long examples. Only the dense vision matrices require a gradient.
    for layer in model.network.backbone.layers:
        original = layer.forward

        def checkpointed(hidden, _forward=original, **kwargs):
            if torch.is_grad_enabled() and hidden.requires_grad:
                return checkpoint(_forward, hidden, use_reentrant=False, **kwargs)
            return _forward(hidden, **kwargs)

        layer.forward = checkpointed

    # The trainer and native serving score the hidden state with the stored
    # readout in FP32. The publisher rounds both operands to BF16.
    readout = load_file(base / "readout.safetensors")["weight"].to(
        "cuda", torch.float32
    )
    model.network.readout.forward = lambda hidden: torch.nn.functional.linear(
        hidden.float(), readout
    )

    dense, frozen = {}, {}
    for target in targets:
        module = model.network.visual.get_submodule(
            target.removeprefix("model.visual.").removesuffix(".weight")
        )
        dense[target] = module.weight.requires_grad_()
        frozen[target] = module.weight.detach().float().clone()
    scale = report["alpha"] / report["rank"]
    local_errors = check_local_updates(job, report, run, scale)

    @torch.no_grad()
    def install(snapshot):
        factors = {}
        for target in targets:
            a, b = (snapshot[f"{target}.lora_{letter}"].cuda() for letter in "AB")
            dense[target].copy_(torch.addmm(frozen[target], b, a, alpha=scale))
            factors[target] = a, b
        return factors

    def forward(request):
        entries, images = model._prepare(request)
        ids = model.tokenizer(entries[0][3], add_special_tokens=False)["input_ids"]
        tokens, mask = left_pad([ids], model.pad_id, model.device)
        kwargs = {}
        if images:
            kwargs["pixel_values"] = torch.from_numpy(
                np.concatenate([pixels for pixels, _, _ in images])
            ).cuda()
            kwargs["image_grid_thw"] = torch.tensor(
                [grid for _, grid, _ in images], device="cuda"
            )
        logits = model.network(tokens, mask, **kwargs)[0, : len(entries[0][2])]
        return logits, len(ids)

    train = requests_from(Path(job["train_file"]))
    validation = requests_from(Path(job["eval_file"]))
    # Deleting the visual evidence gives an unadapted text-only control.
    probes = [request for request, _ in validation]
    example = next((r for r in probes if isinstance(r["state"], list)), None)
    if example is None:
        example = next(r for r, _ in train if isinstance(r["state"], list))
        probes.append(example)
    text = next(
        (part for part in example["state"] if isinstance(part, str)),
        "Classify this sample.",
    )
    probes.append(dict(example, state=text))

    def evaluate():
        results = []
        with torch.no_grad():
            for request in probes:
                logits, tokens = forward(request)
                probs = (logits.double() / model.temperature).softmax(-1).tolist()
                keys = request["questions"]["route"]["criteria"]
                mapping = dict(zip(keys, probs, strict=True))
                results.append(
                    {
                        "input_tokens": tokens,
                        "answers": {
                            "route": {
                                "type": "choice",
                                "choice": max(mapping, key=mapping.get),
                                "probabilities": mapping,
                            }
                        },
                    }
                )
        return results

    factors = install(load_file(run / "initial.safetensors"))
    before = evaluate()
    steps = 0
    max_loss_error = 0.0
    max_gradient_error = 0.0
    max_relative_gradient_l2 = 0.0
    batch = job.get("batch_size", 8)
    for _ in range(job.get("epochs", 3)):
        for start in range(0, len(train), batch):
            rows = train[start : start + batch]
            sums = {}
            for target in targets:
                a, b = factors[target]
                sums[target] = torch.zeros_like(frozen[target])
                sums[target + ".lora_A"], sums[target + ".lora_B"] = (
                    torch.zeros_like(a),
                    torch.zeros_like(b),
                )
            step_loss = 0.0
            for request, label in rows:
                for weight in dense.values():
                    weight.grad = None
                logits, _ = forward(request)
                # Use the trainer's expression. A one-ulp change in the BF16
                # hidden cotangent alters rounding throughout the backward pass
                # and moves these gradients by about 2% in norm.
                scaled = logits.float() / model.temperature
                loss = (torch.logsumexp(scaled, dim=0) - scaled[label]) / len(rows)
                step_loss += loss.item()
                if loss.requires_grad:
                    loss.backward()
                    with torch.no_grad():
                        for target in targets:
                            a, b = factors[target]
                            dw = dense[target].grad.float()
                            sums[target] += dw
                            sums[target + ".lora_A"] += scale * (b.T @ dw)
                            sums[target + ".lora_B"] += scale * (dw @ a.T)
            steps += 1
            snapshot = load_file(run / f"step-{steps}.safetensors")
            max_loss_error = max(
                max_loss_error, abs(step_loss - report["step_nll"][steps - 1])
            )
            if not math.isclose(
                step_loss, report["step_nll"][steps - 1], abs_tol=2e-5, rel_tol=2e-5
            ):
                raise ValueError(f"decision loss differs at step {steps}")
            for name, g in sums.items():
                actual, expected = g.detach().cpu(), snapshot["grad." + name]
                torch.testing.assert_close(
                    actual,
                    expected,
                    atol=2e-5,
                    rtol=2e-4,
                    msg=lambda m: f"step {steps} {name}: {m}",
                )
                max_gradient_error = max(
                    max_gradient_error, (actual - expected).abs().max().item()
                )
                if expected.count_nonzero() != 0:
                    relative = ((actual - expected).norm() / expected.norm()).item()
                    max_relative_gradient_l2 = max(max_relative_gradient_l2, relative)
            factors = install(snapshot)
    assert steps == report["updates"]
    after = evaluate()
    textual = [
        index
        for index, request in enumerate(probes)
        if isinstance(request["state"], str)
    ]
    if any(before[index] != after[index] for index in textual):
        raise ValueError("vision-only updates changed a text-only decision")
    drift = max(
        abs(p - after[index]["answers"]["route"]["probabilities"][k])
        for index, old in enumerate(before)
        if index not in textual
        for k, p in old["answers"]["route"]["probabilities"].items()
    )
    if drift == 0:
        raise ValueError("vision updates had no effect on held-out image decisions")
    summary = {
        "updates": steps,
        "adapted_weights": len(targets),
        "gradients_checked": steps * 3 * len(targets),
        "same_backward_max_absolute_error": local_errors["gradient"],
        "adamw_max_absolute_weight_error": local_errors["weight"],
        "independent_max_absolute_loss_error": max_loss_error,
        "independent_max_absolute_gradient_error": max_gradient_error,
        "independent_max_relative_gradient_l2": max_relative_gradient_l2,
        "text_only_decisions_unchanged": len(textual),
        "max_held_out_probability_change": drift,
    }
    fixture.write_text(
        json.dumps(
            {"requests": probes, "initial": before, "final": after, "summary": summary},
            indent=2,
        )
        + "\n"
    )
    return summary


def serve(fixture, url, model, stage, tolerance):
    data = json.loads(fixture.read_text())
    maximum, near_ties = 0.0, 0
    for request, expected in zip(data["requests"], data[stage], strict=True):
        state = request["state"]
        body = {
            "input": public_input(state) if isinstance(state, list) else state,
            "questions": [public_question("route", request["questions"]["route"])],
        }
        result = post(url, model, body)
        # Fixtures saved from native training features have no token counts.
        if "input_tokens" in expected:
            assert result["usage"]["input_tokens"] == expected["input_tokens"]
        gold = expected["answers"]["route"]
        (answer,) = result["answers"]
        actual = {str(p["value"]): p["probability"] for p in answer["probabilities"]}
        assert actual.keys() == gold["probabilities"].keys(), (answer, gold)
        assert all(math.isfinite(p) and 0 <= p <= 1 for p in actual.values()), answer
        maximum = max(
            maximum, *(abs(actual[key] - p) for key, p in gold["probabilities"].items())
        )
        # Within the probability tolerance, only options tied to twice that
        # tolerance can trade places.
        near_ties += answer["choice"] != gold["choice"]
    assert maximum <= tolerance, (maximum, tolerance)
    return {
        "stage": stage,
        "decisions": len(data["requests"]),
        "max_dprob": maximum,
        "near_tie_winner_changes": near_ties,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    updates = modes.add_parser("updates")
    updates.add_argument("job", type=Path)
    check = modes.add_parser("replay")
    check.add_argument("job", type=Path)
    check.add_argument("fixture", type=Path)
    check.add_argument("--pread", action="store_true")
    http = modes.add_parser("serve")
    http.add_argument("fixture", type=Path)
    http.add_argument("--url", default="http://127.0.0.1:8090/ai/v1")
    http.add_argument("--model", required=True)
    http.add_argument("--stage", choices=["initial", "final"], required=True)
    http.add_argument("--max-dprob", type=float, default=0.01)
    args = parser.parse_args()
    if args.mode == "updates":
        job = json.loads(args.job.read_text())
        run = Path(job["output_dir"])
        report = json.loads((run / "report.json").read_text())
        if report["target"] != "vision" or not report["updates"]:
            raise ValueError("a completed vision trajectory is required")
        result = check_local_updates(job, report, run, report["alpha"] / report["rank"])
    elif args.mode == "replay":
        result = replay(json.loads(args.job.read_text()), args.fixture, args.pread)
    else:
        result = serve(args.fixture, args.url, args.model, args.stage, args.max_dprob)
    print(json.dumps(result))
