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

"""Measure draft-only Inkling adapters on frozen teacher continuations."""

import argparse
from contextlib import ExitStack, contextmanager, nullcontext
from copy import copy, deepcopy
from dataclasses import dataclass
import json
from pathlib import Path
import random
import re
from statistics import mean, median
from time import perf_counter
from unittest.mock import patch

import torch
from peft import LoraConfig, PeftModel, get_peft_model
from safetensors.torch import load_file, save_file
from transformers import AutoModelForMultimodalLM, AutoTokenizer, cache_utils

from floodgates_verifier import commit_layers, verify_layers
from qualify_finetune import ATTENTION

TRAIN = {
    "code": [
        "Complete Python code for a function that finds the median of a list.",
        "Write a Python generator for the Fibonacci sequence.",
        "Write a Python function that removes duplicates and preserves order.",
        "Implement a Python function to count words in a string.",
        "Complete a Python function that flattens a list of lists.",
        "Write a Python function that clamps an integer to an interval.",
    ],
    "math": [
        "What is 17 times 19? Explain your calculation.",
        "A triangle has sides 3, 4, and 5. What is its area?",
        "Three notebooks cost 12 dollars in total. How much do five cost?",
        "A jar starts with 28 marbles and loses 7 each hour. How many remain after two hours?",
        "Find the next number in 2, 6, 18, 54. Explain the pattern.",
        "Add 3/8 and 1/4 and give the simplified fraction.",
    ],
    "story": [
        "Write the opening to a story about a night train arriving in the snow.",
        "Describe a cobbler opening a shop before sunrise in a short story.",
        "Begin a story about a lost postcard found on a ferry.",
        "Write a short opening about two hikers discovering a quiet lake.",
        "Start a story in which a musician hears an unfamiliar tune at a market.",
        "Begin a story from the perspective of a gardener waiting for rain.",
    ],
}
HOLDOUT = {
    "code": [
        "Implement an LRU cache in Python using the standard library.",
        "Write a Python function to check whether two strings are anagrams.",
        "Write Python code for merging two sorted lists.",
    ],
    "math": [
        "A tank holds 90 liters and drains at 6 liters per minute. How long until it is half full?",
        "A rectangle has perimeter 38 and width 7. Calculate its area.",
        "Seven boxes each hold 16 tiles. After discarding 9 tiles, how many are left?",
    ],
    "story": [
        "Write the opening of a mystery set at a museum after closing.",
        "Begin a story about a baker whose oven stops working during a festival.",
        "Describe the first moment of a meteor shower at an outdoor concert.",
    ],
}


@dataclass
class Example:
    domain: str
    prompt_index: int
    cache: object
    anchor: torch.Tensor
    targets: torch.Tensor


@contextmanager
def passes(cfg, count):
    original = cfg.loop_num_passes
    cfg.loop_num_passes = count
    try:
        yield
    finally:
        cfg.loop_num_passes = original


def fork_draft_cache(cache):
    """Borrow Inkling's dynamic cache tensors and record writes on the branch."""
    if type(cache) is not cache_utils.DynamicCache or cache.offloading:
        raise ValueError("Borrowing requires an on-device dynamic cache")
    result = copy(cache)
    result.layers = []
    for layer in cache.layers:
        if (type(layer) not in (cache_utils.LinearAttentionAndFullAttentionLayer,
                               cache_utils.LinearAttentionAndSlidingWindowAttentionLayer)
                or any(layer.is_recurrent_states_initialized.values())):
            raise ValueError("Borrowing requires dynamic attention and convolution layers")
        # Dynamic K/V and recorded convolutions append by replacing the
        # tensor. The branch owns the layer objects and their mutable maps.
        branch = copy(layer)
        for name in ("conv_states", "has_previous_state", "is_conv_states_initialized", "conv_kernel_size"):
            setattr(branch, name, getattr(layer, name).copy())
        result.layers.append(branch)
    result.activate_past_recording()
    return result


def draft_cache(cfg, cache, deep, borrow=False):
    result = fork_draft_cache(cache) if borrow else deepcopy(cache)
    if deep:
        start, end = cfg.loop_layer_index_start, cfg.loop_layer_index_end
        last = cfg.num_hidden_layers + (cfg.loop_num_passes - 2) * (end - start)
        for index in range(end - start):
            dest, source = result.layers[start + index], result.layers[last + index]
            assert dest.keys.shape == source.keys.shape and dest.values.shape == source.values.shape
            dest.keys, dest.values = source.keys, source.values
    return result


def render_prompt(tokenizer, text, device):
    prompt = tokenizer.apply_chat_template(
        [{"role": "user", "content": text}], add_generation_prompt=True,
        tokenize=False, reasoning_effort="none",
    )
    return tokenizer(prompt, add_special_tokens=False, return_tensors="pt").input_ids.to(device)


def teacher_examples(model, tokenizer, prompts, width):
    examples = []
    vocab = model.config.text_config.unpadded_vocab_size
    with torch.no_grad():
        for domain, items in prompts.items():
            for prompt_index, text in enumerate(items):
                input_ids = render_prompt(tokenizer, text, model.device)
                prediction = model(input_ids=input_ids, use_cache=True, logits_to_keep=1)
                tokens = [prediction.logits[:, -1, :vocab].argmax(dim=-1).view(1, 1)]
                snapshots = []
                for offset in range(3 * width + width + 1):
                    if offset % width == 0 and len(snapshots) < 4:
                        assert prediction.cache.get_seq_length() == input_ids.shape[1] + offset
                        snapshots.append((offset, deepcopy(prediction.cache)))
                    prediction = model(input_ids=tokens[-1], cache=prediction.cache, use_cache=True, logits_to_keep=1)
                    tokens.append(prediction.logits[:, -1, :vocab].argmax(dim=-1).view(1, 1))
                for offset, cache in snapshots:
                    examples.append(Example(domain, prompt_index, cache, tokens[offset],
                                            torch.cat(tokens[offset + 1:offset + width + 2], dim=1)))
            print("teacher", domain, len(examples), "cached blocks", flush=True)
    return examples


@contextmanager
def draft_expert_budget(model, max_experts):
    if max_experts is None:
        yield
        return
    base = model.get_base_model() if isinstance(model, PeftModel) else model
    gates = [layer.mlp.gate for layer in base.model.language_model.layers]
    limits = [gate.top_k for gate in gates]
    try:
        for gate, limit in zip(gates, limits, strict=True):
            gate.top_k = min(limit, max_experts)
        yield
    finally:
        for gate, limit in zip(gates, limits, strict=True):
            gate.top_k = limit


def draft_logits(model, cfg, token, cache, mask, width, *, draft_experts=None):
    anchor = model.get_input_embeddings()(token)
    masks = mask.to(anchor.dtype).reshape(1, 1, -1).expand(1, width - 1, -1)
    slots = torch.cat((anchor, masks), dim=1)
    with passes(cfg, 1), draft_expert_budget(model, draft_experts):
        result = model(inputs_embeds=slots, cache=cache, use_cache=True, logits_to_keep=width)
    return result.logits[0, :, :cfg.unpadded_vocab_size]


class MergedDraft:
    """Use premerged attention weights only during the offline draft forward."""

    @torch.no_grad()
    def __init__(self, model):
        self.model = model
        self.active = False
        active = model.active_adapters
        if len(active) != 1:
            raise ValueError("Merged drafts require one active LoRA adapter")
        adapter = active[0]
        self.weights = []
        for module in model.modules():
            if adapter not in getattr(module, "lora_A", {}):
                continue
            base = module.get_base_layer()
            if not isinstance(base, torch.nn.Linear):
                raise ValueError("Expected a linear draft adapter")
            merged = (base.weight.float() + module.get_delta_weight(adapter).float()).to(base.weight.dtype)
            self.weights.append((module, merged))
        if not self.weights:
            raise ValueError("No weights found for the draft adapter")

    @contextmanager
    def prepare(self):
        # Target calls use the original parameters. Draft calls branch
        # directly to a linear with the premerged immutable weight.
        with self.model.disable_adapter(), ExitStack() as overrides:
            for module, merged in self.weights:
                original = module.forward
                bias = module.get_base_layer().bias

                def forward(value, *args, original=original, weight=merged, bias=bias, **kwargs):
                    if self.active:
                        return torch.nn.functional.linear(value, weight, bias)
                    return original(value, *args, **kwargs)

                overrides.enter_context(patch.object(module, "forward", forward))
            yield

    def __call__(self, cfg, token, cache, mask, width, *, draft_experts=None):
        self.active = True
        try:
            return draft_logits(self.model, cfg, token, cache, mask, width, draft_experts=draft_experts)
        finally:
            self.active = False


def matching_prefix(draft, target):
    return next((index for index, (a, b) in enumerate(zip(draft, target)) if a != b), len(draft))


def timed(call):
    torch.cuda.synchronize()
    start = perf_counter()
    result = call()
    torch.cuda.synchronize()
    return result, (perf_counter() - start) * 1000


@torch.no_grad()
def evaluate(model, cfg, examples, mask, width, deep, verify=False, *, draft_experts=None):
    rows = []
    for example in examples:
        cache, fork_ms = timed(lambda: draft_cache(cfg, example.cache, deep))
        prediction, draft_ms = timed(
            lambda: draft_logits(model, cfg, example.anchor, cache, mask, width,
                                 draft_experts=draft_experts).argmax(dim=-1)
        )
        proposal = prediction.tolist()
        expected = example.targets[0].tolist()
        common = matching_prefix(proposal, expected[:width])
        verify_ms, eager_ms, exact = None, None, None
        if verify:
            with model.disable_adapter():
                batch_cache = deepcopy(example.cache)
                eager_cache = deepcopy(example.cache)
                verified, verify_ms = timed(lambda: model(
                    input_ids=torch.cat((example.anchor, prediction.view(1, -1)), dim=1),
                    cache=batch_cache, use_cache=True, logits_to_keep=width + 1,
                ).logits[0, :, :cfg.unpadded_vocab_size].argmax(dim=-1))
                eager, eager_ms = timed(lambda: model(
                    input_ids=example.anchor, cache=eager_cache, use_cache=True, logits_to_keep=1,
                ).logits[0, -1, :cfg.unpadded_vocab_size].argmax())
                assert eager.item() == expected[0], "frozen teacher changed"
            exact = verified[:common + 1].tolist() == expected[:common + 1]
        rows.append({
            "domain": example.domain, "prompt_index": example.prompt_index,
            "prefix_tokens": example.cache.get_seq_length(), "draft": proposal, "target": expected,
            "accepted": common, "emitted_with_exact_verifier": common + 1, "fork_ms": fork_ms,
            "draft_ms": draft_ms, "block_verify_ms": verify_ms, "eager_ms": eager_ms,
            "block_matches_greedy_through_correction": exact,
        })
    return rows


def summarize(rows, width):
    return {
        "blocks": len(rows),
        "accuracy_by_offset": [
            mean(row["draft"][i] == row["target"][i] for row in rows) for i in range(width)
        ],
        "accepted": mean(row["accepted"] for row in rows),
        "emitted_per_round": mean(row["emitted_with_exact_verifier"] for row in rows),
        "median_draft_ms": median(row["draft_ms"] for row in rows),
        "median_fork_ms": median(row["fork_ms"] for row in rows),
    }


def train(model, cfg, data, mask, args):
    trainable = [param for param in model.parameters() if param.requires_grad]
    optimizer = torch.optim.AdamW([*trainable, mask], lr=args.learning_rate, weight_decay=0)
    order = list(range(len(data)))
    shuffle = random.Random(273)
    losses = []
    weights = torch.arange(args.width, device=model.device, dtype=torch.float32).mul(-0.25).softmax(dim=0)
    for step in range(args.steps):
        index = step % len(order)
        if index == 0:
            shuffle.shuffle(order)
        sample = data[order[index]]
        logits = draft_logits(model, cfg, sample.anchor, draft_cache(cfg, sample.cache, True), mask,
                              args.width, draft_experts=args.draft_experts)
        loss = (torch.nn.functional.cross_entropy(logits.float(), sample.targets[0, :args.width], reduction="none") * weights).sum()
        optimizer.zero_grad(set_to_none=True)
        loss.backward()
        torch.nn.utils.clip_grad_norm_([*trainable, mask], 1.0, error_if_nonfinite=True)
        optimizer.step()
        losses.append(loss.item())
        if (step + 1) % 16 == 0:
            print("step", step + 1, "loss", round(mean(losses[-16:]), 3), flush=True)
    return losses


@torch.no_grad()
def rollout(model, cfg, input_ids, mask, width, limit, use_draft, *,
            draft_fork="clone", verifier="scalar", merged_draft=None, draft_experts=None):
    if merged_draft is None:
        return _rollout(model, cfg, input_ids, mask, width, limit, use_draft,
                        draft_fork, verifier, None, draft_experts, model.disable_adapter)
    with merged_draft.prepare():
        return _rollout(model, cfg, input_ids, mask, width, limit, use_draft,
                        draft_fork, verifier, merged_draft, draft_experts, nullcontext)


def _rollout(model, cfg, input_ids, mask, width, limit, use_draft,
             draft_fork, verifier, merged_draft, draft_experts, target_mode):
    with target_mode():
        prefilled = model(input_ids=input_ids, logits_to_keep=1, use_cache=True)
    cache = prefilled.cache
    if use_draft and verifier == "block":
        cache.activate_past_recording()
    vocab = cfg.unpadded_vocab_size
    anchor = prefilled.logits[0, -1, :vocab].argmax().reshape(1, 1)
    output = [anchor.item()]
    accepted = []
    fork_ms = []
    torch.cuda.synchronize()
    start = perf_counter()
    while len(output) < limit:
        proposals = min(width, limit - len(output) - 1) if use_draft else 0
        prefix = cache.get_seq_length()
        proposed = []
        if proposals:
            if draft_fork == "borrow":
                fork_start = perf_counter()
                draft_state = draft_cache(cfg, cache, True, borrow=True)
                fork_time = (perf_counter() - fork_start) * 1000
            else:
                draft_state, fork_time = timed(lambda: draft_cache(cfg, cache, True))
            fork_ms.append(fork_time)

            if merged_draft is None:
                draft = draft_logits(model, cfg, anchor, draft_state, mask, proposals,
                                     draft_experts=draft_experts)
            else:
                draft = merged_draft(cfg, anchor, draft_state, mask, proposals,
                                     draft_experts=draft_experts)
            del draft_state
            proposed_ids = draft.argmax(dim=-1)
            proposed = proposed_ids.tolist()
            inputs = torch.cat((anchor, proposed_ids.reshape(1, -1)), dim=1)
        else:
            inputs = anchor
        with target_mode():
            if use_draft and verifier == "scalar":
                selected = []
                for i in range(proposals + 1):
                    verified = model(input_ids=inputs[:, i:i + 1], cache=cache, use_cache=True, logits_to_keep=1)
                    cache = verified.cache
                    selected.append(verified.logits[0, -1, :vocab].argmax().item())
                    if i == proposals or selected[-1] != proposed[i]:
                        break
                shared = len(selected) - 1
            elif use_draft and verifier in ("layerwise", "layerwise-head"):
                branch = fork_draft_cache(cache)
                logits, snapshots = verify_layers(
                    model.get_base_model(), inputs, branch, batch_head=verifier == "layerwise-head",
                )
                selected = logits[0, :, :vocab].argmax(dim=-1).tolist()
                shared = matching_prefix(proposed, selected)
                cache = commit_layers(branch, snapshots, shared + 1)
                del snapshots
            else:
                verified = model(input_ids=inputs, cache=cache, use_cache=True, logits_to_keep=proposals + 1)
                cache = verified.cache
                selected = verified.logits[0, :, :vocab].argmax(dim=-1).tolist()
                shared = matching_prefix(proposed, selected)
                if use_draft:
                    cache.crop(shared - proposals)
        assert cache.get_seq_length() == prefix + shared + 1
        output.extend(selected[:shared + 1])
        anchor = torch.tensor([[selected[shared]]], device=model.device)
        if proposals:
            accepted.append(shared)
    torch.cuda.synchronize()
    return {"tokens": output, "seconds": perf_counter() - start, "accepted": accepted, "fork_ms": fork_ms}


def validate_rollout(base, cfg, tokenizer, args):
    store = args.rollout_adapter
    model = PeftModel.from_pretrained(base, store / "adapter").eval()
    mask = load_file(store / "mask.safetensors", device=str(model.device))["mask_embedding"]
    settings = {"draft_fork": args.draft_fork, "verifier": args.verifier, "draft_experts": args.draft_experts}
    if args.draft_weights == "merged":
        settings["merged_draft"] = MergedDraft(model)
    for use_draft in (False, True):
        warmup = render_prompt(tokenizer, HOLDOUT["code"][0], model.device)
        rollout(model, cfg, warmup, mask, args.width, args.width + 2, use_draft, **settings)
    rows = []
    for domain, texts in HOLDOUT.items():
        for prompt_index, text in enumerate(texts):
            ids = render_prompt(tokenizer, text, model.device)
            order = (False, True) if len(rows) % 2 == 0 else (True, False)
            runs = {mode: rollout(model, cfg, ids, mask, args.width, args.rollout_tokens, mode,
                                  **settings) for mode in order}
            match = matching_prefix(runs[True]["tokens"], runs[False]["tokens"])
            row = {"domain": domain, "prompt_index": prompt_index, "greedy": runs[False],
                   "floodgates": runs[True], "matching_prefix": match}
            rows.append(row)
            print(domain, prompt_index, match, "matching tokens",
                  round(runs[False]["seconds"], 3), round(runs[True]["seconds"], 3), flush=True)
    count = len(rows) * (args.rollout_tokens - 1)
    summary = {
        "draft_fork": args.draft_fork,
        "verifier": args.verifier,
        "draft_weights": args.draft_weights,
        "draft_experts": args.draft_experts,
        "prompts": len(rows),
        "greedy_exact": sum(row["matching_prefix"] == args.rollout_tokens for row in rows),
        "generated_per_prompt": args.rollout_tokens,
        "greedy_tps": count / sum(row["greedy"]["seconds"] for row in rows),
        "floodgates_tps": count / sum(row["floodgates"]["seconds"] for row in rows),
        "mean_accepted": mean(accepted for row in rows for accepted in row["floodgates"]["accepted"]),
        "median_fork_ms": median(ms for row in rows for ms in row["floodgates"]["fork_ms"]),
    }
    (args.output / "rollout.json").write_text(json.dumps({"summary": summary, "rows": rows}, indent=2) + "\n")
    print(json.dumps(summary, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--width", type=int, default=4)
    parser.add_argument("--steps", type=int, default=144)
    parser.add_argument("--rank", type=int, default=8)
    parser.add_argument("--learning-rate", type=float, default=4e-4)
    parser.add_argument("--rollout-adapter", type=Path, help="evaluate a saved adapter with live rollback")
    parser.add_argument("--rollout-tokens", type=int, default=32)
    parser.add_argument("--draft-fork", choices=("clone", "borrow"), default="clone",
                        help="copy cache tensors or share prefix tensors in the draft branch")
    parser.add_argument("--draft-weights", choices=("lora", "merged"), default="lora",
                        help="apply a saved adapter at runtime or premerge its draft weights")
    parser.add_argument("--draft-experts", type=int, help="cap the number of experts selected on the draft pass")
    parser.add_argument("--verifier", choices=("block", "scalar", "layerwise", "layerwise-head"),
                        default="scalar", help="use exact tokenwise verification by default; block is experimental")
    args = parser.parse_args()
    if not 2 <= args.width <= 7 or args.steps < 1 or args.rank < 1 or args.learning_rate <= 0:
        parser.error("width must be 2–7 and steps, rank, and learning rate must be positive")
    if args.rollout_tokens <= args.width:
        parser.error("rollout tokens must exceed the draft width")
    if args.draft_experts is not None and args.draft_experts < 1:
        parser.error("draft experts must be positive")
    args.output.mkdir(parents=True, exist_ok=False)
    torch.manual_seed(278)
    torch.set_num_threads(6)
    print("model loading", flush=True)
    base = AutoModelForMultimodalLM.from_pretrained(
        args.checkpoint, dtype=torch.bfloat16, device_map="cuda", local_files_only=True,
        attn_implementation="eager", experts_implementation="grouped_mm",
    ).eval()
    cfg = base.config.text_config
    tokenizer = AutoTokenizer.from_pretrained(args.checkpoint, local_files_only=True)
    if args.rollout_adapter is not None:
        validate_rollout(base, cfg, tokenizer, args)
        return
    train_data = teacher_examples(base, tokenizer, TRAIN, args.width)
    heldout = teacher_examples(base, tokenizer, HOLDOUT, args.width)
    targets = sorted(name for name, _ in base.named_modules() if re.fullmatch(ATTENTION, name))
    if not targets:
        raise ValueError("No text attention projections found for the draft adapter")
    model = get_peft_model(base, LoraConfig(r=args.rank, lora_alpha=args.rank, target_modules=targets)).eval()
    mask = torch.nn.Parameter(torch.zeros(cfg.hidden_size, device=model.device, dtype=torch.float32))
    with model.disable_adapter():
        first = evaluate(model, cfg, heldout, mask, args.width, deep=False, draft_experts=args.draft_experts)
        deep = evaluate(model, cfg, heldout, mask, args.width, deep=True, draft_experts=args.draft_experts)
    losses = train(model, cfg, train_data, mask, args)
    trained = evaluate(model, cfg, heldout, mask, args.width, deep=True, verify=True,
                       draft_experts=args.draft_experts)
    model.save_pretrained(args.output / "adapter")
    save_file({"mask_embedding": mask.detach().cpu()}, args.output / "mask.safetensors")
    summaries = {name: summarize(rows, args.width) for name, rows in
                 (("untrained_first_kv", first), ("untrained_final_kv", deep), ("trained_final_kv", trained))}
    summaries["trained_final_kv"].update({
        "median_block_verify_ms": median(row["block_verify_ms"] for row in trained),
        "median_eager_ms": median(row["eager_ms"] for row in trained),
        "block_matches": sum(row["block_matches_greedy_through_correction"] for row in trained),
        "modeled_speedup_excluding_cache_fork": sum(row["emitted_with_exact_verifier"] * row["eager_ms"] for row in trained)
                                               / sum(row["draft_ms"] + row["block_verify_ms"] for row in trained),
        "modeled_tps_excluding_cache_fork": 1000 * sum(row["emitted_with_exact_verifier"] for row in trained)
                                           / sum(row["draft_ms"] + row["block_verify_ms"] for row in trained),
    })
    report = {"width": args.width, "rank": args.rank, "draft_experts": args.draft_experts,
              "train_blocks": len(train_data), "heldout_blocks": len(heldout),
              "training_losses": losses, "summary": summaries, "heldout": trained,
              "peak_allocated_bytes": torch.cuda.max_memory_allocated()}
    (args.output / "result.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(summaries, indent=2), flush=True)


if __name__ == "__main__":
    main()

