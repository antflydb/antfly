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

"""Train and verify Inkling 2 Mini attention adapters on a single CUDA device.

Without a dataset the trainer overfits a deterministic fixture. Every run
checks that saving and reloading the PEFT adapter reproduces the probe logits.
"""

import argparse
from collections import Counter
from importlib.metadata import version
import json
import math
import os
from pathlib import Path
import re
import statistics
import time
from tempfile import TemporaryDirectory

import training_checkpoint


ATTENTION = r".*\.self_attn\.(q_proj|k_proj|v_proj|o_proj)\.linear"


def fixture(tokenizer, length):
    marker = "INSERT_ARCHIVE_CONTEXT"
    answer = "PEREGRINE"
    messages = [
        {
            "role": "user",
            "content": f"Archive records. {marker} Reply with only the record status.",
        },
        {"role": "assistant", "content": answer},
    ]
    rendered = tokenizer.apply_chat_template(
        messages, tokenize=False, reasoning_effort="none"
    )
    lead, tail = rendered.split(marker)
    prompt_end, completion = tail.split(answer)
    lead_ids = tokenizer.encode(lead, add_special_tokens=False)
    prompt_end_ids = tokenizer.encode(prompt_end, add_special_tokens=False)
    completion_ids = tokenizer.encode(answer + completion, add_special_tokens=False)
    filler = tokenizer.encode(
        " The boxes contain a blue pen, a label and a blank card.",
        add_special_tokens=False,
    )
    remaining = length - len(lead_ids) - len(prompt_end_ids) - len(completion_ids)
    if remaining <= 0:
        raise ValueError("Sequence is too short for the qualification fixture")
    repeats = (remaining + len(filler) - 1) // len(filler)
    return lead_ids + (filler * repeats)[
        :remaining
    ] + prompt_end_ids + completion_ids, len(completion_ids)


def training_examples(tokenizer, dataset, length):
    if dataset is None:
        return [fixture(tokenizer, length)]

    def encode(text):
        return tokenizer.encode(text, add_special_tokens=False)

    examples = []
    with dataset.open(encoding="utf-8") as source:
        for row, line in enumerate(source, 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(f"{dataset}:{row} contains invalid JSON") from error
            messages = item.get("messages") if isinstance(item, dict) else None
            if (
                not isinstance(messages, list)
                or len(messages) < 2
                or any(
                    not isinstance(message, dict)
                    or message.get("role") not in ("system", "user", "assistant")
                    or not isinstance(message.get("content"), str)
                    for message in messages
                )
                or messages[-1]["role"] != "assistant"
                or not messages[-1]["content"].strip()
            ):
                raise ValueError(
                    f"{dataset}:{row} must contain text chat ending with a nonempty assistant reply"
                )
            prompt = tokenizer.apply_chat_template(
                messages[:-1], tokenize=False, reasoning_effort="none"
            )
            prompt = encode(prompt + "<|message_model|><|content_text|>")
            ids = encode(
                tokenizer.apply_chat_template(
                    messages, tokenize=False, reasoning_effort="none"
                )
            )
            supervised = len(ids) - len(prompt)
            if ids[: len(prompt)] != prompt or not 0 < supervised < length:
                raise ValueError(
                    f"Assistant reply on line {row} cannot be aligned in {length} tokens"
                )
            examples.append((ids[-length:], supervised))
    if not examples:
        raise ValueError("The training dataset has no examples")
    return examples


def gpu_example(torch, example):
    ids, supervised = example
    ids = torch.tensor([ids], device="cuda", dtype=torch.long)
    stop = ids.size(1) - 1
    positions = torch.arange(stop - supervised, stop, device="cuda")
    return ids, positions, ids[0, -supervised:]


def gpu_step(torch, model, ids, positions, targets):
    logits = model(input_ids=ids, use_cache=False, logits_to_keep=positions).logits[0]
    logits = logits[..., : model.config.text_config.unpadded_vocab_size]
    loss = torch.nn.functional.cross_entropy(logits.float(), targets)
    return logits, loss


def evaluate(torch, model, examples, stop_ids):
    total_loss, correct_tokens, correct_answers, complete_replies, labels = (
        0.0,
        0,
        0,
        0,
        0,
    )
    with torch.no_grad():
        for example in examples:
            batch = gpu_example(torch, example)
            logits, loss = gpu_step(torch, model, *batch)
            matches = logits.argmax(dim=-1).eq(batch[-1])
            ids, supervised = example
            content = supervised
            while content > 0 and ids[len(ids) - supervised + content - 1] in stop_ids:
                content -= 1
            correct_answers += bool(matches[:content].all().item()) if content else 0
            complete_replies += bool(matches.all().item())
            correct_tokens += int(matches.sum().item())
            labels += supervised
            loss_value = loss.item()
            if not math.isfinite(loss_value):
                raise RuntimeError("Evaluation returned a non-finite loss")
            total_loss += loss_value * supervised
    return {
        "examples": len(examples),
        "supervised_tokens": labels,
        "mean_token_nll": total_loss / labels,
        "teacher_forced_token_accuracy": correct_tokens / labels,
        "teacher_forced_answer_exact": correct_answers / len(examples),
        "teacher_forced_reply_exact": complete_replies / len(examples),
    }


def use_efficient_attention(model):
    import torch
    from torch.nn.attention import SDPBackend, sdpa_kernel
    from torch.nn import functional as F
    from transformers.masking_utils import ALL_MASK_ATTENTION_FUNCTIONS, eager_mask
    from transformers.modeling_utils import ALL_ATTENTION_FUNCTIONS
    from transformers.models.inkling2_loop.modeling_inkling2_loop import (
        eager_attention_forward,
        repeat_kv,
    )

    def attention(
        module,
        query,
        key,
        value,
        attention_mask,
        scaling,
        dropout=0.0,
        position_bias=None,
        sinks=None,
        **kwargs,
    ):
        if sinks is None:
            # Block residual and loop controllers share the dispatch table.
            return eager_attention_forward(
                module,
                query,
                key,
                value,
                attention_mask,
                scaling,
                dropout,
                position_bias,
                **kwargs,
            )
        # A zero key/value row with an additive sink logit contributes only
        # to the softmax denominator. Round up the key stride for CUDA SDPA.
        extra = 1 + (-(key.size(-2) + 1) % 8)
        additive = (
            position_bias if attention_mask is None else position_bias + attention_mask
        )
        padding = sinks.new_full((*sinks.shape[:-1], extra - 1), -torch.inf)
        bias = torch.cat((additive, sinks, padding), dim=-1)
        key = repeat_kv(F.pad(key, (0, 0, 0, extra)), module.num_key_value_groups)
        value = repeat_kv(F.pad(value, (0, 0, 0, extra)), module.num_key_value_groups)
        with sdpa_kernel(SDPBackend.EFFICIENT_ATTENTION):
            output = F.scaled_dot_product_attention(
                query,
                key,
                value,
                attn_mask=bias,
                dropout_p=dropout,
                scale=scaling,
            )
        return output.transpose(1, 2).contiguous(), None

    backend = "antfly_inkling_training"
    ALL_ATTENTION_FUNCTIONS.register(backend, attention)
    ALL_MASK_ATTENTION_FUNCTIONS.register(backend, eager_mask)
    model.config.text_config._attn_implementation = backend


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("lora", "qlora"))
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--sequence-length", type=int, default=1024)
    parser.add_argument("--steps", type=int, default=5)
    parser.add_argument(
        "--expert-chunk",
        type=int,
        default=32,
        help="packed experts decoded per GEMM group",
    )
    parser.add_argument(
        "--gradient-checkpointing", action=argparse.BooleanOptionalAction, default=True
    )
    parser.add_argument(
        "--attention",
        choices=("eager", "efficient"),
        help="defaults to efficient for QLoRA and eager for BF16 LoRA",
    )
    parser.add_argument(
        "--dataset",
        type=Path,
        help="JSONL chat conversations with a final assistant reply",
    )
    parser.add_argument(
        "--eval-dataset",
        type=Path,
        help="measure held-out final assistant replies before and after training",
    )
    parser.add_argument("--rank", type=int, default=8)
    parser.add_argument("--gradient-accumulation-steps", type=int, default=1)
    parser.add_argument("--learning-rate", type=float, default=2e-4)
    parser.add_argument("--seed", type=int, default=3407)
    parser.add_argument(
        "--deterministic",
        action="store_true",
        help="require deterministic PyTorch kernels",
    )
    parser.add_argument(
        "--checkpoint-every-steps",
        type=int,
        default=0,
        help="save optimizer checkpoints at this interval and at the final step; zero disables saves",
    )
    parser.add_argument(
        "--resume-checkpoint",
        type=Path,
        help="resume in a fresh output directory up to --steps",
    )
    args = parser.parse_args()
    if args.steps < 2:
        parser.error("At least two steps are required")
    if not 1 <= args.expert_chunk <= 128:
        parser.error("--expert-chunk must be between 1 and 128")
    if min(args.sequence_length - 1, args.rank, args.gradient_accumulation_steps) < 1:
        parser.error(
            "Sequence length must exceed one, and rank and accumulation must be positive"
        )
    if not math.isfinite(args.learning_rate) or args.learning_rate <= 0:
        parser.error("The learning rate must be finite and positive")
    if not 0 <= args.seed < 2**63 or args.checkpoint_every_steps < 0:
        parser.error("Seed and checkpoint interval must be nonnegative")
    if args.attention is None:
        args.attention = "efficient" if args.mode == "qlora" else "eager"
    if args.deterministic:
        os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    from peft import LoraConfig, PeftModel, get_peft_model
    import torch
    from transformers import AutoModelForMultimodalLM, AutoTokenizer

    torch.manual_seed(args.seed)
    torch.set_num_threads(8)
    if args.deterministic:
        torch.use_deterministic_algorithms(True)
    if not torch.cuda.is_bf16_supported():
        raise RuntimeError("A BF16-capable CUDA device is required")
    packages = {name: version(name) for name in ("torch", "transformers", "peft")}
    checkpoint = str(args.checkpoint.resolve())
    tokenizer = AutoTokenizer.from_pretrained(checkpoint, local_files_only=True)
    examples = training_examples(tokenizer, args.dataset, args.sequence_length)
    evaluation = (
        training_examples(tokenizer, args.eval_dataset, args.sequence_length)
        if args.eval_dataset
        else []
    )
    stop_ids = set(
        tokenizer.convert_tokens_to_ids(
            ["<|end_message|>", "<|content_model_end_sampling|>"]
        )
    )
    run_identity = None
    if args.checkpoint_every_steps or args.resume_checkpoint:
        run_identity = training_checkpoint.identity(
            args, examples, evaluation, packages, torch
        )
    resume = (
        training_checkpoint.read(
            torch, args.resume_checkpoint, run_identity, args.steps
        )
        if args.resume_checkpoint
        else None
    )
    args.output.mkdir(parents=True, exist_ok=False)
    kernel = None
    if args.mode == "qlora":
        from packed_experts import (
            TrainingKernels,
            PackedProjection,
            load_packed_inkling,
            use_frozen_depthwise,
        )

        kernel = TrainingKernels.build(args.output)
    torch.cuda.reset_peak_memory_stats()
    started = time.monotonic()
    if args.mode == "lora":
        base = AutoModelForMultimodalLM.from_pretrained(
            checkpoint,
            local_files_only=True,
            device_map={"": 0},
            dtype=torch.bfloat16,
            attn_implementation="eager",
            experts_implementation="grouped_mm",
        )
    else:
        base = load_packed_inkling(
            AutoModelForMultimodalLM, checkpoint, kernel, args.expert_chunk
        )
        use_frozen_depthwise(kernel)
    if args.attention == "efficient":
        use_efficient_attention(base)
    torch.cuda.synchronize()
    load_seconds = time.monotonic() - started
    loaded_peak = torch.cuda.max_memory_allocated()
    loaded_bytes = torch.cuda.memory_allocated()
    if args.mode == "lora":
        formats = Counter(
            str(param.dtype)
            for name, param in base.named_parameters()
            if re.search(r"\.experts\.(gate_up_proj|down_proj)(\.weight)?$", name)
        )
        expected = {"torch.bfloat16": 48}
    else:
        formats = Counter(
            "mxfp8" if module.outer is None else "nvfp4"
            for module in base.modules()
            if isinstance(module, PackedProjection)
        )
        expected = {"nvfp4": 40, "mxfp8": 8}
    if formats != expected:
        raise RuntimeError(
            f"Unexpected expert checkpoint layout in {args.mode}: {formats}"
        )

    targets = sorted(
        name for name, _ in base.named_modules() if re.fullmatch(ATTENTION, name)
    )
    if len(targets) != 96:
        raise RuntimeError(
            f"Expected 96 text attention projections, found {len(targets)}"
        )
    probe = gpu_example(torch, examples[0])
    supervised = examples[0][1]
    base.eval()
    with torch.no_grad():
        before, base_loss = gpu_step(torch, base, *probe)
    eval_before = evaluate(torch, base, evaluation, stop_ids) if evaluation else None
    print(
        json.dumps(
            {
                "phase": "loaded",
                "load_s": load_seconds,
                "expert_formats": formats,
                "base_loss": base_loss.item(),
                "loaded_bytes": loaded_bytes,
            }
        ),
        flush=True,
    )

    config = LoraConfig(
        r=args.rank,
        lora_alpha=args.rank,
        lora_dropout=0.0,
        bias="none",
        target_modules=targets,
    )
    model = get_peft_model(base, config)
    if args.gradient_checkpointing:
        model.gradient_checkpointing_enable(
            gradient_checkpointing_kwargs={"use_reentrant": False}
        )
    trainable = {
        name: param for name, param in model.named_parameters() if param.requires_grad
    }
    if len(trainable) != 2 * len(targets) or any(
        ".lora_" not in name for name in trainable
    ):
        raise RuntimeError(f"Unexpected trainable parameters: {list(trainable)}")
    model.eval()
    with torch.no_grad():
        initial, initial_loss = gpu_step(torch, model, *probe)
    torch.testing.assert_close(before, initial, rtol=0, atol=0)
    model.train()

    optimizer = torch.optim.AdamW(
        trainable.values(), lr=args.learning_rate, weight_decay=0.0
    )
    steps = (
        training_checkpoint.restore(torch, resume, trainable, optimizer)
        if resume is not None
        else []
    )
    del resume
    resumed_after = len(steps)
    if resumed_after:
        print(json.dumps({"phase": "resumed", "step": resumed_after}), flush=True)
    torch.cuda.reset_peak_memory_stats()
    for step in range(resumed_after, args.steps):
        torch.cuda.synchronize()
        started_at = time.time()
        tick = time.monotonic()
        optimizer.zero_grad(set_to_none=True)
        accumulation = args.gradient_accumulation_steps
        microbatches = [
            examples[(step * accumulation + i) % len(examples)]
            for i in range(accumulation)
        ]
        labels = sum(example[1] for example in microbatches)
        losses = []
        for example in microbatches:
            _, loss = gpu_step(torch, model, *gpu_example(torch, example))
            weighted = loss * (example[1] / labels)
            weighted.backward()
            losses.append(weighted.detach())
        norm = torch.nn.utils.clip_grad_norm_(
            trainable.values(), 1.0, error_if_nonfinite=True
        )
        if norm.item() <= 0:
            raise RuntimeError(f"Adapter received no gradient on step {step + 1}")
        optimizer.step()
        torch.cuda.synchronize()
        elapsed = time.monotonic() - tick
        entry = {
            "step": step + 1,
            "loss": torch.stack(losses).sum().item(),
            "grad_norm": norm.item(),
            "seconds": elapsed,
            "started_at": started_at,
            "input_tokens": sum(len(example[0]) for example in microbatches),
            "supervised_tokens": labels,
        }
        steps.append(entry)
        print(json.dumps(entry), flush=True)
        if args.checkpoint_every_steps and (
            (step + 1) % args.checkpoint_every_steps == 0 or step + 1 == args.steps
        ):
            saved = training_checkpoint.save(
                torch,
                args.output / "checkpoints",
                run_identity,
                steps,
                trainable,
                optimizer,
            )
            print(
                json.dumps(
                    {"phase": "checkpoint", "step": step + 1, "path": str(saved)}
                ),
                flush=True,
            )
    training_peak = torch.cuda.max_memory_allocated()
    reserved_peak = torch.cuda.max_memory_reserved()

    model.eval()
    with torch.no_grad():
        trained, final_loss = gpu_step(torch, model, *probe)
    if args.dataset is None and not final_loss.item() < initial_loss.item():
        raise RuntimeError("The adapter did not reduce fixture loss")
    eval_after = evaluate(torch, model, evaluation, stop_ids) if evaluation else None
    with TemporaryDirectory(dir=args.output, prefix=".adapter-") as temporary:
        adapter = Path(temporary) / "adapter"
        model.save_pretrained(adapter)
        base = model.unload()
        base.eval()
        with torch.no_grad():
            restored_base, _ = gpu_step(torch, base, *probe)
        torch.testing.assert_close(before, restored_base, rtol=0, atol=0)
        reloaded = PeftModel.from_pretrained(base, adapter).eval()
        with torch.no_grad():
            restored, _ = gpu_step(torch, reloaded, *probe)
        torch.testing.assert_close(trained, restored, rtol=0, atol=0)
        if evaluation and evaluate(torch, reloaded, evaluation, stop_ids) != eval_after:
            raise RuntimeError(
                "Reloaded adapter changed the held-out evaluation metrics"
            )
        adapter.rename(args.output / "adapter")

    warmed = steps[resumed_after + 1 :]
    report = {
        "mode": args.mode,
        "gpu": torch.cuda.get_device_name(),
        "packages": packages,
        "resumed_after_steps": resumed_after,
        "seed": args.seed,
        "sequence_length": args.sequence_length,
        "supervised_tokens": supervised,
        "dataset_examples": len(examples),
        "gradient_accumulation_steps": args.gradient_accumulation_steps,
        "training_sha256": training_checkpoint.examples_sha256(examples),
        "evaluation_sha256": training_checkpoint.examples_sha256(evaluation)
        if evaluation
        else None,
        "rank": config.r,
        "target_modules": len(targets),
        "learning_rate": args.learning_rate,
        "trainable_parameters": sum(param.numel() for param in trainable.values()),
        "expert_formats": dict(formats),
        "expert_chunk": args.expert_chunk if kernel is not None else None,
        "gradient_checkpointing": args.gradient_checkpointing,
        "deterministic": args.deterministic,
        "attention": args.attention,
        "load_s": load_seconds,
        "loaded_bytes": loaded_bytes,
        "load_peak_allocated_bytes": loaded_peak,
        "training_peak_allocated_bytes": training_peak,
        "training_peak_reserved_bytes": reserved_peak,
        "base_loss": initial_loss.item(),
        "final_loss": final_loss.item(),
        "steps": steps,
        "steady_median_step_s": statistics.median(entry["seconds"] for entry in warmed)
        if warmed
        else None,
        "steady_median_input_tps": statistics.median(
            entry["input_tokens"] / entry["seconds"] for entry in warmed
        )
        if warmed
        else None,
        "evaluation": {"before": eval_before, "after": eval_after}
        if evaluation
        else None,
        "adapter_logit_delta_max": (trained.float() - before.float())
        .abs()
        .max()
        .item(),
        "base_restore_exact": True,
        "adapter_reload_exact": True,
    }
    result = (json.dumps(report, indent=2) + "\n").encode("utf-8")
    training_checkpoint.write_atomic(
        args.output / "result.json", lambda output: output.write(result)
    )
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
