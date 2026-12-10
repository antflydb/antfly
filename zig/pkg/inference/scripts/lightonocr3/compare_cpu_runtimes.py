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

"""Measure resident, single-page CPU OCR against the same annotated inputs."""

import argparse
import base64
import json
import os
import time
import urllib.request
from pathlib import Path

from benchmark_llama_memory import score_case
from qualify_cpu import HERE, run_page


def cases_for(root, include_held_out_book=False):
    pages = {
        p["page_info"]["image_path"]: p
        for p in json.loads((root / "OmniDocBench.json").read_text())
    }

    def book(name, filename, required):
        regions = sorted(
            (r for r in pages[filename]["layout_dets"] if not r["ignore"]),
            key=lambda r: r.get("order") or 0,
        )
        return {
            "name": name,
            "image": str(root / "images" / filename),
            "expected": " ".join(r["text"] for r in regions),
            "required": required,
            "max_new_tokens": 1024,
        }

    prose = book(
        "prose",
        "book_en_搬书匠-3289-The Successful Software Manager-2019-英文版_page_241.png",
        ["Summary", "architects"],
    )
    corpus = json.loads((HERE / "corpus/cases.json").read_text())["cases"]
    receipt = next(c for c in corpus if c["name"] == "receipt")
    cases = [prose, {**receipt, "image": str(HERE / "corpus" / receipt["image"])}]
    if include_held_out_book:
        cases.append(
            book(
                "held-out-book",
                "book_en_[搬书匠#375][High Performance MySQL 3rd Edition].2012.英文版_page_153.png",
                [],
            )
        )
    return cases


def llama_reader(server):
    def read(case):
        image = Path(case["image"]).read_bytes()
        url = "data:image/png;base64," + base64.b64encode(image).decode()
        body = {
            "model": "lighton",
            "messages": [
                {
                    "role": "user",
                    "content": [{"type": "image_url", "image_url": {"url": url}}],
                }
            ],
            "temperature": 0,
            "cache_prompt": False,
            "stream": True,
            "stream_options": {"include_usage": True},
            "max_tokens": case["max_new_tokens"],
            "chat_template_kwargs": {"enable_thinking": False},
        }
        request = urllib.request.Request(
            server.rstrip("/") + "/v1/chat/completions",
            json.dumps(body).encode(),
            {"Content-Type": "application/json"},
        )
        parts = []
        first_text = last_text = None
        finish = stats = None
        start = time.perf_counter()
        with urllib.request.urlopen(request, timeout=900) as response:
            for line in response:
                if not line.startswith(b"data: "):
                    continue
                payload = line[6:].strip()
                if payload == b"[DONE]":
                    break
                event = json.loads(payload)
                if event.get("timings"):
                    stats = event["timings"]
                for choice in event.get("choices", []):
                    if content := choice.get("delta", {}).get("content"):
                        last_text = time.perf_counter()
                        if first_text is None:
                            first_text = last_text
                        parts.append(content)
                    if choice.get("finish_reason"):
                        finish = choice["finish_reason"]
        seconds = time.perf_counter() - start
        if stats is None or finish is None:
            raise RuntimeError(
                "llama.cpp stream ended without timings or finish reason"
            )
        if stats["cache_n"] != 0:
            raise RuntimeError("llama.cpp reused prompt tokens")
        return {
            "seconds": seconds,
            "prompt_n": stats["prompt_n"],
            "n": stats["predicted_n"],
            "cache_n": stats["cache_n"],
            "prompt_seconds": stats["prompt_ms"] / 1000,
            "decode_seconds": stats["predicted_ms"] / 1000,
            "first_text_seconds": first_text - start
            if first_text is not None
            else None,
            "client_stream_seconds": (
                last_text - first_text if first_text is not None else None
            ),
            "content_events": len(parts),
            "text": "".join(parts),
            "finish": finish,
        }

    return read


def dense_reader(args):
    from PIL import Image
    from transformers import AutoProcessor

    processor = AutoProcessor.from_pretrained(args.model, local_files_only=True)
    if args.backend == "transformers":
        import torch
        from transformers import Qwen3_5ForConditionalGeneration

        torch.set_num_threads(args.threads)
        torch.set_num_interop_threads(1)
        model = Qwen3_5ForConditionalGeneration.from_pretrained(
            args.model,
            dtype=torch.bfloat16,
            attn_implementation="sdpa",
            local_files_only=True,
        ).eval()
        if {p.device.type for p in model.parameters()} != {"cpu"}:
            raise RuntimeError("Transformers model is not CPU resident")
    else:
        from vllm import LLM, SamplingParams
        from vllm.platforms import current_platform

        if not current_platform.is_cpu():
            raise RuntimeError("Install the vLLM CPU backend")
        model = LLM(
            model=str(args.model),
            dtype="bfloat16",
            max_model_len=8192,
            max_num_seqs=1,
            max_num_batched_tokens=4096,
            enforce_eager=True,
            # With both caches disabled vLLM assigns each image a request-unique ID.
            enable_prefix_caching=False,
            mm_processor_cache_gb=0,
            limit_mm_per_prompt={"image": 1},
            disable_log_stats=False,
        )

    class FirstTokenClock:
        first = None
        calls = 0

        def put(self, _):
            self.calls += 1
            # generate streams the prompt IDs before the first output ID.
            if self.calls == 2:
                self.first = time.perf_counter()

        def end(self):
            pass

    def read(case):
        with Image.open(case["image"]) as source:
            image = source.convert("RGB")
        messages = [{"role": "user", "content": [{"type": "image", "image": image}]}]
        prompt = processor.apply_chat_template(
            messages, tokenize=False, add_generation_prompt=True, enable_thinking=False
        )
        cap = case["max_new_tokens"]
        start = time.perf_counter()
        if args.backend == "vllm":
            result = model.generate(
                [{"prompt": prompt, "multi_modal_data": {"image": image}}],
                SamplingParams(temperature=0, max_tokens=cap),
                use_tqdm=False,
            )[0]
            seconds = time.perf_counter() - start
            out = result.outputs[0]
            return {
                "seconds": seconds,
                "prompt_n": len(result.prompt_token_ids),
                "n": len(out.token_ids),
                "decode_seconds": result.metrics.last_token_ts
                - result.metrics.first_token_ts
                if result.metrics
                else None,
                "text": out.text,
                "finish": out.finish_reason,
            }
        inputs = processor(text=[prompt], images=[image], return_tensors="pt")
        inputs = {
            k: v.to(torch.bfloat16) if v.is_floating_point() else v
            for k, v in inputs.items()
        }
        clock = FirstTokenClock()
        with torch.inference_mode():
            tokens = model.generate(
                **inputs,
                max_new_tokens=cap,
                do_sample=False,
                use_cache=True,
                streamer=clock,
            )
        end = time.perf_counter()
        prompt_n = inputs["input_ids"].shape[1]
        ids = tokens[0, prompt_n:].tolist()
        eos = model.generation_config.eos_token_id
        return {
            "seconds": end - start,
            "prompt_n": prompt_n,
            "n": len(ids),
            "first_token_seconds": clock.first - start,
            "decode_seconds": end - clock.first,
            "text": processor.decode(ids, skip_special_tokens=True),
            "finish": "stop"
            if ids[-1] in (eos if isinstance(eos, list) else [eos])
            else "length",
        }

    return read


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--backend", required=True, choices=("native", "llama", "transformers", "vllm")
    )
    parser.add_argument("--omnidocbench", required=True, type=Path)
    parser.add_argument(
        "--include-held-out-book",
        action="store_true",
        help="Also transcribe the 307-word English book page with SQL code.",
    )
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--model", type=Path)
    parser.add_argument("--reader", type=Path)
    parser.add_argument("--server", help="local CPU-only llama-server URL")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument(
        "--first-token",
        action="store_true",
        help="Time a one-token request with normal page preprocessing",
    )
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=2)
    args = parser.parse_args()
    if args.iterations < 1 or args.warmups < 0 or args.threads < 1:
        parser.error("iterations and threads must be positive and warmups nonnegative")
    if args.backend == "llama" and not args.server:
        parser.error("llama requires --server")
    if args.backend != "llama" and not args.model:
        parser.error("a local --model is required")
    if args.backend == "native" and not args.reader:
        parser.error("native requires --reader")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    os.environ.update(
        CUDA_VISIBLE_DEVICES="", ANTFLY_INFERENCE_CPU_THREADS=str(args.threads)
    )
    if args.backend == "vllm":
        cpus = sorted(os.sched_getaffinity(0))
        if len(cpus) < args.threads:
            parser.error("CPU affinity contains fewer cores than --threads")
        os.environ.setdefault(
            "VLLM_CPU_OMP_THREADS_BIND", ",".join(map(str, cpus[: args.threads]))
        )
    cases = cases_for(args.omnidocbench, args.include_held_out_book)
    if args.backend != "native":
        read = (
            llama_reader(args.server) if args.backend == "llama" else dense_reader(args)
        )
    for case in cases:
        suffix = "-first-token" if args.first_token else ""
        path = args.output_dir / f"{args.backend}-{case['name']}{suffix}.json"
        if args.first_token:
            case = {**case, "max_new_tokens": 1}
        if args.backend == "native":
            result = run_page(
                args.reader.resolve(),
                args.model.resolve(),
                Path(case["image"]),
                case,
                args.warmups,
                args.iterations,
                2400,
                path.with_suffix(".log"),
                first_token=args.first_token,
            )
        else:
            result = []
            for i in range(args.warmups + args.iterations):
                start = time.perf_counter()
                row = read(case)
                if args.first_token:
                    row["wall_seconds"] = time.perf_counter() - start
                    if row["n"] != 1:
                        raise ValueError(f"Expected one token for {case['name']}")
                else:
                    score_case(row, case)
                result.append({**row, "warmup": i < args.warmups})
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
