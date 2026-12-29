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

"""PyTorch reference for an `antfly-inference-dev embedding_gemma2 embed --dump`
cohort: the same token ids and mask through the Hugging Face model, masked
mean, truncation and L2, timed warm with synchronized readback. Prints the
median forward time, peak device memory and each dumped arm's lowest cosine
against the reference."""

import argparse, json, resource, statistics, sys, time
import torch
from transformers import AutoModel

p = argparse.ArgumentParser()
p.add_argument("model")
p.add_argument("dumps", nargs="+", help="<prefix>.<arm>.json files of one cohort")
p.add_argument("--device", default="cuda")
p.add_argument("--dtype", default="bfloat16")
p.add_argument("--reps", type=int, default=10)
p.add_argument("--warmup", type=int, default=3)
a = p.parse_args()
dtype = getattr(torch, a.dtype)
first = json.load(open(a.dumps[0]))
batch, seq = first["batch"], first["sequence"]
dims = len(first["vectors"][0])
ids = torch.tensor(first["ids"], dtype=torch.long).view(batch, seq).to(a.device)
mask = torch.tensor(first["mask"], dtype=torch.long).view(batch, seq).to(a.device)
model = (
    AutoModel.from_pretrained(a.model, dtype=dtype, local_files_only=True)
    .eval()
    .to(a.device)
)


def sync():
    if a.device == "cuda":
        torch.cuda.synchronize()
    elif a.device == "mps":
        torch.mps.synchronize()


times = []
with torch.inference_mode():
    if a.device == "cuda":
        torch.cuda.reset_peak_memory_stats()
    for i in range(a.warmup + a.reps):
        sync()
        t0 = time.perf_counter()
        hidden = model(input_ids=ids, attention_mask=mask).last_hidden_state
        m = mask.unsqueeze(-1).to(hidden.dtype)
        pooled = ((hidden * m).sum(1) / m.sum(1)).float()[:, :dims]
        vectors = torch.nn.functional.normalize(pooled, dim=-1).cpu()
        t1 = time.perf_counter()
        if i >= a.warmup:
            times.append((t1 - t0) * 1e3)
peak = (
    torch.cuda.max_memory_allocated() / 2**20
    if a.device == "cuda"
    else (
        torch.mps.driver_allocated_memory() / 2**20
        if a.device == "mps"
        else float("nan")
    )
)
print(
    f"reference {a.device} {a.dtype} batch={batch} seq={seq} median_ms={statistics.median(times):.3f} min_ms={min(times):.3f} peak_alloc_mib={peak:.0f} (cuda: peak allocated; mps: driver allocated after the runs)"
)
rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (
    2**20 if sys.platform == "darwin" else 2**10
)
print(f"  process peak_rss_mib={rss:.0f}")
for path in a.dumps:
    rows = torch.tensor(json.load(open(path))["vectors"])
    cos = torch.nn.functional.cosine_similarity(rows, vectors, dim=-1)
    print(
        f"  {path}: min_cosine={cos.min().item():.6f} mean_cosine={cos.mean().item():.6f}"
    )
