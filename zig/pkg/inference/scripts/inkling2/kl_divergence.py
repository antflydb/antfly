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

"""KL divergence and perplexity between teacher-forced logits dumps.

Reads files written by `antfly-inference-inkling2-logits` (`INK2LGT1`: per
chunk, the full-vocabulary logits after each of the first context-1 tokens)
or `antfly-inference-gemma4-logits` (`G4LOGIT1`: the same from a first row
on, by default llama.cpp's second half) and compares a base against a test
the way llama.cpp's `llama-perplexity --kl-divergence` does, but with exact
full-vocabulary log-probabilities in float64:

  compare BASE TEST            KL(base || test), same top token, perplexities
  llama BASE LLAMA.kld         base against a llama.cpp base-logits file
                               (its uint16 log-probabilities of the second half)
  write-llama BASE OUT.kld     the base as a llama.cpp base-logits file, for
                               `llama-perplexity --kl-divergence`
  vllm BASE VLLM.npz           base against vLLM prompt_logprobs (top-k)
  vllm-llama LLAMA.kld VLLM.npz  a llama.cpp base-logits file against vLLM
  llama-base LLAMA.kld TEST    a llama.cpp base-logits file (for example a
                               BF16 GGUF's) as the base against a dump
  tokens LLAMA.kld OUT.i32     llama.cpp's token ids (BOS at each chunk's
                               start included) as little-endian i32, the
                               input of antfly-inference-gemma4-logits

Two position sets are reported: "half" (positions context/2 .. context-2 of
each chunk, predicting the second half; llama.cpp's set, 255 a chunk at 512)
and "all" (every position, context-1 a chunk).

Run with -I: it only reads numbers from the files it is given.
"""

import argparse
import json
import struct
import sys

import numpy as np

MAGIC = b"INK2LGT1"
MAGIC_G4 = b"G4LOGIT1"


class Dump:
    def __init__(self, path):
        with open(path, "rb") as f:
            head = f.read(28)
        if head[:8] == MAGIC:
            header = 24
            self.first_row = 0
        elif head[:8] == MAGIC_G4:
            header = 28
            (self.first_row,) = struct.unpack("<I", head[24:28])
        else:
            raise SystemExit(f"{path}: not an INK2LGT1 or G4LOGIT1 file")
        self.context, self.vocab, self.chunks, self.rows = struct.unpack(
            "<4I", head[8:24]
        )
        if self.rows != self.context - 1 - self.first_row:
            raise SystemExit(f"{path}: bad header")
        n_tokens = self.chunks * self.context
        self.tokens = np.fromfile(path, dtype="<i4", count=n_tokens, offset=header)
        offset = header + 4 * n_tokens
        self.logits = np.memmap(
            path,
            dtype="<f4",
            mode="r",
            offset=offset,
            shape=(self.chunks, self.rows, self.vocab),
        )

    def chunk_tokens(self, c):
        return self.tokens[c * self.context : (c + 1) * self.context]

    def positions(self, start, end):
        """Logits of chunk positions [start, end) as a row slice."""
        if start < self.first_row or end > self.context - 1:
            raise SystemExit("dump does not hold those positions")
        return slice(start - self.first_row, end - self.first_row)


def log_softmax(x):
    x = np.asarray(x, dtype=np.float64)
    m = x.max(axis=-1, keepdims=True)
    return x - (m + np.log(np.exp(x - m).sum(axis=-1, keepdims=True)))


def summary(kl, kl16, same, nll_base, nll_test, p_diff):
    n = len(kl)
    out = {
        "positions": int(n),
        "kl_mean": float(kl.mean()),
        "kl_mean_unc": float(kl.std(ddof=1) / np.sqrt(n)) if n > 1 else 0.0,
        "kl_median": float(np.median(kl)),
        "kl_p99": float(np.percentile(kl, 99)),
        "kl_p999": float(np.percentile(kl, 99.9)),
        "kl_max": float(kl.max()),
        "kl_mean_llama_cutoff": float(kl16.mean()),
        "same_top": float(same.mean()),
        "ppl_base": float(np.exp(nll_base.mean())),
        "ppl_test": float(np.exp(nll_test.mean())),
        "rms_dp": float(np.sqrt((p_diff**2).mean())),
    }
    return out


def report(rows, context, label):
    rows = {k: np.concatenate(v) for k, v in rows.items()}
    half = rows["pos"] >= context // 2
    result = {"label": label, "half": None, "all": None}
    for name, mask in (("half", half), ("all", np.ones_like(half))):
        result[name] = summary(
            *(
                rows[k][mask]
                for k in ("kl", "kl16", "same", "nll_base", "nll_test", "p_diff")
            )
        )
    return result


def new_rows():
    return {
        k: [] for k in ("pos", "kl", "kl16", "same", "nll_base", "nll_test", "p_diff")
    }


def add_rows(rows, positions, lp_base, lp_test, targets, top_base=None, top_test=None):
    p = np.exp(lp_base)
    diff = lp_base - lp_test
    rows["pos"].append(positions)
    rows["kl"].append((p * diff).sum(axis=-1))
    rows["kl16"].append(np.where(lp_base > -16.0, p * diff, 0.0).sum(axis=-1))
    tb = lp_base.argmax(axis=-1) if top_base is None else top_base
    tt = lp_test.argmax(axis=-1) if top_test is None else top_test
    rows["same"].append((tb == tt).astype(np.float64))
    idx = np.arange(len(targets))
    nb = -lp_base[idx, targets]
    nt = -lp_test[idx, targets]
    rows["nll_base"].append(nb)
    rows["nll_test"].append(nt)
    rows["p_diff"].append(np.exp(-nt) - np.exp(-nb))


def compare(base, test, label, block):
    if (base.context, base.vocab) != (test.context, test.vocab):
        raise SystemExit("dumps differ in shape")
    # A shorter dump (a repeat of the first chunks) compares over its chunks.
    chunks = min(base.chunks, test.chunks)
    n = chunks * base.context
    if not np.array_equal(base.tokens[:n], test.tokens[:n]):
        raise SystemExit("dumps were made from different tokens")
    rows = new_rows()
    first = max(base.first_row, test.first_row)
    for c in range(chunks):
        targets_all = base.chunk_tokens(c)[1:]
        for s in range(first, base.context - 1, block):
            e = min(base.context - 1, s + block)
            add_rows(
                rows,
                np.arange(s, e),
                log_softmax(base.logits[c, base.positions(s, e)]),
                log_softmax(test.logits[c, test.positions(s, e)]),
                targets_all[s:e],
            )
    result = report(rows, base.context, label)
    if first > 0:
        result["all"] = None
    return result


def read_llama(path):
    with open(path, "rb") as f:
        if f.read(8) != b"_logits_":
            raise SystemExit(f"{path}: not a llama.cpp logits file")
        n_ctx, n_vocab, n_chunk = struct.unpack("<Iii", f.read(12))
        tokens = np.frombuffer(f.read(4 * n_ctx * n_chunk), dtype="<i4")
        offset = f.tell()
    nv = 2 * ((n_vocab + 1) // 2) + 4
    rows = n_ctx - 1 - n_ctx // 2
    data = np.memmap(
        path, dtype="<u2", mode="r", offset=offset, shape=(n_chunk, rows, nv)
    )
    return n_ctx, n_vocab, n_chunk, tokens, data


def llama_logprobs(data_rows, n_vocab):
    head = np.ascontiguousarray(data_rows[:, :4]).view("<f4")
    scale = head[:, 0:1].astype(np.float64)
    minimum = head[:, 1:2].astype(np.float64)
    return scale * data_rows[:, 4 : 4 + n_vocab].astype(np.float64) + minimum


def compare_llama(base, path, label):
    n_ctx, n_vocab, n_chunk, tokens, data = read_llama(path)
    if n_ctx != base.context or n_vocab != base.vocab:
        raise SystemExit("llama.cpp file differs in context or vocabulary")
    chunks = min(n_chunk, base.chunks)
    mismatched = int((tokens[: chunks * n_ctx] != base.tokens[: chunks * n_ctx]).sum())
    rows = new_rows()
    first = n_ctx // 2
    for c in range(chunks):
        lp_base = log_softmax(base.logits[c, base.positions(first, n_ctx - 1)])
        lp_test = llama_logprobs(data[c], n_vocab)
        add_rows(
            rows,
            np.arange(first, n_ctx - 1),
            lp_base,
            lp_test,
            base.chunk_tokens(c)[first + 1 :],
        )
    result = report(rows, n_ctx, label)
    result["all"] = None
    result["token_mismatches"] = mismatched
    return result


def compare_llama_base(path, test, label):
    """A llama.cpp base-logits file as the base, a dump as the test."""
    n_ctx, n_vocab, n_chunk, tokens, data = read_llama(path)
    if n_ctx != test.context or n_vocab != test.vocab:
        raise SystemExit("llama.cpp file differs in context or vocabulary")
    chunks = min(n_chunk, test.chunks)
    if not np.array_equal(tokens[: chunks * n_ctx], test.tokens[: chunks * n_ctx]):
        raise SystemExit("the dump was made from different tokens")
    rows = new_rows()
    first = n_ctx // 2
    for c in range(chunks):
        add_rows(
            rows,
            np.arange(first, n_ctx - 1),
            llama_logprobs(data[c], n_vocab),
            log_softmax(test.logits[c, test.positions(first, n_ctx - 1)]),
            test.chunk_tokens(c)[first + 1 :],
        )
    result = report(rows, n_ctx, label)
    result["all"] = None
    return result


def write_tokens(path, out):
    _, _, _, tokens, _ = read_llama(path)
    tokens.astype("<i4").tofile(out)
    return {"wrote": out, "tokens": int(len(tokens))}


def write_llama(base, path):
    nv = 2 * ((base.vocab + 1) // 2) + 4
    first = base.context // 2
    with open(path, "wb") as f:
        f.write(b"_logits_")
        f.write(struct.pack("<Iii", base.context, base.vocab, base.chunks))
        f.write(base.tokens.astype("<i4").tobytes())
        for c in range(base.chunks):
            x = np.asarray(
                base.logits[c, base.positions(first, base.context - 1)],
                dtype=np.float32,
            )
            out = np.zeros((x.shape[0], nv), dtype="<u2")
            # llama.cpp's log_softmax (tools/perplexity/perplexity.cpp), in f32.
            mx = x.max(axis=1)
            mn = np.maximum(x.min(axis=1), mx - np.float32(16))
            lse = np.log(
                np.exp((x - mx[:, None]).astype(np.float32))
                .astype(np.float64)
                .sum(axis=1)
            ).astype(np.float32)
            min_lp = (mn - mx - lse).astype(np.float32)
            scale = ((mx - mn) / np.float32(65535)).astype(np.float32)
            head = np.stack([scale, min_lp], axis=1).astype("<f4").view("<u2")
            out[:, :4] = head
            inv = (np.float32(1) / scale).astype(np.float32)
            q = np.rint(inv[:, None] * (x - mn[:, None])).astype(np.int64)
            q = np.where(x > mn[:, None], q, 0)
            out[:, 4 : 4 + base.vocab] = np.clip(q, 0, 65535).astype("<u2")
            f.write(out.tobytes())


def compare_vllm(base, path, label):
    z = np.load(path)
    ids, lps, actual = z["topk_ids"], z["topk_logprobs"], z["actual_logprobs"]
    k = ids.shape[-1]
    chunks = min(base.chunks, ids.shape[0])
    if not np.array_equal(
        z["tokens"][:chunks], base.tokens.reshape(base.chunks, base.context)[:chunks]
    ):
        raise SystemExit("vLLM ran different tokens")
    pos, same, nll_ref, nll_ours, kl_lb, dlp = [], [], [], [], [], []
    for c in range(chunks):
        lp = log_softmax(base.logits[c])
        targets = base.chunk_tokens(c)[1:]
        idx = np.arange(base.rows)
        pos.append(idx)
        same.append((lp.argmax(axis=1) == ids[c, :, 0]).astype(np.float64))
        nll_ref.append(-actual[c].astype(np.float64))
        nll_ours.append(-lp[idx, targets])
        # KL(vLLM || ours) over vLLM's top k plus one lumped remainder: a
        # lower bound of the full divergence (log-sum inequality).
        p = np.exp(lps[c].astype(np.float64))
        q_lp = np.take_along_axis(lp, ids[c].astype(np.int64), axis=1)
        q = np.exp(q_lp)
        p_rest = np.clip(1 - p.sum(axis=1), 1e-300, None)
        q_rest = np.clip(1 - q.sum(axis=1), 1e-300, None)
        kl_lb.append(
            (p * (lps[c] - q_lp)).sum(axis=1) + p_rest * np.log(p_rest / q_rest)
        )
        dlp.append(np.abs(q_lp - lps[c]).max(axis=1))
    pos, same, nll_ref, nll_ours, kl_lb, dlp = map(
        np.concatenate, (pos, same, nll_ref, nll_ours, kl_lb, dlp)
    )
    result = {"label": label, "k": int(k)}
    for name, mask in (
        ("half", pos >= base.context // 2),
        ("all", np.ones_like(pos, dtype=bool)),
    ):
        result[name] = {
            "positions": int(mask.sum()),
            "same_top": float(same[mask].mean()),
            "ppl_vllm": float(np.exp(nll_ref[mask].mean())),
            "ppl_ours": float(np.exp(nll_ours[mask].mean())),
            "kl_topk_lower_bound_mean": float(kl_lb[mask].mean()),
            "kl_topk_lower_bound_p99": float(np.percentile(kl_lb[mask], 99)),
            "max_abs_dlogprob_topk_median": float(np.median(dlp[mask])),
            "max_abs_dlogprob_topk_p99": float(np.percentile(dlp[mask], 99)),
        }
    return result


def compare_vllm_llama(llama_path, vllm_path, label):
    """vLLM's top k against a llama.cpp base-logits file, second half only."""
    n_ctx, n_vocab, n_chunk, tokens, data = read_llama(llama_path)
    z = np.load(vllm_path)
    ids, lps, actual = z["topk_ids"], z["topk_logprobs"], z["actual_logprobs"]
    chunks = min(n_chunk, ids.shape[0])
    if not np.array_equal(
        z["tokens"][:chunks], tokens.reshape(n_chunk, n_ctx)[:chunks]
    ):
        raise SystemExit("vLLM ran different tokens")
    first = n_ctx // 2
    same, nll_ref, nll_test, kl_lb = [], [], [], []
    for c in range(chunks):
        lp = llama_logprobs(data[c], n_vocab)
        rows = slice(first, n_ctx - 1)
        targets = tokens[c * n_ctx + first + 1 : (c + 1) * n_ctx]
        top_ids = ids[c, rows].astype(np.int64)
        top_lp = lps[c, rows].astype(np.float64)
        same.append((lp.argmax(axis=1) == top_ids[:, 0]).astype(np.float64))
        nll_ref.append(-actual[c, rows].astype(np.float64))
        nll_test.append(-lp[np.arange(len(targets)), targets])
        p = np.exp(top_lp)
        q_lp = np.take_along_axis(lp, top_ids, axis=1)
        p_rest = np.clip(1 - p.sum(axis=1), 1e-300, None)
        q_rest = np.clip(1 - np.exp(q_lp).sum(axis=1), 1e-300, None)
        kl_lb.append(
            (p * (top_lp - q_lp)).sum(axis=1) + p_rest * np.log(p_rest / q_rest)
        )
    same, nll_ref, nll_test, kl_lb = map(
        np.concatenate, (same, nll_ref, nll_test, kl_lb)
    )
    return {
        "label": label,
        "k": int(ids.shape[-1]),
        "half": {
            "positions": int(len(same)),
            "same_top": float(same.mean()),
            "ppl_vllm": float(np.exp(nll_ref.mean())),
            "ppl_llama": float(np.exp(nll_test.mean())),
            "kl_topk_lower_bound_mean": float(kl_lb.mean()),
            "kl_topk_lower_bound_p99": float(np.percentile(kl_lb, 99)),
        },
    }


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "mode",
        choices=[
            "compare",
            "llama",
            "write-llama",
            "vllm",
            "vllm-llama",
            "llama-base",
            "tokens",
        ],
    )
    parser.add_argument("base")
    parser.add_argument("other")
    parser.add_argument("--label", default="")
    parser.add_argument("--block", type=int, default=64)
    args = parser.parse_args()
    if args.mode == "vllm-llama":
        json.dump(
            compare_vllm_llama(args.base, args.other, args.label), sys.stdout, indent=1
        )
        print()
        return
    if args.mode == "tokens":
        json.dump(write_tokens(args.base, args.other), sys.stdout, indent=1)
        print()
        return
    if args.mode == "llama-base":
        json.dump(
            compare_llama_base(args.base, Dump(args.other), args.label),
            sys.stdout,
            indent=1,
        )
        print()
        return
    base = Dump(args.base)
    if args.mode == "compare":
        result = compare(base, Dump(args.other), args.label, args.block)
    elif args.mode == "llama":
        result = compare_llama(base, args.other, args.label)
    elif args.mode == "vllm":
        result = compare_vllm(base, args.other, args.label)
    else:
        write_llama(base, args.other)
        result = {"label": args.label, "wrote": args.other}
    json.dump(result, sys.stdout, indent=1)
    print()


if __name__ == "__main__":
    main()
