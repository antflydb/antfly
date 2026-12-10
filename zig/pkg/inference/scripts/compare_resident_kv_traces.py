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

"""Score single-step cache candidates on exact, disjoint native decode queries.

Requires NumPy. Study traces come from qualify-resident-decode. The evaluator
keeps the original causal mask, each model's protected rows, and Inkling's
relative logits and zero-valued attention sink. Output error is pre-gate.
"""

import argparse
import json
from pathlib import Path

import numpy as np


class Trace:
    def __init__(self, path, phase, slot, qwen):
        self.qwen = qwen
        self.groups, self.heads, self.dim = (8, 2, 256) if qwen else (3, 8, 128)
        width = self.groups * self.heads

        def load(name, shape, dtype):
            return np.memmap(
                path / f"{phase}-{slot}-{name}.bin", mode="r", dtype=dtype
            ).reshape(-1, *shape)

        self.q = load("q", (width, self.dim), "<f4" if qwen else "<u2")
        dtype = "<f2" if qwen else "<u2"
        self.k = load("k", (self.heads, self.dim), dtype)
        self.v = load("v", (self.heads, self.dim), dtype)
        planes = [self.q, self.k, self.v]
        if not qwen:
            self.rel = load("rel", (width, 1024), dtype)
            self.sink = load("sink", (width,), dtype)
            planes.extend((self.rel, self.sink))
        if len({len(plane) for plane in planes}) != 1:
            raise ValueError(f"inconsistent trace lengths in {phase}, visit {slot}")

    def floats(self, values):
        if self.qwen:
            return np.asarray(values, dtype=np.float32)
        return (values.astype(np.uint32) << 16).view(np.float32)

    def probability(self, head, positions, keys):
        """Exact chronological attention probabilities, including the sink denominator."""
        groups = slice(head * self.groups, (head + 1) * self.groups)
        q = self.floats(self.q[positions, groups])
        logits = (q @ keys.T) / np.sqrt(np.float32(self.dim))
        rows = np.arange(len(keys))
        distance = positions[:, None] - rows
        if not self.qwen:
            rel = self.floats(self.rel[positions, groups])
            logits += (
                np.take_along_axis(rel, np.clip(distance, 0, 1023)[:, None, :], axis=2)
                * ((distance >= 0) & (distance < 1024))[:, None, :]
            )
        logits = np.where(distance[:, None, :] >= 0, logits, -np.inf)
        maximum = logits.max(-1, keepdims=True)
        sink = (
            -np.inf
            if self.qwen
            else self.floats(self.sink[positions, groups])[..., None]
        )
        maximum = np.maximum(maximum, sink)
        mass = np.exp(logits - maximum)
        return mass / (mass.sum(-1, keepdims=True) + np.exp(sink - maximum))


def rotate(x, cos, sin):
    """Qwen4's partial RoPE rotates two 32-channel halves of the D256 head."""
    y = x.copy()
    a, b = x[..., :32], x[..., 32:64]
    y[..., :32], y[..., 32:64] = a * cos - b * sin, a * sin + b * cos
    return y


def expected_scores(trace, head, cut, keys, values):
    start = 4
    group = slice(head * trace.groups, (head + 1) * trace.groups)
    q = trace.floats(trace.q[start:cut, group])
    if trace.qwen:
        freq = np.power(1e7, -np.arange(32) * 2 / 64)
        phase = np.arange(start, cut)[:, None, None] * freq
        q = rotate(q, np.cos(phase), -np.sin(phase))
        future = np.arange(cut, cut + 512)[:, None] * freq
        q = rotate(q, np.cos(future).mean(0), np.sin(future).mean(0))
    # Form the full query covariance. Applying the mean future rotation to
    # samples above gives the same covariance transform as R @ cov @ R.T.
    q = q.transpose(1, 0, 2)
    mean = q.mean(1)
    centered = q - mean[:, None, :]
    cov = (centered.transpose(0, 2, 1) @ centered) / q.shape[1]
    k = keys[start:cut]
    logits = mean @ k.T / np.sqrt(trace.dim) + ((k @ cov) * k).sum(-1) / (2 * trace.dim)
    prob = np.exp(logits - logits.max(1, keepdims=True))
    score = (prob / prob.sum(1, keepdims=True)).mean(0) * np.linalg.norm(
        values[start:cut], axis=1
    )
    return np.pad(score, (start, 0))


def top(scores, count):
    return np.sort(np.argsort(-scores, kind="stable")[:count])


def segments(boundaries, start, end):
    edges = [start]
    for b in sorted(set(boundaries)):
        if b >= edges[-1] + 32 and b <= end - 32:
            edges.append(int(b))
    return np.split(np.arange(end - start), np.array(edges[1:], dtype=int) - start)


def allocate(weights, limits, budget):
    """Capacity-constrained largest remainder; give nonempty segments one row first."""
    nonempty = np.flatnonzero(limits)
    if budget < 0 or budget > limits.sum():
        raise ValueError("infeasible segment budget")
    if len(nonempty) > budget:
        selected = nonempty[top(weights[nonempty], budget)]
        return np.bincount(selected, minlength=len(limits))
    if budget == 0:
        return np.zeros_like(limits)
    w = np.where(limits > 0, weights, 0)
    if not w.any():
        w = (limits > 0).astype(float)
    quota = w / w.sum() * budget
    minimum = (limits > 0).astype(int)
    count = np.clip(np.floor(quota).astype(int), minimum, limits)
    while count.sum() < budget:
        count[np.argmax(np.where(count < limits, quota - count, -np.inf))] += 1
    while count.sum() > budget:
        count[np.argmax(np.where(count > minimum, count - quota, -np.inf))] -= 1
    return count


def fit_matching(attn, values, ids, pivotal):
    # Relative mass least squares in nonnegative multiplicities. Pivotal
    # multiplicity is one. Ridge regularization anchors non-pivotal values
    # to their stored values in the underdetermined value fit.
    a = attn.astype(np.float64)
    a /= np.maximum(a.sum(1, keepdims=True), 1e-30)
    old = values.astype(np.float64)
    selected = a[:, ids]
    movable = ~pivotal[ids]
    fit = selected[:, movable]
    weights = np.ones(len(ids))
    result = old[ids].copy()
    if fit.shape[1]:
        target = 1 - selected[:, ~movable].sum(1)
        # Accelerated projected gradient on a convex NNLS objective.
        lip = max(np.linalg.norm(fit @ fit.T, ord=2), 1e-20)
        x = np.ones(fit.shape[1])
        y = x.copy()
        for i in range(300):
            new = np.maximum(0, y - fit.T @ (fit @ y - target) / lip)
            y, x = new + (i / (i + 3)) * (new - x), new
        weights[movable] = x
        weighted = selected * weights
        normalized = weighted / np.maximum(weighted.sum(1, keepdims=True), 1e-30)
        design = normalized[:, movable]
        residual = a @ old - normalized @ result
        gram = design @ design.T
        ridge = max(np.trace(gram) / len(gram) * 1e-3, 1e-9)
        result[movable] += design.T @ np.linalg.solve(
            gram + ridge * np.eye(len(gram)), residual
        )
    return weights, result


def evaluate(path, eviction):
    meta = json.loads((path / "metadata.json").read_text())
    if meta["model"] not in ("qwen4", "inkling2-mini"):
        raise ValueError("unsupported trace geometry")
    qwen = meta["model"] == "qwen4"
    cut = meta["cut"]
    first = 16
    pairs = (cut - first - 24 - (128 if qwen else 1024)) // 2
    if pairs < 64:
        raise ValueError("insufficient eligible history")
    end = first + 2 * pairs
    retain = 2 * pairs - (2 * pairs * eviction // 100 // 16) * 16
    blocks = segments(np.fromfile(path / "boundaries.u32", "<u4"), first, end)
    results = []
    for slot in (0, 3, meta["last_slot"]):
        t, r = (Trace(path, phase, slot, qwen) for phase in ("future", "repeat"))
        future_rows = len(t.k) - cut
        reconstruction_rows = len(r.k) - cut
        if future_rows < 1 or reconstruction_rows <= meta["repeat_start"] - cut:
            raise ValueError("incomplete future or reconstruction trace")
        for h in range(t.heads):
            k, v = t.floats(t.k[:, h]), t.floats(t.v[:, h])
            kr = r.floats(r.k[:, h])
            # At most 64 reconstruction queries times sequence length are live
            # per query head. Reconstruction has a separate KV trajectory.
            reconstruction = np.zeros(end - first)
            for start in range(cut, len(kr), 64):
                positions = np.arange(start, min(start + 64, len(kr)))
                reconstruction = np.maximum(
                    reconstruction,
                    r.probability(h, positions, kr)[:, :, first:end].max((0, 1)),
                )
            train = t.probability(h, np.arange(cut - 64, cut), k)[:, :, first:end]
            snap = train[-16:]
            vote = (snap / snap.sum(-1, keepdims=True)).sum((0, 1))
            snap_scores = np.convolve(vote, np.ones(5) / 5, mode="same")
            ea = expected_scores(t, h, cut, k, v)[first:end]
            train = train.reshape(-1, end - first)
            score = train.mean(0)
            pivotal = score > 3 * score.mean()
            if pivotal.sum() > retain:
                raise ValueError("pivotal rows exceed budget")
            free = [s[~pivotal[s]] for s in blocks]
            budgets = allocate(
                np.sqrt([score[s].sum() * len(s) for s in blocks]),
                np.array(list(map(len, free))),
                retain - int(pivotal.sum()),
            )
            tam_ids = np.sort(
                np.concatenate(
                    [
                        np.flatnonzero(pivotal),
                        *(s[top(score[s], int(n))] for s, n in zip(free, budgets)),
                    ]
                )
            )
            held = (
                t.probability(h, np.arange(cut, len(k)), k)
                .reshape(-1, len(k))
                .astype(np.float64)
            )
            old = held[:, first:end]
            mass = old.sum(1)
            output = held @ v
            exact_block = old @ v[first:end]
            outside = output - exact_block
            conditional = exact_block / np.maximum(mass[:, None], 1e-30)
            identity = (outside + old @ v[first:end]) / (1 - mass + old.sum(1))[:, None]
            np.testing.assert_allclose(identity, output, rtol=1e-8, atol=1e-9)
            for method, ids in (
                ("snapkv", top(snap_scores, retain)),
                ("kvzip", top(reconstruction, retain)),
                ("expected", top(ea, retain)),
                ("uniform_am", top(score, retain)),
                ("tam", tam_ids),
            ):
                if len(np.unique(ids)) != retain:
                    raise ValueError("wrong physical retention")
                weights, new_v = np.ones(retain), v[first:end][ids]
                if method in ("tam", "uniform_am"):
                    weights, new_v = fit_matching(
                        train,
                        v[first:end],
                        ids,
                        pivotal if method == "tam" else np.zeros_like(pivotal),
                    )
                    new_v = new_v.astype(np.float32)
                    if qwen:
                        new_v = new_v.astype(np.float16).astype(np.float32)
                    else:
                        words = new_v.view(np.uint32)
                        new_v = (
                            (words + 0x7FFF + ((words >> 16) & 1))
                            & np.uint32(0xFFFF0000)
                        ).view(np.float32)
                    weights = np.exp(
                        np.log(np.maximum(weights, 1e-30)).astype(np.float32)
                    )
                selected = old[:, ids] * weights
                kept = selected.sum(1)
                block = selected @ new_v
                approx = (outside + block) / (1 - mass + kept)[:, None]
                relative_block = np.linalg.norm(
                    block / np.maximum(kept[:, None], 1e-30) - conditional, axis=1
                ) / np.maximum(np.linalg.norm(conditional, axis=1), 1e-6)
                error = np.linalg.norm(approx - output, axis=1) / np.maximum(
                    np.linalg.norm(output, axis=1), 1e-10
                )
                mass_error = np.abs(kept / np.maximum(mass, 1e-30) - 1)
                results.append(
                    {
                        "slot": slot,
                        "head": h,
                        "method": method,
                        "pivotal": int(pivotal.sum()) if method == "tam" else 0,
                        "max_mass_error": float(mass_error.max()),
                        "max_eligible_output_error": float(relative_block.max()),
                        "passed_eligible_block": bool(
                            mass_error.max() <= 0.05 and relative_block.max() <= 0.05
                        ),
                        "mean_output_error": float(error.mean()),
                        "p95_output_error": float(np.percentile(error, 95)),
                        "max_output_error": float(error.max()),
                        "passed": bool(
                            mass_error.max() <= 0.05 and error.max() <= 0.05
                        ),
                    }
                )
    return dict(
        **meta,
        eligible=end - first,
        retained=retain,
        requested_eviction_pct=eviction,
        future_queries=future_rows,
        reconstruction_queries=reconstruction_rows,
        segments=len(blocks),
        results=results,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("trace_dir", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument(
        "--eviction-percent",
        type=int,
        choices=range(1, 100),
        metavar="1..99",
        default=50,
        help="evict this fraction of eligible history, rounded down to whole 16-row pages",
    )
    args = p.parse_args()
    args.output.write_text(
        json.dumps(
            evaluate(args.trace_dir, args.eviction_percent), indent=2, allow_nan=False
        )
        + "\n"
    )
