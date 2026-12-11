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

"""Score packed-versus-shared ABBA receipts against the original vector oracle."""

import argparse
import json
from pathlib import Path

from passage_rerank_oracle import score_plan, verify
from passage_rerank_replay import OPENING_ARRIVALS_NS, parse_wave


def below_all_controls(pairs, metric):
    shared = [wave["cold"][metric] for wave in pairs if wave["arm"] == "shared"]
    packed = [wave["cold"][metric] for wave in pairs if wave["arm"] == "packed"]
    if len(shared) != 2 or len(packed) != 2:
        raise ValueError("each arm requires two complete cold waves")
    return max(packed) < min(shared)


def compare(receipts, original, vectors, device):
    groups = {}
    total = 0
    for shape in ("broad", "sparse"):
        plan = json.loads((original / f"shared-{shape}.json").read_text())
        with vectors.open("rb") as source:
            oracle = score_plan(plan, source)
        if set(oracle) != set(range(8)):
            raise ValueError("incomplete frozen query plan")
        for width in (8, 1):
            pairs = []
            for trial, arm in enumerate(("shared", "packed", "packed", "shared")):
                name = f"{shape}-{width}-{trial}-{arm}.log"
                lines = (receipts / name).read_text().splitlines()
                total += verify(lines, oracle if width == 8 else {0: oracle[0]})
                boundary = next(
                    i
                    for i, line in enumerate(lines)
                    if line.startswith("WAVE warm=true ")
                )
                row = {"arm": arm, "trial": trial, "receipt": name}
                for phase, section in (
                    ("cold", lines[:boundary]),
                    ("warm", lines[boundary:]),
                ):
                    wave = parse_wave(section, device, 0, scheduled=width == 8)
                    if width == 8 and wave["wave_s"] < OPENING_ARRIVALS_NS[-1] / 1e9:
                        raise ValueError(f"{name}: wave ended before final dispatch")
                    row[phase] = wave
                if row["cold"]["reads"] <= 0 or row["cold"]["read_bytes"] <= 0:
                    raise ValueError(f"{name}: cold trial has no device reads")
                pairs.append(row)
            groups[f"{shape}-{width}"] = pairs
    broad = groups["broad-8"]
    return {
        "ordered_query_observations_verified": total,
        "broad_eight_below_both_controls": {
            metric: below_all_controls(broad, metric)
            for metric in ("reads", "wave_s", "slowest_s")
        },
        "all_warm_waves_zero_reads": all(
            row["warm"]["reads"] == 0 for rows in groups.values() for row in rows
        ),
        "waves": groups,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipts", type=Path)
    parser.add_argument(
        "original", type=Path, help="directory of original per-member reference plans"
    )
    parser.add_argument(
        "vectors",
        type=Path,
        help="original float32 coordinates at each plan's packed_offset",
    )
    parser.add_argument("--device", required=True)
    args = parser.parse_args()
    print(
        json.dumps(
            compare(args.receipts, args.original, args.vectors, args.device), indent=2
        )
    )
