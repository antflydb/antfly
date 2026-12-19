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

"""Check paired singleton reader setup under the measured delta row count."""

import json
import re
import sys
from pathlib import Path


def measure(text, mixed, elastic):
    # The Zig runner prefixes the first record with its test name.
    text = text.replace("...checkpoint_device ", "\ncheckpoint_device ")

    def one(prefix):
        rows = [s for s in text.splitlines() if s.startswith(prefix + " ")]
        if len(rows) != 1:
            raise ValueError("expected one " + prefix)
        return dict(field.split("=") for field in rows[0].split()[1:])

    credit = one("checkpoint_stream_credit")
    row = one("checkpoint_stream")
    extra = int(credit["bytes"])
    if (
        credit["elastic"] != str(elastic).lower()
        or extra != (565 * 4096 if elastic else 0)
        or row["arm"] != "paired"
        or int(row["count"]) != 8491
        or int(row["variants"]) != (64 if mixed else 1)
        or int(row["admitted"]) <= 0
        or int(row["node_advice"]) != 0
        or not 0 < int(row["scan_advice"]) <= 32 * 1024**2 + extra
        or (int(row["scan_advice"]) > 32 * 1024**2) != elastic
        or int(row["scan_advice"]) % 4096
        or min(int(row[k]) for k in ("bytes", "output_ns", "stage_ns")) <= 0
        or "1 passed; 0 skipped; 0 failed; 0 leaked." not in text
    ):
        raise ValueError("invalid stream or memory credit")
    result = {k: int(v) for k, v in row.items() if k != "arm"}
    result["extra"] = extra
    for phase in ("stage", "output"):
        io = one("checkpoint_device arm=paired phase=" + phase)
        for key in ("reads", "read_bytes", "writes", "write_bytes"):
            result[phase + "_" + key] = int(io[key])
    if min(result.values()) < 0 or not result["output_write_bytes"]:
        raise ValueError("missing device work")
    result["total_reads"] = result["stage_reads"] + result["output_reads"]
    result["total_ns"] = result["stage_ns"] + result["output_ns"]
    return result


def summarize(folder):
    digest = (folder / "sha256").read_text().split()[0]
    if not re.fullmatch("[a-f0-9]{64}", digest):
        raise ValueError("missing binary identity")
    result = {"binary_sha256": digest}
    for mixed in (0, 1):
        rows = [
            measure(
                (folder / f"overflow-{mixed}-{i}.log").read_text(), mixed, i in (1, 2)
            )
            for i in range(4)
        ]
        for key in ("admitted", "bytes", "padding"):
            if len({row[key] for row in rows}) != 1:
                raise ValueError(f"unmatched {key}")
        controls, tests = rows[::3], rows[1:3]
        result["mixed" if mixed else "uniform"] = {
            "trials": rows,
            "beats_controls": {
                key: max(x[key] for x in tests) < min(x[key] for x in controls)
                for key in ("stage_reads", "total_reads", "total_ns")
            },
        }
    return result


if __name__ == "__main__":
    print(json.dumps(summarize(Path(sys.argv[1])), indent=2))
