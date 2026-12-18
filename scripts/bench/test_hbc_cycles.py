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

import hashlib
import io
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest

from summarize_hbc_cycles import parse, summarize
from summarize_hbc_edges import Decision


def receipt():
    parts = [
        "254:0 rbps=max riops=300 wiops=max",
        "quota=400000 period=100000",
        "memory_limit=8589934592",
        "quick_allocator process=true",
        "quick_edges seed=false delta=true",
        "info: dense posting checkpoint published generation=2 kind=full seq=1 edge_hint_bytes=0 end",
    ]
    for end in (12288, 20480, 28672):
        parts.extend(
            [
                f"quick_cycle start={end - 8192} rows=8192",
                f"info: dense posting checkpoint published generation=3 sequence={end} bytes=2000 kind=delta wal=0 edge_hint_bytes=512 end",
                "quick_cpu phase=published queries=2048 cpu_ns=204800000",
                "quick_ingest rows=8192 ns=1000000000 rows_s=8192",
                "quick_memory phase=published rss_kib=2222 anon_kib=1111 peak_kib=3333",
                f"quick_cycle end={end} ordered_hash=ab{end}",
            ]
        )
        for stage in ("capture", "checkpoint"):
            parts.append(
                f"quick_io stage={stage} elapsed_ns=1000000000 loads=1 reads=2 read_bytes=8192 writes=1 written_bytes=2000"
            )
        for phase, n in (
            ("write_batch", 64),
            ("ingest", 14),
            ("fragmented", 2048),
            ("published", 2048),
            ("consolidating", 15),
        ):
            parts.append(f"quick phase={phase} queries={n} p95_us=102 p99_us=202")
    parts.extend(
        [
            "quick_reopen_and_search_us=12345 ordered_hash=ab28672",
            "oom_kill 0",
            "peak_bytes=9999999",
        ]
    )
    return "\n".join(parts)


class TestCycles(unittest.TestCase):
    def test_totals(self):
        stamps, metrics = parse(receipt(), 1)
        self.assertEqual(stamps, ["ab12288", "ab20480", "ab28672"])
        self.assertEqual(metrics["next inserts/s"], 8192)
        self.assertEqual(metrics["incl checkpoint/s"], 4096)
        self.assertEqual(metrics["checkpoint reads"], 6)

    def test_incomplete_or_incompatible_trial(self):
        for a, b in (
            ("start=12288", "start=8192"),
            ("end=20480", "end=9000"),
            ("sequence=28672", "sequence=1"),
            ("edge_hint_bytes=512", "edge_hint_bytes=0"),
            ("queries=2048", "queries=2047"),
            ("consolidating", "missing"),
            ("oom_kill 0", "oom_kill 1"),
            ("12345 ordered_hash=ab28672", "12345 ordered_hash=ab"),
        ):
            with self.subTest(a=a), self.assertRaises(ValueError):
                parse(receipt().replace(a, b), 1)

    def test_manifest_and_candidate_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            order = [0, 1, 1, 0] * 2
            files = {
                "binary.sha256": "a" * 64 + "  /fixture",
                "order": " ".join(map(str, order)),
            }
            for i, arm in enumerate(order, 1):
                text = receipt().replace(
                    "quick_edges seed=false delta=true", f"delta_policy={arm}"
                )
                if not arm:
                    text = text.replace(
                        "edge_hint_bytes=512", "edge_hint_bytes=0"
                    ).replace("reads=2 ", "reads=3 ")
                files[f"{i}-{arm}.log"] = text

            def evaluate():
                sums = []
                for name, data in files.items():
                    (folder / name).write_text(data)
                    sums.append(f"{hashlib.sha256(data.encode()).hexdigest()}  {name}")
                (folder / "SHA256SUMS").write_text("\n".join(sums))
                with redirect_stdout(io.StringIO()):
                    return summarize(folder)

            self.assertEqual(evaluate(), Decision.INCONCLUSIVE)
            (folder / "2-1.log").write_text("truncated")
            with self.assertRaises(ValueError):
                summarize(folder)
            for name in list(files):
                if name.endswith("-1.log"):
                    files[name] = files[name].replace(
                        "published queries=2048 p95_us=102",
                        "published queries=2048 p95_us=115",
                    )
            self.assertEqual(evaluate(), Decision.INCONCLUSIVE)
            files["2-1.log"] = files["2-1.log"].replace(
                "ordered_hash=ab12288", "ordered_hash=cd12288"
            )
            with self.assertRaisesRegex(ValueError, "ordered IDs"):
                evaluate()
