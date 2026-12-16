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

import unittest
import tempfile
import json
from pathlib import Path
import hashlib
from types import SimpleNamespace

from passage_throughput import (
    compare_idle,
    compare_row_residency,
    checked_search,
    distribution,
    wave,
    diagnostic_prefix,
)


class Throughput(unittest.TestCase):
    def test_residency_compares_the_same_source_and_actual_serving_path(self):
        def arm(enabled):
            reads = dict(arrivals=32, skipped=0, errors=0, success_ms={"p95": 12})
            return dict(
                binary_sha256="a",
                preload_sha256="b",
                preload_manifest_sha256="c",
                preload_experiment_settings={"POSTING_ROW_DELTAS": "1"},
                rankings_sha256="d",
                batch=8,
                rows=64,
                preload_per_table=32,
                read_burst=1,
                read_rate_hz=2,
                payload_distribution="unique",
                read_start_after_batches=0,
                filtered=True,
                source_sharing=None,
                vector_metadata=None,
                experiment_settings=dict(
                    POSTING_ROW_DELTAS="1",
                    HOT_ROW_CHUNKS="1" if enabled else None,
                    HOT_POSTING_MIB="256",
                ),
                complete=True,
                runtime_wire_failures={"refresh": 0},
                verified_rows=128,
                acknowledged_batches=8,
                shutdown_events=[dict(pid=i, code=0) for i in (1, 2)],
                continued_read_replacement=dict(last_ack_rank=1, reads=2, pid=1),
                serving_only=reads,
                during_build=reads,
                build_row_cache=dict(leaves=20, resident=17 if enabled else 0),
                checkpoint_profile=dict(
                    posting=dict(
                        incomplete=0, failures=0, canceled=0, published_bytes=2048
                    )
                ),
                ingest_rows_per_s=950 if enabled else 1000,
                write_ms=dict(p95=30),
                catchup_after_last_ack_s=1,
                restart_probes=dict(document=dict(first_success_ms=50)),
                peak_server_rss_bytes=2048,
                replacement_process_io={},
            )

        control = arm(False)
        result = compare_row_residency(control, arm(True))
        self.assertEqual(result["candidate_over_control"]["rows_s"], 0.95)
        for field, value in (
            ("preload_manifest_sha256", "other"),
            ("acknowledged_batches", 7),
            ("build_row_cache", dict(leaves=20, resident=0)),
            ("ingest_rows_per_s", float("nan")),
            ("continued_read_replacement", dict(last_ack_rank=1, reads=3, pid=2)),
            ("shutdown_events", [dict(pid=1, code=0)]),
        ):
            with self.assertRaises(ValueError):
                compare_row_residency(control, dict(arm(True), **{field: value}))

    def test_idle_pair_rejects_wrong_order_overwrites_and_absent_reclamation(self):
        def arm(enabled):
            def wave():
                def sample(width):
                    return dict(width=width, count=8, ordered="a")

                return dict(
                    query_sha256="x",
                    first_pass=sample(1),
                    warm=[sample(1), sample(8)],
                    warm_by_width={
                        w: dict(count=8, qps=11, p95_ms=33) for w in ("1", "8")
                    },
                )

            scheduled = dict(arrivals=32, errors=0, skipped=0)
            return dict(
                complete=True,
                binary_sha256="b",
                preload_sha256="p",
                rankings_sha256="r",
                rows=8,
                preload_per_table=8,
                verified_rows=24,
                read_burst=1,
                read_rate_hz=2,
                payload_distribution="unique",
                runtime_wire_failures={"refresh": 0, "catch_up": 0},
                experiment_settings=dict(IDLE_ROW_GC="1" if enabled else None),
                serving_only=scheduled,
                during_build=scheduled,
                continued_read_replacement=dict(last_ack_rank=1),
                after_idle_replacement=dict(last_ack_rank=1),
                checkpoint_profile=dict(
                    posting=dict(
                        starts={"row_space": 1} if enabled else {},
                        full_rewrites=int(enabled),
                        incomplete=0,
                        failures=0,
                        canceled=0,
                        published_bytes=300,
                    )
                ),
                storage_after_restart=dict(posting_segments=dict(allocated_bytes=50)),
                ingest_rows_per_s=200,
                write_ms={"p95": 27},
                idle_after_catchup=dict(process_io={}),
                replacement_waves=dict(
                    before_idle=wave(), after_idle=wave(), after_restart=wave()
                ),
            )

        left, right = arm(False), arm(True)
        self.assertEqual(compare_idle(left, right)["candidate"]["retained_bytes"], 50)
        with self.assertRaises(ValueError):
            compare_idle(left, left)
        right["replacement_waves"]["after_idle"]["warm"][1]["ordered"] = "bad"
        with self.assertRaisesRegex(ValueError, "order"):
            compare_idle(left, right)
        right = arm(True)
        right["checkpoint_profile"]["posting"]["full_rewrites"] = 0
        with self.assertRaisesRegex(ValueError, "rewrite"):
            compare_idle(left, right)
        right = arm(True)
        right["replacement_waves"]["before_idle"]["warm"].pop()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            compare_idle(left, right)
        right = arm(True)
        right["during_build"]["skipped"] = 1
        with self.assertRaisesRegex(ValueError, "scheduled"):
            compare_idle(left, right)

    def test_equal_prefix_reports_skips_and_rejects_incomplete_windows(self):
        with tempfile.TemporaryDirectory() as directory:

            def write(name, items):
                with (Path(directory) / (name + ".jsonl")).open("w") as out:
                    for item in items:
                        print(json.dumps(item), file=out)

            write(
                "b-acks",
                [
                    dict(
                        offset=i * 128,
                        count=(i + 1) * 128,
                        latency=0.01,
                        elapsed=(i + 1) / 64,
                    )
                    for i in range(128)
                ],
            )
            write(
                "account",
                [
                    dict(
                        stage=stage,
                        at=i,
                        io=dict(rios=i, wios=i, rbytes=i * 512, wbytes=i * 512),
                    )
                    for i, stage in enumerate(("b-begin", "b-16384"))
                ],
            )
            arrivals = [
                dict(ordinal=1, status="skipped"),
                dict(ordinal=0, status=200, count=100, scope_errors=0, seconds=1.5),
                dict(ordinal=4, status=503),
                dict(ordinal=3, status=200, count=100, scope_errors=1, seconds=0.1),
                dict(ordinal=2, status=503),
            ]
            write("loaded", arrivals)
            result = diagnostic_prefix(directory, 16384)
            self.assertTrue(result["diagnostic_only"])
            self.assertEqual(
                (result["valid"], result["errors"], result["skipped"]), (1, 2, 1)
            )
            self.assertEqual(result["valid_search_s"]["p95"], 1.5)
            self.assertEqual(result["io"]["rios"], 1)
            for incomplete in (arrivals[:-1], arrivals + [arrivals[0]]):
                write("loaded", incomplete)
                with self.assertRaises(ValueError):
                    diagnostic_prefix(directory, 16384)

    def test_wave(self):
        for width in (1, 8):
            samples = iter([{"rios": 10}, {"rios": 14}])
            result = wave(str, 81, width, lambda: next(samples))
            self.assertEqual(result["io"], {"rios": 4})
            self.assertGreater(result["qps"], 0)
            if width == 1:
                reference = result["ordered"]
            self.assertEqual(result["ordered"], reference)
        self.assertEqual(distribution(range(1, 101))["p95"], 95)

    def test_fail_closed(self):
        with self.assertRaises(ZeroDivisionError):
            wave(lambda i: 1 / i, 32, 8, dict)
        samples = iter([{"rios": 14}, {"rios": 10}])
        with self.assertRaises(ValueError):
            wave(str, 2, 2, lambda: next(samples))

    def test_scope(self):
        query = dict(tenant="test", a=[1])
        ident = hashlib.sha256(b"test\0report#page=3").hexdigest()
        hit = {"_source": {"page": "report#page=3"}, "_id": ident}
        engine = SimpleNamespace(
            query=lambda *args: dict(status=200, hits=dict(hits=[hit]))
        )
        policy = {"report": {"test": {"age": 5}}}

        def search():
            return checked_search(engine, query, "a", policy, lambda q: {"age": 5}, 1)

        self.assertTrue(search())
        policy["report"]["test"]["age"] = 4
        with self.assertRaises(ValueError):
            search()
        query["tenant"] = "other"
        with self.assertRaises(ValueError):
            search()

    def test_receipts(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        import json
        from passage_throughput import summarize_arm

        with TemporaryDirectory() as folder:
            root = Path(folder)

            def save(name, rows):
                (root / (name + ".jsonl")).write_text(
                    "".join(json.dumps(x) + "\n" for x in rows)
                )

            restart = dict(
                segments={"22": {"rows": 1}},
                chunk_rows=128,
                chunk_bytes=64000,
                worker_count=1,
                worker_wall_seconds=None,
                worker_total_s=0.0,
                capacity_errors=0,
                stage_seconds=None,
                published_bytes=0,
                disk_bytes=500,
                document_including_key_creation_s=1.0,
                a=dict(count=408, ordered="before", qps=12),
            )
            (root / "restart.json").write_text(json.dumps(restart))
            save(
                "account",
                [
                    dict(stage="a-" + name, at=i, io=dict(wbytes=i * 1024))
                    for i, name in enumerate(("begin", "ack", "applied"))
                ],
            )
            save(
                "loaded",
                [dict(ordinal=0, status=200, count=100, scope_errors=0, seconds=0.04)],
            )
            save("a-acks", [dict(offset=0, count=128, latency=0.1)])
            save(
                "throughput",
                [
                    dict(
                        group="a",
                        rep=i,
                        width=w,
                        count=408,
                        qps=50,
                        io=dict(rios=100),
                        latency_s=dict(p95=0.1),
                        ordered="before",
                    )
                    for i, w in enumerate((8, 1, 8, 8, 1))
                ],
            )
            result = summarize_arm(root, {"a": 128}, True)
            from passage_throughput import contrast
            from copy import deepcopy

            candidate = deepcopy(result)
            candidate["a"]["warm"]["1"][0]["qps"] = 25
            candidate["a"]["write_s"]["p95"] = 0.2
            ratios = contrast(result, candidate, ["a"])["a"]
            self.assertEqual(ratios["qps_1"], 0.75)
            self.assertEqual(ratios["write_p95"], 2)
            self.assertEqual(ratios["qps_8"], 1)
            self.assertEqual(ratios["outside_budget"], ["qps_1", "write_p95"])
            candidate["a"]["_order"] = "different"
            with self.assertRaisesRegex(ValueError, "between storage"):
                contrast(result, candidate, ["a"])
            restart["a"]["ordered"] = "different"
            (root / "restart.json").write_text(json.dumps(restart))
            with self.assertRaisesRegex(ValueError, "on restart"):
                summarize_arm(root, {"a": 128}, True)
            self.assertEqual(result["a"]["device_bytes_per_row"], 16)
            self.assertEqual(result["a"]["ack_rows_s"], 128)
            self.assertEqual(result["a"]["applied_rows_s"], 64)
            with self.assertRaisesRegex(ValueError, "format"):
                summarize_arm(root, {"a": 128}, False)
            save("loaded", [dict(ordinal=0, status="skipped")])
            with self.assertRaisesRegex(ValueError, "invalid scheduled"):
                summarize_arm(root, {"a": 128}, True)

    def test_passage_identity(self):
        from passage_throughput import membership_key, load_membership
        from tempfile import TemporaryDirectory
        from pathlib import Path

        page = "report#page=3"
        query = dict(tenant="test", b=[1])
        hits = [{"_source": {"page": page}, "_id": k} for k in ("passage1", "passage2")]
        engine = SimpleNamespace(
            query=lambda *a: dict(status=200, hits=dict(hits=hits))
        )
        policy = {"report": {"test": {}, "foreign": {}}}
        with TemporaryDirectory() as folder:
            path = Path(folder) / "members"
            path.write_bytes(
                b"".join(membership_key("test", h["_id"], page) for h in hits)
            )
            members = load_membership(path, 2)
            with self.assertRaises(ValueError):
                load_membership(path, 3)

        def search(membership):
            return checked_search(
                engine, query, "b", policy, lambda q: {}, 2, membership=membership
            )

        self.assertTrue(search(members))
        with self.assertRaises(ValueError):
            search(None)
        query["tenant"] = "foreign"
        with self.assertRaises(ValueError):
            search(members)
        query["tenant"] = "test"
        hits[0]["_source"]["page"] = "report#page=4"
        with self.assertRaises(ValueError):
            search(members)
