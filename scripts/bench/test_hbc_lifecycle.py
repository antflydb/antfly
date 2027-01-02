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

from hbc_lifecycle import (
    check_foreground,
    check_lifecycle,
    check_orders,
    checkpoint_matrix,
    cold_chain,
    compare_interruptions,
    compare_members,
    compare_node_budget,
    compare_replicas,
    lifecycle_costs,
    lifecycle_failures,
    member_chain,
    isolated_node_trials,
    suffix_costs,
    summarize,
)


def receipt(arms=("defaults", "rows")):
    lines = [
        "checkpoint_gate ordered=true throughput_ok=true",
        "checkpoint_window_gate window=1 defaults_ns=100 candidate_ns=104",
        "checkpoint_live_pair defaults_ns=100 candidate_ns=103",
        "checkpoint_interleaved defaults_ns=100 candidate_ns=102",
    ]
    for arm in arms:
        for t in (10, 12, 14, 16, 20):
            lines.append(f"checkpoint_apply arm={arm} through={t} searchable={t}")
        lines += [
            f"checkpoint_window arm={arm} window=1 through=20",
            f"checkpoint_cumulative arm={arm} window=1 inserts=10 logical_bytes=200 apply_ns=10000000",
            f"checkpoint_recovery arm={arm} ordered=true inserted=10 recall_hits=7 recall_total=10",
            f"checkpoint_fragmentation arm={arm} phase=loaded debt_leaves=5 chunks=12",
            f"checkpoint_fragmentation arm={arm} phase=drained debt_leaves=0 chunks=0 wal=120 written=80",
            f"checkpoint_idle turns=1 arm={arm} work_ns=1000000000 wait_ns=2000000000 publish_ns=100 handoff_wait_ns=200 worker_ns=300",
        ]
        for phase in ("ingest", "published", "drain", "steady"):
            lines.append(
                f"checkpoint_device arm={arm} phase={phase} reads=2 writes=1 read_bytes=80 write_bytes=50"
            )
        for phase in (
            "ingest",
            "published_first",
            "drained_first",
            "published_warm",
            "drained_warm",
            "building_all",
            "live_pair",
            "interleaved",
        ):
            ns = (
                {"drained_warm": 104, "live_pair": 103, "interleaved": 102}.get(
                    phase, 100
                )
                if arm == "rows"
                else 100
            )
            lines.append(
                f"checkpoint_search arm={arm} phase={phase} probes=20 p95_ns={ns} overlap_ns=400 max_ns=109 lookup_ns=0 score_ns=0 rerank_ns=0 vector_load_ns=0"
            )
    return "\n".join(lines + ["1 passed; 0 skipped; 0 failed; 0 leaked."])


class Lifecycle(unittest.TestCase):
    def test_record_cut_negative_control_and_reopen(self):
        from hbc_replay_cuts import check_schedule

        log = [
            "checkpoint_fixture rows=4096",
            "checkpoint_schedule_options streaming=true bulk=true coalesce=true deferred_splits=true deferred_codes=true",
            "checkpoint_record_cuts records=4 joined=2 separated=4",
        ]
        for arm in ("every", "final_only", "deltas", "alternate", "regroup", "records"):
            for i in range(5):
                changed = int(arm == "regroup" and i > 0)
                log.append(
                    f"checkpoint_schedule schedule={arm} cut={i} through={2048 + i * 512} placement=true queries=16 changed={changed}"
                )
        text = "\n".join(log + ["1 passed; 0 skipped; 0 failed; 0 leaked."])
        self.assertEqual(check_schedule(text)["joined_changes"], [1] * 4)
        with self.assertRaises(ValueError):
            check_schedule(text, require_costs=True)
        events = [
            f"checkpoint_record_cost schedule={a} cut={i} inserted=512 cap={cap} captures={captures} batches={batches} apply_ns=4 finish_ns=3 persist_ns=2 searchable_ns=10 wal=512 segment=1024 build_ns=7 publish_ns=3"
            for a, cap, captures, batches in (
                ("every", 0, 1, 4),
                ("regroup", 0, 1, 2),
                ("records", 3, 2, 4),
            )
            for i in range(1, 5)
        ]
        measured = "\n".join(events + [text])
        totals = check_schedule(measured, require_costs=True)["costs"]["records"]
        self.assertEqual(totals["captures"], 8)
        self.assertEqual(totals["segment_bytes_per_row"], 2)
        self.assertEqual(
            totals["searchable_rows_s"], 2 * totals["with_checkpoint_rows_s"]
        )
        for bad in (
            measured.replace("cap=3", "cap=1", 1),
            measured.replace("batches=2", "batches=4", 1),
            measured.replace("captures=2", "captures=1", 1),
            measured.replace("finish_ns=3", "finish_ns=7", 1),
            measured.replace("wal=512", "wal=0", 1),
            measured.replace("inserted=512", "inserted=513", 1),
            measured.replace(events[-1], ""),
        ):
            with self.assertRaises(ValueError):
                check_schedule(bad)

        for bad in (
            text.replace("changed=1", "changed=0"),
            text.replace("placement=true", "placement=false"),
            text.replace("joined=2", "joined=4"),
            text.replace("1 passed", "0 passed"),
            text.replace("streaming=true", "streaming=false"),
            text.replace("through=4096", "through=4000"),
        ):
            with self.assertRaises(ValueError):
                check_schedule(bad)

        from hbc_replay_cuts import compare_record_deltas

        def chain(logical):
            extra = []
            for i, depth in enumerate((1, 2, 3, 4, 1)):
                rows = 2048 + 512 * i
                if i:
                    layout = "full" if i == 4 else "delta"
                    scan = not logical or i == 4
                    tag = f"checkpoint_component layout={layout} through={rows}"
                    extra.append(f"{tag} kind=framing bytes={512 if scan else 1024}")
                    if scan:
                        extra.append(f"{tag} kind=quantized_directory bytes=512")
                extra.append(
                    f"checkpoint_record_view cut={i} through={rows} segments={depth} query_ns=20 placement_hash={'a' * 64} order_hash={'b' * 64}"
                )
            return measured.replace(
                "rows=4096", "rows=4096 dims=64 query_hash=ff"
            ).replace("1 passed", "\n".join(extra) + "\n1 passed")

        control, logical = chain(False), chain(True)
        single = control.replace("cap=3 captures=2", "cap=1 captures=4")
        shared = control.replace("wal=512", "wal=510")
        report = compare_record_deltas(single, shared, share_captures=True)
        self.assertEqual(report["saved_wal_bytes"], 8)
        self.assertEqual([p["segments"] for p in report["cuts"]], [2, 3, 4, 1])
        self.assertEqual(report["cuts"][-1]["shared"]["wal"], 510)
        self.assertEqual(report["cuts"][-1]["individual"]["wal"], 512)
        self.assertEqual(report["shared"]["captures"], 8)
        self.assertEqual(report["individual"]["captures"], 16)
        for bad in (
            single,
            logical,
            shared.replace("queries=16", "queries=15"),
            shared.replace("order_hash=b", "order_hash=c", 1),
            shared.replace("placement_hash=a", "placement_hash=c", 1),
            shared.replace("query_hash=ff", "query_hash=fe"),
            shared.replace("changed=1", "changed=2", 1),
        ):
            with self.assertRaises(ValueError):
                compare_record_deltas(single, bad, share_captures=True)
        self.assertEqual(
            compare_record_deltas(control, logical)["control"]["delta_scan_bytes"], 1536
        )
        for bad in (
            logical.replace("order_hash=b", "order_hash=c", 1),
            logical.replace("placement_hash=a", "placement_hash=c", 1),
            logical.replace("query_hash=ff", "query_hash=fe"),
            logical.replace("wal=512", "wal=513"),
            logical.replace("segments=3", "segments=2"),
            logical.replace("framing bytes=1024", "framing bytes=1023", 1),
            control,
        ):
            with self.assertRaises(ValueError):
                compare_record_deltas(control, bad)

        from hbc_replay_cuts import compare_record_plans

        def planner_log(plan, edges=0, inherit=0):
            events_before = "\n".join(e for e in events if "schedule=records" not in e)
            costs = [
                e.replace("cap=3 captures=2", "cap=1 captures=4")
                for e in events
                if "schedule=records" in e
            ]
            output = [events_before]
            for line in text.replace(
                "rows=4096", "rows=4096 dims=64 query_hash=ff"
            ).splitlines():
                if not line.startswith("checkpoint_schedule schedule=records"):
                    output.append(line)
                    continue
                i = int(line.split("cut=")[1].split()[0])
                through = 2048 + i * 512
                delta = 0 < i < 4
                if delta:
                    output.append(
                        f"checkpoint_reader_work through={through} latest=5 skipped_segments={(i - 1) * inherit} prior={(i - 1) * (1 - inherit)} inherited={(i - 1) * inherit} captured=0 resolved=1 scan_edges={edges}"
                    )
                    for j in range(i):
                        output.append(
                            f"checkpoint_evicted through={through} segment={j} bytes=1024"
                        )
                    for phase in ("patch", "scan_and_seal", "readers", "publish"):
                        output.append(
                            f"checkpoint_chain through={through} phase={phase} reads=4 read_bytes=16384 writes=1 write_bytes=4096"
                        )
                    output.append(
                        f"checkpoint_delta_advice through={through} page_plan_calls={plan} page_plan_bytes={plan * 8192}"
                    )
                output.append(
                    f"checkpoint_record_hash through={through} layout={'delta' if delta else 'full'} bytes=1024 sha256={'f' * 64}"
                )
                if i:
                    output.append(costs[i - 1])
                output.append(line)
                output.append(
                    f"checkpoint_record_view through={through} cut={i} segments={1 if i == 4 else i + 1} placement_hash={'a' * 64} order_hash={'b' * 64}"
                )
            return "\n".join(output)

        base, planned = planner_log(0), planner_log(1)

        def focused(text):
            waves = "\n".join(
                f"checkpoint_focused_wave phase={phase} pass={i} rows=4096 segments={count} queries=16 hits10=100 hits100=1200 p50_ns=1 p95_ns=3"
                for phase, count in (
                    ("fragmented", 4),
                    ("consolidated", 1),
                    ("reopened", 1),
                )
                for i in (0, 1)
            )
            text = text.replace("1 passed;", waves + "\n1 passed;")
            return "checkpoint_focused schedules=3\n" + "\n".join(
                line
                for line in text.splitlines()
                if not any(
                    "schedule=" + arm + " " in line
                    for arm in ("final_only", "deltas", "alternate")
                )
            )

        left, right = focused(base), focused(planned)
        audited = candidate = right
        for n in (2560, 3072, 3584):
            anchor = f"checkpoint_delta_advice through={n}"
            audit = f"checkpoint_patch_audit through={n} verified=6 full=3\n"
            composed = f"checkpoint_composed through={n} wal=512 nodes=2 quantized=3 direct=1\n"
            audited = audited.replace(anchor, audit + anchor)
            candidate = candidate.replace(anchor, composed + audit + anchor)
        candidate = candidate.replace(
            "layout=delta bytes=1024 sha256=f", "layout=delta bytes=1024 sha256=d"
        )
        unplanned = candidate.replace(
            "page_plan_calls=1 page_plan_bytes=8192",
            "page_plan_calls=0 page_plan_bytes=0",
        )
        reports = compare_record_plans(
            audited, candidate, focused=True, unplanned=unplanned
        )
        for mismatch in (candidate, unplanned.replace("sha256=d", "sha256=e", 1)):
            with self.assertRaises(ValueError):
                compare_record_plans(
                    audited, candidate, focused=True, unplanned=mismatch
                )
        self.assertEqual(reports["composed"]["audited_values"], [9] * 3)
        for bad in (
            candidate.replace("checkpoint_patch_audit", "missing", 1),
            candidate.replace("quantized=3", "quantized=5", 1),
            candidate.replace("direct=1", "direct=4", 1),
            candidate.replace("wal=512 nodes", "wal=513 nodes", 1),
            candidate.replace("full=3", "full=4", 1),
            candidate.replace(
                "layout=full bytes=1024 sha256=f", "layout=full bytes=1024 sha256=d"
            ),
            candidate.replace("order_hash=b", "order_hash=c", 1),
        ):
            with self.assertRaises(ValueError):
                compare_record_plans(audited, bad, focused=True, unplanned=unplanned)
        self.assertTrue(
            compare_record_plans(left, right, focused=True)["control"]["focused"]
        )
        with self.assertRaises(ValueError):
            compare_record_plans(left, right)
        for bad in (
            planned,
            right.replace("schedule=regroup", "schedule=other"),
            right.replace("changed=1", "changed=0"),
            right.replace("checkpoint_focused", "missing"),
            right.replace("schedules=3", "schedules=4"),
            right.replace("phase=reopened", "phase=fragmented"),
            right.replace("hits10=100", "hits10=99", 1),
            right.replace("hits100=1200", "hits100=1199"),
            right.replace("p95_ns=3", "p95_ns=0"),
        ):
            with self.assertRaises(ValueError):
                compare_record_plans(left, bad, focused=True)
        edges = planner_log(1, 4096)
        reuse = planner_log(1, 4096, 1)
        result = compare_record_plans(planned, edges, reuse)
        self.assertEqual(result["inherit"]["reader_work"]["inherited"], 3)
        for bad in (
            edges,
            reuse.replace("inherited=1", "inherited=-1", 1),
            reuse.replace("skipped_segments=2", "skipped_segments=1"),
            reuse.replace("captured=0", "captured=1"),
            reuse.replace("resolved=1", "resolved=2"),
            reuse.replace("inherited=1", "inherited=0").replace(
                "inherited=2", "inherited=3"
            ),
            reuse.replace("scan_edges=4096", "scan_edges=0", 1),
            reuse.replace("checkpoint_reader_work", "missing", 1),
            reuse.replace("sha256=f", "sha256=d", 1),
        ):
            with self.assertRaises(ValueError):
                compare_record_plans(planned, edges, bad)
        report = compare_record_plans(base, planned)
        self.assertEqual(report["planned"]["hint_calls"], 3)
        self.assertEqual(report["control"]["delta_io"]["patch"]["reads"], 12)
        for bad in (
            base,
            planned.replace("sha256=f", "sha256=d", 1),
            planned.replace("order_hash=b", "order_hash=c", 1),
            planned.replace("placement_hash=a", "placement_hash=b", 1),
            planned.replace("segment=1 bytes=", "segment=3 bytes=", 1),
            planned.replace("phase=publish", "phase=patch", 1),
            planned.replace("page_plan_bytes=8192", "page_plan_bytes=0", 1),
            planned.replace("wal=512", "wal=513"),
            planned.replace("phase=patch reads=4", "phase=patch reads=0", 1),
            planned.replace("cap=1 captures=4", "cap=3 captures=2"),
        ):
            with self.assertRaises(ValueError):
                compare_record_plans(base, bad)

    def test_paired_logical_scans_require_distinct_paths(self):
        from hbc_replay_cuts import paired_logical_scans

        def receipt():
            events = [("logical_hits", {"count": "10"})]
            for cut in range(1, 5):
                for round_id in range(6):
                    for lane in range(2):
                        hot = (round_id + lane) % 2 == 1
                        missed = int(not hot and cut < 4)
                        events.append(
                            (
                                "logical_scan",
                                dict(
                                    cut=cut,
                                    round=round_id,
                                    hot=str(hot).lower(),
                                    queries=16,
                                    hits=10 - missed,
                                    misses=missed,
                                    score_ns=4,
                                    lookup_ns=1,
                                    elapsed_ns=10,
                                ),
                            )
                        )
            return events

        self.assertEqual(
            paired_logical_scans(receipt(), 16)[0]["pairs"][0]["avoided_fallbacks"], 1
        )
        for index, values in (
            (0, dict(count=0)),
            (1, dict(hot="true")),
            (2, dict(hits=11)),
            (-1, dict(hits=9, misses=1)),
            (4, dict(elapsed_ns=0)),
        ):
            events = receipt()
            events[index][1].update(values)
            with self.assertRaises(ValueError):
                paired_logical_scans(events, 16)

    def test_membership_compaction_keeps_centroid_pass_and_budget_fixed(self):
        from hbc_flatten import check_membership_pair

        control = dict(reserved=131072, centroids=19, scans=18)
        candidate = dict(control, scans=45)
        check_membership_pair(control, candidate)
        for change in (dict(scans=19), dict(centroids=20), dict(reserved=262144)):
            with self.assertRaises(ValueError):
                check_membership_pair(control, dict(candidate, **change))

    def test_retained_node_credits(self):
        from hbc_flatten import node_costs

        record = dict(
            through=4096, enabled=1, used=256, reserved=512, centroids=10, scans=9
        )
        self.assertEqual(node_costs(record, 4096, True)["scans"], 9)
        extended = dict(record, compact=1, scans=16)
        self.assertEqual(node_costs(extended, 4096, True, True)["scans"], 16)
        with self.assertRaises(ValueError):
            node_costs(extended, 4096, True)
        with self.assertRaises(ValueError):
            node_costs(dict(extended, scans=20), 4096, True, True)
        idle = dict(record, used=0, reserved=0, centroids=0, scans=0)
        self.assertEqual(node_costs(idle, 4096, True)["reserved"], 0)
        for changes in (
            dict(reserved=0),
            dict(reserved=255),
            dict(scans=11),
            dict(centroids=22),
            dict(through=4095),
            dict(enabled=0),
            dict(reserved=2**26),
        ):
            with self.assertRaises(ValueError):
                node_costs(dict(record, **changes), 4096, True)
        with self.assertRaises(ValueError):
            node_costs(dict(record, enabled=0), 4096, False)

    def test_suffix_includes_searches_and_rewrite(self):
        def sample(logical):
            lines = [
                "checkpoint_fixture rows=20",
                "checkpoint_order queries=8 boundaries=5 sha256=" + "ab" * 32,
            ]
            for i, cut in enumerate((14, 16, 18, 20)):
                last = i == 3
                for n in range(i + 1):
                    lines.append(
                        f"checkpoint_evicted through={cut} segment={n} pages=4"
                    )
                for n in range(1 if last else i + 2):
                    lines.append(
                        f"checkpoint_search_evicted through={cut} segment={n} pages=4 bytes=16384"
                    )
                if not last:
                    kind = "base" if logical else "quantized_directory"
                    lines.append(
                        f"checkpoint_component layout=delta through={cut} kind={kind} bytes=30"
                    )
                tag = "flatten" if last else "layout layout=delta"
                lines.extend(
                    [
                        f"checkpoint_{tag} through={cut} written=30 build_ns=10 publish_ns=4",
                        f"checkpoint_cold through={cut} reads=2 read_bytes=8192 write_bytes=4096 wall_ns=14",
                        f"checkpoint_after_publish through={cut} collapsed={str(last).lower()} logical_only={str(logical and not last).lower()} queries=8 ns=5 reads=1 read_bytes=4096",
                        f"checkpoint_suffix_warm through={cut} queries=32 p95_ns=4",
                        "checkpoint_device arm=delta phase=suffix_warm reads=0 read_bytes=0",
                    ]
                )
            lines.extend(
                [
                    "checkpoint_suffix arm=delta apply_ns=10 wal=90 reopen_ns=10 written=120 build_ns=40 publish_ns=16 recall_hits=740 recall_total=800",
                    "1 passed; 0 skipped; 0 failed; 0 leaked.",
                ]
            )
            return "\n".join(lines)

        a, b = sample(False), sample(True)
        replay = a.replace(
            "checkpoint_flatten through=20",
            "checkpoint_flatten through=20 deferred_patches=2",
        ).replace("reads=2 read_bytes=8192", "reads=2 writes=1 read_bytes=8192")
        replay += (
            "\ncheckpoint_suffix_restart through=18 ns=5 pending=false\ncheckpoint_flatten_hash through=20 bytes=30 sha256="
            + "ab" * 32
        )
        for phase in (
            "overlay",
            "topology",
            "scans",
            "directory",
            "seal_readers_publish",
        ):
            counters = (
                "reads=2 read_bytes=8192 writes=1 write_bytes=4096"
                if phase == "overlay"
                else "reads=0 read_bytes=0 writes=0 write_bytes=0"
            )
            replay += f"\ncheckpoint_flatten_phase through=20 phase={phase} {counters}"
        replica = (
            replay + "\ncheckpoint_replica sequence=20 attempts=2 hits=1 encoded=9"
        )
        self.assertEqual(
            compare_replicas(replay, replica)["replica"]["reuse"]["hits"], "1"
        )
        for bad in (
            replay,
            replica.replace("hits=1", "hits=0"),
            replica.replace("sequence=20", "sequence=19"),
            replica.replace("bytes=30 sha256=ab", "bytes=30 sha256=cc"),
            replica.replace("phase=scans", "phase=overlay"),
        ):
            with self.assertRaises(ValueError):
                compare_replicas(replay, bad)
        planned = (
            replay.replace("deferred_patches=2", "deferred_patches=2 scan_plan_calls=1")
            + "\ncheckpoint_flatten_advice through=20 topology_calls=1 directory_calls=1"
        )
        self.assertEqual(
            compare_replicas(replay, planned, planned=True)["planned"]["patches"], 2
        )
        plain = (
            replay.replace("deferred_patches=2", "deferred_patches=0")
            + "\ncheckpoint_flatten_advice through=20 topology_calls=0 directory_calls=0"
        )
        off = "".join(
            f"\ncheckpoint_delta_advice through={cut} page_plan_calls=0 page_plan_bytes=0"
            for cut in (14, 16, 18)
        )
        on = off.replace("calls=0 page_plan_bytes=0", "calls=1 page_plan_bytes=8192")
        arms = (plain + off, plain + on, planned + off)
        self.assertEqual(4, len(checkpoint_matrix(*arms, planned + on)))
        for invalid in (
            planned + off,
            planned + on.replace("through=16 page_plan", "through=14 page_plan"),
            plain + on,
            planned.replace("bytes=30 sha256=ab", "bytes=30 sha256=cc") + on,
        ):
            with self.assertRaises(ValueError):
                checkpoint_matrix(*arms, invalid)

        with self.assertRaises(ValueError):
            compare_replicas(
                replay,
                planned.replace("directory_calls=1", "directory_calls=0"),
                planned=True,
            )
        dropped = (
            "checkpoint_suffix arm=full inserted=10\n"
            + planned
            + "\ncheckpoint_flatten_interrupt sequence=20 topology_interrupts=1 topology_resumed=0 scan_interrupts=1 scan_resumed=0"
        )
        resumed = (
            dropped.replace("resumed=0", "resumed=1")
            .replace("topology_calls=1", "topology_calls=2")
            .replace("scan_plan_calls=1", "scan_plan_calls=2")
        )
        self.assertIn("resume", compare_interruptions(replay, dropped, resumed))
        for bad in (
            dropped,
            resumed.replace("sequence=20", "sequence=19"),
            resumed.replace("scan_resumed=1", "scan_resumed=2"),
            resumed.replace("arm=full", "arm=other"),
        ):
            with self.assertRaises(ValueError):
                compare_interruptions(replay, dropped, bad)
        control = suffix_costs(a, False)
        candidate = suffix_costs(b, True)
        self.assertEqual(control["identity"], candidate["identity"])
        self.assertEqual(candidate["totals"]["checkpoint_ns"], 56)
        self.assertEqual(candidate["totals"]["search_reads"], 4)
        restart = "\ncheckpoint_suffix_restart through=18 ns=4 pending=true"
        resumed = suffix_costs(b + restart, True)
        self.assertNotEqual(resumed["identity"], control["identity"])
        self.assertEqual(resumed["suffix_restart_ns"], 4)
        cold = "\ncheckpoint_cold_restart through=18 ns=7 reads=3 read_bytes=12288 writes=0 write_bytes=0"
        measured = suffix_costs(b + restart + cold, True)
        self.assertNotEqual(measured["identity"], resumed["identity"])
        digest = "\ncheckpoint_flatten_hash through=20 bytes=30 sha256=" + "cd" * 32
        hashed = suffix_costs(b + restart + cold + digest, True)
        self.assertNotEqual(measured["identity"], hashed["identity"])
        from hbc_compose import lifecycle_trial

        chain = (
            (b + restart + cold + digest)
            .replace("rows=20", "rows=4096 dims=1536 db_policy=true")
            .replace("kind=base bytes=30", "kind=base entries=1 bytes=30")
            .replace(
                "written=30 build_ns",
                "patches=1 patch_attempts=0 wal=20 readers_ns=3 written=30 build_ns",
            )
            .replace(
                "checkpoint_flatten through=20 patches=1 patch_attempts=0 wal=20",
                "checkpoint_flatten through=20 wal=30",
            )
        )
        for n, cut in enumerate((14, 16, 18, 20)):
            chain += f"\ncheckpoint_reader through={cut} open_ns=0 blocks_ns=1 scan_ns=2 debt_ns=0"
            if n < 3:
                chain += f"\ncheckpoint_patch_audit through={cut} verified=1 full=1\ncheckpoint_delta_advice through={cut} page_plan_calls=0 page_plan_bytes=0\ncheckpoint_composed through={cut} wal=20 nodes=0 quantized=1 direct=1"
            chain = chain.replace(f"through={cut} ", f"through={3904 + n * 64} ")
        total = lifecycle_trial(chain, "direct-logical")["checkpoint_restart_search"]
        self.assertEqual(total, dict(ns=83, reads=15, read_bytes=61440))
        captured = chain + "".join(
            f"\ncheckpoint_scan_costs through={cut} captured=1 resolved=0 checked=1"
            for cut in (3904, 3968, 4032)
        )
        resolved = captured.replace("captured=1 resolved=0", "captured=0 resolved=1")
        for arm, log in (("direct-capture", captured), ("direct-resolve", resolved)):
            self.assertEqual(len(lifecycle_trial(log, arm)["scan_costs"]), 3)
            for bad in (
                chain,
                log.replace("checked=1", "checked=2", 1),
                resolved if log == captured else captured,
            ):
                with self.assertRaises(ValueError):
                    lifecycle_trial(bad, arm)
        for old, new in (
            ("scan_ns=2 debt_ns=0", "scan_ns=4 debt_ns=0"),
            ("wal=90", "wal=91"),
            ("verified=1", "verified=0"),
            ("full=1", "full=2"),
            ("direct=1", "direct=2"),
            ("pending=true", "pending=false"),
        ):
            with self.assertRaises(ValueError):
                lifecycle_trial(chain.replace(old, new, 1), "direct-logical")

        with self.assertRaises(ValueError):
            suffix_costs(
                b + restart + cold + digest.replace("bytes=30", "bytes=31"), True
            )

        self.assertEqual(
            measured["cold_restart"]["through_first_wave"],
            {"ns": 12, "reads": 4, "read_bytes": 16384},
        )
        for bad in (
            cold + cold,
            cold.replace("through=18", "through=16"),
            cold.replace("ns=7", "ns=1"),
            cold.replace("reads=3", "reads=0"),
        ):
            with self.assertRaises(ValueError):
                suffix_costs(b + restart + bad, True)

        def inputs(size, calls):
            hint = f"\ncheckpoint_suffix_prime through=18 mode=inputs bytes={size} calls={calls}"
            return suffix_costs(b + restart + hint, True, prime="inputs")

        self.assertEqual(inputs(8192, 1)["identity"], resumed["identity"])
        for size, calls in (
            (0, 0),
            (8193, 1),
            (8192, 2),
            (270336 + 4096, 1),
            (4198400, 32),
        ):
            with self.assertRaises(ValueError):
                inputs(size, calls)
        for mode in ("codes", "ranges", "demand"):
            event = f"\ncheckpoint_suffix_prime through=18 mode={mode} bytes=16384 calls=2 spans=3 leaves=2"
            log = b + restart + event
            if mode == "demand":
                with self.assertRaises(ValueError):
                    suffix_costs(log, True, prime=mode)
                log += "\ncheckpoint_suffix_trigger through=18 kind=base"
                with self.assertRaises(ValueError):
                    suffix_costs(
                        log.replace("kind=base", "kind=unrelated"), True, prime=mode
                    )
            self.assertEqual(
                suffix_costs(log, True, prime=mode)["identity"], resumed["identity"]
            )
            for field, value in (
                ("spans=3", "spans=1"),
                ("leaves=2", "leaves=1025"),
                ("bytes=16384 calls", "bytes=16385 calls"),
                ("calls=2", "calls=3"),
            ):
                with self.assertRaises(ValueError):
                    suffix_costs(log.replace(field, value), True, prime=mode)
        for mode, n in (("base", 1), ("deltas", 3)):
            event = f"\ncheckpoint_suffix_prime through=18 mode={mode} bytes={n * 16384} calls={n}"
            log = b + restart + event
            self.assertEqual(
                suffix_costs(log, True, prime=mode)["identity"], resumed["identity"]
            )
            with self.assertRaises(ValueError):
                suffix_costs(log, True)
            for invalid in (
                b + restart,
                b + event,
                log + event,
                log.replace("calls=", "calls=4"),
                log.replace(f"bytes={n * 16384} calls", "bytes=1 calls"),
                log.replace("mode=" + mode, "mode=unknown"),
            ):
                with self.assertRaises(ValueError):
                    suffix_costs(invalid, True, prime=mode)
        for invalid in (
            a,
            b + restart.replace("pending=true", "pending=false"),
            b + restart.replace("through=18", "through=16"),
            b.replace("wall_ns=14", "wall_ns=15", 1),
            b.replace("through=20 queries=32", "through=16 queries=32"),
            b.replace("checkpoint_search_evicted", "missing", 1),
            b.replace("written=120", "written=90"),
            b.replace("collapsed=true", "collapsed=false"),
        ):
            with self.assertRaises(ValueError):
                suffix_costs(invalid, True)

    def test_private_row_receipt_counts_scalar_and_buffered_reads(self):
        from hbc_flatten import private_reads

        row = dict(through=4096, enabled=1, batches=2, hits=6, bytes=65536, scalar=3)
        self.assertEqual(private_reads(row, 4096, True)["entries"], 11)
        for change in (
            dict(enabled=0),
            dict(through=3840),
            dict(batches=0),
            dict(hits=1),
            dict(hits=257),
            dict(bytes=2097153),
            dict(scalar=-1),
        ):
            with self.assertRaises(ValueError):
                private_reads(row | change, 4096, True)
        with self.assertRaises(ValueError):
            private_reads(row | dict(enabled=0), 4096, False)

    def test_topology_screen_requires_exposure_and_equivalent_rewrites(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from hbc_flatten import summarize as screen

        def receipt(evict, planned):
            lines = [
                "/fixture: OK",
                "253:16 riops=300 wiops=max",
                "checkpoint_fixture rows=4096",
                "checkpoint_order queries=8 boundaries=5 sha256=" + "aa" * 32,
                "checkpoint_flatten_hash through=4096 bytes=128 sha256=" + "bb" * 32,
                "checkpoint_suffix arm=delta inserted=256 recall_hits=780 recall_total=800",
                "checkpoint_flatten through=4096 build_ns=10 publish_ns=2 node_reuse_hits=0 node_reuse_peak_bytes=0 deferred_patches=1 wal=16 written=128 window_calls=0 window_entries=0 window_bytes=0 scan_plan_calls=1 scan_plan_bytes=8192",
                "checkpoint_flatten_advice through=4096 topology_calls=1 topology_bytes=8192 directory_calls=1 directory_bytes=8192",
                f"checkpoint_topology_inputs through=4096 enabled={planned} ranges={planned * 3}",
                f"checkpoint_cold through=4096 reads={6 - planned} read_bytes=40960 writes=5 write_bytes=20480 wall_ns=12",
                "1 passed; 0 skipped; 0 failed; 0 leaked.",
            ]
            for i in range(4):
                lines.append(
                    f"checkpoint_evicted through=4096 pages=1 bytes=4096 segment={i}"
                )
            if evict:
                lines.append("checkpoint_topology_refault through=4096 pages=4")
            for phase in (
                "overlay",
                "topology",
                "scans",
                "directory",
                "seal_readers_publish",
            ):
                reads = 2 - planned if phase == "topology" else 1
                lines.append(
                    f"checkpoint_flatten_phase through=4096 phase={phase} reads={reads} read_bytes=8192 writes=1 write_bytes=4096"
                )
            return "\n".join(lines) + "\n"

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "binary.sha256").write_text("ab" * 32)
            (root / "profile").write_text("topology")
            for n in (1, 2):
                for arm in ("evicted", "retained"):
                    for planned in (0, 1):
                        name = arm + ("inputs" if planned else "")
                        (root / f"{n}-{name}.log").write_text(
                            receipt(arm == "evicted", planned)
                        )
            result = screen(root)
            self.assertEqual(result["inactive"], [])
            self.assertTrue(result["beats_controls"]["evicted"]["topology_reads"])
            self.assertFalse(result["beats_controls"]["retained"]["wall_ns"])
            path = root / "2-evictedinputs.log"
            original = path.read_text()
            path.write_text(original.replace("ranges=3", "ranges=0"))
            self.assertIn(path.name + ":borrowed_ranges", screen(root)["inactive"])
            for bad in (
                original.replace("bb" * 32, "cc" * 32),
                original.replace("enabled=1", "enabled=0"),
                original.replace("topology_refault", "scan_refault"),
            ):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    screen(root)

            (root / "profile").write_text("overlay")
            for n in (1, 2):
                for arm in ("shipping", "overlay", "combined", "all"):
                    planned = int(arm in ("combined", "all"))
                    overlay = int(arm in ("overlay", "all"))
                    data = receipt(False, 0)
                    if not planned:
                        data = data.replace("deferred_patches=1", "deferred_patches=0")
                        for kind in ("topology", "directory", "scan_plan"):
                            data = data.replace(
                                f"{kind}_calls=1 {kind}_bytes=8192",
                                f"{kind}_calls=0 {kind}_bytes=0",
                            )
                    data = data.replace(
                        "checkpoint_flatten_advice ",
                        f"checkpoint_flatten_advice overlay_calls={overlay} overlay_bytes={8192 * overlay} ",
                    )
                    (root / f"{n}-{arm}.log").write_text(data)
            self.assertEqual([], screen(root)["inactive"])
            active = root / "2-all.log"
            saved = active.read_text()
            active.write_text(
                saved.replace(
                    "overlay_calls=1 overlay_bytes=8192",
                    "overlay_calls=0 overlay_bytes=0",
                )
            )
            self.assertEqual(["2-all.log:overlay"], screen(root)["inactive"])
            for reason in ("overlay_calls=0 overlay_bytes=8192", "overlay_calls=1", ""):
                active.write_text(
                    saved.replace("overlay_calls=1 overlay_bytes=8192", reason)
                )
                with self.assertRaises(ValueError):
                    screen(root)

            (root / "profile").write_text("private")
            (root / "prefix").write_text("3840")
            for n in (1, 2):
                for label in ("scalar", "batched"):
                    line = (
                        "enabled=0 scalar=4 hits=0 batches=0 bytes=0"
                        if label == "scalar"
                        else "enabled=1 scalar=1 hits=2 batches=1 bytes=65536"
                    )
                    (root / f"{n}-{label}.log").write_text(
                        receipt(False, 0)
                        + f"checkpoint_cold_rows through=4096 {line}\n"
                    )
            self.assertEqual(screen(root)["inactive"], [])
            path = root / "2-batched.log"
            data = path.read_text()
            for bad in (
                data.replace("scalar=1", "scalar=2"),
                data.replace("deferred_patches=1", "deferred_patches=2"),
            ):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    screen(root)
            path.write_text(
                data.replace(
                    "scalar=1 hits=2 batches=1 bytes=65536",
                    "scalar=4 hits=0 batches=0 bytes=0",
                )
            )
            self.assertEqual(screen(root)["inactive"], ["2-batched.log:private_hits"])
            (root / "profile").write_text("mixed")
            for n in (1, 2):
                for label, enabled in (("separate", 0), ("mixed", 1)):
                    used = 1 + enabled
                    text = receipt(False, 0).replace(
                        "window_calls=0 window_entries=0 window_bytes=0 scan_plan_calls=1 scan_plan_bytes=8192",
                        f"window_calls=1 window_entries={used} window_bytes=4096 scan_plan_calls=0 scan_plan_bytes=0",
                    )
                    (root / f"{n}-{label}.log").write_text(
                        text
                        + f"checkpoint_cold_rows through=4096 enabled=0 scalar={4 - enabled} hits=0 batches=0 bytes=0\n"
                        f"checkpoint_mixed through=4096 enabled={enabled} calls=1 used={used} plain={enabled} crossed={enabled} bytes=4096\n"
                    )
            self.assertEqual(screen(root)["inactive"], [])
            path = root / "2-mixed.log"
            data = path.read_text()
            for bad in (
                data.replace("crossed=1", "crossed=2"),
                data.replace("plain=1", "plain=0"),
                data.replace("scalar=3", "scalar=4"),
                data.replace("bb" * 32, "cc" * 32),
            ):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    screen(root)
            path.write_text(data.replace("crossed=1", "crossed=0"))
            self.assertEqual(screen(root)["inactive"], ["2-mixed.log:no_crossing"])

    def test_refault_proof_requires_all_pages_and_output_digest(self):
        from hbc_flatten import refault_proof

        text = "checkpoint_evicted through=42 pages=15 bytes=61440 segment=0\ncheckpoint_evicted through=42 pages=12 bytes=49152 segment=1\n"
        marker = "checkpoint_scan_refault through=42 pages=27\n"
        digest = "checkpoint_flatten_hash through=42 bytes=128 sha256=" + "ab" * 32

        def proof(log, evicted=True):
            return refault_proof(log, {"through": 42}, {"written": 128}, evicted)

        self.assertEqual(proof(text + marker + digest), proof(text + digest, False))
        for bad in (
            text + digest,
            text + marker,
            text + marker + marker + digest,
            text + marker.replace("27", "26") + digest,
            text + marker + digest.replace("128", "129"),
        ):
            with self.assertRaises(ValueError):
                proof(bad)
        with self.assertRaises(ValueError):
            proof(text + marker + digest, False)

        topology = marker.replace("scan", "topology")
        self.assertEqual(
            proof(text + digest, False),
            refault_proof(
                text + topology + digest,
                {"through": 42},
                {"written": 128},
                True,
                "topology",
            ),
        )
        with self.assertRaises(ValueError):
            proof(text + topology + marker + digest)
        centroid = marker.replace("scan", "centroid")
        self.assertEqual(
            proof(text + digest, False),
            refault_proof(
                text + centroid + digest,
                {"through": 42},
                {"written": 128},
                True,
                "centroid",
            ),
        )
        with self.assertRaises(ValueError):
            proof(text + marker + centroid + digest)

    def test_stream_proves_extra_advice_and_counts_output_io(self):
        from hbc_stream import measure

        log = (
            "1/1 test...checkpoint_device arm=paired phase=output reads=4 writes=1 read_bytes=16384 write_bytes=12288\n"
            "checkpoint_device arm=paired phase=stage reads=2 writes=0 read_bytes=8192 write_bytes=0\n"
            "checkpoint_stream arm=paired count=8491 variants=64 padding=128 bytes=900000000 node_advice=0 scan_advice=34783232 output_ns=60 stage_ns=40 admitted=80000\n"
            "checkpoint_stream_credit elastic=true bytes=2314240\n"
            "1 passed; 0 skipped; 0 failed; 0 leaked.\n"
        )
        row = measure(log, True, True)
        self.assertEqual((6, 100), (row["total_reads"], row["total_ns"]))
        for bad in (
            log.replace("34783232", "33554432"),
            log.replace("2314240", "0"),
            log.replace("variants=64", "variants=1"),
            log.replace("phase=output", "phase=other"),
            log + log,
        ):
            with self.assertRaises(ValueError):
                measure(bad, True, True)

    def test_centroid_costs_are_nested_in_topology(self):
        from hbc_flatten import centroid_costs

        cold = dict(
            through=42, wall_ns=12, phases={"topology": dict(reads=5, read_bytes=20480)}
        )
        row = dict(
            through=42,
            enabled=1,
            ranges=4,
            calls=1,
            hint_bytes=8192,
            reads=4,
            read_bytes=16384,
            wall_ns=10,
        )
        self.assertEqual(row, centroid_costs(row, cold, True))
        for change in (
            dict(through=41),
            dict(enabled=0),
            dict(reads=6),
            dict(read_bytes=24576),
            dict(hint_bytes=1),
            dict(wall_ns=14),
        ):
            with self.assertRaises(ValueError):
                centroid_costs(row | change, cold, True)

    def test_rewrite_phases_must_balance_and_match_the_boundary(self):
        from hbc_flatten import phase_costs

        cold = {
            "through": 4096,
            "reads": 5,
            "read_bytes": 20480,
            "writes": 0,
            "write_bytes": 0,
        }
        log = "\n".join(
            f"checkpoint_flatten_phase through=4096 phase={name} reads=1 read_bytes=4096 writes=0 write_bytes=0"
            for name in (
                "overlay",
                "topology",
                "scans",
                "directory",
                "seal_readers_publish",
            )
        )
        self.assertEqual(phase_costs(log, cold)["directory"]["reads"], 1)
        for old, new in (
            ("reads=1", "reads=0"),
            ("through=4096", "through=4080"),
            ("phase=topology", "phase=overlay"),
            ("writes=0", "writes=-1"),
        ):
            with self.subTest(field=old), self.assertRaises(ValueError):
                phase_costs(log.replace(old, new, 1), cold)

    def test_mixed_checkpoint_boundaries(self):
        from hbc_lifecycle import mixed_checkpoint

        lines = [
            "checkpoint_fixture rows=4",
            "checkpoint_cold reads=999",
            "checkpoint_rows promotion_limit=4",
        ]
        for i in range(1, 5):
            lines.extend(
                [
                    f"checkpoint_evicted through={i} pages=1 segment=0",
                    f"checkpoint_cold through={i} reads=2 writes=3 read_bytes=4 write_bytes=5 wall_ns=6",
                    f"checkpoint_reader through={i} blocks_ns=1 scan_ns=2 debt_ns=3",
                    f"checkpoint_layout layout=rows through={i} wal=1 written=1 manifests=1",
                    f"checkpoint_component layout=rows kind=quantized_directory through={i} entries=1",
                ]
            )
        lines.extend(
            [
                "passage_restart_stage phase=dense_row_debt elapsed_ns=2 reads=3 bytes=4096",
                "checkpoint_suffix arm=rows recall_hits=1 recall_total=2 reopen_ns=3",
                "checkpoint_order queries=1 boundaries=5 sha256=" + "a" * 64,
                "1 passed; 0 skipped; 0 failed; 0 leaked.",
            ]
        )
        log = "\n".join(lines)
        self.assertEqual(mixed_checkpoint(log)["device"]["reads"], 8)
        self.assertEqual(mixed_checkpoint(log)["reopen_debt"]["reads"], 3)
        self.assertEqual(mixed_checkpoint(log)["reader"]["debt_ns"], 12)
        self.assertIsNone(mixed_checkpoint(log)["recovery"])
        captured = log.replace(
            "checkpoint_suffix",
            "checkpoint_device arm=rows phase=reopen reads=5 writes=0 read_bytes=128 write_bytes=0\n"
            "checkpoint_device arm=rows phase=reopened_search reads=7 writes=0 read_bytes=256 write_bytes=0\n"
            "checkpoint_reopened_search probes=1 ns=15 proof=true staged=true\ncheckpoint_suffix",
        )
        recovery = mixed_checkpoint(captured)["recovery"]
        self.assertEqual(recovery["combined"]["reads"], 20)
        self.assertEqual(recovery["combined"]["wall_ns"], 42)
        for bad in ("probes=0", "proof=missing", "phase=missing", "reads=-1"):
            key = bad.split("=")[0]
            target = {
                "probes": "1",
                "proof": "true",
                "phase": "reopened_search",
                "reads": "7",
            }[key]
            with self.assertRaises(ValueError):
                mixed_checkpoint(captured.replace(f"{key}={target}", bad))
        for before, after in (
            ("pages=1", "pages=0"),
            ("segment=0", "segment=1"),
            ("entries=1", "entries=0"),
            ("manifests=1", "manifests=0"),
            ("through=1", "through=5"),
            ("boundaries=5", "boundaries=4"),
        ):
            with self.assertRaises(ValueError):
                mixed_checkpoint(log.replace(before, after, 1))

    def test_transition_checks_reopen_and_order(self):
        from hbc_lifecycle import compare_transition, row_transition

        lines = [
            "checkpoint_fixture rows=100",
            "checkpoint_order boundaries=5 queries=8 sha256=" + "ab" * 32,
        ]
        lines.extend(
            f"checkpoint_evicted through=100 pages=2 segment={i}" for i in range(4)
        )
        lines.extend(
            f"checkpoint_layout layout=rows through={70 + 10 * i} wal=1 written=2 manifests={int(i == 3)}"
            for i in range(4)
        )
        lines.extend(
            [
                "checkpoint_reader through=100 debt_ns=2",
                "checkpoint_cold through=100 reads=3 read_bytes=12288 writes=2 write_bytes=8192 wall_ns=40",
                "checkpoint_transition through=100 prefix=0 manifests=1 wal=1 written=2 debt_ns=2",
                "passage_restart_stage phase=dense_row_debt elapsed_ns=5 reads=1 bytes=4096",
                "checkpoint_suffix arm=rows reopen_ns=100 recall_hits=8 recall_total=10",
                "1 passed; 0 skipped; 0 failed; 0 leaked.",
            ]
        )
        log = "\n".join(lines)
        a = row_transition(log)
        b = row_transition(
            log.replace("prefix=0", "prefix=4").replace(
                "reopen_ns=100", "reopen_ns=105"
            )
        )
        self.assertFalse(compare_transition(a, b)["reopen_within_5pct"])
        self.assertTrue(compare_transition(a, b)["no_deferred_reads"])
        for key in ("reads", "bytes"):
            b["reopen_debt"][key] += 1
            self.assertFalse(compare_transition(a, b)["no_deferred_reads"])
            b["reopen_debt"][key] -= 1
        with self.assertRaisesRegex(ValueError, "missing forced rescan"):
            compare_transition(a, a)
        b["order"]["queries"] = "7"
        with self.assertRaisesRegex(ValueError, "unmatched transition order"):
            compare_transition(a, b)
        with self.assertRaisesRegex(ValueError, "missing classic prefix"):
            row_transition(log.replace("segment=0", "segment=1"))

    def test_cold_chain_accounting(self):
        lines = [
            "checkpoint_fixture rows=20",
            "checkpoint_order boundaries=5 queries=8 sha256=" + "af" * 32,
        ]
        for n in range(1, 5):
            cut = 4 + 4 * n
            lines.extend(
                f"checkpoint_evicted through={cut} segment={i} pages=10"
                for i in range(n)
            )
            lines.extend(
                f"checkpoint_chain through={cut} phase={phase} reads=1 read_bytes=4096 writes=0 write_bytes=0"
                for phase in ("patch", "scan_and_seal", "readers", "publish")
            )
            lines.extend(
                [
                    f"checkpoint_cold through={cut} wall_ns=10 reads=4 read_bytes=16384 writes=0 write_bytes=0",
                    f"checkpoint_layout layout=delta through={cut} written=64",
                ]
            )
        lines.append("1 passed; 0 skipped; 0 failed; 0 leaked.")
        log = "\n".join(lines)
        self.assertEqual(cold_chain(log)["phases"]["patch"]["read_bytes"], 16384)

        def receipt(pad, hits):
            layout = log.replace(
                "written=64",
                f"written={64 + pad} wal=10 scan_edge_bytes={4096 if pad else 0}",
            )
            return (
                layout
                + "\n"
                + "\n".join(
                    [
                        *(
                            f"checkpoint_members through={cut} checked=8 hints={hits} discovery_ns=10 padding_bytes={pad} tight=true"
                            for cut in (8, 12, 16, 20)
                        ),
                        f"checkpoint_suffix arm=delta written={256 + 4 * pad} wal=40 reopen_ns=27 recall_hits=9 recall_total=10",
                        *(
                            f"checkpoint_device arm=delta phase={phase} reads=2 read_bytes=8192 writes=0 write_bytes=0"
                            for phase in ("reopen", "reopened_search")
                        ),
                    ]
                )
            )

        base, paired, hinted = (
            member_chain(receipt(p, h)) for p, h in ((0, 0), (8, 0), (8, 2))
        )
        from hbc_compose import validated

        control = (
            receipt(0, 0)
            .replace("wal=10", "wal=1600 direct_node_bytes=0")
            .replace("wal=40 ", "wal=6400 ")
        )
        bypass = control.replace("direct_node_bytes=0", "direct_node_bytes=100")
        trials = [control, bypass, bypass, control]
        checks = isolated_node_trials(trials)
        self.assertFalse(any(checks["both_beat_both"].values()))
        with self.assertRaisesRegex(ValueError, "missing direct node treatment"):
            isolated_node_trials([control, bypass, control, bypass])
        with self.assertRaisesRegex(ValueError, "changed repeat order"):
            isolated_node_trials(
                [*trials[:2], *(r.replace("af" * 32, "bc" * 32) for r in trials[2:])]
            )
        with self.assertRaisesRegex(ValueError, "invalid node charge"):
            isolated_node_trials(
                [control, bypass.replace("bytes=100", "bytes=101"), bypass, control]
            )
        raw = receipt(0, 0).replace(
            "written=64", "patch_attempts=0 patches=5 written=64"
        )
        for cut in (8, 12, 16, 20):
            raw += f"\ncheckpoint_component layout=delta through={cut} kind=quantized_directory entries=1 bytes=64\ncheckpoint_patch_audit through={cut} verified=5 full=0\ncheckpoint_delta_advice through={cut} page_plan_calls=0 page_plan_bytes=0\ncheckpoint_composed through={cut} wal=10 nodes=2 quantized=3 direct=0"
        self.assertEqual(validated(raw, "compose")["quantized"], 12)
        self.assertEqual(validated(raw, "compose")["scan_directory_bytes"], 256)
        with self.assertRaises(ValueError):
            validated(
                raw.replace("entries=1 bytes=64", "entries=1 bytes=32", 1), "compose"
            )
        with self.assertRaises(ValueError):
            validated(raw, "direct")
        with self.assertRaises(ValueError):
            validated(raw.replace("direct=0", "direct=1"), "direct")
        for old, new in (
            ("verified=5", "verified=4"),
            ("nodes=2", "nodes=3"),
            ("wal=10 nodes", "wal=12 nodes"),
            ("page_plan_calls=0", "page_plan_calls=1"),
            ("composed through=8", "composed through=12"),
        ):
            with self.assertRaises(ValueError):
                validated(raw.replace(old, new, 1), "compose")
        with self.assertRaises(ValueError):
            validated(raw, "control")
        self.assertTrue(compare_members(base, paired, hinted)["diagnostic_only"])
        self.assertEqual(hinted["member_hits"], 8)
        self.assertEqual(hinted["checkpoint_reads"], 16)
        for field, value in (
            ("member_hits", 0),
            ("checked_by_cut", [1] * 4),
            ("segment_by_cut", [99] * 4),
            ("recall", [(8, 10)]),
            ("tight", "false"),
        ):
            with self.subTest(field=field), self.assertRaises(ValueError):
                compare_members(base, paired, {**hinted, field: value})
        for old, new in (
            ("hints=2", "hints=9"),
            ("through=8 checked", "through=12 checked"),
            ("phase=reopened_search", "phase=wrong"),
        ):
            with self.assertRaises(ValueError):
                member_chain(receipt(8, 2).replace(old, new, 1))
        hints = "checkpoint_apply arm=delta through=8\ncheckpoint_prime through=8 calls=1 bytes=4100\ncheckpoint_apply arm=rows through=8\ncheckpoint_prime through=8 calls=8 bytes=65536\n"
        self.assertEqual(cold_chain(hints + log)["hint_calls"], 1)
        grouped = hints.replace("bytes=4100", "bytes=4100 grouped=3")
        self.assertEqual(cold_chain(grouped + log)["planned_neighbors"], 3)
        tagged = (
            grouped
            + "checkpoint_suffix arm=delta recall_hits=10 recall_total=20\n"
            + log
        )
        a = cold_chain(
            tagged.replace("written=64", "wal=1600 written=64 direct_node_bytes=0")
        )
        b = cold_chain(
            tagged.replace("written=64", "wal=1600 written=65 direct_node_bytes=100")
        )
        checks = compare_node_budget(a, b)
        self.assertFalse(checks["lower_physical_reads"])
        self.assertTrue(checks["segment_growth_below_5pct"])
        b["direct_by_cut"][0] += 1
        with self.assertRaisesRegex(ValueError, "invalid node charge"):
            compare_node_budget(a, b)
        b["recall"] = [(9, 20)]
        with self.assertRaisesRegex(ValueError, "unmatched node trial recall"):
            compare_node_budget(a, b)
        with self.assertRaisesRegex(ValueError, "negative grouped"):
            cold_chain(grouped.replace("grouped=3", "grouped=-1") + log)
        with self.assertRaisesRegex(ValueError, "invalid delta hints"):
            cold_chain(hints.replace("bytes=4100", "bytes=262145") + log)
        for old, new, reason in (
            ("segment=3", "segment=2", "eviction"),
            ("phase=patch", "phase=publish", "missing phase"),
            ("reads=4", "reads=5", "accounting"),
            ("boundaries=5", "boundaries=4", "order proof"),
        ):
            with self.assertRaisesRegex(ValueError, reason):
                cold_chain(log.replace(old, new, 1))

    def test_linux_thread_attribution_requires_complete_search_and_apply_samples(self):
        log = receipt()
        self.assertIsNone(summarize(log)["defaults"]["thread_charges"])
        counters = "read_bytes=1024 write_bytes=512 major=1"
        for arm in ("defaults", "rows"):
            for n in (10, 12, 14, 16, 20):
                for phase in ("capture", "mutation", "persist"):
                    log += f"\ncheckpoint_thread arm={arm} through={n} phase={phase} cpu_ns=4 {counters}"
        log += (
            f"\ncheckpoint_thread arm=rows through=16 phase=worker cpu_ns=5 {counters}"
        )
        for line in log.splitlines():
            if line.startswith("checkpoint_search ") and " probes=0 " not in line:
                log += (
                    "\ncheckpoint_probe_io "
                    + " ".join(line.split()[1:4])
                    + " "
                    + counters
                )
        report = summarize(log)
        self.assertIsNone(report["defaults"]["thread_charges"]["observed_workers"])
        rows = report["rows"]["thread_charges"]
        self.assertEqual(rows["observed_workers"][0]["through"], 16)
        self.assertEqual(rows["apply"]["mutation"][-1]["read_bytes"], 1024)
        self.assertEqual(rows["search"]["ingest"][0]["major"], 1)
        for old, new, why in (
            ("checkpoint_probe_io ", "lost ", "incomplete search"),
            ("through=12 phase=capture", "through=10 phase=capture", "missing apply"),
            ("read_bytes=1024", "read_bytes=1", "thread units"),
        ):
            with self.assertRaisesRegex(ValueError, why):
                summarize(log.replace(old, new, 1))

    def test_split_indexing_and_concurrent_reader_fetches(self):
        log = receipt()
        for arm in ("defaults", "rows"):
            for n in (10, 12, 14, 16, 20):
                before = f"checkpoint_apply arm={arm} through={n} searchable={n}"
                reader = 0 if n == 10 else 40
                stage = f"checkpoint_apply_stage arm={arm} through={n} capture_ns=100000 mutate_ns=2000000 persist_ns=400000 caller_fetches=12 reader_fetches={reader} other_fetches=3 reader_queries={int(n > 10)}"
                log = log.replace(
                    before,
                    f"{stage}\n{before} ns=2500000 external_fetches={15 + reader}",
                )
        samples = summarize(log)["rows"]["apply_stages"]
        self.assertEqual(len(samples), 4)
        self.assertEqual(sum(r["caller_fetches"] for r in samples), 48)
        for key in (
            "reader_fetches=40",
            "other_fetches=3",
            "persist_ns=400000",
            "reader_queries=1",
        ):
            with self.assertRaisesRegex(ValueError, "inconsistent apply accounting"):
                summarize(log.replace(key, key.split("=")[0] + "=0", 1))
        with self.assertRaisesRegex(ValueError, "wrong cumulative"):
            summarize(log.replace("apply_ns=10000000", "apply_ns=10000001", 1))

    def test_worker_costs_follow_fragmentation_window(self):
        log = receipt()
        for arm in ("rows", "defaults"):
            log += f"\ncheckpoint_search arm={arm} phase=building probes=20 p95_ns=100 max_ns=109"
        window = summarize(log)["rows"]["window_costs"][0]
        self.assertEqual(window["worker_p95_ms"], 0.0001)
        self.assertEqual(window["apply_rows_s"], 1000)
        self.assertEqual(window["chunks"], 12)
        self.assertEqual(window["device"]["drain"]["writes"], 1)
        extra = log.replace(
            "phase=building_all probes=20", "phase=building_all probes=25"
        )
        self.assertEqual(summarize(extra)["rows"]["non_drain_worker_probes"], 5)
        short = log.replace(
            "phase=building probes=20 p95_ns=100",
            "phase=building probes=12 p95_ns=null",
        )
        self.assertIsNone(summarize(short)["rows"]["window_costs"][0]["worker_p95_ms"])
        with self.assertRaisesRegex(ValueError, "worker probe mismatch"):
            summarize(
                log.replace("phase=building probes=20", "phase=building probes=21", 1)
            )
        with self.assertRaisesRegex(ValueError, "invalid worker percentile"):
            summarize(
                log.replace(
                    "phase=building probes=20 p95_ns=100",
                    "phase=building probes=20 p95_ns=110",
                    1,
                )
            )

    def test_cold_payload_diagnostics(self):
        log = (
            "checkpoint_lifecycle rows_first=false calibration=false disk_payload=true\n"
            + receipt()
        )
        for arm in ("defaults", "rows"):
            for phase in ("published", "drained"):
                for cold in ("true", "false"):
                    log += f"\ncheckpoint_payload arm={arm} phase={phase} window=1 cold={cold} pages=1024 probes=8 ns=120 max_ns=40 load_ns=50 reads=12 bytes=65536 major=8"
        self.assertEqual(len(summarize(log)["payload"]["rows"]), 4)
        short = (
            "checkpoint_fixture dims=64\ncheckpoint_loader mode=distance\n"
            + log.replace("phase=building_all probes=20", "phase=building_all probes=7")
        )
        with self.assertRaisesRegex(ValueError, "insufficient worker overlap"):
            summarize(short)
        diagnostic = summarize(short, payload_only=True)
        self.assertTrue(diagnostic["ordered"] and diagnostic["diagnostic_only"])
        self.assertNotIn("steady_ok", diagnostic)
        with self.assertRaisesRegex(ValueError, "payload recovery mismatch"):
            summarize(
                short.replace("ordered=true inserted=", "ordered=false inserted=", 1),
                payload_only=True,
            )
        for before, after, msg in (
            ("disk_payload=true", "disk_payload=false", "undeclared"),
            ("major=8", "major=0", "verified cold"),
            ("reads=12", "reads=0", "verified cold"),
            ("pages=1024", "pages=1023", "unmatched payload"),
            ("cold=true", "cold=false", "wrong payload"),
            ("checkpoint_payload arm=", "removed arm=", "incomplete payload"),
        ):
            with self.assertRaisesRegex(ValueError, msg):
                summarize(log.replace(before, after, 1))

    def test_worker_window_change_keeps_fragmentation_boundaries(self):
        from hbc_lifecycle import worker_cycle

        records = []
        for arm in ("defaults", "rows"):
            for window in (1, 2):
                records.append(("window", {"arm": arm, "window": window}))
                records.append(("cycle", {"arm": arm, "queries": 2}))
                for i in range(2):
                    delta = (1 if window == 1 else -1) if arm == "rows" else 0
                    records.append(
                        (
                            "cycle_sample",
                            {
                                "arm": arm,
                                "query": i,
                                "pos": i,
                                "ns": (3 + delta) * 1000000,
                                "major": 1 + delta,
                                "cpu_ns": "null",
                                "score_ns": 500,
                                "rerank_ns": 200,
                            },
                        )
                    )
        report = worker_cycle(records, 2)
        self.assertEqual(report["paired_change_ms"]["mean"], 0)
        early, late = report["by_window"]
        self.assertEqual(early["paired"], 2)
        self.assertEqual(early["latency_mean_delta_ms"], 1)
        self.assertEqual(early["slower"], 2)
        self.assertEqual(late["max_delta_ms"], -1)
        self.assertEqual(late["major_faults_delta"], -2)
        self.assertNotIn("cpu_mean_delta_ms", late)

    def test_worker_cycle_intersection(self):
        log = receipt()
        self.assertIsNone(summarize(log)["worker_cycle"])
        for arm, queries in (("defaults", [0, 1, 2]), ("rows", [2, 0])):
            marker = f"checkpoint_window arm={arm} window=1 through=20"
            cycle = [marker, f"checkpoint_cycle arm={arm} queries=3"]
            for pos, query in enumerate(queries):
                cycle.append(
                    f"checkpoint_cycle_sample arm={arm} pos={pos} query={query} ns={(query + 1) * 1000000} score_ns=500 rerank_ns=200 cpu_ns=null major=0"
                )
            log = log.replace(marker, "\n".join(cycle))
        result = summarize(log)["worker_cycle"]
        self.assertEqual(result["matched"], 2)
        self.assertEqual(result["rows"]["first_max_ms"], 3)
        self.assertEqual(result["rows"]["subsequent_count"], 1)
        self.assertIsNone(result["rows"]["subsequent_p95_ms"])
        self.assertEqual(result["matched_windows"], 1)
        self.assertEqual(
            result["paired_change_ms"], {"mean": 0, "p95": None, "slower": 0}
        )
        self.assertEqual(
            result["rows"]["by_position"][0], {"pos": 0, "n": 1, "mean_ms": 3}
        )
        slower = summarize(
            log.replace("pos=1 query=0 ns=1000000", "pos=1 query=0 ns=5000000")
        )["worker_cycle"]
        self.assertEqual(slower["paired_change_ms"]["mean"], 2)
        self.assertEqual(slower["paired_change_ms"]["slower"], 1)
        self.assertEqual(result["same_position"], 0)
        self.assertEqual(result["by_window"], [{"window": 1, "paired": 0}])
        self.assertIsNone(result["defaults"]["p95_ms"])
        self.assertEqual(result["defaults"]["latency_mean_ms"], 2)
        self.assertEqual(result["rows"]["major_faults"], 0)
        with self.assertRaisesRegex(ValueError, "invalid cycle"):
            summarize(log.replace("pos=1 query=0", "pos=1 query=2"))
        with self.assertRaisesRegex(ValueError, "incomplete cycles"):
            summarize(
                log.replace("checkpoint_cycle arm=rows", "ignored arm=rows").replace(
                    "checkpoint_cycle_sample arm=rows", "ignored arm=rows"
                )
            )

    def test_full_lookup_requires_exercised_verified_values(self):
        from hbc_lifecycle import check_cycle_coverage

        header = "checkpoint_lifecycle rows_first=false calibration=false\ncheckpoint_policy row_lookup=true\n"
        line = "checkpoint_row_lookup generation=2 leaves=7 hits=15 base_reads=1\n"
        log = (
            receipt()
            .replace(
                "checkpoint_idle turns=1 arm=rows",
                "checkpoint_idle_turn kind=full written=80\ncheckpoint_idle turns=1 arm=rows",
            )
            .replace(
                "checkpoint_idle turns=1 arm=defaults",
                "checkpoint_idle_turn kind=full written=80\ncheckpoint_idle turns=1 arm=defaults",
            )
        )
        log = log.replace(
            "checkpoint_window arm=rows window=1 through=20\n",
            "checkpoint_window arm=rows window=1 through=20\n" + line,
        )
        log = log.replace(
            "checkpoint_idle turns=1 arm=", "checkpoint_idle turns=1 written=80 arm="
        )
        run = summarize(header + log)
        self.assertEqual(run["row_lookup"], {"leaves": 7, "hits": 15, "base_reads": 1})
        with self.assertRaisesRegex(ValueError, "unrequested checkpoint lookup"):
            summarize(header.replace("lookup=true", "lookup=false") + log)
        with self.assertRaisesRegex(ValueError, "no verified checkpoint lookup hits"):
            check_cycle_coverage(summarize(header + receipt()))
        with self.assertRaisesRegex(ValueError, "no verified checkpoint lookup hits"):
            check_cycle_coverage(
                summarize(header + log.replace("kind=full", "kind=delta"))
            )
        with self.assertRaisesRegex(ValueError, "invalid checkpoint lookup"):
            summarize(header + log.replace("hits=15", "hits=-1"))

    def test_revision_checks_original_steady_windows_and_ranking(self):
        from copy import deepcopy

        from hbc_lifecycle import compare_revision

        a = summarize(receipt())
        a.update(
            first_arm="defaults",
            configuration={},
            fixture={"dims": 64},
            ranking_trace={"sha256": "a" * 64},
        )
        b = deepcopy(a)
        for arm in ("defaults", "rows"):
            self.assertTrue(compare_revision(a, b, arm)["steady_ok"])
        b["rows"]["device"]["drain"]["reads"] += 10
        b["rows"]["device"]["ingest"]["reads"] -= 10
        b["rows"]["age_wait_s"] += 0.25
        b["rows"]["device_write_bytes_per_wal_byte"] += 1
        costs = compare_revision(a, b, "rows")
        self.assertEqual(costs["read_change"], 0)
        self.assertEqual(costs["device_change"]["drain"]["reads"], 10)
        self.assertEqual(costs["device_change"]["ingest"]["reads"], -10)
        self.assertAlmostEqual(costs["consolidation_change_s"]["age_wait_s"], 0.25)
        self.assertAlmostEqual(
            costs["write_amplification_change"]["device_write_bytes_per_wal_byte"], 1
        )
        for layout in (a["defaults"], b["defaults"]):
            layout["window_boundaries"] = [1, 2]
            layout["paired_window_p95_ms"] = [100 / 1e6, 100 / 1e6]
        b["defaults"]["paired_window_p95_ms"][0] = 105 / 1e6
        self.assertFalse(compare_revision(a, b, "defaults")["steady_ok"])
        b["defaults"]["paired_window_p95_ms"][0] = 104 / 1e6
        self.assertTrue(compare_revision(a, b, "defaults")["steady_ok"])
        b["defaults"]["paired_window_p95_ms"].pop()
        with self.assertRaisesRegex(ValueError, "different revision paired windows"):
            compare_revision(a, b, "defaults")
        b["defaults"]["paired_window_p95_ms"].append(100 / 1e6)
        a["defaults"]["window_mean_ms"]["drained_warm"][0]["score"] = 0.25
        b["defaults"]["window_mean_ms"]["drained_warm"][0]["score"] = 0.50
        self.assertEqual(
            compare_revision(a, b, "defaults")["score_change_pct"]["drained_warm"],
            [100],
        )
        b["defaults"]["search_p95_ms"]["drained_warm"][0] = 105 / 1e6
        self.assertFalse(compare_revision(a, b, "defaults")["steady_ok"])
        self.assertTrue(compare_revision(a, b, "rows")["steady_ok"])
        for duration, gate in (
            ("apply_ns", "throughput_ok"),
            ("apply_and_drain_ns", "drain_throughput_ok"),
        ):
            a["rows"][duration], b["rows"][duration] = 95, 100
            self.assertFalse(compare_revision(a, b, "rows")[gate])
            b["rows"][duration] = 99
            self.assertTrue(compare_revision(a, b, "rows")[gate])
        b["rows"]["chunks"][0] += 1
        with self.assertRaisesRegex(ValueError, "different revision chunks"):
            compare_revision(a, b, "rows")
        b["ranking_trace"]["sha256"] = "b" * 64
        with self.assertRaisesRegex(ValueError, "different revision ranking_trace"):
            compare_revision(a, b, "defaults")

    def test_paired_refinement(self):
        log = receipt()
        scalar = (
            next(
                line
                for line in log.splitlines()
                if "arm=rows phase=interleaved" in line
            )
            .replace("interleaved", "scalar_probe")
            .replace("score_ns=0", "score_ns=75")
        )
        with self.assertRaisesRegex(ValueError, "mask_probe"):
            summarize(scalar + "\n" + log)
        paired = (
            scalar + "\n" + scalar.replace("scalar_probe", "mask_probe") + "\n" + log
        )
        result = summarize(paired)
        self.assertEqual(result["refinement_probe"]["mask_probe"]["queries"], 20)
        self.assertEqual(result["steady_ok"], summarize(log)["steady_ok"])
        with self.assertRaisesRegex(ValueError, "invalid paired refinement"):
            summarize(paired.replace("mask_probe probes=20", "mask_probe probes=21"))

    def test_refinement_profile(self):
        header = "checkpoint_lifecycle calibration=false rows_first=false\ncheckpoint_refine_mask enabled=true\n"
        self.assertTrue(summarize(header + receipt())["configuration"]["refine_mask"])
        with self.assertRaisesRegex(ValueError, "invalid refinement profile"):
            summarize(
                header.replace("calibration=false", "calibration=true") + receipt()
            )

    def test_opposite_orders(self):
        headers = "1/1 test...checkpoint_fixture dims=64\ncheckpoint_loader mode=distance\ncheckpoint_lifecycle rows_first=false calibration=false\n"

        headers += "checkpoint_order queries=8 boundaries=5 sha256=" + "a" * 64 + "\n"
        headers += "checkpoint_policy window=false nodes=false\n"

        def trial(arms):
            return receipt(arms).replace(
                "arm=defaults phase=loaded debt_leaves=5 chunks=12",
                "arm=defaults phase=loaded debt_leaves=0 chunks=0",
            )

        a = summarize(headers + trial(("defaults", "rows")))
        opposite = headers.replace("rows_first=false", "rows_first=true")
        with self.assertRaisesRegex(ValueError, "wrong arm order"):
            summarize(opposite + receipt())
        b = summarize(opposite + trial(("rows", "defaults")))
        with self.assertRaisesRegex(ValueError, "fragmented control"):
            check_orders(summarize(headers + receipt()), b)
        with self.assertRaisesRegex(ValueError, "no fragmented candidate"):
            check_orders(a, dict(b, rows=b["defaults"]))
        with self.assertRaisesRegex(ValueError, "unmatched fixtures"):
            check_orders(a, dict(b, fixture={"dims": "768"}))
        with self.assertRaisesRegex(ValueError, "unmatched fixtures"):
            check_orders(
                dict(a, fixture=dict(a["fixture"], query_hash="6c28de516e4f2407")),
                dict(b, fixture=dict(b["fixture"], query_hash="different")),
            )
        self.assertTrue(check_orders(a, b))
        diagnostic = summarize(
            headers + "checkpoint_idle_poll ms=50\n" + trial(("defaults", "rows"))
        )
        self.assertEqual(diagnostic["diagnostic_poll_ms"], 50)
        with self.assertRaisesRegex(ValueError, "diagnostic idle polling"):
            check_orders(diagnostic, b)
        with self.assertRaisesRegex(ValueError, "unknown idle polling"):
            summarize(
                headers + "checkpoint_idle_poll ms=1\n" + trial(("defaults", "rows"))
            )
        phases = a["phase_p95_regression_pct"]
        self.assertEqual(phases["ingest"], [0])
        self.assertEqual(phases["published_warm"], [0])
        self.assertEqual(phases["building_all"], 0)
        self.assertAlmostEqual(phases["drained_warm"][0], 4)
        with self.assertRaisesRegex(ValueError, "divergent ordered"):
            check_orders(
                a, dict(b, ranking_trace=dict(b["ranking_trace"], sha256="b" * 64))
            )
        with self.assertRaisesRegex(ValueError, "incomplete ranking"):
            summarize(
                headers.replace("boundaries=5", "boundaries=4")
                + trial(("defaults", "rows"))
            )
        with self.assertRaisesRegex(ValueError, "unmatched or calibration"):
            check_orders(
                a,
                summarize(
                    opposite.replace("nodes=false", "nodes=true")
                    + trial(("rows", "defaults"))
                ),
            )
        with self.assertRaisesRegex(ValueError, "shifted worker queries"):
            check_orders(a, dict(b, worker_cycle={"matched": 4, "same_position": 3}))
        self.assertFalse(check_orders(a, dict(b, steady_ok=False)))
        self.assertFalse(check_orders(a, dict(b, throughput_ok=False)))
        with self.assertRaisesRegex(ValueError, "missing load profile"):
            check_lifecycle(a, b, a, b)
        c, d = (dict(x, sustained_drain=True) for x in (a, b))
        with self.assertRaisesRegex(ValueError, "missing paired worker coverage"):
            check_lifecycle(a, b, c, d)
        for run in (a, b, c, d):
            run["worker_cycle"] = {
                "matched": 20,
                "same_position": 20,
                "matched_windows": 1,
            }
        self.assertFalse(check_lifecycle(a, b, c, d))
        self.assertEqual(
            lifecycle_failures(a),
            ["missing_full_rewrite_defaults", "missing_full_rewrite_rows"],
        )
        for r in (a, b):
            for name in ("defaults", "rows"):
                r[name]["full_windows"] = [1]
        self.assertTrue(check_lifecycle(a, b, c, d))
        self.assertEqual(lifecycle_failures(a), [])
        self.assertEqual(
            lifecycle_failures(dict(a, steady_ok=False, drain_throughput_ok=False)),
            ["steady", "drain_throughput"],
        )
        self.assertFalse(check_lifecycle(a, b, c, dict(d, drain_throughput_ok=False)))
        with self.assertRaisesRegex(ValueError, "different load-profile rankings"):
            check_lifecycle(
                a,
                b,
                dict(c, ranking_trace=dict(c["ranking_trace"], sha256="c" * 64)),
                d,
            )
        for n, w in ((19, 1), (20, 0)):
            with self.assertRaisesRegex(
                ValueError, "insufficient paired worker coverage"
            ):
                check_lifecycle(
                    a,
                    b,
                    c,
                    dict(
                        d,
                        worker_cycle={
                            "matched": n,
                            "same_position": n,
                            "matched_windows": w,
                        },
                    ),
                )
        self.assertFalse(check_lifecycle(a, b, c, dict(d, steady_ok=False)))
        with self.assertRaisesRegex(ValueError, "different lifecycle configuration"):
            other = dict(a["configuration"], count_bounds="true")
            check_lifecycle(
                a, b, dict(c, configuration=other), dict(d, configuration=other)
            )
        for bad in (
            a,
            dict(b, configuration={"calibration": "true"}),
            dict(b, sustained_drain=True),
        ):
            with self.assertRaises(ValueError):
                check_orders(a, bad)

    def test_paired_window_diagnostic(self):
        header = "checkpoint_lifecycle calibration=false rows_first=false paired_windows=true\n"
        data = receipt().splitlines()
        live = data.pop(2)
        data += [
            "checkpoint_device arm=both phase=live_pair reads=0 writes=0 read_bytes=0 write_bytes=0",
            live,
        ]
        log = header + "\n".join(data).replace(
            "phase=live_pair probes=20", "phase=live_pair probes=256"
        )
        log = log.replace("recall_total=10", "recall_total=800")
        report = summarize(log)
        smaller = log.replace("recall_total=800", "recall_total=400").replace(
            "probes=256", "probes=128"
        )
        self.assertTrue(summarize(smaller)["steady_ok"])
        self.assertEqual(report["rows"]["paired_window_p95_ms"], [103 / 1e6])
        self.assertEqual(report["paired_window_device"][0]["reads"], 0)
        with self.assertRaisesRegex(ValueError, "window pair mismatch"):
            summarize(log.replace("probes=256", "probes=255", 1))
        with self.assertRaisesRegex(ValueError, "wrong pair boundary"):
            summarize(header + receipt())
        with self.assertRaisesRegex(ValueError, "window_pair"):
            summarize(
                receipt() + "\ncheckpoint_window_pair defaults_ns=100 candidate_ns=104"
            )

    def test_charged_throughput_counts_policy_waits(self):
        self.assertTrue(summarize(receipt())["drain_throughput_ok"])
        run = summarize(
            receipt().replace(
                "arm=rows work_ns=1000000000", "arm=rows work_ns=1200000000"
            )
        )
        self.assertTrue(run["throughput_ok"])
        self.assertFalse(run["drain_throughput_ok"])
        run = summarize(
            receipt().replace(
                "arm=defaults work_ns=1000000000 wait_ns=2000000000",
                "arm=defaults work_ns=1000000000 wait_ns=0",
            )
        )
        self.assertTrue(run["throughput_ok"])
        self.assertFalse(run["drain_throughput_ok"])

    def test_costs(self):
        rows = summarize(receipt())["rows"]
        self.assertEqual(rows["physical_bytes_per_insert"], 20)
        self.assertEqual(rows["apply_rows_s"], 1000)
        self.assertAlmostEqual(rows["apply_and_work_rows_s"], 10 / 1.01)
        self.assertAlmostEqual(rows["apply_and_drain_rows_s"], 10 / 3.01)
        self.assertAlmostEqual(
            summarize(receipt())["steady_p95_regression_pct"]["windows"][0], 4
        )

        self.assertEqual(rows["reopened_mean_ms"]["score"], 0)
        self.assertEqual(rows["work_s"], 1)
        self.assertEqual(rows["age_wait_s"], 2)

    def test_patch_window_coverage(self):
        header = "checkpoint_hints arm=rows phase=drained window_entries=0\n"
        self.assertEqual(summarize(header + receipt())["rows"]["window_entries"], 0)
        with self.assertRaisesRegex(ValueError, "invalid patch window"):
            summarize(header.replace("entries=0", "entries=-1") + receipt())

    def test_recovery_samples(self):
        log = receipt().replace(
            "ordered=true inserted=10",
            "ordered=true inserted=10 close_ns=5000000 reopen_ns=1200000",
        )
        rows = summarize(log)["rows"]
        self.assertEqual(rows["close_ms"], 5)
        self.assertEqual(rows["reopen_ms"], 1.2)
        with self.assertRaisesRegex(ValueError, "incomplete recovery timing"):
            summarize(log.replace("close_ns=5000000", "", 1))
        with self.assertRaisesRegex(ValueError, "unmatched recovery"):
            summarize(
                log.replace(
                    "recall_hits=7 recall_total=10", "recall_hits=14 recall_total=20", 1
                )
            )

    def test_reopen_io_includes_first_search_and_requires_both_arms(self):
        log = (
            receipt()
            .replace(
                "ordered=true inserted=10",
                "ordered=true inserted=10 close_ns=1 reopen_ns=2",
            )
            .replace("recall_total=10", "recall_total=100")
        )
        for arm in ("defaults", "rows"):
            log += f"\ncheckpoint_reopened_search arm={arm} probes=1 ns=5 staged=false"
            for phase in ("reopen", "reopened_search"):
                log += f"\ncheckpoint_device arm={arm} phase={phase} reads=3 writes=0 read_bytes=4096 write_bytes=0"
        report = summarize(log)
        report["worker_cycle"] = {"defaults": {"p95_ms": 1}, "rows": {"p95_ms": 2}}
        report["first_arm"] = "defaults"
        report["defaults"]["recovery_io"]["through_first_wave"]["reads"] += 5
        self.assertEqual(
            lifecycle_costs(report)["reopen_through_first_wave_change"]["reads"], -5
        )
        measured = report["rows"]["recovery_io"]["through_first_wave"]
        self.assertEqual((measured["reads"], measured["wall_ns"]), (6, 7))
        for bad in (
            log.rsplit("\n", 1)[0],
            log.replace("probes=1 ns=5", "probes=2 ns=5"),
            log.replace("reads=3 writes=0", "reads=-3 writes=0"),
        ):
            with self.assertRaises(ValueError):
                summarize(bad)

    def test_warm_tail_alignment(self):
        log = receipt()
        for arm, ns in (("defaults", 100), ("rows", 104)):
            log += f"\ncheckpoint_steady_tail arm={arm} window=1 ns={ns} pos=12 ties=2 probes=20 q0_ns=350 q1_ns=340 q2_ns=390 q3_ns=350"
        published = log.replace("checkpoint_steady_tail", "checkpoint_published_tail")
        with self.assertRaisesRegex(ValueError, "mismatched published percentile"):
            summarize(published)
        published = published.replace("ns=104 pos=12", "ns=100 pos=12")
        self.assertEqual(summarize(published)["rows"]["published_tail"][0]["ns"], 100)
        tail = summarize(log)["rows"]["steady_tail"][0]
        self.assertEqual(tail["quarter_mean_ms"][2], 78 / 1e6)
        repeated = published.replace(
            " q3_ns=350",
            " q3_ns=350 width=5 peers_ns=270 peers_score_ns=135 changed_work=0 candidates=100 row_scans=0",
        )
        sample = summarize(repeated)["rows"]["published_tail"][0]
        self.assertEqual(sample["query_position"], 2)
        self.assertEqual(sample["peer_mean_score_ms"], 45 / 1e6)
        with self.assertRaisesRegex(ValueError, "inconsistent repeated query"):
            summarize(repeated.replace("width=5", "width=4"))
        with self.assertRaisesRegex(ValueError, "wrong percentile quarter"):
            summarize(log.replace("q2_ns=390", "q2_ns=90", 1))
        with self.assertRaisesRegex(ValueError, "mismatched steady percentile"):
            summarize(log.replace("ns=104 pos=12", "ns=103 pos=12"))

    def test_negative_drain_time(self):
        with self.assertRaisesRegex(ValueError, "negative drain duration"):
            summarize(receipt().replace("wait_ns=2000000000", "wait_ns=-1"))

    def test_only_label_the_matching_maximum(self):
        lines = []
        for line in receipt().splitlines():
            if line.startswith("checkpoint_search "):
                labels = " ".join(line.split()[1:3])
                lines.append(f"checkpoint_slowest {labels} ns=109 cpu_ns=95 major=1")
            lines.append(line)
        logged = "\n".join(lines)
        arm = summarize(logged)["rows"]
        self.assertEqual(arm["window_mean_ms"]["drained_warm"][0]["score"], 0)
        self.assertEqual(arm["window_max_counters"]["ingest"][0]["major"], 1)
        tails = arm["slowest_by_phase"]
        self.assertEqual(tails["ingest"]["major"], 1)
        with self.assertRaisesRegex(ValueError, "mismatched slow-query"):
            summarize(logged.replace("ns=109 cpu_ns", "ns=108 cpu_ns", 1))
        with self.assertRaisesRegex(ValueError, "partial slow-query"):
            summarize(logged.replace("checkpoint_slowest", "omitted", 1))

    def test_identify_loader_and_repack_coverage(self):
        log = (
            "checkpoint_loader mode=distance\ncheckpoint_hints arm=rows phase=drained compact_hint_bytes=4096 edge_hint_bytes=8192\n"
            + receipt()
        )
        result = summarize(log)
        self.assertEqual(result["loader"], "distance")
        self.assertEqual(result["rows"]["compact_hint_bytes"], 4096)
        with self.assertRaises(ValueError):
            summarize(log.replace("4096", "16384"))

    def test_sustained_load_and_directory_coverage(self):
        headers = "checkpoint_wait_load arm=defaults sustained=1\ncheckpoint_wait_load arm=rows sustained=1\ncheckpoint_hints arm=rows phase=drained compact_hint_bytes=4096 directory_hint_bytes=4096 edge_hint_bytes=8192\n"
        result = summarize(headers + receipt())
        self.assertTrue(result["sustained_drain"])
        self.assertEqual(4096, result["rows"]["directory_hint_bytes"])
        direct = headers.replace(
            "edge_hint_bytes=8192", "edge_hint_bytes=8192 direct_node_bytes=7"
        )
        self.assertEqual(summarize(direct + receipt())["rows"]["direct_node_bytes"], 7)
        with self.assertRaisesRegex(ValueError, "invalid direct node coverage"):
            summarize(
                direct.replace("direct_node_bytes=7", "direct_node_bytes=8") + receipt()
            )
        for old, new in [
            ("directory_hint_bytes=4096", "directory_hint_bytes=8192"),
            ("arm=rows sustained=1", "arm=rows sustained=0"),
        ]:
            with self.assertRaises(ValueError):
                summarize(headers.replace(old, new) + receipt())

    def test_paired_failure_after_passing_windows(self):
        log = (
            receipt()
            .replace("103", "105")
            .replace("throughput_ok=true", "throughput_ok=true steady_ok=true")
            .replace(
                "1 passed; 0 skipped; 0 failed; 0 leaked.",
                "error: SteadySearchRegression",
            )
        )
        self.assertFalse(summarize(log)["steady_ok"])

    def test_foreground_pacing(self):
        log = (
            "checkpoint_lifecycle rows_first=false calibration=false\n"
            "checkpoint_request pinned=false foreground=true\n" + receipt()
        )
        with self.assertRaisesRegex(ValueError, "missing foreground pacing"):
            summarize(log)
        log = log.replace(
            "checkpoint_idle turns=1",
            "checkpoint_idle_turn kind=delta written=80 admission_pause_ns=500 pacing_wait_ns=100\ncheckpoint_idle turns=1 written=80",
        )
        result = summarize(log)
        self.assertEqual(result["configuration"]["request"]["foreground"], "true")
        check_foreground(result)
        with self.assertRaisesRegex(ValueError, "foreground sessions required"):
            check_foreground(dict(result, configuration={}))
        with self.assertRaisesRegex(ValueError, "pacing not exercised"):
            check_foreground(
                dict(
                    result,
                    rows=dict(result["rows"], pacing_wait_s=0, admission_pause_s=0),
                )
            )
        result["worker_cycle"] = {"defaults": {"p95_ms": 1}, "rows": {"p95_ms": 2}}
        costs = lifecycle_costs(result)
        self.assertEqual(costs["failed_steady_checks"], [])
        self.assertEqual(
            costs["arms"]["rows"]["window_median_p95_ms"]["drained_warm"], 104 / 1e6
        )
        self.assertEqual(costs["arms"]["rows"]["device"], result["rows"]["device"])
        self.assertAlmostEqual(costs["worst_p95_change_pct"]["steady"], 4)
        self.assertEqual(costs["worst_p95_change_pct"]["worker_paired"], 100)
        self.assertEqual(result["steady_p95_regression_pct"]["window_pairs"], [])
        result["steady_p95_regression_pct"]["window_pairs"] = [-2, 7, 3]
        self.assertEqual(lifecycle_costs(result)["worst_p95_change_pct"]["steady"], 7)
        self.assertEqual(result["rows"]["pacing_wait_s"], 1e-7)
        self.assertEqual(result["rows"]["admission_pause_s"], 5e-7)
        with self.assertRaisesRegex(ValueError, "missing admission counters"):
            summarize(log.replace("admission_pause_ns=500", "", 1))
        self.assertEqual(
            result["defaults"]["window_costs"][0]["pacing_wait_ms"], 0.0001
        )
        with self.assertRaisesRegex(ValueError, "missing pacing counters"):
            summarize(log.replace("pacing_wait_ns=100", "", 1))
        with self.assertRaisesRegex(ValueError, "invalid worker pause"):
            summarize(log.replace("pacing_wait_ns=100", "pacing_wait_ns=301", 1))

    def test_full_rewrite_coverage(self):
        log = receipt().replace(
            "checkpoint_idle turns=1",
            "checkpoint_idle_turn kind=full written=70\ncheckpoint_idle_turn kind=delta written=10\ncheckpoint_idle turns=2 written=80",
        )
        report = summarize(log)
        self.assertEqual(report["rows"]["full_windows"], [1])
        self.assertEqual(report["defaults"]["turn_kinds"], [["full", "delta"]])
        self.assertIsNone(report["rows"]["reader_costs"])
        traced = log.replace(
            "kind=full",
            "kind=full captured_costs=0 resolved_costs=10 reader_scan_ns=null",
        ).replace(
            "kind=delta",
            "kind=delta captured_costs=4 resolved_costs=2 reader_scan_ns=500",
        )
        turns = summarize(traced)["rows"]["reader_costs"]
        self.assertIsNone(turns[0]["reader_scan_ns"])
        self.assertEqual(
            turns[1],
            {
                "window": 1,
                "kind": "delta",
                "captured_costs": 4,
                "resolved_costs": 2,
                "reader_scan_ns": 500,
            },
        )
        with self.assertRaisesRegex(ValueError, "incomplete reader cost counters"):
            summarize(traced.replace("captured_costs=4", "", 1))
        with self.assertRaisesRegex(ValueError, "wrong drain owner"):
            summarize(log.replace("arm=defaults work_ns", "arm=rows work_ns", 1))
        with self.assertRaisesRegex(ValueError, "invalid checkpoint turn"):
            summarize(log.replace("kind=full", "kind=other", 1))
        with self.assertRaisesRegex(ValueError, "incomplete turn"):
            summarize(log.replace("written=70", "written=69", 1))

    def test_match_only_overlapping_positions(self):
        log = receipt()
        for arm, positions in [("defaults", [0, 1]), ("rows", [1, 2])]:
            marker = f"checkpoint_window arm={arm} window=1 through=20"
            lines = [marker, f"checkpoint_pause arm={arm} ns=2500000000"]
            for pos in positions:
                lines.append(
                    f"checkpoint_burst arm={arm} pos={pos} alone_ns=1000000 worker_ns={pos + 1}000000 alone_cpu=null worker_cpu=1100000 alone_major=null worker_major=0"
                )
            log = log.replace(marker, "\n".join(lines))
        result = summarize(log)["matched_idle"]
        self.assertEqual(result["matched"], 1)
        self.assertIsNone(result["each_idle_ns"])
        self.assertNotIn("excess_worker_ms", result)
        paired = "ns=4000000000 each_idle_ns=2000000000"
        slower = log.replace("ns=2500000000", paired).replace(
            "arm=rows pos=1 alone_ns=1000000 worker_ns=2000000",
            "arm=rows pos=1 alone_ns=1500000 worker_ns=4000000",
        )
        self.assertEqual(
            summarize(slower)["matched_idle"]["excess_worker_ms"],
            {"mean": 1.5, "p95": None, "positive_pairs": 1},
        )
        self.assertEqual(
            summarize(log.replace("ns=2500000000", paired))["matched_idle"][
                "each_idle_ns"
            ],
            2000000000,
        )
        with self.assertRaisesRegex(ValueError, "mixed idle schedules"):
            summarize(log.replace("ns=2500000000", paired, 1))
        with self.assertRaisesRegex(ValueError, "invalid idle pair"):
            summarize(
                log.replace("ns=2500000000", "ns=3500000000 each_idle_ns=2000000000")
            )
        self.assertEqual([r["pos"] for r in result["rows"]["by_position"]], [1])
        self.assertEqual(result["defaults"]["by_position"][0]["worker"]["mean_ms"], 2)
        self.assertEqual(result["rows"]["mean_paired_delta_ms"], 1.0)
        self.assertIsNone(result["defaults"]["worker"]["p95_ms"])
        self.assertEqual(result["defaults"]["worker"]["cpu_mean_ms"], 1.1)
        for old, new in (
            ("pos=0", "pos=1"),
            ("pos=1", "pos=4"),
            ("ns=2500000000", "ns=1"),
        ):
            with self.assertRaises(ValueError):
                summarize(log.replace(old, new, 1))

    def test_invalid_device_counts_fail_closed(self):
        for value in ("-1", "null"):
            with self.assertRaisesRegex(ValueError, "invalid device counters"):
                summarize(receipt().replace("reads=2", "reads=" + value, 1))

    def test_boundary(self):
        failed = (
            receipt()
            .replace("104", "105")
            .replace(
                "1 passed; 0 skipped; 0 failed; 0 leaked.",
                "error: SteadySearchRegression",
            )
        )
        report = summarize(failed)
        self.assertFalse(report["steady_ok"])
        self.assertIn(
            {
                "phase": "drained_warm",
                "window": 1,
                "defaults_ns": 100,
                "candidate_ns": 105,
            },
            report["failed_steady_checks"],
        )

    def test_incomplete_or_inconsistent(self):
        for old, new in (
            ("ordered=true", "ordered=false"),
            ("chunks=0", "chunks=3"),
            (
                "ordered=true throughput_ok=true",
                "ordered=true throughput_ok=true steady_ok=false",
            ),
            (
                "phase=ingest probes=20 p95_ns=100 overlap_ns=400",
                "phase=ingest probes=20 p95_ns=100 overlap_ns=0",
            ),
            ("searchable=14", "searchable=13"),
            ("candidate_ns=103", "candidate_ns=102"),
            (
                "phase=building_all probes=20 p95_ns=100 overlap_ns=400",
                "phase=building_all probes=20 p95_ns=100 overlap_ns=0",
            ),
            ("probes=20", "probes=19"),
            ("phase=drain ", "phase=bad "),
            ("logical_bytes=200", "logical_bytes=201"),
            ("1 passed", "0 passed"),
        ):
            with self.subTest(old=old), self.assertRaises(ValueError):
                summarize(receipt().replace(old, new, 1))
