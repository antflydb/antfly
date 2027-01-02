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

"""Build or reuse each arm, then run identical #2164 traffic on fresh Raft clusters."""

import argparse
import hashlib
import json
import os
import platform
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import time
from bisect import bisect_right
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
# The last checkout with an activation switch. New builds are native-only.
DISABLED_COMMIT = "5edb82f4737bfcd66c1a6d04cf3677881129b846"
ARMS = ("upstream", "off", "fresh")
BASE_ARMS = {"origin/main": "upstream", "origin/v0.3.x": "v03"}
BASELINE_FIELDS = (
    "base_ref",
    "base_arm",
    "base_commit",
    "upstream",
    "disabled_commit",
    "disabled_merge_base",
)
# Rows, ranges, replacement rounds. Change the data volume independently
# of run length for the isolated and single-client controls.
SIZES = {
    "small": (960, 4, 20),
    "medium": (12000, 16, 100),
    "large": (120000, 16, 100),
    "release": (120000, 16, 1200),
}


# Keep raw reports on the original engineering scale. The runner can
# independently replay the release policy on the same request pairs.
ENGINEERING_MS = dict(acquisition=20, materialized=50, exact=200, confirmed_commit=250)
RELEASE_MS = dict(acquisition=75, materialized=100, exact=200, confirmed_commit=350)


def fixture_arm(arm):
    # Artifact identity is independent of the database contract. Native main
    # and the candidate must both prove activation, progress and admission.
    return "fresh" if arm == "main" else arm


def git(path, *args):
    return subprocess.check_output(["git", "-C", path, *args], text=True).strip()


def remote_commit(ref):
    # A local tag or branch called origin/main must never select the control.
    return git(ROOT, "rev-parse", "--verify", f"refs/remotes/{ref}^{{commit}}")


def host_sample():
    executables = subprocess.check_output(["ps", "-A", "-o", "comm="], text=True)
    sample = dict(
        load=os.getloadavg(),
        zig_processes=sum(
            Path(name.strip()).name == "zig" for name in executables.splitlines()
        ),
    )
    if sys.platform == "darwin":
        for key, cmd in (
            ("swap", ["sysctl", "-n", "vm.swapusage"]),
            ("memory", ["vm_stat"]),
        ):
            sample[key] = subprocess.check_output(cmd, text=True).strip()
    elif Path("/proc/meminfo").exists():
        sample["memory"] = Path("/proc/meminfo").read_text()
    return sample


def copy_binary(source, destination):
    # Keep immutable artifacts for each arm without exhausting fixture space.
    # APFS clones remain independent when Zig installs the next binary.
    if sys.platform == "darwin":
        if subprocess.run(["/bin/cp", "-cp", source, destination]).returncode == 0:
            return
    shutil.copy2(source, destination)


def build_arm(source, dest, cmd, env):
    # Keep the shared dependency store, but never install over (or pick
    # up) another arm's server, including a concurrent local development build.
    cache_root = source / "zig" / ".zig-cache"
    cache_root.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=cache_root, prefix="statement-compare-"
    ) as workspace:
        prefix = Path(workspace) / "install"
        command = [*cmd, "--prefix", str(prefix)]
        with (dest / "build.log").open("w") as log:
            print(*command, file=log, flush=True)
            proc = subprocess.run(
                command,
                cwd=source / "zig",
                env=dict(env, ZIG_LOCAL_CACHE_DIR=str(Path(workspace) / "cache")),
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        if proc.returncode:
            return False
        copy_binary(prefix / "bin/antfly", dest / "antfly")
    return True


def executable_digest(binary):
    with binary.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_evidence(path):
    # A killed worker can leave an incomplete report. Never recover a
    # percentile from one, or let it obscure the reason for termination.
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def sources_unchanged(sources):
    for arm, (path, expected) in sources.items():
        if (
            Path(git(path, "rev-parse", "--show-toplevel")).resolve() != path
            or git(path, "rev-parse", "HEAD") != expected
            or git(path, "status", "--porcelain", "--untracked-files=normal")
        ):
            print(f"{arm} requires a clean checkout at {expected}: {path}")
            return False
    return True


def same_build_context(prior, manifest):
    return bool(manifest["host_id"]) and all(
        prior.get(key) == manifest[key]
        for key in (
            "host_id",
            "host",
            "cpu",
            "zig",
            "optimize",
            *BASELINE_FIELDS,
            "release_line",
        )
    )


def exact_build(prior, manifest, sources):
    """Check build provenance independently of any previous timing verdict.

    Layout, pacing and control tick are runtime inputs. The caller also checks
    each copied executable against the digest and the current exact build argv.
    """
    return (
        prior.get("build_verified") is True
        and same_build_context(prior, manifest)
        and prior.get("candidate") == manifest["candidate"]
        and prior.get("built_candidate", prior["candidate"]) == manifest["candidate"]
        and isinstance(prior.get("binaries"), dict)
        and set(prior["binaries"]) == set(sources)
        and all(
            isinstance(prior["binaries"][arm], dict)
            and prior["binaries"][arm].get("commit") == commit
            for arm, (_, commit) in sources.items()
        )
    )


def comparable(load, previous, cpus):
    loads = [*previous, load]
    return max(loads) <= cpus / 2 and max(loads) - min(loads) <= cpus / 4


def qualification_kind(
    size, layout, reader_period_ms, data_control_tick_ms, *, unique_documents=False
):
    # A lower request rate can hide stalls. Only the original fixed-rate
    # and saturation workloads have release targets. Keep controls separate.
    if (
        size != "release"
        or unique_documents
        or reader_period_ms not in (0, 100)
        or data_control_tick_ms not in (5, 100)
    ):
        return "diagnostic"
    kind = "latency" if reader_period_ms else "saturation"
    scope = kind if layout == "skewed" else "balanced_" + kind + "_control"
    return scope if data_control_tick_ms == 5 else "serving_default_" + scope


def admission_populations(report):
    """Pair each server admission with its buffered reply when available."""
    raw = report.get("read_samples_ns", {})
    paired = any("delivery" in s for s in raw.values())
    values = {"normal": [], "forced": []}
    for key, samples in raw.items():
        elapsed = samples["client"]
        replies = samples.get("delivery") if paired else elapsed
        observed = samples["admission"]
        if (
            not isinstance(replies, list)
            or len(replies) != len(elapsed)
            or len(observed) != len(elapsed)
        ):
            continue
        population = values[key.partition("/")[0]]
        for wall, received, ns in zip(elapsed, replies, observed, strict=True):
            if (
                type(wall) is int
                and type(received) is int
                and type(ns) is int
                and 0 < ns <= received <= wall
            ):
                population.append(ns)
    return values


def fixed_admission_p99_ms(normal, forced):
    """Weight raw nanoseconds, including ties, with masses 3NF and NF."""
    n, f = normal.total(), forced.total()
    if not n or not f:
        return None
    rank = (99 * 4 * n * f + 99) // 100
    for ns in sorted(normal.keys() | forced.keys()):
        rank -= normal[ns] * 3 * f + forced[ns] * n
        if rank <= 0:
            return ns / 1e6
    raise AssertionError("incomplete admission sample weights")


def p99_observations(report, *, limits=ENGINEERING_MS):
    """Replay each target from its original nanosecond samples, without logs."""

    def observation(limit_ms, durations, *, complete=True, failed=False):
        count = len(durations)
        valid = (
            count and complete and all(type(ns) is int and ns > 0 for ns in durations)
        )
        rank = (99 * count + 99) // 100
        value = sorted(durations)[rank - 1] if valid else None
        # When every request but one takes a fallback path, that single
        # materialized response is still worth reporting. It cannot qualify
        # a release p99. Require a rank distinct from the sample maximum.
        resolved = report.get("size") != "release" or rank < count
        return dict(
            target_below_ms=limit_ms,
            samples=count,
            p99_ns=value,
            p99_ms=value / 1_000_000 if valid else None,
            below_target=value < limit_ms * 1_000_000
            if valid and resolved and not failed
            else None,
        )

    # All successful scans requested by the forced client count toward
    # exact latency. An ordinary request that fell back to a scan remains
    # part of normal latency, outside both route-specific populations.
    clients = {"normal": [], "forced": []}
    failures = set()
    materialized = []
    identified = exact = True
    populations = admission_populations(report)
    admissions = populations["normal"] + populations["forced"]
    for key, samples in report.get("read_samples_ns", {}).items():
        kind, route = key.split("/", 1)
        elapsed = samples["client"]
        clients[kind].extend(elapsed)
        scan = route == "scan" or route.startswith("scan_")
        if route == "failed":
            failures.add(kind)
        elif kind == "forced":
            # Native scan_* reasons can include a partial temporal fold.
            # Only a direct scan proves the forced exclusion bypassed it.
            exact &= route == "scan" if report.get("arm") == "fresh" else scan
        elif route == "materialized_temporal":
            materialized.extend(elapsed)
        elif not scan:
            identified = False

    native = report.get("native_phases", {})
    acquire = native.get("milliseconds", {}).get("admission_elapsed", {})
    profiled = (
        len(admissions)
        == sum(map(len, clients.values()))
        == report.get("completed")
        == native.get("samples")
        == native.get("complete")
        == acquire.get("samples")
    )

    # A pending decision followed by a ready index does not prove coverage
    # of the requested replacement. Retain its timings in the raw receipts.
    receipts = report.get("receipts", ())
    confirmed = []
    if report.get("replacement_sync") == "full_index":
        for batch, receipt in enumerate(receipts, 1):
            ack = receipt.get("ack_ns")
            end = receipt.get("confirmed_ns")
            if (
                receipt.get("status") == "committed"
                and type(receipt.get("batch")) is int
                and receipt["batch"] == batch
                and type(ack) is int
                and type(end) is int
                and 0 < ack <= end
            ):
                confirmed.append(end)
    indexed = (
        len(confirmed)
        == len(receipts)
        == report.get("batches")
        == report.get("requested")
    )
    return {
        "acquisition": observation(
            limits["acquisition"], admissions, complete=profiled
        ),
        "normal": observation(
            limits["materialized"], clients["normal"], failed="normal" in failures
        ),
        "materialized": observation(
            limits["materialized"], materialized, complete=identified
        ),
        "exact": observation(
            limits["exact"],
            clients["forced"],
            complete=exact,
            failed="forced" in failures,
        ),
        "confirmed_commit": observation(
            limits["confirmed_commit"], confirmed, complete=indexed
        ),
    }


def delivery_p99_by_route(report):
    """Replay buffered HTTP times before local validation, paired by request.

    Compare the same query intent and the same actual route separately. Older
    servers need no internal clocks. A missing delivery stays missing even
    when a whole-client clock or a rounded delivery histogram is available.
    """
    raw = report.get("read_samples_ns", {})
    if not any("delivery" in samples for samples in raw.values()):
        return {}

    def observation(expected, values):
        count = len(values)
        rank = (99 * count + 99) // 100
        valid = count and count == expected
        value = sorted(values)[rank - 1] if valid else None
        return dict(
            expected=expected,
            samples=count,
            p99_ns=value,
            p99_ms=value / 1_000_000 if valid else None,
        )

    result = {}
    clients = {}
    for key, samples in raw.items():
        kind, route = key.split("/", 1)
        client = samples["client"]
        delivery = samples.get("delivery")
        expected = report.get("latency_by_route", {}).get(key, {}).get("count")
        pairs = []
        if (
            route != "failed"
            and isinstance(delivery, list)
            and type(expected) is int
            and len(delivery) == len(client) == expected
        ):
            pairs = [
                ns
                for wall, ns in zip(client, delivery, strict=True)
                if type(wall) is int and type(ns) is int and 0 < ns <= wall
            ]
        result[key] = observation(expected, pairs)
        clients.setdefault(kind, []).extend(pairs)
    for kind, values in clients.items():
        issued = sum(
            s["issued"] for s in report.get("reader_streams", ()) if s["kind"] == kind
        )
        result[kind] = observation(issued, values)
    return result


def covered_deliveries(metrics, covered):
    """Supplement the existing coverage verdict without changing its gates."""
    saved = metrics.get("delivery_p99_by_route")
    if not covered or not saved:
        return set()
    routes = set()
    for key, item in delivery_p99_by_route(metrics).items():
        kind, _, route = key.partition("/")
        target = "exact" if kind == "forced" else "normal"
        if kind == "normal" and route == "materialized_temporal":
            target = "materialized"
        if (
            target in covered
            and item["p99_ns"] is not None
            and (metrics.get("size") != "release" or item["samples"] >= 100)
            and item == saved.get(key)
        ):
            routes.add(key)
    return routes


def unmet_targets(metrics):
    # Presence of a successful profile on one route cannot qualify another.
    observations = metrics.get("p99_observations", {})
    missing = []
    for key in ENGINEERING_MS:
        observed = observations.get(key, {})
        if not observed.get("samples") or observed.get("below_target") is not True:
            missing.append(key)
    return missing


def internal_admission_ok(metrics):
    # Same terminal failures as check_statement_admission in the traced
    # soak. The untraced server logs these too. Ignore ordinary recaptures.
    evidence = metrics.get("admission")
    counts = evidence.get("counts") if isinstance(evidence, dict) else None
    if not isinstance(counts, dict):
        return False
    terminal = (
        "read_index_timeout",
        "apply_timeout",
        "uncertain_apply",
        "callback_error",
    )
    for key in terminal:
        count = counts.get(key, 0)
        if type(count) is not int or count != 0:
            return False
    return True


def workload_checks(metrics):
    """Distinguish the four operation targets from client workload coverage."""
    normal = metrics.get("p99_observations", {}).get("normal", {})
    pooled = metrics.get("p99_observations", {}).get("acquisition", {})
    mix = metrics.get("admission_by_intent", {}).get("fixed_3_to_1_p99_ms")
    paced = metrics.get("reader_mode") == "mixed" and metrics.get("reader_period_ns")
    return {
        "internal_admission": internal_admission_ok(metrics),
        # Require enough actual on-time responses for each stream type's
        # offered rank as well as the separate issued-service percentile.
        "offered_deadlines": all(
            metrics.get("pacing_by_intent", {}).get(kind, {}).get("offered_target_met")
            is True
            for kind in ("normal", "forced")
        )
        if paced
        else None,
        # Keep the original normal-client check including all declines.
        "normal_including_fallbacks": bool(normal.get("samples"))
        and normal.get("below_target") is True,
        # Missing slower slots may change the observed mix appreciably.
        # Preserve the actual observed percentile alongside this control.
        "paced_mix_acquisition": (
            mix is not None
            and pooled.get("target_below_ms") is not None
            and mix < pooled["target_below_ms"]
        )
        if paced
        else None,
    }


def offered_p99_observable(metrics):
    """Can every stream supply the nearest-rank p99 of its offered slots?

    This checks demand coverage independently of the actual latency of
    completed calls. Missing offers have no measured response time.
    """
    if not metrics.get("reader_period_ns"):
        return None
    streams = metrics.get("reader_streams")
    if not isinstance(streams, list) or not streams:
        return False
    return all(
        isinstance(s, dict)
        and type(s.get("scheduled")) is int
        and s["scheduled"] > 0
        and type(s.get("issued")) is int
        and (99 * s["scheduled"] + 99) // 100 <= s["issued"] <= s["scheduled"]
        for s in streams
    )


def host_exclusions(metrics, *, compiler_overlap=False):
    """A missing observation is not evidence that no other work ran."""
    reasons = []
    samples = metrics.get("host_samples")
    gap = metrics.get("host_longest_gap_seconds")
    # The independent one-second monitor samples both endpoints. Allow
    # scheduling jitter, but exclude gaps spanning two polling intervals.
    if type(samples) is not int or samples < 2:
        reasons.append("missing_host_samples")
    if metrics.get("host_probe_failures") != {}:
        reasons.append("host_probe_failed")
    if type(gap) not in (int, float) or not 0 < gap <= 2:
        reasons.append("host_probe_gap")
    for name in ("zig", "antfly"):
        competing = metrics.get("competing_" + name + "_by_batch")
        if not isinstance(competing, dict):
            reasons.append("missing_" + name + "_samples")
        elif competing or (name == "zig" and compiler_overlap):
            reasons.append(name + "_overlap")
    return reasons


def timing_exclusions(metrics, *, compiler_overlap=False):
    reasons = host_exclusions(metrics, compiler_overlap=compiler_overlap)
    if metrics.get("convergence_only") is not False:
        reasons.append(
            "convergence_only"
            if metrics.get("convergence_only")
            else "missing_timing_intent"
        )
    return reasons


def release_progress_ok(report, shards, rounds, *, replay_dispatch=False):
    """Reject stale, partial or mismatched fresh evidence before comparing p99."""
    evidence = report.get("revision_progress", {})
    rows = report.get("seed_rows_by_range", ())
    routes = evidence.get("by_route", {})
    counts = report.get("latency_by_route", {})
    required = {"normal/materialized_temporal", "forced/scan"}
    if (
        evidence.get("evidence") != "by_dispatch"
        or len(rows) != shards
        or any(type(n) is not int or n < 0 for n in rows)
        or not required <= routes.keys()
        or routes.keys() != counts.keys()
    ):
        return False
    populated = sum(n > 0 for n in rows)
    if populated == 0 or populated != evidence.get("populated_shards"):
        return False

    def samples(part):
        n = part.get("worst_gap_revisions_per_reply", {}).get("samples")
        if type(n) is not int or n < 0:
            return None
        if part.get("shard_gap_revisions", {}).get("samples") != n * shards:
            return None
        return n

    starts = range(0, rounds, 200)
    if replay_dispatch:
        # release_window_ok already checked the writer and reader clocks.
        # A dispatch exactly at confirmation belongs to the next window,
        # even if an earlier query on the same route finishes after it.
        raw = report["read_samples_ns"]
        if routes.keys() != raw.keys():
            return False
        boundaries = [
            r["start_ns"] + r["confirmed_ns"] for r in report["receipts"][199::200]
        ]
    completed = 0
    for label, route in routes.items():
        windows = route.get("windows", ())
        if len(windows) != len(starts):
            return False
        if replay_dispatch:
            dispatched = Counter(
                bisect_right(boundaries, ns) for ns in raw[label]["start"]
            )
        total = 0
        for i, (start, window) in enumerate(zip(starts, windows)):
            count = samples(window)
            if (
                count is None
                or (replay_dispatch and count != dispatched[i])
                or window.get("after_confirmed") != start
                or window.get("through_batch") != min(start + 200, rounds)
            ):
                return False
            if label in required and (
                not count
                or window.get("reads_advanced") != populated
                or window.get("stalled_with_new_target") != 0
            ):
                return False
            total += count
        if samples(route) != total or total != counts[label].get("count"):
            return False
        completed += total
    return completed == report.get("completed")


def matches_fields(recorded, expected):
    # JSON booleans must never stand in for counts or integer clock values.
    return isinstance(recorded, dict) and all(
        type(recorded.get(key)) is type(value) and recorded[key] == value
        for key, value in expected.items()
    )


def release_read_clocks_ok(report, period, end):
    """Replay the native fixture's dispatch slots and final response clock."""
    streams = report["reader_streams"]
    intervals = [[] for _ in streams]
    last = end
    raw = report.get("read_samples_ns")
    if not period or not isinstance(raw, dict) or not raw:
        return False
    for route, samples in raw.items():
        kind, _, path = route.partition("/")
        if not path or path == "failed" or not isinstance(samples, dict):
            return False
        keys = ("reader", "start", "dispatch_delay", "admission", "delivery", "client")
        clocks = [samples.get(key) for key in keys]
        if not clocks[0] or any(
            not isinstance(t, list) or len(t) != len(clocks[0]) for t in clocks
        ):
            return False
        # Routes combine multiple readers. Their starts need not be ordered.
        for row in zip(*clocks, strict=True):
            if not all(type(t) is int for t in row):
                return False
            reader, start, delay, admission, delivery, client = row
            if not 0 <= reader < len(streams) or streams[reader]["kind"] != kind:
                return False
            if not 0 <= start < end or not 0 < admission <= delivery <= client:
                return False
            if delay != start % period:
                return False
            intervals[reader].append((start, start + client))
            last = max(last, start + client)
    # Merge each reader's routes. A slow validation or missed slot belongs
    # to that reader even when another normal reader is already available.
    for stream, spans in zip(streams, intervals, strict=True):
        ready = completed = overruns = late_slots = 0
        for start, finish in sorted(spans):
            if start < ready:
                return False
            next_slot = (start // period + 1) * period
            ready = max(finish, next_slot)
            completed += finish < end
            overruns += finish - start > period
            late_slots += finish > next_slot
        expected = dict(
            issued=len(spans),
            completed=completed,
            correct=completed,
            drained=len(spans) - completed,
            started_after_window=0,
            overruns=overruns,
            slot_overruns=late_slots,
        )
        if not matches_fields(stream, expected):
            return False
    # The final receipt closes dispatch. In-flight clients can still finish
    # at or after that instant and the last reply determines the drain.
    return last == round(report["seconds"] * 1e9) and last - end == round(
        report["reader_drain_seconds"] * 1e9
    )


def release_writer_mismatches(report):
    """Replay validated client completions and the separate HTTP delivery interval."""
    receipts = report["receipts"]
    first = receipts[0]["start_ns"] + receipts[0]["confirmed_ns"]
    end = receipts[-1]["start_ns"] + receipts[-1]["confirmed_ns"]
    start = report.get("writer_start_ns")
    if type(start) is not int or not 0 <= start <= receipts[0]["start_ns"]:
        return ["writer_window"]
    elapsed = end - start
    before = completed = materialized = drained = 0
    delivered, advanced = Counter(), Counter()
    for route, samples in report["read_samples_ns"].items():
        changed = samples.get("advanced")
        if not isinstance(changed, list) or len(changed) != len(samples["start"]):
            return ["replacement_overlap"]
        for t, client, delivery, moved in zip(
            samples["start"],
            samples["client"],
            samples["delivery"],
            changed,
            strict=True,
        ):
            if type(moved) is not bool:
                return ["replacement_overlap"]
            if t + client < start:
                before += 1
            elif t + client >= end:
                drained += 1
            else:
                completed += 1
                materialized += route == "normal/materialized_temporal"
            # A response can arrive during replacements and finish validation
            # after the writer stops. Only delivery proves replacement overlap.
            if first < t + delivery < end:
                delivered[route] += 1
                if moved:
                    advanced[route] += 1

    issues = []
    expected = dict(
        before=before,
        completed=completed,
        correct=completed,
        materialized=materialized,
        drained=drained,
        correct_reads_s=completed * 1e9 / elapsed,
    )
    if not matches_fields(report.get("writer_window"), expected) or not matches_fields(
        report,
        dict(
            writer_seconds=elapsed / 1e9,
            confirmed_batches_s=len(receipts) * 1e9 / elapsed,
        ),
    ):
        issues.append("writer_window")
    overlap = report.get("replacement_overlap")
    if (
        not isinstance(overlap, dict)
        or not {"normal/materialized_temporal", "forced/scan"} <= advanced.keys()
        or any(
            not matches_fields(overlap.get(key), counts)
            or overlap[key].keys() != counts.keys()
            for key, counts in (("delivered", delivered), ("advanced", advanced))
        )
    ):
        issues.append("replacement_overlap")
    return issues


def release_window_ok(report, period, *, require_read_clocks=False):
    """Bind host coverage and offered demand to the writer's independent clock."""
    end = 0
    for receipt in report.get("receipts", ()):
        start, elapsed = receipt.get("start_ns"), receipt.get("confirmed_ns")
        if (
            type(start) is not int
            or type(elapsed) is not int
            or start < end
            or elapsed <= 0
        ):
            return False
        end = start + elapsed
    # The last confirmation closes dispatch. Host probes also bracket the
    # final replies, but those extra seconds create no new reader slots.
    probes = report.get("host_samples")
    gap = report.get("host_longest_gap_seconds")
    drain, seconds = report.get("reader_drain_seconds"), report.get("seconds")
    if (
        not end
        or type(probes) is not int
        or type(gap) not in (int, float)
        or type(drain) not in (int, float)
        or type(seconds) not in (int, float)
        or not 0 <= drain <= seconds <= (probes - 1) * gap + 1e-9
        or not abs(seconds - drain - end / 1e9) <= 1e-9
    ):
        return False
    if require_read_clocks and not release_read_clocks_ok(report, period, end):
        return False
    if not period:
        return True
    slots = (end + period - 1) // period
    streams = report["reader_streams"]
    if any(
        type(stream.get("scheduled")) is not int
        or stream["scheduled"] != slots
        or type(stream.get("issued")) is not int
        or not 0 <= stream["issued"] <= slots
        or type(stream.get("missed")) is not int
        or stream["missed"] != slots - stream["issued"]
        for stream in streams
    ):
        return False
    expected = replay_pacing(report, ENGINEERING_MS)
    if expected is None:
        return False
    for kind, values in expected.items():
        pace = report.get("pacing_by_intent", {}).get(kind, {})
        if not matches_fields(pace, values):
            return False
    return report.get("admission_by_intent", {}).get(
        "fixed_3_to_1_p99_ms"
    ) == replay_mix(report)


def replay_mix(report):
    populations = admission_populations(report)
    streams = report["reader_streams"]
    for kind, samples in populations.items():
        if len(samples) != sum(s["issued"] for s in streams if s["kind"] == kind):
            return None
    return fixed_admission_p99_ms(
        Counter(populations["normal"]), Counter(populations["forced"])
    )


def replay_pacing(report, limits):
    """Recompute each offered deadline including dispatch delay and missed slots."""
    period = report.get("reader_period_ns")
    if not period:
        return {}
    result = {}
    for kind, operation in (("normal", "materialized"), ("forced", "exact")):
        streams = [s for s in report.get("reader_streams", ()) if s.get("kind") == kind]
        if not streams or any(
            type(s.get("scheduled")) is not int
            or type(s.get("issued")) is not int
            or not 0 <= s["issued"] <= s["scheduled"]
            or s["scheduled"] <= 0
            for s in streams
        ):
            return None
        issued = sum(s["issued"] for s in streams)
        offered = sum(s["scheduled"] for s in streams)
        rank = (99 * offered + 99) // 100
        limit_ms = limits[operation]
        # A successful request can still be late for its assigned slot.
        # Replay the original pair, never two independently sorted tails.
        seen = timely = 0
        for key, samples in report.get("read_samples_ns", {}).items():
            if not key.startswith(kind + "/"):
                continue
            delays = samples.get("dispatch_delay")
            elapsed = samples["client"]
            if not isinstance(delays, list) or len(delays) != len(elapsed):
                return None
            seen += len(delays)
            for delay, wall in zip(delays, elapsed, strict=True):
                if (
                    type(delay) is not int
                    or not 0 <= delay < period
                    or type(wall) is not int
                    or wall <= 0
                ):
                    return None
                if not key.endswith("/failed") and delay + wall < limit_ms * 1_000_000:
                    timely += 1
        if seen != issued:
            return None
        result[kind] = dict(
            scheduled=offered,
            issued=issued,
            offered_rank=rank,
            on_time=timely,
            offered_target_met=timely >= rank if issued >= rank else None,
        )
    return result


def release_assessment(metrics):
    """Evaluate latency only. Correctness, workload and host gates are independent."""
    observations = p99_observations(metrics, limits=RELEASE_MS)
    paced = metrics.get("reader_period_ns")
    replayed = dict(
        metrics,
        p99_observations=observations,
        pacing_by_intent=replay_pacing(metrics, RELEASE_MS) or {},
        admission_by_intent=dict(
            fixed_3_to_1_p99_ms=replay_mix(metrics) if paced else None
        ),
    )
    return dict(
        p99_observations=observations,
        pacing_by_intent=replayed["pacing_by_intent"],
        unmet_targets=unmet_targets(replayed),
        workload_checks=workload_checks(replayed),
    )


def workload_mismatches(manifest, arm, metrics):
    """Bind a successful report to this invocation, even when binaries are reused."""
    rows, shards, rounds = SIZES[manifest["size"]]
    period = manifest["reader_period_ms"] * 1_000_000
    profile = fixture_arm(arm)
    require_read_clocks = profile == "fresh" and manifest.get("release_series")
    expected = dict(
        arm=profile,
        size=manifest["size"],
        layout=manifest["layout"],
        unique_documents=manifest["unique_documents"],
        workload=manifest["workload"],
        reader_mode="mixed",
        reader_period_ns=period,
        data_control_tick_ms=manifest["data_control_tick_ms"],
        replacement_sync="full_index",
        rows=rows,
        shards=shards,
        requested=rounds,
    )
    mismatches = [
        key
        for key, value in expected.items()
        if type(metrics.get(key)) is not type(value) or metrics[key] != value
    ]
    streams = metrics.get("reader_streams")
    if (
        not isinstance(streams, list)
        or len(streams) != 4
        or any(
            not isinstance(stream, dict)
            or type(stream.get("reader")) is not int
            or stream["reader"] != i
            or stream.get("kind") != ("forced" if i == 3 else "normal")
            or (stream.get("scheduled") is not None) != bool(period)
            for i, stream in enumerate(streams)
        )
    ):
        mismatches.append("reader_streams")
    receipts = metrics.get("receipts", ())
    if len(receipts) != rounds or any(
        type(receipt.get("rows")) is not int or receipt["rows"] != (24, 120)[i % 2]
        for i, receipt in enumerate(receipts)
    ):
        mismatches.append("receipt_rows")
    if manifest["size"] == "release" and not mismatches:
        # Bind the layout to the actual seeded ranges on every arm. A
        # smaller roster can otherwise hide a stalled owner on fresh.
        seed = [rows // shards] * shards
        if manifest["layout"] == "skewed":
            seed = [0] * shards
            for index, weight in ((0, 3), (7, 1), (9, 2), (15, 6)):
                seed[index] = rows // 12 * weight
        if metrics.get("seed_rows_by_range") != seed:
            mismatches.append("seed_rows_by_range")
        if not release_window_ok(
            metrics, period, require_read_clocks=require_read_clocks
        ):
            mismatches.append("release_window")
        elif require_read_clocks:
            mismatches.extend(release_writer_mismatches(metrics))
    if (
        profile == "fresh"
        and manifest["size"] == "release"
        and not release_progress_ok(
            metrics,
            shards,
            rounds,
            replay_dispatch=require_read_clocks and not mismatches,
        )
    ):
        mismatches.append("revision_progress")
    if manifest["size"] == "release" and not verified_read_probes(metrics, rounds):
        mismatches.append("read_probes")
    return mismatches


def verified_read_probes(metrics, rounds):
    """Recheck the raw pre-write, post-write and changed-row evidence on replay."""
    receipts = metrics.get("sentinel_receipts")
    if (
        metrics.get("initial") != "ok"
        or metrics.get("final") != ["ok", "ok"]
        or metrics.get("sentinel") != ["ok", "ok"]
        or type(rounds) is not int
        or rounds <= 0
        or not isinstance(receipts, list)
        or len(receipts) != 1
        or not isinstance(receipts[0], dict)
    ):
        return False
    # A 202 is only acceptable after confirm_batch has checked visibility.
    # This unmeasured receipt never counts toward full_index commit latency.
    receipt = receipts[0]
    ack, end = receipt.get("ack_ns"), receipt.get("confirmed_ns")
    return (
        type(receipt.get("batch")) is int
        and receipt["batch"] == rounds + 1
        and type(receipt.get("rows")) is int
        and receipt["rows"] == 1
        and receipt.get("status") in ("committed", "committed_pending")
        and type(ack) is int
        and type(end) is int
        and 0 < ack <= end
    )


def covered_metrics(run):
    """Check the sample populations independently of the latency limits."""
    metrics = run.get("metrics", {})
    reads = metrics.get("completed")
    writes = metrics.get("requested")
    native = fixture_arm(run.get("arm")) == "fresh"
    if (
        run.get("exit_code") != 0
        or run.get("workload_mismatches")
        or run.get("compiler_overlap") is not False
        or metrics.get("workload_verified") is not True
        or (native and not internal_admission_ok(metrics))
        or timing_exclusions(metrics)
        or not reads
        or metrics.get("outcomes") != {"ok": reads}
        or not writes
        or metrics.get("batches") != writes
        or (
            metrics.get("size") == "release"
            and not verified_read_probes(metrics, writes)
        )
    ):
        return set()

    # An older arm can have complete client timings without native profiles.
    streams = metrics.get("reader_streams", ())
    materialized = metrics.get("latency_by_route", {}).get(
        "normal/materialized_temporal", {}
    )
    expected = {
        "normal": sum(s["issued"] for s in streams if s["kind"] == "normal"),
        "exact": sum(s["issued"] for s in streams if s["kind"] == "forced"),
        "materialized": materialized.get("count"),
    }
    if metrics.get("workload") == "concurrent":
        # A materialization before the first confirmation does not prove
        # the route remained available during replacements.
        proof = "advanced" if native else "delivered"
        evidence = (metrics.get("replacement_overlap") or {}).get(proof) or {}
        count = evidence.get("normal/materialized_temporal")
        if not (metrics.get("writer_window") or {}).get("materialized") or (
            metrics.get("size") == "release" and (type(count) is not int or count <= 0)
        ):
            del expected["materialized"]
    clocks = metrics.get("native_phases", {}).get("milliseconds", {})
    if not native or all(
        clocks.get("admission_" + part, {}).get("samples") == reads
        for part in ("route", "route_lookup", "route_descriptors")
    ):
        expected["acquisition"] = reads
    expected["confirmed_commit"] = writes

    # Recompute the reported values, their denominators and strict threshold
    # decisions. Reject a stale summary even if its sample count matches.
    observed = metrics.get("p99_observations", {})
    replayed = p99_observations(metrics)
    return {
        key
        for key, count in expected.items()
        if count
        and replayed[key]["samples"] == count
        and replayed[key]["below_target"] is not None
        and replayed[key] == observed.get(key)
    }


def comparison_coverage(runs, order):
    """Require support on every repeat of both arms, without pooling runs."""
    coverage = {}
    for arm in dict.fromkeys(order):
        # Preserve issued-request evidence on each run. If one stream missed
        # its offered rank, all operations experienced a different load.
        repeats, deliveries = [], []
        for run in runs:
            if run["arm"] != arm:
                continue
            metrics = run.get("metrics", {})
            observed = offered_p99_observable(metrics)
            supported = covered_metrics(run) if observed is not False else set()
            repeats.append(supported)
            deliveries.append(covered_deliveries(metrics, supported))
        complete = len(repeats) == order.count(arm)
        coverage[arm] = dict(
            runs=len(repeats),
            expected_runs=order.count(arm),
            covered=sorted(set.intersection(*repeats)) if complete else [],
            delivery_covered=sorted(set.intersection(*deliveries)) if complete else [],
        )
    fresh = set(coverage["fresh"]["covered"])
    fresh_delivery = set(coverage["fresh"]["delivery_covered"])
    for arm, summary in coverage.items():
        if arm != "fresh":
            summary["comparable_to_fresh"] = sorted(
                fresh.intersection(summary["covered"])
            )
            summary["delivery_comparable_to_fresh"] = sorted(
                fresh_delivery.intersection(summary["delivery_covered"])
            )
    return coverage


def missing_comparisons(coverage):
    """Legacy servers need the client populations, not internal admission traces."""
    missing = {}
    for arm, summary in coverage.items():
        required = {"normal", "materialized", "exact", "confirmed_commit"}
        if fixture_arm(arm) == "fresh":
            required.add("acquisition")
        absent = required.difference(
            summary.get("comparable_to_fresh", summary["covered"])
        )
        if absent:
            missing[arm] = sorted(absent)
    return missing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path, help="clean checkout of --base-ref")
    parser.add_argument(
        "output", type=Path, help="new directory for binaries and reports"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--native-main",
        action="store_true",
        help="compare native origin/main and the candidate without a historical control",
    )
    mode.add_argument(
        "--disabled-root",
        type=Path,
        help=f"clean checkout of {DISABLED_COMMIT} for the historical off control",
    )
    parser.add_argument(
        "--size",
        choices=tuple(SIZES),
        default="small",
        help="large uses the release data with the medium run length for diagnosis",
    )
    parser.add_argument(
        "--layout",
        choices=("skewed", "balanced"),
        default="skewed",
        help="preserve the original sparse hot ranges or seed all initial ranges evenly",
    )
    parser.add_argument(
        "--unique-documents",
        action="store_true",
        help="diagnostic only, give each row a distinct time within its original hour",
    )
    parser.add_argument(
        "--release-line",
        type=Path,
        help="additional clean origin/v0.3.x checkout for comparisons against main",
    )
    parser.add_argument(
        "--optimized",
        action="store_true",
        help="use release fast builds for diagnostics (automatic for release size)",
    )
    parser.add_argument(
        "--base-ref",
        default="origin/main",
        help="origin/main (default), origin/v0.3.x, or a commit ID for diagnostics",
    )
    builds = parser.add_mutually_exclusive_group()
    builds.add_argument(
        "--reuse", type=Path, help="reuse verified binaries, always rerun measurements"
    )
    builds.add_argument(
        "--build-main-only",
        action="store_true",
        help="stage the native main executable without building or measuring a candidate",
    )
    builds.add_argument(
        "--reuse-main",
        type=Path,
        help="reuse only verified native main, build the candidate and rerun both arms",
    )
    parser.add_argument(
        "--data-control-tick-ms",
        type=int,
        default=5,
        help="data maintenance interval in ms, use 100 to test the serving default",
    )
    parser.add_argument(
        "--reader-period-ms",
        type=int,
        default=0,
        help="per-reader cadence, 100 for paced latency or zero for saturation",
    )
    parser.add_argument(
        "--measurement-timeout-s",
        type=int,
        default=3600,
        help="wall-time limit for each pytest run including setup and teardown (default 3600)",
    )
    parser.add_argument(
        "--isolated",
        action="store_true",
        help="diagnostic only: time fixed read-only traffic, then write-only traffic",
    )
    parser.add_argument(
        "--serial",
        action="store_true",
        help="run the isolated reader streams sequentially to measure uncontended latency",
    )
    parser.add_argument(
        "--release-series",
        action="store_true",
        help="run three candidates interleaved with native main on the paced release fixture",
    )
    args = parser.parse_args()
    if args.native_main and (args.base_ref != "origin/main" or args.release_line):
        parser.error("--native-main requires origin/main and excludes --release-line")
    if (args.build_main_only or args.reuse_main) and not args.native_main:
        parser.error("Independent main staging requires --native-main")
    historic = args.base_ref not in BASE_ARMS
    if historic and (
        args.size == "release" or not re.fullmatch("[0-9a-f]{8,40}", args.base_ref)
    ):
        parser.error("Use origin/main or origin/v0.3.x for release controls")
    base_arm = "main" if args.native_main else BASE_ARMS.get(args.base_ref, "upstream")
    if args.release_line and base_arm == "v03":
        parser.error("--release-line duplicates the origin/v0.3.x baseline")
    if args.serial and not args.isolated:
        parser.error("--serial requires --isolated")
    if args.isolated and (args.size == "release" or args.reader_period_ms):
        parser.error("Isolated controls are unpaced diagnostics only")
    if not 1 <= args.data_control_tick_ms <= 60_000:
        parser.error("Data control interval must be 1..60000 ms")
    if args.reader_period_ms < 0:
        parser.error("Reader cadence cannot be negative")
    if args.measurement_timeout_s <= 0:
        parser.error("Measurement timeout must be positive")
    scope = qualification_kind(
        args.size,
        args.layout,
        args.reader_period_ms,
        args.data_control_tick_ms,
        unique_documents=args.unique_documents,
    )
    if args.release_series and (
        not args.native_main or args.build_main_only or scope != "latency"
    ):
        parser.error(
            "--release-series requires --native-main --size release --layout skewed --reader-period-ms 100 and the 5 ms control tick"
        )
    check_targets = scope != "diagnostic"
    baseline, output = args.baseline.resolve(), args.output.resolve()
    if historic:
        base = git(ROOT, "rev-parse", "--verify", f"{args.base_ref}^{{commit}}")
        if not base.startswith(args.base_ref):
            parser.error("The diagnostic baseline must name its commit by ID")
    else:
        base = remote_commit(args.base_ref)
    candidate = git(ROOT, "rev-parse", "HEAD")
    sources = {}
    if args.release_line:
        sources["v03"] = (args.release_line.resolve(), remote_commit("origin/v0.3.x"))
    sources[base_arm] = (baseline, base)
    if args.disabled_root:
        sources["off"] = (args.disabled_root.resolve(), DISABLED_COMMIT)
    if not args.build_main_only:
        sources["fresh"] = (ROOT, candidate)
    arms = tuple(sources)
    roots, revisions = zip(*sources.values())
    if len(set(roots)) != len(arms) or len(set(revisions)) != len(arms):
        parser.error("Each comparison arm requires a distinct checkout and revision")
    if not sources_unchanged(sources):
        parser.error("Supply clean checkout roots matching the requested revisions")
    disabled_merge_base = None
    disabled_caveat = None
    try:
        if git(ROOT, "merge-base", base, candidate) != base:
            parser.error("The candidate must contain the baseline commit")
        # Main can advance after the last switchable revision. Check the two
        # parents independently in the candidate checkout. A v0.3.x backport
        # only needs its release baseline in its own history.
        if base_arm == "upstream":
            if git(ROOT, "merge-base", DISABLED_COMMIT, candidate) != DISABLED_COMMIT:
                parser.error("The main candidate must contain the disabled control")
            disabled_merge_base = git(ROOT, "merge-base", base, DISABLED_COMMIT)
            if disabled_merge_base != base:
                if historic:
                    parser.error(
                        "The disabled control must contain the historical baseline"
                    )
                disabled_caveat = (
                    f"The historical off control and upstream share {disabled_merge_base}. "
                    "Differences include intervening upstream changes and cannot "
                    "isolate the cost of activation."
                )
                print(disabled_caveat, flush=True)
    except subprocess.CalledProcessError:
        parser.error("Cannot verify the comparison revisions' common history")
    output.mkdir(parents=True, exist_ok=False)
    # Each arm runs the same single fixture in this checkout. Inherited
    # pytest options can repeat it, start workers or load another checkout.
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("ANTFLY_")
        and k not in {"PYTEST_ADDOPTS", "PYTEST_PLUGINS", "PYTHONPATH"}
    }
    optimized = args.optimized or args.size == "release"
    node = platform.node()
    manifest = dict(
        optimize="fast" if optimized else "debug",
        base_ref=args.base_ref,
        base_arm=base_arm,
        base_commit=base,
        upstream=base if base_arm in ("main", "upstream") else None,
        release_line=sources["v03"][1] if "v03" in sources else None,
        disabled_commit=DISABLED_COMMIT if "off" in sources else None,
        disabled_merge_base=disabled_merge_base,
        disabled_caveat=disabled_caveat,
        candidate=candidate,
        size=args.size,
        layout=args.layout,
        unique_documents=args.unique_documents,
        workload="serial"
        if args.serial
        else "isolated"
        if args.isolated
        else "concurrent",
        host=platform.platform(),
        host_id=hashlib.sha256(node.encode()).hexdigest() if node else None,
        cpu=os.cpu_count(),
        nofile=resource.getrlimit(resource.RLIMIT_NOFILE),
        zig=subprocess.check_output(["zig", "version"], text=True).strip(),
        binaries={},
        build_verified=False,
        complete=False,
        runs=[],
        measurement_timeout_s=args.measurement_timeout_s,
        reader_period_ms=args.reader_period_ms,
        data_control_tick_ms=args.data_control_tick_ms,
        qualification=scope in ("latency", "saturation"),
        qualification_kind=scope,
        enforce_targets=check_targets,
        release_series=args.release_series,
        engineering_ms=ENGINEERING_MS,
        release_ms=RELEASE_MS,
        performance_review="pending",
    )

    def save():
        pending = output / "manifest.json.tmp"
        pending.write_text(json.dumps(manifest, indent=2))
        pending.replace(output / "manifest.json")

    def verify_baseline(index, phase):
        # A fetch in another worktree can move origin/main without changing
        # either detached checkout. Keep the original pin and any finished runs.
        if not args.native_main:
            return True
        try:
            actual = remote_commit(args.base_ref)
        except (OSError, subprocess.CalledProcessError):
            actual = None
        if actual == base:
            return True
        mismatch = dict(
            ref=args.base_ref, expected=base, actual=actual, index=index, phase=phase
        )
        print("Native baseline changed or unavailable", mismatch, flush=True)
        manifest["baseline_mismatch"] = mismatch
        save()
        return False

    def verify_executable(arm, index, phase):
        # A long build or idle wait can separate the install from a measured
        # run by hours. Check outside the timed region, including mirrored runs.
        expected = manifest["binaries"][arm]["sha256"]
        try:
            actual = executable_digest(output / arm / "antfly")
        except OSError:
            actual = None
        if actual == expected:
            return True
        print("Comparison executable changed", arm, index, phase, flush=True)
        manifest.update(
            build_verified=False,
            complete=False,
            artifact_mismatch={
                "arm": arm,
                "index": index,
                "phase": phase,
                "expected": expected,
                "actual": actual,
            },
        )
        save()
        return False

    # A shared host can release its build slot between two long builds.
    # Only the control can survive candidate changes. A staged control alone
    # is never a verified comparison, and contributes no measurement data.
    control = None
    if args.reuse_main:
        staged = read_evidence(args.reuse_main / "manifest.json")
        if (
            not staged
            or not same_build_context(staged, manifest)
            or not (
                staged.get("main_staged") is True
                or staged.get("build_verified") is True
            )
            or not isinstance(staged.get("binaries"), dict)
            or not isinstance(staged["binaries"].get("main"), dict)
        ):
            parser.error("Main requires a verified native control on this host")
        control = staged["binaries"]["main"]

    prior = None
    if args.reuse:
        prior = json.loads((args.reuse / "manifest.json").read_text())
        if (args.native_main or check_targets) and not exact_build(
            prior, manifest, sources
        ):
            parser.error(
                "Reuse requires a verified build of these exact arms on this host"
            )
        if any(
            prior.get(key) != manifest[key]
            for key in ("host", "cpu", "zig", *BASELINE_FIELDS)
        ):
            parser.error("Comparison platform or baseline changed")
        if prior.get("optimize", "debug") != manifest["optimize"]:
            parser.error("Cannot reuse binaries with a different optimization mode")
        original = prior.get("built_candidate", prior["candidate"])
        changed = git(ROOT, "diff", "--name-only", original, candidate, "--")
        if set(changed.splitlines()) - {
            "docs/design/published-search-reads.md",
            "scripts/ci/zig-statement-compare.py",
            "zig/e2e/antfly/test_hourly_comparison.py",
        }:
            parser.error("Candidate sources changed since the comparison build")
        manifest["built_candidate"] = original

    save()
    failed = False
    for arm in arms:
        dest = output / arm
        dest.mkdir()
        source, commit = sources[arm]
        wrapper = Path("tools/run_bounded_zig_build.py")
        driver = (
            [sys.executable, str(wrapper), "--"]
            if (source / "zig" / wrapper).is_file()
            else ["zig"]
        )
        cmd = [*driver, "build", "antfly", "-Dstrip=true", "-j1"]
        if optimized:
            cmd.append("--release=fast")
        if arm == "off":
            cmd.extend(
                [
                    "-Dstatement-timeline=off",
                    "-Dstatement-terminal-trace=false",
                    "-Dstatement-ordered-apply=true",
                ]
            )
        elif fixture_arm(arm) == "fresh":
            if args.native_main:
                cmd.append("-Dlocal-inference=false")
            cmd.append("-Dstatement-terminal-trace=false")
        binary = dest / "antfly"
        # A prior three-arm run can supply the identical candidate and
        # main binaries while the additional release control builds fresh.
        cached = control if arm == "main" else None
        if prior is not None:
            cached = prior["binaries"].get(arm)
        if (
            cached is not None
            and arm == "v03"
            and prior.get("release_line") != manifest["release_line"]
        ):
            parser.error("Release-line revision changed")
        if cached is not None:
            if arm == "fresh":
                commit = manifest["built_candidate"]
            copy_binary((args.reuse or args.reuse_main) / arm / "antfly", binary)
        else:
            print(arm, commit, *cmd, flush=True)
            if not build_arm(source, dest, cmd, env):
                print(f"{arm} build failed. See {dest / 'build.log'}", flush=True)
                failed = True
                continue
        digest = executable_digest(binary)
        artifact = dict(
            commit=commit, sha256=digest, build=cmd, isolated_workspace=True
        )
        if cached is not None and cached != artifact:
            parser.error(f"{arm} source, digest or build options changed")
        manifest["binaries"][arm] = artifact
        save()
    # Never spend a release run on duplicate or missing executables.
    if len({item["sha256"] for item in manifest["binaries"].values()}) != len(arms):
        failed = True
        if args.native_main or args.size == "release":
            manifest["complete"] = False
            save()
            return 1
    # Seal build provenance before waiting for an idle host. Neither a busy
    # machine nor a missed timing target invalidates an otherwise clean build.
    # Diagnostic reuse of older or different sources cannot certify a new build.
    if not sources_unchanged(sources):
        manifest["complete"] = False
        save()
        return 1
    if args.build_main_only:
        manifest.update(main_staged=not failed, qualification=False)
        save()
        return int(failed)
    manifest["build_verified"] = not failed and (
        prior is None or exact_build(prior, manifest, sources)
    )
    save()
    # Mirror the order to expose cache warming and host drift. Never overlap
    # compilers and measured requests or share a database between arms.
    order = arms + arms[::-1] if args.size != "small" else arms
    if args.release_series:
        # One uninterrupted sequence on the same binaries and host. Bracket
        # the third candidate with main so drift affects both populations.
        order += arms[::-1]
    manifest["order"] = order
    for index, arm in enumerate(order):
        if arm not in manifest["binaries"]:
            continue
        dest = output / arm
        report = dest / f"{index}.json"
        start = time.monotonic()
        previous = [r["pre_load"][0] for r in manifest["runs"]]
        sample = host_sample()
        if args.size == "release":
            while sample["zig_processes"] or not comparable(
                sample["load"][0], previous, os.cpu_count()
            ):
                if time.monotonic() - start >= 300:
                    manifest.update(complete=False, busy_before=arm, host_sample=sample)
                    save()
                    print(
                        "Host busy before",
                        arm,
                        sample["zig_processes"],
                        "Zig processes",
                        flush=True,
                    )
                    return 1
                time.sleep(5)
                sample = host_sample()
        profile = fixture_arm(arm)
        run = dict(
            arm=arm,
            fixture_arm=profile,
            commit=manifest["binaries"][arm]["commit"],
            index=index,
            pre_load=sample["load"],
            before=sample,
            started_unix_ns=time.time_ns(),
            idle_wait_s=time.monotonic() - start,
        )
        run["free_bytes"] = shutil.disk_usage(tempfile.gettempdir()).free
        if run["free_bytes"] < 20 << 30:
            print("Insufficient fixture disk headroom before", arm, flush=True)
            failed = True
            break
        if not verify_executable(arm, index, "before"):
            return 1
        if not verify_baseline(index, "before"):
            return 1
        progress = dest / f"{index}.progress.json"
        # The first fixture callback runs only after both servers start.
        progress.write_text(
            json.dumps(dict(phase="pytest_setup", sampled_ns=time.monotonic_ns()))
        )
        manifest["running"] = dict(
            arm=arm,
            fixture_arm=profile,
            index=index,
            progress=str(progress.relative_to(output)),
        )
        save()
        print("Measuring", arm, run["commit"], index, flush=True)
        launched = time.monotonic()
        with (dest / f"{index}.log").open("w") as log:
            # The existing supervisor owns a new process group, so a stalled
            # fixture cannot leave servers competing with the next repeat.
            proc = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts/ci/run_e2e_case.py"),
                    "--timeout",
                    str(args.measurement_timeout_s),
                    sys.executable,
                    "-m",
                    "pytest",
                    "-qs",
                    "e2e/antfly/test_hourly_comparison.py::test_hourly_comparison",
                ],
                cwd=ROOT / "zig",
                env=dict(
                    env,
                    ANTFLY_BIN=str(dest / "antfly"),
                    ANTFLY_E2E_STATEFUL_RAFT="1",
                    ANTFLY_E2E_DATA_CONTROL_TICK_MS=str(args.data_control_tick_ms),
                    ANTFLY_E2E_DISABLE_PROCESS_REUSE="1",
                    ANTFLY_HOURLY_TIMELINE_TABLE="hourly_activation",
                    ANTFLY_COMPARISON_ARM=profile,
                    ANTFLY_COMPARISON_WORKLOAD=manifest["workload"],
                    ANTFLY_READER_PERIOD_MS=str(args.reader_period_ms),
                    ANTFLY_COMPARISON_SIZE=args.size,
                    ANTFLY_COMPARISON_LAYOUT=args.layout,
                    ANTFLY_COMPARISON_UNIQUE_DOCUMENTS=str(int(args.unique_documents)),
                    ANTFLY_COMPARISON_REPORT=str(report),
                    ANTFLY_COMPARISON_PROGRESS=str(progress),
                ),
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        run["measurement_seconds"] = time.monotonic() - launched
        del manifest["running"]
        after = host_sample()
        if not verify_executable(arm, index, "after"):
            return 1
        run.update(
            exit_code=proc.returncode,
            post_load=after["load"],
            after=after,
            finished_unix_ns=time.time_ns(),
        )
        termination = {124: "measurement_timeout", 130: "measurement_interrupted"}.get(
            proc.returncode
        )
        # Never qualify a report left by a timed-out teardown, even when the
        # worker finished writing all of its measured samples before hanging.
        metrics = None if termination else read_evidence(report)
        if proc.returncode or metrics is None:
            run["last_progress"] = read_evidence(progress)
            failed = True
        if metrics is None:
            run["timing_exclusions"] = [termination or "missing_or_invalid_report"]
            print(
                "Timing excluded",
                arm,
                run["timing_exclusions"],
                run["last_progress"],
                flush=True,
            )
        else:
            run["metrics"] = metrics
            if proc.returncode == 0:
                mismatch = workload_mismatches(manifest, arm, metrics)
                if mismatch:
                    run["workload_mismatches"] = mismatch
                    print("Workload mismatch", arm, mismatch, flush=True)
                    failed = True
            # Include active samples. Startup load by itself misses a second
            # workload starting halfway through a run. Host load includes
            # the fixture, so report drift separately from compiler overlap.
            load1 = metrics.get("load1", [])
            run["during_load1"] = dict(
                samples=len(load1),
                min=min(load1, default=None),
                max=max(load1, default=None),
                above_cpu_count=sum(value > os.cpu_count() for value in load1),
            )
            run["compiler_overlap"] = bool(
                metrics.get("competing_zig_by_batch")
                or after["zig_processes"]
                or sample["zig_processes"]
            )
            run["antfly_overlap"] = bool(metrics.get("competing_antfly_by_batch"))
            run["timing_exclusions"] = timing_exclusions(
                metrics, compiler_overlap=run["compiler_overlap"]
            )
            if run["timing_exclusions"]:
                print("Timing excluded", arm, run["timing_exclusions"], flush=True)
                failed = True
            if args.native_main:
                # An overrun can suppress offers. Preserve verified service
                # timings per trial, without qualifying the paced comparison.
                run["issued_p99"] = {
                    key: metrics["p99_observations"][key]
                    for key in sorted(covered_metrics(run))
                }
            run["offered_p99_observable"] = offered_p99_observable(metrics)
            if check_targets and run["offered_p99_observable"] is False:
                print(
                    "Too many missed reader slots to compare paced p99", arm, flush=True
                )
                failed = True
            # Keep the rejected report and continue the series. Missing clock
            # arrays cannot be replayed safely or supply a release verdict.
            if profile == "fresh" and not (
                args.release_series
                and (proc.returncode or run.get("workload_mismatches"))
            ):
                run["unmet_targets"] = unmet_targets(metrics)
                run["workload_checks"] = workload_checks(metrics)
                run["release"] = release_assessment(metrics)
                # Main supplies a measured baseline. Apply the performance
                # budget to the candidate and require valid samples on both.
                if check_targets and arm == "fresh":
                    if run["release"]["unmet_targets"]:
                        print(
                            "Missing or unmet release limits",
                            run["release"]["unmet_targets"],
                            flush=True,
                        )
                        failed = True
                    if False in run["release"]["workload_checks"].values():
                        print(
                            "Release workload check failed",
                            run["release"]["workload_checks"],
                            flush=True,
                        )
                        failed = True
            print(
                # Keep raw phases, per-batch samples and all client clocks in
                # the manifest. Print the issued and offered populations with
                # the comparable round trips, before local result validation.
                {
                    "arm": arm,
                    "outcomes": metrics.get("outcomes"),
                    "create_http": metrics.get("create_http"),
                    "startup_ns": metrics.get("startup_ns"),
                    "cold_reads": metrics.get("cold_reads"),
                    "p99_observations": metrics.get("p99_observations"),
                    "release": run.get("release"),
                    "delivery_p99_by_route": metrics.get("delivery_p99_by_route"),
                    "pacing_by_intent": metrics.get("pacing_by_intent"),
                    "delivery": {
                        kind: clocks["delivery"]
                        for kind, clocks in metrics.get("reader_clocks", {}).items()
                        if kind in ("normal", "forced", "normal/materialized_temporal")
                    },
                    "writer_window": metrics.get("writer_window"),
                    "confirmed_batches_s": metrics.get("confirmed_batches_s"),
                    "batch_latency": metrics.get("batch_latency"),
                },
                flush=True,
            )
        manifest["runs"].append(run)
        manifest["comparison_coverage"] = comparison_coverage(manifest["runs"], order)
        if not verify_baseline(index, "after"):
            return 1
        save()
        if termination == "measurement_interrupted":
            break
    if args.size == "release" and manifest["runs"]:
        loads = [run["pre_load"][0] for run in manifest["runs"]]
        if max(loads) - min(loads) > os.cpu_count() / 4:
            print("Pre-run load varied too much to attribute performance")
            failed = True
    manifest["sources_verified_after"] = sources_unchanged(sources)
    if not manifest["sources_verified_after"]:
        failed = True
    # A control can finish the workload and still return a torn result.
    # Never count that as a passing comparison or use it to claim a speedup.
    manifest["measured_all_arms"] = len(manifest["runs"]) == len(order) and all(
        r.get("exit_code") == 0
        and not r.get("workload_mismatches")
        and r.get("metrics", {}).get("workload_verified") is True
        and "outcomes" in r["metrics"]
        and r["metrics"]["batches"] == r["metrics"]["requested"]
        for r in manifest["runs"]
    )
    manifest["missing_comparisons"] = missing_comparisons(
        comparison_coverage(manifest["runs"], order)
    )
    if check_targets and manifest["missing_comparisons"]:
        print("Incomplete comparison populations", manifest["missing_comparisons"])
        failed = True
    manifest["complete"] = not failed and len(manifest["runs"]) == len(order)
    if args.release_series:
        # The comparison fails on any excluded repeat, incorrect result,
        # missing population, or candidate miss. Never cherry-pick or pool.
        manifest["three_clean_candidates"] = manifest["complete"]
    save()
    return int(not manifest["complete"])


if __name__ == "__main__":
    sys.exit(main())
