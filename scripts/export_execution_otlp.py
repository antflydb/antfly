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

"""Stream one server's Antfly execution log into OTLP JSON file records.

Use one invocation per server lifetime. Use --role to label the process
that emitted this log. Pass --clock-offset-ns for older
logs only when the epoch minus monotonic offset at capture is known.
No network I/O and no forwarding of arbitrary log text or attributes.
"""

import argparse
import json
import secrets
import sys

from execution_log import LINE_LIMIT, decode

ROLES = ("data", "metadata", "serverless", "standalone")
# OTLP intValue is signed. Use one string representation for each
# unsigned identifier so low and high shard IDs have the same schema.
ID_FIELDS = frozenset(
    {
        "shard",
        "slowest_shard",
        "longest_wave_last_shard",
        "admission.last_alignment_shard",
        "admission.slowest_wave_shard",
        "recovery.slowest_group",
        "incident",
        "apply_index",
    }
)
ROUTES = frozenset(
    {
        "scan",
        "materialized_temporal",
        "scan_missing_temporal_index",
        "scan_stale_temporal_index",
        "scan_temporal_index_not_ready",
        "scan_temporal_schema_changed",
        "scan_temporal_materialization_declined",
        "scan_temporal_budget",
        "scan_temporal_owner_unavailable",
        "scan_unproven_temporal_predicate",
        "scan_unsupported_temporal_shape",
        "other",
    }
)
OPS = frozenset(
    [
        "query",
        "write",
        "statement_admission",
        "lock_wait",
        "lock_hold",
        "scheduler_wait",
        "storage_admission",
        "storage_publish",
        "wal_sync",
        "flush",
        "compaction",
        "consensus_apply",
        "consensus_projection",
        "transaction_resolution",
        "transaction_commit",
        "index_replay",
        "generation_retirement",
        "temporal_scan",
        "temporal_materialized",
        "shard_execution",
        "merge",
        "recovery",
        "replay",
        "ranked_execution",
        "retained_rpc",
        "retained_rpc_client",
    ]
)
FIELDS = (
    "worker_cpu_ns",
    "inline_cpu_ns",
    "max_submit_to_start_ns",
    "slowest_cpu_ns",
    "merge_ns",
    "waves",
    "wave_wall_ns",
    "wave_tail_worker_ns",
    "wave_tail_cpu_ns",
    "wave_tail_measured",
    "wave_tail_lock_wait_ns",
    "longest_wave_ns",
    "longest_wave_last_shard",
    "worker_calls",
    "measured_calls",
    "shards",
    "slowest_shard",
    "slowest_worker_ns",
    "slowest_submit_to_start_ns",
    "worker_backend_lock_wait_ns",
    "slowest_backend_lock_wait_ns",
    "before_execution_ns",
    "execution_ns",
)
ADMISSION = (
    "elapsed_ns",
    "attempts",
    "route_ns",
    "admit_ns",
    "fence_ns",
    "pin_ns",
    "validate_ns",
    "visibility_ns",
    "replay_ns",
    "alignment_repins",
    "alignment_rounds",
    "alignment_empty",
    "alignment_replay_lag",
    "alignment_floor",
    "alignment_disjoint",
    "interval_repins",
    "fence_misses",
    "prefix_misses",
    "last_alignment_shard",
    "last_alignment_lag",
    "alignment_backoff_ns",
    "capture_backoff_ns",
    "retry_sleep_ns",
    "slowest_wave_ns",
    "slowest_wave_queue_ns",
    "slowest_wave_cpu_ns",
    "slowest_wave_lock_ns",
    "slowest_wave_backoff_ns",
    "capture_admit_failures",
    "capture_fence_failures",
    "capture_pin_failures",
    "capture_validate_failures",
    "capture_replay_failures",
    "capture_visibility_failures",
    "capture_route_failures",
    "slowest_wave_shard",
)


def number(value):
    return type(value) is int and 0 <= value < 2**63


def spans(record, prefix, offset=None):
    if not isinstance(record, dict):
        return
    kind = record.get("event")
    if kind == "flight_recorder":
        events = record.get("events")
        if not isinstance(events, list) or len(events) > 8:
            return
    elif kind in ("slow_operation", "operation_error"):
        events = [record]
    else:
        return
    offset = record.get("clock_offset_ns", offset)
    if not number(offset) or not offset:
        return
    for event in events:
        if not isinstance(event, dict):
            continue
        flight = kind == "flight_recorder"
        op = event.get("op" if flight else "operation")
        if not isinstance(op, str) or op not in OPS:
            continue
        wall = event.get("wall_ns")
        stamp = event.get("end_ns" if flight else "start_ns")
        if (
            not number(wall)
            or not number(stamp)
            or not stamp
            or (flight and stamp < wall)
        ):
            continue
        start = offset + stamp - (wall if flight else 0)
        if start <= 0 or start + wall >= 2**64:
            continue
        statement = event.get("trace_id" if flight else "statement_id")
        # Distributed IDs survive separate exporter invocations. Legacy
        # monotonic IDs must stay scoped to one server lifetime.
        if type(statement) is int and 2**127 <= statement < 2**128:
            trace = f"{statement:032x}"
        elif number(statement) and statement:
            trace = prefix + f"{statement:016x}"
        else:
            trace = secrets.token_hex(16)
        attrs = []

        def attr(name, value, attrs=attrs):
            if name in ID_FIELDS:
                if type(value) is not int or not 0 <= value < 2**64:
                    return
                field = "stringValue"
            elif number(value):
                field = "intValue"
            else:
                return
            attrs.append({"key": "antfly." + name, "value": {field: str(value)}})

        attr("shard", event.get("shard"))
        attr("apply_index", event.get("apply_index"))
        attr("queued_ns", event.get("queued_ns"))
        attr("thread_cpu_ns", event.get("cpu_ns" if flight else "thread_cpu_ns"))
        if not flight or op == "temporal_scan":
            attr("rows_scanned", event.get("rows" if flight else "rows_scanned"))
        for key in (
            "backend_lock_wait_ns",
            "wal_lock_ns",
            "wal_append_ns",
            "append_fsync_ns",
        ):
            attr(key, event.get(key))
        attr("inclusive_wall_ns", event.get("inclusive_wall_ns"))
        commit = event.get("commit")
        if op == "transaction_commit" and isinstance(commit, dict):
            for key in (
                "participants",
                "route_ns",
                "begin_coordinator_ns",
                "begin_followers_ns",
                "prepare_ns",
                "revalidate_ns",
                "decision_ns",
                "delivery_ns",
                "delivery_ack_ns",
                "tail_ns",
            ):
                attr("commit." + key, commit.get(key))
        recovery = event.get("recovery")
        if isinstance(recovery, dict):
            for key in (
                "coordinator_ns",
                "participant_ns",
                "resolve_ns",
                "seal_ns",
                "retire_ns",
                "purge_ns",
                "calls",
                "slowest_group",
                "slowest_ns",
            ):
                attr("recovery." + key, recovery.get(key))
        admission = event.get("admission")
        execution = event.get("execution")
        if isinstance(execution, dict):
            for key in FIELDS:
                attr(key, execution.get(key))
            route = execution.get("aggregation_route")
            if type(route) is str and route in ROUTES:
                attrs.append(
                    {"key": "antfly.aggregation_route", "value": {"stringValue": route}}
                )
            if not isinstance(admission, dict):
                admission = execution.get("admission")
        if isinstance(admission, dict):
            for key in ADMISSION:
                attr("admission." + key, admission.get(key))
        if flight:
            attr("incident", record.get("incident"))
        failed = (
            event.get("outcome", "ok") != "ok"
            if flight
            else kind == "operation_error" or event.get("cause") is not None
        )
        yield {
            "traceId": trace,
            "spanId": secrets.token_hex(8),
            "name": "antfly." + op,
            "kind": {"retained_rpc": 2, "retained_rpc_client": 3}.get(op, 1),
            "startTimeUnixNano": str(start),
            "endTimeUnixNano": str(start + wall),
            "attributes": attrs,
            "status": {"code": 2 if failed else 0},
        }


def export(stream, output, offset=None, *, role=None):
    # Only operator-selected roles are allowed. Ignore role claims inside
    # log records, including credentials or user-supplied server names.
    resource = {
        "attributes": [{"key": "service.name", "value": {"stringValue": "antfly"}}]
    }
    if role is not None:
        if type(role) is not str or role not in ROLES:
            raise ValueError("invalid Antfly process role")
        resource["attributes"].append(
            {"key": "antfly.process.role", "value": {"stringValue": role}}
        )
    prefix = secrets.token_hex(8)
    count = 0
    while line := stream.readline(LINE_LIMIT):
        if not line.endswith(b"\n") and len(line) == LINE_LIMIT:
            while line and not line.endswith(b"\n"):
                line = stream.readline(LINE_LIMIT)
            continue
        record = decode(line)
        batch = list(spans(record, prefix, offset))
        if batch:
            count += len(batch)
            scope = {"scope": {"name": "antfly.execution"}, "spans": batch}
            print(
                json.dumps(
                    {"resourceSpans": [{"resource": resource, "scopeSpans": [scope]}]}
                ),
                file=output,
            )
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clock-offset-ns", type=int)
    parser.add_argument("--role", choices=ROLES)
    args = parser.parse_args()
    if not export(sys.stdin.buffer, sys.stdout, args.clock_offset_ns, role=args.role):
        parser.error("No timestamped execution events found")
