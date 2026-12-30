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

import io
import json

import pytest
from export_execution_otlp import export


def test_bounded_correlated_export():
    incident = {
        "event": "flight_recorder",
        "clock_offset_ns": 1000,
        "events": [
            {
                "op": "lock_wait",
                "trace_id": 19,
                "wall_ns": 5,
                "end_ns": 20,
                "outcome": "failed",
            },
            {"op": "secret", "trace_id": 19, "wall_ns": 5, "end_ns": 20},
        ],
    }
    query = {
        "event": "slow_operation",
        "operation": "ranked_execution",
        "statement_id": 19,
        "start_ns": 12,
        "wall_ns": 11,
        "clock_offset_ns": 1000,
        "thread_cpu_ns": None,
        "execution": {
            "slowest_shard": 2,
            "query": "secret",
            "admission": {"pin_ns": 7, "route_ns": "secret"},
        },
    }
    lines = b"secret\n" + b"x" * 20000 + json.dumps(query).encode() + b"\n"
    for item in [incident, query]:
        lines += b"warning(execution): " + json.dumps(item).encode() + b"\n"
    out = io.StringIO()
    assert export(io.BytesIO(lines), out) == 2
    assert "secret" not in out.getvalue()
    assert "thread_cpu_ns" not in out.getvalue()
    assert "antfly.admission.pin_ns" in out.getvalue()
    lock, ranked = [
        json.loads(line)["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        for line in out.getvalue().splitlines()
    ]
    assert lock["startTimeUnixNano"] == "1015"
    assert ranked["endTimeUnixNano"] == "1023"
    assert lock["traceId"] == ranked["traceId"]
    assert lock["spanId"] != ranked["spanId"]
    assert lock["status"]["code"] == 2


def test_missing_epoch_or_corrupt_data():
    event = b'{"event":"operation_error","operation":"query","start_ns":1,"wall_ns":2,"cause":"secret"}\n'
    out = io.StringIO()
    assert not export(io.BytesIO(event + b'{"event":bad\n'), out)
    assert export(io.BytesIO(event), out, 1000) == 1
    assert "secret" not in out.getvalue()


def test_ignore_unrelated_log_payload_and_invalid_time():
    row = {
        "event": "flight_recorder",
        "clock_offset_ns": 1000,
        "events": [
            {"op": "temporal_scan", "end_ns": 10, "wall_ns": 9, "rows": 92},
            {"op": "temporal_scan", "end_ns": 10, "wall_ns": 11, "rows": 91},
        ],
    }
    line = json.dumps(row).encode() + b"\n"
    out = io.StringIO()
    assert not export(io.BytesIO(b"other logger: " + line), out)
    assert not export(io.BytesIO(line.replace(b"1000", b"0")), out)
    assert export(io.BytesIO(line), out) == 1
    assert '"intValue": "92"' in out.getvalue()


def test_statement_across_independent_servers():
    def exported(operation, statement, offset):
        data = {
            "event": "slow_operation",
            "operation": operation,
            "statement_id": statement,
            "start_ns": 120,
            "clock_offset_ns": offset,
            "wall_ns": 15,
        }
        out = io.StringIO()
        assert export(io.BytesIO(json.dumps(data).encode()), out) == 1
        return json.loads(out.getvalue())["resourceSpans"][0]["scopeSpans"][0]["spans"][
            0
        ]

    statement = 2**127 + 891
    coordinator = exported("statement_admission", statement, 500)
    owner = exported("retained_rpc", statement, 510)
    assert coordinator["traceId"] == owner["traceId"] == f"{statement:032x}"
    assert coordinator["spanId"] != owner["spanId"]
    assert coordinator["startTimeUnixNano"] != owner["startTimeUnixNano"]
    assert (
        exported("statement_admission", 17, 500)["traceId"]
        != exported("retained_rpc", 17, 510)["traceId"]
    )


def test_failed_admission_and_correlated_remote_roles():
    trace = 2**127 + 93
    high = 2**64 - 1

    def emit(op, role):
        data = {
            "event": "operation_error",
            "operation": op,
            "statement_id": trace,
            "start_ns": 3,
            "wall_ns": 4,
            "shard": high,
            "role": "secret",
            "cause": "secret",
            "clock_offset_ns": 1000,
            "admission": {
                "attempts": 2,
                "slowest_wave_shard": high,
                "slowest_wave_ns": 7,
                "slowest_wave_cpu_ns": None,
                "slowest_wave_queue_ns": 3,
                "capture_fence_failures": 2,
                "last_alignment_shard": 6,
                "untrusted": "secret",
            },
            "recovery": {"slowest_group": high},
        }
        out = io.StringIO()
        assert export(io.BytesIO(json.dumps(data).encode()), out, role=role) == 1
        assert "secret" not in out.getvalue()
        resource = json.loads(out.getvalue())["resourceSpans"][0]
        assert {
            "key": "antfly.process.role",
            "value": {"stringValue": role},
        } in resource["resource"]["attributes"]
        return resource["scopeSpans"][0]["spans"][0]

    admission = emit("statement_admission", "metadata")
    client = emit("retained_rpc_client", "metadata")
    owner = emit("retained_rpc", "data")
    assert (
        admission["traceId"] == client["traceId"] == owner["traceId"] == f"{trace:032x}"
    )
    assert admission["status"]["code"] == 2
    assert (admission["kind"], client["kind"], owner["kind"]) == (1, 3, 2)
    attrs = {entry["key"]: entry["value"] for entry in admission["attributes"]}
    for key in ("shard", "admission.slowest_wave_shard", "recovery.slowest_group"):
        assert attrs["antfly." + key] == {"stringValue": str(high)}
    assert attrs["antfly.admission.last_alignment_shard"] == {"stringValue": "6"}
    assert attrs["antfly.admission.slowest_wave_ns"] == {"intValue": "7"}
    assert attrs["antfly.admission.slowest_wave_queue_ns"] == {"intValue": "3"}
    assert attrs["antfly.admission.capture_fence_failures"] == {"intValue": "2"}
    assert "antfly.admission.slowest_wave_cpu_ns" not in attrs
    assert attrs["antfly.admission.attempts"] == {"intValue": "2"}


def test_export_worker_stats_and_reject_untrusted_fields():
    event = {
        "event": "slow_operation",
        "operation": "ranked_execution",
        "start_ns": 10,
        "wall_ns": 7,
        "inclusive_wall_ns": 11,
        "clock_offset_ns": 100,
        "shard": True,
        "execution": {
            "inline_cpu_ns": 3,
            "slowest_cpu_ns": 4,
            "max_submit_to_start_ns": 6,
            "slowest_shard": 2**64,
            "longest_wave_last_shard": -1,
            "aggregation_route": "secret",
            "admission": {"slowest_wave_shard": "secret"},
        },
    }

    def attrs():
        out = io.StringIO()
        assert export(io.BytesIO(json.dumps(event).encode()), out) == 1
        assert "secret" not in out.getvalue()
        span = json.loads(out.getvalue())["resourceSpans"][0]["scopeSpans"][0]["spans"][
            0
        ]
        return {entry["key"]: entry["value"] for entry in span["attributes"]}

    assert attrs() == {
        "antfly.inline_cpu_ns": {"intValue": "3"},
        "antfly.slowest_cpu_ns": {"intValue": "4"},
        "antfly.max_submit_to_start_ns": {"intValue": "6"},
        "antfly.inclusive_wall_ns": {"intValue": "11"},
    }
    event["execution"]["aggregation_route"] = "scan_stale_temporal_index"
    assert attrs()["antfly.aggregation_route"] == {
        "stringValue": "scan_stale_temporal_index"
    }
    with pytest.raises(ValueError, match="invalid Antfly process role"):
        export(io.BytesIO(), io.StringIO(), role="secret")


@pytest.mark.parametrize("op", ["consensus_apply", "consensus_projection"])
def test_worker_queue_and_unsigned_position(op):
    data = {
        "event": "slow_operation",
        "operation": op,
        "start_ns": 100,
        "wall_ns": 5,
        "queued_ns": 20,
        "wal_lock_ns": 1,
        "wal_append_ns": 4,
        "append_fsync_ns": 3,
        "apply_index": 2**64 - 1,
        "clock_offset_ns": 1000,
        "thread_cpu_ns": 0,
        "query": "secret",
    }
    out = io.StringIO()
    assert export(io.BytesIO(json.dumps(data).encode()), out) == 1
    assert "secret" not in out.getvalue()
    span = json.loads(out.getvalue())["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
    assert span["startTimeUnixNano"] == "1100"
    assert span["endTimeUnixNano"] == "1105"
    attrs = {a["key"]: a["value"] for a in span["attributes"]}
    assert attrs["antfly.apply_index"] == {"stringValue": str(2**64 - 1)}
    assert attrs["antfly.queued_ns"] == {"intValue": "20"}
    for key, value in (
        ("wal_lock_ns", 1),
        ("wal_append_ns", 4),
        ("append_fsync_ns", 3),
    ):
        assert attrs["antfly." + key] == {"intValue": str(value)}
    assert attrs["antfly.thread_cpu_ns"] == {"intValue": "0"}


def test_commit_profile_omits_unreached_laps_and_untrusted_fields():
    event = {
        "event": "operation_error",
        "operation": "transaction_commit",
        "clock_offset_ns": 500,
        "wall_ns": 40,
        "start_ns": 1,
        "commit": {
            "participants": 16,
            "route_ns": 30,
            "tail_ns": 10,
            "prepare_ns": None,
            "delivery_ns": -1,
            "delivery_ack_ns": 5,
            "secret": 8,
        },
    }
    out = io.StringIO()
    assert export(io.BytesIO(json.dumps(event).encode()), out) == 1
    for key in ("participants", "route_ns", "tail_ns", "delivery_ack_ns"):
        assert "antfly.commit." + key in out.getvalue()
    for key in ("prepare_ns", "delivery_ns", "secret"):
        assert key not in out.getvalue()


def test_scoped_structlog_text_and_json_execution_records():
    event = '{"event":"slow_operation","operation":"transaction_commit","start_ns":2,"wall_ns":55,"clock_offset_ns":30}'
    prefix = b"2026-12-25T00:00:00Z warn  [execution] "
    outer = {
        "ts": "2026-12-25T00:00:00Z",
        "scope": "execution",
        "level": "warn",
        "msg": event,
    }
    stream = io.BytesIO(
        b"\n".join(
            [
                prefix + event.encode(),
                json.dumps(outer).encode(),
                json.dumps(dict(outer, scope="private")).encode(),
                json.dumps(dict(outer, msg=123)).encode(),
                prefix + event.encode() + event.encode(),
            ]
        )
    )
    output = io.StringIO()
    assert export(stream, output) == 2
    assert "private" not in output.getvalue()
