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
