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

"""Check a signed deployment run against independent release requirements."""

import argparse
import json
import math
import time
from pathlib import Path

from tenant_capacity import outage_plan, qualify, validate_root
from tenant_evidence import (
    ControllerRecords,
    _unique_object,
    kind,
    read_key,
    signed_record,
)


def require(valid, reason):
    if not valid:
        raise ValueError(reason)


def number(value, *, integer=False, zero=False):
    require(
        type(value) in ((int,) if integer else (float, int))
        and math.isfinite(value)
        and (value >= 0 if zero else value > 0),
        "invalid measurement or threshold",
    )
    return value


def same_rate(value, expected):
    require(
        number(value) == expected,
        "inconsistent rate or ratio",
    )


def verify_passes(passes, policy, count):
    tenants = policy["tenants"]
    require(
        len(passes) >= 2 * policy["rounds"] and len(passes) % 2 == 0,
        "missing complete load rounds",
    )
    elapsed = 0
    for index, run in enumerate(passes):
        hot = bool(index % 2)
        multiplier = 2 if hot else 1
        reads = tenants * multiplier
        turn = index // 2
        require(
            run["hot"] is hot
            and number(run["round"], integer=True, zero=True) == turn
            and all(
                number(run[k], integer=True) == policy[k]
                for k in ("clients", "tenants", "rows_per_tenant")
            ),
            "workload does not match release policy",
        )
        require(
            number(run["reads"], integer=True) == reads
            and number(run["verified_rows"], integer=True)
            == reads * policy["rows_per_tenant"]
            and number(run["other_reads"], integer=True) == tenants - 1,
            "incomplete load coverage",
        )
        require(
            len(run["per_endpoint_p99_ms"]) == len(run["per_endpoint"]) == count
            and all(
                number(n, integer=True)
                == multiplier
                * len(range((i - int(hot) - turn) % count, tenants, count))
                for i, n in enumerate(run["per_endpoint"])
            ),
            "incomplete ingress measurements",
        )
        for value in run["per_endpoint_p99_ms"]:
            number(value)
        number(run["retries"], integer=True, zero=True)
        seconds = number(run["elapsed"])
        elapsed += seconds
        same_rate(run["qps"], reads / seconds)
        latency = number(run["other_p99_ms"])
        if not hot:
            baseline = latency
        same_rate(run["other_p99_ratio"], latency / baseline)
    require(elapsed >= policy["duration_seconds"], "insufficient sustained load")
    qualify(
        passes,
        **{
            key: policy[key]
            for key in ("min_qps", "max_retries", "max_p99_ms", "max_other_p99_ratio")
        },
    )
    return elapsed


def verify_outage(row, target, count, policy):
    host, index, data = target
    require(
        (row["host"], row["endpoint"], row["data_root"]) == (host, index, data)
        and type(row["endpoint"]) is type(index)
        and number(row["clients"], integer=True) == policy["clients"],
        "unexpected outage target or workload",
    )
    seconds = number(row["observed_offline_s"])
    require(
        seconds >= policy["min_offline_seconds"]
        and math.isclose(
            seconds, row["confirmed_unix"] - row["offline_unix"], abs_tol=0.1
        ),
        "insufficient or inconsistent outage interval",
    )
    pairs = row["verified_pairs"]
    for i, n, seen, checks, gap in zip(
        range(count),
        pairs,
        row["verified_tenants"],
        row["during_checks"],
        row["peer_max_probe_gap_s"],
        strict=True,
    ):
        for value in (n, seen, checks):
            number(value, integer=True, zero=True)
        if i == index:
            require(n == seen == checks == gap == 0, "credited the offline ingress")
            continue
        workers = len(range(i, policy["clients"], count))
        require(
            checks >= 2
            and n == workers * checks
            and policy["min_outage_tenants_per_ingress"]
            <= seen
            <= min(n, policy["tenants"]),
            "insufficient distinct tenant coverage",
        )
        require(
            number(gap) <= policy["max_peer_gap_seconds"], "survivor gap exceeds budget"
        )
    require(
        row["verified_rows"] == sum(pairs) * policy["rows_per_tenant"],
        "incorrect outage row count",
    )
    same_rate(row["pairs_per_second"], sum(pairs) / seconds)
    require(
        row["pairs_per_second"] >= policy["min_outage_pairs_per_second"],
        "outage throughput below budget",
    )


def verify(
    report_path,
    measurement_key,
    controller_key,
    inventory,
    events,
    policy,
    *,
    local_processes=False,
):
    required = {
        "deployment",
        "revision",
        "max_age_seconds",
        "rounds",
        "duration_seconds",
        "tenants",
        "rows_per_tenant",
        "clients",
        "min_qps",
        "max_p99_ms",
        "max_retries",
        "max_other_p99_ratio",
        "min_outage_pairs_per_second",
        "min_outage_tenants_per_ingress",
        "min_offline_seconds",
        "max_peer_gap_seconds",
    }
    require(
        set(policy) - {"inventory"} == required,
        "missing or unknown release requirements",
    )
    for key in required - {"deployment", "revision"}:
        number(
            policy[key],
            integer=key
            in {
                "rounds",
                "tenants",
                "rows_per_tenant",
                "clients",
                "max_retries",
                "min_outage_tenants_per_ingress",
            },
            zero=key == "max_retries",
        )
    key = read_key(measurement_key)
    report, digest = signed_record(
        key, report_path, kind("qualification", local_processes)
    )
    placement = report["placement"]
    records = placement["records"]
    require(
        placement["source"] == "signed_controller_records"
        and records["deployment"] == policy["deployment"]
        and records["revision"] == policy["revision"],
        "unexpected deployment or revision",
    )
    start = number(report["started_unix"])
    finish = number(report["finished_unix"])
    require(
        0 <= time.time() - finish <= policy["max_age_seconds"], "stale or future run"
    )
    run = records["run_id"]
    require(
        isinstance(run, str)
        and len(run) == 32
        and all(c in "0123456789abcdef" for c in run),
        "invalid run identifier",
    )
    controller = ControllerRecords(
        controller_key,
        inventory,
        recorded={"run_id": run, "started_unix": start, "finished_unix": finish},
        local_processes=local_processes,
    )
    require(key != controller.key, "controller and measurement keys must be distinct")
    if "inventory" in policy:
        require(
            not local_processes and policy["inventory"] == controller.inventory,
            "deployment inventory differs from release policy",
        )
    endpoints = report["endpoints"]
    count = len(endpoints)
    require(
        len(
            {
                validate_root(endpoint, local_processes=local_processes)
                for endpoint in endpoints
            }
        )
        == count
        and 3 <= count <= policy["clients"] <= min(128, policy["tenants"])
        and policy["rows_per_tenant"] <= 128
        and policy["min_outage_tenants_per_ingress"] >= 2,
        "invalid deployment or workload shape",
    )
    expected, targets = outage_plan(
        endpoints, controller.inventory, [], [], complete=True
    )
    require(
        placement
        == {**expected, "source": "signed_controller_records", "records": records},
        "placement counts do not match signed inventory",
    )
    outages = report["outages"]
    require(
        controller.verify_outages(events, outages) == records,
        "host evidence mismatch",
    )
    for row, target in zip(outages, targets, strict=True):
        verify_outage(row, target, count, policy)
    elapsed = verify_passes(report["passes"], policy, count)
    require(
        start <= outages[0]["ready_unix"]
        and outages[-1]["recovered_unix"] + elapsed <= finish + 0.1,
        "workload outside recorded time window",
    )
    return {
        "run_id": run,
        "revision": records["revision"],
        "deployment": records["deployment"],
        "report_sha256": digest,
        ("process_pairs" if local_processes else "hosts"): len(targets),
        "passes": len(report["passes"]),
        **({"zones": expected["zones"]} if "zones" in expected else {}),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in (
        "report",
        "measurement-key",
        "controller-key",
        "placement",
        "host-events",
        "policy",
    ):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument(
        "--local-processes",
        action="store_true",
        help="only accept loopback process evidence, ineligible for deployment qualification",
    )
    args = parser.parse_args()
    try:
        policy = json.loads(args.policy.read_bytes(), object_pairs_hook=_unique_object)
        print(
            json.dumps(
                verify(
                    args.report,
                    args.measurement_key,
                    args.controller_key,
                    args.placement,
                    args.host_events,
                    policy,
                    local_processes=args.local_processes,
                )
            )
        )
    except (
        KeyError,
        IndexError,
        OSError,
        TypeError,
        ValueError,
        OverflowError,
        RuntimeError,
    ) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
