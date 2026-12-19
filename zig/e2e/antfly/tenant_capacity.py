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

"""Read-only qualification across the supplied tenant SQL endpoints."""

import argparse
import base64
import hmac
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

import requests


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def signed_headers(tenant, table, issuer, secret):
    now = int(time.time())
    claims = {
        "iss": issuer,
        "sub": "reader",
        "principal_kind": "user",
        "aud": "antfly:tenant",
        "auth_revision": 1,
        "iat": now,
        "exp": now + 120,
        "metadata": {"tenant_id": tenant, "tenant_ids": [tenant]},
        "operations": ["read"],
        "tables": [table],
    }
    payload = (
        encode(b'{"alg":"HS256","typ":"JWT"}')
        + "."
        + encode(json.dumps(claims).encode())
    )
    signature = hmac.digest(
        secret,
        payload.encode(),
        "sha256",
    )
    return {"X-Antfly-Trusted-Principal": payload + "." + encode(signature)}


def row_label(tenant, number):
    return tenant if not number else f"{tenant}/{number:03d}"


def expected_rows(tenant, rows):
    return [[tenant, row_label(tenant, n)] for n in range(rows)]


def benchmark_statement(rows, owner="tenant_id"):
    # Request one extra result to catch an unexpected duplicate or foreign row.
    if type(rows) is not int or not 1 <= rows <= 128:
        raise ValueError("expected 1 to 128 documents per tenant")
    if owner not in ("tenant_id", "account"):
        raise ValueError("unexpected owner column")
    return (
        f"SELECT {owner}, label FROM tenant_docs ORDER BY "
        "cosine_similarity(embedding::jsonb, '[1,0]') DESC, label "
        f"LIMIT {rows + 1}"
    )


def measure(
    endpoints,
    tenants,
    clients,
    headers,
    rounds=1,
    *,
    duration_seconds=0,
    rows_per_tenant=1,
):
    if (
        not endpoints
        or tenants < max(3, len(endpoints))
        or not len(endpoints) <= clients <= 128
        or rounds < 1
        or not math.isfinite(duration_seconds)
        or duration_seconds < 0
    ):
        raise ValueError("invalid workload shape")
    statement = benchmark_statement(rows_per_tenant)

    def read(session, index, tenant, denied=False):
        url = endpoints[index] + "/sql"
        start = time.monotonic()
        retries = 0
        while True:
            response = session.post(
                url,
                json={"statement": statement},
                headers=headers(tenant),
                allow_redirects=False,
                timeout=15,
            )
            if response.status_code not in (429, 503) or time.monotonic() - start >= 30:
                break
            if b'"rows"' in response.content:
                raise RuntimeError(
                    f"endpoint {index} returned rows on a retryable error"
                )
            retries += 1
            time.sleep(0.05)
        if denied:
            if response.status_code != 403 or "rows" in response.json():
                raise RuntimeError(
                    f"endpoint {index} failed ungranted probe with status {response.status_code}"
                )
        elif response.status_code != 200:
            raise RuntimeError(
                f"endpoint {index} failed read for {tenant} with status {response.status_code}"
            )
        elif response.json().get("rows") != expected_rows(tenant, rows_per_tenant):
            raise RuntimeError(f"endpoint {index} returned incorrect rows for {tenant}")
        return 1000 * (time.monotonic() - start), retries

    report = []
    for index in range(len(endpoints)):
        with requests.Session() as session:
            session.trust_env = False
            read(session, index, "t0")
            read(session, index, "ungranted", True)
    turn = 0
    deadline = time.monotonic() + duration_seconds
    while turn < rounds or time.monotonic() < deadline:
        for hot in (False, True):

            def worker(slot, hot=hot, turn=turn):
                # Keep latency for ordinary tenants separate from the repeated
                # tenant. Combined percentiles can hide a noisy neighbor.
                times = [[] for _ in endpoints]
                retries = 0
                with requests.Session() as session:
                    session.trust_env = False
                    for offset in range(slot, tenants, clients):
                        i = tenants - 1 - offset if hot else offset
                        index = (offset + int(hot) + turn) % len(endpoints)
                        for tenant in [f"t{i}", "t0"] if hot else [f"t{i}"]:
                            latency, count = read(session, index, tenant)
                            times[index].append((latency, tenant == "t0"))
                            retries += count
                return times, retries

            start = time.monotonic()
            with ThreadPoolExecutor(max_workers=clients) as pool:
                batches = list(pool.map(worker, range(clients)))
            elapsed = time.monotonic() - start
            by_endpoint = [
                sorted(t for batch, _ in batches for t, _ in batch[i])
                for i in range(len(endpoints))
            ]
            times = sorted(t for part in by_endpoint for t in part)
            others = sorted(
                t
                for batch, _ in batches
                for endpoint in batch
                for t, is_t0 in endpoint
                if not is_t0
            )
            if len(others) != tenants - 1 or len(times) != tenants * (2 if hot else 1):
                raise RuntimeError("partial workload")
            other_p99 = others[len(others) * 99 // 100]
            if not hot:
                baseline = other_p99
            report.append(
                {
                    "round": turn,
                    "hot": hot,
                    "tenants": tenants,
                    "rows_per_tenant": rows_per_tenant,
                    "verified_rows": len(times) * rows_per_tenant,
                    "clients": clients,
                    "reads": len(times),
                    "other_reads": len(others),
                    "other_p99_ms": other_p99,
                    "other_p99_ratio": other_p99 / baseline if baseline else None,
                    "per_endpoint": [len(part) for part in by_endpoint],
                    "per_endpoint_p99_ms": [
                        part[len(part) * 99 // 100] for part in by_endpoint
                    ],
                    "retries": sum(count for _, count in batches),
                    "elapsed": elapsed,
                    "qps": len(times) / elapsed,
                    **{f"p{q}_ms": times[len(times) * q // 100] for q in (50, 95, 99)},
                }
            )
            print("tenant_capacity", json.dumps(report[-1]), flush=True)
            # A long-running load test must also keep checking denied access.
            for index in range(len(endpoints)):
                with requests.Session() as session:
                    session.trust_env = False
                    read(session, index, "ungranted", True)
        turn += 1
    return report


def qualify(
    report, *, min_qps=None, max_p99_ms=None, max_retries=None, max_other_p99_ratio=None
):
    """Check every pass and endpoint against operator-supplied objectives."""
    failures = []
    for run in report:
        label = f"round {run['round']} hot={run['hot']}"
        if min_qps is not None and run["qps"] < min_qps:
            failures.append(f"{label} below {min_qps} reads/s")
        if max_retries is not None and run["retries"] > max_retries:
            failures.append(f"{label} exceeded {max_retries} retries")
        if max_other_p99_ratio is not None and run["hot"]:
            ratio = run["other_p99_ratio"]
            if ratio is None or not math.isfinite(ratio) or ratio > max_other_p99_ratio:
                failures.append(
                    f"{label} other tenants missed p99 ratio {max_other_p99_ratio}"
                )
        if max_p99_ms is not None:
            for index, latency in enumerate(run["per_endpoint_p99_ms"]):
                if latency > max_p99_ms:
                    failures.append(
                        f"{label} endpoint {index} exceeded {max_p99_ms} ms p99"
                    )
    if failures:
        raise RuntimeError("\n".join(failures))


def placement_report(endpoints, inventory):
    """Validate an operator's physical host inventory before generating load."""
    if not isinstance(inventory, dict) or set(inventory) != {"ingress", "replicas"}:
        raise ValueError("expected ingress and replicas in the placement file")
    ingress = inventory["ingress"]
    groups = inventory["replicas"]
    if not isinstance(ingress, dict) or set(ingress) != set(endpoints):
        raise ValueError("placement must cover the exact benchmark endpoints")
    if not isinstance(groups, dict) or not groups:
        raise ValueError("missing data replica groups")

    def check(hosts):
        if (
            not isinstance(hosts, list)
            or len(hosts) < 2
            or any(not isinstance(host, str) or not host.strip() for host in hosts)
        ):
            raise ValueError("expected at least two physical host IDs per group")
        unique = {host.strip().casefold() for host in hosts}
        if len(unique) != len(hosts):
            raise ValueError("colocated nodes in placement file")
        return unique

    ingress_hosts = check(list(ingress.values()))
    replica_hosts = set()
    for nodes in groups.values():
        replica_hosts.update(check(nodes))
    return {
        "source": "operator_inventory",
        "ingress_hosts": len(ingress_hosts),
        "data_hosts": len(replica_hosts),
        "replica_groups": len(groups),
    }


def outage_placement(endpoints, inventory, endpoint):
    """Check the expected surviving majority on every voting group."""
    placement_report(endpoints, inventory)
    host = inventory["ingress"][endpoint].strip().casefold()
    for group, nodes in [
        ("ingress", list(inventory["ingress"].values())),
        *inventory["replicas"].items(),
    ]:
        survivors = sum(node.strip().casefold() != host for node in nodes)
        if survivors <= len(nodes) // 2:
            raise ValueError(f"losing {host} would remove quorum in {group}")
    return host


def correlate_host_events(observations, events, minimum):
    """Match external host-down intervals, never infer host loss from TCP."""
    if not observations or not isinstance(events, list):
        raise ValueError("missing host outage observations or event list")
    seen = set()
    for result in observations:
        match = []
        for event in events:
            if not isinstance(event, dict) or event.get("host") != result["host"]:
                continue
            start, end = event.get("down_unix"), event.get("up_unix")
            event_id = event.get("event_id")
            if (
                not isinstance(event_id, str)
                or not event_id.strip()
                or any(
                    type(v) not in (int, float) or not math.isfinite(v)
                    for v in (start, end)
                )
            ):
                raise ValueError("invalid host outage event")
            overlap = min(result["confirmed_unix"], end) - max(
                result["offline_unix"], start
            )
            if overlap >= minimum:
                match.append(event_id)
        if len(match) != 1 or match[0] in seen:
            raise ValueError("expected one independent matching host event per outage")
        seen.add(match[0])
        result["operator_event_id"] = match[0]


def probe_outage_endpoint(
    endpoint, i, headers, *, rows_per_tenant=1, tenant_id="t0", owner="tenant_id"
):
    """An HTTP response proves that this ingress was reachable for this sample."""
    statement = benchmark_statement(rows_per_tenant, owner)
    reached = False
    try:
        with requests.Session() as session:
            session.trust_env = False
            for tenant in (tenant_id, "ungranted"):
                response = session.post(
                    endpoint + "/sql",
                    headers=headers(tenant),
                    json={"statement": statement},
                    allow_redirects=False,
                    timeout=2,
                )
                reached = True
                if response.status_code in (429, 503):
                    if b'"rows"' in response.content:
                        raise RuntimeError(
                            f"endpoint {i} returned rows on a retryable error"
                        )
                    return "unavailable"
                if response.status_code == 409:
                    # Restart a read-only statement after a retryable
                    # catalog or snapshot change during election.
                    problem = response.json()
                    if (
                        problem.get("code") == "40001"
                        and problem.get("retryable") is True
                        and "rows" not in problem
                    ):
                        return "unavailable"
                if tenant == "ungranted":
                    if response.status_code != 403 or "rows" in response.json():
                        raise RuntimeError(
                            f"endpoint {i} failed negative authorization during failover, status {response.status_code}"
                        )
                elif response.status_code != 200 or response.json().get(
                    "rows"
                ) != expected_rows(tenant_id, rows_per_tenant):
                    raise RuntimeError(
                        f"endpoint {i} failed authorized read during failover, status {response.status_code}, code {response.json().get('code')}"
                    )
        return "ok"
    except requests.exceptions.SSLError:
        raise
    except (requests.ConnectionError, requests.Timeout):
        return "unavailable" if reached else "offline"


def observe_outage(
    endpoints,
    index,
    headers,
    *,
    minimum=5,
    timeout=300,
    max_interruption=30,
    rows_per_tenant=1,
    clients=None,
    tenants=1,
    min_pairs_per_second=None,
    on_ready=None,
    on_confirmed=None,
):
    """Observe one externally induced outage. The CLI has no fault privileges.

    Count only transport loss at the selected ingress. Require positive and
    negative authorization decisions from every peer before, during and after
    the outage. Only the disposable cluster fixture supplies lifecycle hooks.
    """
    if clients is None:
        clients = len(endpoints)
    if (
        not len(endpoints) <= clients <= 128
        or tenants < 1
        or (
            min_pairs_per_second is not None
            and (not math.isfinite(min_pairs_per_second) or min_pairs_per_second <= 0)
        )
        or len(endpoints) < 3
        or not 0 <= index < len(endpoints)
        or any(
            not math.isfinite(x) or x <= 0 for x in (minimum, timeout, max_interruption)
        )
        or timeout <= minimum
    ):
        raise ValueError("invalid outage shape or time budget")
    started = time.monotonic()
    deadline = started + timeout
    last_ok = [started] * len(endpoints)
    worst = [0.0] * len(endpoints)
    during = [0] * len(endpoints)

    count = len(endpoints)
    turn = 0

    def probe(slot):
        i = slot % count
        # Mix one hot principal with rotating customers on every ingress.
        tenant = (
            0
            if tenants == 1 or (slot < count and turn % 2 == 0)
            else 1 + (turn * clients + slot) % (tenants - 1)
        )
        return probe_outage_endpoint(
            endpoints[i],
            i,
            headers,
            rows_per_tenant=rows_per_tenant,
            tenant_id=f"t{tenant}",
        )

    ready = False
    offline = None
    confirmed = None
    pairs = [0] * count
    offline_unix = None
    with ThreadPoolExecutor(max_workers=clients) as pool:
        while time.monotonic() < deadline:
            results = list(pool.map(probe, range(clients)))
            turn += 1
            status = []
            for i in range(count):
                samples = set(results[i::count])
                status.append(samples.pop() if len(samples) == 1 else "unavailable")
            now = time.monotonic()
            if now > deadline:
                break
            if not ready:
                if all(r == "ok" for r in status):
                    ready = True
                    last_ok = [now] * len(status)
                    print("tenant_outage_ready", index, flush=True)
                    if on_ready:
                        on_ready()
                else:
                    time.sleep(0.25)
                continue
            for i, result in enumerate(status):
                if i != index:
                    gap = now - last_ok[i]
                    worst[i] = max(worst[i], gap)
                    if gap > max_interruption:
                        raise RuntimeError(
                            f"endpoint {i} exceeded failover budget after {gap:.2f}s "
                            f"with peer states {status} and completed checks {during}"
                        )
                if result == "ok":
                    last_ok[i] = now
            if status[index] == "offline" and confirmed is None:
                if offline is None:
                    offline = now
                    offline_unix = time.time()
                else:
                    # Only count complete pairs bracketed by loss observations.
                    for i, result in enumerate(status):
                        if result == "ok":
                            during[i] += 1
                            pairs[i] += len(results[i::count])
                if now - offline >= minimum and all(
                    n >= 2 for i, n in enumerate(during) if i != index
                ):
                    confirmed = now
                    confirmed_unix = time.time()
                    print("tenant_outage_confirmed", index, flush=True)
                    if on_confirmed:
                        on_confirmed()
            elif confirmed is None:
                # A responding ingress, including HTTP 503, ends the sample.
                offline = None
                during = [0] * len(status)
                pairs = [0] * count
            elif all(r == "ok" for r in status):
                rate = sum(pairs) / (confirmed - offline)
                if min_pairs_per_second is not None and rate < min_pairs_per_second:
                    raise RuntimeError(
                        f"missed outage throughput target, {rate:.2f} pairs/s"
                    )
                report = {
                    "endpoint": index,
                    "offline_unix": offline_unix,
                    "confirmed_unix": confirmed_unix,
                    "clients": clients,
                    "verified_pairs": pairs,
                    "verified_rows": sum(pairs) * rows_per_tenant,
                    "pairs_per_second": rate,
                    "observed_offline_s": confirmed - offline,
                    "during_checks": during,
                    "peer_max_probe_gap_s": worst,
                    "all_healthy_after_confirmation_s": now - confirmed,
                }
                print("tenant_outage", json.dumps(report), flush=True)
                return report
            time.sleep(0.01 if offline is not None else 0.25)
    raise RuntimeError(
        "missing healthy baseline, sustained ingress loss or complete recovery"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--endpoint",
        dest="endpoints",
        action="append",
        required=True,
        help="HTTPS API root including /db/v1, one per host",
    )
    parser.add_argument(
        "--placement",
        type=Path,
        help="JSON inventory of ingress and data replica host IDs",
    )
    parser.add_argument(
        "--observe-outage",
        metavar="ENDPOINT",
        action="append",
        default=[],
        help="observe transport loss and recovery on one of the supplied endpoints before load",
    )
    parser.add_argument(
        "--host-events",
        type=Path,
        help="independent operator host events to correlate after the load run",
    )
    parser.add_argument("--min-outage-pairs-per-second", type=float)
    parser.add_argument(
        "--report",
        type=Path,
        help="create a JSON report after all requested checks pass",
    )
    parser.add_argument("--min-offline-seconds", type=float, default=5)
    parser.add_argument("--outage-timeout-seconds", type=float, default=300)
    parser.add_argument("--max-peer-gap-seconds", type=float, default=30)
    parser.add_argument("--clients", type=int, default=6)
    parser.add_argument("--tenants", type=int, default=10000)
    parser.add_argument("--rows-per-tenant", type=int, default=1)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=0,
        help="minimum measured duration, finishing the last round",
    )
    parser.add_argument(
        "--max-other-p99-ratio",
        type=float,
        help="maximum p99 latency ratio under skew for tenants other than t0",
    )
    parser.add_argument("--issuer", default="tenant-e2e")
    parser.add_argument("--min-qps", type=float)
    parser.add_argument("--max-p99-ms", type=float)
    parser.add_argument("--max-retries", type=int)
    args = parser.parse_args()
    if not 1 <= args.rows_per_tenant <= 128:
        parser.error("expected 1 to 128 documents per tenant")
    if not math.isfinite(args.duration_seconds) or args.duration_seconds < 0:
        parser.error("duration must be finite and nonnegative")
    for threshold in (args.min_qps, args.max_p99_ms, args.max_other_p99_ratio):
        if threshold is not None and (not math.isfinite(threshold) or threshold <= 0):
            parser.error("throughput and latency targets must be finite and positive")
    if args.max_retries is not None and args.max_retries < 0:
        parser.error("retry budget cannot be negative")
    hosts = set()
    for endpoint in args.endpoints:
        uri = urlsplit(endpoint)
        if (
            uri.scheme != "https"
            or not uri.hostname
            or uri.username is not None
            or uri.path != "/db/v1"
            or uri.query
            or uri.fragment
        ):
            parser.error("expected a trusted HTTPS API root ending in /db/v1")
        hosts.add(uri.hostname)
    if len(hosts) < 2 or len(hosts) != len(args.endpoints):
        parser.error("supply at least two distinct hostnames")
    if args.placement:
        try:
            inventory = json.loads(args.placement.read_text())
            placement = placement_report(args.endpoints, inventory)
        except (OSError, ValueError) as error:
            parser.error(str(error))
    else:
        placement = {"source": "unverified"}
    print("tenant_placement", json.dumps(placement), flush=True)
    secret = os.environ.get("ANTFLY_TENANT_CAPACITY_SECRET", "").encode()
    if len(secret) < 32 or not args.issuer:
        parser.error(
            "configure a dedicated benchmark issuer and ANTFLY_TENANT_CAPACITY_SECRET"
        )
    if (
        not len(args.endpoints) <= args.clients <= 128
        or args.tenants < max(3, len(args.endpoints))
        or args.rounds < 1
    ):
        parser.error("invalid workload shape")
    if (
        args.host_events or args.min_outage_pairs_per_second is not None
    ) and not args.observe_outage:
        parser.error("host events and outage thresholds require --observe-outage")
    observations = []
    for endpoint in args.observe_outage:
        if endpoint not in args.endpoints or not args.placement:
            parser.error(
                "outage observation requires a listed endpoint and placement inventory"
            )
        try:
            host = outage_placement(args.endpoints, inventory, endpoint)
            result = observe_outage(
                args.endpoints,
                args.endpoints.index(endpoint),
                lambda tenant: signed_headers(
                    tenant, "tenant_docs", args.issuer, secret
                ),
                minimum=args.min_offline_seconds,
                tenants=args.tenants,
                clients=args.clients,
                min_pairs_per_second=args.min_outage_pairs_per_second,
                rows_per_tenant=args.rows_per_tenant,
                timeout=args.outage_timeout_seconds,
                max_interruption=args.max_peer_gap_seconds,
            )
            observations.append({**result, "host": host})
        except ValueError as error:
            parser.error(str(error))
    report = measure(
        args.endpoints,
        args.tenants,
        args.clients,
        lambda tenant: signed_headers(tenant, "tenant_docs", args.issuer, secret),
        args.rounds,
        duration_seconds=args.duration_seconds,
        rows_per_tenant=args.rows_per_tenant,
    )
    qualify(
        report,
        min_qps=args.min_qps,
        max_p99_ms=args.max_p99_ms,
        max_retries=args.max_retries,
        max_other_p99_ratio=args.max_other_p99_ratio,
    )

    if args.host_events:
        correlate_host_events(
            observations,
            json.loads(args.host_events.read_text()),
            args.min_offline_seconds,
        )
        print(
            "tenant_host_events",
            json.dumps([r["operator_event_id"] for r in observations]),
            flush=True,
        )
    if args.report:
        with args.report.open("x") as output:
            json.dump(
                {
                    "endpoints": args.endpoints,
                    "placement": placement,
                    "outages": observations,
                    "passes": report,
                    "objectives": {
                        name: value
                        for name, value in vars(args).items()
                        if name.startswith(("min_", "max_"))
                    },
                },
                output,
                indent=2,
                allow_nan=False,
            )


if __name__ == "__main__":
    main()
