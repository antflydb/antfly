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
import os
import time
from concurrent.futures import ThreadPoolExecutor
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


def measure(endpoints, tenants, clients, headers, rounds=1):
    if (
        not endpoints
        or tenants < max(3, len(endpoints))
        or not len(endpoints) <= clients <= 128
        or rounds < 1
    ):
        raise ValueError("invalid workload shape")
    statement = "SELECT tenant_id, label FROM tenant_docs ORDER BY cosine_similarity(embedding::jsonb, '[1,0]') DESC LIMIT 2"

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
            retries += 1
            time.sleep(0.05)
        if denied:
            if response.status_code != 403 or "rows" in response.json():
                raise RuntimeError(
                    f"endpoint {index} failed ungranted probe with status {response.status_code}"
                )
        elif response.status_code != 200 or response.json().get("rows") != [
            [tenant, tenant]
        ]:
            raise RuntimeError(
                f"endpoint {index} returned incorrect rows for {tenant} with status {response.status_code}"
            )
        return 1000 * (time.monotonic() - start), retries

    report = []
    for index in range(len(endpoints)):
        with requests.Session() as session:
            session.trust_env = False
            read(session, index, "t0")
            read(session, index, "ungranted", True)
    for turn in range(rounds):
        for hot in (False, True):

            def worker(slot, hot=hot, turn=turn):
                times = [[] for _ in endpoints]
                retries = 0
                with requests.Session() as session:
                    session.trust_env = False
                    for offset in range(slot, tenants, clients):
                        i = tenants - 1 - offset if hot else offset
                        index = (offset + int(hot) + turn) % len(endpoints)
                        for tenant in [f"t{i}", "t0"] if hot else [f"t{i}"]:
                            latency, count = read(session, index, tenant)
                            times[index].append(latency)
                            retries += count
                return times, retries

            start = time.monotonic()
            with ThreadPoolExecutor(max_workers=clients) as pool:
                batches = list(pool.map(worker, range(clients)))
            elapsed = time.monotonic() - start
            times = sorted(t for batch, _ in batches for part in batch for t in part)
            if len(times) != tenants * (2 if hot else 1):
                raise RuntimeError("partial workload")
            report.append(
                {
                    "round": turn,
                    "hot": hot,
                    "tenants": tenants,
                    "clients": clients,
                    "reads": len(times),
                    "per_endpoint": [
                        sum(len(batch[i]) for batch, _ in batches)
                        for i in range(len(endpoints))
                    ],
                    "retries": sum(count for _, count in batches),
                    "elapsed": elapsed,
                    "qps": len(times) / elapsed,
                    **{f"p{q}_ms": times[len(times) * q // 100] for q in (50, 95, 99)},
                }
            )
            print("tenant_capacity", json.dumps(report[-1]), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--endpoint",
        dest="endpoints",
        action="append",
        required=True,
        help="HTTPS API root including /db/v1, one per host",
    )
    parser.add_argument("--clients", type=int, default=6)
    parser.add_argument("--tenants", type=int, default=10000)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--issuer", default="tenant-e2e")
    args = parser.parse_args()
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
    secret = os.environ.get("ANTFLY_TENANT_CAPACITY_SECRET", "").encode()
    if len(secret) < 32 or not args.issuer:
        parser.error(
            "configure a dedicated benchmark issuer and ANTFLY_TENANT_CAPACITY_SECRET"
        )
    measure(
        args.endpoints,
        args.tenants,
        args.clients,
        lambda tenant: signed_headers(tenant, "tenant_docs", args.issuer, secret),
        args.rounds,
    )


if __name__ == "__main__":
    main()
