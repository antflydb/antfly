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

"""Bind approved service observations to a complete set of archive recoveries.

Each recovery record links the exact report bytes and archive to the
provider revision and principal approved on both ends of one GET. Its
route_sha256 covers that service receipt and every verified TLS leg for
the probe, ordered by hop ID. Raw request and connection IDs stay private.
Independent prefix audits may share a recovery record. A different
download requires a separate restore report.
"""

import hashlib
import re
from collections import defaultdict

from . import transport
from .authority import read_verified_document
from .evidence import (
    audit_interval,
    canonical_json_sha256,
    fresh_observation,
    timestamp,
)
from .key_dependency import valid_nonempty_pin


def require_scope(deployment, run_id):
    if not all(
        isinstance(value, str)
        and value
        and value.isprintable()
        and value.strip() == value
        for value in (deployment, run_id)
    ):
        raise ValueError("expected deployment and run ID for recovery transport")


def validate_pins(config, base, *, cloudtrail):
    fields = {
        "deployment",
        "run_id",
        "plan",
        "plan_sha256",
        "evidence",
        "evidence_sha256",
    }
    if cloudtrail:
        fields.add("cloudtrail")
    if not isinstance(config, dict) or config.keys() != fields:
        raise ValueError("invalid recovery transport pins")
    require_scope(config["deployment"], config["run_id"])

    def resolve(path, digest):
        if (
            not isinstance(path, str)
            or not path.strip()
            or not isinstance(digest, str)
            or not re.fullmatch("[0-9a-f]{64}", digest)
        ):
            raise ValueError("invalid recovery transport path or digest")
        return (base / path).absolute()

    for field in ("plan", "evidence"):
        config[field] = resolve(config[field], config[field + "_sha256"])
    if cloudtrail:
        logs = config["cloudtrail"]
        if not isinstance(logs, list) or not logs:
            raise ValueError("missing pinned CloudTrail data logs")
        paths = set()
        for row in logs:
            if not isinstance(row, dict) or row.keys() != {"path", "sha256"}:
                raise ValueError("invalid CloudTrail log pin")
            row["path"] = resolve(row["path"], row["sha256"])
            if row["path"] in paths:
                raise ValueError("duplicate CloudTrail log")
            paths.add(row["path"])


def verify(config, observations, now):
    def document(field):
        return read_verified_document(
            observations(config[field]),
            config[field + "_sha256"],
            f"recovery transport {field} digest differs from plan",
        )

    plan = document("plan")
    verified = transport.verify(plan, document("evidence"), now)
    if any(verified[k] != config[k] for k in ("deployment", "run_id")):
        raise ValueError("recovery transport deployment or run differs")
    return plan, verified


def requests(plan, verified, operation):
    if "required_service_probes" not in plan:
        raise ValueError("missing required recovery service probes")
    selected = {}
    for row in verified["verified_requests"]:
        if row["operation"] != operation:
            continue
        resource = row["resource_sha256"]
        if resource in selected:
            raise ValueError("duplicate recovery route")
        selected[resource] = row
    return selected


def observation(report, report_sha256, *fields):
    """Retain only the identity of the already authenticated archive and read."""
    return {
        "report_sha256": report_sha256,
        "archive": {k: report["archive"][k] for k in ("sha256", "size_bytes")},
        **{
            key: report.get(key)
            for key in (
                "audit",
                "status",
                "environment",
                "media_request",
                "started_at",
                "completed_at",
                *fields,
            )
        },
    }


def media_interval(report, now, *, require_request_id):
    """Validate the reader's media observation independently of a TLS plan."""
    media = report["media_request"]
    fields = {"deployment", "run_id", "started_at", "completed_at"}
    if require_request_id:
        fields.add("request_id_sha256")
    if (
        not isinstance(media, dict)
        or media.keys() != fields
        or (require_request_id and not valid_nonempty_pin(media["request_id_sha256"]))
    ):
        raise ValueError("media request differs from recovery transport")
    require_scope(media["deployment"], media["run_id"])
    error = "recovery request outside media download interval"
    start, end = audit_interval(report, not_after=now, error=error)
    return audit_interval(media, not_before=start, not_after=end, error=error)


def transfer_interval(verified, request, report, now, *, request_id_sha256=None):
    """Both TLS observers must see the GET inside this restore's download."""
    first, last = media_interval(
        report, now, require_request_id=request_id_sha256 is not None
    )
    media = report["media_request"]
    if (
        any(media[k] != verified[k] for k in ("deployment", "run_id"))
        or media.get("request_id_sha256") != request_id_sha256
    ):
        raise ValueError("media request differs from recovery transport")
    if any(
        not first <= timestamp(request[side + "_observed_at"]) <= last
        for side in ("client", "server")
    ):
        raise ValueError("recovery request outside media download interval")
    return first, last


def route_digests(verified):
    """Keep every proxy leg while avoiding raw connection IDs in fleet evidence."""
    routes = defaultdict(list)
    for hop in verified["verified_hops"]:
        if "probe_id" in hop:
            routes[hop["probe_id"]].append(hop)
    return {
        request["probe_id"]: canonical_json_sha256(
            {
                "request": request,
                "hops": sorted(routes[request["probe_id"]], key=lambda hop: hop["id"]),
            }
        )
        for request in verified["verified_requests"]
    }


def recovery_record(routes, request, report, event_sha256=None):
    """One row per provider revision, even for byte-identical archives."""
    return {
        "operation": request["operation"],
        "resource_sha256": request["resource_sha256"],
        "principal_sha256": request["principal_sha256"],
        "request_id_sha256": hashlib.sha256(request["request_id"].encode()).hexdigest(),
        "route_sha256": routes[request["probe_id"]],
        "archive_sha256": report["archive"]["sha256"],
        "size_bytes": report["archive"]["size_bytes"],
        "report_sha256": report["report_sha256"],
        **({"event_sha256": event_sha256} if event_sha256 else {}),
    }


def check_freshness(receipt, now):
    oldest = timestamp(receipt["oldest_observation"])
    if not fresh_observation(oldest, now, receipt["max_age_seconds"]):
        raise ValueError("recovery transport evidence expired")


def receipt(config, plan, verified, matches, now, bindings):
    if not matches:
        raise ValueError("missing restores for transport qualification")
    oldest = min(hop["observed_at"] for hop in verified["verified_hops"])
    routes = route_digests(verified)
    recoveries = []
    # Identity claims can cross providers and plans even when the
    # downloads share no request IDs or archive bytes.
    pending = list(transport.identity_bindings(verified).items())
    for request, report, event_sha256 in matches:
        row = recovery_record(routes, request, report, event_sha256)
        recoveries.append(row)
        oldest = min(oldest, report["started_at"])
        # The same transfer can satisfy overlapping prefixes with distinct
        # inventory pins. Its job, restore report, route and principal must
        # agree. Conversely, a single-read restore cannot prove two GETs.
        job = canonical_json_sha256(
            dict(row, deployment=config["deployment"], run_id=config["run_id"])
        )
        key = ("recovery_request", row["operation"], row["request_id_sha256"])
        pending.append((key, job))
        pending.append((("recovery_report", row["report_sha256"]), job))
    proof = {
        **{
            field: config[field]
            for field in (
                "deployment",
                "run_id",
                "inventory_sha256",
                "audit_sha256",
                "plan_sha256",
                "evidence_sha256",
            )
        },
        "matched_generations": len(recoveries),
        "recoveries": sorted(recoveries, key=lambda row: row["resource_sha256"]),
        "oldest_observation": oldest,
        "max_age_seconds": plan["max_age_seconds"],
    }
    check_freshness(proof, now)
    bindings.extend(pending)
    return proof
