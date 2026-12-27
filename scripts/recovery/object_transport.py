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

"""Bind approved service observations to a complete set of archive recoveries."""

import hashlib
import re

from . import transport
from .authority import read_verified_document
from .evidence import timestamp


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


def request_binding(config, request, *, event_sha256=None):
    """Reconcile a matched media GET across separately pinned fleet scopes."""
    key = (
        "recovery_request",
        request["operation"],
        config["deployment"],
        config["run_id"],
        hashlib.sha256(request["request_id"].encode()).hexdigest(),
    )
    return key, (request["resource_sha256"], request["principal_sha256"], event_sha256)


def check_freshness(receipt, now):
    elapsed = (now - timestamp(receipt["oldest_observation"])).total_seconds()
    if not 0 <= elapsed <= receipt["max_age_seconds"]:
        raise ValueError("recovery transport evidence expired")


def receipt(config, plan, verified, starts, now):
    if not starts:
        raise ValueError("missing restores for transport qualification")
    oldest = min(hop["observed_at"] for hop in verified["verified_hops"])
    proof = {
        **{
            field: config[field]
            for field in ("deployment", "run_id", "plan_sha256", "evidence_sha256")
        },
        "matched_generations": len(starts),
        "oldest_observation": min(oldest, min(starts)),
        "max_age_seconds": plan["max_age_seconds"],
    }
    check_freshness(proof, now)
    return proof
