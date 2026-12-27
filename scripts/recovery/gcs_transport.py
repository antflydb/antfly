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

"""Join generation-pinned restores to independently approved TLS observations.

For a GCS archive scope, pin recovery_transport with deployment, run_id,
plan, plan_sha256, evidence and evidence_sha256. Use the same deployment
and run ID on the GCS recovery command. In the transport plan, include
one required storage.objects.get service probe per generation. The resource
is gs://BUCKET/OBJECT#GENERATION with the UTF-8 object name percent-encoded
except for slashes. Both trusted observers must correlate the media GET to
the exact X-GUploader-UploadID returned to the recovery reader. If that
identifier is unavailable, the drill cannot qualify this path.

The operator authenticates collector provenance. Offline reconciliation
alone cannot establish a hosted identity or attest a production rollout.
"""

import hashlib
import re
from urllib.parse import quote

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
        raise ValueError("expected deployment and run ID for GCS transport")


def validate_pins(config, base):
    if not isinstance(config, dict) or config.keys() != {
        "deployment",
        "run_id",
        "plan",
        "plan_sha256",
        "evidence",
        "evidence_sha256",
    }:
        raise ValueError("invalid GCS transport pins")
    require_scope(config["deployment"], config["run_id"])
    for field in ("plan", "evidence"):
        path, digest = config[field], config[field + "_sha256"]
        if (
            not isinstance(path, str)
            or not path.strip()
            or not isinstance(digest, str)
            or not re.fullmatch("[0-9a-f]{64}", digest)
        ):
            raise ValueError("invalid GCS transport path or digest")
        config[field] = (base / path).absolute()


def request_digest(request_id):
    # Do not write raw provider correlation headers to the recovery receipt.
    # A duplicate response header is comma-joined by http.client.
    if (
        not isinstance(request_id, str)
        or not request_id.isascii()
        or not request_id.isprintable()
        or not request_id
        or "," in request_id
        or " " in request_id
    ):
        raise ValueError("missing or ambiguous GCS media request ID")
    return hashlib.sha256(request_id.encode()).hexdigest()


def generation_digest(bucket, name, generation):
    resource = f"gs://{bucket}/{quote(name, safe='/')}#{generation}"
    return hashlib.sha256(resource.encode()).hexdigest()


def check_freshness(receipt, now):
    elapsed = (now - timestamp(receipt["oldest_observation"])).total_seconds()
    if not 0 <= elapsed <= receipt["max_age_seconds"]:
        raise ValueError("GCS recovery transport evidence expired")


def verify(config, restores, observations, now):
    """Consume only successful restores already replayed against the audited inventory."""

    def document(field):
        return read_verified_document(
            observations(config[field]),
            config[field + "_sha256"],
            f"GCS transport {field} digest differs from plan",
        )

    plan, evidence = document("plan"), document("evidence")
    verified = transport.verify(plan, evidence, now)
    if (
        any(verified[field] != config[field] for field in ("deployment", "run_id"))
        or "required_service_probes" not in plan
    ):
        raise ValueError("GCS transport deployment, run or required probes differ")
    requests = {}
    for row in verified["verified_requests"]:
        if row["operation"] != "storage.objects.get":
            continue
        resource = row["resource_sha256"]
        if row["authority"] != "storage.googleapis.com:443" or resource in requests:
            raise ValueError("unexpected or duplicate GCS recovery route")
        requests[resource] = row
    oldest = min(hop["observed_at"] for hop in verified["verified_hops"])
    if not restores:
        raise ValueError("missing GCS restores for transport qualification")
    for resource, start, end, media in restores:
        row = requests.pop(resource, None)
        if (
            row is None
            or not isinstance(media, dict)
            or media.keys()
            != {
                "deployment",
                "run_id",
                "request_id_sha256",
                "started_at",
                "completed_at",
            }
            or any(media[field] != config[field] for field in ("deployment", "run_id"))
            or media["request_id_sha256"] != request_digest(row["request_id"])
        ):
            raise ValueError("GCS media request differs from recovery transport")
        first, last = timestamp(media["started_at"]), timestamp(media["completed_at"])
        if not timestamp(start) <= first <= last <= timestamp(end) <= now or any(
            not first <= timestamp(row[side + "_observed_at"]) <= last
            for side in ("client", "server")
        ):
            raise ValueError("GCS request outside media download interval")
        oldest = min(oldest, start)
    if requests:
        raise ValueError("GCS transport inventory includes unmatched generations")
    receipt = {
        **{
            field: config[field]
            for field in ("deployment", "run_id", "plan_sha256", "evidence_sha256")
        },
        "matched_generations": len(restores),
        "oldest_observation": oldest,
        "max_age_seconds": plan["max_age_seconds"],
    }
    check_freshness(receipt, now)
    return receipt
