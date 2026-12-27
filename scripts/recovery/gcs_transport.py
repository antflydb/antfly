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
from urllib.parse import quote

from . import object_transport
from .evidence import timestamp
from .object_transport import require_scope as require_scope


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


def verify(config, restores, observations, now, bindings):
    """Consume only successful restores already replayed against the audited inventory."""
    plan, verified = object_transport.verify(config, observations, now)
    requests = object_transport.requests(plan, verified, "storage.objects.get")
    matched = []
    for resource, start, end, media in restores:
        row = requests.pop(resource, None)
        if (
            row is None
            or row["authority"] != "storage.googleapis.com:443"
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
        # Distinct fleet scopes can pin separate transport plans for one
        # deployment run. A repeated media GET observation must still refer
        # to the same generation and authenticated service principal.
        matched.append(
            (
                (
                    "gcs_media",
                    config["deployment"],
                    config["run_id"],
                    media["request_id_sha256"],
                ),
                (resource, row["principal_sha256"]),
            )
        )
    if requests:
        raise ValueError("GCS transport inventory includes unmatched generations")
    receipt = object_transport.receipt(
        config, plan, verified, [row[1] for row in restores], now
    )
    bindings.extend(matched)
    return receipt
