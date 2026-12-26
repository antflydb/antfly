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

"""Verify operator records for one deployment qualification run."""

import hashlib
import json
import math
import secrets
import time
from pathlib import Path


def _unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field in JSON record")
    return obj


def _timestamp(value):
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError("invalid controller timestamp")
    return value


def read_key(key_path):
    try:
        from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PublicKey
        from cryptography.hazmat.primitives.serialization import load_pem_public_key
    except ImportError as error:
        raise ValueError(
            "use uv run --with 'cryptography>=51' to verify signed records"
        ) from error

    key = load_pem_public_key(key_path.read_bytes())
    if not isinstance(key, MLDSA87PublicKey):
        raise TypeError("expected an ML-DSA-87 public key")
    return key


def signed_record(key, path, kind):
    from cryptography.exceptions import InvalidSignature

    data = path.read_bytes()
    try:
        key.verify(
            Path(str(path) + ".sig").read_bytes(), data, context=kind.encode("ascii")
        )
    except InvalidSignature as error:
        raise ValueError(f"signature rejected for {path}") from error
    record = json.loads(data, object_pairs_hook=_unique_object)
    if not isinstance(record, dict) or record.get("kind") != kind:
        raise ValueError(f"expected {kind} record")
    return record, hashlib.sha256(data).hexdigest()


def load_signer(path):
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    key = load_pem_private_key(path.read_bytes(), password=None)
    if not isinstance(key, MLDSA87PrivateKey):
        raise TypeError("expected an ML-DSA-87 signing key")
    return key


def kind(name, local_processes=False):
    prefix = "antfly-tenant-local-process" if local_processes else "antfly-tenant"
    return f"{prefix}-{name}-v1"


def write_record(path, record, signer):
    raw = (json.dumps(record, indent=2, allow_nan=False) + "\n").encode()
    signature = (
        signer.sign(raw, context=record["kind"].encode("ascii")) if signer else None
    )
    with path.open("xb") as output:
        output.write(raw)
    if signature:
        with Path(str(path) + ".sig").open("xb") as output:
            output.write(signature)


class ControllerRecords:
    """Use a pinned verification key. The controller keeps its own signing key."""

    def __init__(
        self, key_path, placement_path, *, recorded=None, local_processes=False
    ):
        self.local_processes = local_processes
        self.key = read_key(key_path)
        placement, digest = signed_record(
            self.key, placement_path, kind("placement", local_processes)
        )
        deployment = placement.get("deployment")
        if not isinstance(deployment, str) or not deployment.strip():
            raise ValueError("missing deployment ID")
        self.recorded = recorded
        self.inventory = placement.get("inventory")
        self.start = _timestamp(placement.get("valid_from_unix"))
        self.end = _timestamp(placement.get("valid_until_unix"))
        self.check_validity()
        self.challenge = {
            "deployment": deployment,
            "placement_sha256": digest,
            "run_id": recorded["run_id"] if recorded else secrets.token_hex(16),
        }
        if "revision" in placement:
            revision = placement["revision"]
            if not isinstance(revision, str) or not revision.strip():
                raise ValueError("empty candidate revision")
            self.challenge["revision"] = revision

    def check_validity(self):
        if self.recorded:
            valid = (
                self.start
                <= _timestamp(self.recorded["started_unix"])
                < _timestamp(self.recorded["finished_unix"])
                < self.end
            )
        else:
            valid = self.start <= time.time() < self.end
        if not valid:
            raise ValueError("placement outside its validity window")

    def verify_outages(self, path, observations):
        from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

        record, digest = signed_record(
            self.key, path, kind("outages", self.local_processes)
        )
        self.check_validity()
        if any(record.get(k) != v for k, v in self.challenge.items()):
            raise ValueError(
                "controller events do not match this deployment, placement and run"
            )
        events = record.get("events")
        if (
            not isinstance(events, list)
            or not observations
            or len(events) != len(observations)
        ):
            raise ValueError("expected one signed event per observed host")
        by_host = self.index_events(events)
        previous = self.start
        for result in observations:
            event = by_host.pop(result["host"], None)
            if event is None:
                raise ValueError("missing controller event for observed host")
            if not (
                previous
                <= result["ready_unix"]
                <= event["down_unix"]
                <= result["offline_unix"]
                < result["confirmed_unix"]
                <= event["up_unix"]
                <= result["recovered_unix"]
                < self.end
            ):
                raise ValueError(
                    "host event must cover observed loss within the recovery window"
                )
            previous = result["recovered_unix"]
            if self.recorded:
                if result.get("operator_event_id") != event["event_id"]:
                    raise ValueError("host event ID does not match signed measurement")
            else:
                result["operator_event_id"] = event["event_id"]
        return {
            **self.challenge,
            "events_sha256": digest,
            "public_key_sha256": hashlib.sha256(
                self.key.public_bytes(Encoding.Raw, PublicFormat.Raw)
            ).hexdigest(),
        }

    def index_events(self, events):
        by_host = {}
        event_ids = set()
        for event in events:
            if not isinstance(event, dict):
                raise TypeError("invalid controller event")
            host, event_id = event.get("host"), event.get("event_id")
            if (
                not isinstance(host, str)
                or host in by_host
                or not isinstance(event_id, str)
                or not event_id.strip()
                or event_id in event_ids
            ):
                raise ValueError("expected distinct hosts and independent event IDs")
            event_ids.add(event_id)
            by_host[host] = event
            if (
                not self.start
                <= _timestamp(event.get("down_unix"))
                < _timestamp(event.get("up_unix"))
                < self.end
            ):
                raise ValueError("invalid host event window")
        return by_host
