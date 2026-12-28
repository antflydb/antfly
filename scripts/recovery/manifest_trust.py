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

"""Bind native backup recovery to the approved verifier pair and signature set."""

from .key_dependency import valid_nonempty_pin, valid_source_pin


def trust_pin(row):
    pin = row.get("manifest_trust") if isinstance(row, dict) else None
    if (
        not isinstance(pin, dict)
        or pin.keys()
        != {
            "repository_id",
            "generation",
            "mldsa_key_sha256",
            "slhdsa_key_sha256",
            "signature_set_sha256",
        }
        or type(pin["generation"]) is not int
        or not 0 < pin["generation"] < 2**64
        or not valid_source_pin(pin["repository_id"])
        or not valid_nonempty_pin(pin["mldsa_key_sha256"])
        or not valid_nonempty_pin(pin["slhdsa_key_sha256"])
        or not valid_nonempty_pin(pin["signature_set_sha256"])
    ):
        raise ValueError("invalid native manifest trust pin")
    return pin


def attestation_path(generation, digest):
    """Match backup_repository.manifestAttestationPathAlloc for every u64."""
    if (
        type(generation) is not int
        or not 0 < generation < 2**64
        or not valid_source_pin(digest)
    ):
        raise ValueError("invalid native manifest attestation identity")
    return f"attestations/v1/{generation:x}/{digest}"


def policy_binding(pin):
    """Each repository generation must have one verifier pair across all scopes."""
    return (
        ("native_manifest_policy", pin["repository_id"], pin["generation"]),
        (pin["mldsa_key_sha256"], pin["slhdsa_key_sha256"]),
    )


def match_trust(copy, report):
    pin = trust_pin(copy)
    if (
        trust_pin(report) != pin
        or type(report.get("manifest_policy_generation")) is not int
        or report["manifest_policy_generation"] != pin["generation"]
    ):
        raise ValueError("native manifest verifier differs from inventory")
    return pin
