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

"""Inspect the Antfly-to-proxy leg of the disposable MinIO drill."""

import re
from collections import Counter

CASE = "test_local_s3_transport.py::test_local_strict_s3_transport"
GROUP = "SecP384r1MLKEM1024"
# The fixture signs all leaves with the same disposable ML-DSA-87 CA.
# The leaf is a fixture input, not an observed TLS signature scheme.
CONTROLS = {
    "classical": ("CurveP384", "ML-DSA-87", "group"),
    "mlkem768": ("X25519MLKEM768", "ML-DSA-87", "group"),
    "classical-auth": (GROUP, "ECDSA-P384", "signature"),
}
_FAILURE = re.compile(r"http: TLS handshake error from 127\.0\.0\.1:[0-9]+: tls: (.+)")
_REASONS = {
    "no key exchanges supported by both client and server": "group",
    "peer doesn't support any of the certificate's signature algorithms": "signature",
}
_REQUEST = re.compile(
    r"s3 (GET|HEAD|PUT|POST|DELETE) TLS 1\.3 SecP384r1MLKEM1024 "
    r"(TLS_AES_128_GCM_SHA256|TLS_AES_256_GCM_SHA384|TLS_CHACHA20_POLY1305_SHA256)"
)


def events(trace):
    """Drop socket addresses. A disconnect is not a policy rejection."""
    counts = Counter()
    for line in trace.splitlines():
        if error := _FAILURE.fullmatch(line):
            reason = _REASONS.get(error[1])
            if not reason:
                raise ValueError("unknown S3 TLS rejection")
            counts[f"rejected {reason}"] += 1
        elif line.startswith("ClientHello for ") or _REQUEST.fullmatch(line):
            counts[line] += 1
        else:
            raise ValueError("unexpected S3 TLS trace")
    return counts


def verify(traces):
    """Recheck the same per-listener observations before and after JUnit."""
    if not isinstance(traces, dict) or traces.keys() != {"strict", *CONTROLS}:
        raise ValueError("missing or unexpected S3 TLS listener")
    controls = {}
    for profile, counts in traces.items():
        if not isinstance(counts, dict) or any(
            type(n) is not int or n <= 0 for n in counts.values()
        ):
            raise ValueError("invalid S3 TLS observation counts")
        if profile == "strict":
            continue
        group, leaf, reason = CONTROLS[profile]
        hello = f"ClientHello for {group}"
        attempts = counts.get(hello)
        if not attempts or counts != {hello: attempts, f"rejected {reason}": attempts}:
            raise ValueError(f"incomplete S3 TLS rejection for {profile}")
        controls[profile] = dict(
            offered_group=group, fixture_leaf=leaf, reason=reason, attempts=attempts
        )

    accepted = dict(traces["strict"])
    if not accepted.pop(f"ClientHello for {GROUP}", None):
        raise ValueError("missing strict S3 TLS handshake")
    requests = []
    for event, count in sorted(accepted.items()):
        request = _REQUEST.fullmatch(event)
        if not request:
            raise ValueError("invalid strict S3 TLS request")
        requests.append(dict(method=request[1], cipher_suite=request[2], count=count))
    if not {"GET", "PUT"} <= {row["method"] for row in requests}:
        raise ValueError("missing S3 TLS read or write")
    return dict(
        leg="antfly-to-loopback-proxy",
        policy="require_mlkem1024_mldsa87",
        fixture_leaf="ML-DSA-87",
        tls_version="TLSv1.3",
        key_exchange=GROUP,
        requests=requests,
        rejections=controls,
    )
