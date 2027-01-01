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

"""Inspect the Antfly-to-proxy leg of disposable MinIO and GCS drills."""

import re
from collections import Counter

CASES = {
    "test_local_s3_transport.py::test_local_strict_s3_transport": "s3",
    "test_local_gcs_transport.py::test_local_strict_gcs_transport": "gcs",
}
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
_TLS = (
    r" TLS 1\.3 SecP384r1MLKEM1024 "
    r"(?P<cipher>TLS_AES_128_GCM_SHA256|TLS_AES_256_GCM_SHA384|TLS_CHACHA20_POLY1305_SHA256)"
)
_REQUEST = {
    "s3": re.compile(r"s3 (?P<method>GET|HEAD|PUT|POST|DELETE)" + _TLS),
    "gcs": re.compile(
        r"gcs (?P<method>GET|HEAD|PUT|POST|DELETE) (?P<kind>metadata|media|upload)"
        + _TLS
    ),
}


def proxy_endpoint(provider, profile, line):
    """Admit only the proxy's local origin. Keep unexpected process output private."""
    endpoint = line.rstrip("\r\n")
    match = re.fullmatch(r"https://localhost:([1-9][0-9]{0,4})", endpoint)
    if not match or int(match[1]) > 65535:
        raise ValueError(
            f"{provider.upper()} {profile} proxy did not announce a local TLS endpoint. "
            "Rebuild zig/e2e/fixtures/s3_tls_proxy/main.go for this branch."
        )
    return endpoint


def events(provider, trace):
    """Drop socket addresses. A disconnect is not a policy rejection."""
    counts = Counter()
    for line in trace.splitlines():
        if error := _FAILURE.fullmatch(line):
            reason = _REASONS.get(error[1])
            if not reason:
                raise ValueError(f"unknown {provider.upper()} TLS rejection")
            counts[f"rejected {reason}"] += 1
        elif line.startswith("ClientHello for ") or _REQUEST[provider].fullmatch(line):
            counts[line] += 1
        else:
            raise ValueError(f"unexpected {provider.upper()} TLS trace")
    return counts


def verify(provider, traces):
    """Recheck the same per-listener observations before and after JUnit."""
    if not isinstance(traces, dict) or traces.keys() != {"strict", *CONTROLS}:
        raise ValueError(f"missing or unexpected {provider.upper()} TLS listener")
    controls = {}
    for profile, counts in traces.items():
        if not isinstance(counts, dict) or any(
            type(n) is not int or n <= 0 for n in counts.values()
        ):
            raise ValueError(f"invalid {provider.upper()} TLS observation counts")
        if profile == "strict":
            continue
        group, leaf, reason = CONTROLS[profile]
        hello = f"ClientHello for {group}"
        attempts = counts.get(hello)
        if not attempts or counts != {hello: attempts, f"rejected {reason}": attempts}:
            raise ValueError(
                f"incomplete {provider.upper()} TLS rejection for {profile}"
            )
        controls[profile] = dict(
            offered_group=group, fixture_leaf=leaf, reason=reason, attempts=attempts
        )

    accepted = dict(traces["strict"])
    if not accepted.pop(f"ClientHello for {GROUP}", None):
        raise ValueError(f"missing strict {provider.upper()} TLS handshake")
    requests = []
    for event, count in sorted(accepted.items()):
        request = _REQUEST[provider].fullmatch(event)
        if not request:
            raise ValueError(f"invalid strict {provider.upper()} TLS request")
        entry = dict(
            method=request["method"], cipher_suite=request["cipher"], count=count
        )
        if provider == "gcs":
            entry["kind"] = request["kind"]
        requests.append(entry)
    if provider == "gcs":
        operations = {(row["method"], row["kind"]) for row in requests}
        if not {("GET", "media"), ("POST", "upload")} <= operations:
            raise ValueError("missing GCS TLS media read or upload")
    elif not {"GET", "PUT"} <= {row["method"] for row in requests}:
        raise ValueError(f"missing {provider.upper()} TLS read or write")
    return dict(
        leg="antfly-to-loopback-proxy",
        policy="require_mlkem1024_mldsa87",
        fixture_leaf="ML-DSA-87",
        tls_version="TLSv1.3",
        key_exchange=GROUP,
        requests=requests,
        rejections=controls,
    )
