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

"""Reconcile trusted deployed TLS observations against an independent inventory.

Run python3 -m scripts.recovery.transport PLAN.json EVIDENCE.json from the
repository root. The operator authenticates collector provenance and supplies
a unique run_id and the complete list of links, including both sides of each
terminating proxy. Each connection_id identifies a distinct observed session
within a deployment and run, even across independent recovery plans.
A hop's observed_at is the oldest observation in its handshake and negative
controls. An endpoint is one concrete TLS hostname or IP address with its
port. Use the DNS wire spelling (A-labels for internationalized names)
and brackets for IPv6 addresses.
For virtual hosts, pin server_spki_sha256 (lowercase SHA-256 of the leaf's
DER SubjectPublicKeyInfo) and alpn_protocol (the selected protocol, such as
postgresql or h2). Supply independent observations on each applicable hop.
If a pinned key authenticates with ML-DSA, all observations of that key
must agree on its parameter set across server, mutual TLS client and
active issuer roles.
To qualify one request across terminating proxies, pin the same probe_id
on every hop on its route. Use a unique ID per request. Supply the observed
probe_id and a distinct connection_id on each leg. Without probe_id the
receipt qualifies individual links only.

For a service operation, set client_request on the originating hop and
server_request on the terminal hop (both on one hop for a direct route).
Pin the same authority (terminal TLS endpoint), operation, principal_sha256
and resource_sha256 on both. Hash the UTF-8 canonical provider principal
and fully qualified resource including any version or generation. Never
supply tokens, request bodies or object contents. Each corresponding
observation repeats those fields and records succeeded=true, observed_at
and the same provider request_id from the client response and service
audit. Both observations must fall within the common TLS observation
window of every hop on the probe route, including intermediate proxies.
Pin required_service_probes in the plan to the complete nonempty
list of probe IDs requiring such receipts. Without service pins only TLS
is qualified.

Within one deployment and run, use a distinct request_id for every service
operation. Overlapping plans may give the same request different local
probe and hop names. Its service scope and TLS connections with their
required policies must agree, including for supporting KMS operations.
A reused connection must cover the earliest request in every plan that
observed that connection, even if another plan only qualified the TLS leg.

This offline check cannot authenticate unsigned telemetry, discover omitted
paths, or establish that an untested client enforces the same policy.
"""

import argparse
import hashlib
import json
import re
import sys
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from .authority import pin_file, read_bytes
from .evidence import fresh_observation, string_set, timestamp, unique_fields
from .generations import current_generations
from .key_dependency import valid_nonempty_pin

# Provider telemetry may attest only the negotiated key exchange.
# Certificate policy also requires the independent observations below.
HYBRID_GROUPS = {
    "require_hybrid": {"X25519MLKEM768", "SecP384r1MLKEM1024"},
    "require_mlkem1024": {"SecP384r1MLKEM1024"},
}
_GROUPS = {
    **HYBRID_GROUPS,
    "require_mlkem1024_mldsa87": HYBRID_GROUPS["require_mlkem1024"],
}
_MLDSA_SIGNATURES = {"ML-DSA-44", "ML-DSA-65", "ML-DSA-87"}
_IDENTITY = {"id", "channel", "client", "server", "endpoint"}
_DIGESTS = ("client_build_sha256", "server_build_sha256", "server_spki_sha256")
_INSTANCES = ("client_instance_id", "server_instance_id")
_SERVICE_SCOPE = {"authority", "operation", "principal_sha256", "resource_sha256"}
_SERVICE_RECEIPT = _SERVICE_SCOPE | {"succeeded", "observed_at", "request_id"}
_OPTIONAL_PINS = {
    "client_request",
    "server_request",
    "issuer_rotation",
    "cipher_suite",
    "mutual_tls",
    "alpn_protocol",
    "probe_id",
    *_DIGESTS,
    *_INSTANCES,
}
_OBSERVATION = (
    _IDENTITY
    | _OPTIONAL_PINS
    | {
        "connection_id",
        "observed_at",
        "key_exchange",
        "tls_version",
        "peer_verified",
        "classical_kex_rejected",
        "mlkem768_rejected",
        "server_signature",
        "chain_mldsa87",
        "classical_signature_rejected",
    }
)
_SCOPE = {"version", "deployment", "run_id", "hops"}


def accepts_group(policy, group):
    return isinstance(group, str) and group in _GROUPS[policy]


def _text(value):
    return (
        isinstance(value, str)
        and value
        and value.isprintable()
        and value.strip() == value
    )


def _concrete_host(host):
    # urlsplit validates bracketed addresses and the port but also accepts
    # URI reg-names such as wildcards, host lists and percent escapes.
    if host.startswith("["):
        return re.fullmatch(r"\[[a-fA-F0-9:.]+(?:%[A-Za-z0-9_.-]+)?\]", host)
    name = host.removesuffix(".")
    return len(name) <= 253 and all(
        re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
        for label in name.split(".")
    )


def _hops(data, plan=False):
    if (
        not isinstance(data, dict)
        or not _SCOPE <= data.keys()
        or type(data["version"]) is not int
        or data["version"] != 1
    ):
        raise ValueError("expected version 1 transport evidence or plan")
    if (
        not all(_text(data[k]) for k in ("deployment", "run_id"))
        or not isinstance(data["hops"], list)
        or not data["hops"]
    ):
        raise ValueError("missing transport scope or hops")
    result = {}
    for hop in data["hops"]:
        if not isinstance(hop, dict) or not all(_text(hop.get(k)) for k in _IDENTITY):
            raise ValueError("missing transport hop identity")
        endpoint = hop["endpoint"]
        address = urlsplit("//" + endpoint)
        if (
            not address.hostname
            or not address.port
            or address.username is not None
            or address.netloc != endpoint
            or not _concrete_host(endpoint.rpartition(":")[0])
        ):
            raise ValueError("expected TLS authority with an explicit port")
        if hop["id"] in result or hop["client"] == hop["server"]:
            raise ValueError("duplicate or self-referential hop")
        if not plan and hop.keys() - _OBSERVATION:
            raise ValueError("unexpected transport observation fields")
        if plan and (
            hop.keys() - _OPTIONAL_PINS != _IDENTITY | {"policy"}
            or not isinstance(hop["policy"], str)
            or hop["policy"] not in _GROUPS
        ):
            raise ValueError("invalid hop policy")
        result[hop["id"]] = hop
    return result


def identity_bindings(verified):
    """Reconcile TLS and service identities across independent fleet scopes."""
    bindings = {}
    routes = defaultdict(list)
    first_request = {
        request["probe_id"]: min(
            request["client_observed_at"], request["server_observed_at"]
        )
        for request in verified.get("verified_requests", ())
    }
    for row in verified["verified_hops"]:
        # Overlapping inventories can describe one TLS session under
        # different hop IDs. Its endpoints and negotiated parameters are
        # immutable even if one plan requires fewer optional observations.
        session = (
            "recovery_tls_session",
            verified["deployment"],
            verified["run_id"],
            row["connection_id"],
        )
        bindings[session] = tuple(
            row[k] for k in ("channel", "client", "server", "endpoint", "key_exchange")
        )
        # Collectors can run different controls and see different requests.
        # Keep each interval for intersection across plans.
        request_at = first_request.get(row.get("probe_id"))
        window = ("recovery_tls_window", session, row["observed_at"], request_at)
        bindings[window] = True
        if "probe_id" in row:
            routes[row["probe_id"]].append((row["connection_id"], row["policy"]))
        for field in (
            *_DIGESTS,
            *_INSTANCES,
            "alpn_protocol",
            "cipher_suite",
            "server_signature",
            "chain_mldsa87",
            # A weaker policy may omit a negative control. When both
            # collectors report its outcome for one session they must agree.
            "mlkem768_rejected",
            "classical_signature_rejected",
        ):
            if field in row:
                bindings[(*session, field)] = row[field]
        # One collector can observe a signature while another records
        # the rejection control for this connection. A false control
        # makes no claim about which signature the server used.
        family = (*session, "nonclassical_signature")
        if row.get("classical_signature_rejected"):
            bindings[family] = True
        if "server_signature" in row:
            mldsa = row["server_signature"] in _MLDSA_SIGNATURES
            if bindings.setdefault(family, mldsa) != mldsa:
                raise ValueError(f"unverified non-classical signature for {row['id']}")
        if "mutual_tls" in row:
            bindings[(*session, "client_spki")] = row["mutual_tls"][
                "client_spki_sha256"
            ]
        if "issuer_rotation" in row:
            bindings[(*session, "issuer")] = row["issuer_rotation"][
                "active_spki_sha256"
            ]
        for key, value, fields in _session_claims(session, bindings):
            if bindings.setdefault(key, value) == value:
                continue
            if key[0] == "recovery_tls_build":
                raise ValueError(
                    f"conflicting builds for {fields[0][-1]} on {row['id']}"
                )
            raise ValueError(
                f"conflicting ML-DSA signatures for pinned SPKI on {row['id']}"
            )
    # _service_requests requires one provider ID per operation in a plan.
    # Apply the same rule across inventories, including supporting calls
    # that have no archive report of their own. Collectors can label the
    # same route differently and several requests can share a TLS session.
    for request in verified.get("verified_requests", ()):
        key = (
            "recovery_service_request",
            verified["deployment"],
            verified["run_id"],
            hashlib.sha256(request["request_id"].encode()).hexdigest(),
        )
        bindings[key] = (
            request["authority"],
            request["operation"],
            request["principal_sha256"],
            request["resource_sha256"],
            tuple(sorted(routes[request["probe_id"]])),
        )
    return bindings


def _session_claims(session, bindings):
    """Derive identities and retain the observations that establish each one."""
    _, deployment, run, _ = session
    _, client, server, _, _ = bindings[session]
    # A process can be both client and server. Its build can change
    # between runs, whereas the key's parameter set never changes.
    for side, role in (("client", client), ("server", server)):
        instance = (*session, side + "_instance_id")
        build = (*session, side + "_build_sha256")
        if instance in bindings and build in bindings:
            key = ("recovery_tls_build", deployment, run, role, bindings[instance])
            yield key, bindings[build], (instance, build)
    leaf = (*session, "server_spki_sha256")
    signature = (*session, "server_signature")
    if leaf in bindings and signature in bindings:
        # Other keys can support several TLS schemes.
        algorithm = bindings[signature]
        family = algorithm if algorithm in _MLDSA_SIGNATURES else "other"
        yield ("recovery_tls_spki", bindings[leaf]), family, (leaf, signature)
    mutual = (*session, "client_spki")
    if mutual in bindings:
        # _mutual_tls requires a verified ML-DSA-87 client signature.
        yield ("recovery_tls_spki", bindings[mutual]), "ML-DSA-87", (mutual,)
    issuer = (*session, "issuer")
    chain = (*session, "chain_mldsa87")
    if issuer in bindings and bindings.get(chain) is True:
        # A rejected issuer control makes no positive signature claim.
        yield ("recovery_tls_spki", bindings[issuer]), "ML-DSA-87", (issuer, chain)


def identity_conflicts(bindings, existing):
    """Join observations of the same session across independently pinned plans.

    One collector may pin a leaf while another records its signature.
    Compare the combined claims with one another and with direct claims
    from complete observations. Attribute conflicts to all contributors.
    """
    claims, origins, conflicts = {}, defaultdict(set), set()
    starts, requests = {}, {}
    for binding in bindings:
        if not isinstance(binding, tuple) or len(binding) != 4:
            continue
        if binding[0] == "recovery_tls_window":
            _, session, start, request = binding
            starts[session] = max(starts.get(session, start), start)
            if request is not None:
                requests[session] = min(requests.get(session, request), request)
            continue
        if binding[0] != "recovery_tls_session" or binding in existing:
            continue
        for key, value, fields in _session_claims(binding, bindings):
            if not existing.isdisjoint(fields):
                continue
            origins[key].update(fields)
            if (
                key in existing
                or claims.setdefault(key, bindings.get(key, value)) != value
            ):
                conflicts.add(key)
    # Every leg was checked in isolation. A second plan may place the
    # same handshake after a request even when the request IDs differ.
    conflicts.update(key for key, when in requests.items() if starts[key] > when)
    return conflicts | {field for key in conflicts for field in origins[key]}


def _verified_endpoints(hop, row):
    """A shared authority may serve several binaries, leaf keys and protocols."""
    pins = {}
    for field in _DIGESTS:
        if field not in hop and field not in row:
            continue
        digest = hop.get(field)
        # Matching collector placeholders cannot identify a binary or key.
        if not valid_nonempty_pin(digest) or row.get(field) != digest:
            raise ValueError(f"unverified {field} for {hop['id']}")
        pins[field] = digest
    # Record the negotiated value, not a list of offered protocols. A
    # terminating proxy may negotiate a different protocol on each leg.
    if "alpn_protocol" in hop or "alpn_protocol" in row:
        protocol = hop.get("alpn_protocol")
        if (
            not _text(protocol)
            or not protocol.isascii()
            or len(protocol) > 255
            or "," in protocol
            or " " in protocol
            or row.get("alpn_protocol") != protocol
        ):
            raise ValueError(f"unverified alpn_protocol for {hop['id']}")
        pins["alpn_protocol"] = protocol
    if "probe_id" in hop or "probe_id" in row:
        probe = hop.get("probe_id")
        if not _text(probe) or row.get("probe_id") != probe:
            raise ValueError(f"unverified probe_id for {hop['id']}")
        pins["probe_id"] = probe
    for field in _INSTANCES:
        if field not in hop and field not in row:
            continue
        instance = hop.get(field)
        if not _text(instance) or row.get(field) != instance:
            raise ValueError(f"unverified {field} for {hop['id']}")
        pins[field] = instance
    return pins


def _mutual_tls(hop, row):
    """Qualify the client independently of the server chain on this connection."""
    if "mutual_tls" not in hop and "mutual_tls" not in row:
        return {}
    pin = hop.get("mutual_tls")
    proof = row.get("mutual_tls")
    controls = {
        "client_verified",
        "client_chain_mldsa87",
        "missing_certificate_rejected",
        "classical_client_signature_rejected",
    }
    if (
        not isinstance(pin, dict)
        or pin.keys() != {"client_spki_sha256"}
        or not valid_nonempty_pin(pin["client_spki_sha256"])
        or not isinstance(proof, dict)
        or proof.keys() != controls | {"client_spki_sha256", "client_signature"}
        or proof["client_spki_sha256"] != pin["client_spki_sha256"]
        or proof["client_signature"] != "ML-DSA-87"
        or any(proof[key] is not True for key in controls)
    ):
        raise ValueError(f"unverified mutual TLS client for {hop['id']}")
    return {"mutual_tls": dict(proof)}


def _issuer_rotation(hop, row, observed):
    """Bind the successful chain and every retired issuer control to this hop."""
    if "issuer_rotation" not in hop and "issuer_rotation" not in row:
        return {}
    pins = hop.get("issuer_rotation")
    actual = row.get("issuer_rotation")
    if (
        not isinstance(pins, dict)
        or pins.keys() != {"cutover_at", "active_spki_sha256", "retired_spki_sha256"}
        or not isinstance(actual, dict)
        or actual.keys() != {"active_spki_sha256", "rejected_spki_sha256"}
    ):
        raise ValueError("expected paired issuer rotation plan and observations")
    active = pins["active_spki_sha256"]
    retired = string_set(pins["retired_spki_sha256"])
    if (
        not retired
        or not valid_nonempty_pin(active)
        or active in retired
        or not all(map(valid_nonempty_pin, retired))
    ):
        raise ValueError("invalid active or retired issuer pin")
    if (
        observed < timestamp(pins["cutover_at"])
        or actual["active_spki_sha256"] != active
        or string_set(actual["rejected_spki_sha256"]) != retired
    ):
        raise ValueError("issuer rotation evidence does not cover the planned cutover")
    return {
        "issuer_rotation": {
            "cutover_at": pins["cutover_at"],
            "active_spki_sha256": active,
            "rejected_spki_sha256": sorted(retired),
        }
    }


def _check_paths(hops, proxies):
    """Each proxy build needs an origin and destination on the same channel."""
    incoming, outgoing = defaultdict(list), defaultdict(list)
    origins, terminals = set(), set()
    for hop in hops:
        probe = hop.get("probe_id")
        if probe is not None:
            # A single request has one origin and one terminal even if
            # the same proxy serves several applications on this channel.
            if hop["client"] not in proxies:
                if probe in origins:
                    raise ValueError("multiple origins for transport probe")
                origins.add(probe)
            if hop["server"] not in proxies:
                if probe in terminals:
                    raise ValueError("multiple terminals for transport probe")
                terminals.add(probe)
        # During rollout the same endpoint can serve several builds. A
        # successful upstream connection from the predecessor says nothing
        # about whether the replacement negotiates the required policy.
        client = (
            hop["channel"],
            hop["client"],
            hop.get("client_build_sha256"),
            hop.get("client_instance_id"),
            probe,
        )
        server = (
            hop["channel"],
            hop["server"],
            hop.get("server_build_sha256"),
            hop.get("server_instance_id"),
            probe,
        )
        if probe is not None and (server in incoming or client in outgoing):
            raise ValueError("branching transport probe")
        incoming[server].append(client)
        outgoing[client].append(server)
    nodes = incoming.keys() | outgoing.keys()
    if proxies - {node[1] for node in nodes} or any(
        node[1] in proxies and (node not in incoming or node not in outgoing)
        for node in nodes
    ):
        raise ValueError(
            "proxy needs ingress and upstream evidence for every channel and build on each instance"
        )

    # Walk both directions from non-proxy endpoints. A cycle with no
    # origin or no terminal can have perfectly balanced ingress and egress.
    for edges in (incoming, outgoing):
        seen = {node for node in nodes if node[1] not in proxies}
        pending = list(seen)
        while pending:
            for neighbor in edges.get(pending.pop(), ()):
                if neighbor not in seen:
                    seen.add(neighbor)
                    pending.append(neighbor)
        if seen != nodes:
            raise ValueError(
                "proxy path lacks an originating client or terminal server"
            )


def _service_requests(plan, pinned, actual, proxies, route_starts, now):
    """Join the two endpoint observations only after validating the TLS route."""
    routes = {}
    for name, hop in pinned.items():
        row = actual[name]
        for side in ("client", "server"):
            field = side + "_request"
            if field not in hop and field not in row:
                continue
            scope = hop.get(field)
            proof = row.get(field)
            probe = hop.get("probe_id")
            if (
                not probe
                or hop[side] in proxies
                or not isinstance(scope, dict)
                or scope.keys() != _SERVICE_SCOPE
                or not all(_text(value) for value in scope.values())
                or not re.fullmatch(r"[a-zA-Z0-9_.:-]+", scope["operation"])
                # A missing collector field can produce the same placeholder
                # or hash of empty input on both ends of the service request.
                or not all(
                    valid_nonempty_pin(scope[key])
                    for key in ("principal_sha256", "resource_sha256")
                )
                or (side == "server" and scope["authority"] != hop["endpoint"])
                or not isinstance(proof, dict)
                or proof.keys() != _SERVICE_RECEIPT
                or any(proof[key] != value for key, value in scope.items())
                or proof["succeeded"] is not True
                or not _text(proof["request_id"])
                or any(c.isspace() for c in proof["request_id"])
            ):
                raise ValueError(f"unverified service request for {name}")
            when = timestamp(proof["observed_at"])
            if not route_starts[probe] <= when <= now:
                raise ValueError(
                    f"service request outside TLS observation window for {name}"
                )
            # _check_paths already enforces a single origin and terminal.
            routes.setdefault(probe, {})[side] = (name, scope, proof["request_id"])

    if "required_service_probes" in plan:
        required = string_set(plan["required_service_probes"])
        if not required or required != routes.keys():
            raise ValueError("service request inventory mismatch")

    receipts = []
    used = set()
    for probe, pair in routes.items():
        if pair.keys() != {"client", "server"}:
            raise ValueError("missing service request endpoint")
        client, scope, request_id = pair["client"]
        server, terminal, observed_id = pair["server"]
        if scope != terminal or request_id != observed_id or request_id in used:
            raise ValueError("mismatched or reused service request evidence")
        used.add(request_id)
        receipts.append(
            {
                **scope,
                "probe_id": probe,
                "client_hop": client,
                "server_hop": server,
                "client_observed_at": actual[client]["client_request"]["observed_at"],
                "server_observed_at": actual[server]["server_request"]["observed_at"],
                "request_id": request_id,
            }
        )
    return receipts


def verify(plan, evidence, now=None):
    """Return a receipt only when every planned link has matching evidence."""
    pinned = _hops(plan, plan=True)
    actual = _hops(evidence)
    if (
        plan.keys() - {"proxies", "required_service_probes"}
        != _SCOPE | {"max_age_seconds"}
        or evidence.keys() != _SCOPE
    ):
        raise ValueError("unexpected transport fields")
    if (
        any(plan[k] != evidence[k] for k in ("deployment", "run_id"))
        or pinned.keys() != actual.keys()
    ):
        raise ValueError("transport scope or hop inventory mismatch")
    age = plan["max_age_seconds"]
    if type(age) is not int or age <= 0:
        raise ValueError("expected a positive maximum evidence age")
    now = datetime.now(UTC) if now is None else now
    connections = set()
    route_starts = {}
    verified = []
    for name, hop in pinned.items():
        row = actual[name]
        policy = hop["policy"]
        if any(row[k] != hop[k] for k in _IDENTITY):
            raise ValueError(f"hop identity mismatch for {name}")
        connection = row.get("connection_id")
        if not _text(connection) or connection in connections:
            raise ValueError(f"missing or reused connection for {name}")
        connections.add(connection)
        observed = timestamp(row.get("observed_at"))
        if not fresh_observation(observed, now, age):
            raise ValueError(f"stale or future evidence for {name}")
        # A weaker minimum can omit the stricter controls, but evidence
        # supplied for this hop must still describe a consistent experiment.
        controls = {}
        for control in (
            "mlkem768_rejected",
            "chain_mldsa87",
            "classical_signature_rejected",
        ):
            if control not in row:
                continue
            if type(row[control]) is not bool:
                raise ValueError(f"invalid {control} observation for {name}")
            controls[control] = row[control]
        if "server_signature" in row:
            if not _text(row["server_signature"]):
                raise ValueError(f"invalid server_signature observation for {name}")
            controls["server_signature"] = row["server_signature"]
        group = row.get("key_exchange")
        if group == "X25519MLKEM768" and row.get("mlkem768_rejected"):
            raise ValueError(f"negotiated and rejected ML-KEM-768 for {name}")
        if (
            row.get("tls_version") != "TLSv1.3"
            or not accepts_group(policy, group)
            or row.get("peer_verified") is not True
            or row.get("classical_kex_rejected") is not True
            or (policy != "require_hybrid" and row.get("mlkem768_rejected") is not True)
        ):
            raise ValueError(f"unverified TLS policy for {name}")
        if policy == "require_mlkem1024_mldsa87" and (
            row.get("server_signature") != "ML-DSA-87"
            or row.get("chain_mldsa87") is not True
            or row.get("classical_signature_rejected") is not True
        ):
            raise ValueError(f"unverified ML-DSA-87 authentication for {name}")
        # Key exchange and authentication alone do not establish the
        # record cipher. Only attest it when separately pinned on this hop.
        cipher = {}
        if "cipher_suite" in hop or "cipher_suite" in row:
            if (
                hop.get("cipher_suite") != "TLS_AES_256_GCM_SHA384"
                or row.get("cipher_suite") != hop["cipher_suite"]
            ):
                raise ValueError(f"unverified cipher_suite for {name}")
            cipher["cipher_suite"] = hop["cipher_suite"]
        verified.append(
            {
                **{field: hop[field] for field in _IDENTITY},
                "connection_id": connection,
                "policy": policy,
                "observed_at": row["observed_at"],
                "key_exchange": group,
                **controls,
                **cipher,
                **_verified_endpoints(hop, row),
                **_mutual_tls(hop, row),
                **_issuer_rotation(hop, row, observed),
            }
        )
        if probe := hop.get("probe_id"):
            route_starts[probe] = max(route_starts.get(probe, observed), observed)
    result = {
        "version": 1,
        "deployment": plan["deployment"],
        "run_id": plan["run_id"],
        "verified_hops": verified,
    }
    # Build and instance pins have now been validated on both plan and observation.
    proxies = string_set(plan.get("proxies", []))
    _check_paths(pinned.values(), proxies)
    requests = _service_requests(plan, pinned, actual, proxies, route_starts, now)
    if requests:
        result["verified_requests"] = requests
    identity_bindings(result)
    return result


def _read_input(pins):
    raw = read_bytes(pins)
    return json.loads(raw, object_pairs_hook=unique_fields), hashlib.sha256(
        raw
    ).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    try:
        plan = pin_file(args.plan)
        evidence = pin_file(args.evidence)
        inventory, plan_digest = _read_input(plan)
        observations, evidence_digest = _read_input(evidence)
        started = datetime.now(UTC)
        result = verify(inventory, observations, started)
        result["plan_sha256"] = plan_digest
        result["evidence_sha256"] = evidence_digest
        if not current_generations((*plan, *evidence)):
            raise ValueError("transport inputs changed during verification")
        finished = datetime.now(UTC)
        oldest = timestamp(min(hop["observed_at"] for hop in result["verified_hops"]))
        if finished < started or not fresh_observation(
            oldest, finished, inventory["max_age_seconds"]
        ):
            raise ValueError("transport clock moved backwards or evidence expired")
    except (ValueError, OSError) as error:
        print(f"transport verification failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
