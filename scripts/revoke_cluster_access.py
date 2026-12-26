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

"""Plan or resume a conditional role or table permission revocation at every listed coordinator."""

import argparse
import ipaddress
import json
import os
import re
from pathlib import Path
from urllib.parse import quote, urlsplit

import requests


def origin(value):
    url = urlsplit(value)
    if (
        not url.hostname
        or url.username is not None
        or url.path not in ("", "/")
        or url.query
        or url.fragment
        or "\\" in value
    ):
        raise ValueError("expected a direct coordinator origin")
    if url.scheme != "https" and not (
        url.scheme == "http" and ipaddress.ip_address(url.hostname).is_loopback
    ):
        raise ValueError("HTTPS required outside loopback")
    return value.rstrip("/")


def get(session, base, url):
    reply = session.get(url, timeout=10, allow_redirects=False)
    if reply.status_code != 200:
        raise ValueError(f"preflight failed at {base} (HTTP {reply.status_code})")
    return reply


def policy_stamp(session, base, root, user):
    reply = get(session, base, root)
    pin = reply.headers.get("X-Antfly-Policy-Stamp", "")
    if not re.fullmatch("[a-f0-9]{80}", pin) or reply.json()["username"] != user:
        raise ValueError(
            f"missing conditional policy support or wrong principal at {base}"
        )
    return pin


def assignment_present(grants, base, role, table, database, namespace):
    if not isinstance(grants, list):
        raise ValueError(f"invalid grant list at {base}")
    if role:
        if not all(isinstance(value, str) for value in grants):
            raise ValueError("invalid role list")
        present = role in grants
    else:
        present = False
        for item in grants:
            if item["resource_type"] not in ("table", "*"):
                continue
            if item.get("resource") == "*" or item["resource_type"] == "*":
                raise ValueError(f"broader permission at {base}")
            target = item.get("table_target")
            if target is not None:
                if not isinstance(target, dict) or item.get("resource") is not None:
                    raise ValueError("invalid scoped permission")
                if (target["database"], target["namespace"]) != (
                    database or "default",
                    namespace or "public",
                ):
                    continue
                if target.get("table") in (None, "*"):
                    raise ValueError(f"broader permission at {base}")
                if target["table"] == table:
                    if not database:
                        raise ValueError(
                            "supply --database and --namespace to revoke a scoped grant"
                        )
                    present = True
            else:
                if not isinstance(item.get("resource"), str):
                    raise ValueError("invalid table permission")
                if item["resource"] == table:
                    if database:
                        raise ValueError(
                            f"unqualified grant at {base} needs separate review"
                        )
                    present = True
    return present


def inventory_snapshot(session, peers, user, role, table, database, namespace):
    # Collect every assignment before closing any stamp interval. This gives
    # the fleet a common observation point even when a later peer is slow.
    # A delete followed by an identical grant still changes the revision.
    roots = {peer: f"{peer}/auth/v1/users/{quote(user, safe='')}" for peer in peers}
    paths = {}
    states = {}
    boots = set()
    for peer, root in roots.items():
        pin = policy_stamp(session, peer, root, user)
        boot = pin[32:64]
        if boot in boots:
            raise ValueError("coordinator aliases in inventory")
        boots.add(boot)
        paths[peer] = root + ("/roles" if role else "/permissions")
        grants = get(session, peer, paths[peer]).json()
        states[peer] = {
            "stamp": pin,
            "present": assignment_present(
                grants, peer, role, table, database, namespace
            ),
        }
    for peer, root in roots.items():
        if policy_stamp(session, peer, root, user) != states[peer]["stamp"]:
            raise ValueError(f"unstable authorization at {peer}")
    return states, paths


def consistent_revision(previous, current):
    # Stamps end in a fixed-width big-endian u64 revision. A successful
    # policy write advances it before releasing the mutation lock, which
    # also invalidates outstanding document grants. Never infer that from
    # an empty assignment list alone, including on a partial retry.
    before, after = previous["stamp"], current["stamp"]
    if before[:64] != after[:64]:
        return True  # Revisions are local to one principal and process.
    return after[64:] > before[64:] or (
        after == before and current["present"] == previous["present"]
    )


def reconcile(
    session,
    peers,
    user,
    role=None,
    table=None,
    plan=None,
    database=None,
    namespace=None,
):
    peers = [origin(peer) for peer in peers]
    if not peers or len(set(peers)) != len(peers):
        raise ValueError("expected distinct coordinator origins")
    if (
        not user
        or user in (".", "..")
        or bool(role) == bool(table)
        or (table is not None and not re.fullmatch("[A-Za-z_][A-Za-z0-9_]*", table))
    ):
        raise ValueError("specify a user and one role or simple table name")
    selector = {"role": role} if role else {"resource": table, "resourceType": "table"}
    if database is not None or namespace is not None:
        if role or not database or not namespace:
            raise ValueError("qualified tables require both database and namespace")
        selector.update(database=database, namespace=namespace)
    scope = {"version": 1, "user": user, "selector": selector}
    if plan is not None and (
        not isinstance(plan, dict)
        or plan.keys() != {*scope, "coordinators"}
        or type(plan["version"]) is not int
        or any(plan[k] != v for k, v in scope.items())
        or not isinstance(plan["coordinators"], dict)
        or plan["coordinators"].keys() != set(peers)
    ):
        raise ValueError("plan does not match the requested operation or inventory")
    current, paths = inventory_snapshot(
        session, peers, user, role, table, database, namespace
    )
    for peer, state in current.items():
        if plan is not None:
            expected = plan["coordinators"][peer]
            if (
                not isinstance(expected, dict)
                or expected.keys() != {"stamp", "present"}
                or not isinstance(expected["stamp"], str)
                or not re.fullmatch("[a-f0-9]{80}", expected["stamp"])
                or type(expected["present"]) is not bool
                or state["stamp"][:32] != expected["stamp"][:32]
                or not consistent_revision(expected, state)
                or (state["present"] and state != expected)
            ):
                raise ValueError(f"stale policy or replaced principal at {peer}")
    if plan is None:
        return {**scope, "coordinators": current}

    # Complete preflight before the first write. A partial failure never
    # regrants a removed permission. Retry with the same reviewed plan.
    for peer, state in current.items():
        if not state["present"]:
            continue
        reply = session.delete(
            paths[peer],
            params=selector,
            headers={"X-Antfly-If-Policy-Stamp": state["stamp"]},
            timeout=10,
            allow_redirects=False,
        )
        if reply.status_code != 204:
            raise ValueError(
                f"revocation incomplete at {peer} (HTTP {reply.status_code})"
            )
    verified, _ = inventory_snapshot(
        session, peers, user, role, table, database, namespace
    )
    for peer, state in verified.items():
        if (
            state["present"]
            or state["stamp"][:64] != current[peer]["stamp"][:64]
            or not consistent_revision(current[peer], state)
        ):
            raise ValueError(f"unverified revocation at {peer}")
    return {**scope, "verified": True, "coordinators": verified}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coordinator", action="append", required=True)
    parser.add_argument("--admin", required=True)
    parser.add_argument("--user", required=True)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--role")
    group.add_argument("--table")
    parser.add_argument("--database")
    parser.add_argument("--namespace")
    parser.add_argument("--apply", type=Path, help="previously reviewed plan JSON")
    parser.add_argument("--ca", type=Path)
    args = parser.parse_args()
    password = os.environ.get("ANTFLY_POLICY_ADMIN_PASSWORD")
    if not password:
        parser.error("set ANTFLY_POLICY_ADMIN_PASSWORD")
    with requests.Session() as session:
        session.trust_env = False
        session.auth = (args.admin, password)
        if args.ca:
            session.verify = str(args.ca)
        try:
            plan = json.loads(args.apply.read_text()) if args.apply else None
            if args.apply and not isinstance(plan, dict):
                raise ValueError("invalid revocation plan")
            result = reconcile(
                session,
                args.coordinator,
                args.user,
                args.role,
                args.table,
                plan,
                args.database,
                args.namespace,
            )
        except (
            requests.RequestException,
            OSError,
            KeyError,
            TypeError,
            ValueError,
        ) as err:
            parser.error(f"revocation not verified: {err}")
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
