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

"""Validate rolling recovery receipts and derive the next evidence boundary."""

import hashlib
import json
import re

from recovery.evidence import string_set, timestamp
from recovery.retirement_targets import RetirementTargets


def digest(value):
    return hashlib.sha256(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


def rotation_digest(plan, results):
    """Only the pinned voter report can advance between progress checks."""
    recovery = dict(plan["voter_recovery"])
    del recovery["sha256"]
    return digest(
        {
            "plan": dict(plan, voter_recovery=recovery),
            "audits": {name: row["report_sha256"] for name, row in results.items()},
        }
    )


def require_continuation(previous, current):
    """The operator supplies its trusted previous output, never a voter claim."""
    if (
        not isinstance(previous, dict)
        or previous.keys() != current.keys()
        or type(previous["version"]) is not int
        or previous["version"] != current["version"]
        or previous["status"] != current["status"]
        or previous["rotation_sha256"] != current["rotation_sha256"]
        or previous["retained_dependency"] is not current["retained_dependency"]
        or any(
            not isinstance(previous[key], str)
            or not re.fullmatch("[0-9a-f]{64}", previous[key])
            for key in ("plan_sha256", "report_sha256")
        )
        or not isinstance(previous["clusters"], dict)
        or previous["clusters"].keys() != current["clusters"].keys()
    ):
        raise ValueError("rotation plan, audit or checkpoint changed")
    for cluster, row in previous["clusters"].items():
        step = current["clusters"][cluster]
        if not isinstance(row, dict) or not isinstance(row.get("completed"), list):
            raise ValueError("invalid rolling checkpoint")
        count = len(row["completed"])
        if (
            "final_sha256" not in row
            or row.get("membership_sha256") != step["membership_sha256"]
            or row.get("rollout") != step["rollout"]
            or row.get("voter_count") != step["voter_count"]
            or row["completed"] != step["completed"][:count]
            or row.get("receipt_sha256") != step["receipt_sha256"][:count]
            or (
                row.get("final_sha256") is not None
                and row["final_sha256"] != step["final_sha256"]
            )
        ):
            raise ValueError("rolling checkpoint history changed")
        expected = (
            "before_restart"
            if count < step["voter_count"]
            else "final_local_reads"
            if row["final_sha256"] is None
            else "verify_retirement"
        )
        if row.get("next_check") != expected:
            raise ValueError("invalid rolling checkpoint stage")


def voter_rows(rows, *, observed, rolling=False):
    """Index a trusted plan roster or the operator's cold recovery results."""
    fields = {"cluster", "voter", "rollout", "scope_id", "stores"}
    if observed:
        if rolling:
            fields.add("restart")
        fields |= {
            "inventory_sha256",
            "recovered_at",
            "cold_reopen",
            "local_read",
            "quorum_healthy",
        }
    if not isinstance(rows, list) or not rows:
        raise ValueError("expected a nonempty voter roster")
    members = {}
    rollouts = {}
    for row in rows:
        if (
            not isinstance(row, dict)
            or row.keys() != fields
            or any(
                not isinstance(row[k], str) or not row[k].strip()
                for k in ("cluster", "voter", "rollout", "scope_id")
            )
            or not isinstance(row["stores"], dict)
            or not row["stores"]
        ):
            raise ValueError("invalid voter recovery member")
        if rollouts.setdefault(row["cluster"], row["rollout"]) != row["rollout"]:
            raise ValueError("mixed rollout IDs in one cluster")
        identity = (row["cluster"], row["voter"])
        if identity in members:
            raise ValueError("duplicate voter recovery member")
        members[identity] = row
    return members


def check_rolling_recovery(
    pins,
    final,
    planned,
    observed,
    reports,
    targets,
    now,
    *,
    progress=False,
    record_steps=False,
):
    """Verify serial restarts against every pinned consensus group in each cluster."""
    clusters = {}
    for cluster, voter in planned:
        clusters.setdefault(cluster, set()).add(voter)
    if (
        not isinstance(pins, dict)
        or pins.keys() != clusters.keys()
        or not isinstance(final, dict)
        or not final.keys() <= clusters.keys()
        or (not progress and final.keys() != clusters.keys())
        or not observed.keys() <= planned.keys()
    ):
        raise ValueError("incomplete rolling recovery coverage")

    retiring = RetirementTargets(targets)
    group_count = 0
    steps = {}
    for cluster, voters in clusters.items():
        pin = pins[cluster]
        if (
            not isinstance(pin, dict)
            or pin.keys() != {"membership_sha256", "order", "groups"}
            or not re.fullmatch("[0-9a-f]{64}", pin["membership_sha256"])
            or string_set(pin["order"]) != voters
            or not isinstance(pin["groups"], dict)
            or not pin["groups"]
        ):
            raise ValueError("invalid rolling cluster plan")
        groups = []
        covered = set()
        for name, group in pin["groups"].items():
            if (
                not name.strip()
                or not isinstance(group, dict)
                or group.keys() != {"voters", "quorum"}
            ):
                raise ValueError("invalid consensus group")
            members = string_set(group["voters"])
            quorum = group["quorum"]
            if type(quorum) is not int or not len(members) // 2 < quorum < len(members):
                raise ValueError("invalid quorum for one-at-a-time rotation")
            groups.append((members, quorum))
            covered.update(members)
        if covered != voters:
            raise ValueError("consensus membership differs from voter roster")
        group_count += len(groups)

        previous = None
        completed_count = 0
        for voter in pin["order"]:
            if (cluster, voter) not in observed:
                if not progress:
                    raise ValueError("missing voter recovery")
                break
            completed_count += 1
            row = observed[cluster, voter]
            restart = row["restart"]
            if (
                not isinstance(restart, dict)
                or restart.keys()
                != {
                    "membership_sha256",
                    "started_at",
                    "ready_before",
                    "ready_during",
                    "ready_after",
                    "available_keys",
                }
                or restart["membership_sha256"] != pin["membership_sha256"]
            ):
                raise ValueError("missing restart evidence or changed membership")
            started = timestamp(restart["started_at"])
            recovered = timestamp(row["recovered_at"])
            completed = timestamp(reports[row["scope_id"]][1]["completed_at"])
            if not completed <= started < recovered or (
                previous is not None and started <= previous
            ):
                raise ValueError("stale, overlapping or out-of-order voter restart")
            previous = recovered
            available = string_set(restart["available_keys"])
            used, unknown = retiring.application(available)
            if (
                used
                or unknown
                or not set(planned[cluster, voter]["stores"].values()) <= available
            ):
                raise ValueError("incomplete successor-only recovery key set")
            before, during, after = (
                string_set(restart[field])
                for field in ("ready_before", "ready_during", "ready_after")
            )
            # A global majority can hide an unavailable shard. Use the voters
            # continuously ready during the whole outage for each group.
            if (
                before != voters
                or after != voters
                or not during <= voters - {voter}
                or any(len(during & members) < quorum for members, quorum in groups)
            ):
                raise ValueError("incomplete readiness or lost group quorum")

        if progress or record_steps:
            order = pin["order"]
            if any((cluster, v) in observed for v in order[completed_count:]):
                raise ValueError("recovery observations skip a planned voter")
            step = steps[cluster] = {
                "rollout": planned[cluster, order[0]]["rollout"],
                "membership_sha256": pin["membership_sha256"],
                "completed": order[:completed_count],
                "receipt_sha256": [
                    digest(observed[cluster, v]) for v in order[:completed_count]
                ],
                "final_sha256": digest(final[cluster]) if cluster in final else None,
                "voter_count": len(order),
            }
            if completed_count < len(order):
                if cluster in final:
                    raise ValueError("premature final verification")
                voter = order[completed_count]
                member = planned[cluster, voter]
                step.update(
                    next_check="before_restart",
                    voter=voter,
                    scope_id=member["scope_id"],
                    required_keys=sorted(set(member["stores"].values())),
                    required_ready=sorted(voters),
                    group_quorums={
                        name: group["quorum"] for name, group in pin["groups"].items()
                    },
                )
                continue
            if cluster not in final:
                step.update(
                    next_check="final_local_reads", required_ready=sorted(voters)
                )
                continue
            step["next_check"] = "verify_retirement"

        result = final[cluster]
        if (
            not isinstance(result, dict)
            or result.keys()
            != {
                "membership_sha256",
                "rollout",
                "verified_at",
                "ready",
                "local_reads",
            }
            or result["membership_sha256"] != pin["membership_sha256"]
            or result["rollout"] != planned[cluster, pin["order"][0]]["rollout"]
            or not previous < timestamp(result["verified_at"]) <= now
            or string_set(result["ready"]) != voters
            or string_set(result["local_reads"]) != voters
        ):
            raise ValueError("incomplete or stale final cluster verification")
    summary = {"cluster_count": len(clusters), "group_count": group_count}
    if progress or record_steps:
        summary["steps"] = steps
    return summary
