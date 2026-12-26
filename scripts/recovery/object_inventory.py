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

"""Shared object identity rules and overlapping inventory reconciliation."""

from bisect import bisect_left, bisect_right

from .retirement_targets import GCS, S3


def valid_object_text(value, *, allow_empty=False):
    """Keep opaque provider names exact, including whitespace and path separators.

    JSON can represent unpaired surrogates and embedded NULs that cannot
    round-trip through the recovery clients. Check empty scopes as well.
    """
    if not isinstance(value, str) or (not value and not allow_empty) or "\0" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def generation_key(row):
    """Keep the same GCS identity in the approved inventory and prefix sweep."""
    return row["name"], row["generation"], row.get("restore_token") or "", row["state"]


def object_observations(provider, report):
    """Each validated report observes each of these identities at most once."""
    if provider == S3:
        # A current version also occurs as a retained copy. Keep the current
        # role distinct so two listings cannot swap heads undetected.
        for row in report["latest_versions"]:
            yield row["object_key"], "head", row["version_id"], row["delete_marker"]
        for row in report.get("noncurrent_delete_markers", []):
            yield row["object_key"], "marker", row["version_id"]
        for row in report["copies"]:
            yield row["object_key"], "copy", row["version_id"]
    else:
        for row in report["copies"]:
            yield (*generation_key(row), row.get("deleted_at"))


def conflicting_object_versions(reports):
    """Require agreement on heads, retained versions and deletions under each prefix."""
    buckets = {}
    for scope_id, (entry, report, _) in reports.items():
        provider = entry["audit"]
        if provider in (S3, GCS):
            buckets.setdefault((provider, report["bucket"]), {})[scope_id] = report
    for (provider, _), scopes in buckets.items():
        if len(scopes) < 2:
            continue
        counts = {}
        for report in scopes.values():
            for observation in object_observations(provider, report):
                counts[observation] = counts.get(observation, 0) + 1

        # Each prefix covers one contiguous interval in object-name order.
        # Count expected observations without retaining per-scope copies or
        # comparing every pair of overlapping inventories.
        versions = sorted(counts, key=lambda version: version[0])
        delta = [0] * (len(versions) + 1)
        intervals = {}
        for scope_id, report in scopes.items():
            prefix = report["prefix"]
            start = bisect_left(versions, prefix, key=lambda v: v[0])
            end = bisect_right(
                versions, prefix, lo=start, key=lambda v: v[0][: len(prefix)]
            )
            delta[start] += 1
            delta[end] -= 1
            intervals[scope_id] = start, end
        covering = 0
        conflicts = []
        for i, observation in enumerate(versions):
            covering += delta[i]
            if covering != counts[observation]:
                conflicts.append(i)
        for scope_id, (start, end) in intervals.items():
            first = bisect_left(conflicts, start)
            if first < len(conflicts) and conflicts[first] < end:
                yield scope_id
