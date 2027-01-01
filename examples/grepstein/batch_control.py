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

"""Bounded polling and handoff for a single-writer Grepstein append queue.

The operator holds the same nonblocking lock across the whole tick. Only the
caller's audited, idempotent submission path may write. No background threads,
credentials, durable state or separate retry queue live here.
"""

POLL_SECONDS = 300
AUDIT_SECONDS = 3600
INDEXES = ("document_units_text", "document_text")


def audit_due(*, elapsed, expected_pages, status):
    """Use two cheap probes between full audits. Never authorize an append here."""
    if not 0 <= elapsed < AUDIT_SECONDS:
        return True
    if type(expected_pages) is not int or expected_pages < 1:
        raise ValueError("expected a positive number of submitted pages")
    indexes = [status(name) for name in INDEXES]
    issues = 0
    complete = True
    caught_up = True
    for item in indexes:
        ready = item["readiness"]
        if ready["state"] == "failed" or ready["queryable"] is not True:
            raise RuntimeError("candidate index unavailable")
        count = item["repair_issue_count"]
        if type(count) is not int or count < 0:
            raise ValueError("invalid repair count")
        issues += count
        if item["published_revision"] != item["target_revision"]:
            caught_up = False
        if item["milestones"]["complete"]["reached"] is not True:
            complete = False
            if set(ready.get("pending_reasons", ())) - {
                "repair",
                "source_publication",
                "publication",
            }:
                caught_up = False
    # A revision can look current before all source records have arrived.
    # Count missing units generously to avoid starving repairs. The full
    # audit still checks each fault, source, generation and receipt.
    return (
        caught_up
        and (complete or issues > 0)
        and indexes[0]["doc_count"] + issues >= expected_pages
    )


def tick(*, paused, prepare, audit, submit, reconcile=None):
    """Audit one active batch and hand off at most once, under the caller's lock.

    prepare returns (stage, payload) or None. It must always select the oldest
    unaudited batch. audit commits a durable checkpoint before returning True.
    submit must revalidate admission, intent and source bindings before writing.
    reconcile may only validate a prior intent against a completed receipt
    and record it as submitted. An ambiguous append must stop for inspection.
    Exceptions propagate to the operator.
    """
    audited = False
    while True:
        if paused():
            return "held"
        item = prepare()
        if item is None:
            return "batch audited" if audited else "queue drained"
        stage, payload = item
        if paused():
            return "held"
        if stage == "submitted":
            if audited:
                raise RuntimeError("unexpected second submitted batch")
            complete = audit(payload)
            if complete is False:
                return "waiting for source receipts"
            if complete is not True:
                raise RuntimeError("expected an explicit audit decision")
            audited = True
            continue
        if stage == "intent" and not audited:
            if reconcile is None or reconcile(payload) is not True:
                raise RuntimeError("inspect interrupted append and checkpoint")
            return "batch reconciled"
        if stage != "sealed":
            raise RuntimeError("unexpected append stage")
        submitted = submit(payload)
        if submitted is False:
            return "waiting for index reconciliation"
        if submitted is not True:
            raise RuntimeError("inspect ambiguous submission")
        return "batch submitted"
