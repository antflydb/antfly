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

"""Real online-merge outages, without production failpoints or host firewalls.

Advertised owner HTTP addresses pass through local proxies. Exact protocol
operations can be withheld on every route, including routes after elections.
Raft and unrelated HTTP traffic remain live in owner-link tests. A separate
case interrupts all advertised owner Raft links while leaving processes alive.
"""

import json
import socket
import subprocess
import threading
import time
from collections import deque
from contextlib import ExitStack, contextmanager, suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
import test_cdc as cdc
from helpers import (
    PhaseTimings,
    post_dag_batch,
    precommit_batch_retry_delay,
    wait_until,
)

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
pg_cdc_source = cdc.pg_cdc_source


def _schema_progress_debug(cluster):
    snapshots = cluster.metadata_snapshots()
    hosts = {}
    for snapshot in snapshots:
        if snapshot is None:
            continue
        for store in snapshot.get("stores", []):
            hosts[store["node_id"]] = [
                {
                    "group": status.get("group_id"),
                    "epoch": status.get("schema_epoch"),
                    "freshness": status.get("freshness"),
                    "complete": status.get("target_observation_complete"),
                    "source": status.get("source"),
                    "identity": status.get("doc_identity"),
                    "indexes": [
                        (
                            index.get("name"),
                            index.get("doc_count"),
                            index.get("backfill_active"),
                            index.get("replay_applied_sequence"),
                            index.get("replay_target_sequence"),
                            {
                                key: value
                                for key, value in index.items()
                                if key.startswith(
                                    ("index_repair_", "projection_checkpoint_")
                                )
                                and value
                            },
                        )
                        for index in status.get("indexes", [])[:8]
                    ],
                }
                for status in store.get("runtime_statuses", [])[:8]
            ]
        break
    return json.dumps(
        {
            "acks": [s.get("schema_progresses") for s in snapshots if s is not None],
            "hosts": hosts,
        }
    )


def wait_for_constraint_activation(
    cluster, session, table, *, timeout_s=90, tables_path="/tables"
):
    """Observe activation within one budget; never replay a catalog mutation."""
    deadline = time.monotonic() + timeout_s
    last = None
    while True:
        cluster.assert_processes_alive()
        remaining = deadline - time.monotonic()
        assert remaining > 0, (
            f"constraint activation deadline exceeded for {table}: {last}",
            _schema_progress_debug(cluster),
            cluster.debug_logs(),
        )
        try:
            response = session.get(
                f"{cluster.data_api_urls[0]}{tables_path}/{table}/constraints/status",
                timeout=min(5, remaining),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            last = str(error)
        else:
            last = (response.status_code, response.text)
            if response.status_code == 200:
                state = response.json()["state"]
                if state == "enforced":
                    return
                assert state == "validating", (table, last)
            else:
                assert response.status_code in (404, 409, 503, 504), (table, last)
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))


@pytest.mark.parametrize("ready", [False, True])
def test_constraint_activation_wait_bounds_transport_retries(monkeypatch, ready):
    class Clock:
        now = 0.0

        def monotonic(self):
            return self.now

        def sleep(self, seconds):
            self.now += seconds

    clock = Clock()
    monkeypatch.setattr(f"{__name__}.time", clock)

    class Cluster:
        data_api_urls = ["http://owner"]

        def assert_processes_alive(self):
            pass

        def metadata_snapshots(self):
            return [None, {"schema_progresses": []}]

        def debug_logs(self):
            return "owner logs"

    class Session:
        calls = 0

        def get(self, url, *, timeout):
            assert url == "http://owner/tables/parent/constraints/status"
            assert 0 < timeout <= min(5, 6 - clock.now)
            self.calls += 1
            if not ready or self.calls == 1:
                clock.now += timeout
                raise requests.ReadTimeout("slow durability")
            response = requests.Response()
            response.status_code = 200
            response._content = b'{"state":"enforced"}'
            return response

    session = Session()
    if ready:
        wait_for_constraint_activation(Cluster(), session, "parent", timeout_s=6)
        assert clock.now == 5.5
    else:
        with pytest.raises(
            AssertionError, match="constraint activation deadline exceeded"
        ):
            wait_for_constraint_activation(Cluster(), session, "parent", timeout_s=6)
        assert clock.now == 6
    assert session.calls == 2


@pytest.mark.parametrize(
    "status,state", [(200, "invalid"), (401, "validating"), (500, "validating")]
)
def test_constraint_activation_wait_preserves_terminal_failure(status, state):
    class Cluster:
        data_api_urls = ["http://owner"]

        def assert_processes_alive(self):
            pass

    class Session:
        def get(self, url, *, timeout):
            response = requests.Response()
            response.status_code = status
            response._content = json.dumps({"state": state}).encode()
            return response

    with pytest.raises(AssertionError):
        wait_for_constraint_activation(Cluster(), Session(), "parent")


def test_constraint_activation_wait_preserves_process_failure():
    class Cluster:
        def assert_processes_alive(self):
            raise AssertionError("owner exited")

    with pytest.raises(AssertionError, match="owner exited"):
        wait_for_constraint_activation(Cluster(), None, "parent")


def parse_owner_control(body, path):
    """Inspect control objects and the batch codec's explicit version envelopes."""
    try:
        control = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return {}
    if path.endswith("/quepaxa/online-merge-write"):
        if not isinstance(control, dict) or not isinstance(
            control.get("batch_json"), str
        ):
            return {}
        try:
            control = json.loads(control["batch_json"])
        except ValueError:
            return {}
    # Exact BEGIN and PREPARE carry the serialized private batch as a
    # string. Decode only that envelope, leaving arbitrary strings opaque.
    if (
        path.endswith("/batch-routed-v1")
        and isinstance(control, list)
        and len(control) == 2
        and control[0] == "exact-prepare-batch-v1"
        and isinstance(control[1], str)
    ):
        try:
            control = json.loads(control[1])
        except ValueError:
            return {}
    # Keep only the identity of a producer-labelled PREPARE. The producer
    # envelope can enclose one versioned intent, including row semantics.
    if (
        path.endswith("/txn-prepare")
        and isinstance(control, list)
        and len(control) == 3
        and control[0] == "producer-prepare-v1"
        and control[1] in ("ordinary", "legacy_cdc")
    ):
        payload = control[2]
        if (
            isinstance(payload, list)
            and len(payload) == 2
            and payload[0]
            in (
                "dag-prepare-v1",
                "prepared-enrichments-prepare-v1",
                "range-prepare-v1",
                "row-policy-prepare-v1",
                "row-policy-prepare-v2",
                "row-semantics-prepare-v1",
                "row-semantics-prepare-v2",
            )
        ):
            payload = payload[1]
        if (
            not isinstance(payload, dict)
            or payload.get("source_producer") != control[1]
            or not isinstance(payload.get("txn_id"), str)
        ):
            return {}
        control = {"txn_id": payload["txn_id"]}
    # Ordinary writes tag the begin request with the transaction producer.
    # The fault needs this coordinator's accepted decision before it can
    # intercept a participant's reply for the same transaction.
    if (
        path.endswith("/txn-begin")
        and isinstance(control, list)
        and len(control) == 3
        and control[0] == "producer-begin-v1"
        and control[1] in ("ordinary", "legacy_cdc")
        and isinstance(control[2], dict)
    ):
        control = control[2]
    if (
        isinstance(control, list)
        and len(control) == 2
        and isinstance(control[0], str)
        and isinstance(control[1], dict)
    ):
        tag, payload = control
        if tag in (
            "row-semantics-batch-v1",
            "row-semantics-batch-v2",
            "row-semantics-batch-v3",
            "row-semantics-batch-v4",
            "document-revisions-batch-v1",
            "prepared-enrichments-batch-v1",
        ):
            control = payload
    if not isinstance(control, dict):
        return {}
    control["_fault_path"] = path
    return control


_INITIAL_FK_BARRIERS = {
    "initial_fk_child_receipt": "child_provisioned",
    "initial_fk_parent_receipt": "parent_staged",
    "initial_fk_activated": "parent_acknowledged",
    "initial_fk_released": "publish_child",
}


class ResolutionEvidence:
    """Correlate owner attempts without logging request data or raw replies."""

    def __init__(self):
        self.lock = threading.Lock()
        self.start = time.monotonic()
        # A burst of status probes must not evict the resolution they follow.
        self.writes = deque(maxlen=32)
        self.probes = deque(maxlen=32)
        self.labels = {}

    def alias(self, kind, value):
        # Correlate a participant read with the write without printing IDs.
        if isinstance(value, list) and len(value) == 32:
            try:
                value = bytes(value).decode("ascii")
            except (ValueError, TypeError, OverflowError):
                return None
        if not isinstance(value, str) or not 0 < len(value) <= 32:
            return None
        key = (kind, value)
        if len(self.labels) < 128:
            self.labels.setdefault(key, len(self.labels) + 1)
        return self.labels.get(key)

    def begin(self, index, path, headers, body):
        parts = path.partition("?")[0].split("/")
        op = parts[-1]
        if (
            len(parts) != 8
            or parts[:4] != ["", "internal", "v1", "groups"]
            or op
            not in (
                "txn-begin",
                "txn-prepare",
                "txn-resolve",
                "txn-status",
                "txn-acknowledge",
                "txn-acknowledge-many",
                "batch-routed-v1",
            )
        ):
            return None
        txn = body.get("_transaction") or body
        event = {"owner": index, "op": op, "transport": "at_gate"}
        if op == "txn-status":
            version = headers.get("X-Antfly-Statement-Participant")
            event["probe"] = {
                None: "decision",
                "1": "participant",
                "clock-1": "clock",
                "handoff-1": "handoff",
            }.get(version, "unknown")
            if event["probe"] == "handoff":
                txn = body.get("coordinator", {})
        if not isinstance(txn, dict):
            txn = {}
        if op == "batch-routed-v1":
            phase = txn.get("phase")
            if phase in ("begin", "begin_ordinary_v1", "begin_legacy_v1"):
                event["phase"] = "begin"
            elif phase in ("prepare", "prepare_ordinary_v1", "prepare_legacy_v1"):
                event["phase"] = "prepare"
            elif phase in ("resolve", "acknowledge", "acknowledge_many"):
                event["phase"] = phase
        if txn.get("status") in ("committed", "aborted"):
            event["requested"] = txn["status"]
        sync = txn.get("sync_level", body.get("sync_level"))
        if sync in ("propose", "write", "full_text", "enrichments", "full_index"):
            event["sync"] = sync
        for header in (
            "X-Antfly-Txn-Status-Remaining-Ms",
            "X-Antfly-Txn-Pre-Decision-Remaining-Ms",
            "X-Antfly-Raft-Batch-Remaining-Ms",
            "x-antfly-timeout-ms",
        ):
            budget = headers.get(header, "")
            if 0 < len(budget) <= 7 and budget.isascii() and budget.isdecimal():
                event["budget_ms"] = int(budget)
                break
        with self.lock:
            event["group"] = self.alias("group", parts[4])
            event["txn"] = self.alias(
                "txn", txn.get("txn_id", txn.get("participant_id_hex"))
            )
            event["at_ms"] = round((time.monotonic() - self.start) * 1000)
            queue = (
                self.probes
                if event.get("probe") in ("decision", "participant", "clock")
                else self.writes
            )
            queue.append(event)
        return event

    @staticmethod
    def owner_fields(event, response):
        code = response.status_code
        fields = {
            "owner_http": code,
            "owner_ms": round(response.elapsed.total_seconds() * 1000),
        }
        content = response.content or b""
        if response.headers.get("X-Antfly-Catalog-Route-Fence-Ack") == "1":
            fields["fence_ack"] = True
        # HTTP status alone cannot prove which side of proposal a failure
        # happened on. A successful resolve is also not a status observation.
        outcome = response.headers.get("X-Antfly-Raft-Batch-Outcome")
        if (
            response.headers.get("X-Antfly-Txn-Pre-Decision-Outcome")
            == "not-proposed-v1"
        ):
            fields["pre_decision"] = "not_proposed"
        if outcome in (
            "not-proposed-v1",
            "unknown-v1",
            "committed-visibility-pending-v1",
            "committed-repair-required-v1",
        ):
            fields["outcome"] = outcome
        if code != 200 and len(content) < 128:
            cause = {
                (409, b"decision not proposed"): "decision_not_proposed",
                (202, b"committed_visibility_pending"): "visibility_pending",
                (202, b"committed_repair_required"): "repair_required",
                (500, b"internal server error"): "internal",
                (503, b"statement participant busy"): "participant_busy",
                (503, b"statement participant unavailable"): "participant_unavailable",
                (503, b"decision delivery unavailable"): "delivery_unavailable",
                (503, b"storage read temporarily unavailable"): "storage_busy",
                (503, b"group leader unavailable"): "leader_unavailable",
                (
                    503,
                    b"routed raft batch admission unavailable",
                ): "admission_unavailable",
                (504, b"request deadline exceeded"): "deadline",
                (504, b"transaction outcome unknown"): "outcome_unknown",
            }.get((code, content))
            if cause:
                fields["cause"] = cause
        elif (
            code == 200
            and event.get("probe") in ("decision", "participant")
            and len(content) <= 4096
        ):
            try:
                data = json.loads(content)
            except (ValueError, RecursionError):
                data = None
            if isinstance(data, dict):
                if event["probe"] == "decision":
                    if data.get("status") in ("pending", "committed", "aborted"):
                        fields["observed"] = data["status"]
                else:
                    # StatementParticipantResponse carries the numeric ABI phase.
                    phases = ("absent", "begun", "prepared", "committed", "aborted")
                    phase = data.get("phase")
                    if type(phase) is int and 0 <= phase < len(phases):
                        fields["observed"] = phases[phase]
                        ordinal = data.get("ordinal")
                        if phase and type(ordinal) is int and 0 <= ordinal < 64:
                            fields["role"] = (
                                "coordinator" if ordinal == 0 else "participant"
                            )
                        for flag in ("certified", "retired"):
                            if data.get(flag) in (0, 1):
                                fields[flag] = bool(data[flag])
        return fields

    def mark(self, event, transport, response=None, **fields):
        if event is None:
            return
        if response is not None:
            fields.update(self.owner_fields(event, response))
        with self.lock:
            elapsed = round((time.monotonic() - self.start) * 1000) - event["at_ms"]
            event.update(transport=transport, elapsed_ms=elapsed, **fields)

    def snapshot(self):
        with self.lock:
            now = round((time.monotonic() - self.start) * 1000)
            events = [row.copy() for row in (*self.writes, *self.probes)]
            for event in events:
                if event["transport"] in ("at_gate", "forwarding"):
                    event["pending_ms"] = now - event["at_ms"]
            return sorted(events, key=lambda row: row["at_ms"])


class OwnerLinkFault:
    def __init__(self, window):
        self.window = window
        self.index_routes = ()
        self.index_validation = None
        self.index_budget = None
        self.lock = threading.Lock()
        self.healed = False
        self.data_procs_after_heal = ()
        self.hits = set()
        self.raft_cut = threading.Event()
        self.raft_seen = threading.Event()
        self.drop_next_reply = False
        self.reply_dropped = threading.Event()
        self.blocked_merge_writes = {}
        self.held_dag_group = None
        self.dag_resolution_blocked = threading.Event()
        self.dag_evidence_group = None
        self.dag_vote_group = None
        self.dag_vote_replies = []
        self.dag_evidence_attempts = deque(maxlen=2)
        self.dag_evidence_replies = deque(maxlen=8)
        self.accepted_request = None
        self.pause_after_accept = False
        self.allow_begin_copy = False
        self.require_durable_decision = False
        self.lose_first_committed_reply = False
        self.reject_first_completion = False
        self.rejected_completion = None
        self.transaction_coordinators = {}
        self.committed_decisions = set()
        self.interrupt_restore_follower = False
        self.restore_decisions = {}
        self.interrupted_follower = None
        self.redelivered_follower = threading.Event()
        self.transaction_observations = []
        self.resolution_evidence = (
            ResolutionEvidence() if window == "transaction_resolve" else None
        )
        # Diagnostic only: retain bounded failures after fault healing too.
        # Never change matching, forwarding, or decision tracking below.
        self.failed_owner_responses = deque(maxlen=128)
        self.owner_progress = deque(maxlen=32)
        self.merge_progress = deque(maxlen=32)
        self.merge_admission_facts = deque(maxlen=32)
        self.owner_timings = {}
        self.status_delay_s = 0.0
        self.initial_fk_lagging_voter = None
        self.initial_fk_hold_retirement = False
        self.initial_fk_peer_blocked = threading.Event()

    def hold_initial_fk_voter(self, group, node):
        with self.lock:
            self.initial_fk_lagging_voter = (group, node)
            self.initial_fk_hold_retirement = True

    def resume_initial_fk_retirement(self):
        with self.lock:
            self.initial_fk_hold_retirement = False

    def block_peer(self, path, body):
        with self.lock:
            lagging = self.initial_fk_lagging_voter
        if lagging is None or path != "/quepaxa/v1/peer":
            return False
        # QPN1 carries kind, source, destination and group in its header.
        # Let this voter advertise its decoder but never learn application
        # state during the cancellation. Paths for other shards stay live.
        if len(body) < 29 or body[:4] != b"QPN1" or body[4] == 19:
            return False
        group, node = lagging
        blocked = int.from_bytes(body[21:29], "little") == group and node in (
            int.from_bytes(body[5:13], "little"),
            int.from_bytes(body[13:21], "little"),
        )
        if blocked:
            self.initial_fk_peer_blocked.set()
        return blocked

    def drop_first_vote_reply(self, index, control, receipt):
        # The status response binds the participant, route and sealed owner.
        # Drop only the first successful observation, never the PREPARE.
        path = control.get("_fault_path", "")
        if not path.endswith("/txn-status") or not control.get("external_owner"):
            return False
        with self.lock:
            if (
                self.dag_vote_group is None
                or f"/groups/{self.dag_vote_group}/" not in path
            ):
                return False
            if len(self.dag_vote_replies) == 2:
                return False
            self.dag_vote_replies.append((index, receipt))
            return len(self.dag_vote_replies) == 1

    def matches_dag_evidence_read(self, control):
        path = control.get("_fault_path", "")
        return (
            self.dag_evidence_group is not None
            and f"/groups/{self.dag_evidence_group}/" in path
            and path.endswith("/document-read")
            and "dag_bound_domains" in control.get("query", "")
        )

    def intercept_dag_evidence(self, index, control, headers):
        with self.lock:
            if not self.matches_dag_evidence_read(control):
                return None
            if not self.dag_evidence_attempts:
                self.dag_evidence_attempts.append(index)
            failed = self.dag_evidence_attempts[0]
            if index != failed and len(self.dag_evidence_attempts) == 1:
                self.dag_evidence_attempts.append(index)
            return "disconnect" if index == failed else None

    @staticmethod
    def transaction_identity(body):
        path = body.get("_fault_path", "")
        parts = path.split("/")
        transaction = body.get("_transaction", body)
        txn_id = transaction.get("txn_id")
        if txn_id is None or "groups" not in parts:
            return None
        return json.dumps(txn_id, sort_keys=True), parts[parts.index("groups") + 1]

    def observe_request(self, body):
        with self.lock:
            if self.healed or not self.require_durable_decision:
                return
            identity = self.transaction_identity(body)
            if identity and body.get("_fault_path", "").endswith("/txn-begin"):
                self.transaction_coordinators.setdefault(*identity)

    @staticmethod
    def restore_resolution(body):
        if (
            not body.get("_fault_path", "").endswith("/txn-resolve")
            or body.get("status") != "committed"
            or not body.get("restore_staging_plan_id")
            or not body.get("restore_staging_scope")
        ):
            return None
        identity = OwnerLinkFault.transaction_identity(body)
        if identity is None:
            return None
        txn, group = identity
        return (
            (body["restore_staging_plan_id"], txn, body.get("commit_version")),
            group,
            json.dumps(body["restore_staging_scope"], sort_keys=True),
        )

    def interrupt_follower(self, body):
        if not self.interrupt_restore_follower:
            return False
        resolution = self.restore_resolution(body)
        if resolution is None:
            return False
        decision, group, _ = resolution
        with self.lock:
            coordinator = self.restore_decisions.get(decision)
            if coordinator is None or coordinator == group or self.interrupted_follower:
                return False
            self.interrupted_follower = resolution
            return True

    def observe_response(self, index, body, response):
        with self.lock:
            if self.interrupt_restore_follower and 200 <= response.status_code < 300:
                resolution = self.restore_resolution(body)
                if resolution is not None:
                    decision, group, _ = resolution
                    self.restore_decisions.setdefault(decision, group)
                    if resolution == self.interrupted_follower:
                        self.redelivered_follower.set()
            if self.matches_dag_evidence_read(body):
                self.dag_evidence_replies.append((index, response.status_code))
            path = body.get("_fault_path", "")
            if "/internal/" in path and hasattr(response, "elapsed"):
                operation = body.get("operation", {})
                label = path.partition("?")[0].rsplit("/", 1)[-1]
                if label == "restore-owner":
                    label += ":" + str(body.get("action"))
                elif label == "retained-read":
                    # Distinguish exported fences from owner-local pins
                    # without logging tokens, user queries or arbitrary labels.
                    if operation in (
                        "admit",
                        "capture",
                        "ranked_prepare",
                        "ranked_fence",
                        "ranked_pin",
                        "validate",
                        "ranked_validate",
                        "ranked_temporal",
                        "ranked_search",
                        "close",
                    ):
                        label += ":" + operation
                        if operation == "ranked_pin" and not body.get("ranked_capture"):
                            label += ":local"
                    else:
                        label += ":other"
                elif label == "online-merge-io":
                    label += ":" + next(iter(operation), "unknown")
                label = label[:128]
                if label not in self.owner_timings and len(self.owner_timings) >= 32:
                    label = "other"
                elapsed = response.elapsed.total_seconds()
                count, total, maximum = self.owner_timings.get(label, (0, 0.0, 0.0))
                self.owner_timings[label] = (
                    count + 1,
                    total + elapsed,
                    max(maximum, elapsed),
                )
            if response.status_code == 200 and path.endswith("/restore-owner"):
                try:
                    value = response.json()
                    rewrite = value.get("rewrite") or {}
                    self.owner_progress.append(
                        (
                            index,
                            body.get("action"),
                            path,
                            {
                                "phase": value.get("phase"),
                                "rows": value.get("rows"),
                                "source_next_offset": value.get("source_next_offset"),
                                "snapshot_complete": rewrite.get("snapshot_complete"),
                                "sequence": rewrite.get("sequence"),
                                "final_cut": rewrite.get("final_cut") is not None,
                            },
                        )
                    )
                except ValueError:
                    pass
            operation = body.get("operation")
            if (
                response.status_code == 200
                and path.endswith("/online-merge-io")
                and isinstance(operation, dict)
                and "admission" in operation
            ):
                try:
                    value = response.json()
                    artifact = value.get("artifact_catalog") or {}
                    self.merge_admission_facts.append(
                        (
                            index,
                            operation["admission"],
                            value.get("eligible"),
                            value.get("integrity") is not None,
                            artifact.get("epoch"),
                            artifact.get("effect_protocol"),
                            artifact.get("semantic_digest"),
                            value.get("dag_enrollment") is not None,
                        )
                    )
                except ValueError:
                    pass
            if (
                response.status_code == 200
                and path.endswith("/online-merge-io")
                and isinstance(operation, dict)
                and "status" in operation
            ):
                try:
                    value = response.json()
                    progress = value.get("progress") or {}
                    scope = value.get("scope") or {}
                    self.merge_progress.append(
                        (
                            index,
                            operation["status"],
                            {
                                "observed_at": round(time.monotonic(), 3),
                                "phase": progress.get("phase"),
                                "snapshot_phase": progress.get("snapshot_phase"),
                                "group": (scope.get("fence") or {}).get(
                                    "owner_group_id"
                                ),
                                "sequence": progress.get("sequence"),
                                "drained": value.get("drained"),
                                "fenced": value.get("fence") is not None
                                and value.get("fence") == scope.get("fence"),
                                "acknowledged": progress.get("acknowledged"),
                                "retained_head": value.get("retained_head"),
                                "tail_sequence": progress.get("tail_sequence"),
                            },
                        )
                    )
                except ValueError:
                    pass
            # ResolutionEvidence replaces raw failure paths and bodies in
            # participant-loss tests, including during the pre-fault seed.
            if (
                self.resolution_evidence is None
                and response.status_code >= 400
                and path.endswith(
                    (
                        "/restore-owner",
                        "/txn-prepare",
                        "/txn-resolve",
                        "/batch-routed-v1",
                        "/online-merge-io",
                        "/quepaxa/online-merge-write",
                    )
                )
            ):
                detail = response.text[:256]
                if path.endswith("/quepaxa/online-merge-write"):
                    artifact_catalog = body.get("_artifact_catalog")
                    if isinstance(artifact_catalog, dict):
                        previous = artifact_catalog.get("previous") or {}
                        binding = artifact_catalog.get("binding") or {}
                        detail += (
                            f" (artifact epoch {previous.get('epoch')}"
                            f" -> {binding.get('epoch')})"
                        )
                self.failed_owner_responses.append(
                    (index, path, response.status_code, detail)
                )
            if self.window == "completion_commit_reply":
                txn = body.get("_transaction", {})
                if txn and len(self.transaction_observations) < 32:
                    self.transaction_observations.append(
                        (
                            index,
                            path,
                            txn.get("phase"),
                            response.status_code,
                            response.text[:256],
                            txn.get("txn_id"),
                        )
                    )
                return
            if self.healed or not self.require_durable_decision:
                return
            identity = self.transaction_identity(body)
            if identity is None:
                return
            txn_id, group = identity
            path = body.get("_fault_path", "")
            if len(self.transaction_observations) < 32:
                if self.resolution_evidence is None:
                    self.transaction_observations.append(
                        (index, path, response.status_code, response.text[:256])
                    )
                else:
                    self.transaction_observations.append((index, response.status_code))
            if (
                path.endswith("/txn-resolve")
                and body.get("status") == "committed"
                and self.transaction_coordinators.get(txn_id) == group
                and 200 <= response.status_code < 300
            ):
                self.committed_decisions.add(txn_id)

    def hold_index_claims(self, groups, physical):
        assert self.window == "index_source"
        with self.lock:
            self.index_routes = tuple(
                f"/internal/v1/groups/{g}/tables/{quote(physical, safe='')}/relational-index-claims"
                for g in groups
            )

    def advance_to_validation(self, table_id, physical, group, publication):
        # Atomically resume claim delivery while withholding the worker's
        # validation only for one owner of this exact pending publication.
        path = f"/internal/v1/groups/{group}/tables/{quote(physical, safe='')}/relational-index-control"
        with self.lock:
            assert self.index_routes and not self.healed
            self.index_routes = ()
            self.hits.clear()
            self.index_validation = (path, table_id, group, publication)

    def index_control(self, path, body):
        # Never decode claims, source batches or unrelated requests. The
        # validation envelope has a hard 4 KiB control-protocol bound.
        with self.lock:
            expected = self.index_validation
            if self.healed or expected is None or path != expected[0]:
                return {"_fault_path": path}
        if len(body) > 4096:
            return {}
        try:
            request = json.loads(body)
            if request["operation"] != "validate":
                return {}
            plan = request["id"]
            if not isinstance(plan, (str, list)):
                return {}
            raw = plan.encode() if isinstance(plan, str) else bytes(plan)
            scope = (path, request["table_id"], request["group_id"], raw)
            if scope != expected:
                return {}
            return {"_index_validation": scope, "_budget": request["build_budget"]}
        except (TypeError, KeyError, ValueError):
            return {}

    def validation_budget(self):
        with self.lock:
            return self.index_budget

    def matches(self, body):
        if self.window == "index_source":
            if self.index_validation is not None:
                return body.get("_index_validation") == self.index_validation
            return body.get("_fault_path") in self.index_routes
        if self.window == "identified_graph_admission":
            if not body.get("_fault_path", "").endswith("/system-catalog"):
                return False
            operation = body.get("sql_prepared_mutate", {}).get("operation", {})
            identity = operation.get("admit", {}).get("identity", {})
            return (
                identity.get("kind") == "graph_commit"
                and identity.get("graph_request") is not None
            )
        if self.window == "truncate_parent_activation":
            return body.get("_fault_path", "").endswith(
                "/restore-parent-activation"
            ) and not body.get("acknowledge", False)
        if self.window in _INITIAL_FK_BARRIERS:
            action = _INITIAL_FK_BARRIERS[self.window]
            return (
                body.get("_fault_path", "").endswith("/system-catalog")
                and body.get("fk_initial_create_mutate", {}).get("action") == action
            )
        if self.window == "initial_fk_child_provision":
            page = body.get("fk_initial_retirement_signed_page", {})
            if (
                self.initial_fk_hold_retirement
                and self.initial_fk_lagging_voter is not None
                and page.get("identity", {}).get("node_id")
                == self.initial_fk_lagging_voter[1]
            ):
                return True
            return (
                body.get("_fault_path", "").endswith("/system-catalog")
                and body.get("fk_initial_child_decision", {}).get("action")
                == "provision"
            )
        if self.window == "dag_source_seal_reply":
            txn = body.get("_transaction", {})
            return (
                body.get("_fault_path", "").endswith("/batch-routed-v1")
                and txn.get("phase") == "external_prepare_dag_seal_v1"
                and txn.get("txn_id") is not None
            )
        if self.window == "dag_source_cleanup_reply":
            txn = body.get("_transaction", {})
            # Lose only the externally owned participant cleanup reply.
            # A generated producer's receipt release is a separate boundary.
            return (
                body.get("_fault_path", "").endswith("/batch-routed-v1")
                and txn.get("phase") == "external_acknowledge_many_v1"
                and bool(txn.get("txn_id"))
                and bool(txn.get("external_decision_owner"))
                and bool(txn.get("participants"))
            )
        if self.window in ("completion_commit_reply", "dag_source_commit_reply"):
            txn = body.get("_transaction", {})
            phase = (
                "external_resolve_dag_v1"
                if self.window == "dag_source_commit_reply"
                else "resolve_completion_v1"
            )
            return (
                body.get("_fault_path", "").endswith("/batch-routed-v1")
                and txn.get("phase") == phase
                and txn.get("status") == "committed"
                and txn.get("txn_id") is not None
            )
        if self.window.startswith("transaction_"):
            transaction = body.get("_transaction", {})
            phase = self.window.removeprefix("transaction_")
            if (
                phase == "resolve"
                and transaction.get("status", body.get("status")) != "committed"
            ):
                return False
            if phase == "resolve" and self.require_durable_decision:
                identity = self.transaction_identity(body)
                if identity is None:
                    return False
                txn_id, group = identity
                if (
                    txn_id not in self.committed_decisions
                    or self.transaction_coordinators.get(txn_id) == group
                ):
                    return False
            return transaction.get("phase") == phase or body.get(
                "_fault_path", ""
            ).endswith(f"/txn-{phase}")
        operation = body.get("operation", {})
        if self.window == "accept":
            return (
                body.get("_merge_checkpoint", {}).get("kind") == "page_v4_accept"
                and body.get("_artifact_catalog") is not None
            )
        if self.window in ("publication", "snapshot"):
            return self.window in operation
        if self.window == "finalize":
            return operation.get("checkpoint", {}).get("kind") == "finalize"
        return "release" in body.get("_online_source", {})

    def block(self, index, body):
        with self.lock:
            if self.held_dag_group is not None and self.matches(body):
                identity = self.transaction_identity(body)
                if identity is not None and identity[1] == self.held_dag_group:
                    self.dag_resolution_blocked.set()
                    return True
            if (
                self.pause_after_accept
                and self.allow_begin_copy
                and (
                    body.get("operation", {}).get("checkpoint", {}).get("kind")
                    == "begin_copy"
                    or body.get("_merge_checkpoint", {}).get("kind")
                    == "page_v4_begin_copy"
                )
            ):
                return False
            if self.pause_after_accept and (
                (body.get("operation") and "status" not in body["operation"])
                or "_merge_checkpoint" in body
                or "_online_source" in body
            ):
                self.hits.add(index)
                return True
            if self.lose_first_committed_reply:
                return False
            if self.healed or not self.matches(body):
                return False
            if self.window == "index_source" and self.index_validation is not None:
                self.index_budget = body["_budget"]
            self.hits.add(index)
            return True

    def observed(self):
        with self.lock:
            return set(self.hits)

    def reject_before_proposal(self, index, body, *, method, path):
        with self.lock:
            # The advertised proxy outlives a stopped voter. Refuse a new
            # routed batch before dispatch, even for opaque batch envelopes.
            # Never use process state to classify a failed upstream send.
            if (
                method == "POST"
                and path.startswith("/internal/v1/groups/")
                and path.endswith("/batch-routed-v1")
                and index < len(self.data_procs_after_heal)
                and self.data_procs_after_heal[index].poll() is not None
            ):
                return True
            if (
                not self.reject_first_completion
                or self.rejected_completion is not None
                or self.window != "completion_commit_reply"
                or not self.matches(body)
            ):
                return False
            self.rejected_completion = (index, body.copy())
            return True

    def failed_responses(self):
        with self.lock:
            return list(self.failed_owner_responses)

    def clear_observed(self):
        with self.lock:
            self.hits.clear()
            self.blocked_merge_writes.clear()

    def blocked_merge_write(self, indexes=None):
        with self.lock:
            return next(
                (
                    request
                    for index, request in self.blocked_merge_writes.items()
                    if indexes is None or index in indexes
                ),
                None,
            )

    def heal(self, *, data_procs=()):
        with self.lock:
            # Keep the live slots. Restart replaces each process in place.
            self.data_procs_after_heal = data_procs
            self.healed = True
            self.pause_after_accept = False

    def drop_reply(self, index, body):
        with self.lock:
            if not self.drop_next_reply or not self.matches(body):
                return False
            self.drop_next_reply = False
            if self.window in (
                "accept",
                "completion_commit_reply",
                "dag_source_commit_reply",
                "dag_source_cleanup_reply",
                "dag_source_seal_reply",
            ):
                self.accepted_request = (index, body.copy())
            if self.window == "accept":
                self.pause_after_accept = True
            self.hits.add(index)
            self.reply_dropped.set()
            return True

    def heal_with_lost_reply(self):
        with self.lock:
            self.drop_next_reply = True
            self.healed = True


@pytest.mark.parametrize(
    "body",
    [
        b'[{"operation":{"snapshot":{}}}]',
        b'["unknown-v1",{"operation":{"snapshot":{}}}]',
        b'"batch"',
        b"null",
        b"7",
        b"\xff",
    ],
)
def test_owner_link_fault_ignores_opaque_batch_roots(body):
    fault = OwnerLinkFault("snapshot")
    control = parse_owner_control(body, "/internal/groups/7/batch-routed-v1")
    fault.observe_request(control)
    assert not fault.block(0, control)
    assert not fault.observed()
    # Actual object control traffic still reaches the exact armed fault.
    snapshot = parse_owner_control(
        b'{"operation":{"snapshot":{}}}', "/internal/groups/7/online-merge-io"
    )
    assert fault.block(0, snapshot)
    assert fault.observed() == {0}


@pytest.mark.parametrize(
    "marker", ["row-semantics-batch-v1", "document-revisions-batch-v1"]
)
@pytest.mark.parametrize(
    "window,payload",
    [
        ("release", {"_online_source": {"release": {}}}),
        (
            "accept",
            {"_merge_checkpoint": {"kind": "page_v4_accept"}, "_artifact_catalog": {}},
        ),
    ],
)
def test_owner_link_fault_matches_versioned_control_batches(marker, window, payload):
    fault = OwnerLinkFault(window)
    body = json.dumps([marker, payload]).encode()
    control = parse_owner_control(body, "/internal/groups/7/batch-routed-v1")
    assert fault.block(0, control)
    assert fault.observed() == {0}


def test_owner_link_fault_tracks_exact_prepare_without_losing_its_reply():
    fault = OwnerLinkFault("completion_commit_reply")
    fault.heal_with_lost_reply()
    path = "/internal/v1/groups/7/tables/rows/batch-routed-v1"
    payload = {
        "_transaction": {"phase": "prepare_ordinary_completion_v1", "txn_id": "example"}
    }
    wire = json.dumps(["exact-prepare-batch-v1", json.dumps(payload)]).encode()
    control = parse_owner_control(wire, path)
    assert control["_transaction"] == payload["_transaction"]
    assert not fault.drop_reply(0, control)
    assert parse_owner_control(b'["exact-prepare-batch-v1","bad"]', path) == {}
    assert parse_owner_control(json.dumps(payload).encode(), path) == control
    payload["_transaction"].update(phase="resolve_completion_v1", status="committed")
    decision = parse_owner_control(json.dumps(payload).encode(), path)
    assert fault.drop_reply(0, decision)
    assert not fault.drop_reply(0, decision)


def test_owner_link_fault_interrupts_only_a_committed_restore_follower():
    fault = OwnerLinkFault("publication")
    fault.interrupt_restore_follower = True

    def resolve(group, version=1):
        return {
            "_fault_path": f"/internal/v1/groups/{group}/tables/docs/txn-resolve",
            "txn_id": "txn",
            "status": "committed",
            "commit_version": version,
            "restore_staging_plan_id": "plan",
            "restore_staging_scope": [group],
        }

    accepted = requests.Response()
    accepted.status_code = 200
    assert not fault.interrupt_follower(resolve(2))
    fault.observe_response(0, resolve(1), accepted)
    assert not fault.interrupt_follower(resolve(1))
    assert not fault.interrupt_follower(resolve(2, 3))
    assert fault.interrupt_follower(resolve(2))
    assert not fault.interrupt_follower(resolve(2))
    fault.observe_response(0, resolve(2, 3), accepted)
    assert not fault.redelivered_follower.is_set()
    fault.observe_response(0, resolve(2), accepted)
    assert fault.redelivered_follower.is_set()


def test_owner_link_fault_drops_only_one_sealed_vote_observation():
    fault = OwnerLinkFault("dag_source_commit_reply")
    read = {"_fault_path": "/internal/v1/groups/71/tables/t/txn-status"}
    sealed = {**read, "external_owner": {"operation": 2}}
    assert not fault.drop_first_vote_reply(1, sealed, b"vote")
    fault.dag_vote_group = 71
    assert not fault.drop_first_vote_reply(1, read, b"other")
    for alt in ("70/tables/t/txn-status", "71/tables/t/txn-prepare"):
        other = {**sealed, "_fault_path": "/internal/v1/groups/" + alt}
        assert not fault.drop_first_vote_reply(1, other, b"other")
    assert fault.drop_first_vote_reply(1, sealed, b"vote")
    assert not fault.drop_first_vote_reply(2, sealed, b"vote")
    assert not fault.drop_first_vote_reply(0, sealed, b"again")
    assert fault.dag_vote_replies == [(1, b"vote"), (2, b"vote")]


def test_owner_link_fault_targets_only_external_participant_cleanup():
    fault = OwnerLinkFault("dag_source_cleanup_reply")
    fault.heal_with_lost_reply()
    path = "/internal/v1/groups/7/tables/a/batch-routed-v1"
    ack = dict(
        phase="external_acknowledge_many_v1",
        txn_id="a" * 32,
        external_decision_owner={"operation_id": "a" * 32},
        participants=["self"],
    )

    def control(route=path, **overrides):
        return parse_owner_control(
            json.dumps({"_transaction": dict(ack, **overrides)}), route
        )

    for phase in (
        "acknowledge_many",
        "external_resolve_dag_v1",
        "external_release_dag_receipts_v1",
    ):
        assert not fault.drop_reply(0, control(phase=phase))
    for field in ("external_decision_owner", "txn_id", "participants"):
        assert not fault.drop_reply(0, control(**{field: None}))
    assert not fault.drop_reply(0, control("/public/batch"))
    assert fault.drop_reply(0, control())
    assert fault.accepted_request[1]["_transaction"] == ack
    assert not fault.drop_reply(0, control())


def test_owner_link_fault_targets_committed_dag_source_resolution():
    fault = OwnerLinkFault("dag_source_commit_reply")
    body = {
        "_transaction": {
            "phase": "external_resolve_dag_v1",
            "txn_id": "a" * 32,
            "status": "committed",
        }
    }
    narrow = parse_owner_control(
        json.dumps(body), "/internal/v1/groups/7/tables/a/batch-routed-v1"
    )
    wide = parse_owner_control(
        json.dumps(body), "/internal/v1/groups/8/tables/b/batch-routed-v1"
    )

    fault.heal()
    fault.held_dag_group = "8"
    assert not fault.block(0, narrow)
    assert fault.block(1, wide)
    assert fault.dag_resolution_blocked.is_set()

    fault.held_dag_group = None
    fault.heal_with_lost_reply()
    assert not fault.block(1, wide)
    assert fault.drop_reply(1, wide)
    assert fault.reply_dropped.is_set()
    assert not fault.drop_reply(0, narrow)


def test_owner_link_resolution_evidence_separates_transport_from_owner_outcome():
    fault = OwnerLinkFault("transaction_resolve")
    fault.heal()
    trace = fault.resolution_evidence
    path = "/internal/v1/groups/73/tables/private/txn-resolve"
    body = {
        "_fault_path": path,
        "txn_id": "a" * 32,
        "status": "committed",
        "sync_level": "full_index",
    }
    response = requests.Response()
    response.status_code = 500
    response._content = b"private owner exception"
    fault.observe_response(1, body, response)
    event = trace.begin(1, path + "?private=1", {"x-antfly-timeout-ms": "5000"}, body)
    assert event["budget_ms"] == 5000 and "pending_ms" in trace.snapshot()[0]
    trace.mark(event, "owner_response", response)
    trace.mark(event, "connection_lost")
    assert event["owner_http"] == 500 and event["transport"] == "connection_lost"
    assert event["requested"] == "committed" and event["sync"] == "full_index"
    assert not {"outcome", "observed", "pre_decision"} & event.keys()
    assert not fault.failed_responses()

    prepare = trace.begin(1, path.replace("txn-resolve", "txn-prepare"), {}, {})
    response.status_code = 504
    response.headers["X-Antfly-Txn-Pre-Decision-Outcome"] = "not-proposed-v1"
    trace.mark(prepare, "reply_sent", response)
    assert prepare["pre_decision"] == "not_proposed"
    response.headers.clear()
    blocked = trace.begin(1, path, {}, body)
    trace.mark(blocked, "blocked_before_send", proxy_http=503)
    assert "owner_http" not in blocked
    pending = trace.begin(1, path, {}, body)
    response.status_code = 202
    response._content = b"committed_visibility_pending"
    trace.mark(pending, "owner_response", response)
    trace.mark(pending, "reply_dropped")
    assert pending["cause"] == "visibility_pending" and pending["owner_http"] == 202

    batch = trace.begin(
        1,
        path.replace("txn-resolve", "batch-routed-v1"),
        {},
        {"_transaction": dict(body, phase="resolve")},
    )
    response.status_code = 503
    response._content = b"routed raft batch admission unavailable"
    response.headers["X-Antfly-Raft-Batch-Outcome"] = "not-proposed-v1"
    trace.mark(batch, "reply_sent", response)
    assert batch["outcome"] == "not-proposed-v1" and batch["phase"] == "resolve"
    assert batch["cause"] == "admission_unavailable"
    assert "private" not in repr(trace.snapshot())
    assert body["txn_id"] not in repr(trace.snapshot())


def test_owner_link_resolution_evidence_correlates_producer_prepare():
    trace = ResolutionEvidence()
    path = "/internal/v1/groups/73/tables/private/txn-prepare"
    txn = "a" * 32
    payload = {"txn_id": txn, "source_producer": "ordinary", "writes": ["private"]}
    begin = trace.begin(0, path.replace("prepare", "begin"), {}, {"txn_id": txn})
    for intent in (payload, ["row-semantics-prepare-v2", payload]):
        wire = json.dumps(["producer-prepare-v1", "ordinary", intent]).encode()
        control = parse_owner_control(wire, path)
        assert control == {"txn_id": txn, "_fault_path": path}
        event = trace.begin(1, path, {}, control)
        assert event["txn"] is not None and event["txn"] == begin["txn"]
    routed = path.replace("txn-prepare", "batch-routed-v1")
    for phase in ("begin", "prepare", "acknowledge_many"):
        tag = phase if phase == "acknowledge_many" else phase + "_ordinary_v1"
        forwarded = {"_transaction": {"phase": tag, "txn_id": txn}}
        event = trace.begin(1, routed, {}, forwarded)
        assert event["phase"] == phase and event["txn"] == begin["txn"]
    unknown = ["producer-prepare-v1", "ordinary", ["unknown-v1", payload]]
    assert not parse_owner_control(json.dumps(unknown), path)
    mismatch = ["producer-prepare-v1", "legacy_cdc", payload]
    assert not parse_owner_control(json.dumps(mismatch), path)
    assert "private" not in repr(trace.snapshot()) and txn not in repr(trace.snapshot())


def test_owner_link_resolution_evidence_distinguishes_status_and_participant():
    trace = ResolutionEvidence()
    txn = "a" * 32
    path = "/internal/v1/groups/73/tables/private/txn-status"
    headers = {
        "X-Antfly-Statement-Participant": "1",
        "X-Antfly-Txn-Status-Remaining-Ms": "5000",
    }
    participant = {"participant_id_hex": list(txn.encode())}
    decision = trace.begin(2, path, {}, {"txn_id": txn})
    response = requests.Response()
    response.status_code = 200
    response._content = b'{"status":"committed"}'
    trace.mark(decision, "reply_sent", response)
    observed = trace.begin(2, path, headers, participant)
    response._content = (
        b'{"phase":2,"ordinal":1,"certified":0,"retired":0,"logical_hex":"private"}'
    )
    trace.mark(observed, "reply_sent", response)
    assert decision["observed"] == "committed" and observed["observed"] == "prepared"
    assert observed["budget_ms"] == 5000 and observed["certified"] is False
    assert observed["role"] == "participant"
    assert decision["txn"] == observed["txn"] and observed["txn"] is not None
    headers["X-Antfly-Statement-Participant"] = "handoff-1"
    handoff = trace.begin(2, path, headers, {"coordinator": participant})
    trace.mark(handoff, "reply_sent", response)
    assert handoff["probe"] == "handoff" and "observed" not in handoff
    headers["X-Antfly-Statement-Participant"] = "1"
    response.status_code = 503
    response._content = b"statement participant busy"
    for _ in range(80):
        busy = trace.begin(2, path, headers, participant)
        trace.mark(busy, "reply_sent", response)
    snapshot = trace.snapshot()
    assert len(snapshot) == 33 and handoff in snapshot
    assert busy["cause"] == "participant_busy"
    headers["X-Antfly-Statement-Participant"] = "clock-1"
    for _ in range(40):
        clock = trace.begin(2, path, headers, {"table": "private"})
    assert clock["probe"] == "clock" and clock["txn"] is None
    snapshot = trace.snapshot()
    assert len(snapshot) == 33 and handoff in snapshot
    assert "private" not in repr(snapshot) and txn not in repr(snapshot)


def test_owner_link_failed_response_diagnostics_survive_heal_and_stay_bounded():
    class Response:
        status_code = 400
        text = "x" * 300

    fault = OwnerLinkFault("publication")
    path = "/internal/v1/groups/7/tables/rows/txn-prepare"
    fault.observe_response(0, {"_fault_path": path}, Response())
    fault.heal()
    for index in range(130):
        fault.observe_response(index, {"_fault_path": path}, Response())
    observations = fault.failed_responses()
    assert len(observations) == 128
    assert observations[0][0] == 2
    assert observations[-1] == (129, path, 400, "x" * 256)
    fault.observe_response(0, {"_fault_path": "/unrelated"}, Response())
    Response.status_code = 200
    fault.observe_response(0, {"_fault_path": path}, Response())
    assert fault.failed_responses() == observations
    assert not fault.observed()
    assert not fault.transaction_observations


def test_owner_link_fault_matches_quepaxa_release_envelope():
    path = "/internal/v1/groups/17/tables/rows/quepaxa/online-merge-write"
    control = {"_online_source": {"release": {}}}
    envelope = json.dumps({"batch_json": json.dumps(control)})
    parsed = parse_owner_control(envelope, path)
    fault = OwnerLinkFault("release")

    assert fault.matches(parsed)
    assert parsed["_fault_path"] == path
    assert not fault.matches(parse_owner_control('{"batch_json":"bad"}', path))


def test_ordered_accept_fault_holds_effects_only_after_committed_reply_loss():
    fault = OwnerLinkFault("accept")
    command = {
        "_merge_checkpoint": {"kind": "page_v4_accept"},
        "_artifact_catalog": {"binding": {"epoch": 1}},
    }
    assert not fault.matches({"operation": {"checkpoint": {"kind": "accept"}}})
    assert not fault.matches({"_merge_checkpoint": {"kind": "accept"}})
    assert not fault.matches({"_merge_checkpoint": {"kind": "page_v4_accept"}})
    assert fault.block(0, command)
    fault.heal_with_lost_reply()
    assert not fault.block(0, command)
    assert fault.drop_reply(0, command)
    assert fault.reply_dropped.is_set()
    assert fault.accepted_request == (0, command)
    assert fault.block(1, {"operation": {"snapshot": {}}})
    assert fault.block(1, command)
    assert not fault.block(1, {"operation": {"status": "receiver"}})
    assert not fault.block(1, {"unrelated": True})
    fault.allow_begin_copy = True
    assert not fault.block(1, {"operation": {"checkpoint": {"kind": "begin_copy"}}})
    assert not fault.block(1, {"_merge_checkpoint": {"kind": "page_v4_begin_copy"}})
    assert fault.block(1, {"operation": {"snapshot": {}}})
    assert fault.block(1, command)
    fault.heal()
    assert not fault.block(1, command)


def test_owner_link_merge_diagnostics_retain_bounded_progress_after_heal():
    response = requests.Response()
    response.status_code = 200
    fence = {"transition_id": 7}
    value = {
        "scope": {"fence": fence},
        "fence": fence,
        "drained": False,
        "progress": {"phase": "retaining", "sequence": 3},
        "ignored_large_payload": "x" * 10000,
    }
    response._content = json.dumps(value).encode()
    fault = OwnerLinkFault("snapshot")
    fault.heal()
    body = {
        "_fault_path": "/internal/online-merge-io",
        "operation": {"status": "donor"},
    }
    for index in range(40):
        fault.observe_response(index, body, response)
    assert len(fault.merge_progress) == 32
    assert fault.merge_progress[0][0] == 8
    assert fault.merge_progress[-1][2]["fenced"] is True
    assert fault.merge_progress[-1][2]["drained"] is False
    assert "ignored_large_payload" not in fault.merge_progress[-1][2]
    assert not fault.observed()
    assert not fault.transaction_observations

    # Snapshot/transfer bodies can be large. Diagnostics must not decode them.
    class PreparedResponse:
        status_code = 200

        def json(self):
            raise AssertionError("decoded an unrelated prepared page")

    fault.observe_response(
        0,
        {"_fault_path": body["_fault_path"], "operation": {"snapshot": {}}},
        PreparedResponse(),
    )


def test_owner_link_timings_are_bounded_and_group_requests_by_operation():
    from datetime import timedelta

    response = requests.Response()
    response.status_code = 503
    response._content = b"unavailable"
    response.elapsed = timedelta(milliseconds=250)
    fault = OwnerLinkFault("publication")
    for group in range(100):
        fault.observe_response(
            0,
            {
                "_fault_path": f"/internal/v1/groups/{group}/tables/rows/restore-owner",
                "action": "import_page",
            },
            response,
        )
    assert fault.owner_timings == {"restore-owner:import_page": (100, 25.0, 0.25)}
    pin = {"_fault_path": "/internal/retained-read", "operation": "ranked_pin"}
    fault.observe_response(0, pin, response)
    fault.observe_response(0, {**pin, "ranked_capture": {"slot": 1}}, response)
    fault.observe_response(0, {**pin, "operation": "private-text"}, response)
    for suffix in ("ranked_pin:local", "ranked_pin", "other"):
        assert fault.owner_timings[f"retained-read:{suffix}"] == (1, 0.25, 0.25)
    assert "private-text" not in str(fault.owner_timings)
    for operation in range(100):
        fault.observe_response(0, {"_fault_path": f"/internal/{operation}"}, response)
    assert len(fault.owner_timings) <= 33
    assert "other" in fault.owner_timings

    for owner in range(140):
        fault.observe_response(
            owner,
            {"_fault_path": "/internal/v1/groups/7/tables/rows/online-merge-io"},
            response,
        )
    assert len(fault.failed_owner_responses) == 128
    assert fault.failed_owner_responses[-1] == (
        139,
        "/internal/v1/groups/7/tables/rows/online-merge-io",
        503,
        "unavailable",
    )


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("ready", [False, True])
def test_group_leader_wait_follows_reports_with_one_deadline(
    monkeypatch, ready, backend
):
    class Clock:
        now = 0.0

        def monotonic(self):
            return self.now

        def sleep(self, seconds):
            self.now += seconds

    clock = Clock()
    monkeypatch.setattr(backups, "time", clock)

    class Cluster(backups.ThreeByThreeBackupCluster):
        def __init__(self):
            self.backend = backend
            self.polls = 0
            self.leaders = []

        def assert_processes_alive(self):
            pass

        def metadata_leader_id_once(self, *, request_timeout_s):
            assert backend == "raft"
            assert 0 < request_timeout_s <= 0.5 - clock.now + 1e-9
            self.polls += 1
            clock.sleep(0.025)
            return 1 if self.polls == 1 else 2

        def quepaxa_metadata_work_owner_once(self):
            assert backend == "quepaxa"
            self.polls += 1
            clock.sleep(0.025)
            return 0 if self.polls == 1 else 1

        def metadata_snapshot(self, index, *, request_timeout_s):
            assert 0 < request_timeout_s <= 0.5 - clock.now + 1e-9
            self.leaders.append(index)
            rows = (
                []
                if self.polls == 1
                else [
                    {
                        "group_id": 7,
                        "leader_known": ready and self.polls >= 3,
                        "leader_store_id": 4 if ready else 0,
                    }
                ]
            )
            return {"merged_group_statuses": rows}

    cluster = Cluster()
    if ready:
        row = cluster.wait_for_group_leader(7, timeout_s=0.5)
        assert row["leader_store_id"] == 4
        assert cluster.leaders == [0, 1, 1]
    else:
        with pytest.raises(
            AssertionError, match="group 7 has no reported leader.*leader_known.*False"
        ):
            cluster.wait_for_group_leader(7, timeout_s=0.5)
        assert clock.now == pytest.approx(0.5)
        assert cluster.polls <= 6


def test_group_leader_wait_preserves_process_failure():
    class Cluster:
        def assert_processes_alive(self):
            raise AssertionError("owner exited")

    with pytest.raises(AssertionError, match="owner exited"):
        backups.ThreeByThreeBackupCluster.wait_for_group_leader(Cluster(), 7)


def set_command_option(command, option, value):
    """Override explicit fixture options, or add options left at CLI defaults."""
    try:
        index = command.index(option)
    except ValueError:
        command.extend([option, value])
    else:
        command[index + 1] = value


@pytest.mark.parametrize("explicit", [False, True])
def test_fault_proxy_tick_override_handles_cli_defaults(explicit):
    command = ["antfly", "data"]
    if explicit:
        command.extend(["--raft-tick-ms", "5", "--control-tick-ms", "5"])
    for option in ("--raft-tick-ms", "--control-tick-ms"):
        set_command_option(command, option, "50")
        assert command.count(option) == 1
        assert command[command.index(option) + 1] == "50"


class PartitionBirthFault(OwnerLinkFault):
    """Stop the new child's receipt while allowing setup and late parent retries."""

    def __init__(self, window):
        super().__init__(window)
        self.prior_tables = None
        self.blocked_children = set()

    def hold_next_child(self, prior_tables):
        with self.lock:
            self.prior_tables = frozenset(prior_tables)

    def block(self, index, body):
        if not body.get("_fault_path", "").endswith("/system-catalog"):
            return False
        command = body.get("fk_initial_create_mutate", {})
        if command.get("action") != "child_provisioned":
            return False
        child = command["child_table_id"]
        with self.lock:
            if self.healed or self.prior_tables is None or child in self.prior_tables:
                return False
            self.hits.add(index)
            self.blocked_children.add(child)
            return True

    def held(self, child):
        with self.lock:
            return self.blocked_children == {child}


def test_partition_birth_fault_targets_only_new_child_receipts():
    fault = PartitionBirthFault("partition_child_receipt")
    receipt = {
        "_fault_path": "/internal/system-catalog",
        "fk_initial_create_mutate": {
            "action": "child_provisioned",
            "child_table_id": 23,
        },
    }
    assert not fault.block(0, receipt)
    fault.hold_next_child([12, 23])
    assert not fault.block(0, receipt)
    receipt["fk_initial_create_mutate"]["child_table_id"] = 34
    assert fault.block(1, receipt)
    assert fault.held(34)
    fault.heal()
    assert not fault.block(2, receipt)


class OcrPublicationFault(OwnerLinkFault):
    def __init__(self, window):
        super().__init__(window)
        self.hold_extraction = threading.Event()
        self.extraction_append = None
        self.extraction_publisher = None

    @staticmethod
    def extraction_mode(body):
        # QPN1 record header, step and proposal precede the flags byte.
        # Skip the optional predecessor and content identity, then decode
        # only the application envelope. Never match nested document text.
        if len(body) < 123 or body[:5] != b"QPN1\x01" or not body[122] & 1:
            return None
        offset = 123 + (32 if body[122] & 2 else 0) + 48
        entry = parse_owner_control(body[offset:-32], "")
        batch = entry.get("batch")
        # An activated shard wraps the batch in statement_entry.Wire.
        # Only decode its declared row field, never arbitrary document text.
        if "statement_v1" in entry:
            stamp = entry["statement_v1"]
            rows = entry.get("statement_rows")
            if (
                batch is not None
                or not isinstance(stamp, list)
                or len(stamp) != 128
                or stamp[:4] != list(b"ATS1")
                or not isinstance(rows, str)
            ):
                return None
            batch = parse_owner_control(rows, "")
        if not isinstance(batch, dict):
            return None
        publication = batch.get("_artifact_publication")
        if (
            not isinstance(publication, dict)
            or publication.get("producer_kind") != "enrichment"
            or publication.get("producer_name") != "document_units_v1"
        ):
            return None
        return publication.get("mode")

    def block_peer(self, path, body):
        if path != "/quepaxa/v1/peer" or len(body) < 45:
            return False
        sender = int.from_bytes(body[5:13], "little")
        if not self.hold_extraction.is_set():
            return False
        mode = self.extraction_mode(body)
        slot = int.from_bytes(body[37:45], "little")
        with self.lock:
            if mode == "append_chunks":
                self.extraction_append = slot
            if (
                mode != "publish"
                or self.extraction_append is None
                or slot <= self.extraction_append
            ):
                return False
            if self.extraction_publisher is None:
                self.extraction_publisher = sender
            return sender == self.extraction_publisher


def test_ocr_fault_only_matches_an_extraction_publication_in_the_command():
    publication = {
        "_artifact_publication": {
            "producer_kind": "enrichment",
            "producer_name": "document_units_v1",
            "mode": "publish",
        }
    }

    def record(payload, predecessor=False):
        frame = bytearray(123)
        frame[:5] = b"QPN1\x01"
        frame[122] = 3 if predecessor else 1
        frame.extend(bytes((32 if predecessor else 0) + 48))
        frame.extend(json.dumps(payload).encode())
        return bytes(frame) + bytes(32)

    extract = OcrPublicationFault.extraction_mode
    assert extract(record({"batch": publication})) == "publish"
    entry = {
        "statement_v1": list(b"ATS1" + bytes(124)),
        "batch": None,
        "statement_rows": json.dumps(publication),
    }
    assert extract(record(entry, True)) == "publish"
    for invalid in (
        {"batch": publication},
        {"statement_v1": [0] * 128},
        {"statement_rows": "{"},
        {"statement_rows": json.dumps({"inserts": {"decoy": publication}})},
    ):
        assert extract(record({**entry, **invalid})) is None


class CdcUploadFault(OwnerLinkFault):
    def __init__(self, window):
        super().__init__(window)
        self.armed = False
        self.original = None
        self.merge_permitted = False
        self.acceptance_upload = None
        self.source_scopes = {}
        self.committed_transactions = {}
        self.source_transactions = {}
        self.reclaimed = threading.Event()
        self.replacement = None
        self.upload_observations = deque(maxlen=32)
        self.source_transaction_observations = deque(maxlen=32)
        self.first_chunk = None
        self.pending_seal = None

    @staticmethod
    def wire_bytes(value):
        return bytes(value) if isinstance(value, list) else value.encode()

    @classmethod
    def upload_token(cls, body):
        attempt = cls.wire_bytes(body["command"]["spec"]["attempt"])
        return int.from_bytes(attempt[:8], "big")

    @staticmethod
    def upload(body):
        if not body.get("_fault_path", "").endswith("/source-plan/control-v1"):
            return None
        if body.get("operation") != "submit":
            return None
        return body["command"]

    def block(self, index, body):
        command = self.upload(body)
        with self.lock:
            # The bind normally precedes the fault. Use the exact committed
            # actor identity when checking whether its owner is draining.
            if body.get("_fault_path", "").endswith("/source-scope/control-v1"):
                intent = body.get("intent") or (body.get("recovery") or {}).get(
                    "command", {}
                ).get("intent")
                if intent:
                    spec = intent["spec"]
                    self.source_scopes[self.wire_bytes(spec["binding"])] = {
                        "actor_table_id": spec["actor_table_id"],
                        "source_id": spec["source_id"],
                    }
            if self.healed or not self.armed:
                return False
            if self.original is not None and not self.merge_permitted:
                source = body.get("_online_source", {})
                if isinstance(source, dict) and "admit" in source:
                    return True
            transaction = body.get("_transaction", {})
            phase = transaction.get("phase")
            path = body.get("_fault_path", "")
            if self.window == "cdc_accepted" and phase == "begin_source_scope_v1":
                scope = transaction["source_scope"]
                self.source_transactions[transaction["txn_id"]] = (
                    scope["binding"],
                    int(scope["token"]),
                )
            if phase and self.original is not None:
                self.source_transaction_observations.append(
                    (path, phase, (transaction.get("source_scope") or {}).get("token"))
                )
            certified_source = None
            if self.window == "cdc_accepted" and phase == "publish_completion_v1":
                txn_id = transaction["txn_id"]
                source = self.source_transactions.get(txn_id)
                if source is not None:
                    envelope = json.loads(transaction["completion_certificate"])
                    manifest = envelope["certificate"]["manifest"]
                    if self.wire_bytes(manifest["transaction_id"]).hex() == txn_id:
                        certified_source = source
                        self.committed_transactions.setdefault(source[1], set()).add(
                            txn_id
                        )
            if self.window == "cdc_accepted":
                if (
                    self.original is None
                    and command is not None
                    and command["action"] == "begin"
                    and len(command["spec"]["chunk_hashes"]) > 1
                ):
                    # Keep the request identity even if BEGIN's response is
                    # ambiguous. The matching committed decision proves it.
                    self.acceptance_upload = body
                if self.acceptance_upload is None:
                    return False
                if certified_source == (
                    self.acceptance_upload["command"]["spec"]["binding"],
                    self.upload_token(self.acceptance_upload),
                ):
                    # The original coordinator committed its native checkpoint
                    # before any participant can publish this certificate.
                    self.original = self.acceptance_upload
                    self.reply_dropped.set()
                    return True
                return False
            if self.original is None:
                first = self.first_chunk
                if (
                    self.window == "cdc_chunk"
                    and first is not None
                    and command is not None
                    and command["action"] == "chunk"
                    and command["ordinal"] == 1
                    and body["source_owner"] == first["source_owner"]
                    and command["spec"] == first["command"]["spec"]
                ):
                    # The uploader cannot ask for the second chunk until the
                    # first is confirmed by apply or a qualified read. Stop
                    # before forwarding so the donor still has a partial upload.
                    self.original = first
                    self.reply_dropped.set()
                    return True
                return False
            if self.window == "cdc_seal" and path.endswith("/source-plan/chunk-v1"):
                # A successful observe can recover the lost seal reply. Hold
                # the exact frozen payload read so the original worker cannot
                # admit the transaction before the checkpoint owner moves.
                spec = body.get("request", {}).get("query", {}).get("spec")
                if (
                    body.get("source_owner") == self.original["source_owner"]
                    and spec == self.original["command"]["spec"]
                ):
                    return True
            donor = self.original["_fault_path"].rsplit("/source-plan/", 1)[0]
            if path.startswith(donor + "/") and (
                path.endswith("/txn-begin") or phase == "begin_source_scope_v1"
            ):
                return True
            if command is None:
                return False
            if (
                command["spec"]["attempt"]
                != self.original["command"]["spec"]["attempt"]
            ):
                return False
            return command["action"] in ("begin", "chunk", "seal")

    def drop_reply(self, index, body):
        command = self.upload(body)
        with self.lock:
            if not self.armed or self.healed or self.original is not None:
                return False
            accepted = body.get("_observed_committed_upload")
            if accepted is not None:
                self.original = accepted
                self.reply_dropped.set()
                return True
            confirmed = body.get("_observed_upload")
            if confirmed is not None:
                self.original = confirmed
                self.reply_dropped.set()
                return True
            if command is None or not body.get("_upload_applied"):
                return False
            if command["action"] != self.window.removeprefix("cdc_"):
                return False
            if len(command["spec"]["chunk_hashes"]) < 2:
                return False
            if self.window == "cdc_chunk" and command["ordinal"] != 0:
                return False
            self.original = body
            self.reply_dropped.set()
            return True

    def observe_response(self, index, body, response):
        super().observe_response(index, body, response)
        command = self.upload(body)
        with self.lock:
            if self.armed and command is not None:
                if (
                    self.window == "cdc_chunk"
                    and command["action"] == "chunk"
                    and command["ordinal"] == 0
                    and len(command["spec"]["chunk_hashes"]) > 1
                ):
                    self.first_chunk = body
                if (
                    self.window == "cdc_seal"
                    and command["action"] == "seal"
                    and len(command["spec"]["chunk_hashes"]) > 1
                ):
                    self.pending_seal = body
                self.upload_observations.append(
                    (
                        command["action"],
                        command.get("ordinal"),
                        len(command["spec"]["chunk_hashes"]),
                        response.status_code,
                    )
                )
        if response.status_code != 200:
            return
        if body.get("_fault_path", "").endswith("/source-plan/observe-v1"):
            # A command can commit without returning an applied result.
            # Intercept the qualified read that proves this exact upload.
            with self.lock:
                pending = self.pending_seal or self.first_chunk
                if (
                    self.armed
                    and pending is not None
                    and body.get("source_owner") == pending["source_owner"]
                    and body.get("query", {}).get("spec") == pending["command"]["spec"]
                ):
                    status = (response.json().get("observation") or {}).get(
                        "status"
                    ) or {}
                    if status.get("present") and status.get("fence") is None:
                        sealed = status.get("seal") is not None
                        if self.pending_seal is not None:
                            if sealed:
                                body["_observed_upload"] = pending
                        elif not sealed and self.wire_bytes(
                            status["received"]
                        ) == b"\x01" + bytes(15):
                            body["_observed_upload"] = pending
            return
        if body.get("_fault_path", "").endswith("/history/decision-v1"):
            decision = response.json().get("decision") or {}
            record = decision.get("record") or {}
            with self.lock:
                if (
                    self.armed
                    and record.get("status") == "committed"
                    and record.get("source_scope")
                ):
                    scope = record["source_scope"]
                    token = int(scope["token"])
                    identity = self.wire_bytes(body["transaction_id"]).hex()
                    self.committed_transactions.setdefault(token, set()).add(identity)
                    accepted = self.acceptance_upload
                    if (
                        self.window == "cdc_accepted"
                        and self.original is None
                        and accepted is not None
                        and token == self.upload_token(accepted)
                        and self.wire_bytes(scope["binding"])
                        == self.wire_bytes(accepted["command"]["spec"]["binding"])
                    ):
                        # The coordinator's qualified COMMIT read also proves
                        # acceptance when participant publication stays local.
                        body["_observed_committed_upload"] = accepted
        if command is None:
            return
        applied = (response.json().get("outcome") or {}).get("applied")
        if applied is None:
            return
        body["_upload_applied"] = True
        with self.lock:
            if self.original is None:
                return
            old = self.original["command"]["spec"]["attempt"]
            if command["action"] == "reclaim" and command["spec"]["attempt"] == old:
                if applied.get("reclamation") is not None:
                    self.reclaimed.set()
            if command["action"] == "begin" and command["spec"]["attempt"] != old:
                self.replacement = body


def test_cdc_chunk_fault_blocks_second_chunk_after_unconfirmed_reply():
    fault = CdcUploadFault("cdc_chunk")
    fault.armed = True
    spec = {"attempt": "first", "chunk_hashes": ["first", "second"]}
    first = {
        "_fault_path": "/internal/groups/7/source-plan/control-v1",
        "operation": "submit",
        "source_owner": {"group_id": 7},
        "command": {"action": "chunk", "ordinal": 0, "spec": spec},
    }
    response = requests.Response()
    response.status_code = 200
    response._content = b'{"outcome": null}'
    fault.observe_response(0, first, response)
    assert not fault.drop_reply(0, first)

    second = first | {"command": first["command"] | {"ordinal": 1}}
    other_attempt = second | {
        "command": second["command"] | {"spec": spec | {"attempt": "other"}}
    }
    assert not fault.block(0, other_attempt)
    assert fault.block(0, second)
    assert fault.reply_dropped.is_set()
    assert fault.original is first


def test_cdc_seal_fault_accepts_only_confirmed_observation_after_uncertain_reply():
    fault = CdcUploadFault("cdc_seal")
    fault.armed = True
    spec = {"attempt": "first", "chunk_hashes": ["first", "second"]}
    owner = {"group_id": 7}
    seal = {
        "_fault_path": "/internal/groups/7/source-plan/control-v1",
        "operation": "submit",
        "source_owner": owner,
        "command": {"action": "seal", "spec": spec},
    }
    response = requests.Response()
    response.status_code = 200
    response._content = b'{"outcome": null}'
    fault.observe_response(0, seal, response)
    assert not fault.drop_reply(0, seal)

    def observed(status, source=owner, upload=spec):
        body = {
            "_fault_path": "/internal/groups/7/source-plan/observe-v1",
            "source_owner": source,
            "query": {"spec": upload},
        }
        response._content = json.dumps({"observation": {"status": status}}).encode()
        fault.observe_response(0, body, response)
        return fault.drop_reply(0, body)

    confirmed = {"present": True, "seal": {}}
    assert not observed({"present": True})
    assert not observed(confirmed | {"fence": {}})
    assert not observed(confirmed, source={"group_id": 8})
    assert not observed(confirmed, upload=spec | {"attempt": "other"})
    assert observed(confirmed)
    assert fault.original is seal
    assert fault.reply_dropped.is_set()


def test_cdc_seal_fault_holds_only_the_interrupted_frozen_payload():
    fault = CdcUploadFault("cdc_seal")
    fault.armed = True
    spec = {"attempt": "interrupted", "chunk_hashes": ["first", "second"]}
    owner = {"group_id": 7}
    seal = {
        "_fault_path": "/internal/groups/7/source-plan/control-v1",
        "_upload_applied": True,
        "operation": "submit",
        "source_owner": owner,
        "command": {"action": "seal", "spec": spec},
    }
    assert fault.drop_reply(0, seal)
    chunk = {
        "_fault_path": "/internal/groups/7/source-plan/chunk-v1",
        "source_owner": owner,
        "request": {"query": {"spec": spec}},
    }
    assert fault.block(0, chunk)
    assert not fault.block(0, chunk | {"source_owner": {"group_id": 8}})
    assert not fault.block(
        0,
        chunk
        | {
            "request": {"query": {"spec": spec | {"attempt": "successor"}}},
        },
    )
    assert not fault.block(
        0,
        chunk
        | {
            "_fault_path": "/internal/groups/7/source-plan/observe-v1",
        },
    )


@pytest.mark.parametrize("operation", ("submit", "recover"))
def test_cdc_fault_identifies_checkpoint_actor_before_upload(operation):
    fault = CdcUploadFault("cdc_accepted")
    actor = {"actor_table_id": 11, "source_id": [4] * 32}
    binding = bytes([1] * 32)
    intent = {"spec": actor | {"binding": list(binding)}}
    request = {
        "_fault_path": "/internal/v1/groups/9/tables/docs/source-scope/control-v1",
        "operation": operation,
    }
    if operation == "submit":
        request["intent"] = intent
    else:
        request["recovery"] = {"command": {"intent": intent}}
    assert not fault.block(0, request)
    assert fault.source_scopes == {binding: actor}
    assert not fault.reply_dropped.is_set()


def test_cdc_accepted_fault_matches_committed_upload_without_forwarded_publish():
    fault = CdcUploadFault("cdc_accepted")
    fault.armed = True
    token = 9
    upload = {
        "_fault_path": "/internal/groups/7/source-plan/control-v1",
        "operation": "submit",
        "source_owner": {"group_id": 7},
        "command": {
            "action": "begin",
            "spec": {
                "attempt": list(token.to_bytes(8, "big") + bytes(24)),
                "binding": [1] * 32,
                "chunk_hashes": ["first", "second"],
            },
        },
    }
    assert not fault.block(0, upload)

    def observe(status, binding):
        decision = {
            "_fault_path": "/internal/groups/7/history/decision-v1",
            "transaction_id": [3] * 16,
        }
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(
            {
                "decision": {
                    "record": {
                        "status": status,
                        "source_scope": {"token": token, "binding": binding},
                    }
                }
            }
        ).encode()
        fault.observe_response(0, decision, response)
        return fault.drop_reply(0, decision)

    assert not observe("pending", [1] * 32)
    assert not observe("committed", [2] * 32)
    assert observe("committed", [1] * 32)
    assert fault.reply_dropped.is_set()
    assert fault.original is upload


class DagActivationFenceProbe(OwnerLinkFault):
    def __init__(self, window):
        super().__init__(window)
        self.acquires = {}
        self.probed = set()
        self.unknown_attempt = None
        self.stale_acquire = None
        self.binding_reads = []

    def intercept_dag_evidence(self, index, control, headers):
        with self.lock:
            if not self.matches_dag_evidence_read(control):
                return None
            fence = headers.get("X-Antfly-Catalog-Route-Fence")
            self.binding_reads.append((control["query"], fence))
            return "busy" if len(self.binding_reads) == 1 else None

    def probe(self, control, body, send, *, before):
        command = control.get("_dag_source_fence")
        if not isinstance(command, dict):
            return
        path = control["_fault_path"]
        if not path.endswith("/batch-routed-v1"):
            return
        action = command.get("action")
        attempt = tuple(command["fence"]["activation"])
        key = (path, attempt)
        if before and action == "acquire":
            # The real request supplies the receiver, route and source cut.
            # Only the attempt identity changes, so admission can distinguish
            # an absent authority record from an invalid route.
            other = list(attempt)
            other[0] ^= 1
            with self.lock:
                if key in self.probed:
                    return
                # A placement follower may relay either request through a
                # second proxy. Flipping the synthetic attempt again would
                # submit a valid acquire before the real one. Keep both keys
                # marked even after release consumes the saved body.
                self.probed.update((key, (path, tuple(other))))
                self.acquires[key] = body
            probe = {
                "sync_level": "write",
                "_merge_checkpoint": {"kind": "dag_source_fence_v1"},
                "_dag_source_fence": {
                    **command,
                    "fence": {**command["fence"], "activation": other},
                },
            }
            with send(json.dumps(probe).encode()) as response:
                with self.lock:
                    self.unknown_attempt = (response.status_code, response.text)
        elif not before and action == "release":
            with self.lock:
                acquire = self.acquires.pop(key, None)
            if acquire is not None:
                # Keep the release reply withheld while the receiver handles
                # a late acquire under the current catalog route.
                with send(acquire) as response:
                    with self.lock:
                        self.stale_acquire = (response.status_code, response.text)


def test_dag_activation_probe_defers_only_the_first_armed_binding_read():
    fault = DagActivationFenceProbe("dag_activation_source_fences")
    path = "/internal/groups/7/document-read"
    read = {"_fault_path": path, "query": "dag_bound_domains"}
    fence = {"X-Antfly-Catalog-Route-Fence": "route"}
    assert fault.intercept_dag_evidence(0, read, fence) is None
    fault.dag_evidence_group = 7
    for other in (
        dict(read, _fault_path=path.replace("7", "8")),
        dict(read, _fault_path=path.replace("document-read", "batch-routed-v1")),
        dict(read, query="dag_authority_revision"),
    ):
        assert fault.intercept_dag_evidence(0, other, fence) is None
    assert fault.intercept_dag_evidence(0, read, fence) == "busy"
    assert fault.intercept_dag_evidence(0, read, fence) is None
    assert fault.binding_reads == [("dag_bound_domains", "route")] * 2


def test_dag_activation_probe_does_not_probe_its_own_forwarded_requests():
    from contextlib import nullcontext
    from types import SimpleNamespace

    fault = DagActivationFenceProbe("dag_activation_source_fences")
    path = "/internal/groups/7/batch-routed-v1"
    original = [1] * 32
    seen = []

    def payload(action):
        return json.dumps(
            {"_dag_source_fence": {"action": action, "fence": {"activation": original}}}
        ).encode()

    def relay(body):
        routed = parse_owner_control(body, path)
        attempt = routed["_dag_source_fence"]["fence"]["activation"]
        seen.append(attempt)
        # A follower sends the same request through another voter proxy.
        fault.probe(routed, body, relay, before=True)
        code = (
            "GraphConstraintRevisionChanged"
            if attempt == original
            else "GraphConstraintNotReady"
        )
        return nullcontext(SimpleNamespace(status_code=409, text=code))

    acquire, release = payload("acquire"), payload("release")
    fault.probe(parse_owner_control(acquire, path), acquire, relay, before=True)
    assert seen == [[0, *original[1:]]]
    fault.probe(parse_owner_control(release, path), release, relay, before=False)
    assert seen == [[0, *original[1:]], original]
    assert not fault.acquires
    assert fault.unknown_attempt == (409, "GraphConstraintNotReady")
    assert fault.stale_acquire == (409, "GraphConstraintRevisionChanged")


class PendingBeginFault(OwnerLinkFault):
    """Withhold one applied coordinator reply until a status probe returns."""

    def __init__(self, window):
        super().__init__(window)
        self.probed = threading.Event()
        self.coordinator = None
        self.accepted = []
        self.transactions = set()
        self.phases = []
        self.prepared = set()

    def block(self, index, body):
        return False

    def observe_request(self, body):
        with self.lock:
            if not self.coordinator or not body.get("_fault_path", "").endswith(
                "/txn-prepare"
            ):
                return
            identity = self.transaction_identity(body)
            if identity and identity[0] == self.coordinator[0]:
                if not self.prepared:
                    self.phases.append("prepare")
                self.prepared.add(identity[1])

    def observe_response(self, index, body, response):
        path = body.get("_fault_path", "")
        if not path.endswith("/txn-status") or response.status_code != 200:
            return
        with self.lock:
            if (
                self.coordinator == self.transaction_identity(body)
                and not self.prepared
            ):
                self.phases.append(response.json().get("status"))
                self.probed.set()

    def drop_reply(self, index, body):
        if (
            not body.get("_fault_path", "").endswith("/txn-begin")
            or body.get("source_producer") != "ordinary"
            or body.get("retain_terminal") is not False
            or len(body.get("participants", ())) < 2
        ):
            return False
        with self.lock:
            identity = self.transaction_identity(body)
            if not identity:
                return False
            # A follower receives the complete roster too. Only a second
            # acceptance at the original group can confirm the coordinator.
            self.transactions.add(identity[0])
            if self.coordinator and self.coordinator != identity:
                return False
            self.accepted.append(body.copy())
            self.phases.append("begin")
            if self.coordinator is not None:
                return False
            self.coordinator = identity
            self.reply_dropped.set()
        # Let the caller's real response deadline expire. Keep other
        # connections open for the quorum read and matching confirmation.
        self.probed.wait(10)
        return True


class BackupReplyFault(OwnerLinkFault):
    def __init__(self, window):
        super().__init__(window)
        self.replies = []
        self.seals = []
        self.coordinator = None
        self.replica_root = None
        self.live_pin = None
        self.crashed = threading.Event()

    def block(self, index, body):
        if self.window == "backup_export_crash" or not super().block(index, body):
            return False
        # Kill before the owner can seal a frozen shard or release a
        # published pin, depending on the intercepted request.
        if self.window in ("backup_release_crash", "backup_freeze_crash"):
            with self.lock:
                if not self.crashed.is_set():
                    self.coordinator.kill()
                    self.coordinator.wait(timeout=10)
                    self.crashed.set()
        return True

    def matches(self, body):
        # Pin control and artifact export share the same HTTP route.
        field = {
            "backup_pin_reply": "seal",
            "backup_shard_reply": "backup_id",
            "backup_release_reply": "release",
            "backup_release_crash": "release",
            "backup_export_crash": "backup_id",
            "backup_freeze_crash": "seal",
        }[self.window]
        return field in body and body.get("_fault_path", "").endswith("/backup-shard")

    def observe_response(self, index, body, response):
        super().observe_response(index, body, response)
        if response.status_code == 200 and body.get("_fault_path", "").endswith(
            "/backup-shard"
        ):
            with self.lock:
                if "seal" in body:
                    self.seals.append((index, response.json()))
                if self.replica_root is not None and "backup_id" in body:
                    # Once the aggregate commits, a surviving worker may
                    # reclaim locally before the client sees the disconnect.
                    pins = list(self.replica_root.rglob("cohort-pin-*"))
                    if len(pins) == 1 and pins[0].is_dir():
                        self.live_pin = pins[0]
                if self.matches(body):
                    self.replies.append((index, body, response.json()))
                    if (
                        self.window == "backup_export_crash"
                        and not self.crashed.is_set()
                    ):
                        self.hits.add(index)
                        self.coordinator.kill()
                        self.coordinator.wait(timeout=10)
                        self.crashed.set()


class GuardedAdoptionFault(OwnerLinkFault):
    """Lose the first durable adoption reply, then hold only its certified finish."""

    def __init__(self, window):
        super().__init__(window)
        self.finish = None

    @staticmethod
    def kind(body):
        if body.get("_fault_path", "").endswith("/quepaxa/online-merge-write"):
            return (body.get("_merge_checkpoint") or {}).get("kind")
        return None

    def drop_reply(self, index, body):
        if self.kind(body) != "merge_proof_adoption_v1":
            return False
        with self.lock:
            if self.healed or self.reply_dropped.is_set():
                return False
            self.accepted_request = (index, body["_merge_proof_adoption"])
            self.reply_dropped.set()
            return True

    def block(self, index, body):
        if self.kind(body) != "page_v6":
            return False
        page = body["_merge_page"]
        finish = (page.get("tail") or {}).get("finish") or {}
        if page["phase"] != "tail" or finish.get("adoption_end") is None:
            return False
        with self.lock:
            if self.healed:
                return False
            if self.finish is None:
                self.finish = page
            return True

    def held_finish(self):
        with self.lock:
            return self.finish

    def forget_finish(self):
        with self.lock:
            self.finish = None


def test_guarded_adoption_refuses_only_undispatched_batches_to_stopped_owners():
    from unittest.mock import Mock

    fault = GuardedAdoptionFault("guarded_adoption")
    path = "/internal/v1/groups/7/tables/docs/batch-routed-v1"

    def refused(index, method="POST", route=path):
        # A routed batch can be opaque to the owner control decoder.
        return fault.reject_before_proposal(index, {}, method=method, path=route)

    live = Mock(poll=Mock(return_value=None))
    stopped = Mock(poll=Mock(return_value=-9))
    processes = [live, live, stopped]
    assert not refused(2)
    fault.heal(data_procs=processes)
    assert refused(2)
    assert not refused(0)
    assert not refused(2, method="GET")
    assert not refused(2, route="/internal/v1/groups/7/quepaxa/online-merge-write")
    assert not refused(2, route="/api/v1/tables/docs/batch-routed-v1")
    processes[2] = live
    assert not refused(2)


def test_guarded_adoption_fault_is_scoped_to_certified_finish():
    fault = GuardedAdoptionFault("guarded_adoption")

    def control(kind, **fields):
        return parse_owner_control(
            json.dumps(
                {
                    "batch_json": json.dumps(
                        {"_merge_checkpoint": {"kind": kind}, **fields}
                    )
                }
            ),
            "/internal/groups/4/tables/t/quepaxa/online-merge-write",
        )

    adoption = control(
        "merge_proof_adoption_v1", _merge_proof_adoption={"transition_id": 11}
    )
    assert not fault.block(0, adoption)
    assert fault.drop_reply(0, adoption)
    assert not fault.drop_reply(1, adoption)
    page = {"phase": "tail", "tail": {"finish": {}}}
    assert not fault.block(0, control("page_v6", _merge_page=page))
    page["tail"]["finish"]["adoption_end"] = [23] * 32
    certified = control("page_v6", _merge_page=page)
    assert not fault.block(0, {**certified, "_fault_path": "/batch"})
    assert fault.block(0, certified)
    assert fault.held_finish() == page
    fault.forget_finish()
    assert fault.held_finish() is None
    assert fault.block(1, certified)
    fault.heal()
    assert not fault.block(1, certified)


class DagWorkProbe(OwnerLinkFault):
    """Isolate a single QuePaxa work probe without suspending any voter."""

    def __init__(self):
        super().__init__("dag_work_probe")
        self.blocked = None

    @contextmanager
    def handoff(self, group, claimant, incumbent):
        assert claimant != incumbent
        with self.lock:
            assert self.blocked is None
            self.blocked = (claimant, incumbent, group)
        try:
            yield
        finally:
            with self.lock:
                self.blocked = None

    def block_peer(self, path, body):
        # probeVoter uses QPN1 read_probe (kind 11). The claimant still
        # needs the third voter to read a quorum and win the conditional
        # assignment. Leave every other group and all proposals alone.
        if path != "/quepaxa/v1/peer" or len(body) < 29 or body[:5] != b"QPN1\x0b":
            return False
        route = tuple(int.from_bytes(body[i : i + 8], "little") for i in (5, 13, 21))
        with self.lock:
            return self.blocked == route


@pytest.fixture
def dag_work_links(request, monkeypatch):
    params = request.node.callspec.params
    if (
        params["three_by_three_backup_cluster"]["backend"] != "quepaxa"
        or params.get("shard_count") == 1
    ):
        yield None
        return
    yield from _proxy_links(params, monkeypatch, DagWorkProbe(), peers_only=True)


class RollingStatementDecoderFault(OwnerLinkFault):
    """Withhold statement capability from the voters awaiting restart."""

    def __init__(self):
        super().__init__("rolling-decoder")
        self.groups = set()
        self.pending = set()
        self.rejected = set()

    def arm(self, groups, voters):
        with self.lock:
            self.groups.update(groups)
            self.pending.update(voters)

    def upgraded(self, voter):
        with self.lock:
            self.pending.remove(voter)
            self.rejected.clear()

    def block_peer(self, path, body):
        # QPN1 statement_probe (kind 45) carries sender, recipient and group.
        # A pending voter can itself own the shard. Block probes in both
        # directions, leaving reads, votes and ordinary log replication live.
        if path != "/quepaxa/v1/peer" or len(body) < 29 or body[:5] != b"QPN1\x2d":
            return False
        sender, receiver, group = (
            int.from_bytes(body[i : i + 8], "little") for i in (5, 13, 21)
        )
        with self.lock:
            if group not in self.groups:
                return False
            blocked = self.pending.intersection((sender, receiver))
            self.rejected.update(blocked)
            return bool(blocked)

    def blocked_voters(self):
        with self.lock:
            return set(self.rejected)


def test_rolling_statement_decoder_fault_is_scoped_to_the_merge_roster():
    fault = RollingStatementDecoderFault()
    fault.arm((10, 11), (6, 7))

    def blocked(sender, receiver, group, kind=45):
        header = (
            b"QPN1"
            + bytes([kind])
            + b"".join(n.to_bytes(8, "little") for n in (sender, receiver, group))
        )
        return fault.block_peer("/quepaxa/v1/peer", header)

    assert not blocked(4, 7, 12)
    assert not blocked(4, 7, 10, kind=1)
    assert not blocked(4, 7, 10, kind=11)
    assert not blocked(4, 5, 10)
    assert blocked(6, 4, 10) and blocked(5, 7, 11)
    assert fault.blocked_voters() == {6, 7}
    fault.upgraded(6)
    assert not fault.blocked_voters()
    assert not blocked(6, 4, 10)
    assert blocked(6, 7, 11)
    assert fault.blocked_voters() == {7}
    fault.upgraded(7)
    assert not blocked(6, 7, 11)


@pytest.fixture
def rolling_statement_decoders(request, monkeypatch):
    yield from _proxy_links(
        request.node.callspec.params,
        monkeypatch,
        RollingStatementDecoderFault(),
        peers_only=True,
    )


class StatementMergeFault(OwnerLinkFault):
    """Interrupt an exact table's sealed copy or successor installation."""

    def __init__(self, window):
        super().__init__(window)
        self.table_id = None
        self.group = None
        self.cuts = set()
        self.copy_receiver = None
        self.after_dag_manifest = False

    def arm(self, table_id, group=None, copy_receiver=None):
        with self.lock:
            assert self.table_id is None
            self.table_id = table_id
            self.group = group
            self.copy_receiver = copy_receiver

    def matches(self, body):
        action = body.get("action")
        if not (
            body.get("_fault_path", "").endswith("/statement-install")
            and isinstance(action, dict)
            and set(action) == {self.window}
            and self.table_id is not None
            and body.get("table_id") == self.table_id
            and (self.group is None or self.group == body.get("group"))
        ):
            return False
        if self.after_dag_manifest:
            page = action.get("merge_page")
            if not isinstance(page, dict) or not page.get("ledger_request"):
                return False
            # Interrupt the first row pull after the manifest has been
            # applied. A colocated owner still loses its sealed reply below.
            pull = page["ledger_request"]
            if isinstance(pull, list):
                pull = bytes(pull)
            request = json.loads(pull)
            return isinstance(request, dict) and set(request) == {"rows"}
        return True

    def observe_response(self, index, body, response):
        super().observe_response(index, body, response)
        # A colocated donor serves the page locally. In that placement
        # interrupt the first successful receiver seal reply instead.
        if (
            self.copy_receiver is not None
            and body.get("_fault_path", "").endswith("/statement-install")
            and body.get("table_id") == self.table_id
            and body.get("group") == self.copy_receiver
            and body.get("action") == {"freeze": {}}
            and response.status_code == 200
            and "frozen" in response.json()
        ):
            body["_drop_copy_seal"] = True

    def drop_reply(self, index, body):
        if not body.get("_drop_copy_seal"):
            return super().drop_reply(index, body)
        with self.lock:
            if self.healed:
                return False
            self.cuts.add((self.copy_receiver, bytes(body["digest"])))
            self.hits.add(index)
            return True

    def block(self, index, body):
        with self.lock:
            if self.healed or not self.matches(body):
                return False
            self.cuts.add((body["group"], bytes(body["digest"])))
            self.hits.add(index)
            return True

    def cut(self, group):
        with self.lock:
            return {digest for gid, digest in self.cuts if gid == group}

    def clear_observed(self):
        with self.lock:
            self.hits.clear()
            self.cuts.clear()


def test_statement_merge_interruption_tracks_remote_pages_or_colocated_receiver_seals():
    fault = StatementMergeFault("merge_page")
    fault.arm(17, 41, 42)
    digest = list(range(32))

    def control(group, action, table=17):
        return {
            "_fault_path": "/internal/statement-install",
            "group": group,
            "table_id": table,
            "digest": digest,
            "action": {action: {}},
        }

    def drop(body, result):
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({result: {}}).encode()
        fault.observe_response(0, body, response)
        return fault.drop_reply(0, body)

    assert not fault.block(0, control(42, "merge_page"))
    assert not fault.block(0, control(41, "merge_page", table=18))
    assert not drop(control(41, "freeze"), "frozen")
    assert not drop(control(42, "freeze", table=18), "frozen")
    assert not drop(control(42, "freeze"), "ineligible")
    assert not drop(control(42, "freeze"), "advanced")
    assert not fault.observed()
    assert fault.block(0, control(41, "merge_page"))
    assert fault.cut(41) == {bytes(digest)}
    fault.clear_observed()
    fault.after_dag_manifest = True
    request = control(41, "merge_page")
    assert not fault.block(0, request)
    page = request["action"]["merge_page"]
    page["ledger_request"] = json.dumps("manifest")
    assert not fault.block(0, request)
    page["ledger_request"] = json.dumps({"rows": {"ordinal": 0}})
    assert fault.block(0, request)
    fault.clear_observed()
    page["ledger_request"] = list(page["ledger_request"].encode())
    assert fault.block(1, request)
    assert fault.cut(41) == {bytes(digest)}
    fault.clear_observed()
    assert drop(control(42, "freeze"), "frozen")
    assert fault.cut(42) == {bytes(digest)}
    fault.heal()
    assert not fault.block(0, control(41, "merge_page"))
    assert not drop(control(42, "freeze"), "frozen")


@pytest.fixture
def owner_link_fault(request, monkeypatch):
    yield from inject_owner_link_fault(
        request.param, request.node.callspec.params, monkeypatch
    )


def inject_owner_link_fault(window, params, monkeypatch):
    """Install the same transport gate for fixed and parameterized fault cases."""
    if window in (
        "backup_shard_reply",
        "backup_pin_reply",
        "backup_release_reply",
        "backup_release_crash",
        "backup_export_crash",
        "backup_freeze_crash",
    ):
        fault_type = BackupReplyFault
    elif window == "pending_coordinator":
        fault_type = PendingBeginFault
    elif window == "partition_child_receipt":
        fault_type = PartitionBirthFault
    elif window == "ocr_stage":
        fault_type = OcrPublicationFault
    elif window.startswith("cdc_"):
        fault_type = CdcUploadFault
    elif window == "guarded_adoption":
        fault_type = GuardedAdoptionFault
    elif window in ("merge_page", "successor"):
        fault_type = StatementMergeFault
    elif window == "dag_activation_source_fences":
        fault_type = DagActivationFenceProbe
    else:
        fault_type = OwnerLinkFault
    yield from _proxy_links(params, monkeypatch, fault_type(window))


class _OwnerProxyServer(ThreadingHTTPServer):
    daemon_threads = False

    def __init__(self, *args):
        self._connections = set()
        self._connections_lock = threading.Lock()
        super().__init__(*args)

    def get_request(self):
        connection, address = super().get_request()
        with self._connections_lock:
            self._connections.add(connection)
        return connection, address

    def close_request(self, request):
        with self._connections_lock:
            self._connections.discard(request)
        super().close_request(request)

    def server_close(self):
        # The accept loop has stopped. An abruptly killed peer may leave
        # its handler blocked on the next HTTP/1.1 request indefinitely.
        # Interrupt those reads before ThreadingMixIn joins the handlers.
        with self._connections_lock:
            for connection in self._connections:
                with suppress(OSError):
                    connection.shutdown(socket.SHUT_RDWR)
        super().server_close()


def test_owner_proxy_joins_idle_connections_during_teardown():
    waiting = threading.Event()
    finished = threading.Event()

    def idle(connection, _address, _server):
        connection.settimeout(3)
        waiting.set()
        try:
            if not connection.recv(1):
                finished.set()
        except TimeoutError:
            pass

    with _OwnerProxyServer(("127.0.0.1", 0), idle) as server:
        with socket.create_connection(server.server_address, timeout=3):
            server.process_request(*server.get_request())
            assert waiting.wait(3)
            server.server_close()
            assert finished.is_set()
            assert not server._connections


def _proxy_links(params, monkeypatch, fault, *, peers_only=False):
    window = fault.window
    proxy_raft = (
        peers_only
        or params.get("crash") == "raft_quorum"
        or window in ("initial_fk_child_provision", "ocr_stage")
    )
    proxy_catalog = (
        window
        in (
            "identified_graph_admission",
            "initial_fk_child_provision",
            "partition_child_receipt",
        )
        or window in _INITIAL_FK_BARRIERS
    )
    options = params.get("three_by_three_backup_cluster")
    data_voters = options.get("data_voters", 3) if isinstance(options, dict) else 3
    control_endpoints = 0 if peers_only else 3 if proxy_catalog else data_voters
    upstreams = [None] * (control_endpoints + (data_voters if proxy_raft else 0))

    def handler(index):
        is_owner = index < control_endpoints

        class Proxy(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                self.upstream_session = requests.Session()

            def finish(self):
                self.upstream_session.close()
                super().finish()

            def handle_one_request(self):
                # Quorum probes can disconnect unused or idle sockets before
                # sending a request. Keep failures during a request visible.
                self.raw_requestline = None
                try:
                    super().handle_one_request()
                except ConnectionResetError:
                    if self.raw_requestline is not None:
                        raise
                    self.close_connection = True

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                # Only inspect owner control traffic; Raft payloads pass
                # through unchanged unless the quorum outage is active.
                control = {}
                if is_owner and self.command == "POST" and "/internal/" in self.path:
                    # Keep test-only metadata out of the forwarded request.
                    control = (
                        fault.index_control(self.path, body)
                        if fault.window == "index_source"
                        else parse_owner_control(body, self.path)
                    )
                    if isinstance(fault, CdcUploadFault) and fault.upload(control):
                        control["_replay_target"] = (
                            index,
                            self.headers.get("X-Antfly-Catalog-Route-Fence"),
                        )
                trace = fault.resolution_evidence if is_owner else None
                if trace:
                    event = trace.begin(index, self.path, self.headers, control)
                raft_blocked = not is_owner and (
                    fault.raft_cut.is_set() or fault.block_peer(self.path, body)
                )
                if is_owner:
                    fault.observe_request(control)
                    if fault.interrupt_follower(control):
                        # The coordinator has committed. This participant has
                        # received no decision and still holds its intent.
                        if trace:
                            trace.mark(event, "interrupted_before_send", proxy_http=500)
                        self.send_response(500)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                evidence = (
                    fault.intercept_dag_evidence(index, control, self.headers)
                    if is_owner
                    else None
                )
                if evidence == "busy":
                    payload = b"storage read temporarily unavailable"
                    self.send_response(503)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                if evidence == "disconnect":
                    # Keep the selected endpoint failing while other replicas
                    # can answer the same catalog-fenced evidence lookup.
                    self.close_connection = True
                    return
                if raft_blocked:
                    fault.raft_seen.set()
                if is_owner and fault.reject_before_proposal(
                    index, control, method=self.command, path=self.path
                ):
                    if trace:
                        trace.mark(event, "rejected_before_proposal", proxy_http=503)
                    self.send_response(503)
                    self.send_header("X-Antfly-Raft-Batch-Outcome", "not-proposed-v1")
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    return
                if raft_blocked or (is_owner and fault.block(index, control)):
                    if trace:
                        trace.mark(event, "blocked_before_send", proxy_http=503)
                    if fault.window == "release" and self.path.endswith(
                        "/quepaxa/online-merge-write"
                    ):
                        with fault.lock:
                            fault.blocked_merge_writes.setdefault(
                                index, (index, json.loads(body)["owner"]["token"])
                            )
                    self.send_response(503)
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    return
                if is_owner and "status" in control.get("operation", {}):
                    # Explicit slow-owner case only: each probe fits the
                    # production turn budget, but two serial probes do not.
                    time.sleep(fault.status_delay_s)
                forwarded_headers = {
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() not in {"host", "connection", "content-length"}
                }

                def send(payload):
                    return self.upstream_session.request(
                        self.command,
                        upstreams[index] + self.path,
                        data=payload,
                        headers=forwarded_headers,
                        timeout=10,
                    )

                try:
                    if isinstance(fault, DagActivationFenceProbe):
                        fault.probe(control, body, send, before=True)
                    if trace:
                        trace.mark(event, "forwarding")
                    with send(body) as response:
                        if isinstance(fault, DagActivationFenceProbe) and response.ok:
                            fault.probe(control, body, send, before=False)
                        if is_owner and fault.window != "index_source":
                            fault.observe_response(index, control, response)
                            if (
                                response.status_code == 200
                                and self.headers.get("X-Antfly-Statement-Participant")
                                == "1"
                                and fault.drop_first_vote_reply(
                                    index, control, response.content
                                )
                            ):
                                self.close_connection = True
                                return
                        if trace:
                            trace.mark(event, "owner_response", response)
                        if (
                            is_owner
                            and 200 <= response.status_code < 300
                            and (
                                fault.window
                                not in (
                                    "completion_commit_reply",
                                    "dag_source_commit_reply",
                                    "dag_source_cleanup_reply",
                                    "dag_source_seal_reply",
                                )
                                or (
                                    response.status_code == 201
                                    and response.headers.get(
                                        "X-Antfly-Catalog-Route-Fence-Ack"
                                    )
                                    == "1"
                                )
                            )
                            and (
                                fault.window != "guarded_adoption"
                                or response.status_code == 204
                            )
                            and fault.drop_reply(index, control)
                        ):
                            # The owner accepted the effect. Close without its
                            # successful reply so recovery sees an ambiguous
                            # outcome, not a rejected request.
                            if trace:
                                trace.mark(event, "reply_dropped")
                            self.close_connection = True
                            return
                        self.send_response(response.status_code)
                        for key, value in response.headers.items():
                            if key.lower() not in {
                                "connection",
                                "content-length",
                                "content-encoding",
                                "transfer-encoding",
                            }:
                                name = key.replace("\r", "").replace("\n", "")
                                field = value.replace("\r", "").replace("\n", "")
                                if name == key and field == value:
                                    self.send_header(name, field)
                        self.send_header("Content-Length", str(len(response.content)))
                        if is_owner:
                            self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(response.content)
                        if trace:
                            trace.mark(event, "reply_sent")
                except (
                    requests.RequestException,
                    BrokenPipeError,
                    ConnectionResetError,
                ) as exc:
                    if trace:
                        if isinstance(exc, requests.Timeout):
                            trace.mark(event, "owner_timeout")
                        elif isinstance(exc, requests.RequestException):
                            trace.mark(event, "owner_transport_error")
                        else:
                            trace.mark(event, "connection_lost")
                    # A killed owner or timed-out caller must experience a real
                    # ambiguous transport failure, not a fabricated success.
                    self.close_connection = True

            do_GET = forward
            do_POST = forward
            do_PUT = forward
            do_DELETE = forward

            def log_message(self, *args):
                pass

        return Proxy

    with ExitStack() as cleanup:
        urls = []
        for index in range(len(upstreams)):
            server = _OwnerProxyServer(("127.0.0.1", 0), handler(index))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            cleanup.callback(thread.join)
            cleanup.callback(server.server_close)
            cleanup.callback(server.shutdown)
            urls.append(f"http://127.0.0.1:{server.server_port}")
        original = backups.ThreeByThreeBackupCluster._data_command

        def command(cluster, index):
            if proxy_catalog:
                upstreams[:control_endpoints] = cluster.metadata_admin_urls
                destinations = dict(
                    zip(
                        cluster.metadata_admin_urls,
                        urls[:control_endpoints],
                        strict=True,
                    )
                )
                original_command = original(cluster, index)
                for i, option in enumerate(original_command[:-1]):
                    if option == "--metadata-api":
                        original_command[i + 1] = destinations[original_command[i + 1]]
                if proxy_raft:
                    peer = control_endpoints + index
                    upstreams[peer] = (
                        f"http://{cluster.host}:{cluster.data_raft_ports[index]}"
                    )
                    original_command.extend(["--raft-advertise-url", urls[peer]])
                return original_command
            result = original(cluster, index)
            if not peers_only:
                upstreams[index] = cluster.data_urls[index]
                result.extend(["--api-advertise-url", urls[index]])
            if proxy_raft:
                raft_index = index + control_endpoints
                upstreams[raft_index] = (
                    f"http://{cluster.host}:{cluster.data_raft_ports[index]}"
                )
                result.extend(["--raft-advertise-url", urls[raft_index]])
                # Use a realistic heartbeat interval through the Python test
                # proxy; 5ms stress ticks swamp scheduling and port budgets.
                set_command_option(result, "--raft-tick-ms", "50")
                set_command_option(result, "--control-tick-ms", "50")
            return result

        monkeypatch.setattr(backups.ThreeByThreeBackupCluster, "_data_command", command)
        if fault.window == "index_source":
            yield fault
            return
        try:
            yield fault
        finally:
            print(f"restore owner progress: {list(fault.owner_progress)}")
            print(f"online merge progress: {list(fault.merge_progress)}")
            if fault.resolution_evidence is not None:
                print(
                    "transaction owner evidence",
                    fault.resolution_evidence.snapshot(),
                    flush=True,
                )
            else:
                print(f"recent owner failures: {fault.failed_responses()}")
            print(
                f"restore owner timings (count/total/max seconds): {fault.owner_timings}"
            )


@pytest.fixture
def faulted_merge_cluster(owner_link_fault, three_by_three_backup_cluster):
    return three_by_three_backup_cluster


@backups.both_replication_backends
@pytest.mark.parametrize("owner_link_fault", ["pending_coordinator"], indirect=True)
def test_pending_coordinator_begin_confirms_original_batch(
    faulted_merge_cluster, owner_link_fault
):
    cluster = faulted_merge_cluster
    fault = owner_link_fault
    table = "pending_coordinator"
    rows = {"0:left": {"value": 7}, "z:right": {"value": 8}}
    with requests.Session() as session:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 2}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=2),
            timeout_s=90,
        ), cluster.debug_logs()
        with cluster.additional_data_frontend() as (ingress, _, gateway):
            for key in rows:
                assert backups._seed_cluster_docs_when_writable(
                    cluster,
                    session,
                    table,
                    {key + "-warm": {"value": 0}},
                    api_url=ingress,
                )
            # Issue exactly one public mutation, with no retained request key.
            response = session.post(
                f"{ingress}/tables/{table}/batch",
                json={"inserts": rows, "sync_level": "write"},
                timeout=40,
                allow_redirects=False,
            )
            assert gateway.poll() is None
            assert fault.reply_dropped.is_set(), response.status_code
            assert response.status_code == 201, (response.status_code, response.text)
            assert response.json()["inserted"] == len(rows)
            assert fault.phases == ["begin", "pending", "begin", "prepare"]
            assert len(fault.accepted) == 2 and fault.accepted[0] == fault.accepted[1]
            assert len(fault.transactions) == 1
            assert len(fault.prepared) == 2
        for key, expected in rows.items():
            actual = wait_until(
                lambda key=key: backups._lookup_doc_from_url(
                    session,
                    cluster.data_api_urls[1],
                    table,
                    key,
                    consistency="read_index",
                ),
                timeout_s=20,
            )
            assert actual == expected, cluster.debug_logs()


@backups.both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault",
    [
        "backup_shard_reply",
        "backup_pin_reply",
        "backup_release_reply",
        "backup_release_crash",
        "backup_export_crash",
        "backup_freeze_crash",
    ],
    indirect=True,
)
@pytest.mark.parametrize("backup_format", ["portable", "native"])
def test_backup_recovers_lost_owner_reply(
    faulted_merge_cluster, owner_link_fault, backup_format
):
    _exercise_backup_owner_reply(
        faulted_merge_cluster, owner_link_fault, backup_format, coordinator_role=None
    )


@backups.both_replication_backends
@pytest.mark.parametrize("owner_link_fault", ["backup_pin_reply"], indirect=True)
@pytest.mark.parametrize("coordinator_role", ["metadata", "data"])
def test_backup_checkpoint_dispatch(
    faulted_merge_cluster, owner_link_fault, coordinator_role
):
    """Resolve a lost seal acknowledgement through each public listener."""
    _exercise_backup_owner_reply(
        faulted_merge_cluster, owner_link_fault, "native", coordinator_role
    )


def _backup_freeze_retry_at(response):
    delay = precommit_batch_retry_delay(response)
    assert (
        delay is not None
        and "X-Antfly-Raft-Batch-Outcome" not in response.headers
        and "X-Antfly-Raft-Mutation-Outcome" not in response.headers
    ), (response.status_code, response.text)
    return time.monotonic() + delay


def _backup_freeze_batch(session, apis, table, mutation, *, timeout_s, ready_at=0):
    # Only a definite precommit refusal permits another probe. A 409 is
    # the freeze observation itself and must reach the caller immediately.
    deadline = time.monotonic() + timeout_s
    attempt = 0
    while True:
        assert ready_at < deadline, "backup freeze retry exceeds submission deadline"
        if (delay := ready_at - time.monotonic()) > 0:
            time.sleep(delay)
        remaining = deadline - time.monotonic()
        assert remaining > 0, "backup freeze submission timed out"
        api = apis[attempt % len(apis)]
        response = session.post(
            f"{api}/tables/{table}/batch",
            json=mutation,
            timeout=min(15, remaining),
            allow_redirects=False,
        )
        if response.status_code != 503:
            return api, response
        ready_at = _backup_freeze_retry_at(response)
        attempt += 1


def test_backup_freeze_batch_respects_backoff_and_reuses_frozen_gateway(monkeypatch):
    from unittest.mock import Mock

    now = 0.0

    def advance(delay):
        nonlocal now
        now += delay

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "sleep", advance)
    refused = requests.Response()
    refused.status_code = 503
    refused._content = (
        b'{"code":"transaction_precommit_read_unavailable",'
        b'"retryable":true,"retry_after_ms":1250}'
    )
    frozen = requests.Response()
    frozen.status_code = 409
    frozen._content = b'{"code":"integrity_topology_busy","retryable":true}'
    committed = requests.Response()
    committed.status_code = 201
    session = Mock(spec_set=["post"])
    session.post.side_effect = [refused, frozen, refused, committed]
    mutation = {"inserts": {"doc:2": {"title": "after cancellation"}}}
    apis = ("http://a", "http://b")
    api, blocked = _backup_freeze_batch(session, apis, "t", mutation, timeout_s=30)
    assert api == apis[1] and blocked is frozen and now == 1.25
    resume_at = _backup_freeze_retry_at(blocked)
    advance(0.25)  # Simulate cleanup consuming part of the backoff.
    _, resumed = _backup_freeze_batch(
        session, (api,), "t", mutation, timeout_s=15, ready_at=resume_at
    )
    assert resumed is committed and now == 3.5
    calls = session.post.call_args_list
    assert [c.args[0] for c in calls] == [
        f"{url}/tables/t/batch" for url in (apis[0], api, api, api)
    ]
    assert [c.kwargs["timeout"] for c in calls] == [15, 15, 14.25, 13]
    assert all(
        c.kwargs["json"] == mutation and not c.kwargs["allow_redirects"] for c in calls
    )


def test_backup_freeze_batch_never_replays_uncertain_or_expired_attempts(monkeypatch):
    from unittest.mock import Mock

    monkeypatch.setattr(time, "monotonic", lambda: 0.0)
    monkeypatch.setattr(time, "sleep", lambda _: pytest.fail("unexpected retry"))
    refusal = {"code": "transaction_precommit_read_unavailable", "retryable": True}
    for body in (
        b"write unavailable",
        {"retryable": True},
        refusal | {"transaction_id": "t"},
        refusal | {"mutation_outcome": "unknown"},
        refusal | {"catalog_receipt": {}},
        refusal | {"retry_after_ms": 30000},
    ):
        response = requests.Response()
        response.status_code = 503
        response._content = (
            body if isinstance(body, bytes) else json.dumps(body).encode()
        )
        session = Mock(spec_set=["post"])
        session.post.return_value = response
        with pytest.raises(AssertionError):
            _backup_freeze_batch(
                session, ("http://a", "http://b"), "t", {}, timeout_s=30
            )
        session.post.assert_called_once()


def _exercise_backup_owner_reply(
    cluster, owner_link_fault, backup_format, coordinator_role
):
    table = "lost_backup_reply"
    repository = cluster.root / "lost-reply-repository"
    repository.mkdir()
    request = {
        "backup_id": "lost-shard-reply",
        "location": backups._file_location(repository),
        "connection": backups.BACKUP_CONNECTION,
        "table_names": [table],
        "format": backup_format,
    }

    def artifact_contents(path):
        if backup_format == "portable":
            return path.read_bytes()
        return {
            item.relative_to(path): item.read_bytes()
            for item in path.rglob("*")
            if item.is_file()
        }

    unpublished = owner_link_fault.window == "backup_export_crash"
    frozen = owner_link_fault.window == "backup_freeze_crash"
    crash = frozen or unpublished or owner_link_fault.window == "backup_release_crash"
    pin = owner_link_fault.window != "backup_shard_reply"
    with requests.Session() as session, ExitStack() as stack:
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {"doc:1": {"title": "before lost reply"}}
        )

        # A non-voting ingress guarantees that the selected pin owner
        # is remote even when all three data voters host every shard.
        ingress = None
        if coordinator_role == "data" or (
            coordinator_role is None and pin and cluster.backend == "quepaxa"
        ):
            ingress, log, owner_link_fault.coordinator = stack.enter_context(
                cluster.additional_data_frontend()
            )

        def submit(body):
            for _ in range(3):
                if coordinator_role == "metadata":
                    owner = cluster.wait_for_metadata_work_owner(timeout_s=30)
                    url = cluster.metadata_public_urls[owner]
                else:
                    url = ingress or cluster.backup_url(timeout_s=30)
                if crash and not ingress:
                    owner_link_fault.coordinator = cluster.metadata_procs[
                        cluster.metadata_public_urls.index(url)
                    ]
                response = session.post(f"{url}/backup", json=body, timeout=30)
                if not backups._is_metadata_not_leader_response(response):
                    return response
            pytest.fail(cluster.debug_logs())

        aggregate_path = repository / "lost-shard-reply-cluster-metadata.json"
        if crash:
            owner_link_fault.replica_root = cluster.root
            with pytest.raises(requests.ConnectionError):
                submit(request)
            assert owner_link_fault.crashed.wait(10), cluster.debug_logs()
            assert owner_link_fault.coordinator.poll() is not None
            reservation = repository / ".antfly-cluster-reservation"

            # Simulate expiry on isolated fixture leases without changing
            # their generation identities or production lease durations.
            def expire(path):
                owner, deadline = path.read_bytes().splitlines()
                assert int(deadline) > time.time_ns()
                staged = path.with_name(path.name + ".expired")
                staged.write_bytes(owner + b"\n1\n")
                staged.replace(path)
                return owner

            if frozen:
                (index,) = owner_link_fault.observed()
                assert not owner_link_fault.seals
                assert not list(cluster.root.rglob("cohort-pin-*"))
                doc = {"title": "after cancellation"}
                mutation = {"inserts": {"doc:2": doc}, "sync_level": "write"}
                api, blocked = _backup_freeze_batch(
                    session, cluster.data_api_urls, table, mutation, timeout_s=30
                )
                assert blocked.status_code == 409, blocked.text
                assert blocked.json()["code"] == "integrity_topology_busy"
                resume_at = _backup_freeze_retry_at(blocked)
                owner_link_fault.heal()
                expire(reservation)
                node_id = cluster.data_node_ids[index]
                root = cluster.root / f"data-{node_id}-replicas"

                def cancelled():
                    markers = list(cluster.root.rglob("cohort-pin-*.released"))
                    return (
                        len(markers) == 1
                        and markers[0].is_relative_to(root)
                        and markers[0].read_bytes() == bytes(32)
                    )

                assert wait_until(cancelled, timeout_s=30), cluster.debug_logs()
                assert not aggregate_path.exists()
                assert not reservation.exists()
                # Reuse only the gateway that demonstrated the freeze.
                _, resumed = _backup_freeze_batch(
                    session, (api,), table, mutation, timeout_s=15, ready_at=resume_at
                )
                assert resumed.status_code == 201, resumed.text
                assert resumed.json()["status"] == "committed"
                assert resumed.json()["inserted"] == 1
                assert (
                    backups._lookup_doc_from_url(
                        session, api, table, "doc:2", consistency="read_index"
                    )
                    == doc
                )
                return
            if unpublished:
                assert not aggregate_path.exists()
                ((_, export, accepted),) = owner_link_fault.replies
                snapshot = repository / accepted["shards"][0]["snapshot_path"]
                saved = artifact_contents(snapshot)
                assert saved
                writer = repository / f"{export['backup_id']}-writer-lease"

                attempt = expire(reservation)
                assert wait_until(
                    lambda: reservation.read_bytes().startswith(
                        b"antfly-cleanup:" + attempt + b"\n"
                    ),
                    timeout_s=30,
                ), cluster.debug_logs()
                assert artifact_contents(snapshot) == saved
                assert owner_link_fault.live_pin.is_dir()
                expire(writer)
            else:
                committed = aggregate_path.read_bytes()
            assert owner_link_fault.live_pin is not None
            owner_link_fault.heal()
        else:
            owner_link_fault.heal_with_lost_reply()
            response = submit(request)
            assert owner_link_fault.reply_dropped.is_set(), (
                response.text,
                backups._read_log_tail(log) if ingress else cluster.debug_logs(),
            )
            assert response.status_code == 200, (
                response.text,
                backups._read_log_tail(log) if ingress else cluster.debug_logs(),
            )
            outcome = backups._check_response(response)
        if pin:
            if crash:
                index, handle = owner_link_fault.seals[0]
                assert owner_link_fault.observed() == {index}
            else:
                assert outcome["status"] == "completed", outcome
                first = owner_link_fault.replies[0]
                index = first[0]
                if owner_link_fault.window == "backup_pin_reply":
                    _, replay = owner_link_fault.replies
                    assert first == replay, (
                        "pin retry changed the source, fence or handle"
                    )
                    handle = first[2]
                else:
                    handle = first[1]["release"]

            assert owner_link_fault.seals[0] == (index, handle)
            node_id = cluster.data_node_ids[index]
            owner_root = cluster.root / f"data-{node_id}-replicas"

            # Only the node that supplied the pin may reclaim it. Check the
            # durable release digest even if its acknowledgement was lost.
            def released():
                markers = list(cluster.root.rglob("cohort-pin-*.released"))
                return (
                    len(markers) == 1
                    and (
                        not crash
                        or markers[0].with_suffix("") == owner_link_fault.live_pin
                    )
                    and markers[0].is_relative_to(owner_root)
                    and markers[0].read_bytes() == bytes(handle["digest"])
                    and not markers[0].with_suffix("").exists()
                )

            assert wait_until(released, timeout_s=30), (
                owner_link_fault.live_pin,
                [
                    (path, path.read_bytes().hex())
                    for path in cluster.root.rglob("cohort-pin-*.released")
                ],
                owner_link_fault.replies,
                cluster.debug_logs(),
            )
            if unpublished:
                assert not snapshot.exists()
                assert not aggregate_path.exists()
                assert not reservation.exists()
                return
            if crash:
                assert aggregate_path.read_bytes() == committed
            aggregate = json.loads(aggregate_path.read_bytes())
            (published,) = aggregate["tables"]
            manifest = json.loads(
                (
                    repository / f"{published['table_backup_id']}-metadata.json"
                ).read_bytes()
            )
            (shard,) = manifest["shards"]
            assert manifest["format"] == backup_format
            assert artifact_contents(repository / shard["snapshot_path"])
            return

        assert outcome["status"] == "ambiguous", outcome
        (entry,) = outcome["tables"]
        assert (
            entry["code"] == "backup_outcome_ambiguous" and entry["retryable"] is False
        ), entry
        ((_, _, accepted),) = owner_link_fault.replies
        snapshot = repository / accepted["shards"][0]["snapshot_path"]
        saved = artifact_contents(snapshot)
        assert saved and entry["artifact_backup_id"] in str(snapshot)
        assert not (repository / "lost-shard-reply-cluster-metadata.json").exists()

        # An independent request cannot take the repository while the
        # original publisher's outcome remains unresolved.
        competing = submit({**request, "backup_id": "competing-backup"})
        assert competing.status_code == 409, competing.text
        assert artifact_contents(snapshot) == saved
        assert not (repository / "competing-backup-cluster-metadata.json").exists()


@pytest.fixture
def cdc_replication_spool(monkeypatch, tmp_path):
    original = backups.ThreeByThreeBackupCluster._write_config

    def configure(cluster):
        original(cluster)
        directory = tmp_path / "replication-spool"
        directory.mkdir()
        namespace = subprocess.check_output(
            [cluster.binary, "storage", "provision-pgwire-spool", str(directory)],
            text=True,
            timeout=10,
        ).strip()
        config = json.loads(cluster.config_path.read_text())
        config["pgwire"] = {
            "replication_spool": {"directory": str(directory), "namespace": namespace}
        }
        cluster.config_path.write_text(json.dumps(config))

    monkeypatch.setattr(backups.ThreeByThreeBackupCluster, "_write_config", configure)


@pytest.fixture
def cdc_merge_cluster(
    cdc_replication_spool,
    owner_link_fault,
    pg_cdc_source,
    three_by_three_backup_cluster,
):
    return three_by_three_backup_cluster


@backups.both_replication_backends
@pytest.mark.parametrize("require_exact", [True, False], ids=["exact", "default"])
def test_native_cdc_snapshot_and_stream_survive_cold_metadata_quorum(
    cdc_replication_spool, pg_cdc_source, three_by_three_backup_cluster, require_exact
):
    cluster = three_by_three_backup_cluster
    table = f"native_cdc_{time.time_ns()}"
    provider = pg_cdc_source["table_name"]
    source = {
        "type": "postgres",
        "dsn": cdc._pg_dsn(),
        "postgres_table": provider,
        "key_template": "id",
        "slot_name": pg_cdc_source["slot_name"],
        "publication_name": pg_cdc_source["publication_name"],
        "on_delete": [{"op": "$delete_document"}],
    }
    if require_exact:
        source["require_exact_cutover"] = True
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        published = backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "replication_sources": [source]}
        )
        assert published["statement_ready"] is True
        [registered] = published["replication_sources"]
        assert registered["slot_name"] == source["slot_name"]
        assert registered["publication_name"] == source["publication_name"]
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()

        def has_name(key, name):
            for url in cluster.data_api_urls[:2]:
                try:
                    document = backups._lookup_doc_from_url(
                        session, url, table, key, timeout_s=3
                    )
                except (requests.ConnectionError, requests.Timeout):
                    continue
                if document and document.get("name") == name:
                    return True
            return False

        assert wait_until(lambda: has_name("user-1", "Alice"), timeout_s=120), (
            cluster.debug_logs()
        )
        cdc._run_psql(
            f"insert into {provider} (id, name, tier) values ('user-2', 'Bob', 'gold');"
        )
        assert wait_until(lambda: has_name("user-2", "Bob"), timeout_s=75), (
            cluster.debug_logs()
        )

        def projected_change():
            for snapshot in cluster.metadata_snapshots(annotate_names=False):
                if snapshot is None:
                    continue
                for row in snapshot.get("replication_source_statuses", []):
                    if (
                        int(row["table_id"]) == cluster.table_ids[table]
                        and row["source_ordinal"] == 0
                        and row.get("last_source_commit_at_ms", 0) > 0
                        and row.get("last_change_applied_at_ms", 0) > 0
                    ):
                        return (
                            row["last_source_commit_at_ms"],
                            row["last_change_applied_at_ms"],
                        )
            return None

        # Wait for the checkpoint itself, since the row can be visible first.
        before = wait_until(projected_change, timeout_s=60, interval_s=0.5)
        assert before, cluster.debug_logs()
        cluster.restart_cold_majority(metadata=True, voters=(0, 1))
        assert wait_until(
            lambda: projected_change() == before, timeout_s=60, interval_s=0.5
        ), cluster.debug_logs()
        cdc._run_psql(f"update {provider} set name = 'Robert' where id = 'user-2';")
        assert wait_until(lambda: has_name("user-2", "Robert"), timeout_s=80), (
            cluster.debug_logs()
        )

        def update_projected():
            after = projected_change()
            return after and after[0] > before[0] and after[1] >= before[1]

        assert wait_until(update_projected, timeout_s=60, interval_s=0.5), (
            cluster.debug_logs()
        )
        cdc._run_psql(f"delete from {provider} where id = 'user-2';")

        def deleted():
            for url in cluster.data_api_urls[:2]:
                documents = f"{url}/tables/{table}/documents"
                try:
                    removed = session.get(f"{documents}/user-2", timeout=3)
                    survivor = session.get(f"{documents}/user-1", timeout=3)
                except (requests.ConnectionError, requests.Timeout):
                    continue
                if (
                    removed.status_code == 404
                    and survivor.status_code == 200
                    and survivor.json().get("name") == "Alice"
                ):
                    return True
            return False

        assert wait_until(deleted, timeout_s=80), cluster.debug_logs()


@backups._replication_backends(shared_document_artifacts=True)
def test_hosted_lake_commit_outcome_survives_cold_quorums(
    three_by_three_backup_cluster, tmp_path
):
    cluster = three_by_three_backup_cluster
    table = f"lake_replay_{time.time_ns()}"
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backups._create_cluster_table_when_admitted(
            cluster, session, table, cdc._writable_iceberg_table(tmp_path / "warehouse")
        )
        path = f"/tables/{table}"
        created = session.post(
            cluster.data_api_urls[0] + path + "/lake/catalog",
            json=cdc._initialize_iceberg_catalog(),
            timeout=15,
        )
        assert created.status_code == 200, created.text
        receipt = created.json()
        assert receipt["state"] == "lake_committed", receipt
        assert receipt["commit_id"] == "initialize"

        def update(commit_id, previous, owner):
            return {
                "commit_id": commit_id,
                "expected_metadata_location": previous,
                "requirements": [],
                "updates": [{"action": "set-properties", "updates": {"owner": owner}}],
            }

        commits = cluster.data_api_urls[0] + path + "/lake/commits"
        original = update("assign", receipt["metadata_location"], "first")
        response = session.post(commits, json=original, timeout=10)
        assert response.status_code == 200, response.text
        first = response.json()
        digest = first["request_hash"]
        assert first["state"] == "lake_committed" and len(digest) == 64
        # Advance the catalog before resolving the earlier lost reply.
        response = session.post(
            commits,
            json=update("replace", first["metadata_location"], "second"),
            timeout=10,
        )
        assert response.status_code == 200, response.text
        current = response.json()
        assert current["metadata_location"] != first["metadata_location"]

        def verify(gateway):
            base = cluster.data_api_urls[gateway] + path
            outcome = base + "/lake/commits/assign"
            wrong = ("1" if digest[0] == "0" else "0") + digest[1:]
            conflict = session.get(outcome, params={"request_hash": wrong}, timeout=10)
            assert conflict.status_code == 409, conflict.text
            assert "LakeCommitIdReused" in conflict.text
            resolved = session.get(outcome, params={"request_hash": digest}, timeout=10)
            assert resolved.status_code == 200, resolved.text
            assert resolved.json() == {
                "state": "committed",
                "commit_id": "assign",
                "request_hash": digest,
            }
            replay = session.post(base + "/lake/commits", json=original, timeout=10)
            assert replay.status_code == 200, replay.text
            assert replay.json() == first
            changed = update("assign", receipt["metadata_location"], "other")
            rejected = session.post(base + "/lake/commits", json=changed, timeout=10)
            assert rejected.status_code == 409, rejected.text
            assert "LakeCommitIdReused" in rejected.text
            loaded = session.get(base + "/lake/catalog", timeout=10)
            assert loaded.status_code == 200, loaded.text
            assert loaded.json()["metadata_location"] == current["metadata_location"]
            assert loaded.json()["metadata"]["properties"]["owner"] == "second"
            managed = session.get(base + "/sources/managed", timeout=10)
            assert managed.status_code == 200, managed.text
            assert managed.json()["cdc_supported"]
            return managed.json()["table_id"]

        identity = verify(0)
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        assert verify(1) == identity

        # Replay one accepted change through the other surviving gateway.
        # A new WAL position would apply the batch twice.
        change = {
            "batch_id": "insert-one",
            "source": "hosted",
            "epoch": "1",
            "checkpoint": "1",
            "key_fields": ["id"],
            "changes": [
                {"op": "upsert", "row": {"id": "1", "name": "Alice", "tier": "gold"}}
            ],
        }

        def accept(gateway):
            url = cluster.data_api_urls[gateway] + path + "/lake/changes"
            result = session.post(url, json=change, timeout=15)
            assert result.status_code == 202, result.text
            assert result.json()["state"] == "accepted", result.text
            return result.json()["read_receipt"]

        accepted = accept(1)
        assert accepted["wal_lsn"] > 0
        assert accept(2) == accepted
        base = cluster.data_api_urls[2]
        maintenance = session.post(
            base + path + "/lake/maintenance", json={"action": "status"}, timeout=10
        )
        assert maintenance.status_code == 200, maintenance.text
        assert "policy" in maintenance.json()

        def visible():
            result = session.post(
                base + "/sql",
                json={"statement": f"SELECT id, name FROM {table} ORDER BY id"},
                timeout=5,
            )
            if result.status_code == 503:
                return False
            assert result.status_code == 200, result.text
            rows = result.json()["rows"]
            assert rows in ([], [["1", "Alice"]]), rows
            return bool(rows)

        assert wait_until(visible, timeout_s=60), cluster.debug_logs()


@backups._replication_backends(shared_document_artifacts=True)
def test_hosted_iceberg_cdc_recovers_after_cold_metadata_majority(
    cdc_replication_spool, pg_cdc_source, three_by_three_backup_cluster, tmp_path
):
    cluster = three_by_three_backup_cluster
    table = f"lake_cdc_{time.time_ns()}"
    provider = pg_cdc_source["table_name"]
    cdc._run_psql(f"alter table {provider} replica identity full")

    with requests.Session() as session:
        session.headers["Connection"] = "close"
        base = cluster.data_api_urls[0]
        table_url = f"{base}/tables/{table}"

        def call(method, path, **kwargs):
            response = session.request(method, path, timeout=15, **kwargs)
            assert response.ok, (
                response.status_code,
                response.text,
                cluster.debug_logs(),
            )
            return response.json()

        backups._create_cluster_table_when_admitted(
            cluster, session, table, cdc._writable_iceberg_table(tmp_path / "warehouse")
        )
        call(
            "POST", f"{table_url}/lake/catalog", json=cdc._initialize_iceberg_catalog()
        )
        managed_url = f"{table_url}/sources/managed"
        managed = call("GET", managed_url)
        assert managed["cdc_supported"], managed
        call(
            "POST",
            managed_url,
            json={
                "table_id": managed["table_id"],
                "expected_sources_hash": managed["sources_hash"],
                "replication_sources": [
                    {
                        "type": "postgres",
                        "dsn": cdc._pg_dsn(),
                        "postgres_table": provider,
                        "key_template": "id",
                        "slot_name": pg_cdc_source["slot_name"],
                        "publication_name": pg_cdc_source["publication_name"],
                    }
                ],
            },
        )

        def committed_rows(expected):
            try:
                response = session.post(
                    f"{base}/sql",
                    json={"statement": f"SELECT id, name FROM {table} ORDER BY id"},
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                return False
            return response.ok and response.json().get("rows") == expected

        assert wait_until(
            lambda: committed_rows([["user-1", "Alice"]]), timeout_s=90
        ), cluster.debug_logs()
        capture = call("GET", f"{table_url}/lake/catalog")["metadata"]["properties"]
        checkpoint = capture["antfly.cdc.bootstrap-cut"]
        assert checkpoint == capture["antfly.cdc.checkpoint"]

        cluster.restart_cold_majority(metadata=True, voters=(0, 1))
        cdc._run_psql(
            f"insert into {provider} (id, name, tier) values ('user-2', 'Bob', 'gold');"
        )
        assert wait_until(
            lambda: committed_rows([["user-1", "Alice"], ["user-2", "Bob"]]),
            timeout_s=90,
        ), cluster.debug_logs()
        recovered = call("GET", f"{table_url}/lake/catalog")["metadata"]["properties"]
        assert recovered["antfly.cdc.bootstrap-cut"] == checkpoint
        assert recovered["antfly.cdc.checkpoint"] != checkpoint

        cdc._run_psql(
            f"begin; update {provider} set name = 'Robert' where id = 'user-2'; "
            f"delete from {provider} where id = 'user-1'; commit;"
        )
        assert wait_until(
            lambda: committed_rows([["user-2", "Robert"]]), timeout_s=90
        ), cluster.debug_logs()
        final = call("GET", f"{table_url}/lake/catalog")["metadata"]["properties"]
        assert final["antfly.cdc.bootstrap-cut"] == checkpoint
        assert final["antfly.cdc.checkpoint"] != recovered["antfly.cdc.checkpoint"]

        before_reseed = call("GET", managed_url)
        admin_index = 0
        if cluster.backend == "raft":
            leader = cluster.metadata_stable_leader_id(timeout_s=20)
            assert leader is not None, cluster.debug_logs()
            admin_index = leader - 1
        snapshot = cluster.metadata_snapshot(admin_index, request_timeout_s=5)
        physical = next(
            row["name"]
            for row in snapshot["tables"]
            if int(row["table_id"]) == int(managed["table_id"])
        )
        reseed = session.post(
            f"{cluster.metadata_admin_urls[admin_index]}/internal/v1/tables/"
            f"{quote(physical, safe='')}/replication-sources/0/reseed-exact-cutover",
            headers=backups.internal_service_headers(),
            timeout=15,
        )
        assert reseed.status_code == 405, (reseed.text, cluster.debug_logs())
        after_reseed = call("GET", managed_url)
        assert after_reseed["sources_hash"] == before_reseed["sources_hash"]
        assert (
            after_reseed["progress"][0]["cutover_authority_id"]
            == before_reseed["progress"][0]["cutover_authority_id"]
        )
        cdc._run_psql(
            f"insert into {provider} (id, name, tier) values ('user-3', 'Carol', 'gold');"
        )
        assert wait_until(
            lambda: committed_rows([["user-2", "Robert"], ["user-3", "Carol"]]),
            timeout_s=90,
        ), cluster.debug_logs()


@backups.both_replication_backends
def test_native_cdc_reseed_rotates_hosted_provider(
    cdc_replication_spool, pg_cdc_source, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    table = f"native_cdc_reseed_{time.time_ns()}"
    provider = pg_cdc_source["table_name"]
    source = {
        "type": "postgres",
        "dsn": cdc._pg_dsn(),
        "postgres_table": provider,
        "key_template": "id",
        "slot_name": pg_cdc_source["slot_name"],
        "publication_name": pg_cdc_source["publication_name"],
        "require_exact_cutover": True,
    }
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 1, "replication_sources": [source]}
        )
        table_id = cluster.table_ids[table]
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        ), cluster.debug_logs()

        def catalog_view():
            for index in range(len(cluster.metadata_admin_urls)):
                try:
                    return index, cluster.metadata_snapshot(index, request_timeout_s=3)
                except (requests.ConnectionError, requests.Timeout, AssertionError):
                    continue
            return None

        def checkpoint():
            view = catalog_view()
            if view is None:
                return None
            index, snapshot = view
            for row in snapshot.get("replication_source_statuses", []):
                if int(row["table_id"]) == table_id and row.get(
                    "accepted_stream_checkpoint"
                ):
                    physical = next(
                        item["name"]
                        for item in snapshot["tables"]
                        if int(item["table_id"]) == table_id
                    )
                    return index, physical, row
            return None

        before = wait_until(checkpoint, timeout_s=120)
        assert before, cluster.debug_logs()
        index, physical, status = before
        if cluster.backend == "raft":
            leader = cluster.metadata_stable_leader_id(timeout_s=20)
            assert leader is not None, cluster.debug_logs()
            index = leader - 1
        reply = session.post(
            f"{cluster.metadata_admin_urls[index]}/internal/v1/tables/"
            f"{quote(physical, safe='')}/replication-sources/0/reseed-exact-cutover",
            headers=backups.internal_service_headers(),
            timeout=30,
        )
        assert reply.status_code == 202, (
            reply.status_code,
            reply.text[:160],
            cluster.debug_logs(),
        )
        replacement = reply.json()
        assert replacement["slot_name"] != status["slot_name"]
        assert replacement["publication_name"] != status["publication_name"]
        pg_cdc_source["cleanup_slot_names"].append(replacement["slot_name"])
        pg_cdc_source["cleanup_publication_names"].append(
            replacement["publication_name"]
        )

        def rotated():
            current = checkpoint()
            return (
                current is not None
                and current[2]["cutover_authority_id"] != status["cutover_authority_id"]
            )

        assert wait_until(rotated, timeout_s=120), cluster.debug_logs()
        cdc._run_psql(f"update {provider} set name = 'Alicia' where id = 'user-1';")

        def streamed():
            for url in cluster.data_api_urls[:2]:
                try:
                    row = backups._lookup_doc_from_url(
                        session, url, table, "user-1", timeout_s=3
                    )
                except (requests.ConnectionError, requests.Timeout):
                    continue
                if row and row.get("name") == "Alicia":
                    return True
            return False

        assert wait_until(streamed, timeout_s=75), cluster.debug_logs()


@pytest.mark.parametrize(
    "owner_link_fault",
    ["cdc_begin", "cdc_chunk", "cdc_seal", "cdc_accepted"],
    indirect=True,
)
@backups.both_replication_backends
def test_native_cdc_upload_survives_checkpoint_owner_merge(
    cdc_merge_cluster, pg_cdc_source, owner_link_fault
):
    cluster = cdc_merge_cluster
    fault = owner_link_fault
    table = f"cdc_merge_{time.time_ns()}"
    provider = pg_cdc_source["table_name"]
    source = {
        "type": "postgres",
        "dsn": cdc._pg_dsn(),
        "postgres_table": provider,
        "key_template": "id",
        "slot_name": pg_cdc_source["slot_name"],
        "publication_name": pg_cdc_source["publication_name"],
        "require_exact_cutover": True,
    }
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 3, "replication_sources": [source]}
        )
        table_id = cluster.table_ids[table]
        assert wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        ), cluster.debug_logs()

        def coordinator_index(timeout_s):
            if cluster.backend == "quepaxa":
                index = wait_until(
                    cluster.quepaxa_metadata_work_owner_once,
                    timeout_s=timeout_s,
                    ready_when=lambda value: value is not None,
                )
                assert index is not None, cluster.debug_logs()
                return index
            leader = cluster.metadata_stable_leader_id(timeout_s=timeout_s)
            assert leader is not None, cluster.debug_logs()
            return leader - 1

        def topology_during_recovery():
            # Each poll observes one complete cut from the current worker.
            # A missed read after a coordinator restart proves no progress.
            try:
                return cluster.metadata_snapshot(
                    coordinator_index(10), request_timeout_s=3
                )
            except (requests.ConnectionError, requests.Timeout):
                cluster.assert_processes_alive()
                return None

        def checkpoint(view=None):
            if view is None:
                view = topology_during_recovery()
            if view is None:
                return None
            for status in view.get("replication_source_statuses", []):
                if int(status["table_id"]) == table_id:
                    return status.get("accepted_stream_checkpoint")
            return None

        before = wait_until(checkpoint, timeout_s=120, interval_s=0.5)
        assert before, cluster.debug_logs()

        # The bootstrap's final cleanup must finish before the proxy arms.
        def current_document(key):
            for url in cluster.data_api_urls:
                document = backups._lookup_doc_from_url(
                    session, url, table, key, timeout_s=3
                )
                if document is not None:
                    return document
            return None

        assert wait_until(lambda: current_document("user-1"), timeout_s=45), (
            cluster.debug_logs()
        )
        with fault.lock:
            fault.armed = True
        cdc._run_psql(f"""
            INSERT INTO {provider} (id, name, tier)
            SELECT 'fault-' || i, repeat('x', 280000), 'gold'
            FROM generate_series(1, 6) AS i
        """)
        if not fault.reply_dropped.wait(90):
            with fault.lock:
                uploads = list(fault.upload_observations)
            pytest.fail(
                f"upload replies={uploads} checkpoint_advanced={checkpoint() != before} "
                f"row_delivered={current_document('fault-1') is not None}\n"
                f"{cluster.debug_logs()}"
            )
        owner = fault.original["source_owner"]
        donor = int(owner["group_id"])
        view = wait_until(topology_during_recovery, timeout_s=30)
        assert view, cluster.debug_logs()
        ranges = sorted(
            (row for row in view["ranges"] if int(row["table_id"]) == table_id),
            key=lambda row: row["start_key"],
        )
        donor_index = next(
            i for i, row in enumerate(ranges) if int(row["group_id"]) == donor
        )
        receiver = int(
            ranges[
                donor_index + 1 if donor_index + 1 < len(ranges) else donor_index - 1
            ]["group_id"]
        )
        target = next(row for row in view["tables"] if int(row["table_id"]) == table_id)
        physical = target["name"]
        statement_merge = target.get("statement_timeline") is not None
        next_route = coordinator_index(30)

        def submit_merge(remaining):
            nonlocal next_route
            route = next_route % len(cluster.metadata_admin_urls)
            next_route += 1
            return session.post(
                f"{cluster.metadata_admin_urls[route]}/internal/v1/tables/{quote(physical, safe='')}/merge",
                headers=backups.internal_service_headers(),
                json={
                    "donor_group_id": donor,
                    "receiver_group_id": receiver,
                    "allow_doc_identity_reassignment": True,
                },
                timeout=min(20, remaining),
            )

        merge_progress = {}

        def active_merge(view):
            for merge in view["merge_transitions"]:
                if (
                    int(merge["donor_group_id"]) != donor
                    or int(merge["receiver_group_id"]) != receiver
                ):
                    continue
                merge_progress.update(
                    phase=merge["phase"],
                    online_phase=(merge.get("online") or {}).get("phase"),
                    rollback_reason=merge.get("rollback_reason"),
                )
                assert merge["phase"] not in ("rolling_back", "rolled_back"), (
                    f"{merge_progress}\n{cluster.debug_logs()}"
                )
                return merge
            return None

        def observe_merge(remaining):
            nonlocal next_route
            route = next_route % len(cluster.metadata_admin_urls)
            next_route += 1
            observed = cluster.metadata_snapshot(
                route, request_timeout_s=min(2, remaining)
            )
            return active_merge(observed) is not None

        backups._admit_metadata_transition(submit_merge, observe_merge, timeout_s=45)
        coordinator = coordinator_index(20)
        cluster.metadata_procs[coordinator].kill()
        cluster.metadata_procs[coordinator].wait(timeout=10)
        cluster.restart_crashed_node(metadata=True, index=coordinator)
        with fault.lock:
            fault.merge_permitted = True

        if fault.window == "cdc_accepted":

            def transfer_pending():
                binding = fault.wire_bytes(fault.original["command"]["spec"]["binding"])
                with fault.lock:
                    actor = fault.source_scopes.get(binding)
                if actor is None:
                    return False
                assert int(actor["actor_table_id"]) == table_id
                query = actor | {
                    "metadata_group_id": owner["metadata_group_id"],
                    "metadata_incarnation": owner["metadata_incarnation"],
                    "minimum_applied_index": 1,
                }
                try:
                    result = session.post(
                        cluster.metadata_admin_urls[coordinator_index(10)]
                        + "/internal/v1/catalog/source-scope-capture-v1",
                        headers=backups.internal_service_headers()
                        | {"X-Antfly-Routing-Remaining-Ms": "1500"},
                        json={"version": 1, "query": query},
                        timeout=3,
                    )
                except (requests.ConnectionError, requests.Timeout):
                    cluster.assert_processes_alive()
                    return False
                if result.status_code in (409, 503, 504):
                    return False
                assert result.status_code == 200, result.text
                assert (
                    result.headers["X-Antfly-Source-Scope-Capture"] == "read-index-v1"
                )
                snapshot = result.json()["snapshot"]
                assert snapshot["spec"]["source_id"] == actor["source_id"]
                return snapshot.get("checkpoint_transfer", False)

            def draining():
                view = topology_during_recovery()
                if view is None:
                    return False
                merge = active_merge(view)
                if merge is None:
                    return False
                # Statement merges hold the prepare row while the accepted
                # source transaction drains. Online merges reach the tail.
                if statement_merge:
                    return (
                        merge["phase"] == "prepare"
                        and merge.get("online") is None
                        and merge.get("rollback_reason") is None
                        # Prepare alone only proves merge admission. Hold the
                        # fault until the actor has ordered its transfer.
                        and transfer_pending()
                    )
                return (merge.get("online") or {}).get("phase") == "tail"

            assert wait_until(draining, timeout_s=90, interval_s=0.5), (
                f"{merge_progress} {fault.failed_responses()}\n{cluster.debug_logs()}"
            )
            fault.heal()

        def cutover():
            view = topology_during_recovery()
            if view is None:
                return False
            active_merge(view)
            routes = {
                int(row["group_id"])
                for row in view["ranges"]
                if int(row["table_id"]) == table_id
            }
            merge_progress["routes"] = sorted(routes)
            return donor not in routes and receiver in routes

        assert wait_until(cutover, timeout_s=120, interval_s=0.5), (
            f"{merge_progress} {fault.failed_responses()}\n{cluster.debug_logs()}"
        )
        assert fault.reclaimed.wait(60), cluster.debug_logs()
        after = wait_until(
            lambda: value if (value := checkpoint()) and value != before else None,
            timeout_s=90,
        )
        assert after, cluster.debug_logs()
        for i in range(1, 7):
            assert wait_until(lambda: current_document(f"fault-{i}"), timeout_s=10) == {
                "id": f"fault-{i}",
                "name": "x" * 280000,
                "tier": "gold",
            }
        if fault.window != "cdc_accepted":
            replacement = fault.replacement
            assert replacement is not None, (
                f"upload replies={list(fault.upload_observations)} "
                f"transactions={list(fault.source_transaction_observations)} "
                f"committed={list(fault.committed_transactions)} "
                f"original_token={fault.upload_token(fault.original)}\n"
                f"{cluster.debug_logs()}"
            )
            assert int(replacement["source_owner"]["group_id"]) == receiver
            assert (
                replacement["command"]["spec"]["domain"]
                == fault.original["command"]["spec"]["domain"]
            )
        else:
            assert fault.replacement is None, cluster.debug_logs()
        # Bypass the fault proxy to replay the old worker's exact command
        # against the original store with its original route authorization.
        donor_index, stale_fence = fault.original["_replay_target"]
        assert stale_fence is not None
        stale_request = {
            key: value
            for key, value in fault.original.items()
            if not key.startswith("_")
        }
        stale_headers = backups.internal_service_headers() | {
            "X-Antfly-Catalog-Route-Fence": stale_fence,
            "X-Antfly-Catalog-Route-Deadline-Ms": "1000",
        }

        stale_reply = None

        def merge_finished():
            state = topology_during_recovery()
            if state is None:
                return False
            merge_progress["donor_placements"] = [
                (placement["record"]["local_node_id"], placement["serving_state"])
                for placement in state["placement_intents"]
                if int(placement["record"]["group_id"]) == donor
            ]
            if merge := active_merge(state):
                return merge["phase"] == "finalized"
            # Metadata can collect the terminal transition before this poll.
            # Cutover and reclamation have already been observed, so require
            # the retired donor's placement to be gone as well.
            merge_progress["phase"] = None
            return not merge_progress["donor_placements"]

        def stale_worker_rejected():
            nonlocal stale_reply
            response = session.post(
                cluster.data_urls[donor_index] + fault.original["_fault_path"],
                headers=stale_headers,
                json=stale_request,
                timeout=3,
            )
            stale_reply = response.status_code
            assert response.status_code in (409, 503), response.text
            # The owner can already be retired by the time this replay
            # arrives. Its durable reclamation receipt was observed above.
            return response.status_code == 409 or merge_finished()

        assert wait_until(stale_worker_rejected, timeout_s=20), (
            f"stale replay status={stale_reply}, merge={merge_progress}\n"
            f"{cluster.debug_logs()}"
        )
        after_replay = wait_until(topology_during_recovery, timeout_s=20)
        assert after_replay and checkpoint(after_replay) == after, cluster.debug_logs()
        with fault.lock:
            original_token = fault.upload_token(fault.original)
            original_commits = fault.committed_transactions.get(original_token, set())
            if fault.window == "cdc_accepted":
                assert len(original_commits) == 1, fault.committed_transactions
            else:
                assert not original_commits, fault.committed_transactions
                replacement_token = fault.upload_token(replacement)
                assert (
                    len(fault.committed_transactions.get(replacement_token, ())) == 1
                ), fault.committed_transactions
        cdc._run_psql(f"""
            INSERT INTO {provider} (id, name, tier)
            VALUES ('after-cutover', 'continued', 'gold')
        """)
        assert wait_until(lambda: current_document("after-cutover"), timeout_s=30) == {
            "id": "after-cutover",
            "name": "continued",
            "tier": "gold",
        }
        assert wait_until(
            lambda: (current := checkpoint()) and current != after, timeout_s=30
        ), cluster.debug_logs()

        if not wait_until(merge_finished, timeout_s=60):
            state = topology_during_recovery()
            assert state, cluster.debug_logs()
            donor_placements = [
                placement
                for placement in state["placement_intents"]
                if int(placement["record"]["group_id"]) == donor
            ]
            donor_reports = [
                (store["store_id"], store["health_class"], report)
                for store in state["stores"]
                for report in store.get("group_statuses") or []
                if int(report["group_id"]) == donor
            ]
            pytest.fail(
                f"Donor placements: {donor_placements}\n"
                f"Donor Raft reports: {donor_reports}\n"
                f"Owner failures: {fault.failed_responses()}\n{cluster.debug_logs()}"
            )


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft"}, id="raft"),
        backups._quepaxa_backend(),
        backups._quepaxa_backend(test_id="quepaxa-five", data_voters=5),
    ],
    indirect=True,
)
@pytest.mark.parametrize(
    "owner_link_fault", [pytest.param("successor", id="release")], indirect=True
)
def test_online_merge_recovers_cold_donor_after_cutover(
    faulted_merge_cluster, owner_link_fault
):
    cluster = faulted_merge_cluster
    fault = owner_link_fault
    data_voters = len(cluster.data_procs)
    restarted = 3 if data_voters == 5 else data_voters
    offline_data = tuple(range(restarted, data_voters))
    documents = {
        "0:large": {"title": "immutable source", "payload": "x" * (2 * 1024 * 1024)},
        "0:small": {"title": "source companion", "counter": 0},
        "8:base": {"title": "receiver base", "counter": 0},
        "z:untouched": {"title": "unrelated range"},
    }
    keys = ("0:small", "8:base")
    request_headers = {}

    def update_counter(session, api_url, table_name, key, value):
        return session.post(
            f"{api_url}/tables/{table_name}/batch",
            headers=request_headers[key],
            json={
                "sync_level": "write",
                "transforms": [
                    {
                        "key": key,
                        "operations": [
                            {"op": "$set", "path": "counter", "value": value}
                        ],
                    }
                ],
            },
            timeout=30,
        )

    def prepare_cut(cluster, session, table_name, documents):
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
        ranges = sorted(
            (
                record
                for record in snapshot["ranges"]
                if int(record["table_id"]) == cluster.table_ids[table_name]
            ),
            key=lambda record: record["start_key"],
        )
        assert len(ranges) == 3, ranges
        fault.arm(cluster.table_ids[table_name], int(ranges[1]["group_id"]))
        if cluster.backend != "quepaxa":
            return
        for key, shard in zip(keys, ranges[:2], strict=True):
            assert shard["start_key"] <= key < shard["end_key"], (key, shard)
            request_headers[key] = {
                "Idempotency-Key": f"{shard['group_id']}:before-merge"
            }
            response = update_counter(
                session, cluster.data_api_urls[0], table_name, key, 1
            )
            assert response.status_code == 201, (response.text, cluster.debug_logs())
            assert response.json()["status"] == "committed", response.text
            documents[key]["counter"] = 1

    def interrupt(cluster, table_id, donor, receiver, _table_name, _documents):
        # The statement protocol commits a decision before installing the
        # receiver and publishes the cover only after that proof is durable.
        # Crash every data process with the decision pending. The same cut
        # must be retried on the original disks, even if the worker changed.
        try:
            initial = wait_until(lambda: fault.cut(receiver), timeout_s=90)
            assert initial, cluster.debug_logs()
            (decision,) = initial
            assert len(decision) == 32 and any(decision)
            cluster.restart_cold_majority(
                metadata=False,
                voters=tuple(range(data_voters)),
                inspect_stopped=fault.clear_observed,
            )
            resumed = wait_until(lambda: fault.cut(receiver), timeout_s=90)
            assert resumed == {decision}, cluster.debug_logs()
            fault.heal_with_lost_reply()
            assert fault.reply_dropped.wait(45), (
                f"no successful installation reply: {fault.failed_responses()}\\n"
                f"{cluster.debug_logs()}"
            )

            def published_cutover():
                cover = cluster.fully_replicated_topology(_table_name, shard_count=2)
                if not cover or cover[0] != table_id:
                    return None
                assert donor not in cover[1] and receiver in cover[1]
                return cover

            assert wait_until(published_cutover, timeout_s=90), cluster.debug_logs()
            # No process now retains a live donor or a warm receiver. Check
            # the published route and the identified writes after reopening.
            cluster.restart_cold_majority(
                metadata=False, voters=tuple(range(restarted))
            )
        finally:
            fault.heal()

    table_name = backups._exercise_online_document_merge(
        cluster,
        documents=documents,
        before_merge=prepare_cut,
        expect_statement=True,
        after_accept=interrupt,
        offline_data_after_accept=offline_data,
    )

    with requests.Session() as session:
        # After publication and donor retirement, both keys use the receiver. A
        # newly admitted transform would overwrite this later acknowledged write.
        latest = {key: {**documents[key], "counter": 2} for key in keys}
        written = backups._batch_cluster_docs_when_writable(
            cluster, session, table_name, inserts=latest, offline_data=offline_data
        )
        assert written is not None and written["inserted"] == 2, written

        api_url = cluster.data_api_urls[1]
        if request_headers:
            donor_key, receiver_key = keys
            replay = update_counter(session, api_url, table_name, receiver_key, 1)
            assert replay.status_code == 201, (replay.text, cluster.debug_logs())
            assert replay.json()["status"] == "committed", replay.text
            conflict = update_counter(session, api_url, table_name, receiver_key, 3)
            assert conflict.status_code == 409, conflict.text
            assert (
                conflict.text
                == "Idempotency-Key was already used for a different batch"
            )
            retired_route = update_counter(session, api_url, table_name, donor_key, 1)
            assert retired_route.status_code == 409, (
                retired_route.text,
                cluster.debug_logs(),
            )
            assert retired_route.text == "batch transaction conflicted"

        for key, expected in latest.items():
            response = session.get(
                f"{api_url}/tables/{table_name}/documents/{key}",
                params={"consistency": "read_index"},
                timeout=10,
            )
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            assert response.json() == expected, response.text


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [backups._quepaxa_backend(test_id="quepaxa-five", data_voters=5)],
    indirect=True,
)
def test_five_voter_merge_waits_for_rolling_data_upgrade(
    rolling_statement_decoders, three_by_three_backup_cluster
):
    cluster = three_by_three_backup_cluster
    fault = rolling_statement_decoders

    def before_submit(_table, donor, receiver):
        fault.arm((donor, receiver), cluster.data_node_ids)

    def after_accept(cluster, table_id, donor, receiver, table_name, documents):
        def transition():
            for view in cluster.metadata_snapshots(request_timeout_s=3):
                if view is None:
                    continue
                for record in view["merge_transitions"]:
                    if (
                        int(record["table_contract"]["table_id"]) == table_id
                        and int(record["donor_group_id"]) == donor
                        and int(record["receiver_group_id"]) == receiver
                    ):
                        return record
            return None

        def require_queued():
            record = wait_until(transition, timeout_s=15, interval_s=0.25)
            assert (
                record and record["phase"] == "prepare" and record.get("online") is None
            ), record

        def upgrade(index):
            process = cluster.data_procs[index]
            process.kill()
            process.wait(timeout=10)
            cluster.restart_crashed_node(metadata=False, index=index)
            fault.upgraded(cluster.data_node_ids[index])

        assert wait_until(fault.blocked_voters, timeout_s=30, interval_s=0.1), (
            transition(),
            cluster.debug_logs(),
        )
        require_queued()
        for index in range(4):
            upgrade(index)
            require_queued()

        # The final voter must still prevent a new statement decision,
        # even with a majority of capable voters and a writable quorum.
        assert wait_until(fault.blocked_voters, timeout_s=30, interval_s=0.1) == {
            cluster.data_node_ids[4]
        }, (transition(), cluster.debug_logs())
        during_upgrade = {
            "0:during-upgrade": {"title": "acknowledged during the upgrade"}
        }
        with requests.Session() as session:
            response = backups._batch_cluster_docs_when_writable(
                cluster, session, table_name, inserts=during_upgrade
            )
        assert response is not None and response["inserted"] == 1, response
        documents.update(during_upgrade)
        require_queued()
        upgrade(4)

    backups._exercise_online_document_merge(
        cluster,
        expect_statement=True,
        before_submit=before_submit,
        after_accept=after_accept,
    )


@pytest.mark.parametrize(
    "owner_link_fault,crash",
    [
        ("publication", "coordinator"),
        ("snapshot", "owner"),
        ("finalize", "owner"),
        ("release", "coordinator"),
        ("snapshot", "raft_quorum"),
        ("snapshot", "status_latency"),
        ("release", "reply_loss"),
        ("accept", "accept_reply_restart"),
    ],
    indirect=["owner_link_fault"],
)
def test_online_merge_recovers_after_owner_link_outage_and_crash(
    faulted_merge_cluster, owner_link_fault, crash
):
    fault = owner_link_fault

    def interrupt(cluster, table_id, donor, receiver, table_name, documents):
        assert wait_until(fault.observed, timeout_s=90, interval_s=0.1), (
            f"never reached {fault.window}\n{cluster.debug_logs()}"
        )
        leader = cluster.metadata_stable_leader_id(timeout_s=30)
        assert leader is not None, cluster.debug_logs()
        snapshot = cluster.metadata_snapshot(leader - 1, request_timeout_s=3)
        transition = next(
            value
            for value in snapshot["merge_transitions"]
            if int(value["donor_group_id"]) == donor
            and int(value["receiver_group_id"]) == receiver
        )
        online = transition["online"]
        assert online is not None and online["phase"] not in ("cancelled", "complete")
        live = {
            int(value["group_id"])
            for value in snapshot["ranges"]
            if int(value["table_id"]) == table_id
        }
        # A lost source-release link happens AFTER atomic routing publication;
        # all earlier interruptions must leave donor routing intact.
        assert (donor not in live) == (fault.window == "release"), transition
        assert receiver in live
        if crash == "accept_reply_restart":
            # Ordinary creation/default selection must pin both fulltext owners
            # without a private online opt-in. Public metadata deliberately
            # shares index incarnations across shards; independent generation
            # compatibility is covered by the native reconciliation regression.
            assert cluster.online_merge_enabled is None
            donor_binding = online["artifact_catalog"]
            receiver_binding = online["receiver_artifact_catalog"]
            assert int(donor_binding["epoch"]) > 0
            assert int(receiver_binding["epoch"]) > 0
            assert (
                donor_binding["semantic_digest"] == receiver_binding["semantic_digest"]
            )
            fault.heal_with_lost_reply()
            assert fault.reply_dropped.wait(30), (
                f"ordered accept never committed: {fault.failed_responses()}\n"
                f"{cluster.debug_logs()}"
            )
            index, captured = fault.accepted_request
            command = captured.copy()
            path = command.pop("_fault_path")
            assert command["_artifact_catalog"]["binding"] == receiver_binding
            assert (
                command["_merge_checkpoint"]["page_source"]["artifact_catalog"]
                == donor_binding
            )
            assert 0 <= index < len(cluster.data_procs), index
            cluster.data_procs[index].kill()
            cluster.data_procs[index].wait(timeout=10)
            try:
                cluster.restart_crashed_node(metadata=False, index=index)

                def duplicate_accept():
                    try:
                        leader_status = cluster.wait_for_group_leader(
                            receiver, timeout_s=5
                        )
                        owner = int(leader_status["leader_store_id"]) - 4
                        response = requests.post(
                            cluster.data_urls[owner] + path,
                            headers={
                                **backups.internal_service_headers(),
                                "X-Antfly-Raft-Batch-Remaining-Ms": "5000",
                                "X-Antfly-Raft-Batch-Forwards-Remaining": "2",
                                "X-Antfly-Raft-Batch-Campaign-Allowed": "true",
                            },
                            json=command,
                            timeout=5,
                        )
                    except (requests.RequestException, AssertionError):
                        return False
                    assert response.status_code in (200, 201, 202, 409, 503), (
                        response.text
                    )
                    return 200 <= response.status_code < 300

                # Exact retry after restart must be idempotent. All controller
                # effects remain held at the proxy, so it cannot race cutover.
                assert wait_until(duplicate_accept, timeout_s=45, interval_s=0.5), (
                    cluster.debug_logs()
                )
                leader_status = cluster.wait_for_group_leader(receiver, timeout_s=30)
                owner = int(leader_status["leader_store_id"]) - 4
                # Accept reserves the range; begin_copy subsequently binds the
                # page receipt. Permit that one command, still withholding all
                # cleanup/snapshot/tail effects while reading its durable head.
                with fault.lock:
                    fault.allow_begin_copy = True

                def bound_receipt():
                    receipt = requests.post(
                        cluster.data_urls[owner]
                        + path.rsplit("/", 1)[0]
                        + "/online-merge-io",
                        headers=backups.internal_service_headers(),
                        json={
                            "scope": online["scope"],
                            "operation": {"status": "receiver"},
                        },
                        timeout=10,
                    )
                    assert receipt.status_code == 200, receipt.text
                    return receipt.json()["progress"]

                progress = wait_until(bound_receipt, timeout_s=30, interval_s=0.5)
                assert progress is not None, cluster.debug_logs()
                assert progress["source"] == command["_merge_checkpoint"]["page_source"]
                assert int(progress["sequence"]) == 0
                assert progress["last_digest"] == [0] * 32
                current = cluster.metadata_stable_leader_id(timeout_s=30)
                recovered = cluster.metadata_snapshot(current - 1, request_timeout_s=3)
                state = next(
                    value["online"]
                    for value in recovered["merge_transitions"]
                    if int(value["donor_group_id"]) == donor
                    and int(value["receiver_group_id"]) == receiver
                )
                assert state["scope"] == online["scope"]
                assert state["artifact_catalog"] == donor_binding
                assert state["receiver_artifact_catalog"] == receiver_binding
                assert state["phase"] not in ("cancelled", "complete")
            finally:
                fault.heal()
            return online
        if fault.window == "snapshot":
            # The immutable source already exists, and copy requests are held.
            # Exercise real retained effects, including replacement of a row
            # in the source image, before failover or loss of owner quorum.
            tail = {
                "0:small": {"title": "updated while copying"},
                "0:tail": {"title": "inserted after the immutable cut"},
            }
            with requests.Session() as session:
                backups._seed_cluster_docs_when_writable(
                    cluster, session, table_name, tail
                )
            documents.update(tail)
        if crash == "status_latency":
            fault.status_delay_s = 1.1
            fault.heal()
            return online
        if crash == "reply_loss":
            fault.heal_with_lost_reply()
            assert fault.reply_dropped.wait(30), (
                "release never returned a successful reply"
            )
            return online
        if crash == "raft_quorum":
            fault.raft_cut.set()
            try:
                assert fault.raft_seen.wait(10), "no Raft traffic crossed fault proxy"
                # Release the owner gate while *every* advertised owner Raft
                # link is unavailable. Controllers remain alive and can issue
                # RPCs, but cannot commit receiver progress or routing cutover.
                fault.heal()
                time.sleep(3)
                cluster.assert_processes_alive()
                current = cluster.metadata_stable_leader_id(timeout_s=30)
                assert current is not None
                blocked = cluster.metadata_snapshot(current - 1, request_timeout_s=3)
                live = {
                    int(value["group_id"])
                    for value in blocked["ranges"]
                    if int(value["table_id"]) == table_id
                }
                assert donor in live and receiver in live and len(live) == 3
            finally:
                fault.raft_cut.clear()
            return online
        metadata = crash == "coordinator"
        if metadata:
            index = leader - 1
        else:
            group = donor if fault.window == "snapshot" else receiver
            status = cluster.wait_for_group_leader(group, timeout_s=30)
            index = int(status["leader_store_id"]) - 4
            assert 0 <= index < len(cluster.data_procs), status
        procs = cluster.metadata_procs if metadata else cluster.data_procs
        procs[index].kill()
        procs[index].wait(timeout=10)
        fault.clear_observed()
        try:
            if metadata:
                successor = cluster.metadata_stable_leader_id(timeout_s=30)
                assert successor is not None and successor != leader, (
                    cluster.debug_logs()
                )
            else:
                assert wait_until(
                    lambda: fault.observed() - {index}, timeout_s=45, interval_s=0.1
                ), f"owner never failed over\n{cluster.debug_logs()}"
            # Keep all matching owner links unavailable across the election.
            # The operation must remain durably online, never fall back to the
            # ordinary merge or publish unverified data on a transport error.
            current = cluster.metadata_stable_leader_id(timeout_s=30)
            assert current is not None
            blocked = cluster.metadata_snapshot(current - 1, request_timeout_s=3)
            recovered = next(
                value
                for value in blocked["merge_transitions"]
                if int(value["donor_group_id"]) == donor
                and int(value["receiver_group_id"]) == receiver
            )
            assert recovered["online"]["scope"] == online["scope"]
            assert recovered["online"]["phase"] not in ("cancelled", "complete")
        finally:
            cluster.restart_crashed_node(metadata=metadata, index=index)
            fault.heal()
        return online

    def verify_default_fulltext(cluster, session, table_name, documents):
        response = session.get(
            f"{cluster.data_api_urls[0]}/tables/{table_name}", timeout=10
        )
        assert response.status_code == 200, response.text
        assert "full_text_index_v0" in response.json()["indexes"]
        before = wait_until(
            lambda: backups._lookup_doc_from_url(
                session, cluster.data_api_urls[0], table_name, "0:small"
            ),
            timeout_s=30,
            interval_s=0.5,
        )
        assert (
            before is not None and before.get("title") == documents["0:small"]["title"]
        ), "fixture source must be publicly readable before merge"

    table_name = backups._exercise_online_document_merge(
        faulted_merge_cluster,
        after_accept=interrupt,
        before_merge=verify_default_fulltext
        if crash == "accept_reply_restart"
        else None,
    )
    if crash == "accept_reply_restart":

        def indexed_source_survived():
            response = requests.post(
                f"{faulted_merge_cluster.data_api_urls[0]}/tables/{table_name}/query",
                json={
                    "full_text_search": {"field": "title", "match": "companion"},
                    "limit": 10,
                },
                timeout=10,
            )
            if response.status_code != 200:
                return False
            return [
                hit.get("_id")
                for result in response.json().get("responses", [])
                for hit in result.get("hits", {}).get("hits", [])
            ] == ["0:small"]

        assert wait_until(indexed_source_survived, timeout_s=45, interval_s=0.5), (
            faulted_merge_cluster.debug_logs()
        )


@backups.both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault", [pytest.param("merge_page", id="snapshot")], indirect=True
)
@pytest.mark.parametrize(
    "authority",
    [None, "receiver", "third-shard", "donor"],
    ids=[
        "graph",
        "dag",
        "dag-third-shard",
        "dag-donor",
    ],
)
def test_online_merge_moves_active_graph_index(
    faulted_merge_cluster, owner_link_fault, authority
):
    _exercise_active_graph_merge(faulted_merge_cluster, owner_link_fault, authority)


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [backups._quepaxa_backend(test_id="quepaxa-five", data_voters=5)],
    indirect=True,
)
@pytest.mark.parametrize(
    "owner_link_fault", [pytest.param("merge_page", id="snapshot")], indirect=True
)
@pytest.mark.parametrize("authority", ["donor", "receiver", "third-shard"])
def test_five_voter_merge_recovers_active_dag(
    faulted_merge_cluster, owner_link_fault, authority
):
    _exercise_active_graph_merge(faulted_merge_cluster, owner_link_fault, authority)


@backups.both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault", [pytest.param("merge_page", id="snapshot")], indirect=True
)
@pytest.mark.parametrize("authority", ["donor", "receiver", "third-shard"])
def test_active_dag_merge_after_two_splits(
    faulted_merge_cluster, owner_link_fault, authority
):
    # All three physical ranges inherit one ordinal namespace. The two
    # merge participants and the independent producer must stay distinct.
    _exercise_active_graph_merge(
        faulted_merge_cluster, owner_link_fault, authority, split_keys=("m", "3")
    )


def _exercise_active_graph_merge(
    faulted_merge_cluster, owner_link_fault, authority, *, split_keys=()
):
    dag = authority is not None
    cluster = faulted_merge_cluster
    # Activation selects the leftmost shard. Exercise the three placements
    # of that authority relative to the merging pair.
    source, target, replacement = {
        None: ("0:small", "0:large", "8:base"),
        "receiver": ("8:base", "0:large", "0:small"),
        "third-shard": ("8:base", "0:large", "z:receiver"),
        "donor": ("0:small", "0:large", "8:base"),
    }[authority]
    edge = {"name": "links", "field": "neighbors"}
    if dag:
        edge["topology"] = "dag"
    index = {"type": "graph", "edge_types": [edge]}
    documents = {
        source: {"neighbors": [target]},
        target: {"label": "donor target"},
        replacement: {"label": "receiver target"},
        "z:untouched": {"label": "unrelated range"},
    }
    if authority == "donor":
        # The two DAG domains must stay independent. The prerequisite
        # points opposite the valid links edge installed after cutover.
        index["edge_types"].append(
            {"name": "requires", "field": "prerequisites", "topology": "dag"}
        )
        documents[target]["prerequisites"] = ["z:untouched"]
        documents["z:untouched"]["neighbors"] = [source]
        owner_link_fault.after_dag_manifest = True
    query = {
        "graph_queries": {
            "neighbors": {
                "index": "network",
                "traverse": {
                    "start": {"keys": [source]},
                    "edge_types": ["links"],
                    "max_depth": 1,
                },
            }
        },
        "limit": 10,
    }

    def has_edge(cluster, session, table, expected, *, voters=None):
        if voters is None:
            voters = range(len(cluster.data_api_urls))
        for voter in voters:
            base = cluster.data_api_urls[voter]
            try:
                response = session.post(
                    f"{base}/tables/{table}/query", json=query, timeout=10
                )
            except (requests.Timeout, requests.ConnectionError):
                # Retry only this read within the caller's convergence wait.
                cluster.assert_processes_alive()
                return False
            if response.status_code in (404, 503, 504):
                return False
            assert response.ok, (
                f"graph query on voter {voter}: {response.status_code} {response.text}\n"
                f"{cluster.debug_logs()}"
            )
            result = response.json()
            graph = result["responses"][0].get("graph_results", {}).get("neighbors")
            if graph is None or {node["key"] for node in graph["nodes"]} != {expected}:
                return False
        return True

    def require_seeded_edge(cluster, session, table, seeded):
        if dag:
            index_url = f"{cluster.data_api_urls[0]}/tables/{table}/indexes/network"
            response = session.post(index_url, json=index, timeout=30)
            assert response.status_code == 201, (response.text, cluster.debug_logs())

            # These rows existed before activation. The actual traversal must
            # serve those edges from every gateway before we submit the merge.
            assert wait_until(
                lambda: has_edge(cluster, session, table, target), timeout_s=90
            ), (
                session.get(index_url, timeout=5).text,
                cluster.debug_logs(),
            )
        else:
            backups._batch_cluster_docs_when_writable(
                cluster,
                session,
                table,
                inserts={source: seeded[source]},
                sync_level="full_index",
            )
            assert wait_until(
                lambda: has_edge(cluster, session, table, target), timeout_s=90
            ), cluster.debug_logs()

        # Exercise an ordered change to an already visible edge. Statement
        # merges drain and seal the parents before serving any copy pages.
        updated = {"neighbors": [replacement]}
        backups._batch_cluster_docs_when_writable(
            cluster, session, table, inserts={source: updated}, sync_level="full_index"
        )
        assert wait_until(
            lambda: has_edge(cluster, session, table, replacement), timeout_s=45
        ), cluster.debug_logs()
        seeded[source] = updated

    surviving_group = None

    def interrupt_copy(cluster, table_id, donor, receiver, table, seeded):
        nonlocal surviving_group

        def interrupted_cut():
            return owner_link_fault.cut(donor) | owner_link_fault.cut(receiver)

        def sealed_cover():
            if not interrupted_cut():
                return None
            for snapshot in cluster.metadata_snapshots():
                if snapshot is None:
                    continue
                if any(
                    int(row["donor_group_id"]) == donor
                    and int(row["receiver_group_id"]) == receiver
                    and row["phase"] == "cutover_pending"
                    and row.get("online") is None
                    for row in snapshot["merge_transitions"]
                ):
                    return sorted(
                        (
                            row
                            for row in snapshot["ranges"]
                            if int(row["table_id"]) == table_id
                        ),
                        key=lambda row: row["start_key"],
                    )
            return None

        try:
            cover = wait_until(sealed_cover, timeout_s=90)
            assert cover is not None and len(cover) == 3, (
                f"blocked={owner_link_fault.observed()} "
                f"owner_failures={owner_link_fault.failed_responses()}\\n{cluster.debug_logs()}"
            )
            (digest,) = interrupted_cut()
            assert len(digest) == 32 and any(digest)
            groups = [int(row["group_id"]) for row in cover]
            assert {donor, receiver} < set(groups)
            first = groups[0]
            if authority == "third-shard":
                assert first not in (donor, receiver)
            elif authority == "donor":
                assert first == donor
                # Reopen every data root while the ledger is still private.
                # A new receiver owner may be local to the donor. Either
                # transport must resume the same frozen table transition.
                cluster.restart_cold_majority(
                    metadata=False,
                    voters=tuple(range(len(cluster.data_node_ids))),
                    inspect_stopped=owner_link_fault.clear_observed,
                )
                assert wait_until(interrupted_cut, timeout_s=90) == {digest}, (
                    owner_link_fault.failed_responses(),
                    cluster.debug_logs(),
                )
            elif authority == "receiver":
                assert first == receiver
            surviving_group = first if authority == "third-shard" else receiver
        finally:
            owner_link_fault.heal()

    table = backups._exercise_online_document_merge(
        cluster,
        documents=documents,
        indexes=None if dag else {"network": index},
        split_keys=split_keys,
        reverse_merge=authority == "receiver",
        first_merge_range=1 if authority == "third-shard" else 0,
        before_merge=require_seeded_edge,
        before_submit=owner_link_fault.arm,
        after_accept=interrupt_copy,
        expect_statement=True,
    )

    def require_cycle(session, voter, key, field, neighbor):
        response = post_dag_batch(
            session,
            f"{cluster.data_api_urls[voter]}/tables/{table}/batch",
            {"inserts": {key: {field: [neighbor]}}},
        )
        assert response.status_code == 409, (
            key,
            field,
            neighbor,
            response.text,
            cluster.debug_logs(),
        )
        assert response.json()["code"] == "graph_cycle", response.text

    with requests.Session() as session:
        assert wait_until(
            lambda: has_edge(cluster, session, table, replacement), timeout_s=45
        ), cluster.debug_logs()
        if dag:
            # Prove the pre-cut ledger is enforcing cycles before a new
            # mutation could rebuild or replace its state.
            require_cycle(session, 0, replacement, "neighbors", source)
        if authority == "donor":
            # Verify the original contribution of the unchanged third range
            # and the independent domain before any producer can write.
            require_cycle(session, 1, source, "neighbors", "z:untouched")
            require_cycle(session, 1, "z:untouched", "prerequisites", target)
            # A valid replacement from that unchanged range must reach the
            # receiver's ledger after the old owner has left the cover.
            backups._seed_cluster_docs_when_writable(
                cluster, session, table, {"z:untouched": {"neighbors": [target]}}
            )
        backups._seed_cluster_docs_when_writable(
            cluster, session, table, {source: {"neighbors": [target]}}
        )
        assert wait_until(
            lambda: has_edge(cluster, session, table, target), timeout_s=45
        ), cluster.debug_logs()

        if split_keys:
            # One transaction has source effects on both surviving groups.
            # Losing either contribution would admit the closing edge after
            # restart even though both documents are durably visible.
            backups._seed_cluster_docs_when_writable(
                cluster,
                session,
                table,
                {
                    "0:chain-a": {"neighbors": ["z:chain-b"]},
                    "z:chain-b": {"neighbors": ["0:chain-c"]},
                    "0:chain-c": {"label": "terminal"},
                },
                sync_level="full_index",
            )
            require_cycle(session, 1, "0:chain-c", "neighbors", "0:chain-a")

        # Recover the receiver's graph or the surviving DAG authority
        # without the voter that owned it before the restart.
        assert surviving_group is not None
        owner = cluster.wait_for_group_work_owner(session, table, surviving_group)
        excluded = cluster.data_node_ids[owner]
        majority = len(cluster.data_node_ids) // 2 + 1
        voters = tuple(
            index
            for index, node_id in enumerate(cluster.data_node_ids)
            if node_id != excluded
        )[:majority]
        assert len(voters) == majority
        cluster.restart_cold_majority(metadata=False, voters=voters)
        assert wait_until(
            lambda: has_edge(cluster, session, table, target, voters=voters),
            timeout_s=60,
        ), cluster.debug_logs()
        if dag:
            require_cycle(session, voters[0], target, "neighbors", source)
            if split_keys:
                require_cycle(
                    session, voters[-1], "0:chain-c", "neighbors", "0:chain-a"
                )
            if authority == "donor":
                require_cycle(session, voters[0], target, "neighbors", "z:untouched")
                require_cycle(
                    session, voters[-1], "z:untouched", "prerequisites", target
                )
            assert has_edge(cluster, session, table, target, voters=voters), (
                cluster.debug_logs()
            )


@backups.both_replication_backends
@pytest.mark.parametrize(
    "owner_link_fault,crash",
    [("snapshot", "owner"), ("release", "reply_loss"), ("snapshot", "child_owner")],
    indirect=["owner_link_fault"],
)
def test_online_fk_merge_preserves_shadow_claims_and_retained_references(
    faulted_merge_cluster, owner_link_fault, crash
):
    """Actual UNIQUE owners move FK references; neither side is a fake catalog."""
    cluster, fault = faulted_merge_cluster, owner_link_fault
    timings = PhaseTimings(f"fk_merge:{fault.window}:{crash}")
    merge_child = crash == "child_owner"
    parent = f"online_fk_parent_{time.time_ns()}"
    child = f"online_fk_child_{time.time_ns()}"
    schema = {
        "storage_mode": "relational",
        "default_type": "row",
        "unique_constraints": [{"name": "pk", "columns": ["id"]}],
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "integer"},
                        "title": {"type": "string"},
                        "payload": {"type": "string"},
                    },
                    "required": ["id"],
                    "additionalProperties": False,
                }
            }
        },
    }
    documents = {
        "0:large": {"id": 1, "title": "pinned", "payload": "x" * 16384},
        "0:small": {"id": 2, "title": "before tail"},
        "8:base": {"id": 3, "title": "receiver base"},
        "z:untouched": {"id": 4, "title": "other range"},
        **{f"0:parent:{value}": {"id": value} for value in range(5, 37)},
    }
    children = {}
    deleted_parent = "0:parent:5"
    deleted_child = deleted_parent if merge_child else "z:child:5"
    child_schema = dict(schema)
    child_schema.pop("unique_constraints")
    child_schema["foreign_keys"] = [
        {
            "name": "parent_fk",
            "child_columns": ["id"],
            "parent_table": parent,
            "parent_columns": ["id"],
            "on_delete": "cascade",
        }
    ]

    def setup_children(owner, session, table, rows):
        backups._create_cluster_table_when_admitted(
            owner, session, child, {"num_shards": 3, "schema": child_schema}
        )
        timings.mark("child.create")
        assert wait_until(
            lambda: owner.fully_replicated_topology(child), timeout_s=90
        ), owner.debug_logs()
        timings.mark("child.replicated_topology")

        wait_for_constraint_activation(owner, session, child)
        timings.mark("child.constraints_enforced")
        children.update(
            {f"z:child:{row['id']}": {"id": row["id"]} for row in rows.values()}
        )
        backups._seed_online_merge_setup_docs(owner, session, child, children)
        timings.mark("child.seed")

    def interrupt(owner, table_id, donor, receiver, table, rows):
        assert wait_until(fault.observed, timeout_s=90, interval_s=0.1), (
            f"admission={list(fault.merge_admission_facts)} "
            f"owner_failures={fault.failed_responses()}\n{owner.debug_logs()}"
        )
        timings.mark("fault.wait_snapshot_blocked")

        def active_transition():
            for state in owner.metadata_snapshots(request_timeout_s=3):
                if state is None:
                    continue
                for value in state["merge_transitions"]:
                    if (
                        int(value["donor_group_id"]) == donor
                        and int(value["receiver_group_id"]) == receiver
                    ):
                        online = value["online"]
                        if online and online["phase"] not in ("complete", "cancelled"):
                            return online
            return None

        online = wait_until(active_transition, timeout_s=30)
        assert online is not None, owner.debug_logs()
        if fault.window == "release":
            fault.heal_with_lost_reply()
            assert fault.reply_dropped.wait(30), owner.debug_logs()
            return online
        timings.mark("fault.inspect_transition")
        with requests.Session() as session:
            session.headers["Connection"] = "close"
            tail = {"0:small": {"id": 2, "title": "updated after certified cut"}}
            tail.update({f"0:tail:{value}": {"id": value} for value in range(100, 112)})
            if merge_child:
                backups._seed_cluster_docs_when_writable(owner, session, parent, tail)
            backups._seed_cluster_docs_when_writable(owner, session, table, tail)
            rows.update(tail)
            references = (
                tail
                if merge_child
                else {
                    f"8:tail-child:{value}": {"id": value} for value in range(100, 112)
                }
            )
            if not merge_child:
                backups._seed_cluster_docs_when_writable(
                    owner, session, child, references
                )
            children.update(references)
            timings.mark("fault.retained_tail_inserts")
            backups._batch_cluster_docs_when_writable(
                owner, session, table, deletes=(deleted_parent,)
            )
            rows.pop(deleted_parent)
            children.pop(deleted_child)
        timings.mark("fault.retained_cascade_delete")
        # Kill the current donor worker only after the source has retained
        # inserts, replacement, cascading deletes and companion reference effects.
        if owner.backend == "quepaxa":
            fault.clear_observed()
            targets = wait_until(fault.observed, timeout_s=30)
            assert targets and len(targets) == 1, owner.debug_logs()
            index = next(iter(targets))
        else:
            status = owner.wait_for_group_leader(donor, timeout_s=30)
            index = int(status["leader_store_id"]) - 4
        assert 0 <= index < len(owner.data_procs)
        timings.mark("fault.discover_donor_leader")
        owner.data_procs[index].kill()
        owner.data_procs[index].wait(timeout=10)
        fault.clear_observed()
        try:
            assert wait_until(
                lambda: fault.observed() - {index}, timeout_s=45, interval_s=0.1
            ), owner.debug_logs()
        finally:
            timings.mark("fault.successor_reaches_snapshot")
            owner.restart_crashed_node(metadata=False, index=index)
            timings.mark("fault.restart_donor")
            fault.heal()
        return online

    if merge_child:
        with requests.Session() as session:
            session.headers["Connection"] = "close"
            backups._create_cluster_table_when_admitted(
                cluster, session, parent, {"num_shards": 3, "schema": schema}
            )
            assert wait_until(
                lambda: cluster.fully_replicated_topology(parent), timeout_s=90
            )

            wait_for_constraint_activation(cluster, session, parent)
            backups._seed_online_merge_setup_docs(cluster, session, parent, documents)
        children.update(documents)
    backups._exercise_online_document_merge(
        cluster,
        table_name=child if merge_child else parent,
        schema=child_schema if merge_child else schema,
        documents=documents,
        before_merge=None if merge_child else setup_children,
        after_accept=interrupt,
        timings=timings,
    )
    with requests.Session() as session:
        session.headers["Connection"] = "close"
        for key, row in children.items():
            actual = wait_until(
                lambda key=key: backups._lookup_doc_from_url(
                    session, cluster.data_api_urls[0], child, key
                ),
                timeout_s=30,
            )
            assert actual is not None and actual["id"] == row["id"], (key, actual)
        timings.mark("verify.child_rows")
        if fault.window == "snapshot":
            absent = [(child, deleted_child)]
            if not merge_child:
                absent.append((parent, deleted_parent))
            for table, key in absent:
                response = session.get(
                    f"{cluster.data_api_urls[0]}/tables/{table}/documents/{key}",
                    timeout=10,
                )
                assert response.status_code == 404, response.text
        # Probe every live tuple: routing hashes spread claims over all source
        # ranges, so row-only preservation cannot accidentally satisfy this.
        timings.mark("verify.deleted_rows")
        backups._assert_unique_claims_rejected(cluster, parent, documents.values())
        timings.mark("verify.all_unique_claims")
        backups._assert_constraint_rejected(
            cluster,
            session,
            child,
            {"8:orphan": {"id": 999999}},
            "ForeignKeyParentMissing",
        )
        timings.mark("verify.orphan_rejection")
        # Imported references must also drive a new post-cutover action job.
        backups._batch_cluster_docs_when_writable(
            cluster, session, parent, deletes=("0:small",)
        )
        timings.mark("verify.post_cutover_delete")
        cascade_child = "0:small" if merge_child else "z:child:2"
        assert wait_until(
            lambda: (
                session.get(
                    f"{cluster.data_api_urls[0]}/tables/{child}/documents/{cascade_child}",
                    timeout=5,
                ).status_code
                == 404
            ),
            timeout_s=60,
        ), cluster.debug_logs()
        timings.mark("verify.post_cutover_cascade")


@pytest.mark.parametrize("reply", ["unknown", "lost", "deadline", "marked_deadline"])
@pytest.mark.parametrize("first_outcome", ["not-proposed-v1", "not-applied-v1"])
def test_merge_admission_observes_uncertain_submission_without_replaying(
    reply, first_outcome
):
    attempts, observations = [], []
    now = [0.0]

    def submit(remaining):
        attempts.append(remaining)
        assert len(attempts) <= 2, "uncertain mutation was resubmitted"
        if len(attempts) == 2 and reply == "lost":
            raise requests.Timeout("reply lost")
        result = requests.Response()
        if len(attempts) == 2 and reply in ("deadline", "marked_deadline"):
            result.status_code = 504
            result._content = b"request deadline exceeded"
            if reply == "marked_deadline":
                result.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
            return result
        result.status_code = 503
        result._content = b"metadata authority unavailable"
        result.headers["X-Antfly-Raft-Mutation-Outcome"] = (
            first_outcome if len(attempts) == 1 else "unknown-v1"
        )
        if len(attempts) == 1 and first_outcome == "not-proposed-v1":
            result.headers["X-Antfly-Metadata-Mutation-Not-Admitted"] = "true"
        return result

    def observe(remaining):
        observations.append(remaining)
        if len(observations) == 1:
            raise requests.Timeout("observation timed out")
        return len(observations) == 3

    backups._admit_metadata_transition(
        submit,
        observe,
        timeout_s=1,
        clock=lambda: now[0],
        sleep=lambda delay: now.__setitem__(0, now[0] + delay),
    )
    assert len(attempts) == 2 and len(observations) == 3
    assert all(0 < remaining <= 1 for remaining in attempts + observations)


@pytest.mark.parametrize("outcome", [None, "unknown-v1", "not-proposed-v1"])
def test_merge_admission_never_blindly_retries_unproven_rejections(outcome):
    attempts = []
    now = [0.0]

    def submit(remaining):
        attempts.append(remaining)
        result = requests.Response()
        result.status_code = 503
        result._content = b"unavailable"
        if outcome:
            result.headers["X-Antfly-Raft-Mutation-Outcome"] = outcome
        return result

    with pytest.raises(AssertionError):
        backups._admit_metadata_transition(
            submit,
            lambda remaining: False,
            timeout_s=0.2,
            clock=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
        )
    assert len(attempts) == 1


@pytest.mark.parametrize("uncertain", [False, True])
def test_merge_admission_rejects_late_success(uncertain):
    now = [0.0]

    def submit(remaining):
        result = requests.Response()
        result.status_code = 503 if uncertain else 202
        result._content = b""
        if uncertain:
            result.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
        else:
            now[0] = 2
        return result

    def observe(remaining):
        now[0] = 2
        return True

    with pytest.raises(AssertionError, match="exceeded its deadline"):
        backups._admit_metadata_transition(
            submit,
            observe,
            timeout_s=1,
            clock=lambda: now[0],
            sleep=lambda delay: now.__setitem__(0, now[0] + delay),
        )


@pytest.fixture
def cdc_destination_policy(cdc_replication_spool, monkeypatch, tmp_path):
    table = f"cdc_origin_{time.time_ns()}"
    target = f"cdc_target_{time.time_ns()}"
    path, token, publish = cdc.destination_grant(tmp_path, table, target)

    def with_policy(command):
        def wrapped(*args, **kwargs):
            return command(*args, **kwargs) + ["--secret-store-path", str(path)]

        return wrapped

    cls = backups.ThreeByThreeBackupCluster
    for method in ("_metadata_command", "_data_command"):
        monkeypatch.setattr(cls, method, with_policy(getattr(cls, method)))
    return table, target, token, publish


def _destination_grant_revoked(cluster, successor, table_id):
    # Probe only the successor's authoritative status. The logical name is
    # already bound to an ID, so this read needs no data-gateway annotations.
    try:
        response = cluster.metadata_snapshot_response(successor, request_timeout_s=3)
    except (requests.Timeout, requests.ConnectionError):
        return False
    # wait_until handles explicitly retryable refusals within its deadline.
    # Authorization failures and malformed evidence must fail immediately.
    response.raise_for_status()
    return any(
        int(row["table_id"]) == table_id
        and row.get("last_error") == "StoredDestinationAuthorizationRevoked"
        and row.get("failure_class") == "terminal"
        for row in response.json().get("replication_source_statuses", [])
    )


def test_destination_revocation_poll_requires_terminal_evidence_on_successor():
    from unittest.mock import Mock

    cluster = Mock()
    poll = cluster.metadata_snapshot_response
    poll.side_effect = [requests.ReadTimeout(), requests.ConnectionError()]
    assert not _destination_grant_revoked(cluster, 1, 42)
    assert not _destination_grant_revoked(cluster, 1, 42)

    poll.side_effect = None
    row = {
        "table_id": 42,
        "last_error": "StoredDestinationAuthorizationRevoked",
        "failure_class": "transient",
    }
    poll.return_value.json.return_value = {"replication_source_statuses": [row]}
    assert not _destination_grant_revoked(cluster, 1, 42)
    row["failure_class"] = "terminal"
    assert not _destination_grant_revoked(cluster, 1, 43)
    assert _destination_grant_revoked(cluster, 1, 42)
    poll.assert_called_with(1, request_timeout_s=3)
    poll.return_value.raise_for_status.side_effect = requests.HTTPError()
    with pytest.raises(requests.HTTPError):
        _destination_grant_revoked(cluster, 1, 42)


@backups._replication_backends(auth_enabled=True)
@pytest.mark.parametrize("admission", ["managed", "create"])
def test_cdc_destination_grant_survives_handoff_and_revocation(
    cdc_destination_policy, pg_cdc_source, three_by_three_backup_cluster, admission
):
    table, target, token, publish = cdc_destination_policy
    cluster = three_by_three_backup_cluster
    provider = pg_cdc_source["table_name"]
    source = {
        "type": "postgres",
        "dsn": cdc._pg_dsn(),
        "postgres_table": provider,
        "key_template": "id",
        "slot_name": pg_cdc_source["slot_name"],
        "publication_name": pg_cdc_source["publication_name"],
        "require_exact_cutover": True,
        "routes": [{"target_table": target, "key_template": "routed-{{id}}"}],
    }
    with requests.Session() as admin, requests.Session() as creator:
        admin.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        creator.headers["X-Antfly-Trusted-Principal"] = token
        backups._create_cluster_table_when_admitted(
            cluster, admin, target, {"num_shards": 1}
        )
        assert wait_until(
            lambda: cluster.fully_replicated_topology(target, shard_count=1),
            timeout_s=90,
        )
        definition = {"num_shards": 1}
        if admission == "create":
            definition["replication_sources"] = [source]
        backups._create_cluster_table_when_admitted(cluster, creator, table, definition)
        url = cluster.data_api_urls[0]
        if admission == "managed":
            managed = f"{url}/tables/{table}/sources/managed"
            current = admin.get(managed, timeout=10)
            assert current.ok, current.text
            attached = creator.post(
                managed,
                json={
                    "table_id": cluster.table_ids[table],
                    "expected_sources_hash": current.json()["sources_hash"],
                    "replication_sources": [source],
                },
                timeout=30,
            )
            assert attached.ok, (attached.status_code, attached.text)

        def visible(index):
            return backups._lookup_doc_from_url(
                admin, url, target, f"routed-user-{index}", consistency="read_index"
            )

        first = wait_until(lambda: visible(1), timeout_s=90)
        assert first and first["name"] == "Alice", cluster.debug_logs()
        owner = cluster.wait_for_metadata_work_owner()
        cluster.metadata_procs[owner].kill()
        cluster.metadata_procs[owner].wait(timeout=10)
        successor = cluster.wait_for_metadata_work_owner()
        assert successor != owner
        cdc._run_psql(f"insert into {provider} values ('user-2','Bob','gold')")
        assert wait_until(lambda: visible(2), timeout_s=90), cluster.debug_logs()
        publish(False)
        cdc._run_psql(f"insert into {provider} values ('user-3','Carol','gold')")

        source_table_id = cluster.table_ids[table]
        assert wait_until(
            lambda: _destination_grant_revoked(cluster, successor, source_table_id),
            timeout_s=40,
        ), cluster.debug_logs()
        response = admin.get(
            f"{url}/tables/{target}/documents/routed-user-3",
            params={"consistency": "read_index"},
            timeout=10,
        )
        assert response.status_code == 404, response.text
        assert visible(2)["name"] == "Bob"

        snapshot = cluster.metadata_snapshot(successor, request_timeout_s=5)
        physical = next(
            item["name"]
            for item in snapshot["tables"]
            if int(item["table_id"]) == cluster.table_ids[table]
        )

        def reseed():
            return requests.post(
                f"{cluster.metadata_admin_urls[successor]}/internal/v1/tables/"
                f"{quote(physical, safe='')}/replication-sources/0/reseed-exact-cutover",
                headers=backups.internal_service_headers(),
                timeout=30,
            )

        denied = reseed()
        assert denied.status_code == 403, (denied.status_code, denied.text)
        assert denied.text == "replication destination authorization revoked"
        publish(True)
        resumed = reseed()
        assert resumed.status_code == 202, (
            resumed.status_code,
            resumed.text,
            cluster.debug_logs(),
        )
        replacement = resumed.json()
        pg_cdc_source["cleanup_slot_names"].append(replacement["slot_name"])
        pg_cdc_source["cleanup_publication_names"].append(
            replacement["publication_name"]
        )
        third = wait_until(lambda: visible(3), timeout_s=90)
        assert third and third["name"] == "Carol", cluster.debug_logs()
