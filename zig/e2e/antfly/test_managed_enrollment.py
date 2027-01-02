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

"""Managed encryption enrollment over the production metadata pgwire listener.

Run with psycopg from the lake extra.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import signal
import statistics
import struct
import subprocess
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, ExitStack, contextmanager
from pathlib import Path
from typing import NamedTuple
from unittest.mock import Mock, call
from urllib.parse import urlsplit

import pytest
import requests
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    internal_service_headers,
    resolve_binary_path,
    setting_authority_header,
)
from e2e_scheduler import e2e_resource
from encrypted_volumes import record_volume_evidence
from helpers import (
    ddl_publication_pending,
    ddl_statement_not_applied,
    ddl_topology_pending,
    retryable_precommit_read,
    wait_until,
)
from helpers import write_private_fixture as _write_private_json
from managed_rotation_retention import (
    audit_selected_generation,
    audit_stopped_rotation,
    pin_stopped_rotation,
)
from native_backup_signers import ManifestAuthority, record_verified_native_restore
from port_reservations import LoopbackPortReservations
from recovery_files import assert_no_cleartext, assert_same_contents, file_sha256
from test_backup_restore import (
    BACKUP_CONNECTION,
    ThreeByThreeBackupCluster,
    _quepaxa_backend,
    _raft_counter,
)
from test_managed_raft_upgrade import record_traffic
from test_post_quantum_ingress import (
    _raft_tls_proxy,
    _require_tls_support,
    _tls_certificate,
)
from urllib3.util import Timeout


def _managed_write_headers():
    # Match WriteBudget.init(3000, null). Only observation of an already
    # admitted command can use the second half of the exchange budget.
    return {
        **internal_service_headers(),
        "X-Antfly-Managed-Write-Remaining-Ms": "2900",
        "X-Antfly-Managed-Write-Observe-Ms": "5900",
    }


def _observe_managed_point(post, peers, request, refusals=None):
    # Match the coordinator's three-second ReadBudget for this pass. A
    # stale preferred voter's fast rejection leaves the barrier time intact.
    deadline = time.monotonic() + 3
    for peer in peers:
        remaining = int((deadline - time.monotonic()) * 1000)
        if remaining <= 1:
            break
        limit = min(2000, max(1100, remaining - 1000))
        response_ms = min(remaining, limit)
        work_ms = response_ms - max(1, min(100, response_ms // 20))
        if limit == 1100:
            work_ms = min(1000, work_ms)
        try:
            reply = post(
                peer + "/internal/v1/managed/point-read-v1",
                headers={
                    **internal_service_headers(),
                    "X-Antfly-Managed-Read-Remaining-Ms": str(work_ms),
                },
                json=request,
                timeout=response_ms / 1000,
            )
        except (requests.ConnectionError, requests.Timeout) as exc:
            if refusals is not None:
                refusals[type(exc).__name__] += 1
            continue
        if reply.status_code in (503, 504):
            if refusals is not None:
                # Preserve only known error classes from the internal handler.
                reason = reply.text
                if reason not in {
                    "NotLeader",
                    "UnknownGroup",
                    "ReadUnavailable",
                    "CatalogRoutingUnavailable",
                    "CatalogPublicationProofPending",
                    "DeadlineExceeded",
                    "Timeout",
                }:
                    reason = str(reply.status_code)
                refusals[reason] += 1
            continue
        reply.raise_for_status()
        magic, state, term, index, outcome, cut = struct.unpack(
            ">8sBQQBQ", reply.content
        )
        assert magic == b"AFMOPR01"
        assert cut > 0 and cut >= request["operation"]["observed_index"]
        if state == 4:
            assert term > 0 and index > 0 and 1 <= outcome <= 7
        else:
            assert state in (1, 2, 3) and (term, index, outcome) == (0, 0, 0)
        return (state, term, index, outcome), cut
    return None


def _try_identified_managed_write(post, peers, request):
    """Use the same operation identity across owner changes and lost replies."""
    assert request["operation"] is not None
    for peer in peers:
        try:
            reply = post(
                peer + "/internal/v1/managed/point-write-v1",
                headers=_managed_write_headers(),
                json=request,
                timeout=8,
            )
        except (requests.ConnectionError, requests.Timeout):
            pass
        else:
            evidence = reply.headers.get("X-Antfly-Raft-Mutation-Outcome")
            if reply.status_code in (503, 504) and evidence == "not-proposed-v1":
                continue
            if reply.status_code == 200:
                assert evidence == "committed-v1"
                receipt = reply.json()
                assert receipt["term"] > 0 and receipt["index"] > 0
                assert receipt["rows_affected"] in (0, 1)
                return peer, receipt
            assert reply.status_code == 504 and evidence == "unknown-v1", (
                reply.status_code,
                evidence,
                reply.text,
            )

        # An observation failure cannot authorize a new submission. Only a
        # successful quorum read can return unknown for this exact identity.
        lookup = {k: request[k] for k in ("lookup", "expected", "grant", "operation")}
        refusals = Counter()
        observed = wait_until(
            lambda lookup=lookup, refusals=refusals: _observe_managed_point(
                post, peers, lookup, refusals
            ),
            timeout_s=15,
            interval_s=0.25,
        )
        assert observed is not None, (
            f"managed write receipt unavailable after submission {dict(refusals)}"
        )
        (state, term, index, outcome), _ = observed
        if state == 1:
            return None
        assert state == 4 and outcome in (1, 6), observed
        return peer, {"term": term, "index": index, "rows_affected": int(outcome == 1)}
    return None


def test_managed_point_receipt_reconciles_only_the_original_operation(monkeypatch):
    monkeypatch.setattr(sys.modules[__name__], "internal_service_headers", dict)
    peers = ["http://a", "http://b"]
    request = {
        "expected": {"group_id": 4},
        "lookup": {"key_hex": "ff"},
        "grant": "test",
        "operation": {"id": [8] * 16, "observed_index": 12},
        "condition": {"absent": {}},
        "row": {"json": "{}"},
    }
    header = "X-Antfly-Raft-Mutation-Outcome"
    pending = Mock(status_code=504, headers={header: "unknown-v1"})

    def observation(state, term=0, index=0, outcome=0, cut=19):
        return Mock(
            status_code=200,
            content=struct.pack(
                ">8sBQQBQ", b"AFMOPR01", state, term, index, outcome, cut
            ),
        )

    for loss, outcome, rows in ((pending, 1, 1), (requests.Timeout(), 6, 0)):
        post = Mock(
            side_effect=[loss, Mock(status_code=503), observation(4, 3, 17, outcome)]
        )
        _, receipt = _try_identified_managed_write(post, peers, request)
        assert receipt == {"term": 3, "index": 17, "rows_affected": rows}
        write, first, second = post.call_args_list
        assert write.args[0].endswith("/point-write-v1")
        assert write.kwargs["headers"]["X-Antfly-Managed-Write-Observe-Ms"] == "5900"
        for read in (first, second):
            assert read.args[0].endswith("/point-read-v1")
            assert (
                1000
                < int(read.kwargs["headers"]["X-Antfly-Managed-Read-Remaining-Ms"])
                <= 1900
            )
            assert read.kwargs["json"] == {
                k: request[k] for k in ("lookup", "expected", "grant", "operation")
            }
    clock = Mock(side_effect=[0, 0.1, 2.0])
    with monkeypatch.context() as patch:
        patch.setattr(time, "monotonic", clock)
        post = Mock(
            side_effect=[
                Mock(status_code=503, text="NotLeader"),
                Mock(status_code=504, text="private"),
            ]
        )
        refusals = Counter()
        assert _observe_managed_point(post, peers, request, refusals) is None
        assert refusals == {"NotLeader": 1, "504": 1}
        assert [
            call.kwargs["headers"]["X-Antfly-Managed-Read-Remaining-Ms"]
            for call in post.call_args_list
        ] == ["1805", "950"]

    post = Mock(side_effect=[pending, observation(1)])
    assert _try_identified_managed_write(post, peers, request) is None
    assert post.call_count == 2
    for invalid in (
        observation(2),
        observation(3),
        observation(4, 3, 17, 2),
        observation(4, 3, 17, 1, cut=11),
        observation(4, 0, 17, 1),
    ):
        post = Mock(side_effect=[pending, invalid])
        with pytest.raises(AssertionError):
            _try_identified_managed_write(post, peers, request)
        assert post.call_count == 2
    post = Mock(return_value=pending)
    monkeypatch.setattr(sys.modules[__name__], "wait_until", lambda *a, **kw: None)
    with pytest.raises(AssertionError, match="receipt unavailable"):
        _try_identified_managed_write(post, peers, request)
    assert post.call_count == 1


def _managed_document_get(
    client,
    url,
    *,
    params=None,
    auth=None,
    private_values=(),
    timeout_s=30,
    read_timeout_s=5,
):
    """Retry an unavailable read across handoff. Every access decision is final."""
    deadline = time.monotonic() + timeout_s
    attempts = Counter()

    def probe():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        try:
            result = client.get(
                url,
                auth=auth,
                params=params,
                allow_redirects=False,
                timeout=Timeout(total=remaining, connect=5, read=read_timeout_s),
            )
        except (requests.Timeout, requests.ConnectionError) as error:
            attempts[type(error).__name__] += 1
            return None
        if result.status_code in (503, 504):
            if any(value and value in result.text for value in private_values):
                pytest.fail("private value in managed read error")
            attempts[result.status_code] += 1
            return None
        return result

    response = wait_until(
        probe,
        timeout_s=timeout_s,
        interval_s=0.25,
        ready_when=lambda result: result is not None,
    )
    assert response is not None, ("managed GET unavailable", dict(attempts))
    return response


def test_managed_document_get_preserves_the_first_access_decision():
    for status in (200, 307, 403, 404, 409, 500):
        client = Mock()
        decision = requests.Response()
        decision.status_code = status
        client.get.side_effect = [requests.ReadTimeout(), decision]
        assert _managed_document_get(client, "http://fixture", timeout_s=3) is decision
        assert client.get.call_count == 2
        assert client.get.call_args.kwargs["allow_redirects"] is False
    for status in (503, 504):
        client = Mock()
        client.get.return_value = Mock(status_code=status, text="sensitive")
        with pytest.raises(pytest.fail.Exception, match="private value"):
            _managed_document_get(
                client, "http://fixture", private_values=("sensitive",)
            )
        assert client.get.call_count == 1


def test_managed_document_get_caps_cold_reads_by_the_remaining_window(monkeypatch):
    clock = Mock()
    monkeypatch.setattr(sys.modules[__name__], "time", clock)
    client = Mock()
    refusal = requests.Response()
    refusal.status_code = 403
    client.get.side_effect = [requests.ReadTimeout(), refusal]
    clock.monotonic.side_effect = [100, 101, 138]
    result = _managed_document_get(
        client, "http://fixture", timeout_s=40, read_timeout_s=30
    )
    assert result is refusal
    first, last = (c.kwargs["timeout"] for c in client.get.call_args_list)
    assert first.total == 39 and first.connect_timeout == 5
    first.start_connect()
    assert first.read_timeout == 30
    assert last.total == last.connect_timeout == 2
    last.start_connect()
    assert 0 < last.read_timeout <= 2


def _managed_enrollment_sql(
    post,
    url,
    auth,
    action,
    statement,
    parameters,
    ticket=None,
    expected=200,
    prepared_id=None,
):
    """Only an identical, authenticated ticket can recover a lost completion."""
    if action not in ("prepare", "observe", "execute") or (
        action != "prepare" and not ticket
    ):
        raise AssertionError("invalid managed SQL request")
    if expected != 200 and (action != "observe" or expected != 403):
        raise AssertionError("negative executions require the single-shot denial probe")
    request = {"parameters": parameters}
    if prepared_id is None:
        request["statement"] = statement
    else:
        url += f"/prepared/{prepared_id}/execute"
    managed = {} if ticket is None else {"ticket": ticket}
    attempts = Counter()
    deadline = time.monotonic() + 60
    attempt = action
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            response = post(
                url,
                json={**request, "managed_write": {**managed, "action": attempt}},
                auth=auth,
                timeout=Timeout(total=remaining, connect=5, read=25),
                allow_redirects=False,
            )
        except (requests.ConnectionError, requests.Timeout) as error:
            attempts[attempt, type(error).__name__] += 1
        else:
            if time.monotonic() > deadline:
                break
            status = response.status_code
            try:
                body = response.json()
            except ValueError:
                body = None
            code = body.get("code") if isinstance(body, dict) else None
            if not isinstance(code, str) or not re.fullmatch(r"[0-9A-Z]{5}", code):
                code = None
            if (
                status in (503, 504)
                or (status, code) == (409, "40003")
                or (action == "execute" and (status, code) == (400, "57014"))
            ):
                attempts[attempt, status, code] += 1
            else:
                required = 200 if attempt != action else expected
                if (
                    status != required
                    or response.headers.get("Cache-Control") != "no-store"
                ):
                    raise AssertionError(
                        f"managed SQL {attempt} HTTP {status} code={code}"
                    )
                if not isinstance(body, dict):
                    raise AssertionError("invalid managed SQL response")
                if required == 403 and code != "42501":
                    raise AssertionError(
                        "expected SQLSTATE 42501 for revoked managed ticket"
                    )
                if attempt == action:
                    return body
                # A successful observation is not the EXECUTE completion.
                # Reuse the original ticket, including when it is committed.
                observed = body.get("managed_write")
                if not isinstance(observed, dict) or observed.get("state") not in (
                    "unknown",
                    "committed",
                ):
                    raise AssertionError("unusable managed SQL ticket observation")
                attempts[attempt, observed["state"]] += 1
                attempt = action
                continue
        # An uncertain execution always goes through OBSERVE. Unavailable
        # observations stay in this state and never reissue a mutation.
        if action == "execute":
            attempt = "observe"
        time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))
    raise AssertionError(f"managed SQL unavailable: {dict(attempts)}")


def test_managed_enrollment_sql_observes_one_ticket_across_response_loss(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)
    )

    def reply(status, body):
        response = Mock(status_code=status, headers={"Cache-Control": "no-store"})
        response.json.return_value = body
        return response

    def run(post, action="execute", expected=200):
        return _managed_enrollment_sql(
            post,
            "http://owner/sql",
            ("user", "private"),
            action,
            None,
            [24],
            "original",
            expected,
            prepared_id="session",
        )

    ok = reply(200, {"rows_affected": 1})
    denied = reply(403, {"code": "42501", "message": "private"})
    for state in ("unknown", "committed"):
        observed = reply(200, {"managed_write": {"state": state}})
        post = Mock(
            side_effect=[requests.ReadTimeout(), reply(503, None), observed, ok]
        )
        assert run(post) == {"rows_affected": 1}
        assert post.call_count == 4
        for item, action in zip(
            post.call_args_list,
            ("execute", "observe", "observe", "execute"),
            strict=True,
        ):
            assert item.args == ("http://owner/sql/prepared/session/execute",)
            assert item.kwargs["allow_redirects"] is False
            assert item.kwargs["timeout"].connect_timeout == 5
            assert item.kwargs["json"] == {
                "parameters": [24],
                "managed_write": {"action": action, "ticket": "original"},
            }

    for history in (
        [denied],
        [reply(307, None)],
        [requests.ReadTimeout(), denied],
        [
            reply(409, {"code": "40003"}),
            reply(200, {"managed_write": {"state": "expired"}}),
        ],
    ):
        post = Mock(side_effect=history)
        with pytest.raises(AssertionError) as failure:
            run(post)
        assert "private" not in str(failure.value)
        assert post.call_count == len(history)

    for body in ({}, {"code": "40003"}, {"code": "42501private"}):
        post = Mock(return_value=reply(403, body))
        with pytest.raises(AssertionError, match="42501"):
            run(post, "observe", 403)
        post.assert_called_once()
    post = Mock(return_value=denied)
    assert run(post, "observe", 403)["code"] == "42501"
    with pytest.raises(AssertionError, match="single-shot"):
        run(post, expected=403)
    post.assert_called_once()

    def blocked(*_args, **kwargs):
        now[0] += min(25, kwargs["timeout"].total)
        raise requests.ReadTimeout("private")

    post = Mock(side_effect=blocked)
    with pytest.raises(AssertionError, match="managed SQL unavailable"):
        run(post)
    assert [
        p.kwargs["json"]["managed_write"]["action"] for p in post.call_args_list
    ] == ["execute", "observe", "observe"]
    assert post.call_args_list[-1].kwargs["timeout"].total == 9.5


def _require_managed_intent_denial(
    post, url, *, auth, statement, changed_parameters, ticket, observe_original
):
    """A denial of OBSERVE cannot stand in for a denial of EXECUTE."""

    def uncommitted():
        if observe_original()["managed_write"] != {"state": "unknown"}:
            raise AssertionError("original ticket changed during intent denial")

    uncommitted()
    try:
        response = post(
            url,
            auth=auth,
            json={
                "statement": statement,
                "parameters": changed_parameters,
                "managed_write": {"action": "execute", "ticket": ticket},
            },
            timeout=Timeout(total=30, connect=5, read=30),
            allow_redirects=False,
        )
    except (requests.ConnectionError, requests.Timeout):
        # A lost denial is not proof. Read only the original authorized
        # tuple, never replay the changed request or print its contents.
        uncommitted()
        raise AssertionError("missing direct managed EXECUTE denial") from None
    uncommitted()
    if (
        response.status_code != 403
        or response.headers.get("Cache-Control") != "no-store"
    ):
        raise AssertionError(
            f"expected no-store EXECUTE denial, got HTTP {response.status_code}"
        )
    try:
        denied = response.json().get("code") == "42501"
    except (ValueError, AttributeError):
        denied = False
    if not denied:
        raise AssertionError("expected SQLSTATE 42501 for mismatched intent")


def test_managed_intent_denial_requires_a_direct_refusal_and_unchanged_ticket():
    def reply(status=403, code="42501", cache="no-store"):
        response = Mock(status_code=status, headers={"Cache-Control": cache})
        response.json.return_value = {"code": code, "message": "private"}
        return response

    def probe(post, observe):
        _require_managed_intent_denial(
            post,
            "http://owner/sql",
            auth=("writer", "private"),
            statement="INSERT",
            changed_parameters=[25],
            ticket="original",
            observe_original=observe,
        )

    pending = {"managed_write": {"state": "unknown"}}
    committed = {"managed_write": {"state": "committed"}}
    for result, expected in (
        (reply(), None),
        (reply(200), "EXECUTE denial"),
        (reply(307), "EXECUTE denial"),
        (reply(503), "EXECUTE denial"),
        (reply(code="40003"), "42501"),
        (reply(cache="public"), "no-store"),
        (requests.ReadTimeout("private"), "missing direct"),
        (requests.ConnectionError("private"), "missing direct"),
    ):
        observe = Mock(return_value=pending)
        post = Mock(side_effect=[result])
        if expected is None:
            probe(post, observe)
        else:
            with pytest.raises(AssertionError, match=expected) as failure:
                probe(post, observe)
            assert "private" not in str(failure.value)
        assert observe.call_count == 2
        post.assert_called_once()
        sent = post.call_args.kwargs
        assert sent["allow_redirects"] is False
        assert sent["timeout"].total == 30 and sent["timeout"].connect_timeout == 5
        assert sent["json"]["parameters"] == [25]
        assert sent["json"]["managed_write"] == {
            "action": "execute",
            "ticket": "original",
        }
    for observations in ([committed], [pending, committed]):
        post = Mock(return_value=reply())
        with pytest.raises(AssertionError, match="original ticket changed"):
            probe(post, Mock(side_effect=observations))
        assert post.call_count == len(observations) - 1


def _submit_document_batch(send, *, timeout_s):
    # This fixture talks directly to the gateway. Only its explicit
    # pre-admission 503 can be retried. requests.Response is falsey for
    # *all* HTTP errors, including the gateway's unknown-outcome 409.
    return wait_until(
        send,
        ready_when=lambda reply: reply is not None and reply.status_code != 503,
        timeout_s=timeout_s,
        interval_s=0.25,
    )


def test_managed_document_batch_never_retries_an_ambiguous_reply():
    for status in (400, 403, 409, 500, 504):
        reply = requests.Response()
        reply.status_code = status
        once = iter([reply])
        assert _submit_document_batch(lambda: next(once), timeout_s=1) is reply
    refused, accepted = requests.Response(), requests.Response()
    refused.status_code, accepted.status_code = 503, 201
    consecutive = iter([refused, accepted])
    assert _submit_document_batch(lambda: next(consecutive), timeout_s=5) is accepted


_CHECKPOINT_ROSTER = hashlib.sha256(
    b"antfly-raft-voter-set-v1\0" + struct.pack(">4Q", 3, 4, 5, 6)
).hexdigest()
_CHECKPOINT_ENTRIES = 4096
_CHECKPOINT_WRITES = _CHECKPOINT_ENTRIES + 64
_CHECKPOINT_SAMPLE = (
    "checkpoint-compaction-0",
    f"checkpoint-compaction-{_CHECKPOINT_WRITES - 1}",
)
_CHECKPOINT_TRIGGER = "checkpoint-after-restore"
_CHECKPOINT_SUFFIX = tuple(f"checkpoint-after-transfer-{i}" for i in range(64))
_CHECKPOINT_LATER = (_CHECKPOINT_TRIGGER, *_CHECKPOINT_SUFFIX)


class _CheckpointDocumentReceipts:
    """Keep lost replies in the cold recovery proof without replaying a write.

    Only the fixture's fresh, single-writer keys can be reconciled by comparing
    the complete document. A match would not identify a general client request.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._confirmed = set()
        self._unknown = set()
        self._before_transfer = None
        self._before_restart = None
        self._expected_cold = None
        self._versions = {}
        self._decrypted = set()

    def observe(self, key, response):
        if response.status_code == 201:
            inserted = response.json()["inserted"]
            assert type(inserted) is int and inserted == 1, key
            destination = self._confirmed
        else:
            assert response.status_code == 409, (key, response.status_code)
            assert (
                response.headers.get("X-Antfly-Raft-Mutation-Outcome") == "unknown-v1"
            ), key
            outcome = response.json()
            assert outcome["code"] == "managed_batch_outcome_unknown", key
            assert outcome["retryable"] is False, key
            destination = self._unknown
        with self._lock:
            assert key not in self._confirmed and key not in self._unknown, key
            destination.add(key)

    def verification_keys(self, sample, *, transferred=False):
        # Do not let later successes count toward the pre-transfer checkpoint.
        # The first write after the election may have an unresolved receipt.
        # Require a full watermark interval of confirmations across the 65
        # later writes and verify every one of those rows after cold restart.
        later = _CHECKPOINT_LATER if transferred else ()
        attempted = self._confirmed | self._unknown
        # Report counts, not thousands of keys, on a failed checkpoint.
        missing = {*sample, *later} - attempted
        assert not missing, sorted(missing)
        total = len(attempted)
        assert total == _CHECKPOINT_WRITES + len(later)
        after = len(self._confirmed.intersection(later))
        before = len(self._confirmed) - after
        assert before >= _CHECKPOINT_ENTRIES, before
        if transferred:
            assert after >= len(_CHECKPOINT_SUFFIX), after
        return tuple(dict.fromkeys((*sample, *later, *sorted(self._unknown))))

    @staticmethod
    def _observe_row(key, response, expected, *, allow_absence):
        if allow_absence and response.status_code == 404:
            # A missing route can also return 404. Only accept the managed,
            # unfiltered lookup's denial-free absence response. Do not print
            # an unexpected body, which may contain a protected value.
            if (
                response.content != b"not found"
                or response.headers.get("Cache-Control") != "private, no-store"
                or response.headers.get("Content-Type", "").split(";")[0]
                != "text/plain"
                or "X-Antfly-Version" in response.headers
            ):
                raise AssertionError(f"invalid checkpoint absence for {key}")
            return None
        assert response.status_code == 200, (key, response.status_code)
        if response.json() != expected:
            raise AssertionError(f"checkpoint document mismatch for {key}")
        raw = response.headers.get("X-Antfly-Version", "")
        assert re.fullmatch(r"[1-9][0-9]{0,19}", raw) and int(raw) < 2**64, key
        return int(raw)

    def reconcile_prefix(
        self,
        sample,
        read_document,
        tables,
        expected,
        *,
        before_transfer=False,
        transferred=False,
    ):
        """Observe uncertain single-writer keys while the original data is live."""
        prior = self._before_transfer
        assert self._before_restart is None
        assert not (before_transfer and transferred)
        assert (prior is not None) == transferred, (
            "missing or unexpected transfer observation"
        )
        keys = self.verification_keys(sample, transferred=transferred)
        assert set(_CHECKPOINT_SAMPLE) <= set(sample)
        attempted = self._confirmed | self._unknown
        assert all(
            f"checkpoint-compaction-{i}" in attempted for i in range(_CHECKPOINT_WRITES)
        )
        prefix_unknown = self._unknown.difference(_CHECKPOINT_LATER)
        pending = prefix_unknown.difference(sample)
        current = {}

        def observe(key, response):
            # A prior 404 is an observation at one read cut, not proof of
            # non-admission. A later visible result must survive every cut.
            previous = prior.get(key) if prior is not None else None
            version = self._observe_row(
                key,
                response,
                expected,
                allow_absence=key in pending and previous is None,
            )
            if previous is not None:
                assert version == previous, key
            current[key] = version

        if prefix_unknown:
            first, last = _CHECKPOINT_SAMPLE
            self._read_rows(
                (first, *sorted(pending), last),
                read_document,
                tables,
                observe,
                phase="before transfer" if before_transfer else "before restart",
            )
        if before_transfer:
            self._before_transfer = current
        else:
            self._before_restart = current
            self._expected_cold = set(keys)
        return keys

    def check_cold_row(self, key, response, expected, *, decrypted=False):
        prior = (
            self._versions
            if decrypted or key in self._versions
            else self._before_restart or {}
        )
        version = self._observe_row(
            key, response, expected, allow_absence=key in prior and prior[key] is None
        )
        if decrypted or key in self._versions or prior.get(key) is not None:
            assert key in prior and version == prior[key], key
        if decrypted:
            self._decrypted.add(key)
        else:
            self._versions[key] = version

    def outcome_counts(self):
        """Only 201s count toward the write thresholds, even after a visible read."""
        warm = self._before_restart
        assert warm is not None
        assert self._expected_cold == self._versions.keys() == self._decrypted
        absent = sum(self._versions[k] is None for k in self._unknown)
        return dict(
            confirmed=len(self._confirmed),
            unknown=len(self._unknown),
            unknown_visible=len(self._unknown) - absent,
            unknown_absent=absent,
            first_visible_after_transfer=sum(
                v is None and warm[k] is not None
                for k, v in (self._before_transfer or {}).items()
            ),
            first_visible_after_restart=sum(
                v is None and self._versions[k] is not None for k, v in warm.items()
            ),
        )

    def check_cold_rows(
        self, keys, read_document, tables, expected, *, decrypted=False
    ):
        def check(key, response):
            self.check_cold_row(key, response, expected, decrypted=decrypted)

        self._read_rows(
            keys, read_document, tables, check, phase="recovery", decrypted=decrypted
        )

    @staticmethod
    def _read_rows(keys, read_document, tables, check, *, phase, decrypted=False):
        # Check the whole recovered prefix and suffix within one catch-up
        # window. A slow handoff can consume part of the window on any GET.
        deadline = time.monotonic() + 120
        params = {"decrypt": "true"} if decrypted else None
        for position, key in enumerate(keys, 1):
            try:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError("checkpoint read deadline expired")
                # A cold GET can make two 12 s catalog reads before the
                # point exchange. Keep the 5 s connect cap without canceling
                # an admitted read while the voter finishes routing.
                response = read_document(
                    tables + f"/documents/{key}",
                    params,
                    timeout_s=remaining,
                    read_timeout_s=30,
                )
                check(key, response)
                if time.monotonic() >= deadline:
                    raise AssertionError("checkpoint read deadline expired")
            except AssertionError as error:
                error.add_note(
                    f"checkpoint {phase} row {position}/{len(keys)} decrypted={decrypted}"
                )
                raise


def _checkpoint_metadata(cluster, deadline: float) -> dict | None:
    # Refresh the owner on each poll. Only the raw voter reports and catalog
    # incarnation are needed here, never table-name lookups on the data nodes.
    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        owner = cluster.metadata_work_owner_once(request_timeout_s=min(1, remaining))
        remaining = deadline - time.monotonic()
        if owner is None or remaining <= 0:
            return None
        response = cluster.metadata_snapshot_response(
            owner, request_timeout_s=min(3, remaining)
        )
    except (requests.Timeout, requests.ConnectionError):
        return None
    if response.status_code in (503, 504):
        return None
    response.raise_for_status()
    snapshot = response.json()
    return snapshot if time.monotonic() < deadline else None


def _checkpoint_voter(row, *, term, minimum):
    # Managed file cohorts publish their own Raft status, including when
    # the ordinary shard host is QuePaxa. The durable applied watermark
    # can trail the live membership index while a checkpoint is flushing.
    return (
        type(row.get("raft_term")) is int
        and row["raft_term"] == term
        and row.get("local_voter") is True
        and row.get("voter_count") == 3
        and row.get("voter_set_known") is True
        and _binary_hex(row["voter_set_fingerprint"]) == _CHECKPOINT_ROSTER
        and row.get("joint_consensus") is False
        and row.get("transition_pending") is False
        and type(row.get("raft_applied_index")) is int
        and row["raft_applied_index"] >= minimum
    )


class _CheckpointPair(NamedTuple):
    term: int
    roots: dict[int, int]
    reporters: dict[int, int]
    applied: dict[int, int]


def _checkpoint_transfer_pair(snapshot, group, donor, spare, cut, *, before=None):
    """One current donor and spare quorum, independent of the disk being reseeded."""
    members = {donor, spare}
    if len(members) != 2 or not members <= {4, 5, 6} or cut <= 0:
        raise AssertionError("invalid managed transfer pair")

    def identity(value, bits):
        # The public numeric encoding may quote a wide unsigned integer.
        if type(value) is str and re.fullmatch(r"[1-9][0-9]{0,38}", value):
            value = int(value)
        return value if type(value) is int and 0 < value < 1 << bits else None

    stores = {}
    rows = {}
    for store in snapshot["stores"]:
        node = store["store_id"]
        if node in members:
            if node in stores:
                return None
            stores[node] = store
        for row in store.get("group_statuses", ()):
            if row["group_id"] == group:
                if node in rows:
                    return None
                rows[node] = row
    if members != stores.keys() or not members <= rows.keys():
        return None
    term = rows[donor].get("raft_term")
    if type(term) is not int or term <= (before.term if before else 0):
        return None
    for node, row in rows.items():
        if row["raft_term"] > term or (
            row["raft_term"] == term and row["local_leader"] is not (node == donor)
        ):
            return None
    pair = _CheckpointPair(term, {}, {}, {})
    for node, store in stores.items():
        row = rows[node]
        root = identity(store.get("replica_root_incarnation"), 128)
        reporter = identity(store.get("reporter_incarnation"), 64)
        if (
            store.get("node_id") != node
            or store.get("live") is not True
            or store.get("drain_requested") is not False
            or not identity(store.get("status_generation"), 64)
            or not reporter
            or not root
            or not _checkpoint_voter(row, term=term, minimum=cut)
        ):
            return None
        if before and (
            reporter == before.reporters[node] or root != before.roots[node]
        ):
            return None
        pair.roots[node] = root
        pair.reporters[node] = reporter
        pair.applied[node] = row["raft_applied_index"]
    if len(set(pair.reporters.values())) != 2 or len(set(pair.roots.values())) != 2:
        return None
    return pair


def _wait_checkpoint_transfer_pair(cluster, group, donor, spare, cut, *, before=None):
    deadline = time.monotonic() + 60

    def sample():
        snapshot = _checkpoint_metadata(cluster, deadline)
        if snapshot is None:
            return None
        if snapshot["status"]["metadata_incarnation"] != cluster.catalog_incarnation:
            raise AssertionError("checkpoint catalog incarnation changed")
        return _checkpoint_transfer_pair(
            snapshot, group, donor, spare, cut, before=before
        )

    ready = wait_until(sample, timeout_s=60, interval_s=0.5)
    assert ready is not None, (
        "managed checkpoint quorum unavailable",
        group,
        donor,
        spare,
        cut,
    )
    return ready


def test_checkpoint_transfer_requires_fresh_donor_and_spare_from_one_report():
    def sample(term, boot):
        def store(node):
            return dict(
                store_id=node,
                node_id=node,
                live=True,
                drain_requested=False,
                reporter_incarnation=boot + node,
                replica_root_incarnation=str((1 << 100) + node),
                status_generation=1 if boot else 80,
                group_statuses=[
                    dict(
                        group_id=23,
                        local_leader=node == 4,
                        local_voter=True,
                        voter_count=3,
                        voter_set_known=True,
                        voter_set_fingerprint=list(bytes.fromhex(_CHECKPOINT_ROSTER)),
                        raft_term=term,
                        raft_membership_index=4210,
                        raft_applied_index=4100 + node,
                        joint_consensus=False,
                        transition_pending=False,
                    )
                ],
            )

        # No ordinary placement or report from the lagging disk is needed.
        return {
            "status": {"metadata_incarnation": "cohort"},
            "stores": [store(4), store(6)],
        }

    def select(snapshot, **kwargs):
        return _checkpoint_transfer_pair(snapshot, 23, 4, 6, 4100, **kwargs)

    old = select(sample(8, 0))
    fresh = sample(9, 100)
    current = select(fresh, before=old)
    assert current.term == 9 and current.applied == {4: 4104, 6: 4106}
    assert select(sample(8, 100), before=old) is None
    assert select(sample(9, 0), before=old) is None
    for node in (4, 6):
        position = 0 if node == 4 else 1
        for field, bad in (
            ("reporter_incarnation", node),
            ("replica_root_incarnation", "9"),
            ("reporter_incarnation", 0),
            ("status_generation", 0),
            ("live", False),
            ("node_id", 5),
            ("drain_requested", True),
        ):
            broken = sample(9, 100)
            broken["stores"][position][field] = bad
            assert select(broken, before=old) is None, (node, field)
        for field, bad in (
            ("group_id", 24),
            ("raft_applied_index", 4099),
            ("raft_term", 10),
            ("local_leader", node != 4),
            ("local_voter", False),
            ("voter_count", 2),
            ("voter_set_known", False),
            ("voter_set_fingerprint", [0] * 32),
            ("transition_pending", True),
            ("joint_consensus", True),
        ):
            broken = sample(9, 100)
            broken["stores"][position]["group_statuses"][0][field] = bad
            assert select(broken, before=old) is None, (node, field)
    duplicate = sample(9, 100)
    duplicate["stores"].append(duplicate["stores"][0])
    assert select(duplicate, before=old) is None
    conflicting = sample(9, 100)
    conflicting["stores"].append(
        dict(
            store_id=5,
            group_statuses=[dict(group_id=23, raft_term=9, local_leader=True)],
        )
    )
    assert select(conflicting, before=old) is None


def test_checkpoint_data_leader_refreshes_owner_after_a_transient_probe():
    cluster = Mock(spec=ManagedEnrollmentCluster)
    cluster.metadata_work_owner_once.side_effect = [0, 1, 2, 1, 1]
    report = {
        "group_id": 23,
        "raft_term": 8,
        "local_leader": True,
        "local_voter": True,
        "voter_count": 3,
        "voter_set_known": True,
        "voter_set_fingerprint": list(
            hashlib.sha256(
                b"antfly-raft-voter-set-v1\0" + struct.pack(">4Q", 3, 4, 5, 6)
            ).digest()
        ),
        "joint_consensus": False,
        "transition_pending": False,
        "raft_applied_index": 300,
    }

    def observed(store, term):
        response = Mock(status_code=200)
        response.json.return_value = {
            "stores": [
                {"store_id": store, "group_statuses": [{**report, "raft_term": term}]}
            ]
        }
        return response

    cluster.metadata_snapshot_response.side_effect = [
        requests.ReadTimeout(),
        Mock(status_code=503),
        observed(5, 7),
        # A retained report from the stopped spare cannot establish that
        # the recovering pair elected a donor, even at a newer term.
        observed(6, 8),
        observed(4, 9),
    ]
    leader = ManagedEnrollmentCluster.checkpoint_data_leader(
        cluster, 23, offline=6, after_term=7
    )
    assert leader == 4
    assert [c.args[0] for c in cluster.metadata_snapshot_response.call_args_list] == [
        0,
        1,
        2,
        1,
        1,
    ]


def test_checkpoint_data_leader_surfaces_failed_authorization():
    cluster = Mock(spec=ManagedEnrollmentCluster)
    cluster.metadata_work_owner_once.return_value = 0
    denied = requests.Response()
    denied.status_code = 403
    cluster.metadata_snapshot_response.return_value = denied
    with pytest.raises(requests.HTTPError):
        ManagedEnrollmentCluster.checkpoint_data_leader(cluster, 23)
    cluster.metadata_snapshot_response.assert_called_once()


def test_checkpoint_reopen_refreshes_reports_and_requires_a_new_term(tmp_path):
    cluster = Mock(spec=ManagedEnrollmentCluster)
    artifact = tmp_path / "state-4100-5.snap"
    artifact.touch()
    cluster.metadata_work_owner_once.side_effect = [0, 1, 2, 0, 1]

    def observed(term, applied):
        report = {
            "group_id": 23,
            "local_voter": True,
            "raft_term": term,
            "raft_applied_index": applied,
        }
        response = Mock(status_code=200)
        response.json.return_value = {
            "stores": [{"store_id": 4, "group_statuses": [report]}]
        }
        return response

    cluster.metadata_snapshot_response.side_effect = [
        requests.ReadTimeout(),
        Mock(status_code=503),
        observed(5, 4101),
        observed(6, 4099),
        observed(6, 4100),
    ]
    ManagedEnrollmentCluster.require_reopened_checkpoint(cluster, 23, 4, artifact)
    assert [c.args[0] for c in cluster.metadata_snapshot_response.call_args_list] == [
        0,
        1,
        2,
        0,
        1,
    ]
    cluster.metadata_snapshot.assert_not_called()


@pytest.mark.parametrize(
    ("mode", "retain_copy"), [("local", False), ("transfer", True)]
)
def test_document_checkpoint_audits_stopped_voters_before_restart(
    monkeypatch, mode, retain_copy
):
    observed = Mock()

    class Cluster(ManagedEnrollmentCluster):
        def __init__(self):
            self.data_procs = [observed.first, observed.second, observed.third]
            self.catalog_read = observed.route
            self.restart_crashed_node = observed.restart

    cluster = Cluster()
    artifact = Path("snapshots/state-4100-5.snap")
    route = {"range": {"group_id": 23}}
    observed.route.return_value = route
    monkeypatch.setattr(
        sys.modules[__name__], "_audit_ordinary_checkpoint", observed.audit
    )
    cluster.cold_restart_document_checkpoint(23, 5, artifact, mode)
    assert observed.mock_calls == [
        call.route(
            {
                "managed_table_point_route": {
                    "target": {"table": "enrolled_records"},
                    "key_hex": b"visit-a".hex(),
                    "require_serving": True,
                }
            }
        ),
        call.first.kill(),
        call.second.kill(),
        call.third.kill(),
        call.first.wait(timeout=10),
        call.second.wait(timeout=10),
        call.third.wait(timeout=10),
        call.audit(cluster, route, artifact, 5, retain_copy=retain_copy),
        call.restart(metadata=False, index=0),
        call.restart(metadata=False, index=1),
        call.restart(metadata=False, index=2),
    ]

    observed.reset_mock()
    observed.audit.side_effect = AssertionError("retained inventory rejected")
    with pytest.raises(AssertionError, match="retained inventory rejected"):
        cluster.cold_restart_document_checkpoint(23, 5, artifact, mode)
    observed.restart.assert_not_called()


def test_checkpoint_prefix_requires_all_voters_in_one_report():
    cluster = Mock(spec=ManagedEnrollmentCluster)
    cluster.checkpoint_voter_indexes.side_effect = [
        {},
        {4: 99, 5: 100, 6: 100},
        {4: 110, 5: 110},
        {4: 111, 6: 110},
        {4: 112, 5: 110, 6: 111},
    ]
    prefix = ManagedEnrollmentCluster.require_checkpoint_prefix(
        cluster, 23, 4, minimum=100, peers=(5, 6)
    )
    assert prefix == 110
    calls = cluster.checkpoint_voter_indexes.call_args_list
    assert len(calls) == 5
    assert len({c.args[1] for c in calls}) == 1


def test_checkpoint_document_reconciles_only_explicit_unknowns_after_restart():
    receipts = _CheckpointDocumentReceipts()
    ack = requests.Response()
    ack.status_code = 201
    ack._content = b'{"inserted":1}'
    pending = requests.Response()
    pending.status_code = 409
    pending._content = b'{"code":"managed_batch_outcome_unknown","retryable":false}'
    with pytest.raises(AssertionError):
        receipts.observe("lost", pending)
    pending.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
    once = iter([pending])
    receipts.observe("lost", _submit_document_batch(lambda: next(once), timeout_s=1))
    with pytest.raises(AssertionError):
        receipts.observe("lost", ack)
    with pytest.raises(AssertionError):
        receipts.verification_keys(("first",))
    receipts.observe("last", pending)
    for i in range(_CHECKPOINT_WRITES - 2):
        receipts.observe(str(i), ack)
    assert receipts.verification_keys(("0", "last")) == ("0", "last", "lost")
    for status, code, retryable in [
        (504, "managed_batch_outcome_unknown", False),
        (409, "conflict", False),
        (409, "managed_batch_outcome_unknown", True),
    ]:
        pending.status_code = status
        pending._content = json.dumps({"code": code, "retryable": retryable}).encode()
        with pytest.raises(AssertionError):
            receipts.observe("unexpected", pending)


def test_checkpoint_document_recovery_shares_one_deadline_across_rows(monkeypatch):
    clock = Mock()
    monkeypatch.setattr(sys.modules[__name__], "time", clock)
    receipts = _CheckpointDocumentReceipts()
    row = requests.Response()
    row.status_code = 200
    row._content = b'{"visits":3}'
    row.headers["X-Antfly-Version"] = "4181"
    read = Mock(return_value=row)
    keys = ("prefix", "suffix")
    expected = {"visits": 3}

    # The first row took longer than the ordinary interactive GET budget.
    clock.monotonic.side_effect = [100, 101, 156, 157, 159]
    receipts.check_cold_rows(keys, read, "/t", expected)
    assert [call.kwargs["timeout_s"] for call in read.call_args_list] == [119, 63]
    assert [call.args for call in read.call_args_list] == [
        ("/t/documents/prefix", None),
        ("/t/documents/suffix", None),
    ]

    for times in ([100, 101, 219, 220], [100, 101, 220]):
        read.reset_mock()
        clock.monotonic.side_effect = times
        with pytest.raises(AssertionError, match="deadline expired"):
            receipts.check_cold_rows(keys, read, "/t", expected, decrypted=True)
        read.assert_called_once_with(
            "/t/documents/prefix", {"decrypt": "true"}, timeout_s=119, read_timeout_s=30
        )

    read.reset_mock()
    row.status_code = 403
    clock.monotonic.side_effect = [100, 101]
    with pytest.raises(AssertionError, match="403"):
        receipts.check_cold_rows(keys, read, "/t", expected, decrypted=True)
    assert read.call_count == 1


def test_checkpoint_transfer_reconciles_the_first_write_without_replay():
    ack = requests.Response()
    ack.status_code = 201
    ack._content = b'{"inserted":1}'
    lost = requests.Response()
    lost.status_code = 409
    lost.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
    lost._content = b'{"code":"managed_batch_outcome_unknown","retryable":false}'
    receipts = _CheckpointDocumentReceipts()
    for i in range(_CHECKPOINT_WRITES):
        receipts.observe(f"checkpoint-compaction-{i}", ack)
    trigger = "checkpoint-after-restore"
    send = Mock(return_value=lost)
    receipts.observe(trigger, _submit_document_batch(send, timeout_s=1))
    send.assert_called_once_with()
    sample = ("checkpoint-compaction-0", trigger, "checkpoint-after-transfer-63")
    with pytest.raises(AssertionError):
        receipts.verification_keys(sample, transferred=True)
    for i in range(64):
        receipts.observe(f"checkpoint-after-transfer-{i}", ack)
    keys = receipts.verification_keys(sample, transferred=True)
    assert len(keys) == 66 and trigger in keys and "checkpoint-after-transfer-0" in keys
    with pytest.raises(AssertionError):
        receipts.verification_keys(sample)
    with pytest.raises(AssertionError):
        receipts.observe(trigger, ack)

    row = requests.Response()
    row.status_code = 404
    with pytest.raises(AssertionError):
        receipts.check_cold_row(trigger, row, {})
    row.status_code = 200
    row._content = b'{"visits":3}'
    row.headers["X-Antfly-Version"] = "4181"
    receipts.check_cold_row(trigger, row, {"visits": 3})
    private = {"visits": 3, "notes": "expected"}
    with pytest.raises(AssertionError):
        receipts.check_cold_row(trigger, row, private, decrypted=True)
    row._content = json.dumps(private).encode()
    row.headers["X-Antfly-Version"] = "4182"
    with pytest.raises(AssertionError):
        receipts.check_cold_row(trigger, row, private, decrypted=True)
    row.headers["X-Antfly-Version"] = "4181"
    receipts.check_cold_row(trigger, row, private, decrypted=True)


def _checkpoint_document_reply(version, *, decrypted=False):
    row = requests.Response()
    row.headers["Cache-Control"] = "private, no-store"
    if version is None:
        row.status_code = 404
        row.headers["Content-Type"] = "text/plain"
        row._content = b"not found"
    else:
        row.status_code = 200
        row.headers["X-Antfly-Version"] = str(version)
        row._content = (
            b'{"visits":3,"notes":"expected"}' if decrypted else b'{"visits":3}'
        )
    return row


def _checkpoint_prefix_receipts(unknown):
    receipts = _CheckpointDocumentReceipts()
    ack = requests.Response()
    ack.status_code = 201
    ack._content = b'{"inserted":1}'
    pending = requests.Response()
    pending.status_code = 409
    pending.headers["X-Antfly-Raft-Mutation-Outcome"] = "unknown-v1"
    pending._content = b'{"code":"managed_batch_outcome_unknown","retryable":false}'
    for i in range(_CHECKPOINT_WRITES):
        key = f"checkpoint-compaction-{i}"
        receipts.observe(key, pending if key in unknown else ack)
    return receipts, ack, pending


def test_checkpoint_document_tracks_visibility_without_upgrading_unknown_receipts():
    unknown = [f"checkpoint-compaction-{i}" for i in range(1208, 1264)]
    receipts, ack, _ = _checkpoint_prefix_receipts(unknown)
    public = {"visits": 3}
    versions = dict.fromkeys(unknown[:3])
    calls = []

    def read(url, params, **kwargs):
        key = url.rsplit("/", 1)[-1]
        calls.append(key)
        assert params in (None, {"decrypt": "true"})
        return _checkpoint_document_reply(versions.get(key, 11), decrypted=bool(params))

    receipts.reconcile_prefix(
        _CHECKPOINT_SAMPLE, read, "/t", public, before_transfer=True
    )
    assert calls == [_CHECKPOINT_SAMPLE[0], *unknown, _CHECKPOINT_SAMPLE[1]]
    for key in _CHECKPOINT_LATER:
        receipts.observe(key, ack)
    versions[unknown[1]] = 12
    keys = receipts.reconcile_prefix(
        (*_CHECKPOINT_SAMPLE, _CHECKPOINT_TRIGGER, _CHECKPOINT_SUFFIX[-1]),
        read,
        "/t",
        public,
        transferred=True,
    )
    assert len(keys) == 123
    versions[unknown[2]] = 13
    receipts.check_cold_rows(keys, read, "/t", public)
    with pytest.raises(AssertionError):
        receipts.outcome_counts()
    receipts.check_cold_rows(
        keys, read, "/t", {**public, "notes": "expected"}, decrypted=True
    )
    assert receipts.outcome_counts() == dict(
        confirmed=4169,
        unknown=56,
        unknown_visible=55,
        unknown_absent=1,
        first_visible_after_transfer=1,
        first_visible_after_restart=1,
    )


@pytest.mark.parametrize("phase", ["transfer", "restart", "decrypted"])
@pytest.mark.parametrize("change", ["missing", "version", "value", "denied"])
def test_checkpoint_document_visible_prefix_cannot_disappear_or_change(phase, change):
    key = "checkpoint-compaction-1208"
    receipts, ack, _ = _checkpoint_prefix_receipts({key})
    row = _checkpoint_document_reply(31)
    public = {"visits": 3}
    invalid = _checkpoint_document_reply(
        None if change == "missing" else 32 if change == "version" else 31
    )
    if change == "value":
        invalid._content = b'{"visits":4}'
    if change == "denied":
        invalid.status_code = 403
    if phase == "transfer":
        receipts.reconcile_prefix(
            _CHECKPOINT_SAMPLE,
            Mock(return_value=row),
            "/t",
            public,
            before_transfer=True,
        )
        for later in _CHECKPOINT_LATER:
            receipts.observe(later, ack)
        read = Mock(side_effect=[row, invalid])
        with pytest.raises(AssertionError):
            receipts.reconcile_prefix(
                _CHECKPOINT_SAMPLE, read, "/t", public, transferred=True
            )
        assert read.call_count == 2
        return
    receipts.reconcile_prefix(_CHECKPOINT_SAMPLE, Mock(return_value=row), "/t", public)
    if phase == "decrypted":
        receipts.check_cold_row(key, row, public)
    with pytest.raises(AssertionError):
        receipts.check_cold_row(key, invalid, public, decrypted=phase == "decrypted")


@pytest.mark.parametrize("fault", ["route", "value", "version", "denied", "required"])
def test_checkpoint_document_only_admits_authorized_absence_for_unknown_prefix(fault):
    key = "checkpoint-compaction-1208"
    receipts, _, _ = _checkpoint_prefix_receipts({key, _CHECKPOINT_SAMPLE[0]})
    absent = _checkpoint_document_reply(None)
    if fault == "route":
        del absent.headers["Cache-Control"]
    elif fault == "value":
        absent._content = b"unexpected"
    elif fault == "version":
        absent.headers["X-Antfly-Version"] = "43"
    elif fault == "denied":
        absent.status_code = 403
    replies = (
        [absent] if fault == "required" else [_checkpoint_document_reply(11), absent]
    )
    read = Mock(side_effect=replies)
    with pytest.raises(AssertionError):
        receipts.reconcile_prefix(_CHECKPOINT_SAMPLE, read, "/t", {"visits": 3})
    assert read.call_count == len(replies)
    with pytest.raises(AssertionError):
        receipts.check_cold_row(key, _checkpoint_document_reply(None), {})


def test_checkpoint_document_unknown_absence_requires_both_cold_reads():
    key = "checkpoint-compaction-1208"
    receipts, _, _ = _checkpoint_prefix_receipts({key})
    control = _checkpoint_document_reply(11)
    absent = _checkpoint_document_reply(None)
    read = Mock(side_effect=[control, absent, control])
    public = {"visits": 3}
    receipts.reconcile_prefix(_CHECKPOINT_SAMPLE, read, "/t", public)
    with pytest.raises(AssertionError):
        receipts.check_cold_row("checkpoint-compaction-1207", absent, public)
    receipts.check_cold_row(key, absent, public)
    for reply in (control, Mock(status_code=403)):
        with pytest.raises(AssertionError):
            receipts.check_cold_row(key, reply, public, decrypted=True)
    receipts.check_cold_row(key, absent, public, decrypted=True)


def test_checkpoint_document_reconciliation_cannot_replace_direct_confirmations():
    read = Mock(return_value=_checkpoint_document_reply(11))
    public = {"visits": 3}
    receipts, _, _ = _checkpoint_prefix_receipts(
        {f"checkpoint-compaction-{i}" for i in range(65)}
    )
    with pytest.raises(AssertionError):
        receipts.reconcile_prefix(_CHECKPOINT_SAMPLE, read, "/t", public)
    receipts, ack, pending = _checkpoint_prefix_receipts(set())
    receipts.reconcile_prefix(
        _CHECKPOINT_SAMPLE, read, "/t", public, before_transfer=True
    )
    for index, key in enumerate(_CHECKPOINT_LATER):
        receipts.observe(key, pending if index < 2 else ack)
    with pytest.raises(AssertionError):
        receipts.reconcile_prefix(
            _CHECKPOINT_SAMPLE, read, "/t", public, transferred=True
        )
    read.assert_not_called()


@pytest.mark.parametrize("anchor", _CHECKPOINT_SAMPLE)
def test_checkpoint_document_uncertain_sample_still_requires_presence(anchor):
    receipts, _, _ = _checkpoint_prefix_receipts({anchor})
    rows = [
        _checkpoint_document_reply(None if key == anchor else 11)
        for key in _CHECKPOINT_SAMPLE
    ]
    with pytest.raises(AssertionError, match="404"):
        receipts.reconcile_prefix(
            _CHECKPOINT_SAMPLE, Mock(side_effect=rows), "/t", {"visits": 3}
        )


def test_checkpoint_document_cannot_skip_pre_transfer_observation():
    receipts, ack, _ = _checkpoint_prefix_receipts({"checkpoint-compaction-1208"})
    for key in _CHECKPOINT_LATER:
        receipts.observe(key, ack)
    read = Mock()
    with pytest.raises(AssertionError, match="transfer observation"):
        receipts.reconcile_prefix(
            _CHECKPOINT_SAMPLE, read, "/t", {"visits": 3}, transferred=True
        )
    read.assert_not_called()


def _startup_admission_refused(error):
    # Before libpq has a session, it formats the ErrorResponse into one
    # string. Never combine a retry flag from one attempt with another
    # attempt's refusal or ignore a conflicting receipt.
    lines = str(error).strip().splitlines()
    if len(lines) != 2 or lines[1].split() != ["DETAIL:", '{"retryable":true}']:
        return False
    prefix, marker, primary = lines[0].partition("ERROR:")
    if not marker or (prefix and not prefix.rstrip().endswith("failed:")):
        return False
    read = "A consistent SQL statement read is temporarily unavailable."
    command = "The metadata group could not admit the SQL command."
    busy = "The database was busy with competing work; the statement was not applied."
    # Direct quorum loss has a different SQLSTATE from a login settings
    # read or a command refused before proposal. libpq may drop SQLSTATE
    # during startup, but a supplied one must match the entire diagnostic.
    retry = " Retry the complete statement after a bounded delay."
    refused = " No SQL statement was executed. Retry after a bounded delay."
    expected = {
        "The database is temporarily unavailable for new connections.": "57P03",
        read: "53300",
        read + retry: "53300",
        command: "53300",
        command + refused: "53300",
        busy: "55P03",
        busy + retry: "55P03",
    }.get(primary.strip())
    return expected is not None and error.sqlstate in (None, expected)


def _connect_after_publication(connect, *args):
    # The client has sent only startup/authentication frames. The owner
    # may need a quorum read and a durable connection enrollment before
    # ReadyForQuery, even when the TCP handshake already succeeded.
    psycopg = pytest.importorskip("psycopg")
    deadline = time.monotonic() + 45
    # Authenticated enrollment has a 30s server-side budget.
    connect_timeout = 35
    while True:
        try:
            return connect(*args, connect_timeout=connect_timeout)
        except psycopg.OperationalError as exc:
            timed_out = (
                isinstance(exc, psycopg.errors.ConnectionTimeout)
                and exc.sqlstate is None
                and str(exc).strip() in ("", "connection timeout expired")
            )
            if not (timed_out or _startup_admission_refused(exc)):
                raise
            # libpq enforces a two-second minimum connect timeout.
            if deadline - time.monotonic() < 2.25:
                raise
            time.sleep(0.25)
            connect_timeout = min(35, int(deadline - time.monotonic()))
            if connect_timeout < 2:
                raise


@pytest.mark.parametrize(
    ("diagnostic", "sqlstate"),
    [
        (None, None),
        ("The database is temporarily unavailable for new connections.", "57P03"),
        ("A consistent SQL statement read is temporarily unavailable.", "53300"),
        ("The metadata group could not admit the SQL command.", "53300"),
        (
            "A consistent SQL statement read is temporarily unavailable. "
            "Retry the complete statement after a bounded delay.",
            "53300",
        ),
        (
            "The metadata group could not admit the SQL command. "
            "No SQL statement was executed. Retry after a bounded delay.",
            "53300",
        ),
        (
            "The database was busy with competing work; the statement was not applied.",
            "55P03",
        ),
        (
            "The database was busy with competing work; the statement was not applied. "
            "Retry the complete statement after a bounded delay.",
            "55P03",
        ),
    ],
)
def test_managed_pgwire_startup_retries_only_before_a_session_exists(
    monkeypatch, diagnostic, sqlstate
):
    psycopg = pytest.importorskip("psycopg")
    connection = object()
    if diagnostic is None:
        refusals = [psycopg.errors.ConnectionTimeout("connection timeout expired")]
    else:
        message = (
            'connection failed: connection to server at "127.0.0.1", port 5000 failed: '
            f'ERROR:  {diagnostic}\nDETAIL:  {{"retryable":true}}'
        )
        refusals = [
            psycopg.OperationalError(message),
            psycopg.errors.lookup(sqlstate)(message),
        ]
    monkeypatch.setattr(time, "sleep", Mock())
    for refusal in refusals:
        connect = Mock(side_effect=[refusal, connection])
        monkeypatch.setattr(time, "monotonic", Mock(side_effect=[100, 135, 135.25]))
        assert _connect_after_publication(connect, 1) is connection
        assert connect.call_args_list == [
            call(1, connect_timeout=35),
            call(1, connect_timeout=9),
        ]
    if diagnostic is not None:
        for conflict in ("40003", "53300" if sqlstate != "53300" else "57P03"):
            failure = psycopg.errors.lookup(conflict)(message)
            connect = Mock(side_effect=[failure, connection])
            monkeypatch.setattr(time, "monotonic", Mock(return_value=100))
            with pytest.raises(type(failure)):
                _connect_after_publication(connect, 1)
            connect.assert_called_once_with(1, connect_timeout=35)


@pytest.mark.parametrize(
    "diagnostic",
    [
        "authentication failed",
        'The metadata group could not admit the SQL command.\nDETAIL:  {"retryable":false}',
        "A consistent SQL statement read is temporarily unavailable.",
        'The mutation outcome is unknown; it may already have committed.\nDETAIL:  {"retryable":false}',
        'Unexpected error\nDETAIL:  {"retryable":true}',
        "ERROR:  The connection enrollment outcome is unknown.\n"
        'DETAIL:  {"retryable":false}\n'
        "ERROR:  A consistent SQL statement read is temporarily unavailable.\n"
        'DETAIL:  {"retryable":true}',
        "ERROR:  The metadata group could not admit the SQL command.\n"
        'DETAIL:  {"retryable":true}\nDETAIL:  {"transaction_id":"pending"}',
        "ERROR:  The metadata group could not admit the SQL command. "
        'Reconcile the supplied enrollment receipt.\nDETAIL:  {"retryable":true}',
        "ERROR:  The database is temporarily unavailable for new connections.\n"
        'DETAIL:  {"retryable":true,"transaction_id":"pending"}',
        "ERROR:  The database was busy with competing work; the statement was not applied.\n"
        'DETAIL:  {"retryable":false}',
    ],
)
def test_managed_pgwire_startup_propagates_unproven_refusals(diagnostic):
    psycopg = pytest.importorskip("psycopg")
    failure = psycopg.OperationalError(diagnostic)
    connect = Mock(side_effect=failure)
    with pytest.raises(psycopg.OperationalError) as caught:
        _connect_after_publication(connect, 1)
    assert caught.value is failure
    connect.assert_called_once_with(1, connect_timeout=35)


@pytest.mark.parametrize(
    "elapsed,diagnostic,sqlstate",
    [
        (43, "connection timeout expired", None),
        (1, "connection timeout expired", "40003"),
        (1, "connection timeout expired\ntransaction receipt", None),
        # A timeout class cannot override an explicit server diagnostic.
        (
            1,
            'ERROR:  The connection enrollment outcome is unknown.\nDETAIL:  {"retryable":false}',
            None,
        ),
    ],
)
def test_managed_pgwire_startup_does_not_extend_connection_budget(
    monkeypatch, elapsed, diagnostic, sqlstate
):
    psycopg = pytest.importorskip("psycopg")
    failure = psycopg.errors.ConnectionTimeout(diagnostic)
    failure.sqlstate = sqlstate
    connect = Mock(side_effect=failure)
    monkeypatch.setattr(time, "monotonic", Mock(side_effect=[100, 100 + elapsed]))
    delay = Mock()
    monkeypatch.setattr(time, "sleep", delay)
    with pytest.raises(psycopg.errors.ConnectionTimeout):
        _connect_after_publication(connect, 1)
    connect.assert_called_once_with(1, connect_timeout=35)
    delay.assert_not_called()


def _binary_hex(value: str | list[int]) -> str:
    return (value.encode() if isinstance(value, str) else bytes(value)).hex()


def _idle_managed_refusal(connection, error):
    """Allow only a bare retry flag, without receipts or conflicting outcomes."""
    from recovery.evidence import unique_fields

    psycopg = pytest.importorskip("psycopg")
    if (
        not connection.autocommit
        or connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE
    ):
        return {}
    try:
        detail = json.loads(
            error.diag.message_detail or "{}", object_pairs_hook=unique_fields
        )
    except ValueError:
        return {}
    if (
        not isinstance(detail, dict)
        or detail.keys() != {"retryable"}
        or detail["retryable"] is not True
    ):
        return {}
    return {
        "code": error.sqlstate,
        "message": error.diag.message_primary,
        "retryable": True,
        "transaction_status": "idle",
    }


def _reserve_enrollment_through_pgwire(conn, statement, enrollment_id):
    from recovery.evidence import unique_fields

    psycopg = pytest.importorskip("psycopg")
    assert conn.autocommit
    last_rejection = None

    def reserve():
        nonlocal last_rejection
        try:
            conn.execute(statement)
        except (
            psycopg.errors.TooManyConnections,
            psycopg.errors.LockNotAvailable,
        ) as error:
            # A retryable catalog read or an arbitrary lock error does not
            # prove this DDL was refused. Match the complete public diagnostic.
            diagnostic = _idle_managed_refusal(conn, error)
            if not (
                ddl_statement_not_applied(diagnostic)
                or ddl_publication_pending(diagnostic)
                or ddl_topology_pending(diagnostic)
                or (
                    diagnostic.get("code") == "53300"
                    and diagnostic.get("message")
                    == "The metadata group could not admit the SQL command. "
                    "No SQL statement was executed. Retry after a bounded delay."
                )
            ):
                raise
            last_rejection = str(error)
            return None
        except psycopg.errors.ObjectNotInPrerequisiteState as pending:
            receipt = json.loads(
                pending.diag.message_detail, object_pairs_hook=unique_fields
            )
            assert receipt["state"] == "pending"
            assert receipt["idempotency_key"] == enrollment_id
            return receipt
        pytest.fail("Managed enrollment completed before its storage key was available")

    receipt = wait_until(reserve, timeout_s=30, interval_s=0.25)
    assert receipt is not None, last_rejection
    return receipt


def test_managed_enrollment_retries_only_a_proven_prefix_refusal():
    psycopg = pytest.importorskip("psycopg")

    class Busy(psycopg.errors.LockNotAvailable):
        @property
        def diag(self):
            return Mock(message_primary=str(self), message_detail='{"retryable":true}')

    class Refused(psycopg.errors.TooManyConnections):
        def __init__(self, message, detail='{"retryable":true}'):
            super().__init__(message)
            self._diagnostic = Mock(message_primary=message, message_detail=detail)

        @property
        def diag(self):
            return self._diagnostic

    class Pending(psycopg.errors.ObjectNotInPrerequisiteState):
        @property
        def diag(self):
            return Mock(
                message_detail=str(self) or '{"state":"pending","idempotency_key":"p"}'
            )

    rejected = Busy(
        "The database was busy with competing work; the statement was not applied."
        " Retry the complete statement after a bounded delay."
    )
    conn = Mock(autocommit=True)
    conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    command = (
        "The metadata group could not admit the SQL command. "
        "No SQL statement was executed. Retry after a bounded delay."
    )
    catalog = (
        "The relation catalog publication is not ready to authorize this DDL. "
        "No schema change was admitted. Wait for catalog publication, "
        "then retry the complete DDL."
    )
    topology = (
        "The metadata cluster is not yet ready for coordinated catalog publication. "
        "No schema change was admitted. Upgrade all metadata voters and learners, "
        "then retry the complete DDL."
    )
    for refusal in (rejected, Refused(command), Refused(catalog), Refused(topology)):
        conn.reset_mock()
        conn.execute.side_effect = [refusal, Pending()]
        receipt = _reserve_enrollment_through_pgwire(conn, "CREATE TABLE t", "p")
        assert receipt["idempotency_key"] == "p"
        assert conn.execute.call_args_list == [call("CREATE TABLE t")] * 2

    for failure in (
        Refused(command + " Reconcile the original submission."),
        Refused(catalog.partition(" Wait")[0]),
        Refused(topology + " A prior submission remains unresolved."),
        Refused("A consistent SQL statement read is temporarily unavailable."),
        Refused(command, '{"retryable":false,"retryable":true}'),
        Refused(command, '{"retryable":true,"transaction_id":"pending"}'),
        Refused(command, '{"retryable":1}'),
        Refused(command, "truncated"),
        Refused(str(rejected)),
        Busy(command),
        Busy("The database resource is temporarily locked."),
        Busy(str(rejected) + " A prior submission remains unresolved."),
        psycopg.errors.StatementCompletionUnknown(),
    ):
        conn.reset_mock()
        conn.execute.side_effect = failure
        with pytest.raises(type(failure)):
            _reserve_enrollment_through_pgwire(conn, "CREATE TABLE t", "p")
        conn.execute.assert_called_once()
    conn.reset_mock()
    conn.execute.side_effect = Pending(
        '{"state":"pending","idempotency_key":"other","idempotency_key":"p"}'
    )
    with pytest.raises(ValueError, match="repeated JSON field"):
        _reserve_enrollment_through_pgwire(conn, "CREATE TABLE t", "p")
    conn.execute.assert_called_once()
    conn.reset_mock()
    conn.info.transaction_status = psycopg.pq.TransactionStatus.INTRANS
    conn.execute.side_effect = rejected
    with pytest.raises(Busy):
        _reserve_enrollment_through_pgwire(conn, "CREATE TABLE t", "p")
    conn.execute.assert_called_once()


def _delayed_duplicate_cluster(resources):
    class DelayedDuplicateCluster(ManagedEnrollmentCluster):
        def __init__(self, *args, **kwargs):
            self.data_control_urls = []
            self.duplicate_replies = 0
            super().__init__(*args, **kwargs)

        def _data_command(self, index):
            if not self.data_control_urls:
                self.data_control_urls = [None] * len(self.data_ports)
            if self.data_control_urls[index] is None:
                url, _ = record_traffic(
                    resources,
                    self.data_ports[index],
                    None,
                    before_reply=self._delay_duplicate,
                )
                self.data_control_urls[index] = url
            return [
                *super()._data_command(index),
                "--api-advertise-url",
                self.data_control_urls[index],
            ]

        def _delay_duplicate(self, path, status, payload):
            if (
                path == "/internal/v1/managed/point-write-v1"
                and status == 409
                and payload == b"UniqueConstraintViolation"
            ):
                self.duplicate_replies += 1
                if self.duplicate_replies == 1:
                    # Voter has applied the decision. Delay only its reply past
                    # the read probe timeout but within the write deadline.
                    time.sleep(1.25)

    return DelayedDuplicateCluster


def _document_confirmation_cluster(resources):
    class ConfirmationCluster(ManagedEnrollmentCluster):
        def __init__(self, *args, **kwargs):
            self.point_proxies = {}
            self.withhold_next_write = False
            self.withheld_position = None
            self.replayed_write = False
            self.before_confirmation = None
            self.observe_read = None
            self.unavailable_once = set()
            super().__init__(*args, **kwargs)

        def _data_command(self, index):
            if index not in self.point_proxies:
                self.point_proxies[index] = record_traffic(
                    resources,
                    self.data_ports[index],
                    "/internal/v1/managed/point-read-v1",
                    deny=lambda path, body: self._observe_confirmation(
                        index, path, body
                    ),
                    before_reply=self._before_point_reply,
                )
            return [
                *super()._data_command(index),
                "--api-advertise-url",
                self.point_proxies[index][0],
            ]

        def _before_point_reply(self, path, status, payload):
            if (
                self.withhold_next_write
                and path == "/internal/v1/managed/point-write-v1"
                and status == 200
            ):
                self.withhold_next_write = False
                receipt = json.loads(payload)
                self.withheld_position = int(receipt["term"]), int(receipt["index"])
                # The recorder closes this exchange before sending any headers.
                raise ConnectionResetError

        def check_lost_document_reply(
            self, session, tables, read_document, public_row, private_row
        ):
            # Lose a real voter receipt after commit. Only the test knows
            # that this fresh key has a single writer. The gateway must
            # surface uncertainty and must not issue a second mutation.
            lost_key = "withheld-voter-reply"
            windows = [
                (entries, len(entries)) for _, entries in self.point_proxies.values()
            ]
            self.withhold_next_write = True
            uncertain = _submit_document_batch(
                lambda: session.post(
                    tables + "/batch",
                    json={"inserts": {lost_key: private_row}},
                    timeout=10,
                ),
                timeout_s=30,
            )
            assert self.withheld_position and min(self.withheld_position) > 0
            assert uncertain is not None and uncertain.status_code == 409
            receipt = _CheckpointDocumentReceipts()
            receipt.observe(lost_key, uncertain)
            statuses = [
                status
                for entries, start in windows
                for _, path, status, _ in entries[start:]
                if path == "/internal/v1/managed/point-write-v1"
            ]
            assert statuses.count(200) == 1 and not self.replayed_write, statuses
            self.cold_restart_data_voters()
            url = tables + f"/documents/{lost_key}"
            receipt.check_cold_row(lost_key, read_document(url), public_row)
            receipt.check_cold_row(
                lost_key,
                read_document(url, {"decrypt": "true"}),
                private_row,
                decrypted=True,
            )

        def _observe_confirmation(self, index, path, body):
            if self.withheld_position and path == "/internal/v1/managed/point-write-v1":
                self.replayed_write = True
            if (
                path == "/internal/v1/managed/point-read-v1"
                and index in self.unavailable_once
            ):
                self.unavailable_once.remove(index)
                return True
            if observe := self.observe_read:
                observe(index, path, body)
            if (
                path == "/internal/v1/managed/grant-confirm-v1"
                and self.before_confirmation
            ):
                hook, self.before_confirmation = self.before_confirmation, None
                hook()
            return False

        def check_remote_revocation(
            self, session, document, memberships, admin, role, writer, expected
        ):
            # Issue through a process other than the voter that returned the row.
            owner = next(
                index
                for index, (_, traffic) in self.point_proxies.items()
                if any(
                    status == 200 and body and body.get("decrypt")
                    for _, _, status, body in traffic
                )
            )
            issuer = (owner + 1) % len(memberships)
            endpoint = document.replace(
                self.data_api_urls[0], self.data_api_urls[issuer], 1
            )
            membership = memberships[issuer]

            # Keep both role changes inside the intercepted confirmation.
            # Two password checks on a busy host can consume the entire
            # voter deadline before the second grant check reaches its issuer.
            keys = (
                self.data_api_urls[issuer].removesuffix("/db/v1")
                + "/auth/v1/users/admin/api-keys"
            )
            created = requests.post(
                keys, auth=admin, json={"name": "confirmation-test"}, timeout=5
            )
            created.raise_for_status()
            key = created.json()
            authority = {"Authorization": f"ApiKey {key['encoded']}"}

            def authorize():
                requests.post(
                    membership, headers=authority, json={"role": role}, timeout=5
                ).raise_for_status()

            def revoke():
                requests.delete(
                    membership, headers=authority, params={"role": role}, timeout=5
                ).raise_for_status()

            def read():
                return session.get(endpoint, params={"decrypt": "true"}, timeout=5)

            if issuer != 0:
                authorize()
            assert read().json() == expected
            _, traffic = self.point_proxies[owner]
            prior = next(
                body
                for _, _, status, body in reversed(traffic)
                if status == 200 and body and body["decrypt"]
            )
            assert "confirmation" in prior
            self.before_confirmation = revoke
            denied = read()
            assert self.before_confirmation is None
            assert denied.status_code == 403, denied.text
            assert expected["notes"] not in denied.text
            authorize()
            assert read().json() == expected
            for request in (
                prior,
                {k: v for k, v in prior.items() if k != "confirmation"},
            ):
                replay = requests.post(
                    self.point_proxies[owner][0] + "/internal/v1/managed/point-read-v1",
                    headers=internal_service_headers(),
                    json=request,
                    timeout=5,
                )
                assert replay.status_code == 403, replay.text

            def check_release(url, allowed_status, *, regrant):
                params = {"decrypt": "true"}
                if regrant:
                    params["fields"] = "notes"

                def fetch():
                    return session.get(url, params=params, timeout=5)

                probe = fetch()
                assert probe.status_code == allowed_status, (
                    probe.text if probe.status_code >= 400 else probe.status_code,
                    [(path, status) for _, path, status, _ in traffic[-5:]],
                    self.debug_logs(),
                )
                start = len(traffic)
                registration = None
                challenges = []

                def observe(index, path, body):
                    nonlocal registration
                    if path == "/internal/v1/managed/point-read-v1":
                        # A routing retry can reuse the same grant. Count only
                        # challenges from one attempt at the serving voter.
                        registration = (
                            json.loads(body)["confirmation"] if index == owner else None
                        )
                        challenges.clear()
                    elif (
                        path == "/internal/v1/managed/grant-confirm-v1"
                        and index == issuer
                        and registration is not None
                    ):
                        challenge = json.loads(body)
                        if challenge["confirmation"] == registration:
                            challenges.append(challenge)
                            if len(challenges) == 2:
                                self.observe_read = None
                                revoke()
                                # Finish both mutations before forwarding the
                                # challenge. Current membership alone would
                                # incorrectly revive the old registration.
                                if regrant:
                                    authorize()

                self.observe_read = observe
                try:
                    denied = fetch()
                finally:
                    self.observe_read = None
                assert len(challenges) == 2
                first, second = challenges
                assert first["digest"] == second["digest"]
                assert first["nonce"] != second["nonce"]
                # The coordinator also fences delivery. Check the voter's
                # internal response so its own release check cannot regress.
                statuses = [
                    status
                    for _, _, status, body in traffic[start:]
                    if body and body.get("confirmation") == registration
                ]
                assert 403 in statuses and not {200, 404}.intersection(statuses)
                assert denied.status_code == 403, denied.text
                assert expected["notes"] not in denied.text
                if not regrant:
                    authorize()
                fresh = fetch()
                assert fresh.status_code == allowed_status, fresh.text
                if allowed_status == 200:
                    assert fresh.json() == (
                        {"notes": expected["notes"]} if regrant else expected
                    )

            for regrant in (False, True):
                check_release(endpoint, 200, regrant=regrant)
                check_release(
                    endpoint.removesuffix("visit-a") + "visit-missing",
                    404,
                    regrant=regrant,
                )

            def authorize_write():
                requests.post(
                    membership, headers=authority, json={"role": writer}, timeout=5
                ).raise_for_status()

            def revoke_write():
                requests.delete(
                    membership, headers=authority, params={"role": writer}, timeout=5
                ).raise_for_status()

            def replace_write_grant():
                revoke_write()
                authorize_write()

            def write(row):
                return session.post(
                    endpoint.removesuffix("/documents/visit-a") + "/batch",
                    json={"inserts": {"visit-a": row}},
                    timeout=5,
                )

            _, confirmations = self.point_proxies[issuer]
            updated = {**expected, "visits": 98}
            for hook in (revoke_write, replace_write_grant):
                # Confirmation precedes the Raft leadership check, so a
                # different voter can reject the write before routing retries.
                windows = [
                    (entries, len(entries))
                    for _, entries in self.point_proxies.values()
                ]
                confirm_start = len(confirmations)
                self.before_confirmation = hook
                rejected = write(updated)
                assert self.before_confirmation is None
                assert rejected.status_code == 403, rejected.text
                assert expected["notes"] not in rejected.text
                assert any(
                    path == "/internal/v1/managed/grant-confirm-v1" and status == 403
                    for _, path, status, _ in confirmations[confirm_start:]
                )
                statuses = [
                    status
                    for entries, begin in windows
                    for _, path, status, _ in entries[begin:]
                    if path == "/internal/v1/managed/point-write-v1"
                ]
                assert 403 in statuses and 200 not in statuses, statuses
                if hook is revoke_write:
                    authorize_write()
                assert read().json() == expected

            # The same mutation may proceed only under a new registration.
            for row in (updated, expected):
                accepted = write(row)
                assert accepted.status_code == 201, accepted.text
                assert read().json() == row
            if issuer != 0:
                revoke()
            requests.delete(
                f"{keys}/{key['key_id']}", auth=admin, timeout=5
            ).raise_for_status()

    return ConfirmationCluster


def _enrollment_cluster_with_restore_gate(resources):
    class RestoreGateCluster(ManagedEnrollmentCluster):
        def __init__(self, *args, **kwargs):
            self.hold_restore_replay = threading.Event()
            self.restore_replay_arrived = threading.Event()
            self.release_restore_replay = threading.Event()
            self.restore_gate_urls = {}
            super().__init__(*args, **kwargs)

        def _data_command(self, index):
            if index not in self.restore_gate_urls:
                url, _ = record_traffic(
                    resources, self.data_ports[index], None, deny=self._hold_replay
                )
                self.restore_gate_urls[index] = url
            return [
                *super()._data_command(index),
                "--api-advertise-url",
                self.restore_gate_urls[index],
            ]

        def _hold_replay(self, path, _body):
            if not self.hold_restore_replay.is_set() or path not in (
                "/internal/v1/native-primary/restore-progress-v1",
                "/internal/v1/native-primary/restore-replay-v1",
            ):
                return False
            self.restore_replay_arrived.set()
            self.release_restore_replay.wait(6)
            return True

    return RestoreGateCluster


def _enrollment_cluster_with_rotation_gate(resources):
    readiness_path = "/raft/v2/managed-cohort/rotation-readiness"

    class RotationGateCluster(ManagedEnrollmentCluster):
        def _write_config(self):
            super()._write_config()
            self.snapshot_keyrings = self.root / "snapshot-keyrings"
            self.snapshot_keyrings.mkdir(mode=0o700)
            config = json.loads(self.config_path.read_text())
            config["storage"]["local"]["snapshot_keyring_dir"] = str(
                self.snapshot_keyrings.resolve()
            )
            _write_private_json(self.config_path, config)
            self.rotation_gate_urls = {}
            self.rotation_gate_traffic = {}
            self.rotation_gate_denied = threading.Event()
            self.rotation_gate_blocked_voter = None
            self.rotation_recovery_configs = {}

        def withdraw_predecessor_wrappers(self, voter, policy, file_id, field_id):
            recovery = self.root / f"data-{voter}-recovery"
            recovery.mkdir(mode=0o700)
            primary = recovery / "primary"
            primary.mkdir(mode=0o700)
            fields = recovery / "fields.json"
            for source, destination, key_id in (
                (
                    self.primary_keyrings / f"{policy}.json",
                    primary / f"{policy}.json",
                    file_id,
                ),
                (self.root / "managed-fields.json", fields, field_id),
            ):
                keyring = json.loads(source.read_bytes())
                (entry,) = (key for key in keyring["keys"] if key["id"] == key_id)
                _write_private_json(destination, {"active": key_id, "keys": [entry]})
            config = json.loads(self.config_path.read_text())
            config["storage"]["local"].update(
                primary_keyring_dir=str(primary.resolve()),
                managed_field_keyring=str(fields.resolve()),
            )
            config_path = recovery / "data-config.json"
            _write_private_json(config_path, config)
            self.rotation_recovery_configs[voter - 4] = config_path

        def _data_command(self, index):
            if index not in self.rotation_gate_urls:

                def deny(path, _body):
                    if (
                        path != readiness_path
                        or index + 4 != self.rotation_gate_blocked_voter
                    ):
                        return False
                    self.rotation_gate_denied.set()
                    return True

                url, traffic = record_traffic(
                    resources, self.data_raft_ports[index], None, deny=deny
                )
                self.rotation_gate_urls[index] = url
                self.rotation_gate_traffic[index + 4] = traffic
            command = super()._data_command(index)
            if index in self.rotation_recovery_configs:
                command[command.index("--config") + 1] = str(
                    self.rotation_recovery_configs[index]
                )
            return [*command, "--raft-advertise-url", self.rotation_gate_urls[index]]

        def rotation_ready_voters(self):
            return {
                voter
                for voter, traffic in self.rotation_gate_traffic.items()
                if any(
                    (method, path, status) == ("POST", readiness_path, 200)
                    for method, path, status, _ in traffic
                )
            }

    return RotationGateCluster


def _setting_admin_headers(body: bytes) -> dict[str, str]:
    expires = int(time.time()) + 60
    key = hmac.digest(
        os.environ["ANTFLY_SETTING_AUTHORITY_SECRET"].encode(),
        b"antfly/sql-setting-authority/key/v1",
        "sha256",
    )
    mac = hmac.digest(
        key,
        b"sql-setting-catalog-v1"
        + os.environ["ANTFLY_SETTING_AUTHORITY_ISSUER"].encode()
        + b"\0admin"
        + struct.pack("<q", expires)
        + hashlib.sha256(body).digest(),
        "sha256",
    ).hex()
    return {
        **internal_service_headers(),
        "Content-Type": "application/json",
        "x-antfly-setting-grant": f"v1:{expires}:{mac}",
    }


def _write_keyring(path: Path, key_id: str = "test", *, staged_ids=()) -> None:
    _write_private_json(
        path,
        {
            "active": key_id,
            "keys": [
                {"id": entry, "key": secrets.token_hex(32)}
                for entry in (key_id, *staged_ids)
            ],
        },
    )


def test_managed_fixture_publication_preserves_private_config(tmp_path):
    path = tmp_path / "managed.json"
    path.write_text("{}")
    path.chmod(0o644)
    config = {"managed_grant_secret_file": str(tmp_path / "grant")}
    _write_private_json(path, config)
    assert path.stat().st_mode & 0o777 == 0o600
    with pytest.raises(TypeError):
        _write_private_json(path, {"invalid": object()})
    assert json.loads(path.read_text()) == config
    assert list(tmp_path.iterdir()) == [path]
    _write_keyring(path, "active", staged_ids=("next",))
    assert path.stat().st_mode & 0o777 == 0o600
    assert [row["id"] for row in json.loads(path.read_text())["keys"]] == [
        "active",
        "next",
    ]


def _idle_managed_read_refusal(connection, error):
    return retryable_precommit_read(_idle_managed_refusal(connection, error))


def _execute_after_read_refusal(connection, statement, *args, **kwargs):
    """Repeat the exact autocommit command only on a proven precommit refusal."""
    psycopg = pytest.importorskip("psycopg")
    deadline = time.monotonic() + 20
    for attempt in range(3):
        try:
            return connection.execute(statement, *args, **kwargs)
        except psycopg.errors.TooManyConnections as error:
            delay = 0.25 * (attempt + 1)
            if (
                attempt == 2
                or not _idle_managed_read_refusal(connection, error)
                or time.monotonic() + delay >= deadline
            ):
                raise
            time.sleep(delay)


@pytest.mark.parametrize("prepared", [True, False])
def test_prepared_managed_point_preserves_uncertain_outcomes(monkeypatch, prepared):
    psycopg = pytest.importorskip("psycopg")
    monkeypatch.setattr(time, "sleep", Mock())
    if prepared:
        args = ("DELETE FROM enrolled_records WHERE _id = %s", ("pgwire-visit",))
        options = {"prepare": True}
    else:
        args = ("REVOKE managed_write FROM writer",)
        options = {}
    message = "A consistent SQL statement read is temporarily unavailable."

    class Refused(psycopg.errors.TooManyConnections):
        def __init__(self, primary=message, detail='{"retryable":true}'):
            super().__init__()
            self._diagnostic = Mock(message_primary=primary, message_detail=detail)

        @property
        def diag(self):
            return self._diagnostic

    conn = Mock(autocommit=True)
    conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    result = Mock(statusmessage="DELETE 1" if prepared else "REVOKE ROLE")
    conn.execute.side_effect = [Refused(), result]
    assert _execute_after_read_refusal(conn, *args, **options) is result
    assert conn.execute.call_args_list == [call(*args, **options)] * 2
    for error in (
        Refused("SQL execution capacity is temporarily exhausted."),
        Refused(detail='{"retryable":true,"transaction_id":"pending"}'),
        Refused(detail='{"retryable":true,"ddl_receipt":"pending"}'),
        Refused(detail='{"retryable":1}'),
        Refused(detail='{"retryable":false,"retryable":true}'),
        Refused(detail='{"retryable":false}'),
        Refused(detail="truncated"),
        psycopg.errors.StatementCompletionUnknown(),
        psycopg.errors.QueryCanceled(),
        psycopg.OperationalError(),
    ):
        conn.execute.reset_mock()
        conn.execute.side_effect = [error, result]
        with pytest.raises(type(error)):
            _execute_after_read_refusal(conn, *args, **options)
        conn.execute.assert_called_once()
    conn.execute.reset_mock()
    conn.execute.side_effect = Refused()
    with pytest.raises(Refused):
        _execute_after_read_refusal(conn, *args, **options)
    assert conn.execute.call_count == 3
    conn.execute.reset_mock()
    conn.info.transaction_status = psycopg.pq.TransactionStatus.INTRANS
    with pytest.raises(Refused):
        _execute_after_read_refusal(conn, *args, **options)
    conn.execute.assert_called_once()


def _managed_read_refusal(error):
    # Only classify the public diagnostics, never include statements or tickets.
    primary = error.diag.message_primary
    messages = {
        "The metadata group could not admit the SQL command.": "admission",
        "SQL execution capacity is temporarily exhausted.": "capacity",
        "A consistent SQL statement read is temporarily unavailable.": "read",
        "Durable SQL connection storage is unavailable.": "connection",
    }
    if isinstance(primary, str):
        for message, category in messages.items():
            if primary.startswith(message):
                return category
    return "other"


def _poll_managed_receipt(probe):
    # One pgwire statement can take 30 seconds. Even if it loses completion,
    # allow a fresh read of the same ticket. Do not renew the budget on error.
    return wait_until(probe, timeout_s=35, interval_s=0.25)


def _read_enrollment_statement(cluster, conn, query, params=None, *, prepare=None):
    psycopg = pytest.importorskip("psycopg")
    ticket_read = query.startswith(("MANAGED WRITE PREPARE ", "MANAGED WRITE OBSERVE "))
    assert ticket_read or query.startswith("SELECT ")
    refusals = Counter()

    def run():
        try:
            return conn.execute(query, params, prepare=prepare)
        except (
            psycopg.errors.QueryCanceled,
            psycopg.errors.StatementCompletionUnknown,
            psycopg.errors.TooManyConnections,
        ) as error:
            if (
                not conn.autocommit
                or conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE
            ):
                raise
            if isinstance(error, psycopg.errors.StatementCompletionUnknown):
                if not ticket_read:
                    raise
                refusals["read_completion"] += 1
            elif isinstance(error, psycopg.errors.TooManyConnections):
                if (
                    json.loads(error.diag.message_detail or "{}").get("retryable")
                    is not True
                ):
                    raise
                refusals[_managed_read_refusal(error)] += 1
            else:
                # This fixture never sends CancelRequest.
                refusals["deadline"] += 1
            return None

    result = (
        _poll_managed_receipt(run)
        if ticket_read
        else wait_until(run, timeout_s=20, interval_s=0.25)
    )
    assert result is not None, (dict(refusals), cluster.debug_logs())
    return result


def test_enrollment_observer_recovers_an_interrupted_read_after_voter_loss(monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    now = 0.0

    def advance(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "sleep", advance)
    conn = Mock(autocommit=True)
    conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    cluster = Mock()
    cursor = Mock()
    statement = "DELETE FROM enrolled_records WHERE _id = %s"
    query = f"MANAGED WRITE OBSERVE 'original' {statement}"
    params = ("present",)

    class Refused(psycopg.errors.TooManyConnections):
        diag = Mock(
            message_primary="A consistent SQL statement read is temporarily unavailable.",
            message_detail='{"retryable":true}',
        )

    def interrupted(*args, **kwargs):
        if conn.execute.call_count == 1:
            raise Refused()
        if conn.execute.call_count == 2:
            advance(30)
            raise psycopg.errors.StatementCompletionUnknown()
        return cursor

    conn.execute.side_effect = interrupted
    result = _read_enrollment_statement(cluster, conn, query, params, prepare=True)
    assert result is cursor
    assert conn.execute.call_args_list == [call(query, params, prepare=True)] * 3
    cluster.debug_logs.assert_not_called()

    # A statement timeout is not a new budget. Two consecutive losses
    # exhaust this probe even if a third read could have succeeded.
    lost = psycopg.errors.StatementCompletionUnknown

    def unavailable(*args, **kwargs):
        advance(30)
        raise lost()

    conn.execute.reset_mock()
    conn.execute.side_effect = unavailable
    with pytest.raises(AssertionError, match="read_completion"):
        _read_enrollment_statement(cluster, conn, query, params, prepare=True)
    assert conn.execute.call_count == 2

    conn.execute.reset_mock()
    with pytest.raises(AssertionError):
        _read_enrollment_statement(
            cluster, conn, f"MANAGED WRITE EXECUTE 'original' {statement}", params
        )
    conn.execute.assert_not_called()
    for sql, status in (
        ("SELECT visits FROM enrolled_records", psycopg.pq.TransactionStatus.IDLE),
        (query, psycopg.pq.TransactionStatus.INTRANS),
    ):
        conn.execute.reset_mock()
        conn.info.transaction_status = status
        with pytest.raises(lost):
            _read_enrollment_statement(cluster, conn, sql)
        conn.execute.assert_called_once()


def _managed_log_offsets(cluster):
    paths = (*cluster.metadata_log_paths, *cluster.data_log_paths)
    return {path: path.stat().st_size for path in paths}


def _managed_checkpoint_diagnostics(cluster, offsets):
    # Preserve exit codes even if all receipt endpoints disappeared together.
    # The detached volumes may contain signed tickets, so omit raw log lines.
    exits = {
        f"{role}-{node}": status
        for role, first, processes in (
            ("metadata", 1, cluster.metadata_procs),
            ("data", 4, cluster.data_procs),
        )
        for node, process in enumerate(processes, first)
        if (status := process.poll()) is not None
    }
    return f"managed checkpoint exits={exits} errors={_managed_error_classes(offsets)}"


def _managed_error_classes(offsets):
    # The disposable volume is detached at teardown. Preserve
    # only server error classes, never queries or row values.
    failures = set()
    for path, offset in offsets.items():
        with path.open("rb") as log:
            log.seek(offset)
            for line in log:
                match = re.search(
                    rb"(?:pgwire statement stopped job=(?:execute|describe|probe) "
                    rb"stage=(?:preparation|connection|admission|binding|receipt|execution|completion) "
                    rb"request=(?:signaled|expired|active) err="
                    rb"(?=(?:Canceled|Cancelled|QueryCanceled|DeadlineExceeded|Timeout)(?:\s|$))|"
                    rb"pgwire (?:startup|statement) failed internally err=|managed checkpoint "
                    rb"(?:acknowledgment|publication|preparation|activation|proof rollout|compaction) deferred err=|"
                    rb"managed SQL (?:failed|deferred) action=(?:prepare|execute|observe) stage=[a-z_]+ err=|"
                    rb"SQL command busy stage=[a-z_]+ phase=[a-z_]+ pending=|"
                    rb"SQL command admission changed phase=[a-z_]+ revisions=[0-9]+ pending=[a-z_]+ "
                    rb"renewed=(?:true|false) recovery=(?:true|false) advanced=|"
                    rb"managed write delivery unconfirmed group=[0-9]+ err=|"
                    rb"managed write observation failed group=[0-9]+ term=[0-9]+ "
                    rb"index=[0-9]+ budget_ms=[0-9]+ err=|"
                    rb"transaction session proposal outcome unavailable err=|"
                    rb"pgwire enrollment unresolved phase=(?:discovery|connection|command|notification|finish) class=|"
                    rb"managed_read_failure "
                    rb"stage=(?:capture|confirm|native|owner|page|admission|endpoint) class=)[A-Za-z0-9_]+",
                    line,
                )
                if match:
                    failures.add(match.group().decode("ascii"))
    return sorted(failures)


def test_managed_checkpoint_diagnostics_preserve_scope_and_redact_values(tmp_path):
    from types import SimpleNamespace

    log = tmp_path / "data.log"
    before = b"managed SQL failed action=observe stage=execution err=PreviousError\n"
    log.write_bytes(
        before
        + b"SQL command busy stage=begin phase=idle pending=none principal=private\n"
        + b"SQL command admission changed phase=idle revisions=3 pending=renew renewed=true recovery=false advanced=false body=private\n"
        + b"managed SQL deferred action=prepare stage=admission err=SqlConnectionBusy ticket=private\n"
        + b"pgwire enrollment unresolved phase=notification class=DeadlineExceeded principal=private\n"
        + b"pgwire enrollment unresolved phase=other class=private\n"
        + b"pgwire startup failed internally err=StartupTimeout detail=private\n"
        + b"pgwire statement stopped job=execute stage=execution request=active err=Timeout sql=private\n"
        + b"pgwire statement stopped job=probe stage=preparation request=expired err=QueryCanceled catalog=private\n"
        + b"pgwire statement stopped job=private stage=preparation request=expired err=Timeout\n"
        + b"pgwire statement stopped job=execute stage=binding request=active err=Timeout_private\n"
        + b"pgwire statement stopped job=describe stage=private request=expired err=QueryCanceled\n"
        + b"pgwire statement stopped job=execute stage=admission request=private err=DeadlineExceeded\n"
        + b"managed SQL deferred action=other stage=unexpected err=private\n"
        + b"managed write delivery unconfirmed group=7 err=Timeout body=private\n"
        + b"managed write observation failed group=8 term=1 index=93 budget_ms=5900 err=DeadlineExceeded raft=private\n"
    )
    live = SimpleNamespace(poll=lambda: None)
    exited = SimpleNamespace(poll=lambda: -9)
    cluster = SimpleNamespace(metadata_procs=[live, exited], data_procs=[exited, live])
    result = _managed_checkpoint_diagnostics(cluster, {log: len(before)})
    assert "metadata-2" in result and "data-4" in result and "-9" in result
    assert "phase=idle pending=none" in result and "err=SqlConnectionBusy" in result
    assert "phase=notification class=DeadlineExceeded" in result
    assert "pgwire startup failed internally err=StartupTimeout" in result
    assert "delivery unconfirmed group=7 err=Timeout" in result
    assert "term=1 index=93 budget_ms=5900 err=DeadlineExceeded" in result
    assert "job=execute stage=execution request=active err=Timeout" in result
    assert "job=probe stage=preparation request=expired err=QueryCanceled" in result
    assert (
        "revisions=3 pending=renew renewed=true recovery=false advanced=false" in result
    )
    assert "private" not in result and "PreviousError" not in result


def _cohort_responses(path, offset):
    """Read complete responses. Keep an unfinished line for the next poll."""
    with path.open("rb") as stream:
        stream.seek(offset)
        for line in stream:
            if not line.endswith(b"\n"):
                break
            offset += len(line)
            fields = line.split(None, 6)
            if len(fields) == 7 and re.fullmatch(rb"[0-9]{3}", fields[5]):
                yield offset, fields[2], int(fields[5]), fields[6]


class _CheckpointApproval:
    """Observe a new successful activation response on one TLS listener."""

    def __init__(self, path, voter):
        self.path = path
        self.listener = f"peer{voter - 4}~".encode()
        self.offset = 0
        self.total = 0
        self._read()
        self.before = self.total

    def _read(self):
        for self.offset, listener, _, detail in _cohort_responses(
            self.path, self.offset
        ):
            if listener != self.listener:
                continue
            count = re.match(rb"approvals=([0-9]+) ", detail)
            if count:
                # Concurrent transactions may finish logging out of order.
                self.total = max(self.total, int(count[1]))

    def advanced(self):
        self._read()
        return self.total > self.before


def test_checkpoint_approval_requires_a_fresh_counter_on_the_expected_listener(
    tmp_path,
):
    path = tmp_path / "cohort.log"

    def sample(listener, count):
        return (
            f"client [time] {listener} server timers 202 approvals={count} "
            '"POST /raft/v2/managed-cohort/batch HTTP/1.1"\n'
        ).encode()

    path.write_bytes(sample("peer2~", 1))
    previous = _CheckpointApproval(path, 6)
    with path.open("ab") as log:
        log.write(sample("peer2~", 0) + sample("peer2~", 1))
        log.write(sample("peer1~", 2) + sample("peer2", 2))
        log.write(sample("peer2~", "2invalid"))
        log.write(sample("peer2~", 2)[:-1])
    assert not previous.advanced()
    # Even if the activation line was omitted the next complete record
    # carries the proxy's successful response count for this listener.
    with path.open("ab") as log:
        log.write(b"\n")
    assert previous.advanced()
    assert not _CheckpointApproval(path, 6).advanced()


class _CheckpointTraffic:
    """Follow complete HAProxy records without retaining URLs, tokens or row data."""

    _routes = (
        ("capability", b'"POST /raft/v2/snapshot-managed-capability '),
        ("activation", b'"POST /raft/v2/managed-cohort/checkpoint-activation '),
        ("offer", b'"POST /raft/v2/managed-cohort/checkpoint '),
        ("fetch", b'"GET /raft/v2/snapshot/fetch/cohort-v1-'),
    )

    def __init__(self, path, donor, voter):
        self.path = path
        self.offset = path.stat().st_size
        self.listeners = {
            f"peer{donor - 4}~".encode(): "donor",
            f"peer{voter - 4}~".encode(): "voter",
        }
        self.counts = Counter()

    def transferred(self):
        for self.offset, peer, status, detail in _cohort_responses(
            self.path, self.offset
        ):
            listener = self.listeners.get(peer)
            if listener is None:
                continue
            for name, route in self._routes:
                if route in detail:
                    self.counts[listener, name, status] += 1
                    break
        return self.counts["voter", "offer", 202] > 0 and any(
            role == "donor" and phase == "fetch" and 200 <= code < 300
            for role, phase, code in self.counts
        )


def test_checkpoint_recovery_requires_fresh_complete_directional_tls_records(tmp_path):
    path = tmp_path / "tls.log"
    fetch = b'log time peer0~ server timers 206 n "GET /raft/v2/snapshot/fetch/cohort-v1-private HTTP/1.1"\n'
    offer = b'log time peer1~ server timers 202 n "POST /raft/v2/managed-cohort/checkpoint HTTP/1.1"\n'
    path.write_bytes(fetch + offer)
    observed = _CheckpointTraffic(path, 4, 5)
    assert not observed.transferred()
    with path.open("ab") as log:
        log.write(fetch.replace(b"206", b"503"))
        log.write(fetch.replace(b"peer0", b"peer1") + offer + fetch[:-1])
    assert not observed.transferred()
    with path.open("ab") as log:
        log.write(b"\n")
    assert observed.transferred()
    assert observed.transferred()
    assert observed.counts == {
        ("donor", "fetch", 503): 1,
        ("voter", "fetch", 206): 1,
        ("voter", "offer", 202): 1,
        ("donor", "fetch", 206): 1,
    }


def _read_reopened_managed_row(db, key):
    """Read a committed row while the recovered owner opens the projection."""
    psycopg = pytest.importorskip("psycopg")
    assert db.autocommit

    def probe():
        try:
            return db.execute(
                "SELECT visits, notes FROM enrolled_records WHERE _id = %s",
                (key,),
                prepare=True,
            )
        except psycopg.errors.QueryCanceled:
            # Only this fixed read can outlive its first visibility deadline.
            # A ticket execution must instead observe its original receipt.
            if db.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                raise
        except psycopg.errors.TooManyConnections as exc:
            if json.loads(exc.diag.message_detail or "{}").get("retryable") is not True:
                raise
        return None

    result = wait_until(probe, timeout_s=20, interval_s=0.25)
    assert result is not None, "checkpoint row never became readable"
    return result.fetchall()


def test_reopened_managed_row_only_retries_an_idle_read():
    psycopg = pytest.importorskip("psycopg")
    db = Mock(autocommit=True)
    db.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    cursor = Mock()
    cursor.fetchall.return_value = [(31, b"confirmed")]
    db.execute.side_effect = [psycopg.errors.QueryCanceled(), cursor]
    assert _read_reopened_managed_row(db, "a") == [(31, b"confirmed")]
    assert (
        db.execute.call_args_list
        == [
            call(
                "SELECT visits, notes FROM enrolled_records WHERE _id = %s",
                ("a",),
                prepare=True,
            )
        ]
        * 2
    )
    for error in (
        psycopg.errors.InsufficientPrivilege,
        psycopg.errors.StatementCompletionUnknown,
        psycopg.errors.QueryCanceled,
    ):
        if error is psycopg.errors.QueryCanceled:
            db.info.transaction_status = psycopg.pq.TransactionStatus.INTRANS
        db.execute.reset_mock()
        db.execute.side_effect = error()
        with pytest.raises(error):
            _read_reopened_managed_row(db, "b")
        db.execute.assert_called_once()


def _resolve_seed_write(propose, observe, *, rows=1):
    """Return the original durable decision even if a later proposal replied."""
    proposal = None
    ambiguous = False

    def step():
        nonlocal proposal, ambiguous
        if proposal is None:
            proposal = propose()
            if proposal is None:
                return None
        url, reply = proposal
        decision = observe()
        if decision is None:
            return None
        (state, term, index, outcome), cut = decision
        if state == 1:
            assert (term, index, outcome) == (0, 0, 0)
            # An acknowledged command only needs more reads. For a lost
            # reply reuse the same operation after one successful read.
            if reply is None:
                ambiguous = True
                proposal = None
            return None
        assert state == 4 and term > 0 and 0 < index <= cut
        assert outcome == (1 if rows else 6)
        if reply is not None:
            assert reply["rows_affected"] == rows
            if ambiguous and reply["index"] > index:
                assert reply["term"] >= term
            else:
                assert (reply["term"], reply["index"]) == (term, index)
        return url, {"term": term, "index": index, "rows_affected": rows}

    committed = wait_until(step, timeout_s=30, interval_s=0.25)
    assert committed is not None, "missing committed managed seed receipt"
    return committed


def test_seed_write_recovers_only_an_observed_commit():
    lost = ("leader", None)
    original = ("leader", {"term": 3, "index": 9, "rows_affected": 1})
    replay = ("next", {"term": 4, "index": 10, "rows_affected": 1})
    unknown = ((1, 0, 0, 0), 8)
    committed = ((4, 3, 9, 1), 10)
    for replies, observations in (
        ([lost], [None, committed]),
        ([original], [unknown, committed]),
        ([lost, replay], [unknown, committed]),
    ):
        propose = Mock(side_effect=replies)
        observe = Mock(side_effect=observations)
        assert _resolve_seed_write(propose, observe) == (replies[-1][0], original[1])
        assert propose.call_count == len(replies)
    for rejected in ((2, 0, 0, 0), (3, 0, 0, 0), (4, 3, 9, 6), (4, 3, 11, 1)):
        with pytest.raises(AssertionError):
            _resolve_seed_write(lambda: lost, lambda: (rejected, 10))
    with pytest.raises(AssertionError):
        _resolve_seed_write(lambda: replay, lambda: committed)


class ManagedEnrollmentCluster(ThreeByThreeBackupCluster):
    pgwire_idle_timeout_ms = None
    auth_enabled = True
    previous_metadata_index = 2
    previous_data_index = 2

    def __init__(
        self,
        binary,
        *,
        root_parent,
        backend="raft",
        data_backend="raft",
        receipt_handoff=False,
        previous_metadata_package=None,
        previous_data_package=None,
        native_backup=False,
        pgwire_retained_bytes=None,
        data_health=False,
    ):
        self.pgwire_retained_bytes = pgwire_retained_bytes
        self.receipt_handoff = receipt_handoff
        self.previous_metadata_package = previous_metadata_package
        self.previous_data_package = previous_data_package
        self.native_backup = native_backup
        # The ordinary shard host and catalog can vary independently. The
        # protected file cohort still has its own Raft mount and voter proofs.
        super().__init__(
            binary,
            root_parent=root_parent,
            backend=backend,
            data_backend=data_backend,
            data_health=data_health,
        )

    def _write_config(self):
        super()._write_config()
        self.primary_keyrings = self.root / "primary-keyrings"
        self.primary_keyrings.mkdir(mode=0o700)
        field_keyring = self.root / "managed-fields.json"
        _write_keyring(field_keyring)
        if self.native_backup:
            self.backup_catalog_keyring = self.root / "backup-catalog.json"
            self.backup_shard_keyring = self.root / "backup-shards.json"
            self.backup_restore_keyring = self.root / "backup-recovery.json"
            _write_keyring(self.backup_catalog_keyring, "catalog")
            _write_keyring(self.backup_shard_keyring, "shards")
            recovery_ring = json.loads(self.backup_catalog_keyring.read_bytes())
            recovery_ring["keys"].extend(
                json.loads(self.backup_shard_keyring.read_bytes())["keys"]
            )
            _write_private_json(self.backup_restore_keyring, recovery_ring)
        operator_secret = self.root / "managed-operator.secret"
        grant_secret = self.root / "managed-grant.secret"
        for path in (operator_secret, grant_secret):
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(secrets.token_bytes(32))
        config = json.loads(self.config_path.read_text())
        self.managed_grant_secret = grant_secret
        grant_file = {"managed_grant_secret_file": str(grant_secret.resolve())}
        data_storage = {
            "engine": "local",
            "local": {
                **grant_file,
                "primary_keyring_dir": str(self.primary_keyrings.resolve()),
                "managed_field_keyring": str(field_keyring.resolve()),
                "managed_operator_secret_file": str(operator_secret.resolve()),
            },
        }
        _write_private_json(self.config_path, {**config, "storage": data_storage})
        self.pgwire_ports = self.port_reservations.reserve_many(3)
        self.metadata_configs = []
        for node_id, port in enumerate(self.pgwire_ports, start=1):
            path = self.root / f"pgwire-metadata-{node_id}.json"
            pgwire = {"enabled": True, "bind_host": self.host, "bind_port": port}
            if self.pgwire_idle_timeout_ms is not None:
                pgwire["idle_timeout_ms"] = self.pgwire_idle_timeout_ms
            if self.pgwire_retained_bytes is not None:
                pgwire["max_retained_bytes"] = self.pgwire_retained_bytes
            _write_private_json(
                path,
                {
                    **config,
                    "storage": {"engine": "local", "local": grant_file},
                    "pgwire": pgwire,
                },
            )
            self.metadata_configs.append(path)

    def _metadata_listener_ports(self, index):
        return (*super()._metadata_listener_ports(index), self.pgwire_ports[index])

    def _metadata_command(self, node_id, *, recover=False):
        command = super()._metadata_command(node_id, recover=recover)
        if (
            self.previous_metadata_package
            and node_id == self.previous_metadata_index + 1
        ):
            command[0] = self.previous_metadata_package
        command[command.index("--config") + 1] = str(self.metadata_configs[node_id - 1])
        if self.native_backup:
            command.extend(
                (
                    "--native-backup-keyring",
                    str(self.backup_catalog_keyring.resolve()),
                    "--native-restore-keyring",
                    str(self.backup_restore_keyring.resolve()),
                )
            )
        return command

    def _data_command(self, index):
        command = [*super()._data_command(index), "--auth", "true"]
        if self.previous_data_package and index == self.previous_data_index:
            command[0] = self.previous_data_package
        if self.native_backup:
            command.extend(
                ("--native-backup-keyring", str(self.backup_shard_keyring.resolve()))
            )
        return command

    def upgrade_data_peer(self):
        index = self.previous_data_index
        self.data_procs[index].kill()
        self.data_procs[index].wait(timeout=10)
        self.previous_data_package = None
        self.restart_crashed_node(metadata=False, index=index)

    def configure_manifest_verifier(
        self, policy: Path | None, library: str | None, *, retained: Path | None = None
    ) -> None:
        """Replace the complete verifier configuration for subsequent node starts."""
        assert (policy is None) == (library is None)
        assert retained is None or policy is not None
        for setting, value in (
            ("ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY", policy),
            ("ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY", library),
            ("ANTFLY_NATIVE_RESTORE_RETAINED_MANIFEST_POLICIES", retained),
        ):
            if value is None:
                self.process_env.pop(setting, None)
            else:
                self.process_env[setting] = str(value)

    def cold_restart_metadata_voters(self):
        for process in self.metadata_procs:
            process.kill()
        for process in self.metadata_procs:
            process.wait(timeout=10)
        # Readiness may require a quorum. Launch all voters before probing.
        self.restart_crashed_nodes(
            metadata=True, indices=range(len(self.metadata_procs))
        )
        self.wait_for_metadata_work_owner()

    def cold_restart_data_voters(
        self, *, before_start: Callable[[], None] | None = None
    ) -> None:
        for process in self.data_procs:
            process.kill()
        for process in self.data_procs:
            process.wait(timeout=10)
        if before_start is not None:
            before_start()
        for index in range(len(self.data_procs)):
            self.restart_crashed_node(metadata=False, index=index)

    def cold_restart_document_checkpoint(
        self, group: int, donor: int, artifact: Path, mode: str
    ) -> None:
        assert mode in ("local", "transfer")
        route = wait_until(
            lambda: self.catalog_read(
                {
                    "managed_table_point_route": {
                        "target": {"table": "enrolled_records"},
                        "key_hex": b"visit-a".hex(),
                        "require_serving": True,
                    }
                }
            ),
            timeout_s=30,
        )
        assert route is not None, self.debug_logs()
        assert int(route["range"]["group_id"]) == group
        # A completed transfer may already have released its snapshot pin.
        # Exercise retirement against a separate copy while all voters are down.
        self.cold_restart_data_voters(
            before_start=lambda: _audit_ordinary_checkpoint(
                self, route, artifact, donor, retain_copy=mode == "transfer"
            )
        )

    def checkpoint_data_leader(
        self, group: int, *, offline: int | None = None, after_term: int = 0
    ) -> int:
        last_reports = []
        probes = Counter()
        deadline = time.monotonic() + 45

        def observed_leader():
            nonlocal last_reports
            snapshot = _checkpoint_metadata(self, deadline)
            if snapshot is None:
                probes["unavailable"] += 1
                return None
            stores = snapshot["stores"]
            reports = [
                (int(store["store_id"]), report)
                for store in stores
                for report in store.get("group_statuses", ())
                if int(report["group_id"]) == group
            ]
            if not reports:
                probes["empty"] += 1
                return None
            last_reports = reports
            term = max(int(report["raft_term"]) for _, report in reports)
            if term <= after_term:
                probes["stale"] += 1
                return None
            probes["fresh"] += 1
            leaders = [
                store
                for store, report in reports
                if report["local_leader"] is True
                and _checkpoint_voter(report, term=term, minimum=1)
            ]
            if len(leaders) == 1 and leaders[0] != offline:
                return leaders[0]
            return None

        leader = wait_until(
            observed_leader,
            timeout_s=max(0, deadline - time.monotonic()),
            interval_s=0.5,
        )
        if leader not in (4, 5, 6):
            # Pytest truncates a full store report before printing the
            # election and replay evidence. Keep the last nonempty cut.
            votes = {
                store: {
                    "term": int(report["raft_term"]),
                    "applied": int(report["raft_applied_index"]),
                    "leader": report["local_leader"],
                    "voter": report["local_voter"],
                    "joint": report["joint_consensus"],
                    "transition": report["transition_pending"],
                    "roster": report["voter_set_known"]
                    and _binary_hex(report["voter_set_fingerprint"])
                    == _CHECKPOINT_ROSTER,
                }
                for store, report in last_reports
            }
            raise AssertionError(
                f"{group=} {after_term=} {offline=} {dict(probes)=} {votes=}\n"
                + self.debug_logs()
            )
        return leader

    def start_checkpoint_rollout(
        self, table_id: int, *, key: str = "visit-a"
    ) -> tuple[dict, dict]:
        route = wait_until(
            lambda: self.catalog_read(
                {
                    "managed_table_point_route": {
                        "target": {"table": "enrolled_records"},
                        "key_hex": key.encode().hex(),
                        "require_serving": True,
                    }
                }
            ),
            timeout_s=30,
        )
        assert route is not None, self.debug_logs()
        assert int(route["scope"]["table_id"]) == table_id, route
        group = int(route["range"]["group_id"])
        deadline = time.monotonic() + 30
        snapshot = wait_until(
            lambda: _checkpoint_metadata(self, deadline), timeout_s=30
        )
        assert snapshot is not None, self.debug_logs()
        leader = self.checkpoint_data_leader(group)
        request = {
            "metadata_incarnation": snapshot["status"]["metadata_incarnation"],
            "data_group": str(group),
            "nonce": secrets.token_hex(32),
        }
        active = self.elect_during_checkpoint_rollout(request, leader)
        assert active["status"] == "active"
        assert active["data_group"] == str(group)
        assert int(active["policy_revision"]) > 0
        return request, active

    def elect_during_checkpoint_rollout(self, request: dict, leader: int) -> dict:
        import signal

        @contextmanager
        def pause(voter):
            # Keep the reporter incarnation, membership and client nonce fixed.
            # Wait for actual suspension before letting the next phase run.
            process = self.data_procs[voter - 4]
            process.send_signal(signal.SIGSTOP)
            try:
                status = wait_until(
                    lambda: os.waitpid(process.pid, os.WUNTRACED | os.WNOHANG)[1],
                    timeout_s=5,
                    interval_s=0.05,
                )
                assert status and os.WIFSTOPPED(status), (voter, status)
                yield
            finally:
                process.send_signal(signal.SIGCONT)

        def collecting(expected_leader):
            def observe():
                # Only this exact request can observe or resume its pending cut.
                # An uncertain POST must not start a replacement rollout.
                try:
                    response = self.request_checkpoint_rollout(request)
                except (requests.Timeout, requests.ConnectionError):
                    return None
                if response is None or response.status_code == 503:
                    return None
                assert response.status_code == 202, (
                    response.status_code,
                    response.text,
                )
                cut = response.json()
                assert cut["status"] == "collecting", cut
                assert cut["data_group"] == request["data_group"], cut
                assert int(cut["leader"]) == expected_leader, cut
                return int(cut["leader_term"])

            term = wait_until(observe, timeout_s=30, interval_s=0.25)
            assert term and term > 0, self.debug_logs()
            return term

        # Approval collection walks ascending node IDs and requires every
        # voter. Gate the last remote voter until another one has signed,
        # then suspend the leader before returning the held voter to service.
        group = int(request["data_group"])
        first, last = sorted(set(self.data_node_ids) - {leader})
        with ExitStack() as election:
            with pause(last):
                initial = _CheckpointApproval(self.cohort_tls_log, first)
                term = collecting(leader)
                assert wait_until(initial.advanced, timeout_s=30, interval_s=0.25), (
                    self.debug_logs()
                )
                election.enter_context(pause(leader))
            successor = self.checkpoint_data_leader(
                group, offline=leader, after_term=term
            )
            previous = _CheckpointApproval(self.cohort_tls_log, leader)
            assert collecting(successor) > term, self.debug_logs()

        active = self.wait_for_checkpoint_policy(request)
        # The previous leader must now return its own remote approval.
        assert wait_until(previous.advanced, timeout_s=15, interval_s=0.25), (
            self.debug_logs()
        )
        return active

    def request_checkpoint_rollout(self, request: dict) -> requests.Response | None:
        worker = self.metadata_work_owner_once(request_timeout_s=1)
        if worker is None:
            return None
        return requests.post(
            self.metadata_public_urls[worker] + "/raft/checkpoint-policy/activate",
            json=request,
            auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
            timeout=5,
        )

    def wait_for_checkpoint_policy(self, request: dict) -> dict:
        last = None

        def status():
            nonlocal last
            # Observe the same activation nonce across leader changes.
            try:
                response = self.request_checkpoint_rollout(request)
            except (requests.Timeout, requests.ConnectionError):
                return None
            if response is None:
                return None
            last = (response.status_code, response.text)
            if response.status_code == 503:
                return None
            response.raise_for_status()
            observed = response.json()
            if response.status_code == 202:
                assert observed["status"] == "collecting", observed
                return None
            assert response.status_code == 200, observed
            return observed

        active = wait_until(status, timeout_s=75, interval_s=0.5)
        assert active is not None, (last, self.debug_logs())
        return active

    def current_metadata_worker_id(self):
        origin = self.wait_for_metadata_work_owner() + 1
        if (
            self.previous_metadata_package
            and origin == self.previous_metadata_index + 1
        ):
            process = self.metadata_procs[self.previous_metadata_index]
            process.kill()
            process.wait(timeout=10)
            origin = self.wait_for_metadata_work_owner() + 1
            assert origin != self.previous_metadata_index + 1, self.debug_logs()
            self.restart_crashed_node(metadata=True, index=self.previous_metadata_index)
            assert self.wait_for_metadata_work_owner() + 1 == origin
        return origin

    def transfer_receipt_owner(self, origin):
        # Keep the authenticated SQL connection on its original process.
        # A new local user on another node has a different principal ID.
        former = origin - 1
        assert self.wait_for_metadata_work_owner() == former
        process = self.metadata_procs[former]
        process.send_signal(signal.SIGSTOP)
        try:
            successor = wait_until(
                lambda: self.metadata_work_owner_once(request_timeout_s=0.5),
                timeout_s=30,
                interval_s=0.25,
                ready_when=lambda worker: worker is not None and worker != former,
            )
            assert successor is not None and successor != former, self.debug_logs()
        finally:
            process.send_signal(signal.SIGCONT)
        return successor

    def upgrade_metadata_follower(self, origin):
        index = self.previous_metadata_index
        self.metadata_procs[index].kill()
        self.metadata_procs[index].wait(timeout=10)
        self.previous_metadata_package = None
        self.restart_crashed_node(metadata=True, index=index)
        assert self.wait_for_metadata_work_owner() + 1 == origin

    def catalog_read(self, call: dict, *, purpose: str = "admin") -> dict | None:
        voter = self.metadata_work_owner_once()
        if voter is None:
            return None
        body = json.dumps(call).encode()
        try:
            response = requests.post(
                self.metadata_admin_urls[voter] + "/internal/v1/system-catalog",
                data=body,
                headers={
                    **internal_service_headers(),
                    **setting_authority_header(body, purpose),
                    "Content-Type": "application/json",
                    "X-Antfly-Raft-Mutation-Remaining-Ms": "3000",
                    "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                    "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                },
                timeout=4,
            )
        except (requests.ConnectionError, requests.Timeout):
            return None
        if response.status_code in (409, 503, 504):
            return None
        if response.status_code >= 500:
            raise AssertionError(
                (
                    list(call),
                    response.status_code,
                    response.text[:300],
                    self.debug_logs(),
                )
            )
        response.raise_for_status()
        return response.json()

    def managed_relational_grant(
        self, route, access, operation=None, *, projection=None
    ):
        scope = route["scope"]
        enrollment = scope["managed_table"]
        authority = route["grant_authority"]
        assert authority["kind"] == "relational"
        role = authority[f"{access}_role"]
        signing_key = hmac.digest(
            self.managed_grant_secret.read_bytes(),
            b"antfly/row-policy-principal/key/v1",
            "sha256",
        )

        payload = {
            "principal": "enrollment_fixture",
            "roles": [f"$antfly.sql.role:{role}"],
            "sql_roles": [role],
            "auth_revision": route["publication"].get("grant_revision", 1),
            "table_id": scope["table_id"],
            "table": scope["table"],
            "database": scope["database"],
            "policy_generation": scope["policy_generation"],
            "catalog_epoch": scope["catalog_epoch"],
            "access": access,
            "expires": int(time.time()) + 30,
        }
        if projection is not None:
            decrypt = authority.get("decrypt_roles") or [authority["decrypt_role"]]
            roles = sorted({role, *decrypt})
            payload["sql_roles"] = roles
            payload["roles"] = [f"$antfly.sql.role:{item}" for item in roles]
            payload["sql_projection"] = projection
        if operation is not None:
            payload["managed_principal_instance"] = operation["principal"]
        encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=")
        mac = hmac.digest(
            signing_key,
            b"antfly/managed-policy-principal/v1\0"
            + bytes.fromhex(_binary_hex(enrollment["policy_id"]))
            + enrollment["namespace"].encode()
            + b"\0"
            + enrollment["physical_name"].encode()
            + b"\0"
            + authority["issuer"].encode()
            + b"\0"
            + encoded,
            "sha256",
        ).hex()
        return f"m1:{encoded.decode()}:{mac}"

    def managed_row_leader(self, route, lookup):
        request = {
            "lookup": lookup,
            "expected": route["range"],
            "grant": self.managed_relational_grant(route, "read"),
        }
        for url in route["data_urls"]:
            if url is None:
                continue
            try:
                response = requests.post(
                    url + "/internal/v1/managed/point-read-v1",
                    headers=internal_service_headers(),
                    json=request,
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                continue
            if response.status_code in (503, 504):
                continue
            response.raise_for_status()
            return self.data_api_urls.index(url + "/db/v1")
        return None

    def seed_relational_row(
        self, table: str, key: str, visits: int, notes: bytes
    ) -> tuple[int, Callable[[], None]]:
        """Use the fixture's separate grant key to seed a row through Raft."""
        lookup = {
            "target": {"table": table},
            "key_hex": key.encode().hex(),
            "require_serving": True,
        }

        def current_route():
            route = wait_until(
                lambda: self.catalog_read(
                    {
                        "managed_table_point_route": {
                            **lookup,
                            "include_data_urls": True,
                            "include_grant_authority": True,
                        }
                    }
                ),
                timeout_s=30,
            )
            assert route, self.debug_logs()
            return route

        route = current_route()
        # This fixture injects its own grant through the loopback listeners.
        # The actual pgwire and HTTP SQL calls use the advertised peer URLs.
        local_urls = [url.removesuffix("/db/v1") for url in self.data_api_urls]
        advertised_urls = getattr(self, "data_control_urls", local_urls)
        local_by_advertised = dict(zip(advertised_urls, local_urls, strict=True))
        fixture_urls = [
            local_by_advertised[url] for url in route["data_urls"] if url is not None
        ]
        tracked_lookup = {**lookup, "key_hex": (key + "-tracked").encode().hex()}

        def write(
            *,
            delete_stale=False,
            expected_conflict=None,
            invalid_cut=False,
            operation=None,
            operation_lookup=tracked_lookup,
            zero_rows=False,
            replay=False,
        ):
            request = {
                "lookup": lookup,
                "expected": route["range"],
                "grant": self.managed_relational_grant(route, "write", operation),
                "condition": {"version": 1} if delete_stale else {"absent": {}},
                "row": None
                if delete_stale
                else {
                    "json": json.dumps({"visits": visits}),
                    "private_base64": base64.b64encode(notes).decode(),
                },
            }
            if operation is not None:
                request["lookup"] = operation_lookup
                request["operation"] = operation
            if zero_rows:
                request["condition"] = {"no_match_delete": {}}
                request["row"] = None
            for url in fixture_urls:
                try:
                    response = requests.post(
                        url + "/internal/v1/managed/point-write-v1",
                        headers=_managed_write_headers(),
                        json=request,
                        timeout=8,
                    )
                except (requests.ConnectionError, requests.Timeout):
                    if operation is None or invalid_cut or expected_conflict or replay:
                        raise
                    # Reconcile the original ticket before sending again.
                    return url, None
                outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                if response.status_code in (503, 504) and outcome == "not-proposed-v1":
                    continue
                if invalid_cut:
                    assert response.status_code == 400, response.text
                    assert outcome == "not-proposed-v1"
                    assert response.text == "InvalidCatalogMutation"
                    return url
                if (
                    response.status_code == 504
                    and outcome == "unknown-v1"
                    and response.text == "ManagedWriteOutcomeUnknown"
                ):
                    # Negative probes have immutable failing preconditions.
                    # Explicit replays already have a verified receipt. Both
                    # still need a committed reply, never an assumed result.
                    if expected_conflict or replay:
                        continue
                    assert operation is not None
                    return url, None
                if expected_conflict:
                    assert response.status_code == 409, response.text
                    assert outcome == "committed-v1"
                    assert response.text == expected_conflict
                    return url
                response.raise_for_status()
                assert outcome == "committed-v1"
                return url, response.json()
            return None

        def observe(operation, operation_lookup=tracked_lookup):
            return _observe_managed_point(
                requests.post,
                fixture_urls,
                {
                    "lookup": operation_lookup,
                    "expected": route["range"],
                    "grant": self.managed_relational_grant(route, "write", operation),
                    "operation": operation,
                },
            )

        def submit(op, target, *, zero_rows=False):
            return _resolve_seed_write(
                lambda: write(
                    operation=op, operation_lookup=target, zero_rows=zero_rows
                ),
                lambda: observe(op, target),
                rows=0 if zero_rows else 1,
            )

        seed = {
            "observed_index": 0,
            "principal": list(secrets.token_bytes(16)),
            "id": list(secrets.token_bytes(16)),
            "intent_digest": list(hashlib.sha256(b"enrollment seed insert").digest()),
        }
        before = wait_until(lambda: observe(seed, lookup), timeout_s=20)
        assert before is not None and before[0] == (1, 0, 0, 0), self.debug_logs()
        seed["observed_index"] = before[1]
        url, receipt = submit(seed, lookup)
        assert receipt["index"] > before[1]
        assert wait_until(
            lambda: write(expected_conflict="UniqueConstraintViolation"), timeout_s=20
        ), self.debug_logs()
        assert wait_until(
            lambda: write(delete_stale=True, expected_conflict="VersionConflict"),
            timeout_s=20,
        ), self.debug_logs()
        operation = {
            "observed_index": 0,
            "principal": list(secrets.token_bytes(16)),
            "id": list(secrets.token_bytes(16)),
            "intent_digest": list(
                hashlib.sha256(b"enrollment tracked insert").digest()
            ),
        }
        assert wait_until(
            lambda: write(
                operation={**operation, "observed_index": (1 << 64) - 1},
                invalid_cut=True,
            ),
            timeout_s=20,
        ), self.debug_logs()
        observed = wait_until(lambda: observe(operation), timeout_s=20)
        assert observed is not None, self.debug_logs()
        assert observed[1] >= receipt["index"]
        operation["observed_index"] = observed[1]
        initialized = wait_until(lambda: observe(operation), timeout_s=20)
        assert initialized is not None and initialized[0] == (1, 0, 0, 0)
        tracked = submit(operation, tracked_lookup)
        # The retry uses the original absence predicate after that row exists.
        # This assertion requires the duplicate proposal's new position.
        # Looking up the original receipt would prove only its first commit.
        repeated = wait_until(
            lambda: write(operation=operation, replay=True), timeout_s=20
        )
        assert repeated is not None, self.debug_logs()
        assert repeated[1]["index"] > tracked[1]["index"] > receipt["index"]
        different = {
            **operation,
            "intent_digest": list(hashlib.sha256(b"different tracked insert").digest()),
        }
        assert wait_until(
            lambda: write(
                operation=different, expected_conflict="ManagedOperationIdConflict"
            ),
            timeout_s=20,
        ), self.debug_logs()
        mismatch = wait_until(lambda: observe(different), timeout_s=20)
        assert mismatch is not None and mismatch[0] == (3, 0, 0, 0)

        absent_lookup = {**lookup, "key_hex": (key + "-absent").encode().hex()}
        missing = {
            **operation,
            "id": list(secrets.token_bytes(16)),
            "intent_digest": list(hashlib.sha256(b"enrollment absent delete").digest()),
        }
        zero = submit(missing, absent_lookup, zero_rows=True)
        arrival = {**operation, "id": list(secrets.token_bytes(16))}
        submit(arrival, absent_lookup)
        replay = wait_until(
            lambda: write(
                operation=missing,
                operation_lookup=absent_lookup,
                zero_rows=True,
                replay=True,
            ),
            timeout_s=20,
        )
        assert replay is not None and replay[1]["rows_affected"] == 0
        stale_absence = {**missing, "id": list(secrets.token_bytes(16))}
        assert wait_until(
            lambda: write(
                operation=stale_absence,
                operation_lookup=absent_lookup,
                zero_rows=True,
                expected_conflict="VersionConflict",
            ),
            timeout_s=20,
        )

        def verify_receipt():
            # Role edits between seeding and recovery can advance the
            # authorization revision. Issue a fresh observation grant for
            # the original table and operation, never a replacement receipt.
            nonlocal route
            fresh = current_route()
            assert fresh["scope"]["table_id"] == route["scope"]["table_id"]
            assert (
                fresh["scope"]["managed_table"]["policy_id"]
                == route["scope"]["managed_table"]["policy_id"]
            )
            assert (
                fresh["grant_authority"]["write_role"]
                == route["grant_authority"]["write_role"]
            )
            route = fresh
            seeded = wait_until(lambda: observe(seed, lookup), timeout_s=20)
            assert seeded is not None and seeded[0] == (
                4,
                receipt["term"],
                receipt["index"],
                1,
            ), self.debug_logs()
            committed = wait_until(lambda: observe(operation), timeout_s=20)
            assert committed is not None and committed[0] == (
                4,
                tracked[1]["term"],
                tracked[1]["index"],
                1,
            ), self.debug_logs()
            absent = wait_until(lambda: observe(missing, absent_lookup), timeout_s=20)
            assert absent is not None and absent[0] == (
                4,
                zero[1]["term"],
                zero[1]["index"],
                6,
            ), self.debug_logs()

        verify_receipt()
        return local_urls.index(url), verify_receipt

    def checkpoint_voter_indexes(self, group: int, deadline: float) -> dict[int, int]:
        snapshot = _checkpoint_metadata(self, deadline)
        if snapshot is None:
            return {}
        return {
            int(store["store_id"]): int(report["raft_applied_index"])
            for store in snapshot["stores"]
            for report in store.get("group_statuses", ())
            if int(report["group_id"]) == group and report["local_voter"]
        }

    def require_checkpoint_prefix(
        self,
        group: int,
        voter: int,
        *,
        minimum: int = 1,
        peers: tuple[int, ...] = (),
        timeout_s: float = 30,
    ) -> int:
        deadline = time.monotonic() + timeout_s
        prefix = None
        applied = {}

        def caught_up():
            nonlocal prefix, applied
            applied = self.checkpoint_voter_indexes(group, deadline)
            if prefix is None and applied.get(voter, 0) >= minimum:
                # Fix the first eligible prefix so further writes cannot keep
                # moving the target while the other voters catch up.
                prefix = applied[voter]
            return prefix is not None and all(
                applied.get(node, 0) >= prefix for node in (voter, *peers)
            )

        assert wait_until(caught_up, timeout_s=timeout_s, interval_s=0.5), (
            group,
            voter,
            minimum,
            prefix,
            applied,
            self.debug_logs(),
        )
        assert prefix is not None
        return prefix

    def retain_lagging_checkpoint_voter(self, group: int, voter: int) -> Path:
        replica = self.data_volumes[voter - 4] / f"data-{voter}-replicas"
        saved = replica.with_name(f"before-compaction-{replica.name}")
        proc = self.data_procs[voter - 4]
        proc.kill()
        proc.wait(timeout=10)
        try:
            shutil.copytree(replica, saved, symlinks=True)
            state = saved / f"group-{group}/node-{voter}"
            assert state.is_dir(), state
            assert not (state / "cohort-selection.afse").exists(), state
        finally:
            self.restart_crashed_node(metadata=False, index=voter - 4)
        return saved

    def restore_lagging_checkpoint_voter(
        self,
        group: int,
        donor: int,
        artifact: Path,
        lagging: tuple[int, Path],
        write_row: Callable[[str], None],
    ) -> tuple[str, str]:
        voter, saved = lagging
        _, cut_index, cut_term = artifact.stem.split("-")
        cut = int(cut_index)
        spare = next(node for node in range(4, 7) if node not in (donor, voter))
        before = _wait_checkpoint_transfer_pair(self, group, donor, spare, cut)
        applied_before = before.applied[donor]
        replica = self.data_volumes[voter - 4] / f"data-{voter}-replicas"
        traffic = _CheckpointTraffic(self.cohort_tls_log, donor, voter)
        errors_since = _managed_log_offsets(self)
        # Restoring a prior disk image invalidates the old leader's remembered
        # match index for this voter. Elect the compacted replica in a fresh
        # term with only the restored voter available to vote for it.
        for proc in self.data_procs:
            proc.kill()
        for proc in self.data_procs:
            proc.wait(timeout=10)
        replica.rename(replica.with_name(f"after-compaction-{replica.name}"))
        saved.rename(replica)
        # Simulate a crash after exclusive creation but before the first
        # protected frame. Recovery must reclaim the unpublished file.
        partial = (
            replica
            / f"group-{group}/node-{voter}/managed-apply/snapshot-spool"
            / f"group-{group}-18446744073709551615.sealed-partial"
        )
        partial.touch(exist_ok=False)
        self.restart_crashed_node(metadata=False, index=donor - 4)
        self.restart_crashed_node(metadata=False, index=voter - 4)
        try:
            assert (
                self.checkpoint_data_leader(
                    group, offline=spare, after_term=max(before.term, int(cut_term))
                )
                == donor
            ), self.debug_logs()
        finally:
            self.restart_crashed_node(metadata=False, index=spare - 4)

        assert not partial.exists(), partial
        # Listener readiness cannot establish recovery. Require the donor
        # and the returning spare on their original disks before enrolling a
        # writer. The lagging voter still needs the following write to catch up.
        _wait_checkpoint_transfer_pair(self, group, donor, spare, cut, before=before)
        trigger = _CHECKPOINT_TRIGGER
        write_row(trigger)
        selection = replica / f"group-{group}/node-{voter}/cohort-selection.afse"
        deadline = time.monotonic() + 120
        applied = None

        def caught_up():
            nonlocal applied
            if not traffic.transferred() or not selection.is_file():
                return None
            applied = self.checkpoint_voter_indexes(group, deadline).get(voter)
            return applied if applied is not None and applied >= cut else None

        recovered = wait_until(caught_up, timeout_s=120, interval_s=0.5)
        assert recovered is not None, {
            "cut": cut,
            "donor_applied_before_restart": applied_before,
            "selection_published": selection.is_file(),
            "voter_applied_after_transfer": applied,
            "checkpoint_tls": dict(traffic.counts),
            "server_errors": _managed_error_classes(errors_since),
        }
        selected = selection.read_bytes()
        # Store reports use the durable watermark. Cross its batching interval
        # after cutover so an unchanged report cannot hide in-memory progress.
        for suffix in _CHECKPOINT_SUFFIX:
            write_row(suffix)
        self.require_checkpoint_prefix(group, voter, minimum=recovered + 1)
        assert selection.read_bytes() == selected
        return trigger, _CHECKPOINT_SUFFIX[-1]

    def compact_checkpoint(
        self,
        group: int,
        open_writer: Callable[[int], AbstractContextManager[Callable[[str], None]]],
        *,
        exercise_transfer: bool,
        writer_lanes: int = 8,
        before_transfer: Callable[[tuple[str, ...]], None] | None = None,
    ) -> tuple[Path, int, tuple[str, ...]]:
        # Production retains 4,096 applied entries. Include one full batch
        # of the 64-entry durable applied watermark.
        count = _CHECKPOINT_WRITES
        donor = self.checkpoint_data_leader(group)
        replica_index = donor - 4

        # There is one managed group in this cluster. The payload path is
        # visible before the last voter probe and WAL commit. Require a new
        # completion on its donor before losing the process or moving a voter.
        def completions(voter):
            return _raft_counter(
                self, requests, voter - 4, "managed_checkpoint_compactions"
            )

        initial = {voter: completions(voter) for voter in range(4, 7)}
        saved_voters = {}
        if exercise_transfer:
            for voter in range(4, 7):
                if voter != donor:
                    saved_voters[voter] = self.retain_lagging_checkpoint_voter(
                        group, voter
                    )

        def write_lane(offset):
            with open_writer(replica_index) as write_row:
                for i in range(offset, count, writer_lanes):
                    write_row(f"checkpoint-compaction-{i}")

        with ThreadPoolExecutor(max_workers=writer_lanes) as workers:
            for _ in workers.map(write_lane, range(writer_lanes)):
                pass

        def published():
            artifacts = {}
            for voter in range(4, 7):
                snapshots = (
                    self.data_volumes[voter - 4]
                    / f"data-{voter}-replicas/group-{group}/node-{voter}/snapshots"
                )
                for path in sorted(snapshots.glob("state-*-*.snap")):
                    if int(path.stem.split("-")[1]) >= _CHECKPOINT_ENTRIES:
                        artifacts[voter] = path
            if not artifacts:
                return None
            leader = self.checkpoint_data_leader(group)
            if leader not in artifacts or completions(leader) <= initial[leader]:
                return None
            return leader, artifacts[leader]

        published_cut = wait_until(published, timeout_s=120, interval_s=0.5)
        assert published_cut is not None, self.debug_logs()
        donor, artifact = published_cut
        with artifact.open("rb") as stream:
            assert stream.read(12) == b"AFRSPAY\x00" + struct.pack("<I", 3)
        keys = _CHECKPOINT_SAMPLE
        if saved_voters:
            if before_transfer is not None:
                before_transfer(keys)
            lagging = next(
                (voter, saved)
                for voter, saved in saved_voters.items()
                if voter != donor
            )
            with open_writer(donor - 4) as write_row:
                keys += self.restore_lagging_checkpoint_voter(
                    group, donor, artifact, lagging, write_row
                )
        return artifact, donor, keys

    def require_reopened_checkpoint(
        self, group: int, donor: int, artifact: Path
    ) -> None:
        _, cut_index, cut_term = artifact.stem.split("-")
        deadline = time.monotonic() + 45

        def reopened():
            snapshot = _checkpoint_metadata(self, deadline)
            if snapshot is None:
                return False
            return any(
                int(report["group_id"]) == group
                and report["local_voter"]
                and int(report["raft_term"]) > int(cut_term)
                and int(report["raft_applied_index"]) >= int(cut_index)
                for store in snapshot["stores"]
                if int(store["store_id"]) == donor
                for report in store.get("group_statuses", ())
            )

        assert wait_until(reopened, timeout_s=45, interval_s=0.5), self.debug_logs()
        # Cold WAL recovery discards unreferenced snapshot payloads.
        assert artifact.is_file(), self.debug_logs()

    def exercise_document_access(
        self,
        roles: tuple[str, ...],
        notes: str,
        diagnosis: str | None = None,
        *,
        checkpoint_table_id: int | None = None,
        checkpoint_compaction: str | None = None,
    ) -> None:
        api = self.data_api_urls[0]
        admin = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        reader = "managed_document_client"
        password = secrets.token_hex(20)
        target = {
            "database": "default",
            "namespace": "public",
            "table": "enrolled_records",
        }
        tables = api + "/databases/default/namespaces/public/tables/enrolled_records"
        user_endpoints = [api]
        if checkpoint_table_id is not None or hasattr(self, "point_proxies"):
            # Checkpoint workloads send writes directly to the current leader.
            # Each data process has its own HTTP user and role store.
            user_endpoints = self.data_api_urls
        memberships = []
        for endpoint in user_endpoints:
            users = endpoint.removesuffix("/db/v1") + f"/auth/v1/users/{reader}"
            requests.post(
                users,
                auth=admin,
                json={
                    "password": password,
                    "initial_policies": [
                        {
                            "resource_type": "table",
                            "table_target": target,
                            "type": access,
                        }
                        for access in ("read", "write")
                    ],
                },
                timeout=10,
            ).raise_for_status()
            memberships.append(users + "/roles")
        membership = memberships[0]
        reader_role, writer_role, decrypt_role, *diagnosis_roles = roles
        with requests.Session() as session:
            session.auth = (reader, password)
            document = tables + "/documents/visit-a"
            batch = tables + "/batch"
            public_row = {"visits": 7}
            private_row = {**public_row, "notes": notes}
            if diagnosis is not None:
                public_row["patient"] = {"ward": 14}
                private_row["patient"] = {"ward": 14, "diagnosis": diagnosis}
            rows = {"inserts": {"visit-a": private_row}}

            assert session.get(document, timeout=5).status_code == 403
            assert session.post(batch, json=rows, timeout=5).status_code == 403
            for destination in memberships:
                for role in (reader_role, writer_role):
                    requests.post(
                        destination, auth=admin, json={"role": role}, timeout=5
                    ).raise_for_status()
            artifact_seed = session.post(
                batch,
                json={"inserts": {"visit-a": {**private_row, "_artifacts": {}}}},
                timeout=5,
            )
            assert artifact_seed.status_code == 400
            assert "artifact seeds are unsupported" in artifact_seed.text
            # An election can exhaust a complete pass through the route.
            # The retry must still prove absence through a live voter.
            if hasattr(self, "unavailable_once"):
                self.unavailable_once = set(self.point_proxies)
            missing = session.get(document, timeout=5)
            assert missing.status_code == 404, (missing.status_code, missing.text)
            if hasattr(self, "unavailable_once"):
                assert not self.unavailable_once
                assert any(
                    status == 404 and body
                    for _, traffic in self.point_proxies.values()
                    for _, _, status, body in traffic
                )
            written = _submit_document_batch(
                lambda: session.post(batch, json=rows, timeout=5), timeout_s=20
            )
            assert written is not None, self.debug_logs()
            assert written.status_code == 201, written.text
            assert written.json()["inserted"] == 1

            public = session.get(document, timeout=5)
            assert public.status_code == 200
            assert public.json() == public_row
            assert public.headers["Cache-Control"] == "private, no-store"
            assert int(public.headers["X-Antfly-Version"]) > 0

            def read_document(url, params=None, *, timeout_s=30, read_timeout_s=5):
                return _managed_document_get(
                    session,
                    url,
                    params=params,
                    private_values=(notes, diagnosis),
                    timeout_s=timeout_s,
                    read_timeout_s=read_timeout_s,
                )

            def check_projection(fields, expected, endpoint=document, *, decrypt=True):
                response = read_document(
                    endpoint,
                    {"decrypt": "true" if decrypt else "false", "fields": fields},
                )
                assert response.status_code == 200, response.text
                assert response.json() == expected
                assert response.headers["Cache-Control"] == "private, no-store"
                assert (
                    response.headers["X-Antfly-Version"]
                    == public.headers["X-Antfly-Version"]
                )

            check_projection("notes", {}, decrypt=False)
            check_projection("visits,visits", {"visits": 7}, decrypt=False)
            if diagnosis is not None:
                check_projection("patient.*", {"patient": {"ward": 14}}, decrypt=False)

            def filtered_lookup(predicate, *, decrypt=False, fields=None, url=document):
                params = {
                    "filter_query": json.dumps(predicate),
                    "decrypt": "true" if decrypt else "false",
                }
                if fields is not None:
                    params["fields"] = fields
                return read_document(url, params)

            matching = {"term": {"visits": 7}}
            nonmatching = {"term": {"visits": 6}}
            visible = filtered_lookup(matching)
            assert visible.status_code == 200, visible.text
            assert visible.json() == public_row
            assert visible.headers["Cache-Control"] == "private, no-store"
            assert (
                visible.headers["X-Antfly-Version"]
                == public.headers["X-Antfly-Version"]
            )
            for predicate in (nonmatching, {"term": {"visits": "7"}}):
                hidden = filtered_lookup(predicate)
                assert hidden.status_code == 404
                assert "X-Antfly-Version" not in hidden.headers
                assert notes not in hidden.text
            # A false filter cannot short circuit the required decrypt role.
            assert filtered_lookup(nonmatching, decrypt=True).status_code == 403
            for invalid in (
                "",
                "{}",
                '{"term":{"visits":7,"visits":6}}',
                '{"term":{"path":"visits","value":7,"value":6}}',
                '{"term":{"visits":7.1}}',
                [json.dumps(matching), json.dumps(nonmatching)],
            ):
                malformed = session.get(
                    document, params={"filter_query": invalid}, timeout=5
                )
                assert malformed.status_code == 400, malformed.text
                assert notes not in malformed.text
            for fields in ("", ["visits", "notes"], "patient..diagnosis"):
                malformed = session.get(document, params={"fields": fields}, timeout=5)
                assert malformed.status_code == 400
                assert notes not in malformed.text
            assert (
                session.get(document, params={"decrypt": "true"}, timeout=5).status_code
                == 403
            )
            requests.post(
                membership, auth=admin, json={"role": decrypt_role}, timeout=5
            ).raise_for_status()
            private = session.get(document, params={"decrypt": "true"}, timeout=5)
            assert private.status_code == 200
            if diagnosis_roles:
                assert private.json() == {**public_row, "notes": notes}
                check_projection("patient.*", {"patient": {"ward": 14}})
                requests.post(
                    membership, auth=admin, json={"role": diagnosis_roles[0]}, timeout=5
                ).raise_for_status()
                assert (
                    session.get(document, params={"decrypt": "true"}, timeout=5).json()
                    == private_row
                )
            else:
                assert private.json() == private_row
            check_projection("visits", {"visits": 7})
            check_projection("notes", {"notes": notes})
            selected = filtered_lookup(matching, decrypt=True, fields="notes")
            assert selected.status_code == 200, selected.text
            assert selected.json() == {"notes": notes}
            assert (
                selected.headers["X-Antfly-Version"]
                == public.headers["X-Antfly-Version"]
            )
            assert (
                filtered_lookup(nonmatching, decrypt=True, fields="notes").status_code
                == 404
            )
            # Bind all operands before touching either row. A decrypt role
            # allows a projected value but does not permit filtering on it.
            for endpoint in (document, tables + "/documents/nonexistent"):
                denied = filtered_lookup(
                    {"conjuncts": [nonmatching, {"term": {"notes": "hidden"}}]},
                    decrypt=True,
                    url=endpoint,
                )
                assert denied.status_code == 403, denied.text
                assert notes not in denied.text
            if diagnosis is not None:
                predicate = {
                    "conjuncts": [
                        matching,
                        {"term": {"path": "patient.ward", "value": 14}},
                    ]
                }
                selected = filtered_lookup(
                    predicate,
                    decrypt=True,
                    fields="patient.diagnosis",
                    url=api + "/tables/enrolled_records/documents/visit-a",
                )
                assert selected.status_code == 200, selected.text
                assert selected.json() == {"patient": {"diagnosis": diagnosis}}
                for path in ("patient", "patient.diagnosis", "patient.diagnosis.value"):
                    denied = filtered_lookup({"term": {path: "hidden"}}, decrypt=True)
                    assert denied.status_code == 403, denied.text
                    assert diagnosis not in denied.text
                for endpoint in (
                    document,
                    api + "/tables/enrolled_records/documents/visit-a",
                ):
                    check_projection(
                        "patient.*,-patient.ward",
                        {"patient": {"diagnosis": diagnosis}},
                        endpoint,
                    )
                for fields in ("", ["visits", "notes"]):
                    malformed = session.get(
                        document,
                        params={"decrypt": "true", "fields": fields},
                        timeout=5,
                    )
                    assert malformed.status_code == 400
                    assert notes not in malformed.text
                env = os.environ.copy()
                for name in ("ANTFLY_TOKEN", "ANTFLY_TLS_CA_FILE"):
                    env.pop(name, None)
                env.update(
                    ANTFLY_URL=api.removesuffix("/db/v1"),
                    ANTFLY_USERNAME=reader,
                    ANTFLY_PASSWORD=password,
                )

                def lookup_cli(query=None):
                    filters = (
                        [] if query is None else ["--filter-query", json.dumps(query)]
                    )
                    return subprocess.run(
                        [
                            self.binary,
                            "--no-agent",
                            "--output",
                            "json",
                            "lookup",
                            "--table",
                            "enrolled_records",
                            "--key",
                            "visit-a",
                            "--decrypt",
                            "--fields",
                            "visits,patient.*,-patient.ward",
                            *filters,
                        ],
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=20,
                    )

                for selection in (None, predicate):
                    result = lookup_cli(selection)
                    assert result.returncode == 0, result.stderr
                    assert json.loads(result.stdout) == {
                        "visits": 7,
                        "patient": {"diagnosis": diagnosis},
                    }
                for selection in (
                    nonmatching,
                    {"term": {"patient.diagnosis": "hidden"}},
                ):
                    result = lookup_cli(selection)
                    assert result.returncode != 0
                    assert diagnosis not in result.stdout + result.stderr
                    assert notes not in result.stdout + result.stderr
            if hasattr(self, "point_proxies"):
                self.check_remote_revocation(
                    session,
                    document,
                    memberships,
                    admin,
                    decrypt_role,
                    writer_role,
                    private_row,
                )
                self.check_lost_document_reply(
                    session, tables, read_document, public_row, private_row
                )
            assert private.headers["Cache-Control"] == "private, no-store"
            assert (
                private.headers["X-Antfly-Version"]
                == public.headers["X-Antfly-Version"]
            )

            def check_derivative_denials():
                # Handler authorization must keep ordinary indexing and
                # enrichment away from this table, including for catalog
                # administrators and readers who can decrypt point reads.
                derivative_requests = (
                    (
                        "POST",
                        "/indexes/notes_text",
                        {"type": "full_text", "field": "notes"},
                    ),
                    (
                        "POST",
                        "/indexes/notes_vector",
                        {"type": "embeddings", "field": "notes", "dimension": 3},
                    ),
                    (
                        "PUT",
                        "/artifacts/notes_copy/enrichment",
                        {
                            "kind": "asset",
                            "field": "notes",
                            "content_type": "text/plain",
                        },
                    ),
                    (
                        "POST",
                        "/query",
                        {
                            "full_text_search": {
                                "field": "notes",
                                "match": "protected-note",
                            },
                            "highlight": {"fields": ["notes"]},
                            "limit": 1,
                        },
                    ),
                    (
                        "POST",
                        "/query",
                        {
                            "full_text_search": {
                                "field": "notes",
                                "match": "protected-note",
                            },
                            "count": True,
                        },
                    ),
                    (
                        "POST",
                        "/query",
                        {
                            "indexes": ["notes_vector"],
                            "embeddings": {"notes_vector": [1, 0, 0]},
                            "fields": ["_embeddings.notes_vector", "notes"],
                            "limit": 1,
                        },
                    ),
                    ("GET", "/documents/visit-a/artifacts/notes_copy", None),
                )
                for base in (tables, api + "/tables/enrolled_records"):
                    for method, route, body in derivative_requests:
                        # Use the decrypting caller for reads and the
                        # administrator for schema and producer mutations.
                        credential = (
                            session.auth
                            if route.startswith(("/query", "/documents/"))
                            else admin
                        )
                        response = session.request(
                            method, base + route, auth=credential, json=body, timeout=10
                        )
                        assert response.status_code == 404, (route, response.text)
                        assert notes not in response.text
                        if diagnosis is not None:
                            assert diagnosis not in response.text

            check_derivative_denials()
            requests.delete(
                membership, auth=admin, params={"role": decrypt_role}, timeout=5
            ).raise_for_status()
            if diagnosis_roles:
                remaining = session.get(document, params={"decrypt": "true"}, timeout=5)
                assert remaining.status_code == 200
                check_projection(
                    "notes,patient.diagnosis", {"patient": {"diagnosis": diagnosis}}
                )
                assert remaining.json() == {
                    **public_row,
                    "patient": {"ward": 14, "diagnosis": diagnosis},
                }
                requests.delete(
                    membership,
                    auth=admin,
                    params={"role": diagnosis_roles[0]},
                    timeout=5,
                ).raise_for_status()
            assert (
                session.get(document, params={"decrypt": "true"}, timeout=5).status_code
                == 403
            )
            revoked = session.get(
                document, params={"decrypt": "true", "fields": "notes"}, timeout=5
            )
            assert revoked.status_code == 403
            assert notes not in revoked.text
            denied = filtered_lookup(matching, decrypt=True, fields="notes")
            assert denied.status_code == 403
            assert notes not in denied.text
            assert session.get(document, timeout=5).json() == public_row
            if checkpoint_table_id is not None:
                activation_request, activated = self.start_checkpoint_rollout(
                    checkpoint_table_id
                )
                group = int(activation_request["data_group"])
                if checkpoint_compaction:
                    receipts = _CheckpointDocumentReceipts()
                    offsets = _managed_log_offsets(self)

                    @contextmanager
                    def open_writer(replica_index):
                        donor_batch = batch.replace(
                            api, self.data_api_urls[replica_index], 1
                        )
                        with requests.Session() as writer:
                            writer.auth = (reader, password)

                            def write_row(key):
                                response = _submit_document_batch(
                                    lambda: writer.post(
                                        donor_batch,
                                        json={"inserts": {key: private_row}},
                                        timeout=15,
                                        allow_redirects=False,
                                    ),
                                    timeout_s=30,
                                )
                                assert response is not None, (key, self.debug_logs())
                                receipts.observe(key, response)
                                if response.status_code == 409 and (
                                    key == _CHECKPOINT_TRIGGER
                                    or key in _CHECKPOINT_SUFFIX
                                ):
                                    print(
                                        key,
                                        _managed_checkpoint_diagnostics(self, offsets),
                                    )

                            yield write_row

                    def before_transfer(sample):
                        receipts.reconcile_prefix(
                            sample,
                            read_document,
                            tables,
                            public_row,
                            before_transfer=True,
                        )

                    try:
                        artifact, compacted_voter, later_keys = self.compact_checkpoint(
                            group,
                            open_writer,
                            exercise_transfer=checkpoint_compaction == "transfer",
                            before_transfer=before_transfer,
                        )
                        later_keys = receipts.reconcile_prefix(
                            later_keys,
                            read_document,
                            tables,
                            public_row,
                            transferred=checkpoint_compaction == "transfer",
                        )
                    except AssertionError as error:
                        error.add_note(_managed_checkpoint_diagnostics(self, offsets))
                        raise
                    self.cold_restart_document_checkpoint(
                        group, compacted_voter, artifact, checkpoint_compaction
                    )
                else:
                    worker = self.wait_for_metadata_work_owner()
                    self.metadata_procs[worker].kill()
                    self.metadata_procs[worker].wait(timeout=10)
                    assert self.wait_for_metadata_work_owner() != worker
                    self.restart_crashed_node(metadata=True, index=worker)
                    assert (
                        self.wait_for_checkpoint_policy(activation_request) == activated
                    )

                    donor = self.checkpoint_data_leader(group)
                    original = self.data_procs[donor - 4]
                    original.kill()
                    original.wait(timeout=10)
                    try:
                        successor_index = (
                            self.checkpoint_data_leader(group, offline=donor) - 4
                        )
                        replacement = batch.replace(
                            api, self.data_api_urls[successor_index], 1
                        )

                        offset = self.cohort_tls_log.stat().st_size

                        written_after_failover = _submit_document_batch(
                            lambda: session.post(
                                replacement,
                                json={"inserts": {"checkpoint-failover": private_row}},
                                timeout=5,
                            ),
                            timeout_s=30,
                        )
                        assert written_after_failover is not None, self.debug_logs()
                        assert written_after_failover.status_code == 201, (
                            written_after_failover.text
                        )

                        # The old voter's proxy still accepts TLS connections.
                        # A generic proxy failure cannot prove non-admission.
                        # Observe the first write destination as well as the
                        # successful receipt, even if the API retried a 503.
                        def write_destinations():
                            with self.cohort_tls_log.open("rb") as stream:
                                stream.seek(offset)
                                traffic = stream.read().decode().splitlines()
                            writes = [
                                line.split()
                                for line in traffic
                                if '"POST /internal/v1/managed/point-write-v1 ' in line
                            ]
                            if not any(
                                len(line) > 5 and line[5] == "200" for line in writes
                            ):
                                return None
                            return [
                                (line[2], line[5]) for line in writes if len(line) > 5
                            ]

                        destinations = wait_until(
                            write_destinations, timeout_s=5, interval_s=0.05
                        )
                        assert destinations is not None, self.debug_logs()
                        api_port_start = len(self.data_raft_ports)
                        donor_proxy = f"peer{api_port_start + donor - 4}~"
                        assert all(peer != donor_proxy for peer, _ in destinations), (
                            destinations
                        )
                        assert sum(status == "200" for _, status in destinations) == 1
                    finally:
                        self.restart_crashed_node(metadata=False, index=donor - 4)
                    later_keys = ("checkpoint-failover",)
                    self.cold_restart_data_voters()

                reopened = read_document(document, timeout_s=45)
                assert reopened.status_code == 200, self.debug_logs()
                assert reopened.json() == public_row
                if checkpoint_compaction:

                    def check_recovered_rows(expected, *, decrypted=False):
                        try:
                            receipts.check_cold_rows(
                                later_keys,
                                read_document,
                                tables,
                                expected,
                                decrypted=decrypted,
                            )
                        except AssertionError as error:
                            error.add_note(
                                _managed_checkpoint_diagnostics(self, offsets)
                            )
                            raise

                    check_recovered_rows(public_row)
                    self.require_reopened_checkpoint(group, compacted_voter, artifact)
                else:
                    for key in later_keys:
                        result = read_document(tables + f"/documents/{key}")
                        assert result.status_code == 200, result.text
                        assert result.json() == public_row
                assert self.wait_for_checkpoint_policy(activation_request) == activated
                assert (
                    reopened.headers["X-Antfly-Version"]
                    == public.headers["X-Antfly-Version"]
                )
                assert read_document(document, {"decrypt": "true"}).status_code == 403
                if diagnosis_roles:
                    # The three coordinators authenticate independently. Route
                    # the same selection through each after checkpoint transfer.
                    selection = "notes,patient.diagnosis"
                    endpoints = [
                        document.replace(api, url, 1) for url in user_endpoints
                    ]
                    for destination, role in zip(
                        memberships[1:], (decrypt_role, diagnosis_roles[0]), strict=True
                    ):
                        requests.post(
                            destination, auth=admin, json={"role": role}, timeout=5
                        ).raise_for_status()
                    # The public patient object survives the nested selection.
                    # Neither the unselected ward nor the denied diagnosis does.
                    check_projection(
                        selection, {"notes": notes, "patient": {}}, endpoints[1]
                    )
                    check_projection(
                        selection, {"patient": {"diagnosis": diagnosis}}, endpoints[2]
                    )
                    for destination, role, endpoint in zip(
                        memberships[1:],
                        (decrypt_role, diagnosis_roles[0]),
                        endpoints[1:],
                        strict=True,
                    ):
                        requests.delete(
                            destination, auth=admin, params={"role": role}, timeout=5
                        ).raise_for_status()
                        denied = read_document(
                            endpoint, {"decrypt": "true", "fields": selection}
                        )
                        assert denied.status_code == 403
                        assert notes not in denied.text and diagnosis not in denied.text
                for role in (decrypt_role, *diagnosis_roles):
                    requests.post(
                        membership, auth=admin, json={"role": role}, timeout=5
                    ).raise_for_status()
                decrypted = read_document(document, {"decrypt": "true"})
                assert decrypted.status_code == 200, decrypted.text
                assert decrypted.json() == private_row
                assert (
                    decrypted.headers["X-Antfly-Version"]
                    == reopened.headers["X-Antfly-Version"]
                )
                check_projection("notes", {}, decrypt=False)
                check_projection(
                    "*,-notes", {k: v for k, v in private_row.items() if k != "notes"}
                )
                assert filtered_lookup(matching, decrypt=True).json() == private_row
                assert filtered_lookup(nonmatching, decrypt=True).status_code == 404
                check_derivative_denials()
                if checkpoint_compaction:
                    check_recovered_rows(private_row, decrypted=True)
                    print(
                        "managed document checkpoint outcomes",
                        receipts.outcome_counts(),
                    )

            if hasattr(self, "point_proxies"):
                peers = [url.removesuffix("/db/v1") for url in user_endpoints]
                script = (
                    Path(__file__).resolve().parents[3]
                    / "scripts/revoke_cluster_access.py"
                )

                def run_policy(*args, fail=False):
                    result = subprocess.run(
                        [
                            sys.executable,
                            script,
                            "--admin",
                            admin[0],
                            "--user",
                            reader,
                            *(arg for url in peers for arg in ("--coordinator", url)),
                            *args,
                        ],
                        env={**os.environ, "ANTFLY_POLICY_ADMIN_PASSWORD": admin[1]},
                        capture_output=True,
                        text=True,
                        timeout=45,
                    )
                    assert result.returncode == (2 if fail else 0), result.stderr
                    if not fail:
                        return json.loads(result.stdout)

                plan = self.root / "reviewed-role.json"
                scope = ("--role", reader_role)
                initial = run_policy(*scope)
                assert len(initial["coordinators"]) == 3
                assert all(item["present"] for item in initial["coordinators"].values())
                plan.write_text(json.dumps(initial))
                # A later regrant on the last issuer invalidates the entire
                # preflight, before a conditional edit on even the first one.
                old = initial["coordinators"][peers[-1]]["stamp"]
                requests.delete(
                    memberships[-1], auth=admin, params={"role": reader_role}, timeout=5
                ).raise_for_status()
                requests.post(
                    memberships[-1], auth=admin, json={"role": reader_role}, timeout=5
                ).raise_for_status()
                stale = requests.delete(
                    memberships[-1],
                    auth=admin,
                    params={"role": reader_role},
                    headers={"X-Antfly-If-Policy-Stamp": old},
                    timeout=5,
                )
                assert stale.status_code == 412
                run_policy(*scope, "--apply", plan, fail=True)
                refreshed = run_policy(*scope)
                assert all(
                    item["present"] for item in refreshed["coordinators"].values()
                )
                plan.write_text(json.dumps(refreshed))
                for _ in range(2):
                    assert run_policy(*scope, "--apply", plan)["verified"]
                for endpoint in user_endpoints:
                    assert (
                        session.get(
                            document.replace(api, endpoint, 1), timeout=5
                        ).status_code
                        == 403
                    )
                # Exercise a partially completed table revocation. The first
                # coordinator has already durably removed the grant on retry.
                target_args = (
                    "--table",
                    target["table"],
                    "--database",
                    target["database"],
                    "--namespace",
                    target["namespace"],
                )
                table_plan = run_policy(*target_args)
                assert all(
                    item["present"] for item in table_plan["coordinators"].values()
                )
                plan.write_text(json.dumps(table_plan))
                removed = requests.delete(
                    memberships[0].removesuffix("/roles") + "/permissions",
                    auth=admin,
                    params=table_plan["selector"],
                    headers={
                        "X-Antfly-If-Policy-Stamp": table_plan["coordinators"][
                            peers[0]
                        ]["stamp"]
                    },
                    timeout=5,
                )
                assert removed.status_code == 204, removed.text
                assert run_policy(*target_args, "--apply", plan)["verified"]
                for endpoint in user_endpoints:
                    assert (
                        session.post(
                            batch.replace(api, endpoint, 1), json=rows, timeout=5
                        ).status_code
                        == 403
                    )


@pytest.fixture
@e2e_resource("antfly_process")
def managed_enrollment_cluster(request, tmp_path, monkeypatch):
    pytest.importorskip("psycopg")
    binary = Path(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    )
    if binary.name != "antfly" or not binary.exists():
        pytest.skip(f"managed enrollment e2e requires the antfly binary: {binary}")
    monkeypatch.setenv("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", AUTH_BOOTSTRAP_PASSWORD)
    range_reads = request.node.name == "test_clustered_managed_relational_range_reads"
    wide_join = range_reads and os.environ.get("ANTFLY_MANAGED_WIDE_JOIN") == "1"
    callspec = getattr(request.node, "callspec", None)
    previous_package = (
        os.environ.get("ANTFLY_PRE_DOCUMENT_PATHS_BIN")
        if callspec is not None and callspec.params.get("multiple_fields")
        else None
    )
    mixed_relational = (
        getattr(request.node, "originalname", request.node.name)
        == "test_clustered_relational_column_replacement"
    )
    if callspec is not None and callspec.params.get("independent_roles"):
        previous_package = os.environ.get("ANTFLY_PRE_FIELD_ROLES_BIN")
    elif mixed_relational:
        previous_package = os.environ.get("ANTFLY_PRE_RELATIONAL_COLUMNS_BIN")
    # Pre-feature binaries in this fixture use the released Raft format.
    if getattr(request, "param", {}).get("backend") == "quepaxa":
        previous_package = None
    if previous_package:
        previous = Path(previous_package).resolve(strict=True)
        assert previous.is_file() and not previous.samefile(binary)
        previous_package = str(previous)
    strict_pq = callspec is not None and callspec.params.get("strict_pq", False)
    cold_worker = callspec is not None and callspec.params.get("cold_worker", False)
    native_backup = (
        getattr(request.node, "originalname", request.node.name)
        == "test_native_encrypted_document_lifecycle"
    )
    with ExitStack() as resources:
        if native_backup:
            ports = resources.enter_context(LoopbackPortReservations())
            authority = ManifestAuthority(tmp_path / "generation-1", ports)
            monkeypatch.setenv(
                "ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG", str(authority.config)
            )
            # Test the default publisher without an optional policy pin, and
            # prove its signing configuration cannot authorize a fresh restore.
            for setting in (
                "ANTFLY_NATIVE_BACKUP_MANIFEST_REQUIRED_POLICY",
                "ANTFLY_NATIVE_RESTORE_MANIFEST_POLICY",
                "ANTFLY_NATIVE_RESTORE_MANIFEST_OPENSSL_LIBRARY",
                "ANTFLY_NATIVE_RESTORE_RETAINED_MANIFEST_POLICIES",
            ):
                monkeypatch.delenv(setting, raising=False)
        volume = os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1"
        rotation = (
            getattr(request.node, "originalname", request.node.name)
            == "test_live_replica_rotation_waits_for_quorum"
        )
        child_proof = (
            getattr(request.node, "originalname", request.node.name)
            == "test_initial_child_pq_floor_survives_metadata_quorum_restart"
        )
        mounted = volume and (
            range_reads or rotation or strict_pq or mixed_relational or child_proof
        )
        if mounted:
            from encrypted_volumes import encrypted_image

            name = (
                "managed-checkpoint"
                if strict_pq
                else "managed-columns"
                if mixed_relational
                else "initial-child-proof"
                if child_proof
                else ("managed-range" if range_reads else "managed-rotation")
            )
            tmp_path = resources.enter_context(encrypted_image(name))
            if range_reads or strict_pq or mixed_relational or child_proof:
                monkeypatch.setenv("TMPDIR", str(tmp_path))
        if wide_join:
            spill_root = tmp_path / "managed-sql-spill"
            spill_root.mkdir(mode=0o700)
            monkeypatch.setenv("ANTFLY_SQL_SPILL_DIR", str(spill_root.resolve()))
        scenario = callspec.id if callspec is not None else None
        if strict_pq:
            cluster_type = _strict_tls_enrollment_cluster(tmp_path, resources)
        elif cold_worker:
            cluster_type = _enrollment_cluster_with_restore_gate(resources)
        elif rotation:
            cluster_type = _enrollment_cluster_with_rotation_gate(resources)
        elif scenario in ("document", "document-quepaxa", "document-quepaxa-host"):
            cluster_type = _document_confirmation_cluster(resources)
        elif scenario in (
            "relational",
            "relational-quepaxa",
            "relational-quepaxa-host",
            "relational-handoff-raft",
            "relational-handoff-quepaxa",
        ):
            cluster_type = _delayed_duplicate_cluster(resources)
        else:
            cluster_type = ManagedEnrollmentCluster
        cluster = cluster_type(
            str(binary),
            root_parent=tmp_path,
            **getattr(request, "param", {}),
            data_health=bool(callspec and callspec.params.get("checkpoint_compaction")),
            previous_metadata_package=previous_package,
            previous_data_package=previous_package if mixed_relational else None,
            native_backup=native_backup,
            pgwire_retained_bytes=(
                16 * 1024 * 1024
                if request.node.name == "test_clustered_managed_relational_range_reads"
                and os.environ.get("ANTFLY_MANAGED_RANGE_LOAD_ROWS", "0") != "0"
                else None
            ),
        )
        try:
            if native_backup:
                cluster.manifest_authority = authority
                # Only the server processes should inherit signer configuration.
                monkeypatch.delenv("ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG")
            if mounted:
                device = tmp_path.stat().st_dev
                assert cluster.root.stat().st_dev == device
                assert all(
                    path.stat().st_dev == device for path in cluster.data_volumes
                )
                assert cluster.primary_keyrings.stat().st_dev == device
                if strict_pq or rotation:
                    assert cluster.snapshot_keyrings.stat().st_dev == device
                if wide_join:
                    assert spill_root.stat().st_dev == tmp_path.stat().st_dev
                record_volume_evidence(request)
            yield cluster
        finally:
            report = getattr(request.node, "rep_call", None)
            cluster.stop(test_failed=bool(report and report.failed))


@pytest.mark.parametrize(
    "managed_enrollment_cluster",
    [pytest.param({"backend": "raft"}, id="raft"), _quepaxa_backend()],
    indirect=True,
)
def test_native_point_write_after_leader_replacement(managed_enrollment_cluster):
    """Exercise the packaged API/data callback boundary with a stale leader hint."""
    cluster = managed_enrollment_cluster
    policy = secrets.token_hex(16)
    _write_keyring(cluster.primary_keyrings / f"{policy}.json")
    name = "encrypted_leader_replacement"
    path = f"/databases/default/namespaces/public/tables/{name}"
    auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)

    last_pending = None

    def create():
        nonlocal last_pending
        response = requests.post(
            cluster.data_api_urls[0] + path,
            auth=auth,
            json={"storage": {"primary_key_policy_id": policy}, "num_shards": 1},
            timeout=22,
        )
        if response.status_code == 503:
            last_pending = response.text
            return None
        assert response.status_code == 201, response.text
        return response.json()

    assert wait_until(create, timeout_s=90), (last_pending, cluster.debug_logs())
    lookup = {"table": name, "key_hex": b"row".hex()}
    route = wait_until(
        lambda: cluster.catalog_read({"native_primary_point_route": lookup}),
        timeout_s=30,
    )
    assert route is not None, cluster.debug_logs()
    hint = route["mounted"]["leader_id"]
    index = int(hint) - 4
    assert 0 <= index < len(cluster.data_procs)
    base = cluster.data_api_urls[(index + 1) % len(cluster.data_procs)] + path

    def write(value):
        response = requests.post(
            base + "/batch", auth=auth, json={"inserts": {"row": value}}, timeout=12
        )
        assert response.status_code == 201, (response.text, cluster.debug_logs())

    def read():
        response = requests.get(base + "/documents/row", auth=auth, timeout=5)
        if response.status_code in (404, 503, 504):
            return None
        assert response.status_code == 200, response.text
        return response.json()

    initial = {"value": secrets.token_hex(16)}
    write(initial)
    assert wait_until(read, timeout_s=30) == initial
    # Force election without the certified leader. Rejoin it as a follower
    # so a misclassified NotLeader cannot be masked by connection refusal.
    cluster.data_procs[index].kill()
    cluster.data_procs[index].wait(timeout=10)
    try:
        assert wait_until(read, timeout_s=45) == initial, cluster.debug_logs()
    finally:
        cluster.restart_crashed_node(metadata=False, index=index)

    owner = next(
        item for item in route["endpoints"] if item["target"]["node_id"] == hint
    )
    expected = {
        k: route[k]
        for k in ("publication", "authority", "group_id", "range_id", "plan")
    }
    point = owner["api_url"].rstrip("/") + "/internal/v1/native-primary/"

    # Wait for the owner to qualify reads as a follower before issuing a
    # single direct mutation. An ambiguous outcome must never be replayed.
    def follower_ready():
        response = requests.post(
            point + "point-read-v1",
            headers=internal_service_headers(),
            json={"lookup": lookup, "expected": expected},
            timeout=5,
        )
        if response.status_code == 503:
            return response.text == "NotLeader"
        assert response.status_code == 200, response.text
        return False

    assert wait_until(follower_ready, timeout_s=45), cluster.debug_logs()
    refused = requests.post(
        point + "point-write-v1",
        headers=internal_service_headers(),
        json={
            "lookup": lookup,
            "expected": expected,
            "writes": [{"key": "row", "json": '{"unexpected":true}'}],
        },
        timeout=5,
    )
    assert refused.status_code == 503, refused.text
    assert refused.text == "NotLeader"
    assert refused.headers["X-Antfly-Raft-Mutation-Outcome"] == "not-proposed-v1"
    assert read() == initial
    successor = {"value": secrets.token_hex(16)}
    write(successor)
    cluster.cold_restart_data_voters()
    assert wait_until(read, timeout_s=45) == successor, cluster.debug_logs()

    # The same catalog must finish an interrupted drain after the data
    # leader has changed and the original mount hint has gone stale.
    publication = wait_until(
        lambda: cluster.catalog_read({"native_primary_drop_target": name}), timeout_s=30
    )
    assert publication == route["publication"], cluster.debug_logs()
    old_dirs = [
        cluster.data_volumes[i]
        / f"data-{node}-replicas"
        / f"group-{route['group_id']}"
        / f"node-{node}"
        for i, node in enumerate(cluster.data_node_ids)
    ]
    with requests.Session() as session:
        session.auth = auth
        _drop_with_missing_data_voter(
            cluster, session, cluster.data_api_urls[0] + path, old_dirs
        )
    recreated = wait_until(create, timeout_s=90)
    assert recreated and int(recreated["table_id"]) != int(publication["table_id"]), (
        cluster.debug_logs()
    )
    assert (
        requests.get(base + "/documents/row", auth=auth, timeout=5).status_code == 404
    )
    replacement = {"value": secrets.token_hex(16)}
    write(replacement)
    assert (
        wait_until(
            lambda: cluster.catalog_read({"drop_native_primary_table": publication}),
            timeout_s=30,
        )
        == publication
    )
    assert wait_until(read, timeout_s=30) == replacement, cluster.debug_logs()


def _drop_with_missing_data_voter(cluster, session, table, old_dirs):
    # A live majority can fence the Raft log, but DELETE must still
    # wait for the outstanding voter's durable apply and store drain.
    offline = 2
    cluster.data_procs[offline].kill()
    cluster.data_procs[offline].wait(timeout=10)
    try:
        pending = session.delete(table, timeout=22)
        assert pending.status_code == 409, pending.text
        assert pending.headers["X-Antfly-Raft-Mutation-Outcome"] == "unknown-v1"
        assert all(path.is_dir() for path in old_dirs)
    finally:
        cluster.restart_crashed_node(metadata=False, index=offline)

    def drop():
        response = session.delete(table, timeout=22)
        if response.status_code in (409, 503):
            return None
        assert response.status_code == 204, response.text
        return True

    assert wait_until(drop, timeout_s=90), cluster.debug_logs()


def _sdk_endpoint(cluster):
    voter = cluster.wait_for_metadata_work_owner()
    # SDKs send Basic auth separately. Fetch rejects URLs with userinfo.
    endpoint = urlsplit(cluster.metadata_public_urls[voter])
    base_url = endpoint._replace(netloc=endpoint.netloc.rsplit("@", 1)[-1]).geturl()
    env = os.environ.copy()
    for var in ("ANTFLY_TOKEN", "ANTFLY_TLS_CA_FILE"):
        env.pop(var, None)
    env.update(
        ANTFLY_URL=base_url.removesuffix("/db/v1"),
        ANTFLY_USERNAME="admin",
        ANTFLY_PASSWORD=AUTH_BOOTSTRAP_PASSWORD,
    )
    return base_url, env


def _sdk_probes(packages):
    root = Path(__file__).resolve().parents[3]
    python = """
import json, sys
from antfly import AntflyClient, BackupRequest, RestoreRequest
p = json.load(sys.stdin)
with AntflyClient(base_url=p["url"], username="admin", password=p["password"]) as client:
    if "backup" in p:
        client.backup_table(p["table"], BackupRequest.from_dict(p["backup"]))
    else:
        job = client.restore_table(p["table"], RestoreRequest.from_dict(p["request"]), idempotency_key=p["key"])
        print(json.dumps(job.to_dict()))
"""
    node_body = """
const p = JSON.parse(readFileSync(0, "utf8"));
const client = new AntflyClient({baseUrl:p.url, auth:{username:"admin", password:p.password}});
if (p.backup) await client.tables.backup(p.table,p.backup);
else console.log(JSON.stringify(await client.tables.restore(p.table,p.request,{idempotencyKey:p.key})));
"""

    def esm(module):
        return [
            "node",
            "--input-type=module",
            "-e",
            f'import {{ AntflyClient }} from "{module}"; import {{ readFileSync }} from "node:fs";'
            + node_body,
        ]

    if packages:
        stage = Path(packages).resolve(strict=True)
        assert stage.parent == root / "zig/zig-out" and stage.name.startswith(
            "sdk-replay-"
        )
        cjs = 'const { AntflyClient } = require("@antfly/sdk"); const { readFileSync } = require("node:fs");'
        probes = (
            ("go-module", stage / "go", ["./restore-replay"]),
            ("python-wheel", stage / "python", ["venv/bin/python", "-I", "-c", python]),
            ("npm-esm", stage / "node", esm("@antfly/sdk")),
            (
                "npm-cjs",
                stage / "node",
                [
                    "node",
                    "--input-type=commonjs",
                    "-e",
                    "(async () => {"
                    + cjs
                    + node_body
                    + "})().catch(e => { console.error(e); process.exitCode = 1; });",
                ],
            ),
            ("rust-crate", stage / "rust", ["./restore-replay"]),
        )
    else:
        probes = (
            ("go", root / "go/pkg/sdk", ["go", "run", "./testdata/restore-replay"]),
            ("python", root / "py/packages/sdk", [".venv/bin/python", "-c", python]),
            ("typescript", root / "ts/packages/sdk", esm("./dist/index.js")),
            ("rust", root / "rs", ["target/debug/examples/restore_replay"]),
        )
    return probes


def _run_sdk_probe(probe, base_url, name, **operation):
    _, cwd, command = probe
    payload = json.dumps(
        {
            "url": base_url,
            "password": AUTH_BOOTSTRAP_PASSWORD,
            "authorization": "Basic "
            + base64.b64encode(f"admin:{AUTH_BOOTSTRAP_PASSWORD}".encode()).decode(),
            "table": name,
            **operation,
        }
    )
    result = subprocess.run(
        command,
        cwd=cwd,
        input=payload,
        text=True,
        stdout=subprocess.PIPE,
        check=True,
        timeout=120,
    )
    return result.stdout


def _cli_restore(cluster, env, name, request, key):
    result = subprocess.run(
        [
            cluster.binary,
            "--no-agent",
            "--output",
            "json",
            "restore",
            "--table",
            name,
            "--backup-id",
            request["backup_id"],
            "--connection",
            request["connection"],
            "--location",
            request["location"],
            "--destination-primary-key-policy-id",
            request["destination_primary_key_policy_id"],
            "--idempotency-key",
            key,
        ],
        env=env,
        stdout=subprocess.PIPE,
        text=True,
        timeout=30,
        check=True,
    )

    return result.stdout


def _check_sdk_restore_identity(client, observation, completed):
    for field in (
        "job_id",
        "phase",
        "backup_id",
        "idempotency_key",
        "destination_primary_key_policy_id",
        "native_manifest_sha256",
        "manifest_policy_generation",
        "manifest_repository_id",
        "manifest_mldsa_key_sha256",
        "manifest_slhdsa_key_sha256",
    ):
        assert observation[field] == completed[field], (client, field)


def _check_released_python_reader(
    cluster, packages, release, reads, client, destination, finished, value, version
):
    # 0.3.1 can read cold rows but rejects the durable result enum.
    # Never retry a failed job decode as a documents-only qualification.
    assert reads in ("jobs-and-documents", "documents")
    reader = """
import json, sys
from importlib.metadata import version
import httpx
from antfly.client_generated.client import AuthenticatedClient
from antfly.client_generated.api.data_operations import lookup_key
p = json.load(sys.stdin)
if version("antfly-sdk") != p["release"]:
    raise RuntimeError("unexpected released reader version")
try:
    with AuthenticatedClient(base_url=p["url"].removesuffix("/db/v1"),
                             token=p["authorization"], prefix="",
                             timeout=httpx.Timeout(8), httpx_args={"trust_env": False}) as sdk:
        job = None
        if p["jobs"]:
            from antfly.client_generated.api.cluster_management import get_restore_job
            job = get_restore_job.sync_detailed(p["job_id"], client=sdk)
        row = lookup_key.sync_detailed(p["table"], "account", client=sdk)
except httpx.TransportError:
    print("null")
else:
    codes = [row.status_code] + ([job.status_code] if job is not None else [])
    if 503 in codes:
        print("null")
    elif any(code != 200 for code in codes):
        raise RuntimeError(f"unexpected restore status codes {codes}")
    else:
        print(json.dumps({"job": job.parsed.to_dict() if job is not None else None, "row": row.parsed.to_dict(),
                          "version": int(row.headers["X-Antfly-Version"])}))
"""
    probe = (
        "released-python",
        Path(packages) / "released-python",
        ["venv/bin/python", "-I", "-c", reader],
    )

    def read():
        base_url, _ = _sdk_endpoint(cluster)
        return json.loads(
            _run_sdk_probe(
                probe,
                base_url,
                destination,
                release=release,
                jobs=reads == "jobs-and-documents",
                job_id=finished["job_id"],
            )
        )

    observed = wait_until(read, timeout_s=60)
    assert observed is not None, client
    if reads == "jobs-and-documents":
        _check_sdk_restore_identity(client, observed["job"], finished)
    assert observed["row"] == {"secret": value}, client
    assert observed["version"] == version, client


def _check_sdk_restore_replay(cluster, name, request, completed, record_property):
    """The source ref is gone. Only replay of the same durable admission can succeed."""
    base_url, env = _sdk_endpoint(cluster)
    key = "encrypted-document-restore"
    packages = os.environ.get("ANTFLY_RESTORE_SDK_PACKAGES")

    def check_job(client, output):
        _check_sdk_restore_identity(client, json.loads(output), completed)
        if packages:
            record_property("packaged_restore_client", client)

    check_job("zig-cli", _cli_restore(cluster, env, name, request, key))
    if not packages and os.environ.get("ANTFLY_RESTORE_SDK_REPLAY") != "1":
        return
    for probe in _sdk_probes(packages):
        check_job(
            probe[0], _run_sdk_probe(probe, base_url, name, request=request, key=key)
        )


def _restore_leases(repository):
    # A renewal syncs a temporary file next to its published lease before
    # rename. Wait only for that exact pair. Still surface extra leases,
    # unpaired files and any temporary file left behind after renewal.
    directory = repository / "leases"

    def observe():
        paths = set(directory.glob("restore-*"))
        for path in paths:
            match = re.fullmatch(r"(restore-[0-9a-f]{32})\.tmp-[0-9a-f]{16}", path.name)
            if match and directory / match[1] in paths:
                return None
        return paths

    stable = wait_until(
        observe,
        timeout_s=2,
        interval_s=0.02,
        ready_when=lambda paths: paths is not None,
    )
    assert stable is not None, sorted(path.name for path in directory.glob("restore-*"))
    return stable


def test_restore_leases_observes_renewal_and_independent_owners(tmp_path, monkeypatch):
    directory = tmp_path / "leases"
    directory.mkdir()
    assert _restore_leases(tmp_path) == set()
    lease = directory / ("restore-" + "1" * 32)
    second = directory / ("restore-" + "2" * 32)
    staging = directory / (lease.name + ".tmp-" + "3" * 16)
    staging.write_bytes(b"next")
    assert _restore_leases(tmp_path) == {staging}
    lease.write_bytes(b"prior")
    second.touch()
    monkeypatch.setattr(time, "sleep", lambda _: staging.replace(lease))
    assert _restore_leases(tmp_path) == {lease, second}
    assert lease.read_bytes() == b"next"


def _check_manifest_policy(job, policy):
    assert job["manifest_policy_generation"] == policy["generation"]
    assert job["manifest_repository_id"] == policy["repository_id"]
    for algorithm in ("mldsa", "slhdsa"):
        public_key = bytes.fromhex(policy[f"{algorithm}_public_key"])
        assert (
            job[f"manifest_{algorithm}_key_sha256"]
            == hashlib.sha256(public_key).hexdigest()
        )


def _check_retained_restore_cancellation(cluster, admitted, drained, policy, successor):
    """Rejoin each old owner to its cancellation after the name has been reused."""
    original = drained["cancellation"]
    assert original["source"] == admitted["request"]["source"]
    assert bytes(original["destination_policy_id"]).hex() == policy
    assert original["reservation"] == admitted["reservation"]
    assert original["transition_generation"] == admitted["transition_generation"]
    assert successor["reservation"] != original["reservation"]
    assert successor["transition_generation"] == original["transition_generation"] + 1
    assert drained["fenced"]["plan"] == admitted["range"]["plan"]

    # Only a complete set of voter acknowledgements permits a reclaim cut.
    # Compare the enrolled voter identities, as advertised URLs can change.
    expected = {
        endpoint["target"]["store_id"]: endpoint["target"]
        for endpoint in admitted["endpoints"]
    }
    assert set(expected) == set(cluster.data_node_ids)
    targets = [endpoint["target"] for endpoint in drained["endpoints"]]
    assert len(targets) == len(expected)
    assert {target["store_id"]: target for target in targets} == expected
    for replica_id, target in enumerate(targets, 1):
        request = {"data_group": admitted["range"]["group_id"], "target": target}
        cut = wait_until(
            lambda request=request: cluster.catalog_read(
                {"native_primary_canceled_restore_reclaim_cut": request}
            ),
            timeout_s=30,
        )
        assert cut is not None, (target["store_id"], cluster.debug_logs())
        assert cut["request"] == request
        assert cut["replica_id"] == replica_id
        assert cut["range_id"] == admitted["range"]["range_id"]
        assert cut["cancellation"] == original
        assert cut["intent"] == drained["intent"]
        assert cut["fence"] == drained["fenced"]


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_PQ_OPENSSL_LIBRARY"),
    reason="set ANTFLY_PQ_OPENSSL_LIBRARY to the OpenSSL 3.5+ libcrypto path",
)
@pytest.mark.parametrize(
    "managed_enrollment_cluster,cold_worker",
    [
        pytest.param({"backend": "raft"}, False, id="signed"),
        pytest.param({"backend": "raft"}, True, id="signed-cold-worker"),
        _quepaxa_backend(False, test_id="signed-quepaxa"),
        _quepaxa_backend(True, test_id="signed-cold-worker-quepaxa"),
    ],
    indirect=["managed_enrollment_cluster"],
)
def test_native_encrypted_document_lifecycle(
    managed_enrollment_cluster, cold_worker, record_property
):
    cluster = managed_enrollment_cluster
    policy = secrets.token_hex(16)
    _write_keyring(cluster.primary_keyrings / f"{policy}.json")
    name = "native_encrypted_documents"
    table = (
        cluster.data_api_urls[0] + f"/databases/default/namespaces/public/tables/{name}"
    )
    document = table + "/documents/account"
    definition = {"storage": {"primary_key_policy_id": policy}, "num_shards": 1}

    with requests.Session() as session:
        session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
        last_read = None
        last_version = None

        def create():
            response = session.post(table, json=definition, timeout=22)
            if response.status_code == 503:
                return None
            assert response.status_code == 201, response.text
            return response.json()

        def read():
            nonlocal last_read, last_version
            response = session.get(document, timeout=5)
            last_read = response.status_code
            if response.status_code in (404, 503):
                return None
            assert response.status_code == 200
            last_version = int(response.headers["X-Antfly-Version"])
            return response.json()

        def write(marker):
            row = {"secret": marker}
            response = session.post(
                table + "/batch", json={"inserts": {"account": row}}, timeout=12
            )
            assert response.status_code == 201, (response.text, cluster.debug_logs())
            assert wait_until(read, timeout_s=30) == row, cluster.debug_logs()

        def replica_dirs(group):
            return [
                cluster.data_volumes[index]
                / f"data-{node}-replicas"
                / f"group-{group}"
                / f"node-{node}"
                for index, node in enumerate((4, 5, 6))
            ]

        original = wait_until(create, timeout_s=90)
        assert original is not None, cluster.debug_logs()
        original_publication = wait_until(
            lambda: cluster.catalog_read({"native_primary_drop_target": name}),
            timeout_s=30,
        )
        assert original_publication is not None, cluster.debug_logs()
        assert int(original_publication["table_id"]) == int(original["table_id"])
        (old_group,) = original["shards"]
        old_dirs = replica_dirs(old_group)
        assert all((path / "native-primary").is_dir() for path in old_dirs)
        private_value = secrets.token_hex(32)
        write(private_value)
        source_version = last_version
        assert source_version is not None and source_version > 0

        def check_source_version(phase):
            def probe():
                try:
                    row = read()
                except (requests.ConnectionError, requests.Timeout):
                    return False
                if row is None:
                    return False
                if row != {"secret": private_value}:
                    pytest.fail(f"original document changed {phase}")
                return True

            assert wait_until(probe, timeout_s=40), (phase, last_read)
            assert last_version == source_version, phase

        repository = cluster.root / "native-backups"
        repository.mkdir()
        metadata_table = cluster.metadata_public_urls[
            cluster.wait_for_metadata_work_owner()
        ] + (f"/databases/default/namespaces/public/tables/{name}")
        # An authenticated public handler must own this route on each
        # catalog. Check before sending any backup destination or key IDs.
        anonymous = urlsplit(metadata_table + "/backup")
        denial = requests.post(
            anonymous._replace(netloc=anonymous.netloc.rsplit("@", 1)[-1]).geturl(),
            json={},
            timeout=5,
        )
        assert denial.status_code == 401, denial.text
        packages = os.environ.get("ANTFLY_RESTORE_SDK_PACKAGES")
        writers = {}
        if packages:
            writers["sdk-zig-cli"] = "zig-cli"
            for probe in _sdk_probes(packages):
                writers["sdk-" + probe[0]] = probe

        def submit(backup_id, writer):
            body = {
                "backup_id": backup_id,
                "location": repository.as_uri(),
                "connection": BACKUP_CONNECTION,
            }
            if writer is None:
                endpoint = (
                    table
                    if backup_id == "data"
                    else cluster.metadata_public_urls[
                        cluster.wait_for_metadata_work_owner()
                    ]
                    + f"/databases/default/namespaces/public/tables/{name}"
                )
                response = session.post(endpoint + "/backup", json=body, timeout=45)
                assert response.status_code == 201, (
                    backup_id,
                    response.status_code,
                    response.text,
                    cluster.debug_logs(),
                )
            else:
                base_url, env = _sdk_endpoint(cluster)
                if writer == "zig-cli":
                    subprocess.run(
                        [
                            cluster.binary,
                            "--no-agent",
                            "--output",
                            "json",
                            "backup",
                            "--table",
                            name,
                            "--backup-id",
                            backup_id,
                            "--connection",
                            BACKUP_CONNECTION,
                            "--location",
                            repository.as_uri(),
                            "--format",
                            "portable",
                        ],
                        env=env,
                        check=True,
                        timeout=45,
                    )
                else:
                    _run_sdk_probe(
                        writer, base_url, name, backup={**body, "format": "portable"}
                    )

        def publish(authority, backup_id, writer=None):
            check_source_version(f"before backup {backup_id}")
            ref, manifest = authority.publish(
                cluster.binary, repository, backup_id, lambda name: submit(name, writer)
            )
            check_source_version(f"after backup {backup_id}")
            catalog_key = (
                cluster.backup_shard_keyring
                if backup_id == "data"
                else cluster.backup_catalog_keyring
            )
            assert (
                manifest["compatibility"]["storage_engine"]
                == "native-encrypted-portable"
            )
            assert sorted(obj["role"] for obj in manifest["objects"]) == [
                "catalog",
                "encrypted_shard",
            ]
            for artifact in manifest["objects"]:
                assert artifact["role"] in ("catalog", "encrypted_shard")
                keyring = (
                    catalog_key
                    if artifact["role"] == "catalog"
                    else cluster.backup_shard_keyring
                )
                blob = repository / "blobs" / "sha256" / artifact["content_sha256"]
                verified = subprocess.run(
                    [
                        cluster.binary,
                        "backup",
                        "verify",
                        "--input",
                        str(blob),
                        "--keyring",
                        str(keyring),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                assert verified.returncode == 0, (verified.stdout, verified.stderr)
            return ref["manifest_sha256"]

        initial = cluster.manifest_authority
        publish(initial, "data")
        # In package qualification the Go client submits the archive whose
        # admission is replayed by every installed SDK after the ref is gone.
        published_digest = publish(initial, "metadata", writers.get("sdk-go-module"))
        assert_no_cleartext(repository, [private_value.encode()])
        assert wait_until(
            lambda: not any(cluster.root.rglob(".native-backup-*")),
            timeout_s=5,
        ), cluster.debug_logs()

        restore_name = name + "_restored"
        restore_policy = secrets.token_hex(16)
        _write_keyring(cluster.primary_keyrings / f"{restore_policy}.json")
        data_ref = json.loads((repository / "refs" / "data").read_bytes())
        source = {
            "table_id": int(original["table_id"]),
            "manifest_sha256": list(bytes.fromhex(data_ref["manifest_sha256"])),
        }
        source_route = wait_until(
            lambda: cluster.catalog_read(
                {
                    "native_primary_point_route": {
                        "table": name,
                        "key_hex": "account".encode().hex(),
                    }
                }
            ),
            timeout_s=30,
        )
        assert source_route is not None, cluster.debug_logs()
        source_row = session.get(document, timeout=8)
        source_row.raise_for_status()
        assert int(source_row.headers["X-Antfly-Version"]) == source_version
        archive_manifest = json.loads(
            (repository / "manifests" / data_ref["manifest_sha256"]).read_bytes()
        )
        archive_shard = next(
            artifact
            for artifact in archive_manifest["objects"]
            if artifact["role"] == "encrypted_shard"
        )
        replay_json = json.dumps({"secret": private_value})
        source_leaf = hashlib.sha256(b"antfly/native-restore-row/v1")
        for field in (b"account", replay_json.encode()):
            source_leaf.update(struct.pack(">Q", len(field)))
            source_leaf.update(field)
        source_leaf.update(struct.pack(">Q", source_version) + bytes(17))
        source_digest = hashlib.sha256(
            b"antfly/native-restore-range-rows/v1" + bytes(32) + source_leaf.digest()
        ).digest()
        archive_claim = {
            "source_group_id": source_route["group_id"],
            "source_range_id": source_route["range_id"],
            "ciphertext_sha256": list(bytes.fromhex(archive_shard["content_sha256"])),
            "row_count": 1,
            "version_floor": source_version,
            "logical_digest": list(source_digest),
        }
        archive_page = {
            **archive_claim,
            "start": {"object": 0, "row": 0},
            "next": {"object": 1, "row": 0},
        }

        def prepare_restore():
            status = cluster.catalog_read(
                {
                    "prepare_native_primary_create": {
                        "name": restore_name,
                        "definition": {
                            "storage": {"primary_key_policy_id": restore_policy},
                            "num_shards": 1,
                        },
                        "protect_public_name": True,
                        "restore_source": source,
                    }
                }
            )
            if status is None or status["pending_groups"] or status["plan"] is None:
                return None
            return status

        restored = wait_until(prepare_restore, timeout_s=60)
        assert restored is not None, cluster.debug_logs()
        target_id = restored["table_id"]
        assert int(target_id) != int(original["table_id"])
        lookup = {"table_id": target_id, "ordinal": 0, "source": source}

        def mounted_restore_route():
            cluster.catalog_read({"prepare_native_primary_mounts": target_id})
            return cluster.catalog_read({"native_primary_restore_route": lookup})

        route = wait_until(mounted_restore_route, timeout_s=60)
        assert route is not None, cluster.debug_logs()
        assert len(route["endpoints"]) == 3
        assert all(owner["api_url"] for owner in route["endpoints"])

        def restore_binding(route, *, stale=False):
            return {
                "request": route["request"],
                "authority": route["authority"],
                "reservation": route["reservation"],
                "transition_generation": route["transition_generation"],
                "group_id": route["range"]["group_id"],
                "range_id": int(route["range"]["range_id"]) + int(stale),
                "plan": route["range"]["plan"],
            }

        def send_replay(
            route,
            *,
            grant=True,
            stale=False,
            changed=False,
            recover=False,
            complete=False,
        ):
            body = json.dumps(
                {
                    "expected": restore_binding(route, stale=stale),
                    "archive": (
                        {
                            **archive_page,
                            "start": archive_page["next"],
                            "complete": True,
                        }
                        if complete
                        else archive_page
                    ),
                    "rows": []
                    if complete
                    else [
                        {
                            "key": "account",
                            "json": json.dumps({"secret": "changed"})
                            if changed
                            else replay_json,
                            "version": source_version,
                        }
                    ],
                }
            ).encode()
            leader = route["mounted"]["leader_id"]
            owners = sorted(
                route["endpoints"], key=lambda item: item["target"]["node_id"] != leader
            )
            headers = _setting_admin_headers(body)
            if not grant:
                del headers["x-antfly-setting-grant"]
            for owner in owners:
                response = requests.post(
                    owner["api_url"].rstrip("/")
                    + "/internal/v1/native-primary/restore-replay-v1",
                    data=body,
                    headers=headers,
                    timeout=12,
                )
                if (
                    not recover
                    or response.status_code != 503
                    or response.headers.get("X-Antfly-Raft-Mutation-Outcome")
                    != "not-proposed-v1"
                ):
                    return response
            return None

        assert send_replay(route, grant=False).status_code == 403
        stale = send_replay(route, stale=True)
        assert stale.status_code == 409, stale.text
        assert stale.headers["X-Antfly-Raft-Mutation-Outcome"] == "not-proposed-v1"

        def replay_once(*, recover=False, complete=False):
            current = cluster.catalog_read({"native_primary_restore_route": lookup})
            if current is None:
                return None
            response = send_replay(current, recover=recover, complete=complete)
            if response is None:
                return None
            outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
            if response.status_code == 503 and outcome == "not-proposed-v1":
                return None
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            assert outcome == "committed-v1"
            receipt = response.json()
            if not recover:
                assert receipt["term"] >= current["mounted"]["term"]
                assert receipt["index"] > current["mounted"]["index"]
            return receipt

        def replay_checkpoint():
            current = cluster.catalog_read({"native_primary_restore_route": lookup})
            if current is None:
                return None
            body = json.dumps(
                {"expected": restore_binding(current), "archive": archive_claim}
            ).encode()
            leader = current["mounted"]["leader_id"]
            owners = sorted(
                current["endpoints"],
                key=lambda item: item["target"]["node_id"] != leader,
            )
            for owner in owners:
                try:
                    response = requests.post(
                        owner["api_url"].rstrip("/")
                        + "/internal/v1/native-primary/restore-progress-v1",
                        data=body,
                        headers=_setting_admin_headers(body),
                        timeout=12,
                    )
                except (requests.ConnectionError, requests.Timeout):
                    continue
                if response.status_code == 503:
                    continue
                assert response.status_code == 200, (
                    response.text,
                    cluster.debug_logs(),
                )
                return response.json()
            return None

        initial_checkpoint = wait_until(replay_checkpoint, timeout_s=40)
        assert initial_checkpoint is not None, cluster.debug_logs()
        assert initial_checkpoint["rows"] == 0
        assert initial_checkpoint["next"] == archive_page["start"]
        assert initial_checkpoint.get("last") is None
        assert initial_checkpoint.get("completion") is None

        replay_receipt = wait_until(replay_once, timeout_s=40)
        assert replay_receipt is not None, cluster.debug_logs()
        assert wait_until(replay_once, timeout_s=40) == replay_receipt
        changed = send_replay(route, changed=True)
        assert changed.status_code == 409, changed.text
        assert changed.headers["X-Antfly-Raft-Mutation-Outcome"] == "not-proposed-v1"
        restore_url = table.removesuffix(name) + restore_name
        response = session.get(restore_url + "/documents/account", timeout=8)
        assert response.status_code == 404, response.text
        for path in replica_dirs(route["range"]["group_id"]):
            assert path.is_dir(), path
            assert_no_cleartext(path, [private_value.encode()])

        restore_group = int(route["range"]["group_id"])
        legacy_writer = wait_until(
            lambda: cluster.catalog_read({"native_primary_writer_cut": restore_group}),
            timeout_s=30,
        )
        assert legacy_writer is not None, cluster.debug_logs()
        assert "restore_plan_digest" not in legacy_writer
        assert legacy_writer["admitted_plan"] == route["range"]["plan"]
        scoped_writer = wait_until(
            lambda: cluster.catalog_read(
                {"native_primary_writer_resume_cut": restore_group}
            ),
            timeout_s=30,
        )
        assert scoped_writer is not None, cluster.debug_logs()
        expected_resume_plan = hashlib.sha256(
            b"antfly/native-restore-range-plan/v1"
            + bytes(route["reservation"])
            + bytes(route["range"]["plan"])
        ).digest()
        assert bytes(scoped_writer["restore_plan_digest"]) == expected_resume_plan
        for field in (
            "authority",
            "epoch",
            "table",
            "range",
            "placements",
            "admitted_plan",
        ):
            assert scoped_writer[field] == legacy_writer[field]

        cluster.cold_restart_data_voters()
        check_source_version("after data voter restart")

        def durable_after_restart(owner):
            target = owner["target"]
            try:
                proof = requests.post(
                    owner["api_url"].rstrip("/")
                    + "/internal/v1/native-primary/mount-proof-v1",
                    json={
                        "placement": {
                            "data_group": route["range"]["group_id"],
                            "node_id": target["node_id"],
                            "store_id": target["store_id"],
                            "plan": route["range"]["plan"],
                        },
                        "nonce": list(secrets.token_bytes(32)),
                    },
                    headers=internal_service_headers(),
                    timeout=5,
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if proof.status_code == 503:
                return None
            assert proof.status_code == 200, (proof.text, cluster.debug_logs())
            position = proof.json()["position"]
            if (
                position["index"] >= replay_receipt["index"]
                and position["term"] > replay_receipt["term"]
            ):
                return position
            return None

        for owner in route["endpoints"]:
            assert wait_until(lambda: durable_after_restart(owner), timeout_s=40), (
                owner["target"],
                replay_receipt,
                cluster.debug_logs(),
            )

        recovered_checkpoint = wait_until(replay_checkpoint, timeout_s=40)
        assert recovered_checkpoint is not None, cluster.debug_logs()
        assert recovered_checkpoint["rows"] == 1
        assert recovered_checkpoint["next"] == archive_page["next"]
        assert recovered_checkpoint["last"] == replay_receipt
        assert recovered_checkpoint.get("completion") is None
        assert wait_until(lambda: replay_once(recover=True), timeout_s=40) == (
            replay_receipt
        ), cluster.debug_logs()
        completion = wait_until(
            lambda: replay_once(recover=True, complete=True), timeout_s=40
        )
        assert completion is not None, cluster.debug_logs()
        assert completion["index"] > replay_receipt["index"]
        assert (
            wait_until(lambda: replay_once(recover=True, complete=True), timeout_s=40)
            == completion
        ), cluster.debug_logs()
        completed_checkpoint = wait_until(replay_checkpoint, timeout_s=40)
        assert completed_checkpoint is not None, cluster.debug_logs()
        assert completed_checkpoint["completion"] == completion
        assert completed_checkpoint["next"] == archive_page["next"]
        assert completed_checkpoint.get("last") is None

        def signed_completion(owner, *, grant=True):
            target = owner["target"]
            body = json.dumps(
                {
                    "expected": restore_binding(route),
                    "archive": {
                        **archive_page,
                        "start": archive_page["next"],
                        "complete": True,
                    },
                    "node_id": target["node_id"],
                    "store_id": target["store_id"],
                }
            ).encode()
            headers = _setting_admin_headers(body)
            if not grant:
                del headers["x-antfly-setting-grant"]
            try:
                response = requests.post(
                    owner["api_url"].rstrip("/")
                    + "/internal/v1/native-primary/restore-completion-v1",
                    data=body,
                    headers=headers,
                    timeout=12,
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            if not grant:
                assert response.status_code == 403, response.text
                return True
            if response.status_code == 503:
                return None
            assert response.status_code == 200, (response.text, cluster.debug_logs())
            return response.json()

        assert signed_completion(route["endpoints"][0], grant=False)
        common_binding = None
        proofs = {}
        for owner in route["endpoints"]:
            receipt = wait_until(lambda: signed_completion(owner), timeout_s=40)
            assert receipt is not None, (owner["target"], cluster.debug_logs())
            binding = receipt["binding"]
            assert binding["term"] == completion["term"]
            assert binding["index"] == completion["index"]
            assert binding["logical_digest"] == archive_page["logical_digest"]
            assert binding["shard_sha256"] == archive_page["ciphertext_sha256"]
            assert binding["rows"] == archive_page["row_count"]
            assert binding["version_floor"] == archive_page["version_floor"]
            if common_binding is None:
                common_binding = binding
            assert common_binding == binding
            proof = receipt["proof"]
            assert proof["node_id"] == owner["target"]["node_id"]
            assert proof["mldsa87"]
            assert proof["ed25519"]
            proofs[proof["node_id"]] = proof
        assert len(proofs) == len(route["endpoints"])
        confirmation = {
            "confirm_native_restore_range": {
                "expected": restore_binding(route),
                "archive": archive_claim,
                "binding": common_binding,
                "receipts": list(proofs.values()),
            }
        }
        assert wait_until(
            lambda: cluster.catalog_read(confirmation) is not None, timeout_s=40
        ), cluster.debug_logs()
        assert wait_until(
            lambda: cluster.catalog_read(confirmation) is not None, timeout_s=40
        ), cluster.debug_logs()
        response = session.get(restore_url + "/documents/account", timeout=8)
        assert response.status_code == 404, response.text
        publish_restore = {
            "publish_native_restore_table": {
                "table_id": route["request"]["table_id"],
                "source": route["request"]["source"],
            }
        }
        restored_publication = wait_until(
            lambda: cluster.catalog_read(publish_restore), timeout_s=45
        )
        assert restored_publication is not None, cluster.debug_logs()
        assert (
            wait_until(lambda: cluster.catalog_read(publish_restore), timeout_s=40)
            == restored_publication
        ), cluster.debug_logs()
        assert cluster.catalog_read({"native_primary_restore_route": lookup}) is None

        def read_restored():
            response = session.get(restore_url + "/documents/account", timeout=8)
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            assert int(response.headers["X-Antfly-Version"]) == source_version
            return response.json()

        assert wait_until(read_restored, timeout_s=40) == {"secret": private_value}, (
            cluster.debug_logs()
        )

        public_restore_name = name + "_job_restored"
        public_policy = secrets.token_hex(16)
        public_keyring = cluster.primary_keyrings / f"{public_policy}.json"
        staged_keyring = public_keyring.with_suffix(".staged")
        _write_keyring(staged_keyring)
        public_request = {
            "backup_id": "metadata",
            "location": repository.as_uri(),
            "connection": BACKUP_CONNECTION,
            "destination_primary_key_policy_id": public_policy,
        }

        last_admission = None
        admission_trace = []

        def restore_leases():
            return _restore_leases(repository)

        def lease_diagnostics():
            return (
                admission_trace[-10:],
                [
                    line
                    for log in cluster.metadata_log_paths
                    for line in log.read_text(errors="replace").splitlines()
                    if "restore persistence" in line or "lease release" in line
                ][-12:],
            )

        def admit_public_restore(
            table_name=public_restore_name,
            restore_request=public_request,
            idempotency_key="encrypted-document-restore",
            *,
            expected_status=202,
            expected_error=None,
        ):
            nonlocal last_admission
            voter = cluster.metadata_work_owner_once()
            if voter is None:
                return None
            base_url = cluster.metadata_public_urls[voter]
            response = session.post(
                base_url
                + f"/databases/default/namespaces/public/tables/{table_name}/restore",
                json=restore_request,
                headers={"Idempotency-Key": idempotency_key},
                timeout=18,
            )
            last_admission = (response.status_code, response.text[:200])
            admission_trace.append(
                (
                    table_name,
                    voter,
                    response.status_code,
                    response.text[:130] if response.status_code >= 400 else "",
                    sorted(path.name for path in restore_leases()),
                )
            )
            if response.status_code == 503 and (
                expected_status != 503
                or (expected_error is not None and expected_error not in response.text)
            ):
                return None
            assert response.status_code == expected_status, (
                response.text,
                cluster.debug_logs(),
            )
            return response.json()

        backup_ref = repository / "refs" / "metadata"
        source_digest = json.loads(backup_ref.read_bytes())["manifest_sha256"]
        assert source_digest == published_digest
        refused = wait_until(
            lambda: admit_public_restore(
                expected_status=503,
                expected_error="native restores require a configured backup manifest verifier",
            ),
            timeout_s=35,
        )
        assert refused is not None, (last_admission, cluster.debug_logs())
        assert "job_id" not in refused and not restore_leases(), lease_diagnostics()

        # Pin the verifier independently of publication. The cold worker will
        # need this exact public key pair even after the active pair changes.
        library = initial.library
        pinned_policy = json.loads(initial.policy.read_text())
        active = initial
        if cold_worker:
            active = ManifestAuthority(
                initial.root.parent / "generation-2",
                initial.ports,
                generation=initial.generation + 1,
                repository_id=initial.repository_id,
            )
            cluster.process_env["ANTFLY_NATIVE_BACKUP_MANIFEST_SIGNER_CONFIG"] = str(
                active.config
            )
        cluster.configure_manifest_verifier(initial.policy, library)
        cluster.cold_restart_metadata_voters()

        # A new policy signs a new publication. Never attach a signature to a
        # previously published ref when exercising key rotation.
        fresh_backup = "metadata"
        fresh_digest = source_digest
        if cold_worker:
            fresh_backup = "metadata-next"
            fresh_digest = publish(active, fresh_backup)
            assert fresh_digest != source_digest
        for backup_id, writer in writers.items():
            publish(active, backup_id, writer)
            record_property(
                "packaged_backup_client",
                writer if writer == "zig-cli" else writer[0],
            )
        assert_no_cleartext(repository, [private_value.encode()])
        active_policy = json.loads(active.policy.read_text())
        if cold_worker:
            signatures = (
                repository
                / "attestations"
                / "v1"
                / f"{initial.generation:x}"
                / source_digest
            )
            original_set = signatures.read_bytes()
            # The v1 set ends with fixed-width, concatenated ML-DSA-87 and
            # SLH-DSA-SHA2-256s signatures. Touch one signature at a time.
            slhdsa_size = 29_792
            assert len(original_set) > slhdsa_size + 4_627
            try:
                for family, changed_byte, request_key in (
                    ("ML-DSA-87", -slhdsa_size - 1, "corrupt-restore-mldsa"),
                    ("SLH-DSA-SHA2-256s", -1, "corrupt-restore-slhdsa"),
                ):
                    corrupted_set = bytearray(original_set)
                    corrupted_set[changed_byte] ^= 1
                    signatures.write_bytes(corrupted_set)
                    refused = wait_until(
                        lambda: admit_public_restore(
                            idempotency_key=request_key, expected_status=400
                        ),
                        timeout_s=40,
                    )
                    assert refused is not None, (
                        family,
                        last_admission,
                        cluster.debug_logs(),
                    )
                    assert "verification" in json.dumps(refused), family
                    assert not list((repository / "leases").glob("restore-*")), family

                signatures.unlink()
                refused = wait_until(
                    lambda: admit_public_restore(
                        idempotency_key="unsigned-restore", expected_status=400
                    ),
                    timeout_s=40,
                )
                assert refused is not None, (last_admission, cluster.debug_logs())
                assert "verification" in json.dumps(refused)
                assert not list((repository / "leases").glob("restore-*"))
            finally:
                signatures.write_bytes(original_set)

        accepted_job = wait_until(admit_public_restore, timeout_s=65)
        assert accepted_job is not None, cluster.debug_logs()
        _check_manifest_policy(accepted_job, pinned_policy)
        active_leases = restore_leases()
        assert len(active_leases) == 1, lease_diagnostics()
        (lease_path,) = active_leases
        original_lease = lease_path.read_bytes()
        assert json.loads(original_lease)["manifest_sha256"] == source_digest
        displaced_ref = repository / "stored-metadata-ref"

        def request_restore_job(job_id, *, cancel=False):
            voter = cluster.metadata_work_owner_once()
            if voter is None:
                return None
            response = session.request(
                "DELETE" if cancel else "GET",
                cluster.metadata_public_urls[voter] + f"/restore/jobs/{job_id}",
                timeout=8,
            )
            if response.status_code in (404, 503):
                return None
            response.raise_for_status()
            return response.json()

        def observe_public_restore():
            job = request_restore_job(accepted_job["job_id"])
            if job is None:
                return None
            assert job["phase"] not in ("failed", "cancelled"), (
                job,
                cluster.debug_logs(),
            )
            return job if job["phase"] == "succeeded" else None

        # Keep the destination key unavailable through admission so the job
        # cannot finish before its source loses the mutable repository ref.
        backup_ref.rename(displaced_ref)
        try:
            if cold_worker:
                before_restart = wait_until(
                    lambda: request_restore_job(accepted_job["job_id"]), timeout_s=20
                )
                assert before_restart is not None, cluster.debug_logs()
                _check_manifest_policy(before_restart, pinned_policy)
                cluster.configure_manifest_verifier(None, None)
                cluster.cold_restart_metadata_voters()
            staged_keyring.rename(public_keyring)
            if cold_worker:

                def assert_blocked_after_restart(previous_attempt):
                    def blocked_attempt():
                        job = request_restore_job(accepted_job["job_id"])
                        if job is None:
                            return None
                        assert job["phase"] in ("queued", "running"), (
                            job,
                            cluster.debug_logs(),
                        )
                        assert job["published_table_count"] == 0
                        _check_manifest_policy(job, pinned_policy)
                        if (
                            job["phase"] == "running"
                            and job["attempt_id"] > previous_attempt
                        ):
                            return job
                        return None

                    blocked = wait_until(blocked_attempt, timeout_s=40)
                    assert blocked is not None, cluster.debug_logs()
                    hidden_document = (
                        table.removesuffix(name)
                        + public_restore_name
                        + "/documents/account"
                    )
                    response = session.get(hidden_document, timeout=10)
                    assert response.status_code == 404, response.text
                    assert blocked_attempt() is not None, cluster.debug_logs()
                    return blocked["attempt_id"]

                missing_policy_attempt = assert_blocked_after_restart(
                    before_restart["attempt_id"]
                )
                downgrade_name = name + "_missing_verifier"
                retained_leases = restore_leases()
                refused = wait_until(
                    lambda: admit_public_restore(
                        downgrade_name,
                        {**public_request, "backup_id": "data"},
                        "signed-after-verifier-loss",
                        expected_status=503,
                        expected_error="native restores require a configured backup manifest verifier",
                    ),
                    timeout_s=35,
                )
                assert refused is not None, (last_admission, cluster.debug_logs())
                assert "job_id" not in refused
                assert restore_leases() == retained_leases, lease_diagnostics()
                cluster.configure_manifest_verifier(active.policy, library)
                cluster.cold_restart_metadata_voters()
                assert_blocked_after_restart(missing_policy_attempt)

                retained_policies = initial.policy.with_name("retained-policies.json")
                retained_policies.write_text(
                    json.dumps({"version": 1, "policy_files": [str(initial.policy)]})
                )
                cluster.configure_manifest_verifier(
                    active.policy, library, retained=retained_policies
                )
                cluster.cold_restart_metadata_voters()
            completed_job = wait_until(observe_public_restore, timeout_s=100)
            assert completed_job is not None, cluster.debug_logs()
            assert completed_job["native_manifest_sha256"] == source_digest
            _check_manifest_policy(completed_job, pinned_policy)
            retried_job = wait_until(admit_public_restore, timeout_s=40)
            assert retried_job is not None, cluster.debug_logs()
            assert retried_job["job_id"] == accepted_job["job_id"]
            assert retried_job["phase"] == "succeeded"
            assert retried_job["destination_primary_key_policy_id"] == public_policy
            _check_manifest_policy(retried_job, pinned_policy)
            assert wait_until(lambda: not lease_path.exists(), timeout_s=15), (
                cluster.debug_logs()
            )
            # Model repository recovery to the point just before the completed
            # job released its lease. The immutable generation is still present.
            with lease_path.open("xb") as lease:
                lease.write(original_lease)
            # Resolve the conflict from the durable admission while the source
            # ref is still absent. A different policy must never reuse this job.
            conflict = wait_until(
                lambda: admit_public_restore(
                    restore_request={
                        **public_request,
                        "destination_primary_key_policy_id": secrets.token_hex(16),
                    },
                    expected_status=409,
                ),
                timeout_s=20,
            )
            assert "idempotency key reused" in json.dumps(conflict), conflict
            assert lease_path.read_bytes() == original_lease
            _check_sdk_restore_replay(
                cluster,
                public_restore_name,
                public_request,
                completed_job,
                record_property,
            )
            assert not lease_path.exists(), (
                "terminal replay left its fenced lease behind"
            )
        finally:
            displaced_ref.rename(backup_ref)

        assert completed_job["result"] == {
            "restore": "committed",
            "durability": "durable",
        }
        assert completed_job["completed_table_count"] == 1
        assert wait_until(
            lambda: not list((repository / "leases").glob("restore-*")),
            timeout_s=15,
        ), (
            sorted(path.name for path in restore_leases()),
            lease_diagnostics(),
            cluster.debug_logs(),
        )
        public_document = (
            table.removesuffix(name) + public_restore_name + "/documents/account"
        )
        public_response = session.get(public_document, timeout=10)
        public_response.raise_for_status()
        assert public_response.json() == {"secret": private_value}
        assert int(public_response.headers["X-Antfly-Version"]) == source_version

        record_verified_native_restore(record_property)
        cancelled_name = name + "_cancelled_restore"
        cancelled_policy = secrets.token_hex(16)
        cancelled_request = {
            **public_request,
            "backup_id": fresh_backup,
            "destination_primary_key_policy_id": cancelled_policy,
        }

        def admit_cancelled_restore():
            return admit_public_restore(
                cancelled_name, cancelled_request, "cancel-encrypted-document-restore"
            )

        pending_job = wait_until(admit_cancelled_restore, timeout_s=40)
        assert pending_job is not None, cluster.debug_logs()
        _check_manifest_policy(pending_job, active_policy)
        pending_id = pending_job["job_id"]
        active_leases = restore_leases()
        assert len(active_leases) == 1, lease_diagnostics()
        (cancelled_lease,) = active_leases
        assert (
            json.loads(cancelled_lease.read_bytes())["manifest_sha256"] == fresh_digest
        )
        # First-generation, one-shard group for this fixture's fixed name.
        # Wait for a real reservation while its destination key is absent.
        cancelled_group = 3129397454700222007
        old_reservation = wait_until(
            lambda: cluster.catalog_read(
                {"native_primary_preparation_cut": cancelled_group}
            ),
            timeout_s=45,
        )
        assert old_reservation is not None, cluster.debug_logs()
        assert old_reservation["table"]["name"] == cancelled_name
        assert old_reservation.get("admitted_plan") is None
        original_destination_id = int(old_reservation["table"]["table_id"])
        admitted_cancel_route = None
        if cold_worker:
            # Let the authorized job mount its own destination, then hold its
            # first replay request until the cancellation has fenced the job.
            cluster.hold_restore_replay.set()
            _write_keyring(cluster.primary_keyrings / f"{cancelled_policy}.json")
            admitted_source = {
                "table_id": int(original["table_id"]),
                "manifest_sha256": list(bytes.fromhex(fresh_digest)),
                "job_id": int(pending_id),
            }

            def mounted_cancelled_destination():
                if not cluster.restore_replay_arrived.is_set():
                    return None
                return cluster.catalog_read(
                    {
                        "native_primary_restore_route": {
                            "table_id": original_destination_id,
                            "ordinal": 0,
                            "source": admitted_source,
                        }
                    }
                )

            admitted_cancel_route = wait_until(
                mounted_cancelled_destination, timeout_s=60
            )
            assert admitted_cancel_route is not None, cluster.debug_logs()
            assert int(admitted_cancel_route["range"]["group_id"]) == cancelled_group
            assert admitted_cancel_route["request"]["source"] == admitted_source
            assert all(
                (path / "native-primary").is_dir()
                for path in replica_dirs(cancelled_group)
            )
        offline_cancel_voter = 2
        offline_cancel_store = 4 + offline_cancel_voter
        cluster.data_procs[offline_cancel_voter].kill()
        cluster.data_procs[offline_cancel_voter].wait(timeout=10)

        cancellation = wait_until(
            lambda: request_restore_job(pending_id, cancel=True), timeout_s=40
        )
        assert cancellation is not None and cancellation["cancel_requested"], (
            cancellation,
            cluster.debug_logs(),
        )

        def observe_cancelled_restore():
            job = request_restore_job(pending_id)
            if job is None:
                return None
            assert job["phase"] not in ("failed", "succeeded"), (
                job,
                cluster.debug_logs(),
            )
            return job if job["phase"] == "cancelled" else None

        cancelled_job = wait_until(observe_cancelled_restore, timeout_s=50)
        assert cancelled_job is not None, cluster.debug_logs()
        assert cancelled_job["published_table_count"] == 0
        assert wait_until(lambda: not cancelled_lease.exists(), timeout_s=15), (
            cluster.debug_logs()
        )
        if admitted_cancel_route is None:
            _write_keyring(cluster.primary_keyrings / f"{cancelled_policy}.json")
        cancelled_document = (
            table.removesuffix(name) + cancelled_name + "/documents/account"
        )
        assert session.get(cancelled_document, timeout=10).status_code == 404

        def unresolved_cancelled_owners():
            scope = cluster.catalog_read(
                {"native_primary_canceled_restore_range": cancelled_group}
            )
            if scope is None:
                return None
            return [int(store) for store in scope["pending_store_ids"]]

        # Keep one voter offline across a catalog worker restart. The
        # cleanup obligation must survive the loss of its original owner.
        pending_stores = wait_until(unresolved_cancelled_owners, timeout_s=40)
        assert pending_stores is not None and offline_cancel_store in pending_stores, (
            cluster.debug_logs()
        )
        restart_index = cluster.wait_for_metadata_work_owner()
        cluster.metadata_procs[restart_index].kill()
        cluster.metadata_procs[restart_index].wait(timeout=10)
        cluster.restart_crashed_node(metadata=True, index=restart_index)
        resumed_pending = wait_until(unresolved_cancelled_owners, timeout_s=45)
        assert (
            resumed_pending is not None and offline_cancel_store in resumed_pending
        ), cluster.debug_logs()
        cluster.restart_crashed_node(metadata=False, index=offline_cancel_voter)

        def cancelled_owners_drained():
            scope = cluster.catalog_read(
                {"native_primary_canceled_restore_range": cancelled_group}
            )
            if scope is None or scope["pending_store_ids"]:
                return None
            return scope

        drained = wait_until(cancelled_owners_drained, timeout_s=65)
        assert drained is not None, cluster.debug_logs()
        assert int(drained["cancellation"]["table_id"]) == original_destination_id
        if admitted_cancel_route is None:
            assert drained["admitted_plan"] is None
        else:
            assert drained["admitted_plan"] == admitted_cancel_route["range"]["plan"]
            fence = drained["fenced"]["fence"]
            assert int(fence["index"]) > int(admitted_cancel_route["mounted"]["index"])
            assert wait_until(
                lambda: (
                    not any(path.exists() for path in replica_dirs(cancelled_group))
                ),
                timeout_s=45,
            ), cluster.debug_logs()
            cluster.hold_restore_replay.clear()
            cluster.release_restore_replay.set()
        replacement_job = wait_until(
            lambda: admit_public_restore(
                cancelled_name, cancelled_request, "retry-cancelled-document-restore"
            ),
            timeout_s=40,
        )
        assert replacement_job is not None, cluster.debug_logs()
        assert replacement_job["job_id"] != pending_id
        _check_manifest_policy(replacement_job, active_policy)

        def observe_replacement():
            job = request_restore_job(replacement_job["job_id"])
            if job is None:
                return None
            assert job["phase"] not in ("failed", "cancelled"), (
                job,
                cluster.debug_logs(),
            )
            return job if job["phase"] == "succeeded" else None

        replacement = wait_until(observe_replacement, timeout_s=100)
        assert replacement is not None, cluster.debug_logs()
        _check_manifest_policy(replacement, active_policy)
        if admitted_cancel_route is not None:
            # Recover both the replacement and the old cleanup obligation
            # from persisted metadata after the old directories are gone.
            cluster.cold_restart_metadata_voters()
            retained = wait_until(lambda: request_restore_job(pending_id), timeout_s=30)
            assert retained is not None, cluster.debug_logs()
            assert retained["job_id"] == pending_id
            assert retained["phase"] == "cancelled"
            assert retained["published_table_count"] == 0
            _check_manifest_policy(retained, active_policy)
        replacement_route = wait_until(
            lambda: cluster.catalog_read(
                {
                    "native_primary_point_route": {
                        "table": cancelled_name,
                        "key_hex": "account".encode().hex(),
                    }
                }
            ),
            timeout_s=30,
        )
        assert replacement_route is not None, cluster.debug_logs()
        assert int(replacement_route["group_id"]) != int(cancelled_group)
        assert (
            int(replacement_route["publication"]["table_id"]) != original_destination_id
        )
        if admitted_cancel_route is not None:
            _check_retained_restore_cancellation(
                cluster,
                admitted_cancel_route,
                drained,
                cancelled_policy,
                replacement_route["publication"],
            )
        replacement_row = session.get(cancelled_document, timeout=10)
        replacement_row.raise_for_status()
        assert replacement_row.json() == {"secret": private_value}
        assert int(replacement_row.headers["X-Antfly-Version"]) == source_version

        assert wait_until(read, timeout_s=45) == {"secret": private_value}, (
            last_read,
            cluster.catalog_read({"native_primary_writer_cut": int(old_group)}),
            cluster.catalog_read(
                {
                    "native_primary_point_route": {
                        "table": name,
                        "key_hex": "account".encode().hex(),
                    }
                }
            ),
            cluster.debug_logs(),
        )
        assert last_version == source_version, "before dropping original table"
        markers = (private_value.encode(), base64.b64encode(private_value.encode()))
        for path in old_dirs:
            assert_no_cleartext(path, markers)

        _drop_with_missing_data_voter(cluster, session, table, old_dirs)
        recreated = wait_until(create, timeout_s=90)
        assert recreated is not None, cluster.debug_logs()
        assert recreated["table_id"] != original["table_id"]
        (new_group,) = recreated["shards"]
        assert new_group != old_group
        assert session.get(document, timeout=5).status_code == 404
        successor_value = secrets.token_hex(32)
        write(successor_value)
        assert (
            wait_until(
                lambda: cluster.catalog_read(
                    {"drop_native_primary_table": original_publication}
                ),
                timeout_s=30,
            )
            == original_publication
        ), cluster.debug_logs()
        assert wait_until(
            lambda: all(
                not path.exists()
                and not list(path.parent.glob(f".{path.name}.native-retired-*"))
                for path in old_dirs
            ),
            timeout_s=45,
        ), cluster.debug_logs()
        assert all(
            (path / "native-primary").is_dir() for path in replica_dirs(new_group)
        )
        assert wait_until(read, timeout_s=30) == {"secret": successor_value}, (
            cluster.debug_logs()
        )

        if packages:
            # A fresh admission must recover this client's archive even after
            # the source name has been reused for a different table and row.
            jobs = {completed_job["job_id"]}
            destinations = {}
            completed_by_writer = {}
            for backup_id, writer in writers.items():
                client = writer if writer == "zig-cli" else writer[0]
                destination = "recovered_" + client.replace("-", "_")
                key = "fresh-restore-" + client
                policy_id = secrets.token_hex(16)
                _write_keyring(cluster.primary_keyrings / f"{policy_id}.json")
                request = {
                    **public_request,
                    "backup_id": backup_id,
                    "destination_primary_key_policy_id": policy_id,
                }
                digest = json.loads((repository / "refs" / backup_id).read_bytes())[
                    "manifest_sha256"
                ]
                base_url, env = _sdk_endpoint(cluster)
                if writer == "zig-cli":
                    output = _cli_restore(cluster, env, destination, request, key)
                else:
                    output = _run_sdk_probe(
                        writer, base_url, destination, request=request, key=key
                    )
                admitted = json.loads(output)
                job_id = admitted["job_id"]
                assert job_id not in jobs
                jobs.add(job_id)

                def observe_fresh_restore(job_id=job_id):
                    job = request_restore_job(job_id)
                    if job is None:
                        return None
                    assert job["phase"] not in ("failed", "cancelled"), job
                    return job if job["phase"] == "succeeded" else None

                finished = wait_until(observe_fresh_restore, timeout_s=100)
                assert finished is not None, cluster.debug_logs()
                for job in (admitted, finished):
                    assert job["job_id"] == job_id
                    assert job["backup_id"] == backup_id
                    assert job["idempotency_key"] == key
                    assert job["native_manifest_sha256"] == digest
                    _check_manifest_policy(job, active_policy)
                    assert job["destination_primary_key_policy_id"] == policy_id
                assert finished["result"] == {
                    "restore": "committed",
                    "durability": "durable",
                }
                restored = session.get(
                    table.removesuffix(name) + destination + "/documents/account",
                    timeout=10,
                )
                restored.raise_for_status()
                assert restored.json() == {"secret": private_value}
                restored_version = int(restored.headers["X-Antfly-Version"])
                assert restored_version == source_version, client
                assert wait_until(
                    lambda: not list((repository / "leases").glob("restore-*")),
                    timeout_s=15,
                )
                destinations[client] = destination
                completed_by_writer[client] = finished

            def scan_stopped_replicas():
                for group in groups:
                    for path in replica_dirs(group):
                        assert (path / "native-primary").is_dir()
                        assert_no_cleartext(path, markers)

            groups = set()
            for destination in destinations.values():
                route = cluster.catalog_read(
                    {
                        "native_primary_point_route": {
                            "table": destination,
                            "key_hex": "account".encode().hex(),
                        }
                    }
                )
                group = int(route["group_id"])
                assert group not in groups and group not in (
                    int(old_group),
                    int(new_group),
                )
                groups.add(group)

            cluster.cold_restart_data_voters(before_start=scan_stopped_replicas)
            for client, destination in destinations.items():

                def read_after_restart(destination=destination):
                    try:
                        row = session.get(
                            table.removesuffix(name)
                            + destination
                            + "/documents/account",
                            timeout=10,
                        )
                    except (requests.ConnectionError, requests.Timeout):
                        return None
                    if row.status_code == 503:
                        return None
                    row.raise_for_status()
                    assert row.json() == {"secret": private_value}
                    assert int(row.headers["X-Antfly-Version"]) == source_version
                    return True

                assert wait_until(read_after_restart, timeout_s=60), (
                    cluster.debug_logs()
                )
                record_property("packaged_admission_client", client)
                if release := os.environ.get("ANTFLY_RESTORE_RELEASED_PYTHON"):
                    reads = os.environ["ANTFLY_RESTORE_RELEASED_READS"]
                    _check_released_python_reader(
                        cluster,
                        packages,
                        release,
                        reads,
                        client,
                        destination,
                        completed_by_writer[client],
                        private_value,
                        source_version,
                    )
                    record_property("released_python_cold_read", f"{reads}/{client}")


def _cohort_batch_connection_reused(lines):
    # HAProxy's HTTP log identifies the client address and the TLS listener.
    # Bound the distance between calls so eventual port recycling during a
    # long compaction run cannot qualify as reuse.
    recent = {}
    for i, line in enumerate(lines):
        if '"POST /raft/v2/managed-cohort/batch ' not in line or not line.endswith('"'):
            continue
        fields = line.split()
        if len(fields) < 6 or fields[5] != "202" or not fields[2].endswith("~"):
            continue
        connection = (fields[0], fields[2])
        previous = recent.get(connection)
        if previous is not None and i - previous <= 32:
            return True
        recent[connection] = i
    return False


def test_cohort_tls_reuse_requires_two_accepted_batches_on_one_listener():
    def batch(client, listener, status=202):
        return (
            f"127.0.0.1:{client} [time] {listener} peer/raft 0/0/0/4/4 {status} "
            '"POST /raft/v2/managed-cohort/batch HTTP/1.1"'
        )

    accepted = batch(43000, "peer0~")
    assert not _cohort_batch_connection_reused(
        [
            accepted,
            batch(43001, "peer0~"),
            batch(43000, "peer1~"),
            batch(43000, "peer0~", 403),
            accepted[:-1],
        ]
    )
    assert not _cohort_batch_connection_reused([accepted] + [""] * 32 + [accepted])
    assert _cohort_batch_connection_reused([accepted, batch(43002, "peer0~"), accepted])


def _strict_tls_enrollment_cluster(tmp_path, resources):
    haproxy = os.environ.get("ANTFLY_HAPROXY") or shutil.which("haproxy")
    openssl = os.environ.get("ANTFLY_PQ_OPENSSL") or shutil.which("openssl")
    if not haproxy or not openssl:
        pytest.skip("Requires HAProxy and OpenSSL with ML-KEM-1024 and ML-DSA-87")
    group = "SecP384r1MLKEM1024"
    _require_tls_support(openssl, group, pq_certificate=True)
    ca, _, pem = _tls_certificate(tmp_path, openssl, "ML-DSA-87")
    strict_env = [
        "/usr/bin/env",
        "ANTFLY_RAFT_TLS_KEY_EXCHANGE=require_mlkem1024_mldsa87",
        f"ANTFLY_RAFT_TLS_CA_FILE={ca}",
    ]

    class StrictTlsEnrollmentCluster(ManagedEnrollmentCluster):
        # Retain the same prepared reader and writer through the other
        # client's receipt checks and voter failover. Leave transaction
        # idle, statement and receipt reconciliation deadlines unchanged.
        pgwire_idle_timeout_ms = 300_000

        def _write_config(self):
            super()._write_config()
            self.snapshot_keyrings = self.root / "snapshot-keyrings"
            self.snapshot_keyrings.mkdir(mode=0o700)
            config = json.loads(self.config_path.read_text())
            config["storage"]["local"]["snapshot_keyring_dir"] = str(
                self.snapshot_keyrings.resolve()
            )
            _write_private_json(self.config_path, config)

            self.owner_tls_ca_file = ca
            control_ports, metadata_ports, data_ports, api_ports = [
                self.port_reservations.reserve_many(count)
                for count in (3, 3, len(self.data_raft_ports), len(self.data_ports))
            ]
            self.meta_control_urls = [
                f"https://localhost:{port}" for port in control_ports
            ]
            self.data_peer_urls = [f"https://localhost:{port}" for port in data_ports]
            self.data_control_urls = [f"https://localhost:{port}" for port in api_ports]
            metadata = {
                "orchestration_urls": dict(enumerate(self.meta_control_urls, start=1)),
                "raft_urls": {
                    node: f"https://localhost:{port}"
                    for node, port in enumerate(metadata_ports, start=1)
                },
            }
            for path in (self.config_path, *self.metadata_configs):
                config = json.loads(path.read_text())
                config["metadata"] = metadata
                _write_private_json(path, config)
            data_proxy_ports = (*data_ports, *api_ports)
            self.cohort_tls_log = resources.enter_context(
                _raft_tls_proxy(
                    haproxy,
                    tmp_path / "cohort-tls",
                    pem,
                    group,
                    list(
                        zip(
                            data_proxy_ports,
                            (*self.data_raft_ports, *self.data_ports),
                            strict=True,
                        )
                    ),
                    lambda start: self.port_reservations.handoff_to(
                        data_proxy_ports, start
                    ),
                    cohort_log=True,
                )
            )
            proxy_ports = (*control_ports, *metadata_ports)
            self.metadata_tls_log = resources.enter_context(
                _raft_tls_proxy(
                    haproxy,
                    tmp_path / "metadata-tls",
                    pem,
                    group,
                    list(
                        zip(
                            proxy_ports,
                            (*self.metadata_admin_ports, *self.metadata_raft_ports),
                            strict=True,
                        )
                    ),
                    lambda start: self.port_reservations.handoff_to(proxy_ports, start),
                )
            )

        def _metadata_command(self, node_id, *, recover=False):
            return [*strict_env, *super()._metadata_command(node_id, recover=recover)]

        def _data_command(self, index):
            command = super()._data_command(index)
            for i, flag in enumerate(command):
                if flag == "--metadata-api":
                    peer = self.metadata_admin_urls.index(command[i + 1])
                    command[i + 1] = self.meta_control_urls[peer]
            return [
                *strict_env,
                *command,
                "--raft-advertise-url",
                self.data_peer_urls[index],
                "--api-advertise-url",
                self.data_control_urls[index],
            ]

    return StrictTlsEnrollmentCluster


def _enrollment_variants(
    test_id,
    *,
    storage_mode="protected_document",
    failover=False,
    multiple_fields=False,
    independent_roles=False,
    strict_pq=False,
    checkpoint_compaction=None,
    file_cipher=None,
):
    # Preserve the Raft case IDs used by the transport qualification runner.
    settings = (
        storage_mode,
        failover,
        multiple_fields,
        independent_roles,
        strict_pq,
        checkpoint_compaction,
        file_cipher,
    )
    # The ordinary shard host mounts independently of the protected file
    # cohort. Exercise every workflow with both host implementations, keeping
    # the mixed QuePaxa catalog and Raft host profile as well.
    variants = (
        pytest.param({"backend": "raft"}, *settings, id=test_id),
        _quepaxa_backend(*settings, test_id=f"{test_id}-quepaxa"),
        _quepaxa_backend(
            *settings, test_id=f"{test_id}-quepaxa-host", data_backend="quepaxa"
        ),
    )
    if test_id == "relational":
        variants += (
            pytest.param(
                {"backend": "raft", "receipt_handoff": True},
                *settings,
                id="relational-handoff-raft",
            ),
            _quepaxa_backend(
                *settings,
                test_id="relational-handoff-quepaxa",
                data_backend="quepaxa",
                receipt_handoff=True,
            ),
        )
    return variants


@pytest.mark.parametrize(
    (
        "managed_enrollment_cluster",
        "storage_mode",
        "failover",
        "multiple_fields",
        "independent_roles",
        "strict_pq",
        "checkpoint_compaction",
        "file_cipher",
    ),
    [
        *_enrollment_variants("document"),
        *_enrollment_variants("document-aes", file_cipher="aes256-gcm"),
        *_enrollment_variants("document-strict-pq", strict_pq=True),
        *_enrollment_variants(
            "document-strict-pq-compaction",
            strict_pq=True,
            checkpoint_compaction="local",
        ),
        *_enrollment_variants(
            "document-strict-pq-compacted-catchup",
            strict_pq=True,
            checkpoint_compaction="transfer",
        ),
        *_enrollment_variants(
            "document-field-roles-strict-pq-catchup",
            multiple_fields=True,
            independent_roles=True,
            strict_pq=True,
            checkpoint_compaction="transfer",
            file_cipher="aes256-gcm",
        ),
        *_enrollment_variants("document-leader-failover", failover=True),
        *_enrollment_variants(
            "document-multiple-fields",
            failover=True,
            multiple_fields=True,
        ),
        *_enrollment_variants(
            "document-field-roles",
            failover=True,
            multiple_fields=True,
            independent_roles=True,
        ),
        *_enrollment_variants("relational", storage_mode="protected_relational"),
        *_enrollment_variants(
            "relational-strict-pq",
            storage_mode="protected_relational",
            strict_pq=True,
        ),
        *_enrollment_variants(
            "relational-strict-pq-compacted-catchup",
            storage_mode="protected_relational",
            strict_pq=True,
            checkpoint_compaction="transfer",
        ),
        *_enrollment_variants(
            "relational-aes-strict-pq-compacted-catchup",
            storage_mode="protected_relational",
            strict_pq=True,
            checkpoint_compaction="transfer",
            file_cipher="aes256-gcm",
        ),
    ],
    indirect=["managed_enrollment_cluster"],
)
def test_managed_enrollment_publishes_after_pgwire_client_disconnect(
    managed_enrollment_cluster,
    storage_mode,
    failover,
    multiple_fields,
    independent_roles,
    strict_pq,
    checkpoint_compaction,
    file_cipher,
):
    cluster = managed_enrollment_cluster
    psycopg = pytest.importorskip("psycopg")
    primary_policy = secrets.token_hex(16)
    enrollment_id = secrets.token_hex(16)

    def open_session(node_id, user, password, *, connect_timeout):
        return psycopg.connect(
            host=cluster.host,
            port=cluster.pgwire_ports[node_id - 1],
            dbname="default",
            user=user,
            password=password,
            autocommit=True,
            connect_timeout=connect_timeout,
        )

    def connect(node_id, user="admin", password=AUTH_BOOTSTRAP_PASSWORD):
        offsets = _managed_log_offsets(cluster)
        started = time.monotonic()
        try:
            return _connect_after_publication(open_session, node_id, user, password)
        except psycopg.OperationalError as exc:
            # The encrypted volume is detached at teardown. Keep the phase
            # and error class without copying credentials or signed tickets.
            exc.add_note(
                f"pgwire startup metadata={node_id} elapsed_s={time.monotonic() - started:.2f} "
                + _managed_checkpoint_diagnostics(cluster, offsets)
            )
            raise

    origin = cluster.current_metadata_worker_id()

    # Crossing the four-range work page exercises the successor's sweep.
    ranges = 5 if failover else 1
    if failover:
        api = cluster.metadata_public_urls[origin - 1]
        response = requests.post(
            api + "/tablespaces/managed_enrollment",
            json={
                "placement_policy_json": json.dumps(
                    {"min_ranges": ranges, "desired_replica_count": 3}
                )
            },
            timeout=15,
        )
        response.raise_for_status()
        response = requests.put(
            api + "/databases/default/namespaces/public/tablespace",
            json={"tablespace_name": "managed_enrollment"},
            timeout=15,
        )
        response.raise_for_status()

    role_names = ("enrollment_reader", "enrollment_writer", "enrollment_clinician")
    if independent_roles:
        role_names += ("enrollment_diagnosis",)
    role_ids = role_names
    columns = ""
    if storage_mode == "protected_relational":
        with connect(origin) as conn:
            for role in role_names:
                conn.execute(f"CREATE ROLE {role}")
        authorization = wait_until(
            lambda: cluster.catalog_read(
                {"sql_authorization_read": {"role_names": role_names}}
            ),
            timeout_s=30,
        )
        assert authorization, cluster.debug_logs()
        assert [role["name"] for role in authorization["roles"]] == list(role_names)
        role_ids = tuple(
            _binary_hex(role["instance"]) for role in authorization["roles"]
        )
        columns = "visits BIGINT NOT NULL, notes BYTEA NOT NULL"

    read_role, write_role, decrypt_role, *diagnosis_roles = role_ids
    pinned_wrapping_keys = (
        storage_mode == "protected_document" and file_cipher == "aes256-gcm"
    )
    decrypt_grants = (
        {"decrypt_roles": [decrypt_role, *diagnosis_roles]}
        if independent_roles
        else {"decrypt_role": decrypt_role}
    )
    grants = json.dumps(
        {
            **(
                {"fields": ["notes", "patient.diagnosis"]}
                if multiple_fields
                else {"field": "notes"}
            ),
            "read_role": read_role,
            "write_role": write_role,
            **({"file_cipher": file_cipher} if file_cipher is not None else {}),
            **(
                {
                    "initial_wrapping_keys": {
                        "file": "managed-disk",
                        "field": "managed-fields",
                    }
                }
                if pinned_wrapping_keys
                else {}
            ),
            **decrypt_grants,
        }
    )
    sql = (
        f"CREATE TABLE enrolled_records ({columns}) WITH ("
        f"antfly.storage_mode='{storage_mode}', "
        f"antfly.managed_encryption='{grants}', "
        f"antfly.primary_key_policy='{primary_policy}', "
        f"antfly.enrollment_id='{enrollment_id}')"
    )
    enrollment_read = {
        "managed_table_enrollment_status": {
            "target": {"table": "enrolled_records"},
            "policy_id": list(bytes.fromhex(enrollment_id)),
        }
    }

    if cluster.previous_metadata_package:
        with connect(origin) as conn, pytest.raises(psycopg.Error) as blocked:
            conn.execute(sql)
        assert blocked.value.sqlstate == "53300", str(blocked.value)
        assert "coordinated catalog publication" in str(blocked.value)
        assert cluster.catalog_read(enrollment_read) is None

        cluster.upgrade_metadata_follower(origin)

    with connect(origin) as conn:
        receipt = _reserve_enrollment_through_pgwire(conn, sql, enrollment_id)

    def status_in(state):
        transitions = []

        def observe():
            status = cluster.catalog_read(enrollment_read)
            if status is not None:
                current = status["state"]
                if not transitions or current != transitions[-1]:
                    transitions.append(current)
            return status

        matched = wait_until(
            observe,
            ready_when=lambda status: status is not None and status["state"] == state,
            timeout_s=120,
        )
        assert matched is not None, (
            f"waiting for enrollment {state}, observed {transitions}",
            cluster.debug_logs(),
        )
        return matched

    reserved = status_in("reserved")
    assert str(reserved["table_id"]) == receipt["table_id"]

    if failover:
        assert cluster.wait_for_metadata_work_owner() == origin - 1
        original_worker = cluster.metadata_procs[origin - 1]
        original_worker.kill()
        original_worker.wait(timeout=10)
        successor = cluster.wait_for_metadata_work_owner() + 1
        assert successor != origin, cluster.debug_logs()
        assert status_in("reserved") == reserved, cluster.debug_logs()

    # The owner key becomes available with no SQL session connected. Only
    # metadata's background supervisor can advance this reservation.
    if strict_pq:
        _write_keyring(cluster.snapshot_keyrings / f"{primary_policy}.json")
    if pinned_wrapping_keys:
        _write_keyring(
            cluster.root / "managed-fields.json", staged_ids=("managed-fields",)
        )
    _write_keyring(
        cluster.primary_keyrings / f"{primary_policy}.json",
        staged_ids=("managed-disk",) if pinned_wrapping_keys else (),
    )
    published = status_in("published")
    assert published["table_id"] == reserved["table_id"]
    installation = _binary_hex(published["installation"])
    assert len(installation) == 64 and int(installation, 16) != 0

    if failover:
        assert cluster.wait_for_metadata_work_owner() == successor - 1
        with (
            connect(successor) as conn,
            pytest.raises(psycopg.errors.InsufficientPrivilege),
        ):
            conn.execute(sql)
        cluster.restart_crashed_node(metadata=True, index=origin - 1)
        assert status_in("published") == published, cluster.debug_logs()

    else:
        details = []
        with connect(origin) as conn:
            conn.add_notice_handler(
                lambda notice: details.append(notice.message_detail)
            )
            assert conn.execute(sql).statusmessage == "CREATE TABLE"
        receipts = [
            json.loads(detail)
            for detail in details
            if detail and detail.startswith("{")
        ]
        ready = next((item for item in receipts if item.get("state") == "ready"), None)
        assert ready is not None, details
        assert ready["table_id"] == receipt["table_id"]
        assert ready["managed_installation_digest"] == installation

    if storage_mode == "protected_relational":
        reader = "enrollment_test_reader"
        writer = "enrollment_test_writer"
        password = secrets.token_hex(16)
        for username, access in ((reader, "read"), (writer, "write")):
            requests.post(
                cluster.metadata_admin_urls[origin - 1] + f"/auth/v1/users/{username}",
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                json={
                    "password": password,
                    "initial_policies": [
                        {
                            "resource_type": "table",
                            "table_target": {
                                "database": "default",
                                "namespace": "public",
                                "table": "enrolled_records",
                            },
                            "type": access,
                        }
                    ],
                },
                timeout=10,
            ).raise_for_status()
        notes = b"protected-note\x00\xff" + secrets.token_bytes(8)
        data_writer, verify_tracked_receipt = cluster.seed_relational_row(
            "enrolled_records", "visit-1", 7, notes
        )
        public_query = "SELECT visits FROM enrolled_records WHERE _id = 'visit-1'"
        private_query = "SELECT notes FROM enrolled_records WHERE _id = 'visit-1'"

        def select(conn, query, params=None, *, prepare=None):
            return _read_enrollment_statement(
                cluster, conn, query, params, prepare=prepare
            )

        http_sql_url = cluster.metadata_public_urls[origin - 1] + "/sql"

        def managed_sql(
            action, statement, parameters, ticket=None, expected=200, prepared_id=None
        ):
            return _managed_enrollment_sql(
                requests.post,
                http_sql_url,
                (writer, password),
                action,
                statement,
                parameters,
                ticket,
                expected,
                prepared_id,
            )

        with ExitStack() as sql_connections:
            reader_conn = sql_connections.enter_context(
                connect(origin, reader, password)
            )
            writer_conn = sql_connections.enter_context(
                connect(origin, writer, password)
            )
            admin_conn = sql_connections.enter_context(connect(origin))
            pg_insert = (
                "INSERT INTO enrolled_records (_id, visits, notes) VALUES (%s, %s, %s)"
            )
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                writer_conn.execute(pg_insert, ("pgwire-visit", 9, notes), prepare=True)
            assert (
                _execute_after_read_refusal(
                    admin_conn, f"GRANT {role_names[1]} TO {writer}"
                ).statusmessage
                == "GRANT ROLE"
            )
            assert (
                writer_conn.execute(
                    pg_insert, ("pgwire-visit", 9, notes), prepare=True
                ).statusmessage
                == "INSERT 0 1"
            )
            with pytest.raises(psycopg.errors.UniqueViolation):
                writer_conn.execute(
                    pg_insert, ("pgwire-visit", 99, notes), prepare=True
                )
            if hasattr(cluster, "duplicate_replies"):
                assert cluster.duplicate_replies == 1
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(writer_conn, private_query)
            pg_update = "UPDATE enrolled_records SET visits = %s WHERE _id = %s"
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                writer_conn.execute(pg_update, (12, "pgwire-visit"), prepare=True)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, public_query)
            assert (
                _execute_after_read_refusal(
                    admin_conn, f"GRANT {role_names[0]} TO {reader}"
                ).statusmessage
                == "GRANT ROLE"
            )
            assert select(reader_conn, public_query).fetchall() == [(7,)]
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, private_query)
            assert (
                _execute_after_read_refusal(
                    admin_conn, f"GRANT {role_names[2]} TO {reader}"
                ).statusmessage
                == "GRANT ROLE"
            )
            result = select(reader_conn, private_query)
            assert result.description[0].type_code == 17
            assert result.fetchall() == [(notes,)]
            assert select(
                reader_conn,
                "SELECT visits, notes FROM enrolled_records WHERE _id = 'pgwire-visit'",
            ).fetchall() == [(9, notes)]
            assert (
                _execute_after_read_refusal(
                    admin_conn, f"GRANT {role_names[0]} TO {writer}"
                ).statusmessage
                == "GRANT ROLE"
            )
            # The granting connection has no retained state under test. A
            # strict TLS and failover run can exceed pgwire's idle timeout
            # before revocation. Keep only the subjects' sessions live.
            admin_conn.close()
            http_key = "http-sql-visit"
            http_delete = "DELETE FROM enrolled_records WHERE _id = $1"
            deletion = managed_sql("prepare", http_delete, [http_key])["managed_write"]
            assert deletion["state"] == "prepared"
            delete_ticket = deletion["ticket"]
            assert managed_sql("observe", http_delete, [http_key], delete_ticket)[
                "managed_write"
            ] == {"state": "unknown"}
            assert (
                managed_sql("execute", http_delete, [http_key], delete_ticket)[
                    "rows_affected"
                ]
                == 0
            )
            deleted = managed_sql("observe", http_delete, [http_key], delete_ticket)[
                "managed_write"
            ]
            assert deleted["state"] == "committed" and deleted["outcome"] == "no_match"
            assert int(deleted["term"]) > 0 and int(deleted["index"]) > 0
            http_insert = (
                "INSERT INTO enrolled_records (_id, visits, notes) "
                "VALUES ($1, $2, $3::bytea)"
            )
            insert_parameters = [http_key, 24, "\\x" + notes.hex()]
            insert_ticket = managed_sql("prepare", http_insert, insert_parameters)[
                "managed_write"
            ]["ticket"]
            _require_managed_intent_denial(
                requests.post,
                http_sql_url,
                auth=(writer, password),
                statement=http_insert,
                changed_parameters=[http_key, 25, insert_parameters[2]],
                ticket=insert_ticket,
                observe_original=lambda: managed_sql(
                    "observe", http_insert, insert_parameters, insert_ticket
                ),
            )
            assert (
                managed_sql("execute", http_insert, insert_parameters, insert_ticket)[
                    "rows_affected"
                ]
                == 1
            )

            def verify_http_retry():
                assert (
                    managed_sql("execute", http_delete, [http_key], delete_ticket)[
                        "rows_affected"
                    ]
                    == 0
                )
                assert (
                    managed_sql("observe", http_delete, [http_key], delete_ticket)[
                        "managed_write"
                    ]
                    == deleted
                )
                assert (
                    managed_sql(
                        "execute", http_insert, insert_parameters, insert_ticket
                    )["rows_affected"]
                    == 1
                )
                assert select(
                    reader_conn,
                    "SELECT visits, notes FROM enrolled_records WHERE _id = %s",
                    (http_key,),
                ).fetchall() == [(24, notes)]

            verify_http_retry()
            prepared_key = "http-prepared-visit"

            def create_http_prepared():
                response = requests.post(
                    http_sql_url + "/prepared",
                    json={"statement": http_delete},
                    auth=(writer, password),
                    timeout=10,
                )
                response.raise_for_status()
                return response.json()

            resource = create_http_prepared()
            assert resource["parameter_types"] == ["string"]
            resource_id = resource["prepared_id"]
            prepared_ticket = managed_sql(
                "prepare", None, [prepared_key], prepared_id=resource_id
            )["managed_write"]["ticket"]
            assert (
                managed_sql(
                    "execute",
                    None,
                    [prepared_key],
                    prepared_ticket,
                    prepared_id=resource_id,
                )["rows_affected"]
                == 0
            )
            prepared_receipt = managed_sql(
                "observe",
                None,
                [prepared_key],
                prepared_ticket,
                prepared_id=resource_id,
            )["managed_write"]
            assert prepared_receipt["state"] == "committed"
            assert prepared_receipt["outcome"] == "no_match"
            requests.delete(
                http_sql_url + f"/prepared/{resource_id}",
                auth=(writer, password),
                timeout=10,
            ).raise_for_status()
            new_resource = create_http_prepared()
            assert new_resource["prepared_id"] != resource_id
            assert (
                new_resource["parameter_descriptors"]
                == resource["parameter_descriptors"]
            )
            assert (
                writer_conn.execute(
                    pg_insert, (prepared_key, 29, notes), prepare=True
                ).statusmessage
                == "INSERT 0 1"
            )

            def verify_http_prepared_retry():
                new_id = new_resource["prepared_id"]
                assert (
                    managed_sql(
                        "execute",
                        None,
                        [prepared_key],
                        prepared_ticket,
                        prepared_id=new_id,
                    )["rows_affected"]
                    == 0
                )
                assert (
                    managed_sql(
                        "observe",
                        None,
                        [prepared_key],
                        prepared_ticket,
                        prepared_id=new_id,
                    )["managed_write"]
                    == prepared_receipt
                )
                assert select(
                    reader_conn,
                    "SELECT visits, notes FROM enrolled_records WHERE _id = %s",
                    (prepared_key,),
                ).fetchall() == [(29, notes)]

            verify_http_prepared_retry()
            pg_managed_key = "pgwire-managed-retry"
            pg_managed_delete = "DELETE FROM enrolled_records WHERE _id = %s"
            pg_prepared = select(
                writer_conn,
                "MANAGED WRITE PREPARE " + pg_managed_delete,
                (pg_managed_key,),
                prepare=True,
            )
            assert pg_prepared.description[0].name == "managed_write"
            pg_ticket = json.loads(pg_prepared.fetchone()[0])["ticket"]
            pg_observe = f"MANAGED WRITE OBSERVE '{pg_ticket}' " + pg_managed_delete
            assert json.loads(
                select(
                    writer_conn, pg_observe, (pg_managed_key,), prepare=True
                ).fetchone()[0]
            ) == {"state": "unknown"}
            recovered = _execute_managed_write(
                writer_conn,
                pg_managed_delete,
                (pg_managed_key,),
                tag="DELETE 0",
                prepared_ticket=pg_ticket,
            )
            # Interrupt the catalog worker after acknowledgement and before
            # observing the outcome. Do not execute the DELETE again.
            if cluster.receipt_handoff:
                # Hold a second ticket across the same transfer, this time
                # before the first execution can reach a data voter.
                pending_args = ("pgwire-managed-pending",)
                pending = select(
                    writer_conn,
                    "MANAGED WRITE PREPARE " + pg_managed_delete,
                    pending_args,
                    prepare=True,
                )
                pending_ticket = json.loads(pending.fetchone()[0])["ticket"]
                assert pending_ticket != pg_ticket
                successor = cluster.transfer_receipt_owner(origin)
                # A command lease lasts 60 seconds. Keep using these same
                # sockets past the last lease the former owner could issue
                # locally, overlapping the wait with the data voter outage.
                past_original_lease = time.monotonic() + 61
            pg_receipt = json.loads(
                select(
                    writer_conn, pg_observe, (pg_managed_key,), prepare=True
                ).fetchone()[0]
            )
            assert (
                pg_receipt["state"] == "committed"
                and pg_receipt["outcome"] == "no_match"
            )
            if recovered is not None:
                assert pg_receipt == recovered
            if cluster.receipt_handoff:
                lookup = (
                    f"MANAGED WRITE OBSERVE '{pending_ticket}' " + pg_managed_delete
                )
                before = select(writer_conn, lookup, pending_args, prepare=True)
                assert json.loads(before.fetchone()[0]) == {"state": "unknown"}
                pending_recovered = _execute_managed_write(
                    writer_conn,
                    pg_managed_delete,
                    pending_args,
                    tag="DELETE 0",
                    prepared_ticket=pending_ticket,
                )
                after = select(writer_conn, lookup, pending_args, prepare=True)
                accepted = json.loads(after.fetchone()[0])
                if pending_recovered is not None:
                    assert accepted == pending_recovered
                assert accepted["state"] == "committed"
                assert accepted["outcome"] == "no_match"
                assert int(accepted["index"]) > int(pg_receipt["index"])
                # Keep both HTTP paths on the issuing gateway. The earlier
                # DELETE must return its no-match receipt, even though the
                # row now exists and another gateway owns restore work.
                verify_http_retry()
                verify_http_prepared_retry()
                assert cluster.wait_for_metadata_work_owner() == successor
            assert (
                writer_conn.execute(
                    pg_insert, (pg_managed_key, 27, notes), prepare=True
                ).statusmessage
                == "INSERT 0 1"
            )

            def verify_writer_receipt(connection):
                observed = select(
                    connection, pg_observe, (pg_managed_key,), prepare=True
                )
                assert json.loads(observed.fetchone()[0]) == pg_receipt

            def verify_pgwire_retry():
                # Keep the original prepared observer active on both sides
                # of failover and verify its grant before we revoke it.
                verify_writer_receipt(writer_conn)
                with connect(origin, writer, password) as reconnected:
                    _execute_managed_write(
                        reconnected,
                        pg_managed_delete,
                        (pg_managed_key,),
                        tag="DELETE 0",
                        prepared_ticket=pg_ticket,
                        prior_receipt=pg_receipt,
                    )
                    verify_writer_receipt(reconnected)
                assert select(
                    reader_conn,
                    "SELECT visits, notes FROM enrolled_records WHERE _id = %s",
                    (pg_managed_key,),
                ).fetchall() == [(27, notes)]

            verify_pgwire_retry()
            # Exercise the metadata listener's routed SQL client on strict
            # TLS independently of the much longer checkpoint transfer.
            if strict_pq or checkpoint_compaction:
                activation, policy = cluster.start_checkpoint_rollout(
                    int(published["table_id"]), key="visit-1"
                )
            if checkpoint_compaction:
                group = int(activation["data_group"])

                lookup = {
                    "target": {"table": "enrolled_records"},
                    "key_hex": b"visit-1".hex(),
                    "require_serving": True,
                }
                route = wait_until(
                    lambda: cluster.catalog_read(
                        {
                            "managed_table_point_route": {
                                **lookup,
                                "include_grant_authority": True,
                            }
                        }
                    ),
                    timeout_s=30,
                )
                assert route is not None, cluster.debug_logs()
                row = {
                    "json": json.dumps({"visits": 31}),
                    "private_base64": base64.b64encode(notes).decode(),
                }

                load_principal = list(secrets.token_bytes(16))

                @contextmanager
                def open_writer(replica_index):
                    peers = [
                        url.removesuffix("/db/v1") for url in cluster.data_api_urls
                    ]
                    peers.insert(0, peers.pop(replica_index))
                    with requests.Session() as session, ExitStack() as connections:
                        sql_writer = None

                        def connect_writer():
                            nonlocal sql_writer
                            cluster.assert_processes_alive()
                            sql_writer = connections.enter_context(
                                connect(origin, writer, password)
                            )
                            return sql_writer

                        def write_row(key):
                            # Keep the long compaction load at the data owner.
                            # Use pgwire for the first compacted key and the
                            # writes that drive catch-up after the donor restarts.
                            if key == "checkpoint-compaction-0" or key.startswith(
                                "checkpoint-after-"
                            ):
                                offsets = _managed_log_offsets(cluster)
                                try:
                                    if sql_writer is None:
                                        connect_writer()
                                    _verified_managed_write(
                                        sql_writer,
                                        pg_insert,
                                        (key, 31, notes),
                                        tag="INSERT 0 1",
                                        reconnect=connect_writer,
                                    )
                                except psycopg.Error as exc:
                                    exc.add_note(
                                        _managed_checkpoint_diagnostics(
                                            cluster, offsets
                                        )
                                    )
                                    raise
                                return

                            operation = {
                                "observed_index": 0,
                                "principal": load_principal,
                                "id": list(secrets.token_bytes(16)),
                                "intent_digest": list(
                                    hashlib.sha256(
                                        key.encode() + b"\0" + notes
                                    ).digest()
                                ),
                            }

                            def write():
                                return _try_identified_managed_write(
                                    session.post,
                                    peers,
                                    {
                                        "lookup": {
                                            **lookup,
                                            "key_hex": key.encode().hex(),
                                        },
                                        "expected": route["range"],
                                        "grant": cluster.managed_relational_grant(
                                            route, "write", operation
                                        ),
                                        "condition": {"absent": {}},
                                        "operation": operation,
                                        "row": row,
                                    },
                                )

                            result = wait_until(write, timeout_s=30, interval_s=0.25)
                            assert result is not None, (key, cluster.debug_logs())
                            _, receipt = result
                            assert receipt["rows_affected"] == 1, key

                        yield write_row

                initial_offsets = _managed_log_offsets(cluster)
                try:
                    artifact, donor, keys = cluster.compact_checkpoint(
                        group, open_writer, exercise_transfer=True, writer_lanes=4
                    )
                except AssertionError as exc:
                    exc.add_note(
                        _managed_checkpoint_diagnostics(cluster, initial_offsets)
                    )
                    raise
                cluster.cold_restart_data_voters(
                    before_start=lambda: _audit_ordinary_checkpoint(
                        cluster, route, artifact, donor, retain_copy=True
                    )
                )
                cluster.require_reopened_checkpoint(group, donor, artifact)
                assert cluster.wait_for_checkpoint_policy(activation) == policy

                # The initial pgwire sessions may have idled out while the
                # workload used the data-owner endpoint. Keep the original
                # tickets and prove they work on new pgwire sessions.
                sql_connections.close()
                reader_conn = sql_connections.enter_context(
                    connect(origin, reader, password)
                )
                writer_conn = sql_connections.enter_context(
                    connect(origin, writer, password)
                )
                for key in keys:
                    assert _read_reopened_managed_row(reader_conn, key) == [(31, notes)]
                verify_tracked_receipt()
                verify_http_retry()
                verify_http_prepared_retry()
                verify_pgwire_retry()

            pg_readback = (
                "SELECT visits, notes FROM enrolled_records WHERE _id = 'pgwire-visit'"
            )
            if checkpoint_compaction:
                # Prove the original insert survived recovery before overwriting it.
                assert select(reader_conn, pg_readback).fetchall() == [(9, notes)]

            def mutate(statement, params, tag):
                if checkpoint_compaction:
                    # Bind the operation before proposing it. A bare UPDATE or
                    # DELETE returning 40003 cannot safely be replayed.
                    _verified_managed_write(writer_conn, statement, params, tag=tag)
                else:
                    cursor = _execute_after_read_refusal(
                        writer_conn, statement, params, prepare=True
                    )
                    assert cursor.statusmessage == tag

            mutate(pg_update, (12, "pgwire-visit"), "UPDATE 1")
            assert select(reader_conn, pg_readback).fetchall() == [(12, notes)]
            replacement = notes + b"\xfe"
            mutate(
                "UPDATE enrolled_records SET notes = %s WHERE _id = %s",
                (replacement, "pgwire-visit"),
                "UPDATE 1",
            )
            assert select(reader_conn, pg_readback).fetchall() == [(12, replacement)]
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(writer_conn, pg_readback)
            pg_delete = "DELETE FROM enrolled_records WHERE _id = %s"
            mutate(pg_delete, ("pgwire-visit",), "DELETE 1")
            mutate(pg_delete, ("pgwire-visit",), "DELETE 0")
            assert select(reader_conn, pg_readback).fetchall() == []
            wildcard = select(
                reader_conn, "SELECT * FROM enrolled_records WHERE _id = 'visit-1'"
            )
            fields = [column.name for column in wildcard.description]
            assert "notes" not in fields
            assert wildcard.fetchone()[fields.index("visits")] == 7
            encoded_query = "SELECT encode(notes, 'hex') FROM enrolled_records WHERE _id = 'visit-1'"
            assert select(reader_conn, encoded_query, prepare=True).fetchall() == [
                (notes.hex(),)
            ]
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(writer_conn, encoded_query, prepare=True)
            point_select = "SELECT visits FROM enrolled_records WHERE _id = 'visit-1'"
            assert select(reader_conn, point_select + " AND visits > 6").fetchall() == [
                (7,)
            ]
            assert (
                select(reader_conn, point_select + " AND visits < 7").fetchall() == []
            )
            assert select(
                reader_conn, point_select + " AND notes IS NOT NULL"
            ).fetchall() == [(7,)]
            assert select(reader_conn, private_query, prepare=True).fetchall() == [
                (notes,)
            ]
            prepared_query = "SELECT notes FROM enrolled_records WHERE _id = %s"
            assert select(
                reader_conn, prepared_query, ("visit-1",), prepare=True
            ).fetchall() == [(notes,)]
            verify_writer_receipt(writer_conn)
            committed_writer = cluster.data_procs[data_writer]
            committed_writer.kill()
            committed_writer.wait(timeout=10)
            verify_tracked_receipt()
            verify_http_retry()
            verify_http_prepared_retry()
            verify_pgwire_retry()
            # The same prepared statement must serve the committed value from
            # another enrolled voter while the admitting process is offline.
            assert select(
                reader_conn, prepared_query, ("visit-1",), prepare=True
            ).fetchall() == [(notes,)]
            assert select(reader_conn, public_query).fetchall() == [(7,)]
            # Capture the new write's SQL scope after failover. Keep the
            # original reader and writer for prepared reads and revocation.
            with connect(origin, writer, password) as successor_writer:
                _verified_managed_write(successor_writer, pg_update, (8, "visit-1"))
            assert select(reader_conn, public_query).fetchall() == [(8,)]
            assert select(reader_conn, encoded_query, prepare=True).fetchall() == [
                (notes.hex(),)
            ]
            assert select(
                reader_conn, prepared_query, ("visit-1",), prepare=True
            ).fetchall() == [(notes,)]
            cluster.restart_crashed_node(metadata=False, index=data_writer)
            verify_tracked_receipt()
            verify_http_retry()
            verify_http_prepared_retry()
            verify_pgwire_retry()
            if cluster.receipt_handoff:
                time.sleep(max(0, past_original_lease - time.monotonic()))
                assert cluster.wait_for_metadata_work_owner() == successor
                # Check admission before changing grants so a lost renewal
                # cannot masquerade as a successful revocation.
                verify_writer_receipt(writer_conn)
            admin_conn = sql_connections.enter_context(connect(origin))
            assert (
                _execute_after_read_refusal(
                    admin_conn, f"REVOKE {role_names[1]} FROM {writer}"
                ).statusmessage
                == "REVOKE ROLE"
            )
            managed_sql("observe", http_delete, [http_key], delete_ticket, expected=403)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(writer_conn, pg_observe, (pg_managed_key,), prepare=True)
            assert (
                _execute_after_read_refusal(
                    admin_conn, f"REVOKE {role_names[2]} FROM {reader}"
                ).statusmessage
                == "REVOKE ROLE"
            )
            assert select(reader_conn, public_query).fetchall() == [(8,)]
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, point_select + " AND notes IS NOT NULL")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, private_query)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, private_query, prepare=True)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, encoded_query, prepare=True)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                select(reader_conn, prepared_query, ("visit-1",), prepare=True)
    else:
        document_notes = "protected-note-" + secrets.token_hex(12)
        diagnosis = (
            "protected-diagnosis-" + secrets.token_hex(12) if multiple_fields else None
        )
        cluster.exercise_document_access(
            role_names,
            document_notes,
            diagnosis,
            checkpoint_table_id=int(published["table_id"]) if strict_pq else None,
            checkpoint_compaction=checkpoint_compaction,
        )
        notes = document_notes.encode()

    secrets_to_scan = [notes, base64.b64encode(notes), notes.hex().encode()]
    if multiple_fields:
        diagnosis_bytes = diagnosis.encode()
        secrets_to_scan.extend([diagnosis_bytes, base64.b64encode(diagnosis_bytes)])
    cluster.assert_processes_alive()
    recovered_primaries = []
    for node_id in range(4, 7):
        replica_root = cluster.root / f"data-{node_id}-replicas"
        primary_files = list(replica_root.glob("managed-tables/group-*/primary.aflite"))
        assert len(primary_files) == ranges, cluster.debug_logs()
        assert all(path.stat().st_size > 0 for path in primary_files)
        recovered = list(
            replica_root.glob("group-*/node-*/cohort-recovery/cut-*/primary.aflite")
        )
        recovered_primaries.extend(recovered)
        for path in primary_files + recovered:
            with path.open("rb") as primary:
                assert b"antfly/lite-file-key/aes256-gcm/v1" in primary.read(65536), (
                    path
                )
        assert_no_cleartext(replica_root, tuple(secrets_to_scan))
    if checkpoint_compaction == "transfer":
        assert recovered_primaries, cluster.debug_logs()
    if strict_pq:

        def observed_cohort_requests():
            lines = cluster.cohort_tls_log.read_text().splitlines()
            endpoints = [
                ("/internal/v1/managed/cohort-attest-v1", 200, 3),
                ("/internal/v1/managed/file-offer-v1", 200, 3),
                ("/raft/v2/managed-cohort/open", 200, 3),
                ("/raft/v2/managed-cohort/batch", 202, 3),
                ("/raft/v2/managed-cohort/checkpoint-activation", 200, 2),
            ]
            if checkpoint_compaction:
                endpoints.append(("/raft/v2/snapshot-managed-capability", 200, 2))
            if multiple_fields:
                endpoints.extend(
                    [
                        ("/internal/v1/managed/point-read-v1", 200, 1),
                        ("/internal/v1/managed/grant-confirm-v1", 200, 1),
                    ]
                )
            if storage_mode == "protected_relational":
                endpoints.extend(
                    [
                        ("/internal/v1/managed/point-write-v1", 200, 1),
                        ("/internal/v1/managed/point-read-v1", 200, 1),
                    ]
                )
            for endpoint, status, required_listeners in endpoints:
                accepted = {
                    line.split()[2]
                    for line in lines
                    if f'"POST {endpoint} ' in line and line.split()[5] == str(status)
                }
                if len(accepted) < required_listeners:
                    return False
            return _cohort_batch_connection_reused(lines)

        assert wait_until(observed_cohort_requests, timeout_s=15), (
            cluster.cohort_tls_log.read_text()
        )


def _retained_record_key(path):
    # The native verifier authenticates the record against this reported owner.
    data = path.read_bytes()
    assert data[:8] == b"AFSE" + struct.pack("<HH", 2, 2)
    scope_size, key_size = struct.unpack_from("<HH", data, 16)
    pos = 54 + scope_size
    return data[pos : pos + key_size].decode("ascii")


def _verify_detached_raft(root, audit):
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery.snapshots import (
            ORDINARY_STATE_TREES,
            SnapshotPaths,
            verify_mounted_files,
        )

    root = root.resolve()
    pins = SnapshotPaths()
    pins.register(root.parent, dict(audit, path=root.name), audit)
    trees = (
        [root / name for name in ORDINARY_STATE_TREES]
        if audit["format"] == "raft_ordinary_state"
        else [root]
    )
    envelopes = {
        path: hashlib.sha256(path.read_bytes()).hexdigest()
        for tree in trees
        for path in tree.rglob("directory.key")
    }
    result = verify_mounted_files(
        dict.fromkeys(trees, "restore"), {"restore"}, envelopes, inventory=pins
    )
    assert result["verified_raft_generations"] == 1


def _retained_tree_pin(root, members, domain):
    digest = hashlib.sha256(domain + b"\x00")
    files = [
        path
        for path in members
        if path.is_file() and not path.name.endswith((".lock", ".aflite-lock"))
    ]
    for member in sorted(files, key=lambda path: path.relative_to(root).as_posix()):
        relative = member.relative_to(root).as_posix().encode()
        with member.open("rb") as content:
            content_digest = hashlib.file_digest(content, "sha256").digest()
        digest.update(struct.pack(">IQ", len(relative), member.stat().st_size))
        digest.update(relative)
        digest.update(content_digest)
    return len(files), digest.hexdigest()


_RAFT_CIPHER_FLAGS = (
    "--audit-wal-ciphers",
    "--audit-manifest-ciphers",
    "--audit-run-ciphers",
)


def _assert_raft_cipher_retirement(observed, result):
    wal = observed["wal_ciphers"]
    manifests = observed["manifest_ciphers"]
    runs = observed["run_ciphers"]
    suites = set()
    if (
        wal["aes256_gcm_records"]
        or manifests["aes256_gcm_frames"]
        or runs["aes256_gcm_files"]
    ):
        suites.add("aes256-gcm")
    for wrapper in observed["wrappers"]:
        suites.add(wrapper["cipher"])
        if wrapper["role"] in ("snapshot", "projection", "primary"):
            suites.add(wrapper["envelope_cipher"])
        if wrapper["role"] == "primary_file":
            suites.update((wrapper["envelope_cipher"], wrapper["scope_cipher"]))
        elif wrapper["role"] == "primary_field":
            assert wrapper["value_cipher"] == "aes256-gcm"
            suites.add(wrapper["value_cipher"])
    assert suites == {"aes256-gcm"}
    assert result["status"] == "uses_retiring_archive_cipher", result
    assert result["cipher_scope_complete"] is (manifests["unverified_checkpoints"] == 0)
    assert result["matched_archive_ciphers"] == ["aes256-gcm"]
    assert result["expected_sha256"] == observed["sha256"]
    for name in ("files", "wrappers", "wal_ciphers", "manifest_ciphers", "run_ciphers"):
        assert result[name] == observed[name]


def _managed_checkpoint_scope(route):
    binding = route["range"]
    namespace = binding["namespace"]
    policy = _binary_hex(route["primary_policy"])
    return hashlib.sha256(
        b"antfly/portable-raft-snapshot-key-policy/v1"
        + bytes.fromhex(_binary_hex(binding["metadata_incarnation"]))
        + bytes.fromhex(policy)
        + struct.pack(
            ">QQ", int(binding["metadata_group_id"]), int(binding["group_id"])
        )
        + b"physical-namespace/v1"
        + struct.pack(
            ">QQQ",
            int(namespace["table_id"]),
            int(namespace["shard_id"]),
            int(namespace["range_id"]),
        )
    ).hexdigest()[:32]


def _audit_ordinary_checkpoint(cluster, route, artifact, donor, *, retain_copy=False):
    replica = artifact.parent.parent
    retained = cluster.root / "retained-ordinary-compaction"
    trees = ("raft-log", "managed-apply", "snapshots")
    for tree in trees:
        shutil.copytree(replica / tree, retained / tree)

    binding = route["range"]
    policy = _binary_hex(route["primary_policy"])
    scope = _managed_checkpoint_scope(route)
    _, index, term = artifact.stem.split("-")
    member = artifact.relative_to(replica).as_posix()
    cut = {"index": int(index), "term": int(term), "donor": donor}
    snapshot_members = [member]
    retained_snapshots = retained / "snapshots/retained"
    corrupted_member = retained / member
    if retain_copy:
        # Exercise an independent retained copy even if catch-up released its pins.
        retained_snapshots.mkdir(exist_ok=True)
        corrupted_member = retained_snapshots / f"{secrets.token_hex(32)}.snap"
        shutil.copyfile(retained / member, corrupted_member)
    snapshot_members.extend(
        path.relative_to(retained).as_posix()
        for path in sorted(retained_snapshots.glob("*.snap"))
    )
    for snapshot in snapshot_members[1:]:
        assert_same_contents(retained / member, retained / snapshot)
    descriptor = {
        "group": int(binding["group_id"]),
        "wal_owner": _retained_record_key(
            retained / "raft-log/state-wal/directory.key"
        ),
        "apply_scope": _retained_record_key(
            retained / "managed-apply/data-apply-store/directory.key"
        ).split("/")[-2],
        "cohort": _binary_hex(route["cohort_digest"]),
        "scope": scope,
        "snapshots": [{"path": path, "cut": cut} for path in snapshot_members],
    }
    directory_keys = cluster.primary_keyrings / f"{policy}.json"
    transfer_keys = cluster.snapshot_keyrings / f"{policy}.json"
    command = [
        cluster.binary,
        "storage",
        "verify-raft-ordinary-state",
        retained,
        directory_keys,
        transfer_keys,
    ]

    def verify(expected, *flags):
        return subprocess.run(
            [*command, *flags],
            input=json.dumps(expected).encode(),
            capture_output=True,
            timeout=30,
        )

    report = verify(descriptor)
    assert report.returncode == 0, report.stderr.decode(errors="replace")
    observed = json.loads(report.stdout)
    assert observed["descriptor"] == descriptor
    _verify_detached_raft(retained, observed)
    pinned_files, pinned_digest = _retained_tree_pin(
        retained,
        retained.rglob("*"),
        b"antfly/raft/retained-ordinary-state/v1",
    )
    assert (observed["files"], observed["sha256"]) == (pinned_files, pinned_digest)
    snapshot_wrappers = {
        (wrapper["path"], wrapper["role"]): wrapper["wrapping_key_id"]
        for wrapper in observed["wrappers"]
        if wrapper["path"].startswith("snapshots/")
    }
    assert snapshot_wrappers == {
        (path, role): "test"
        for path in snapshot_members
        for role in ("snapshot", "manifest", "projection", "primary")
    }
    if retain_copy:
        inventory = cluster.root / "ordinary-checkpoint-key-audit.json"
        inventory.write_text(
            json.dumps(
                {
                    "version": 1,
                    "copies": [
                        dict(
                            ref="ordinary-state",
                            format="raft_ordinary_state",
                            path=retained.name,
                            sha256=pinned_digest,
                            descriptor=descriptor,
                        )
                    ],
                }
            )
        )

        def audit_retirement(option, value, exit_code):
            scripts = Path(__file__).resolve().parents[3] / "scripts"
            audit = subprocess.run(
                [
                    sys.executable,
                    scripts / "verify_retained_backup_keys.py",
                    inventory,
                    "--antfly",
                    cluster.binary,
                    "--require-key-descriptors",
                    "--directory-keyring",
                    directory_keys,
                    "--snapshot-transfer-keyring",
                    transfer_keys,
                    "--timeout",
                    "30",
                    option,
                    value,
                ],
                capture_output=True,
                timeout=45,
            )
            assert audit.returncode == exit_code and audit.stdout, (
                audit.stdout,
                audit.stderr,
            )
            (result,) = json.loads(audit.stdout)["copies"]
            return result

        blocked = audit_retirement("--retiring-key", "test", 1)
        assert blocked["status"] == "requires_key"
        assert blocked["wrappers"] == observed["wrappers"]
        clear = audit_retirement("--retiring-key", "unrelated-key", 0)
        assert clear["status"] == "verified_other_key"
        audited = verify(descriptor, *_RAFT_CIPHER_FLAGS)
        assert audited.returncode == 0, audited.stderr.decode(errors="replace")
        _assert_raft_cipher_retirement(
            json.loads(audited.stdout),
            audit_retirement("--retiring-archive-cipher", "aes256-gcm", 1),
        )
    omitted = descriptor["snapshots"][:-1]
    incomplete = {**descriptor, "snapshots": omitted}
    if not omitted:
        incomplete.update(scope=None, cohort=None)
    absent = verify(incomplete)
    assert absent.returncode != 0 and not absent.stdout
    with corrupted_member.open("r+b") as handle:
        handle.seek(-1, os.SEEK_END)
        byte = handle.read(1)
        handle.seek(-1, os.SEEK_END)
        handle.write(bytes([byte[0] ^ 1]))
    damaged = verify(descriptor)
    assert damaged.returncode != 0 and not damaged.stdout
    if retain_copy:
        damaged_audit = audit_retirement("--retiring-key", "unrelated-key", 2)
        assert damaged_audit["status"] == "unverified"


def test_selected_generation_audit_rejects_writes_and_propagates_refusal(tmp_path):
    primary = tmp_path / "primary.aflite"
    primary.write_bytes(b"original")
    (tmp_path / "primary.aflite.aflite-lock").touch()

    def mutate(root):
        (root / "primary.aflite").write_bytes(b"changed")
        return {}

    with pytest.raises(AssertionError, match="primary.aflite"):
        audit_selected_generation(tmp_path, mutate)

    rejected = Mock(side_effect=subprocess.CalledProcessError(1, ["verify"]))
    with pytest.raises(subprocess.CalledProcessError) as error:
        audit_selected_generation(tmp_path, rejected)
    rejected.assert_called_once_with(tmp_path)
    assert "primary.aflite.aflite-lock" in error.value.__notes__[-1]


def _audit_retained_rotation(cluster, replica, group, target, policy, route):
    replica = replica.resolve()
    record_key = _retained_record_key

    selection = replica / "cohort-selection.afse"
    group_label, enrollment, cohort, enrolled_file = record_key(selection).split("/")
    assert group_label == f"group-{group}"
    capture = replica / "cohort-rotation-input" / "capture-1"
    intent = json.loads((capture / "rotation.json").read_bytes())
    scope, capture_group, index, term, donor = record_key(
        capture / "cohort.manifest"
    ).split("/")
    assert scope == _managed_checkpoint_scope(route)
    assert policy == _binary_hex(route["primary_policy"])
    assert cohort == _binary_hex(route["cohort_digest"])
    assert (capture_group, index, term, donor, intent["sequence"]) == (
        group_label,
        f"index-{intent['cut_index']}",
        f"term-{intent['cut_term']}",
        f"donor-{target}",
        1,
    )
    directory_keys = cluster.primary_keyrings / f"{policy}.json"
    transfer_keys = cluster.snapshot_keyrings / f"{policy}.json"

    def verify(*arguments, descriptor=None):
        try:
            result = subprocess.run(
                [cluster.binary, "storage", *arguments],
                input=json.dumps(descriptor).encode()
                if descriptor is not None
                else None,
                capture_output=True,
                timeout=30,
                check=True,
            )
        except subprocess.CalledProcessError as error:
            error.add_note(error.stderr.decode(errors="replace"))
            raise
        return json.loads(result.stdout)

    def assert_retained_wal(audited, pinned, members):
        assert audited["sha256"] == pinned["sha256"]
        assert audited["wrappers"] == pinned["wrappers"]
        segments = list(members)
        ciphers = audited["wal_ciphers"]
        assert ciphers["segments"] == len(segments)
        assert bool(ciphers["aes256_gcm_records"]) == any(
            segment.stat().st_size for segment in segments
        )

    def assert_retained_manifests(audited, pinned, members):
        assert audited["sha256"] == pinned["sha256"]
        assert audited["wrappers"] == pinned["wrappers"]
        manifests = list(members)
        ciphers = audited["manifest_ciphers"]
        assert ciphers["journals"] == sum(
            path.suffix == ".journal" for path in manifests
        )
        assert ciphers["links"] == sum(path.suffix == ".next" for path in manifests)
        assert ciphers["checkpoints"] + ciphers["sealed_manifests"] == 3
        assert ciphers["checkpoints"] + ciphers["unverified_checkpoints"] == sum(
            path.suffix == ".checkpoint" for path in manifests
        )

    def assert_retained_runs(audited, runs):
        ciphers = audited["run_ciphers"]
        assert ciphers["aes256_gcm_files"] == len(runs)

    selected = verify(
        "verify-raft-cohort-selection",
        selection,
        directory_keys,
        str(group),
        enrollment,
        cohort,
        enrolled_file,
    )
    assert selected["phase"] == "selected"
    assert selected["selection"]["wrapping_key_id"] == "disk-next"
    assert selected["sha256"] == hashlib.sha256(selection.read_bytes()).hexdigest()
    captured = verify(
        "verify-raft-rotation-capture",
        capture,
        transfer_keys,
        str(group),
        str(intent["cut_term"]),
        str(intent["cut_index"]),
        str(target),
        cohort,
        scope,
        "1",
    )

    (primary,) = (replica / "cohort-rotation").glob("rotation-1-*/primary.aflite")
    generation = primary.parent
    wal_owner = record_key(generation / "raft-log/state-wal/directory.key")
    apply_owner = record_key(
        generation / "managed-apply/data-apply-store/directory.key"
    )
    with primary.open("rb") as handle:
        (binding,) = set(
            re.findall(rb"protected-document-v2/([0-9a-f]{64})", handle.read(65536))
        )
    cut = dict(term=intent["cut_term"], index=intent["cut_index"], donor=target)
    descriptor = dict(
        group=group,
        wal_owner=wal_owner,
        apply_scope=apply_owner.split("/")[-2],
        primary_binding=binding.decode(),
        file_id=enrolled_file,
        kind="document",
        cohort=cohort,
        scope=scope,
        base_cut=cut,
        snapshots=[
            dict(path=f"snapshots/state-{cut['index']}-{cut['term']}.snap", cut=cut)
        ],
    )
    field_keys = cluster.root / "managed-fields.json"
    generation = shutil.copytree(
        generation,
        cluster.root / f"retained-physical-generation-{target}",
        ignore=shutil.ignore_patterns("*.lock", "*.aflite-lock"),
    )
    command = (
        "verify-raft-physical-generation",
        generation,
        directory_keys,
        field_keys,
        transfer_keys,
    )
    try:
        physical = verify(*command, descriptor=descriptor)
    except subprocess.CalledProcessError as exc:
        pytest.fail(exc.stderr.decode(errors="replace"))
    assert not list(generation.rglob("*.lock"))
    assert not list(generation.rglob("*.aflite-lock"))
    assert physical["descriptor"] == descriptor
    _verify_detached_raft(generation, physical)
    assert {item["role"]: item["wrapping_key_id"] for item in physical["wrappers"]} == {
        "consensus_wal": "disk-next",
        "apply_sentinel": "disk-next",
        "apply_group": "disk-next",
        "primary_file": "disk-next",
        "primary_field": "fields-next",
        "cohort_manifest": "transfer",
        "snapshot": "disk-next",
        "manifest": "transfer",
        "projection": "transfer",
        "primary": "transfer",
    }

    assert (physical["files"], physical["sha256"]) == _retained_tree_pin(
        generation,
        generation.rglob("*"),
        b"antfly/raft/retained-physical-generation/v1",
    )
    # The detached control is deliberately missing locks for corruption
    # tests. Check the same cut on the real generation before fleet replay.
    physical_audit = audit_selected_generation(
        primary.parent,
        lambda root: verify(
            command[0], root, *command[2:], *_RAFT_CIPHER_FLAGS, descriptor=descriptor
        ),
    )
    assert_retained_wal(physical_audit, physical, generation.rglob("*.log"))
    assert_retained_manifests(physical_audit, physical, generation.rglob("manifest-*"))
    physical_runs = list(generation.rglob("runs/*.tbl"))
    assert physical_runs, "the installed checkpoint must retain a sorted run"
    assert_retained_runs(physical_audit, physical_runs)
    retained_run = physical_runs[0]
    with retained_run.open("r+b") as stream:
        first_byte = stream.read(1)
        stream.seek(0)
        stream.write(bytes([first_byte[0] ^ 1]))
    try:
        with pytest.raises(subprocess.CalledProcessError) as failure:
            verify(*command, "--audit-run-ciphers", descriptor=descriptor)
        assert b"AuthenticationFailed" in failure.value.stderr
    finally:
        with retained_run.open("r+b") as stream:
            stream.write(first_byte)

    manifest_path = next(
        generation.rglob("manifest-*.journal"),
        generation / "raft-log/state-wal/manifest.bin",
    )
    manifest_bytes = manifest_path.read_bytes()
    manifest_path.write_bytes(manifest_bytes[:-1] + bytes([manifest_bytes[-1] ^ 1]))
    try:
        with pytest.raises(subprocess.CalledProcessError) as failure:
            verify(*command, "--audit-manifest-ciphers", descriptor=descriptor)
        assert b"AuthenticationFailed" in failure.value.stderr
    finally:
        manifest_path.write_bytes(manifest_bytes)

    unexpected = generation / "snapshots/state-999999-1.snap"
    unexpected.touch(exist_ok=False)
    try:
        with pytest.raises(subprocess.CalledProcessError):
            verify(*command, descriptor=descriptor)
    finally:
        unexpected.unlink()

    original = (
        replica.parent.parent / "managed-tables" / f"group-{group}" / "primary.aflite"
    )
    old_primary = verify(
        "verify-raft-managed-primary",
        original,
        directory_keys,
        field_keys,
        descriptor["kind"],
        descriptor["primary_binding"],
        descriptor["file_id"],
    )
    assert old_primary["sha256"] == file_sha256(original).hex()
    file = old_primary["primary_file"]
    field = old_primary["primary_field"]
    assert file["wrapping_key_id"] == "disk-before"
    assert field["wrapping_key_id"] == "fields-before"
    assert field["value_cipher"] == "aes256-gcm"
    suites = {
        file["cipher"],
        file["envelope_cipher"],
        file["scope_cipher"],
        field["cipher"],
        field["value_cipher"],
    }
    assert suites == {"aes256-gcm"}
    primary_wrappers = [
        {"role": "primary_file", **file},
        {"role": "primary_field", **field},
    ]
    # Both providers changed. Audit the original and installed envelopes
    # independently of their container digests and the CLI's key labels.
    rotated = {w["role"]: w for w in physical["wrappers"]}
    fingerprints = [
        row["envelope_sha256"]
        for old in primary_wrappers
        for row in (old, rotated[old["role"]])
    ]
    assert all(re.fullmatch(r"[0-9a-f]{64}", value) for value in fingerprints)
    assert len(set(fingerprints)) == 4
    primary_copy = dict(
        ref="ordinary-primary",
        format=old_primary["format"],
        path=str(original),
        sha256=old_primary["sha256"],
        kind=descriptor["kind"],
        primary_binding=descriptor["primary_binding"],
        file_id=descriptor["file_id"],
    )

    ordinary_descriptor = dict(
        group=group,
        wal_owner=record_key(replica / "raft-log/state-wal/directory.key"),
        apply_scope=record_key(
            replica / "managed-apply/data-apply-store/directory.key"
        ).split("/")[-2],
        cohort=None,
        scope=None,
        snapshots=[],
    )
    ordinary_command = (
        "verify-raft-ordinary-state",
        replica,
        directory_keys,
        "-",
    )
    ordinary_state = verify(*ordinary_command, descriptor=ordinary_descriptor)
    assert ordinary_state["descriptor"] == ordinary_descriptor
    assert (ordinary_state["files"], ordinary_state["sha256"]) == _retained_tree_pin(
        replica,
        (
            path
            for tree in ("raft-log", "managed-apply", "snapshots")
            for path in (replica / tree).rglob("*")
        ),
        b"antfly/raft/retained-ordinary-state/v1",
    )
    assert {
        item["role"]: item["wrapping_key_id"] for item in ordinary_state["wrappers"]
    } == {
        "consensus_wal": "disk-before",
        "apply_sentinel": "disk-before",
        "apply_group": "disk-before",
    }
    ordinary_audit = verify(
        *ordinary_command,
        *_RAFT_CIPHER_FLAGS,
        descriptor=ordinary_descriptor,
    )
    assert_retained_wal(
        ordinary_audit,
        ordinary_state,
        (
            segment
            for tree in ("raft-log", "managed-apply")
            for segment in (replica / tree).rglob("*.log")
        ),
    )
    assert_retained_manifests(
        ordinary_audit,
        ordinary_state,
        (
            manifest
            for tree in ("raft-log", "managed-apply")
            for manifest in (replica / tree).rglob("manifest-*")
        ),
    )
    ordinary_runs = [
        run
        for tree in ("raft-log", "managed-apply")
        for run in (replica / tree).rglob("runs/*.tbl")
    ]
    assert_retained_runs(ordinary_audit, ordinary_runs)

    # Detached copies above exercise corruption. Retirement must cover the
    # actual stopped selector, both generations and every logged directory.
    copies = [
        dict(
            ref="selection",
            format=selected["format"],
            path=str(selection),
            sha256=selected["sha256"],
            group=group,
            enrollment=enrollment,
            cohort=cohort,
            file_id=enrolled_file,
        ),
        dict(
            ref="capture",
            format=captured["format"],
            path=str(capture),
            sha256=captured["sha256"],
            group=group,
            term=intent["cut_term"],
            index=intent["cut_index"],
            donor=target,
            cohort=cohort,
            scope=scope,
            sequence=1,
        ),
        dict(
            ref="ordinary-state",
            format=ordinary_state["format"],
            path=str(replica),
            sha256=ordinary_state["sha256"],
            descriptor=ordinary_descriptor,
        ),
        primary_copy,
        dict(
            ref="physical",
            format=physical["format"],
            path=str(primary.parent),
            sha256=physical["sha256"],
            descriptor=descriptor,
        ),
    ]
    pin_stopped_rotation(route, copies, ordinary_state, physical)
    audit = audit_stopped_rotation(cluster, policy, {target: copies})
    _assert_raft_cipher_retirement(ordinary_audit, audit[f"{target}/ordinary-state"])
    _assert_raft_cipher_retirement(physical_audit, audit[f"{target}/physical"])
    archived = audit[f"{target}/ordinary-primary"]
    assert archived["status"] == "uses_retiring_archive_cipher"
    assert archived["matched_archive_ciphers"] == ["aes256-gcm"]
    assert archived["wrappers"] == primary_wrappers
    assert [
        (wrapper["role"], wrapper["wrapping_key_id"])
        for wrapper in audit[f"{target}/capture"]["wrappers"]
    ] == [("manifest", "transfer"), ("projection", "transfer"), ("primary", "transfer")]
    return intent["cut_term"], copies


_fixed_voter_hosts = pytest.mark.parametrize(
    "managed_enrollment_cluster",
    [
        pytest.param({"backend": "raft", "data_backend": "raft"}, id="raft"),
        _quepaxa_backend(data_backend="quepaxa"),
    ],
    indirect=True,
)


@_fixed_voter_hosts
def test_initial_child_pq_floor_survives_metadata_quorum_restart(
    managed_enrollment_cluster, record_property
):
    cluster = managed_enrollment_cluster
    host = _voter_host(cluster)
    cluster.cold_restart_metadata_voters()
    assert _voter_host(cluster) == host
    admin = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    api = cluster.data_api_urls[0]

    def create(name, columns, **constraints):
        return requests.post(
            f"{api}/tables/{name}",
            auth=admin,
            json={
                "num_shards": 1,
                "schema": {
                    "storage_mode": "relational",
                    "default_type": "row",
                    "document_schemas": {
                        "row": {
                            "schema": {
                                "type": "object",
                                "properties": {
                                    column: {"type": "integer"} for column in columns
                                },
                                "required": list(columns),
                                "additionalProperties": False,
                            }
                        }
                    },
                    **constraints,
                },
            },
            timeout=30,
        )

    def status(name):
        try:
            response = requests.get(
                f"{api}/tables/{name}/constraints/status", auth=admin, timeout=5
            )
        except (requests.ConnectionError, requests.Timeout):
            return None
        if response.status_code in (404, 409, 503, 504):
            return None
        response.raise_for_status()
        result = response.json()
        return result if result["state"] == "enforced" and result["ranges"] else None

    parent = "pq_parent"
    child = "pq_child"
    replacement = "pq_child_after_restart"
    parent_response = create(
        parent, ("id",), unique_constraints=[{"name": "parent_key", "columns": ["id"]}]
    )
    assert parent_response.status_code == 200, parent_response.text
    assert wait_until(lambda: status(parent), timeout_s=45), cluster.debug_logs()

    def begin_child(name):
        response = create(
            name,
            ("id", "parent_id"),
            foreign_keys=[
                {
                    "name": "parent_reference",
                    "child_columns": ["parent_id"],
                    "parent_table": parent,
                    "parent_columns": ["id"],
                }
            ],
        )
        assert response.status_code == 202, response.text
        accepted = response.json()
        assert accepted["state"] == "pending", accepted
        return int(accepted["table_id"])

    checkpoints = [
        root / f"data-{node_id}-replicas" / "root_signing_identity.v2.checkpoint"
        for root, node_id in zip(
            cluster.data_volumes, cluster.data_node_ids, strict=True
        )
    ]

    def publish_with_recovered_signers(name):
        with ExitStack() as held_keys:
            for key in checkpoints:
                held = key.with_suffix(".held")
                key.rename(held)
                held_keys.callback(held.rename, key)

            table_id = begin_child(name)

            def child_work():
                work = cluster.catalog_read(
                    {"fk_initial_create_work": 0}, purpose="read"
                )
                if (
                    work
                    and work["child_table_id"] == table_id
                    and "child" in work["target"]
                ):
                    return work
                return None

            pending = wait_until(child_work, timeout_s=75)
            assert pending is not None, cluster.debug_logs()
            assert pending["target"]["child"]["action"] == "provision", pending
            assert pending.get("request_mldsa87") is True, pending
            assert status(name) is None
            assert all(not key.exists() for key in checkpoints)

        assert wait_until(lambda: status(name), timeout_s=90), cluster.debug_logs()
        return table_id

    before = publish_with_recovered_signers(child)
    cluster.cold_restart_metadata_voters()
    assert _voter_host(cluster) == host
    assert wait_until(lambda: status(child), timeout_s=45), cluster.debug_logs()
    after = publish_with_recovered_signers(replacement)
    assert before != after
    orphan = requests.post(
        f"{api}/tables/{replacement}/batch",
        auth=admin,
        json={"inserts": {"orphan": {"id": 1, "parent_id": 99}}},
        timeout=15,
    )
    assert orphan.status_code == 409, orphan.text
    assert orphan.json()["error"] == "ForeignKeyParentMissing"
    assert _voter_host(cluster) == host
    record_property(
        "initial_child_proof",
        json.dumps(dict(host, child_table_ids=[before, after]), sort_keys=True),
    )


def _voter_host(cluster):
    """Observe the actual host processes, independently of pytest's parameter ID."""

    def backend(procs, flag):
        assert len(procs) == 3 and all(proc.poll() is None for proc in procs)
        (observed,) = {"quepaxa" if flag in proc.args else "raft" for proc in procs}
        return observed

    catalog = backend(cluster.metadata_procs, "--quepaxa-catalog")
    data = backend(cluster.data_procs, "--quepaxa-data")
    assert (catalog, data) == (cluster.backend, cluster.data_backend)
    assert catalog == data
    for index, proc in enumerate(cluster.data_procs):
        args = proc.args
        assert args[args.index("--store-id") + 1] == str(index + 4)
    return dict(
        catalog_backend=catalog,
        data_backend=data,
        incarnation_sha256=hashlib.sha256(
            cluster.catalog_incarnation.encode("ascii")
        ).hexdigest(),
    )


def _rotation_host(cluster):
    host = _voter_host(cluster)
    if cluster.rotation_recovery_configs:
        # Verify the opened profile against the files offered to the audit.
        for index, proc in enumerate(cluster.data_procs):
            config = proc.args[proc.args.index("--config") + 1]
            assert config == str(cluster.rotation_recovery_configs[index])
    # The managed file cohort uses dedicated Raft voters on either host.
    return dict(host, managed_backend="raft")


@_fixed_voter_hosts
def test_live_replica_rotation_waits_for_quorum(
    managed_enrollment_cluster, record_property
):
    psycopg = pytest.importorskip("psycopg")
    cluster = managed_enrollment_cluster
    host = _rotation_host(cluster)
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery.evidence import canonical_json_sha256, root_checkpoint_digest

    policy = secrets.token_hex(16)
    enrollment = secrets.token_hex(16)
    _write_keyring(
        cluster.primary_keyrings / f"{policy}.json",
        "disk-before",
        staged_ids=("disk-next",),
    )
    _write_keyring(cluster.snapshot_keyrings / f"{policy}.json", "transfer")
    _write_keyring(
        cluster.root / "managed-fields.json",
        "fields-before",
        staged_ids=("fields-next",),
    )
    admin = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    name = "rotating_visits"
    roles = ("rotation_reader", "rotation_writer", "rotation_decrypt")
    grants = json.dumps(
        dict(
            field="notes",
            read_role=roles[0],
            write_role=roles[1],
            decrypt_role=roles[2],
        )
    )
    leader = cluster.current_metadata_worker_id()
    with psycopg.connect(
        host=cluster.host,
        port=cluster.pgwire_ports[leader - 1],
        dbname="default",
        user=admin[0],
        password=admin[1],
        autocommit=True,
        connect_timeout=10,
    ) as conn:
        _reserve_enrollment_through_pgwire(
            conn,
            f"CREATE TABLE {name} () WITH (antfly.storage_mode='protected_document', "
            f"antfly.managed_encryption='{grants}', antfly.primary_key_policy='{policy}', "
            f"antfly.enrollment_id='{enrollment}')",
            enrollment,
        )
    table_target = {"database": "default", "namespace": "public", "table": name}
    enrollment_read = {
        "managed_table_enrollment_status": {
            "target": {"table": name},
            "policy_id": list(bytes.fromhex(enrollment)),
        }
    }
    assert wait_until(
        lambda: cluster.catalog_read(enrollment_read),
        ready_when=lambda state: state is not None and state["state"] == "published",
        timeout_s=120,
    ), cluster.debug_logs()
    lookup = {
        "target": {"table": name},
        "key_hex": b"visit".hex(),
        "require_serving": True,
    }
    route = wait_until(
        lambda: cluster.catalog_read({"managed_table_point_route": lookup}),
        timeout_s=30,
    )
    assert route is not None, cluster.debug_logs()
    group = int(route["range"]["group_id"])
    leader = cluster.checkpoint_data_leader(group)
    target, other = sorted({4, 5, 6} - {leader})
    target_api = cluster.data_api_urls[target - 4]
    table_path = f"/databases/default/namespaces/public/tables/{name}"
    table_url = target_api + table_path
    user = "rotation_client"
    password = secrets.token_hex(20)
    # Each data API owns its HTTP users and role memberships independently.
    memberships = []
    for api in cluster.data_api_urls:
        user_url = api.removesuffix("/db/v1") + f"/auth/v1/users/{user}"
        requests.post(
            user_url,
            auth=admin,
            json={
                "password": password,
                "initial_policies": [
                    {
                        "resource_type": "table",
                        "table_target": table_target,
                        "type": access,
                    }
                    for access in ("read", "write")
                ],
            },
            timeout=10,
        ).raise_for_status()
        memberships.append(user_url + "/roles")
        for role in roles:
            requests.post(
                memberships[-1], auth=admin, json={"role": role}, timeout=5
            ).raise_for_status()
    private_row = {"visits": 3, "notes": "protected-" + secrets.token_hex(24)}

    def insert(rows=None):
        if rows is None:
            rows = {"visit": private_row}
        response = requests.post(
            table_url + "/batch",
            json={"inserts": rows},
            auth=(user, password),
            timeout=12,
        )
        if response.status_code == 503:
            return None
        assert response.status_code == 201, response.text
        assert response.json()["inserted"] == len(rows)
        return response

    assert wait_until(insert, timeout_s=30), cluster.debug_logs()
    count = int(os.environ.get("ANTFLY_MANAGED_ROTATION_ROWS", "257"))
    batch_size = 128
    assert count > batch_size * 2
    marker = "history-" + secrets.token_hex(24)

    def history(i):
        return {"visits": i, "notes": f"{marker}-{i}-{i * 7}"}

    for start in range(0, count, batch_size):
        rows = {
            f"row-{i}": history(i) for i in range(start, min(start + batch_size, count))
        }
        assert wait_until(lambda rows=rows: insert(rows), timeout_s=30), (
            cluster.debug_logs()
        )

    def read():
        response = requests.get(
            table_url + "/documents/visit",
            params={"decrypt": "true"},
            auth=(user, password),
            timeout=8,
        )
        if response.status_code in (404, 503, 504):
            return None
        assert response.status_code == 200, response.text
        return response.json()

    assert wait_until(read, timeout_s=30) == private_row, cluster.debug_logs()
    assert cluster.checkpoint_data_leader(group) == leader, cluster.debug_logs()
    written_index = cluster.require_checkpoint_prefix(
        group, leader, peers=(target, other)
    )

    def replica_path(voter):
        return (
            cluster.data_volumes[voter - 4]
            / f"data-{voter}-replicas"
            / f"group-{group}"
            / f"node-{voter}"
        )

    def selection_bytes(voter):
        selection = replica_path(voter) / "cohort-selection.afse"
        return selection.read_bytes() if selection.exists() else None

    before = selection_bytes(target)
    last = None

    def rotation_request(voter, store_id):
        root = cluster.data_api_urls[voter - 4].removesuffix("/db/v1")
        request = {
            "store_id": store_id,
            "sequence": 1,
            "file_key_id": "disk-next",
            "field_key_id": "fields-next",
        }
        return requests.post(
            root + f"/admin/v1/raft/groups/{group}/replica-rotation",
            json=request,
            auth=admin,
            timeout=20,
        )

    # This error originates in the distributed runtime. The separately
    # compiled HTTP kernel must preserve both its status and its name.
    wrong_store = rotation_request(target, other)
    assert (wrong_store.status_code, wrong_store.text) == (
        409,
        "StoreRootEnrollmentChanged",
    )

    from managed_rotation_operation import RotationOperations

    operations = RotationOperations(cluster, route, name, policy, admin, lookup)

    def phase(voter=target):
        nonlocal last
        result = operations.phase(voter)
        report = operations.previous.get(voter, {})
        last = (voter, result, report.get("phase"), report.get("error"))
        return result

    cluster.rotation_gate_blocked_voter = other
    assert wait_until(phase, timeout_s=45) == "rotation_authorized", (
        last,
        cluster.debug_logs(),
    )
    assert cluster.rotation_gate_denied.wait(30), cluster.debug_logs()
    assert wait_until(
        lambda: cluster.rotation_ready_voters() == {leader}, timeout_s=15
    ), cluster.debug_logs()
    assert phase() == "rotation_authorized", (last, cluster.debug_logs())
    assert selection_bytes(target) == before
    assert read() == private_row

    # Kill the authorized target before both readiness replies can
    # arrive. Replay the same sequence against its reopened directories.
    target_process = cluster.data_procs[target - 4]
    target_process.kill()
    target_process.wait(timeout=10)
    cluster.rotation_gate_denied.clear()
    cluster.restart_crashed_node(metadata=False, index=target - 4)
    assert wait_until(phase, timeout_s=45) == "rotation_authorized", (
        last,
        cluster.debug_logs(),
    )
    assert cluster.rotation_gate_denied.wait(30), cluster.debug_logs()
    assert selection_bytes(target) == before
    assert wait_until(read, timeout_s=30) == private_row
    cluster.rotation_gate_blocked_voter = None
    assert wait_until(
        phase, ready_when=lambda value: value == "rotation_selected", timeout_s=90
    ), (last, cluster.debug_logs())
    assert cluster.rotation_ready_voters() == {leader, other}

    cut_terms = {}
    inventories = {}

    def reopen_successor(voter, previous):
        replica = replica_path(voter)
        selected = selection_bytes(voter)
        assert selected and selected != previous
        (primary,) = (replica / "cohort-rotation").glob("rotation-1-*/primary.aflite")
        assert primary.stat().st_size > 0
        assert_no_cleartext(replica, (private_row["notes"].encode(), marker.encode()))
        process = cluster.data_procs[voter - 4]
        process.kill()
        process.wait(timeout=10)
        cut_terms[voter], inventories[voter] = _audit_retained_rotation(
            cluster, replica, group, voter, policy, route
        )
        traffic = cluster.rotation_gate_traffic[voter]
        before_restart = len(traffic)
        cluster.withdraw_predecessor_wrappers(voter, policy, "disk-next", "fields-next")
        operations.stopped(voter, inventories[voter])
        cluster.restart_crashed_node(metadata=False, index=voter - 4)
        assert wait_until(
            lambda: phase(voter),
            ready_when=lambda value: value == "rotation_selected",
            timeout_s=45,
        ), (last, cluster.debug_logs())
        assert wait_until(
            lambda: any(
                (method, path, status) == ("POST", "/raft/v2/managed-cohort/batch", 202)
                for method, path, status, _ in traffic[before_restart:]
            ),
            timeout_s=30,
        ), cluster.debug_logs()
        assert selection_bytes(voter) == selected
        assert wait_until(read, timeout_s=30) == private_row, cluster.debug_logs()

    reopen_successor(target, before)

    # The remaining leader now needs the cold-opened successor to commit.
    other_process = cluster.data_procs[other - 4]
    other_process.kill()
    other_process.wait(timeout=10)
    private_row["visits"] = 4
    assert wait_until(insert, timeout_s=30), cluster.debug_logs()
    assert wait_until(read, timeout_s=30) == private_row, cluster.debug_logs()

    # The old follower missed the committed suffix. With the former
    # leader offline, only the rotated voter can win the new election.
    leader_process = cluster.data_procs[leader - 4]
    leader_process.kill()
    leader_process.wait(timeout=10)
    cluster.restart_crashed_node(metadata=False, index=other - 4)
    assert cluster.checkpoint_data_leader(group, offline=leader) == target
    assert wait_until(read, timeout_s=30) == private_row

    # Roll the remaining followers one at a time. A follower can only
    # enter rotation after the prior selection is confirmed and both
    # other voters can attest to the same applied prefix.
    cluster.restart_crashed_node(metadata=False, index=leader - 4)
    for voter in (other, leader):
        assert cluster.checkpoint_data_leader(group) == target
        cluster.require_checkpoint_prefix(
            group,
            target,
            minimum=written_index + 1,
            peers=(other, leader),
            timeout_s=45,
        )
        previous = selection_bytes(voter)
        assert wait_until(
            lambda: phase(voter),
            ready_when=lambda value: value == "rotation_selected",
            timeout_s=90,
        ), (voter, last, cluster.debug_logs())
        reopen_successor(voter, previous)
        private_row["visits"] += 1
        assert wait_until(insert, timeout_s=30), cluster.debug_logs()

    assert set(cluster.rotation_recovery_configs) == {0, 1, 2}
    voters = (target, other, leader)
    cluster.cold_restart_data_voters()
    assert _rotation_host(cluster) == host
    recovered_leader = cluster.checkpoint_data_leader(
        group, after_term=max(cut_terms.values())
    )
    assert wait_until(read, timeout_s=30) == private_row, cluster.debug_logs()
    for voter in voters:
        assert wait_until(
            lambda: phase(voter),
            ready_when=lambda value: value == "rotation_selected",
            timeout_s=45,
        ), (voter, last, cluster.debug_logs())
    # The first post-recovery write must reach the entire roster,
    # including the voter whose old wrappers were withdrawn last.
    prefix = cluster.require_checkpoint_prefix(
        group, recovered_leader, minimum=written_index + 1
    )
    private_row["visits"] += 1
    assert wait_until(insert, timeout_s=30), cluster.debug_logs()
    assert wait_until(read, timeout_s=30) == private_row, cluster.debug_logs()
    # Reports expose the durable applied watermark. Cross the 64-entry
    # flush interval with distinct proposals, not one 64-row batch.
    suffix_rows = 64
    for i in range(count, count + suffix_rows):
        row = {f"row-{i}": history(i)}
        assert wait_until(lambda row=row: insert(row), timeout_s=30), (
            cluster.debug_logs()
        )
    deadline = time.monotonic() + 45
    applied = {}

    def recovered_prefix():
        nonlocal applied
        applied = cluster.checkpoint_voter_indexes(group, deadline)
        return all(applied.get(voter, 0) > prefix for voter in voters)

    assert wait_until(recovered_prefix, timeout_s=45), (
        recovered_leader,
        prefix,
        applied,
        cluster.debug_logs(),
    )

    def check_history(lane):
        with requests.Session() as client:
            client.auth = (user, password)
            for i in range(lane, count + suffix_rows, 4):
                url = table_url + f"/documents/row-{i}"
                if i % batch_size == 0 or i in (count - 1, count + suffix_rows - 1):
                    public = _managed_document_get(
                        client, url, private_values=(marker,)
                    )
                    assert public.status_code == 200, (i, public.status_code)
                    assert public.json() == {"visits": i}
                recovered = _managed_document_get(
                    client, url, params={"decrypt": "true"}, private_values=(marker,)
                )
                assert recovered.status_code == 200, (i, recovered.status_code)
                assert recovered.json() == history(i), i

    with ThreadPoolExecutor(max_workers=4) as readers:
        for _ in readers.map(check_history, range(4)):
            pass
    assert cluster.checkpoint_data_leader(group) == recovered_leader

    # Exercise both the migrated prefix and the post-rotation suffix through
    # every ingress. A cold voter must not resurrect the former grant.
    def fetch(api, number, params):
        return _managed_document_get(
            requests,
            api + table_path + f"/documents/row-{number}",
            params=params,
            auth=(user, password),
            private_values=(marker,),
        )

    def check_access(allowed):
        for api in cluster.data_api_urls:
            for number in (0, count - 1, count + suffix_rows - 1):
                public = fetch(api, number, {})
                assert public.status_code == 200, (api, number, public.status_code)
                assert public.json() == {"visits": number}
                private = fetch(api, number, {"decrypt": "true"})
                if allowed:
                    assert private.status_code == 200 and private.json() == history(
                        number
                    )
                else:
                    assert private.status_code == 403, (
                        api,
                        number,
                        private.status_code,
                    )
                    assert marker not in private.text

    check_access(True)
    for membership in memberships:
        requests.delete(
            membership, auth=admin, params={"role": roles[2]}, timeout=10
        ).raise_for_status()
    check_access(False)

    receipts = {}

    def audit_recovered_roster():
        # Re-pin only the selected state after its committed suffix. All old
        # roots, captures, selectors and directory envelopes must still match
        # their original receipts. The active copies use successor-only rings.
        for copies in inventories.values():
            (selected,) = (item for item in copies if item["ref"] == "physical")
            path = Path(selected["path"])
            _, digest = _retained_tree_pin(
                path, path.rglob("*"), b"antfly/raft/retained-physical-generation/v1"
            )
            assert selected["sha256"] != digest
            selected["sha256"] = digest
        audit = audit_stopped_rotation(cluster, policy, inventories, recovered=True)
        for voter, copies in inventories.items():
            # Hash the independently reconciled cold inventory, including WAL
            # controls. Exclude the voter label so relabeling cannot make a
            # repeated inventory appear distinct.
            owner = f"{voter}/"
            pins = {
                ref.removeprefix(owner): row["expected_sha256"]
                for ref, row in audit.items()
                if ref.startswith(owner)
            }
            assert all(pins[item["ref"]] == item["sha256"] for item in copies)
            (state,) = (item for item in copies if item["ref"] == "ordinary-state")
            binding = state["managed_raft_binding"]
            assert binding["metadata_incarnation"] == cluster.catalog_incarnation
            capture = audit[owner + "capture"]
            assert capture["format"] == "raft_rotation_capture"
            assert capture["donor"] == voter and capture["group"] == group
            receipt = dict(
                **host,
                root_sha256=root_checkpoint_digest(binding["root_id"]),
                capture_sha256=pins["capture"],
                physical_sha256=pins["physical"],
                inventory_sha256=canonical_json_sha256(pins),
                cut=[
                    group,
                    voter,
                    capture["term"],
                    capture["index"],
                    prefix,
                    applied[voter],
                ],
            )
            receipt["receipt_sha256"] = canonical_json_sha256(receipt)
            receipts[voter] = receipt

    cluster.cold_restart_data_voters(before_start=audit_recovered_roster)
    cluster.checkpoint_data_leader(group)
    assert _rotation_host(cluster) == host
    check_access(False)
    for membership in memberships:
        requests.post(
            membership, auth=admin, json={"role": roles[2]}, timeout=10
        ).raise_for_status()
    check_access(True)

    # Report the audited cuts in rotation order only after the successor-only
    # roster has reopened and rechecked access. Never export key IDs or paths.
    for voter in voters:
        record_property("local_managed_rotation", json.dumps(receipts[voter]))


def _managed_sql_check(record_property, check):
    if (
        os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") == "1"
        and os.environ.get("ANTFLY_MANAGED_WIDE_JOIN") == "1"
    ):
        record_property("managed_sql_grant", check)


@pytest.mark.parametrize(
    "independent_roles", [False, True], ids=["shared-role", "separate-roles"]
)
def test_clustered_relational_column_replacement(
    managed_enrollment_cluster, independent_roles, record_property
):
    psycopg = pytest.importorskip("psycopg")
    cluster = managed_enrollment_cluster
    origin = cluster.current_metadata_worker_id()
    admin = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    writer = ("column_writer", secrets.token_hex(16))
    reader = ("column_reader", secrets.token_hex(16))
    target = {"database": "default", "namespace": "public", "table": "column_records"}
    role_names = ["column_read", "column_write", "column_decrypt"]
    if independent_roles:
        role_names.append("notes_decrypt")
    policy_id = secrets.token_hex(16)
    keyring_id = secrets.token_hex(16)

    def connect(auth):
        return psycopg.connect(
            host=cluster.host,
            port=cluster.pgwire_ports[origin - 1],
            user=auth[0],
            password=auth[1],
            dbname="default",
            autocommit=True,
            connect_timeout=10,
        )

    with connect(admin) as conn:
        for name in role_names:
            conn.execute(f"CREATE ROLE {name}")
    authority = wait_until(
        lambda: cluster.catalog_read(
            {"sql_authorization_read": {"role_names": role_names}}
        ),
        timeout_s=30,
    )
    assert authority is not None, cluster.debug_logs()
    assert [role["name"] for role in authority["roles"]] == role_names
    roles = [_binary_hex(role["instance"]) for role in authority["roles"]]
    decrypt_grants = (
        {"decrypt_roles": roles[2:]}
        if independent_roles
        else {"decrypt_role": roles[2]}
    )
    grants = json.dumps(
        dict(
            fields=["attachment", "notes"],
            read_role=roles[0],
            write_role=roles[1],
            **decrypt_grants,
        )
    )
    statement = (
        "CREATE TABLE column_records (visits BIGINT NOT NULL, notes BYTEA NOT NULL, attachment BYTEA NOT NULL) "
        f"WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{grants}', "
        f"antfly.primary_key_policy='{keyring_id}', antfly.enrollment_id='{policy_id}')"
    )
    enrollment = {
        "managed_table_enrollment_status": {
            "target": target,
            "policy_id": list(bytes.fromhex(policy_id)),
        }
    }
    if cluster.previous_metadata_package:
        with connect(admin) as conn, pytest.raises(psycopg.Error) as blocked:
            conn.execute(statement)
        assert blocked.value.sqlstate == "53300", str(blocked.value)
        assert "coordinated catalog publication" in str(blocked.value)
        assert cluster.catalog_read(enrollment) is None
        cluster.upgrade_metadata_follower(origin)
    with connect(admin) as conn:
        _reserve_enrollment_through_pgwire(conn, statement, policy_id)
    _write_keyring(cluster.primary_keyrings / f"{keyring_id}.json")
    if cluster.previous_data_package:
        progress = wait_until(
            lambda: cluster.catalog_read(
                {
                    "advance_managed_table": {
                        "enrollment": enrollment["managed_table_enrollment_status"]
                    }
                }
            ),
            timeout_s=30,
        )
        assert progress is not None and progress["enrollment"]["state"] == "reserved", (
            cluster.debug_logs()
        )
        for node in range(4, 7):
            assert not list(
                (cluster.root / f"data-{node}-replicas").glob(
                    "managed-tables/group-*/primary.aflite"
                )
            )
        cluster.upgrade_data_peer()
    status = wait_until(
        lambda: cluster.catalog_read(enrollment),
        ready_when=lambda value: value is not None and value["state"] == "published",
        timeout_s=120,
    )
    assert status is not None, cluster.debug_logs()

    for credentials, access in ((writer, "write"), (reader, "read")):
        requests.post(
            cluster.metadata_admin_urls[origin - 1]
            + f"/auth/v1/users/{credentials[0]}",
            auth=admin,
            json={
                "password": credentials[1],
                "initial_policies": [
                    {"resource_type": "table", "table_target": target, "type": access}
                ],
            },
            timeout=10,
        ).raise_for_status()
    # Prepare both application packets outside the managed write session.
    source_text = "import 雪 " + secrets.token_hex(16)
    source_bytes = b"column-import\x00\xff" + secrets.token_bytes(20)
    passphrase = secrets.token_hex(24)
    with connect(admin) as conn:
        for role, user in (
            (role_names[0], writer),
            (role_names[1], writer),
            (role_names[0], reader),
            (role_names[2], reader),
        ):
            conn.execute(f"GRANT {role} TO {user[0]}")
        text_packet, armored = conn.execute(
            "SELECT pgp_sym_encrypt(%s::text, %s::text, 'cipher-algo=aes256'), "
            "armor(pgp_sym_encrypt_bytea(%s::bytea, %s::text, 'cipher-algo=aes256'))",
            (source_text, passphrase, source_bytes, passphrase),
            binary=True,
            prepare=True,
        ).fetchone()

    row_key = "multi-fields"
    attachment_marker = b"column-attachment-" + secrets.token_bytes(20)
    notes_marker = b"column-notes-" + secrets.token_bytes(20)
    attachment = attachment_marker + bytes(34_000)
    lookup = {
        "target": target,
        "key_hex": row_key.encode().hex(),
        "require_serving": True,
    }
    readback = "SELECT notes, attachment, visits FROM column_records WHERE _id = %s"
    readback_filter = readback + " AND visits >= %s"
    public_filter = "SELECT visits FROM column_records WHERE _id = %s AND visits >= %s"
    url = cluster.metadata_public_urls[origin - 1] + "/sql"
    update = "UPDATE column_records SET notes = $1::bytea WHERE _id = $2"
    params = ["\\x" + (notes_marker + bytes(34_000)).hex(), row_key]

    def sql(action, ticket=None, *, statement=update, parameters=params):
        request = {"action": action}
        if ticket is not None:
            request["ticket"] = ticket
        return requests.post(
            url,
            auth=writer,
            json={
                "statement": statement,
                "parameters": parameters,
                "managed_write": request,
            },
            timeout=15,
        )

    with connect(writer) as writes, connect(reader) as reads:
        assert (
            writes.execute(
                "INSERT INTO column_records (_id, visits, notes, attachment) VALUES (%s, %s, %s, %s)",
                (row_key, 1, b"", attachment),
                prepare=True,
            ).statusmessage
            == "INSERT 0 1"
        )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            writes.execute(readback, (row_key,), prepare=True)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            writes.execute(readback_filter, (row_key, 2), prepare=True)
        assert (
            writes.execute(
                "UPDATE column_records SET notes = %s, visits = 2 WHERE _id = %s",
                (notes_marker, row_key),
                prepare=True,
            ).statusmessage
            == "UPDATE 1"
        )
        assert reads.execute(public_filter, (row_key, 2), prepare=True).fetchall() == [
            (2,)
        ]
        assert reads.execute(public_filter, (row_key, 3), prepare=True).fetchall() == []
        if independent_roles:
            attachment_select = "SELECT attachment FROM column_records WHERE _id = %s"
            notes_select = "SELECT notes FROM column_records WHERE _id = %s"
            assert reads.execute(
                attachment_select, (row_key,), prepare=True
            ).fetchall() == [(attachment,)]
            composite_conditions = (
                "JOIN column_records b ON a.attachment = b.attachment "
                "AND (b.notes = a.notes AND a.visits = b.visits)",
                "JOIN column_records b USING (attachment, notes, visits)",
                "NATURAL JOIN column_records b",
                "NATURAL JOIN public.column_records b",
            )

            def composite_rows(condition):
                return reads.execute(
                    "SELECT a._id, b._id FROM column_records a " + condition,
                    prepare=True,
                ).fetchall()

            for condition in composite_conditions:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    composite_rows(condition)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                reads.execute(
                    "SELECT attachment FROM column_records WHERE _id = %s AND notes = %s",
                    (row_key, notes_marker),
                    prepare=True,
                )
            # Only the IV or key depends on the withheld column.
            aes_iv = (
                "SELECT decrypt_iv(encrypt_iv(attachment, %s, notes, 'aes'), "
                "%s, notes, 'aes') FROM column_records WHERE _id = %s"
            )
            aes_key = (
                "SELECT decrypt(encrypt(notes, attachment, 'aes'), attachment, "
                "'aes') FROM column_records WHERE _id = %s"
            )
            test_key = bytes(range(32))

            def using_notes_iv():
                return reads.execute(
                    aes_iv, (test_key, test_key, row_key), binary=True, prepare=True
                ).fetchall()

            def using_attachment_key():
                return reads.execute(
                    aes_key, (row_key,), binary=True, prepare=True
                ).fetchall()

            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                using_notes_iv()
            for statement in (notes_select, readback):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    reads.execute(statement, (row_key,), prepare=True)
            with connect(admin) as conn:
                conn.execute(f"GRANT {role_names[3]} TO {reader[0]}")
            assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
                (notes_marker, attachment, 2)
            ]
            assert using_notes_iv() == [(attachment,)]
            assert using_attachment_key() == [(notes_marker,)]
            for condition in composite_conditions:
                assert composite_rows(condition) == [(row_key, row_key)]
            with connect(admin) as conn:
                conn.execute(f"REVOKE {role_names[2]} FROM {reader[0]}")
            for condition in composite_conditions:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    composite_rows(condition)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                using_attachment_key()
            for statement in (attachment_select, readback):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    reads.execute(statement, (row_key,), prepare=True)
            assert reads.execute(notes_select, (row_key,), prepare=True).fetchall() == [
                (notes_marker,)
            ]
            with connect(admin) as conn:
                conn.execute(f"GRANT {role_names[2]} TO {reader[0]}")
            assert using_notes_iv() == [(attachment,)]
            assert using_attachment_key() == [(notes_marker,)]
            for condition in composite_conditions:
                assert composite_rows(condition) == [(row_key, row_key)]
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (notes_marker, attachment, 2)
        ]
        assert reads.execute(
            readback_filter, (row_key, 2), prepare=True
        ).fetchall() == [(notes_marker, attachment, 2)]
        assert (
            reads.execute(readback_filter, (row_key, 3), prepare=True).fetchall() == []
        )
        for value, expected in ((notes_marker, [(notes_marker,)]), (b"miss", [])):
            assert (
                reads.execute(
                    "SELECT notes FROM column_records WHERE _id = %s AND notes = %s",
                    (row_key, value),
                    prepare=True,
                ).fetchall()
                == expected
            )
        assert reads.execute(
            "SELECT notes FROM column_records WHERE _id = %s AND notes IS NOT NULL",
            (row_key,),
            prepare=True,
        ).fetchall() == [(notes_marker,)]
        secondary = reads.execute(
            "SELECT attachment FROM column_records WHERE _id = %s",
            (row_key,),
            prepare=True,
        )
        assert secondary.fetchall() == [(attachment,)]

        # Writers can transform supplied values without reading an existing
        # protected cell. A ticket replay must not overwrite the next write.
        import_text = (
            "UPDATE column_records SET notes = "
            "convert_to(pgp_sym_decrypt(%s::bytea, %s::text), 'UTF8') WHERE _id = %s"
        )
        wrong_password = secrets.token_hex(24)
        with pytest.raises(psycopg.Error) as rejected:
            writes.execute(
                import_text, (text_packet, wrong_password, row_key), prepare=True
            )
        assert rejected.value.sqlstate == "39000"
        assert wrong_password not in str(rejected.value)
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (notes_marker, attachment, 2)
        ]
        assert (
            writes.execute(
                import_text, (text_packet, passphrase, row_key), prepare=True
            ).statusmessage
            == "UPDATE 1"
        )
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (source_text.encode(), attachment, 2)
        ]

        import_binary = (
            "UPDATE column_records SET notes = "
            "pgp_sym_decrypt_bytea(dearmor($1::text), $2::text, 'cipher-algo=aes256') "
            "WHERE _id = $3"
        )
        digest_statement = (
            "UPDATE column_records SET notes = digest($1::bytea, 'sha256') "
            "WHERE _id = $2"
        )

        def tracked_update(statement, parameters):
            """Prepare once and reuse the same operation ticket on every call."""

            def submit(action, ticket=None):
                response = sql(
                    action, ticket, statement=statement, parameters=parameters
                )
                assert response.status_code == 200, response.text
                return response.json()

            token = submit("prepare")["managed_write"]["ticket"]

            def execute():
                assert submit("execute", token)["rows_affected"] == 1

            return execute

        # A write-only principal may supply all three inputs. Check the
        # direct map and ensure replay cannot overwrite a later import.
        marker = secrets.token_hex(16).encode()
        original = marker + b"\xa1\xa9"
        transcoded = marker + b"\xa5\x8a"
        convert_write = tracked_update(
            "UPDATE column_records SET notes = "
            "convert($1::bytea, $2::text, $3::text) WHERE _id = $4",
            ["\\x" + original.hex(), "LATIN2", "WIN1250", row_key],
        )
        convert_write()
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (transcoded, attachment, 2)
        ]
        import_write = tracked_update(import_binary, [armored, passphrase, row_key])
        import_write()
        convert_write()
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (source_bytes, attachment, 2)
        ]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            writes.execute(readback, (row_key,), prepare=True)
        digest_write = tracked_update(
            digest_statement, ["\\x" + notes_marker.hex(), row_key]
        )
        digest_write()
        import_write()
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (hashlib.sha256(notes_marker).digest(), attachment, 2)
        ]
        secret = secrets.token_bytes(32)
        assert (
            writes.execute(
                "UPDATE column_records SET notes = "
                "hmac(convert_to(%s::text, 'UTF8'), %s::bytea, 'sha256') "
                "WHERE _id = %s",
                ("private 雪", secret, row_key),
                prepare=True,
            ).statusmessage
            == "UPDATE 1"
        )
        digest_write()
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (hmac.digest(secret, "private 雪".encode(), "sha256"), attachment, 2)
        ]
        assert (
            writes.execute(
                "UPDATE column_records SET notes = %s WHERE _id = %s",
                (notes_marker, row_key),
                prepare=True,
            ).statusmessage
            == "UPDATE 1"
        )

        prepared = sql("prepare")
        assert prepared.status_code == 200, prepared.text
        ticket = prepared.json()["managed_write"]["ticket"]

        def execute_until_acknowledged():
            response = sql("execute", ticket)
            if response.status_code in (503, 504) or (
                response.status_code == 409 and response.json().get("code") == "40003"
            ):
                return None
            return response

        for _ in range(2):
            rejected = wait_until(
                execute_until_acknowledged,
                timeout_s=20,
                interval_s=0.25,
                ready_when=lambda response: response is not None,
            )
            assert rejected is not None, cluster.debug_logs()
            assert rejected.status_code == 400 and rejected.json()["code"] == "54000", (
                rejected.text
            )
        decision = sql("observe", ticket)
        assert decision.status_code == 200, decision.text
        assert decision.json()["managed_write"]["outcome"] == "value_too_large"
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (notes_marker, attachment, 2)
        ]

        # Sign the owner probes at the current grant revision, after
        # the separate-role case has revoked and restored membership.
        route = wait_until(
            lambda: cluster.catalog_read(
                {
                    "managed_table_point_route": {
                        **lookup,
                        "include_data_urls": True,
                        "include_grant_authority": True,
                    }
                }
            ),
            timeout_s=30,
        )
        assert route is not None, cluster.debug_logs()
        index = wait_until(
            lambda: cluster.managed_row_leader(route, lookup),
            timeout_s=20,
            ready_when=lambda value: value is not None,
        )
        assert index is not None, cluster.debug_logs()

        def check_projection(expected_attachment):
            for field, expected in (
                ("notes", notes_marker),
                ("attachment", expected_attachment),
            ):
                assert reads.execute(
                    f"SELECT {field} FROM column_records WHERE _id = %s",
                    (row_key,),
                    prepare=True,
                ).fetchall() == [(expected,)]
            assert reads.execute(
                "SELECT notes FROM column_records WHERE _id >= %s AND _id <= %s",
                (row_key, row_key),
                prepare=True,
            ).fetchall() == [(notes_marker,)]

        check_projection(attachment)
        _managed_sql_check(
            record_property, "separate-roles" if independent_roles else "shared-role"
        )
        _managed_sql_check(record_property, "openpgp-import-replay")
        # Give the reader both roles. Only the signed mask should limit
        # which protected bytes leave the owner, before SQL sees the row.
        for mask, name, value in (
            (2, b"notes", notes_marker),
            (1, b"attachment", attachment),
        ):
            response = requests.post(
                cluster.data_api_urls[index].removesuffix("/db/v1")
                + "/internal/v1/managed/point-read-v1",
                headers=internal_service_headers(),
                json={
                    "lookup": lookup,
                    "expected": route["range"],
                    "grant": cluster.managed_relational_grant(
                        route, "read", projection=mask
                    ),
                    "decrypt": True,
                },
                timeout=5,
            )
            assert response.status_code == 200, response.status_code
            magic, size, private_size, version = struct.unpack_from(
                ">8sIIQ", response.content
            )
            assert magic == b"AFMREAD2" and version > 0
            assert json.loads(response.content[24 : 24 + size]) == {"visits": 2}
            frame = b"AFPC1" + struct.pack(">BH", len(name), len(value)) + name + value
            assert private_size == len(frame)
            assert response.content[24 + size :] == frame

        leader = cluster.data_procs[index]
        leader.kill()
        leader.wait(timeout=10)

        def read_from_successor():
            try:
                return reads.execute(readback, (row_key,), prepare=True).fetchall()
            except (
                # The first SELECT can exhaust its own read deadline while
                # the voters elect a leader. Mutations are never retried here.
                psycopg.errors.QueryCanceled,
                psycopg.errors.TooManyConnections,
                psycopg.errors.StatementCompletionUnknown,
            ):
                return None

        recovered = wait_until(read_from_successor, timeout_s=20, interval_s=0.25)
        assert recovered == [(notes_marker, attachment, 2)], cluster.debug_logs()
        check_projection(attachment)
        assert reads.execute(public_filter, (row_key, 2), prepare=True).fetchall() == [
            (2,)
        ]
        assert reads.execute(public_filter, (row_key, 3), prepare=True).fetchall() == []
        assert (
            sql("observe", ticket).json()["managed_write"]
            == decision.json()["managed_write"]
        )
        assert (
            writes.execute(
                "UPDATE column_records SET attachment = %s WHERE _id = %s",
                (b"", row_key),
                prepare=True,
            ).statusmessage
            == "UPDATE 1"
        )
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (notes_marker, b"", 2)
        ]
        cluster.restart_crashed_node(metadata=False, index=index)
        assert reads.execute(readback, (row_key,), prepare=True).fetchall() == [
            (notes_marker, b"", 2)
        ]

        cluster.cold_restart_data_voters()
        assert wait_until(read_from_successor, timeout_s=45, interval_s=0.25) == [
            (notes_marker, b"", 2)
        ], cluster.debug_logs()
        check_projection(b"")
        cold_decision = sql("observe", ticket)
        assert cold_decision.status_code == 200, cold_decision.text
        assert cold_decision.json()["managed_write"] == decision.json()["managed_write"]
        _managed_sql_check(record_property, "cold-reopen")

        # Leave the prepared statements on the original connection. Even an
        # empty attachment requires its grant after the owner has reopened.
        with connect(admin) as control:
            control.execute(f"REVOKE {role_names[2]} FROM {reader[0]}")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            reads.execute(readback, (row_key,), prepare=True)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            reads.execute(
                "SELECT attachment FROM column_records WHERE _id = %s",
                (row_key,),
                prepare=True,
            )
        notes_query = "SELECT notes FROM column_records WHERE _id = %s"
        if independent_roles:
            assert reads.execute(notes_query, (row_key,), prepare=True).fetchall() == [
                (notes_marker,)
            ]
            with connect(admin) as control:
                control.execute(f"REVOKE {role_names[3]} FROM {reader[0]}")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            reads.execute(notes_query, (row_key,), prepare=True)
        _managed_sql_check(record_property, "decrypt-revoked")
        assert reads.execute(public_filter, (row_key, 2), prepare=True).fetchall() == [
            (2,)
        ]
        _managed_sql_check(record_property, "public-retained")

    for node in range(4, 7):
        path = cluster.root / f"data-{node}-replicas"
        assert_no_cleartext(
            path,
            (
                notes_marker,
                attachment_marker,
                source_text.encode(),
                source_bytes,
                original,
                transcoded,
                base64.b64encode(original),
                base64.b64encode(transcoded),
                passphrase.encode(),
                wrong_password.encode(),
                base64.b64encode(notes_marker),
                base64.b64encode(attachment_marker),
                base64.b64encode(source_text.encode()),
                base64.b64encode(source_bytes),
            ),
        )
    _managed_sql_check(record_property, "import-markers-absent")


def _verified_managed_write(
    writer, statement, params, *, tag="UPDATE 1", reconnect=None
):
    """Require the expected durable receipt even if pgwire loses the completion tag."""
    result = _execute_managed_write(
        writer, statement, params, tag=tag, reconnect=reconnect
    )
    return int(result["index"])


def _execute_managed_write(
    writer,
    statement,
    params,
    *,
    tag,
    reconnect=None,
    prepared_ticket=None,
    prior_receipt=None,
):
    """Reconcile interrupted submissions before permitting another EXECUTE.

    Callers supplying a prepared ticket explicitly observe it after the
    acknowledgement, sometimes across a transfer. Return None on that path
    to keep the failure injection between acknowledgement and observation.
    """
    reusable = prepared_ticket is not None
    assert prior_receipt is None or reusable
    psycopg = pytest.importorskip("psycopg")
    expected_outcome = {
        "INSERT 0 1": "applied",
        "UPDATE 1": "applied",
        "DELETE 1": "applied",
        "DELETE 0": "no_match",
    }[tag]

    attempts = {"PREPARE": 0, "EXECUTE": 0, "OBSERVE": 0}
    retryable = ambiguous = unknown = disconnects = 0
    refusals = Counter()

    def command(prefix):
        attempts[prefix.split()[0]] += 1
        # Keep the supplied ticket's named plans alive across failover.
        # For the catch-up suffix only PREPARE is reusable. Caching plans
        # for every unique ticket would exhaust the 64-statement limit.
        return writer.execute(
            f"MANAGED WRITE {prefix} {statement}",
            params,
            prepare=reusable or prefix == "PREPARE",
        )

    def receipt(prefix):
        nonlocal retryable, writer, disconnects
        try:
            cursor = command(prefix)
        except psycopg.errors.SerializationFailure as error:
            # A scope conflict is terminal for this session. Only the
            # autocommit fixture can restore the same database and principal
            # on a fresh connection. Restart just this read, never EXECUTE.
            if (
                reconnect is None
                or writer.autocommit is not True
                or disconnects >= 2
                or error.diag.message_primary
                != "The SQL connection scope or setting overlay changed during this request. "
                "Refresh the connection and retry only after checking the prior request outcome."
            ):
                raise
            refusals["scope"] += 1
            disconnects += 1
            writer = reconnect()
            return None
        except psycopg.errors.QueryCanceled:
            # PREPARE and OBSERVE only read authority and receipts. The
            # fixture sends no CancelRequest, so retry this read on expiry.
            refusals["deadline"] += 1
            retryable += 1
            return None
        except psycopg.errors.StatementCompletionUnknown:
            # The session journal can lose the completion of a read too.
            # Reissue only that read. It cannot establish an absent write.
            refusals["read_completion"] += 1
            retryable += 1
            return None
        assert cursor.description[0].name == "managed_write"
        (row,) = cursor.fetchall()
        return json.loads(row[0])

    def available(fn):
        nonlocal retryable, writer, disconnects
        try:
            return fn()
        except psycopg.errors.TooManyConnections as error:
            if (
                json.loads(error.diag.message_detail or "{}").get("retryable")
                is not True
            ):
                raise
            refusals[_managed_read_refusal(error)] += 1
            retryable += 1
            return None
        except psycopg.OperationalError as error:
            # Only a broken transport without a server SQLSTATE can use
            # this path. The new connection must have the same principal.
            # Returning None for EXECUTE forces OBSERVE on the original
            # ticket before any further submission, even across reconnects.
            if (
                reconnect is None
                or error.sqlstate is not None
                or not writer.broken
                or disconnects >= 2
            ):
                raise
            disconnects += 1
            writer = reconnect()
            return None

    max_submissions = 3
    ticket = prepared_ticket
    if ticket is None:
        prepared = _poll_managed_receipt(lambda: available(lambda: receipt("PREPARE")))
        assert prepared and prepared["state"] == "prepared", dict(refusals)
        ticket = prepared["ticket"]

    def observe():
        nonlocal unknown
        result = available(lambda: receipt(f"OBSERVE '{ticket}'"))
        if result is not None and result["state"] == "unknown":
            unknown += 1
            # A replay may have been committed before failover. Once we
            # have its receipt, an inconclusive read can only be retried.
            if (
                acknowledged
                or prior_receipt is not None
                or attempts["EXECUTE"] >= max_submissions
            ):
                return None
        return result

    for _ in range(max_submissions):
        acknowledged = False
        try:
            cursor = available(lambda: command(f"EXECUTE '{ticket}'"))
            if cursor is not None:
                assert cursor.statusmessage == tag
                if reusable:
                    return None
                acknowledged = True
        except (
            psycopg.errors.StatementCompletionUnknown,
            psycopg.errors.QueryCanceled,
        ):
            ambiguous += 1
        result = _poll_managed_receipt(observe)
        if result is None:
            break
        if result["state"] == "unknown":
            # Only an actual unknown receipt permits another attempt with
            # this same ticket. Failed reads never authorize re-execution.
            time.sleep(0.25)
            continue
        assert (
            result["state"] == "committed" and result["outcome"] == expected_outcome
        ), result
        assert int(result["term"]) > 0 and int(result["index"]) > 0
        if prior_receipt is not None:
            assert result == prior_receipt
        return result

    raise AssertionError(
        f"managed write did not yield a committed receipt {attempts=} "
        f"{retryable=} {ambiguous=} {acknowledged=} {unknown=} {disconnects=} "
        f"refusals={dict(refusals)}"
    )


@pytest.mark.parametrize(
    "statement,params,tag,outcome",
    [
        (
            "UPDATE range_records SET visits = %s WHERE _id = %s",
            (5, "z-upper"),
            "UPDATE 1",
            "applied",
        ),
        (
            "DELETE FROM enrolled_records WHERE _id = %s",
            ("pgwire-visit",),
            "DELETE 1",
            "applied",
        ),
        (
            "DELETE FROM enrolled_records WHERE _id = %s",
            ("pgwire-visit",),
            "DELETE 0",
            "no_match",
        ),
        (
            "INSERT INTO enrolled_records (_id, visits, notes) VALUES (%s, %s, %s)",
            ("checkpoint-after-restore", 31, b"notes"),
            "INSERT 0 1",
            "applied",
        ),
    ],
)
def test_managed_update_ticket_recovery(monkeypatch, statement, params, tag, outcome):
    """Script lost replies and terminal outcomes independently of election timing."""
    psycopg = pytest.importorskip("psycopg")

    def receipt(state, **fields):
        cursor = Mock()
        cursor.description = [Mock()]
        cursor.description[0].name = "managed_write"
        cursor.fetchall.return_value = [(json.dumps({"state": state, **fields}),)]
        return cursor

    now = 0.0

    def advance(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "sleep", advance)

    def run(steps, error=None, *, statement_seconds=0, supplied=False, prior=None):
        writer = Mock()
        responses = iter(steps)

        def execute(*args, **kwargs):
            advance(statement_seconds)
            _, result = next(responses)
            if isinstance(result, Exception):
                raise result
            return result

        writer.execute.side_effect = execute

        def submit():
            if supplied:
                return _execute_managed_write(
                    writer,
                    statement,
                    params,
                    tag=tag,
                    prepared_ticket="original",
                    prior_receipt=prior,
                )
            return _verified_managed_write(writer, statement, params, tag=tag)

        if error is not None:
            with pytest.raises(error):
                submit()
        elif supplied:
            assert submit() == (original if steps[-1] == committed else None)
        else:
            assert submit() == 7
        assert writer.execute.call_args_list == [
            call(
                f"MANAGED WRITE {prefix} {statement}",
                params,
                prepare=supplied or prefix == "PREPARE",
            )
            for prefix, _ in steps
        ]

    prepare = ("PREPARE", receipt("prepared", ticket="original"))
    lost = ("EXECUTE 'original'", psycopg.errors.StatementCompletionUnknown())
    acknowledged = ("EXECUTE 'original'", Mock(statusmessage=tag))
    observe = "OBSERVE 'original'"
    unknown = (observe, receipt("unknown"))
    committed = (observe, receipt("committed", outcome=outcome, term="3", index="7"))
    original = {"state": "committed", "outcome": outcome, "term": "3", "index": "7"}
    # An acknowledged first submission leaves the transfer point intact.
    # Losing a whole statement deadline on EXECUTE still permits OBSERVE.
    run([acknowledged], supplied=True)
    run([lost, committed], supplied=True, statement_seconds=30)
    run([lost, unknown, acknowledged], supplied=True)
    # A previously committed ticket is read-only after a lost replay,
    # even if a recovering voter temporarily cannot find the receipt.
    run([lost, unknown, committed], supplied=True, prior=original, statement_seconds=30)
    run(
        [lost, (observe, receipt("committed", outcome=outcome, term="3", index="8"))],
        AssertionError,
        supplied=True,
        prior=original,
    )
    # Lose the connection after submission and again during reconciliation.
    # The replacement sessions can only inspect the retained original ticket.
    disconnected = psycopg.OperationalError("connection lost")
    first, second, third = Mock(broken=True), Mock(broken=True), Mock(broken=False)
    first.execute.side_effect = [prepare[1], disconnected]
    second.execute.side_effect = disconnected
    third.execute.return_value = committed[1]
    reopen = Mock(side_effect=[second, third])
    recovered = _verified_managed_write(
        first, statement, params, tag=tag, reconnect=reopen
    )
    assert recovered == 7
    assert reopen.call_count == 2
    assert first.execute.call_count == 2
    for connection in (second, third):
        connection.execute.assert_called_once_with(
            f"MANAGED WRITE {observe} {statement}", params, prepare=False
        )

    class ScopeChanged(psycopg.errors.SerializationFailure):
        diag = Mock(
            message_primary=(
                "The SQL connection scope or setting overlay changed during this request. "
                "Refresh the connection and retry only after checking the prior request outcome."
            ),
            message_detail='{"retryable":false}',
        )

    # The first read has no ticket yet. After a lost EXECUTE, the fresh
    # session can only inspect the original ticket.
    first, second, third = (Mock(autocommit=True) for _ in range(3))
    first.execute.side_effect = ScopeChanged()
    second.execute.side_effect = [prepare[1], lost[1], ScopeChanged()]
    third.execute.return_value = committed[1]
    reopen = Mock(side_effect=[second, third])
    assert (
        _verified_managed_write(first, statement, params, tag=tag, reconnect=reopen)
        == 7
    )
    assert reopen.call_count == 2
    first.execute.assert_called_once_with(
        f"MANAGED WRITE PREPARE {statement}", params, prepare=True
    )
    assert second.execute.call_args_list == [
        call(f"MANAGED WRITE PREPARE {statement}", params, prepare=True),
        call(f"MANAGED WRITE EXECUTE 'original' {statement}", params, prepare=False),
        call(f"MANAGED WRITE {observe} {statement}", params, prepare=False),
    ]
    third.execute.assert_called_once_with(
        f"MANAGED WRITE {observe} {statement}", params, prepare=False
    )
    for autocommit, steps in (
        (True, [psycopg.errors.SerializationFailure()]),
        (False, [ScopeChanged()]),
        (True, [prepare[1], ScopeChanged()]),
    ):
        writer = Mock(autocommit=autocommit)
        writer.execute.side_effect = steps
        reopen = Mock()
        with pytest.raises(psycopg.errors.SerializationFailure):
            _verified_managed_write(
                writer, statement, params, tag=tag, reconnect=reopen
            )
        reopen.assert_not_called()
    run([("PREPARE", ScopeChanged())], ScopeChanged)
    # A typed rejection or a failure on a live connection cannot be
    # reinterpreted as a missing reply.
    for broken, failure in (
        (False, disconnected),
        (True, psycopg.errors.AdminShutdown()),
    ):
        writer = Mock(broken=broken)
        writer.execute.side_effect = [prepare[1], failure]
        reopen = Mock()
        with pytest.raises(type(failure)):
            _verified_managed_write(
                writer, statement, params, tag=tag, reconnect=reopen
            )
        reopen.assert_not_called()
    read_deadline = psycopg.errors.QueryCanceled()
    run(
        [("PREPARE", read_deadline), prepare, lost, (observe, read_deadline), committed]
    )
    run([prepare, acknowledged, (observe, read_deadline), committed])
    run([prepare, ("EXECUTE 'original'", psycopg.errors.QueryCanceled()), committed])
    interrupted_read = psycopg.errors.StatementCompletionUnknown()
    run([prepare, acknowledged, (observe, interrupted_read), committed])
    run(
        [
            ("PREPARE", interrupted_read),
            prepare,
            lost,
            (observe, interrupted_read),
            committed,
        ]
    )
    run(
        [
            prepare,
            ("EXECUTE 'original'", psycopg.errors.QueryCanceled()),
            unknown,
            acknowledged,
            committed,
        ]
    )

    class AdmissionBusy(psycopg.errors.TooManyConnections):
        diag = Mock(message_detail='{"retryable":true}')

    run([prepare, ("EXECUTE 'original'", AdmissionBusy()), committed])
    run([prepare, acknowledged, (observe, AdmissionBusy()), unknown, committed])
    run([prepare, lost, (observe, AdmissionBusy()), unknown, acknowledged, committed])
    run(
        [prepare, lost, (observe, psycopg.errors.InternalError_())],
        psycopg.errors.InternalError_,
    )
    run([prepare, lost, committed])
    # A real catch-up lost a completion and observed unknown after the
    # two statements consumed more than one statement's deadline together.
    run([prepare, lost, unknown, acknowledged, committed], statement_seconds=21)
    run([prepare, acknowledged, unknown, committed])
    run(
        [prepare, lost, (observe, read_deadline), (observe, read_deadline)],
        AssertionError,
        statement_seconds=21,
    )
    run(
        [prepare, lost, unknown, lost, unknown, lost, unknown, unknown],
        AssertionError,
        statement_seconds=21,
    )
    mismatch = "applied" if outcome == "no_match" else "no_match"
    for rejected in (
        receipt("expired"),
        receipt("intent_conflict"),
        receipt("committed", outcome=mismatch, term="3", index="7"),
    ):
        run([prepare, lost, (observe, rejected)], AssertionError)
    run(
        [prepare, lost, (observe, psycopg.errors.InsufficientPrivilege())],
        psycopg.errors.InsufficientPrivilege,
    )


def test_checkpoint_suffix_reuses_only_the_ticket_request():
    """Keep the post-transfer writer alive across a durable watermark."""
    pytest.importorskip("psycopg")
    writer = Mock()
    receipt = Mock(description=[Mock()])
    receipt.description[0].name = "managed_write"
    applied = Mock(statusmessage="INSERT 0 1")
    named = set()
    statement = "INSERT INTO enrolled_records (_id, visits, notes) VALUES (%s, %s, %s)"

    def execute(sql, params, *, prepare):
        if prepare:
            named.add(sql)
        key = params[0]
        if sql == f"MANAGED WRITE EXECUTE '{key}' {statement}":
            return applied
        if sql == f"MANAGED WRITE PREPARE {statement}":
            result = {"state": "prepared", "ticket": key}
        else:
            assert sql == f"MANAGED WRITE OBSERVE '{key}' {statement}"
            result = {"state": "committed", "outcome": "applied", "term": 3, "index": 7}
        receipt.fetchall.return_value = [(json.dumps(result),)]
        return receipt

    writer.execute.side_effect = execute
    for i in range(65):
        assert (
            _verified_managed_write(
                writer, statement, (f"row-{i}", 31, b"notes"), tag="INSERT 0 1"
            )
            == 7
        )
    assert named == {f"MANAGED WRITE PREPARE {statement}"}


def _change_reader_grant_once(execute, snapshot, before, index, *, grant):
    """Observe exactly one role transition, including a lost acknowledgement."""
    psycopg = pytest.importorskip("psycopg")
    role = before["roles"][index]
    assert len(before["objects"]) == len(before["roles"])
    expected = list(before["inherited"])
    assert (role in expected) != grant
    if grant:
        expected.append(role)
    else:
        expected.remove(role)

    def changed():
        after = snapshot()
        if after is None or after["revision"] <= before["revision"]:
            return None
        assert after["incarnation"] == before["incarnation"]
        assert after["roles"] == before["roles"]
        for i, (old, new) in enumerate(
            zip(before["objects"], after["objects"], strict=True)
        ):
            assert old["scope"] == new["scope"] == {"role": before["roles"][i]["id"]}
            assert new["generation"] == old["generation"] + int(i == index)
        assert sorted(after["inherited"], key=lambda r: r["id"]) == sorted(
            expected, key=lambda r: r["id"]
        )
        return after

    try:
        execute()
    except psycopg.errors.StatementCompletionUnknown as exc:
        # A DDL recovery receipt has its own resolution protocol. Only the
        # generic receipt-less 40003 may use this fixture's isolated catalog.
        detail = json.loads(exc.diag.message_detail or "{}")
        if (
            not isinstance(detail, dict)
            or detail.keys() != {"retryable"}
            or detail["retryable"] is not False
        ):
            raise
        observed = wait_until(changed, timeout_s=15, interval_s=0.25)
        if observed is None:
            raise
        return observed
    observed = wait_until(changed, timeout_s=15, interval_s=0.25)
    assert observed is not None, "reader role revision did not advance"
    return observed


@pytest.mark.parametrize(
    "case",
    [
        "applied",
        "revoked",
        "stale",
        "other-user",
        "replaced",
        "twice",
        "receipt",
        "malformed",
        "missing-objects",
    ],
)
def test_reader_grant_reconciles_only_the_original_transition(monkeypatch, case):
    psycopg = pytest.importorskip("psycopg")
    role = {"id": 5, "name": "read", "instance": [2] * 16}
    obj = {"scope": {"role": 5}, "generation": 3}
    old = {
        "revision": 9,
        "incarnation": [1] * 16,
        "roles": [role],
        "objects": [obj],
        "inherited": [role] if case == "revoked" else [],
    }
    new = {
        **old,
        "revision": 10,
        "objects": [{**obj, "generation": 5 if case == "twice" else 4}],
        "inherited": [] if case in ("revoked", "other-user") else [role],
    }
    if case == "replaced":
        new["roles"] = [{**role, "instance": [3] * 16}]
    if case == "missing-objects":
        old["objects"] = new["objects"] = []

    class Lost(psycopg.errors.StatementCompletionUnknown):
        diag = Mock(
            message_detail={
                "receipt": '{"retryable":false,"recovery_token":"pending"}',
                "malformed": '{"retryable":0}',
            }.get(case, '{"retryable":false}')
        )

    monkeypatch.setattr(sys.modules[__name__], "wait_until", lambda fn, **kw: fn())
    execute = Mock(side_effect=Lost())
    read = Mock(return_value=old if case == "stale" else new)

    def change():
        return _change_reader_grant_once(execute, read, old, 0, grant=case != "revoked")

    if case in ("applied", "revoked"):
        assert change() == new
    elif case in ("stale", "receipt", "malformed"):
        with pytest.raises(Lost):
            change()
    else:
        with pytest.raises(AssertionError):
            change()
    if case == "missing-objects":
        execute.assert_not_called()
    else:
        execute.assert_called_once_with()
    assert read.call_count == (
        0 if case in ("receipt", "malformed", "missing-objects") else 1
    )


def _managed_select(connection, statement, *args, **kwargs):
    # A guard against accidentally routing a write through the fixture's
    # read path. These are fixed SQL templates with separately bound values.
    if not statement.startswith(
        ("SELECT ", "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) SELECT ")
    ) or re.search(r";|\b(?:INTO|UPDATE|DELETE|INSERT|MERGE|CALL)\b", statement, re.I):
        raise ValueError("expected one buffered SELECT or its plan")
    return connection.execute(statement, *args, **kwargs)


def _managed_buffered_read(
    cluster, connection, query, *args, after_election=False, **kwargs
):
    """Run a single positive buffered read, never a sequence of assertions."""
    psycopg = pytest.importorskip("psycopg")
    idle = psycopg.pq.TransactionStatus.IDLE
    # A command can leave a transaction idle. Check both sides of the call.
    if not connection.autocommit or connection.info.transaction_status != idle:
        return query(*args, **kwargs)
    offsets = _managed_log_offsets(cluster)
    started = time.monotonic()
    # Independent owners can still be electing after the first route is
    # available. Outside that drill, allow only two short retries.
    deadline = started + (30 if after_election else 20)
    limit = 30 if after_election else 3
    attempts = 0
    while True:
        attempts += 1
        try:
            result = query(*args, **kwargs)
        except psycopg.errors.QueryCanceled as exc:
            # Preserve bounded diagnostics before teardown detaches the volume.
            exc.add_note(
                f"{query.__name__} canceled on attempt {attempts} after "
                f"{time.monotonic() - started:.1f}s, diagnostics={_managed_error_classes(offsets)}"
            )
            raise
        except psycopg.errors.TooManyConnections as exc:
            if not _idle_managed_read_refusal(connection, exc):
                raise
            delay = 1 if after_election else 0.25 * attempts
            if attempts < limit and time.monotonic() + delay < deadline:
                time.sleep(delay)
                if (
                    time.monotonic() < deadline
                    and connection.autocommit
                    and connection.info.transaction_status == idle
                ):
                    continue
            exc.add_note(
                f"{query.__name__} failed after {attempts} attempts in "
                f"{time.monotonic() - started:.1f}s, diagnostics={_managed_error_classes(offsets)}"
            )
            raise
        if attempts > 1:
            print(
                f"Managed read {query.__name__} took {attempts} attempts "
                f"({after_election=}), diagnostics={_managed_error_classes(offsets)}"
            )
        return result


@pytest.mark.parametrize("after_election", [False, True])
def test_managed_buffered_read_retries_only_one_idle_refused_statement(
    monkeypatch, after_election
):
    psycopg = pytest.importorskip("psycopg")
    cluster = Mock(metadata_log_paths=(), data_log_paths=())
    conn = Mock(autocommit=True)
    conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    message = (
        "A consistent SQL statement read is temporarily unavailable. "
        "Retry the complete statement after a bounded delay."
    )

    class Refused(psycopg.errors.TooManyConnections):
        def __init__(self, detail='{"retryable":true}', primary=message):
            super().__init__()
            self._diagnostic = Mock(message_primary=primary, message_detail=detail)

        @property
        def diag(self):
            return self._diagnostic

    now = 0.0

    def advance(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "sleep", advance)

    def read(param, *, prepare=True):
        return conn.execute("SELECT %s", (param,), prepare=prepare)

    def run(query, *args, **kwargs):
        return _managed_buffered_read(
            cluster, conn, query, *args, after_election=after_election, **kwargs
        )

    conn.execute.side_effect = [None, Refused(), []]
    assert run(read, 1) is None
    assert run(read, 2, prepare=False) == []
    assert conn.execute.call_args_list == [
        call("SELECT %s", (1,), prepare=True),
        call("SELECT %s", (2,), prepare=False),
        call("SELECT %s", (2,), prepare=False),
    ]
    assert now == (1 if after_election else 0.25)

    for error in (
        Refused(primary="SQL execution capacity is temporarily exhausted."),
        Refused('{"retryable":true,"rows":[]}'),
        Refused('{"retryable":true,"transaction_id":"pending"}'),
        Refused('{"retryable":false}'),
        Refused('{"retryable":1}'),
        Refused("{}"),
        Refused("truncated"),
        psycopg.errors.QueryCanceled(),
        psycopg.errors.InsufficientPrivilege(),
        psycopg.errors.StatementCompletionUnknown(),
        AssertionError(),
    ):
        conn.execute.reset_mock()
        conn.execute.side_effect = [error, []]
        with pytest.raises(type(error)) as caught:
            run(read, 3)
        assert caught.value is error
        conn.execute.assert_called_once_with("SELECT %s", (3,), prepare=True)

    # A grant can disappear during the wait. The new denial must surface.
    conn.execute.reset_mock()
    conn.execute.side_effect = [Refused(), psycopg.errors.InsufficientPrivilege(), []]
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        run(read, 3)
    assert conn.execute.call_count == 2

    for autocommit, status in (
        (False, psycopg.pq.TransactionStatus.IDLE),
        (True, psycopg.pq.TransactionStatus.INTRANS),
    ):
        conn.autocommit = autocommit
        conn.info.transaction_status = status
        conn.execute.reset_mock()
        conn.execute.side_effect = [Refused(), []]
        with pytest.raises(Refused):
            run(read, 4)
        conn.execute.assert_called_once_with("SELECT %s", (4,), prepare=True)

    conn.info.transaction_status = psycopg.pq.TransactionStatus.INTRANS

    def leaves_transaction():
        conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
        raise Refused()

    closed = Mock(__name__="leaves_transaction", side_effect=leaves_transaction)
    with pytest.raises(Refused):
        run(closed)
    closed.assert_called_once_with()

    def enters_transaction():
        conn.info.transaction_status = psycopg.pq.TransactionStatus.INERROR
        raise Refused()

    aborted = Mock(__name__="enters_transaction", side_effect=enters_transaction)
    with pytest.raises(Refused):
        run(aborted)
    aborted.assert_called_once_with()

    conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE
    conn.execute.reset_mock()
    conn.execute.side_effect = Refused()
    with pytest.raises(Refused, match="failed after"):
        run(read, 5)
    assert conn.execute.call_count == (30 if after_election else 3)

    def slow_read():
        advance(15)
        raise Refused()

    delayed = Mock(__name__="slow_read", side_effect=slow_read)
    with pytest.raises(Refused):
        run(delayed)
    assert delayed.call_count == 2

    # A process pause during backoff does not renew the retry budget.
    monkeypatch.setattr(time, "sleep", lambda delay: advance(31))
    conn.execute.reset_mock()
    conn.execute.side_effect = [Refused(), []]
    with pytest.raises(Refused):
        run(read, 6)
    conn.execute.assert_called_once_with("SELECT %s", (6,), prepare=True)


def test_managed_buffered_select_preserves_plans_and_rejects_mutations(
    monkeypatch, tmp_path, capsys
):
    psycopg = pytest.importorskip("psycopg")
    monkeypatch.setattr(time, "sleep", Mock())
    log = tmp_path / "managed.log"
    log.write_text("managed_read_failure stage=owner class=OldError\n")
    cluster = Mock(metadata_log_paths=(), data_log_paths=(log,))
    conn = Mock(autocommit=True)
    conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE

    class Refused(psycopg.errors.TooManyConnections):
        diag = Mock(
            message_primary="A consistent SQL statement read is temporarily unavailable.",
            message_detail='{"retryable":true}',
        )

    sql = (
        "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) SELECT r.notes "
        "FROM range_records r JOIN range_counts c ON r.visits = c.visits WHERE c.id = %s"
    )
    params = ("private-query-parameter",)
    result = Mock()

    def execute(*args, **kwargs):
        if conn.execute.call_count == 1:
            with log.open("a") as trace:
                trace.write(
                    "managed_read_failure stage=owner class=NotLeader private-field\n"
                )
            raise Refused()
        return result

    conn.execute.side_effect = execute
    assert (
        _managed_buffered_read(
            cluster, conn, _managed_select, conn, sql, params, prepare=True
        )
        is result
    )
    assert conn.execute.call_args_list == [call(sql, params, prepare=True)] * 2
    trace = capsys.readouterr().out
    assert "managed_read_failure stage=owner class=NotLeader" in trace
    assert "OldError" not in trace and "private" not in trace and sql not in trace
    conn.execute.reset_mock()
    for statement in (
        "BEGIN",
        "SELECT 1; DELETE FROM range_records",
        "SELECT * INTO copied FROM range_records",
        "SELECT * FROM range_records FOR UPDATE",
        "WITH d AS (DELETE FROM range_records RETURNING *) SELECT * FROM d",
        "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) DELETE FROM range_records",
    ):
        with pytest.raises(ValueError, match="expected one buffered SELECT"):
            _managed_select(conn, statement)
    conn.execute.assert_not_called()


def test_clustered_managed_relational_range_reads(
    managed_enrollment_cluster, monkeypatch, record_property
):
    from cryptography.hazmat.primitives.asymmetric import rsa
    from test_pgcrypto import _postgres_reference, _recipient_packets

    key = rsa.generate_private_key(
        public_exponent=65537, key_size=3072
    ).private_numbers()
    recipient, secret, _ = _recipient_packets(key.public_numbers.n, key.d, key.p, key.q)
    # The base cluster test needs no PostgreSQL installation. An explicit
    # oracle also checks the decrypted bytes on either side of failover.
    oracle = (
        _postgres_reference(monkeypatch) if os.environ.get("ANTFLY_PG_BIN") else None
    )
    psycopg = pytest.importorskip("psycopg")
    load_rows = int(os.environ.get("ANTFLY_MANAGED_RANGE_LOAD_ROWS", "0"))
    wide_join = os.environ.get("ANTFLY_MANAGED_WIDE_JOIN") == "1"
    if wide_join:
        assert load_rows >= 256, "set ANTFLY_MANAGED_RANGE_LOAD_ROWS=256 or higher"
        spill_root = Path(os.environ["ANTFLY_SQL_SPILL_DIR"])
        repetitions = int(os.environ.get("ANTFLY_MANAGED_JOIN_SAMPLES", "0"))
        assert repetitions >= 0
        dense_join = os.environ.get("ANTFLY_MANAGED_JOIN_DENSE") == "1"
    pause_seconds = int(os.environ.get("ANTFLY_MANAGED_RANGE_PAUSE_SECONDS", "0"))
    cluster = managed_enrollment_cluster
    origin = cluster.current_metadata_worker_id()
    admin = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    writer = ("range_writer", secrets.token_hex(16))
    reader = ("range_reader", secrets.token_hex(16))
    target = {"database": "default", "namespace": "public", "table": "range_records"}
    other = {**target, "table": "range_labels"}
    links = {**target, "table": "range_links"}
    role_names = [
        "range_read",
        "range_write",
        "range_decrypt",
        "label_read",
        "label_decrypt",
        "link_read",
        "link_decrypt",
    ]

    def connect(auth, *, connect_timeout=10):
        offsets = _managed_log_offsets(cluster)
        started = time.monotonic()
        try:
            connection = psycopg.connect(
                host=cluster.host,
                port=cluster.pgwire_ports[origin - 1],
                user=auth[0],
                password=auth[1],
                dbname="default",
                autocommit=True,
                connect_timeout=connect_timeout,
            )
        except psycopg.OperationalError as exc:
            exc.add_note(
                f"Startup failed after {time.monotonic() - started:.1f}s, "
                f"diagnostics={_managed_error_classes(offsets)}"
            )
            raise
        # Exercise more SQL shapes than the server's 64 named statements.
        # Let psycopg retire old plans before preparing the next one.
        connection.prepared_max = 56
        return connection

    api = cluster.metadata_public_urls[origin - 1]
    tablespace = "managed_ranges"
    requests.post(
        f"{api}/tablespaces/{tablespace}",
        auth=admin,
        json={
            "placement_policy_json": json.dumps(
                {"min_ranges": 2, "desired_replica_count": 3}
            )
        },
        timeout=15,
    ).raise_for_status()
    requests.put(
        f"{api}/databases/default/namespaces/public/tablespace",
        auth=admin,
        json={"tablespace_name": tablespace},
        timeout=15,
    ).raise_for_status()

    with connect(admin) as conn:
        for name in role_names:
            conn.execute(f"CREATE ROLE {name}")
    authority = wait_until(
        lambda: cluster.catalog_read(
            {"sql_authorization_read": {"role_names": role_names}}
        ),
        timeout_s=30,
    )
    assert authority is not None, cluster.debug_logs()
    assert [role["name"] for role in authority["roles"]] == role_names
    (
        read_role,
        write_role,
        decrypt_role,
        label_role,
        label_decrypt,
        link_role,
        link_decrypt,
    ) = (_binary_hex(role["instance"]) for role in authority["roles"])

    def enroll(table, read_role, decrypt_role, public_column="visits BIGINT"):
        policy_id = secrets.token_hex(16)
        keyring_id = secrets.token_hex(16)
        grants = json.dumps(
            {
                "field": "notes",
                "read_role": read_role,
                "write_role": write_role,
                "decrypt_role": decrypt_role,
            }
        )
        statement = (
            f"CREATE TABLE {table['table']} ({public_column} NOT NULL, notes BYTEA NOT NULL) "
            f"WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{grants}', "
            f"antfly.primary_key_policy='{keyring_id}', antfly.enrollment_id='{policy_id}')"
        )
        with connect(admin) as conn:
            _reserve_enrollment_through_pgwire(conn, statement, policy_id)
        _write_keyring(cluster.primary_keyrings / f"{keyring_id}.json")
        enrollment = {
            "managed_table_enrollment_status": {
                "target": table,
                "policy_id": list(bytes.fromhex(policy_id)),
            }
        }
        published = wait_until(
            lambda: cluster.catalog_read(enrollment),
            ready_when=lambda value: (
                value is not None and value["state"] == "published"
            ),
            timeout_s=120,
        )
        assert published is not None, cluster.debug_logs()

    enroll(target, read_role, decrypt_role)
    enroll(other, label_role, label_decrypt)
    enroll(links, link_role, link_decrypt, "public_ref TEXT")

    native = {**target, "table": "range_native"}
    counts = {**target, "table": "range_counts"}
    # Enrollment just published the protected tables. Use the same bounded
    # startup as a fresh reader. Never replay the DDL after ReadyForQuery.
    with _connect_after_publication(connect, admin) as conn:
        conn.execute("CREATE TABLE range_counts (id TEXT PRIMARY KEY, visits BIGINT)")
        conn.execute("INSERT INTO range_counts VALUES ('three', 3)")
        conn.execute(
            "CREATE TABLE range_native (id TEXT PRIMARY KEY, score BIGINT, notes BYTEA)"
        )
        conn.execute(
            "INSERT INTO range_native VALUES ('0-lower', 9, %s), ('z-upper', 11, %s)",
            (b"public-code", b"unrelated"),
        )

    # Generate application packets independently of the managed read. The
    # SQL value passphrase has no relationship to either storage keyring.
    label_marker = b"label-private-" + secrets.token_hex(16).encode()
    binary_password = secrets.token_hex(24)
    pgp_text = "private moon 雪 " + secrets.token_hex(16)
    pgp_bytes = b"range-upper\xff\x00" + secrets.token_bytes(16)
    with connect(admin) as conn:
        text_packet, binary_packet = conn.execute(
            "SELECT pgp_sym_encrypt(%s::text, %s::text, 'cipher-algo=aes256'), "
            "pgp_sym_encrypt_bytea(%s::bytea, %s::text, 'cipher-algo=aes256')",
            (pgp_text, label_marker.decode(), pgp_bytes, binary_password),
            binary=True,
        ).fetchone()

    split_key = "80"  # Initial midpoint of the two-shard byte keyspace.
    rows = [
        ("0-lower", 3, b"range-lower\x00\xff" + secrets.token_bytes(16)),
        (split_key, 4, b"range-boundary\x00\xff" + secrets.token_bytes(16)),
        ("z-upper", 5, binary_packet),
    ]
    lookups = [
        {"target": target, "key_hex": key.encode().hex(), "require_serving": True}
        for key, _, _ in (rows[0], rows[-1])
    ]

    # Each link lives on the opposite side of the split from its public
    # reference. An inferred point lookup on the link's own ID loses it.
    link_rows = [
        ("z-link", rows[0][0], b"link-lower-" + secrets.token_bytes(16)),
        ("0-link", rows[-1][0], b"link-upper-" + secrets.token_bytes(16)),
    ]
    # Exactly one link satisfies both public equalities below. Its key has
    # no native row and cannot add a result to the four-input bridge.
    identity_link = (split_key, split_key, b"link-midpoint-" + secrets.token_bytes(16))

    def point_route(lookup):
        route = wait_until(
            lambda: cluster.catalog_read(
                {
                    "managed_table_point_route": {
                        **lookup,
                        "include_data_urls": True,
                        "include_grant_authority": True,
                    }
                }
            ),
            timeout_s=30,
        )
        assert route is not None, cluster.debug_logs()
        return route

    routes = [point_route(lookup) for lookup in lookups]
    assert len({int(route["range"]["group_id"]) for route in routes}) == 2, routes

    link_groups = {
        int(
            point_route(
                {
                    "target": links,
                    "key_hex": key.encode().hex(),
                    "require_serving": True,
                }
            )["range"]["group_id"]
        )
        for key, _, _ in link_rows
    }
    assert len(link_groups) == 2

    for credentials, access in ((writer, "write"), (reader, "read")):
        requests.post(
            cluster.metadata_admin_urls[origin - 1]
            + f"/auth/v1/users/{credentials[0]}",
            auth=admin,
            json={
                "password": credentials[1],
                "initial_policies": [
                    {"resource_type": "table", "table_target": table, "type": access}
                    for table in (target, other, links, native, counts)
                ],
            },
            timeout=10,
        ).raise_for_status()
    with connect(admin) as conn:
        conn.execute(f"GRANT {role_names[0]} TO {writer[0]}")
        conn.execute(f"GRANT {role_names[1]} TO {writer[0]}")
        conn.execute(f"GRANT {role_names[3]} TO {writer[0]}")
        conn.execute(f"GRANT {role_names[5]} TO {writer[0]}")
        conn.execute(f"GRANT {role_names[0]} TO {reader[0]}")

    def reader_stamp():
        response = requests.get(
            cluster.metadata_admin_urls[origin - 1] + f"/auth/v1/users/{reader[0]}",
            auth=admin,
            timeout=10,
        )
        response.raise_for_status()
        stamp = response.headers["X-Antfly-Policy-Stamp"]
        assert re.fullmatch(r"[0-9a-f]{80}", stamp)
        return stamp

    # The first 16 bytes of the original worker's policy stamp identify the
    # user instance. A user of the same name on a new leader is not equivalent.
    stamp = reader_stamp()
    membership_read = {
        "sql_authorization_read": {
            "principal": {"kind": "user", "instance": list(bytes.fromhex(stamp[:32]))},
            "role_names": role_names,
            "scopes": [{"role": role["id"]} for role in authority["roles"]],
        }
    }

    def snapshot():
        return cluster.catalog_read(membership_read)

    membership = wait_until(snapshot, timeout_s=30)
    assert membership is not None and membership["roles"] == authority["roles"]
    assert membership["incarnation"] == authority["incarnation"]
    assert membership["inherited"] == [authority["roles"][0]]

    def change_grant(index, *, grant):
        nonlocal membership
        # Issue each change once on a fresh session and preserve the reader,
        # its prepared plans and any open cursor across the authorization change.
        statement = (
            f"GRANT {role_names[index]} TO {reader[0]}"
            if grant
            else f"REVOKE {role_names[index]} FROM {reader[0]}"
        )
        with connect(admin) as control:
            membership = _change_reader_grant_once(
                lambda: control.execute(statement),
                snapshot,
                membership,
                index,
                grant=grant,
            )
        assert reader_stamp() == stamp

    public = "SELECT _id, visits FROM range_records WHERE visits >= %s ORDER BY visits DESC LIMIT 1"
    private = "SELECT _id, visits, notes FROM range_records WHERE visits >= %s"
    with connect(writer) as writes:
        for row in rows:
            assert (
                writes.execute(
                    "INSERT INTO range_records (_id, visits, notes) VALUES (%s, %s, %s)",
                    row,
                    prepare=True,
                ).statusmessage
                == "INSERT 0 1"
            )

        for key, visits, _ in (rows[0], rows[-1]):
            writes.execute(
                "INSERT INTO range_labels (_id, visits, notes) VALUES (%s, %s, %s)",
                (key, visits + 10, rows[0][2] if key == "z-upper" else label_marker),
            )

        for row in (*link_rows, identity_link):
            result = writes.execute(
                "INSERT INTO range_links (_id, public_ref, notes) VALUES (%s, %s, %s)",
                row,
                prepare=True,
            )
            assert result.statusmessage == "INSERT 0 1"

        # One deliberately public reference value also occurs in the
        # protected column. All other private markers stay managed.
        writes.execute(
            "INSERT INTO range_labels (_id, visits, notes) VALUES (%s, %s, %s)",
            ("label-only", 9, b"public-code"),
        )

        # DISTINCT must group identical plaintext encrypted independently
        # on different shards.
        writes.execute(
            "INSERT INTO range_labels (_id, visits, notes) VALUES (%s, %s, %s)",
            ("y-duplicate", 42, label_marker),
        )

    with connect(reader) as reads, ExitStack() as refreshed:
        # Opt in at the positive assertion, so the same prepared function
        # remains single-shot when used to prove a denial or measure latency.
        # Resolve reads on every call: the load drill refreshes the session.
        after_election = False

        def read_mixed(query, *args, **kwargs):
            return _managed_buffered_read(
                cluster, reads, query, *args, after_election=after_election, **kwargs
            )

        def read_select(statement, *args, **kwargs):
            # Only the fixture's single buffered SELECTs and their plans.
            # Never route cursors, updates or grant changes through this path.
            return read_mixed(_managed_select, reads, statement, *args, **kwargs)

        def joined_rows():
            return reads.execute(
                "SELECT r._id, l.visits FROM range_records r "
                "JOIN range_labels l ON r._id = l._id ORDER BY l.visits",
                prepare=True,
            ).fetchall()

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            joined_rows()
        change_grant(3, grant=True)
        expected_join = [("0-lower", 13), ("z-upper", 15)]
        assert read_mixed(joined_rows) == expected_join
        change_grant(3, grant=False)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            joined_rows()
        change_grant(3, grant=True)

        def public_rows():
            return reads.execute(public, (3,), prepare=True).fetchall()

        def private_rows():
            cursor = reads.execute(private, (3,), prepare=True)
            assert cursor.description[2].type_code == 17
            return sorted(cursor.fetchall())

        ranked_lengths = (
            "SELECT octet_length(notes), length(notes), bit_length(notes) "
            "FROM range_records WHERE visits >= %s ORDER BY visits DESC LIMIT 1"
        )
        qualified_length = (
            "SELECT octet_length(r.notes) FROM range_records r "
            "WHERE r.visits >= %s ORDER BY r.visits DESC LIMIT 1"
        )

        def read_length(query, minimum):
            return reads.execute(
                query, (minimum,), binary=True, prepare=True
            ).fetchall()

        def private_point(key, minimum):
            return reads.execute(
                "SELECT notes FROM range_records WHERE _id = %s AND visits >= %s",
                (key, minimum),
                binary=True,
                prepare=True,
            ).fetchall()

        def private_in(first, second):
            # Repeated keys must not duplicate rows. The same prepared plan
            # alternates between a two-shard read and an absent endpoint.
            return sorted(
                reads.execute(
                    "SELECT _id, notes FROM range_records WHERE _id IN (%s, %s, %s)",
                    (second, first, second),
                    binary=True,
                    prepare=True,
                ).fetchall()
            )

        def private_or(first, second):
            return sorted(
                reads.execute(
                    "SELECT _id, notes FROM range_records WHERE _id = %s OR _id = %s",
                    (first, second),
                    binary=True,
                    prepare=True,
                ).fetchall()
            )

        def private_guarded_or(first, second):
            return sorted(
                reads.execute(
                    "SELECT _id, notes FROM range_records "
                    "WHERE (_id = %s AND notes IS NOT NULL) "
                    "OR (_id = %s AND octet_length(notes) > 0)",
                    (first, second),
                    binary=True,
                    prepare=True,
                ).fetchall()
            )

        def protected_cast_group(minimum=3):
            return reads.execute(
                "SELECT encode(r.notes, 'hex')::text, count(*) "
                "FROM range_native n JOIN range_records r ON n.id::text = r._id::text "
                "WHERE r.visits >= %s AND r._id IN (%s, %s, %s) "
                "GROUP BY encode(r.notes, 'hex')::text "
                "ORDER BY encode(r.notes, 'hex')::text",
                (minimum, rows[-1][0], rows[0][0], rows[-1][0]),
                prepare=True,
            ).fetchall()

        def explain_sparse(minimum=5):
            (raw,) = reads.execute(
                "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) "
                "SELECT notes FROM range_records "
                "WHERE visits >= %s AND _id IN (%s, %s, %s)",
                (minimum, rows[-1][0], rows[0][0], rows[-1][0]),
                prepare=True,
            ).fetchone()
            plan = json.loads(raw)
            assert "policy_id" not in raw and rows[-1][2].hex() not in raw
            assert plan["runtime"]["result_rows"] == 1
            scans = [n for n in plan["runtime"]["nodes"] if n.get("managed_access")]
            assert len(scans) == 1, [
                (n["node_type"], n["rows"], n.get("row_upper_bound"))
                for n in plan["runtime"]["nodes"]
            ]
            assert scans[0]["row_upper_bound"] == 2
            assert scans[0]["managed_access"] == {
                "path": "sparse",
                "public_conditions": 1,
                # The scalar residual for IN also checks the visits term.
                "public_columns_per_row": 1,
                "private_cells_per_row": 1,
                "candidate_limit_per_shard": 0,
            }
            work = scans[0]["managed_work"]
            assert work["records_examined"] == work["primary_lookups"] == 2
            assert work["decrypted_cells"] == 1 and work["public_scores"] == 0
            assert work["projected_bytes"] > 0 and work["owner_pages"] >= 2
            return True

        def check_private_keys():
            for query in (private_in, private_or, private_guarded_or):
                assert read_mixed(query, rows[0][0], rows[-1][0]) == [
                    (rows[0][0], rows[0][2]),
                    (rows[-1][0], rows[-1][2]),
                ]
                assert read_mixed(query, "0-absent", split_key) == [
                    (split_key, rows[1][2])
                ]
                assert read_mixed(query, split_key, split_key) == [
                    (split_key, rows[1][2])
                ]

        # Only the managed input has notes. A bare reference must resolve
        # identically in projections, join residuals and hidden filters.
        def bare_projection():
            return reads.execute(
                "SELECT id, notes FROM range_counts c JOIN range_records r "
                "ON c.visits = r.visits",
                binary=True,
                prepare=True,
            ).fetchall()

        def bare_residual(marker):
            return reads.execute(
                "SELECT c.id, r._id FROM range_counts c LEFT JOIN range_records r "
                "ON c.visits = r.visits AND notes = %s",
                (marker,),
                prepare=True,
            ).fetchall()

        def bare_filter():
            return reads.execute(
                "SELECT count(*) FROM range_records r JOIN range_counts c "
                "ON r.visits = c.visits WHERE notes IS NOT NULL",
                prepare=True,
            ).fetchone()

        def mixed_point(key, minimum):
            return reads.execute(
                "SELECT n.score, r.notes FROM range_native n LEFT JOIN range_records r "
                "ON n.id = r._id AND r._id = %s AND r.visits >= %s "
                "AND r.notes IS NOT NULL ORDER BY n.score",
                (key, minimum),
                binary=True,
                prepare=True,
            ).fetchall()

        def explain_public_build(identifier):
            (raw,) = reads.execute(
                "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) SELECT r.notes "
                "FROM range_records r JOIN range_counts c ON r.visits = c.visits "
                "WHERE c.id = %s",
                (identifier,),
                prepare=True,
            ).fetchone()
            runtime = json.loads(raw)["runtime"]
            (scan,) = [node for node in runtime["nodes"] if node.get("managed_access")]
            return runtime["result_rows"], scan["managed_work"]

        def nested_values(minimum=5):
            return reads.execute(
                "WITH chosen AS MATERIALIZED (SELECT visits, notes AS payload "
                "FROM range_records WHERE visits >= %s) "
                "SELECT visits, octet_length(payload) FROM chosen ORDER BY visits",
                (minimum,),
                prepare=True,
            ).fetchall()

        def nested_public(minimum=5):
            # The unused value still requires its grant at bind. Its bytes
            # need not enter the physical result or the outer sort.
            return reads.execute(
                "SELECT x.visits FROM (SELECT visits, notes AS ignored "
                "FROM range_records WHERE visits >= %s) x ORDER BY x.visits",
                (minimum,),
                prepare=True,
            ).fetchall()

        def nested_scalar(minimum=5):
            return reads.execute(
                "SELECT (SELECT max(octet_length(notes)) FROM range_records "
                "WHERE visits >= %s) AS secret_length",
                (minimum,),
                prepare=True,
            ).fetchall()

        def hidden_group_counts(minimum):
            # The outer consumer sees only counts. Resolving GROUP BY 1 must
            # retain the decrypt grant even when the public filter finds no rows.
            return reads.execute(
                "SELECT q.n FROM (SELECT octet_length(notes) AS bucket, "
                "count(*) AS n FROM range_records WHERE visits >= %s GROUP BY 1) q "
                "ORDER BY q.n",
                (minimum,),
                prepare=True,
            ).fetchall()

        def check_hidden_group_granted():
            groups = Counter(len(notes) for _, _, notes in rows)
            assert read_mixed(hidden_group_counts, 3) == sorted(
                (size,) for size in groups.values()
            )
            assert read_mixed(hidden_group_counts, 100) == []

        def check_hidden_group_revoked():
            for minimum in (3, 100):
                with pytest.raises(psycopg.errors.InsufficientPrivilege) as denied:
                    hidden_group_counts(minimum)
                assert denied.value.sqlstate == "42501"
            assert read_mixed(public_rows) == [("z-upper", 5)]

        def private_intersection_count(minimum):
            # Only the count leaves the query. Both independently protected
            # inputs determine membership, even when the left scan is empty.
            return reads.execute(
                "SELECT count(*) FROM ("
                "SELECT notes FROM range_records WHERE visits >= %s INTERSECT "
                "SELECT notes FROM range_labels WHERE visits > 0) q",
                (minimum,),
                prepare=True,
            ).fetchall()

        def unused_two_source_union(record_visits, label_visits):
            # Both divisions would fail on the selected rows. Binding must
            # check each table's grant even though execution drops both outputs.
            return reads.execute(
                "SELECT sum(d.n), count(*) FROM ("
                "SELECT visits AS n, octet_length(notes)/(visits-3) AS ignored "
                "FROM range_records WHERE _id = '0-lower' AND visits = %s UNION ALL "
                "SELECT visits AS other, octet_length(notes)/(visits-13) AS unused "
                "FROM range_labels WHERE _id = '0-lower' AND visits = %s) d",
                (record_visits, label_visits),
                prepare=True,
            ).fetchall()

        def private_difference_count(minimum, keep_duplicates):
            # Restrict the inputs to the original fixture even in the wide run.
            # Two labels share one value across shards. A different label
            # matches the lower record, unless the right predicate excludes it.
            difference = "EXCEPT ALL" if keep_duplicates else "EXCEPT"
            return reads.execute(
                "SELECT count(*) FROM ("
                "SELECT notes FROM range_labels WHERE _id IN "
                "('0-lower', 'z-upper', 'label-only', 'y-duplicate') "
                f"{difference} SELECT notes FROM range_records "
                "WHERE _id = '0-lower' AND visits >= %s) q",
                (minimum,),
                prepare=True,
            ).fetchall()

        def check_two_source_sets(*, granted):
            # Reuse the same prepared statements on both sides of each grant
            # change. Only successful reads may use the admission retry helper.
            for query, args, expected in (
                (private_intersection_count, (3,), (1,)),
                (private_intersection_count, (100,), (0,)),
                (unused_two_source_union, (3, 13), (16, 2)),
                (unused_two_source_union, (100, 100), (None, 0)),
                (private_difference_count, (3, False), (2,)),
                (private_difference_count, (100, False), (3,)),
                (private_difference_count, (3, True), (3,)),
                (private_difference_count, (100, True), (4,)),
            ):
                if granted:
                    assert read_mixed(query, *args) == [expected], (
                        query.__name__,
                        args,
                    )
                    continue
                with pytest.raises(psycopg.errors.InsufficientPrivilege) as denied:
                    query(*args)
                assert denied.value.sqlstate == "42501"

        def nested_rank(minimum=5):
            return reads.execute(
                "SELECT visits, row_number() OVER (PARTITION BY notes ORDER BY visits) "
                "FROM range_records WHERE visits >= %s ORDER BY visits",
                (minimum,),
                prepare=True,
            ).fetchall()

        def nested_join():
            return reads.execute(
                "WITH chosen AS (SELECT visits, notes FROM range_records) "
                "SELECT c.id, octet_length(x.notes) FROM chosen x JOIN range_counts c "
                "ON x.visits = c.visits",
                prepare=True,
            ).fetchall()

        def nested_unused_join(minimum=3):
            # Admission must bind notes. The join only consumes visits, so
            # evaluating the private expression at visits=3 would be an error.
            return reads.execute(
                "SELECT sum(c.visits), count(*) FROM "
                "(SELECT visits, octet_length(notes) / (visits - 3) AS unused "
                "FROM range_records WHERE visits >= %s ORDER BY visits) q "
                "JOIN range_counts c ON q.visits = c.visits",
                (minimum,),
                prepare=True,
            ).fetchall()

        def nested_unused_union(visits=3):
            # Alias names differ. An unused UNION ALL output still needs
            # both grants, but neither arm may evaluate the division at 3.
            return reads.execute(
                "SELECT sum(d.n), count(*) FROM ("
                "SELECT visits AS n, octet_length(notes)/(visits-3) AS unused "
                "FROM range_records WHERE visits = %s UNION ALL "
                "SELECT visits AS other, octet_length(notes)/(visits-3) AS unneeded "
                "FROM range_records WHERE visits = %s) d",
                (visits, visits),
                prepare=True,
            ).fetchall()

        def nested_distinct_union(visits=3):
            # The two public columns match, but the private expressions
            # differ. Deduplicating after dropping those would lose one row.
            return reads.execute(
                "SELECT sum(d.n), count(*) FROM ("
                "SELECT visits AS n, octet_length(notes) AS hidden "
                "FROM range_records WHERE visits = %s UNION "
                "SELECT visits AS other, octet_length(notes)+1 AS unneeded "
                "FROM range_records WHERE visits = %s) d",
                (visits, visits),
                prepare=True,
            ).fetchall()

        def nested_shared_demand(visits=3):
            # The reader of d needs only the public value. The second
            # subscriber reaches the private length through another CTE.
            # Neither consumer may evaluate the unused division by zero.
            return reads.execute(
                "WITH d AS MATERIALIZED ("
                "SELECT visits AS n, octet_length(notes) AS bytes_needed, "
                "octet_length(notes)/(visits-3) AS unused FROM range_records "
                "WHERE visits = %s), e AS MATERIALIZED (SELECT bytes_needed FROM d) "
                "SELECT sum(n), count(*) FROM "
                "(SELECT n FROM d UNION ALL SELECT bytes_needed FROM e) q",
                (visits,),
                prepare=True,
            ).fetchall()

        def nested_lateral(minimum=3):
            # The range owner must check the private grant even when all
            # consumers read only a computed value from the lateral frame.
            return reads.execute(
                "SELECT d.v FROM (VALUES(3),(5)) p(n) JOIN LATERAL "
                "(WITH q AS MATERIALIZED (SELECT visits+p.n AS v,visits,notes "
                "FROM range_records WHERE visits=p.n AND visits>=%s) "
                "SELECT v,visits FROM q UNION ALL SELECT v,visits FROM q) d "
                "ON d.visits=p.n ORDER BY d.v",
                (minimum,),
                prepare=True,
            ).fetchall()

        def nested_repeated_value(visits=3):
            # Both branches need the protected projection of the same CTE.
            # Combining repeated rows must preserve aggregate multiplicity.
            return reads.execute(
                "WITH cached AS MATERIALIZED ("
                "SELECT octet_length(notes) AS n FROM range_records WHERE visits = %s) "
                "SELECT sum(n), count(*) FROM "
                "(SELECT n FROM cached UNION ALL SELECT n FROM cached) d",
                (visits,),
                prepare=True,
            ).fetchall()

        def filtered_private_count(visits):
            return reads.execute(
                "SELECT count(notes) FILTER (WHERE visits=%s) FROM range_records",
                (visits,),
                prepare=True,
            ).fetchall()

        def conditional_private_count(visits):
            return reads.execute(
                "SELECT count(CASE WHEN visits=%s THEN notes END) FROM range_records",
                (visits,),
                prepare=True,
            ).fetchall()

        def check_nested_reads():
            assert read_mixed(conditional_private_count, 3) == [(1,)]
            assert read_mixed(conditional_private_count, 100) == [(0,)]
            assert read_mixed(filtered_private_count, 3) == [(1,)]
            assert read_mixed(filtered_private_count, 100) == [(0,)]
            assert read_mixed(nested_values) == [(5, len(rows[-1][2]))]
            assert read_mixed(nested_public) == [(5,)]
            assert read_mixed(nested_scalar) == [(len(rows[-1][2]),)]
            assert read_mixed(nested_rank) == [(5, 1)]
            assert read_mixed(nested_join) == [("three", len(rows[0][2]))]
            assert read_mixed(nested_unused_join) == [(3, 1)]
            assert read_mixed(nested_unused_union) == [(6, 2)]
            assert read_mixed(nested_distinct_union) == [(6, 2)]
            assert read_mixed(nested_repeated_value) == [(2 * len(rows[0][2]), 2)]
            assert read_mixed(nested_shared_demand) == [(3 + len(rows[0][2]), 2)]
            assert read_mixed(nested_lateral) == [(6,), (6,), (10,), (10,)]

        def check_bare_denied():
            # An empty filtered point must still check the decrypt grant.
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                private_point(split_key, 6)
            for query in (
                lambda: nested_values(100),
                lambda: nested_scalar(100),
                lambda: nested_public(100),
                lambda: nested_rank(100),
                lambda: nested_unused_join(100),
                lambda: nested_unused_union(100),
                lambda: nested_distinct_union(100),
                lambda: nested_repeated_value(100),
                lambda: nested_shared_demand(100),
                lambda: nested_lateral(100),
                lambda: filtered_private_count(3),
                lambda: filtered_private_count(100),
                lambda: conditional_private_count(3),
                lambda: conditional_private_count(100),
                nested_join,
                lambda: protected_cast_group(100),
                lambda: explain_sparse(100),
                lambda: read_length(ranked_lengths, 3),
                lambda: read_length(qualified_length, 6),
                lambda: private_in(rows[0][0], rows[-1][0]),
                lambda: private_or("0-absent", "z-absent"),
                lambda: mixed_point(split_key, 6),
                lambda: private_guarded_or("0-absent", "z-absent"),
                bare_projection,
                lambda: explain_public_build("absent"),
                lambda: bare_residual(rows[0][2]),
                bare_filter,
            ):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    query()

        check_bare_denied()
        assert read_mixed(public_rows) == [("z-upper", 5)]
        # A nonshared protected column is never a NATURAL key. The reader
        # has neither decrypt role at this point.
        assert read_select(
            "SELECT c.id, r._id FROM range_counts c NATURAL JOIN range_records r",
            prepare=True,
        ).fetchall() == [("three", "0-lower")]
        assert read_select(
            "SELECT visits AS notes FROM range_records ORDER BY notes DESC LIMIT 1",
            prepare=True,
        ).fetchall() == [(5,)]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            reads.execute(
                "SELECT visits FROM range_records ORDER BY notes DESC", prepare=True
            ).fetchall()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            private_rows()

        change_grant(2, grant=True)
        check_nested_reads()
        for key, visits, notes in rows:
            assert read_mixed(private_point, key, visits) == [(notes,)]
            assert read_mixed(private_point, key, visits + 1) == []
        assert read_mixed(private_rows) == rows
        check_private_keys()
        grouped = sorted((row[2].hex(), 1) for row in (rows[0], rows[-1]))
        assert read_mixed(protected_cast_group) == grouped
        assert read_mixed(protected_cast_group, 5) == [(rows[-1][2].hex(), 1)]
        assert read_mixed(explain_sparse)
        (raw,) = read_select(
            "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) SELECT notes FROM range_records "
            "WHERE _id IN (%s, %s, %s)",
            (rows[0][0], rows[-1][0], rows[-1][0]),
            prepare=True,
        ).fetchone()
        (key_scan,) = [
            n for n in json.loads(raw)["runtime"]["nodes"] if n.get("managed_access")
        ]
        assert key_scan["managed_access"]["public_columns_per_row"] == 0
        assert key_scan["managed_work"]["decrypted_cells"] == 2

        # An exact key fixes its cut during capture. Hits and misses both
        # spend one owner request, but only a hit opens a private cell.
        for key, hits in ((rows[0][0], 1), ("0-absent", 0)):
            (raw,) = read_select(
                "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) "
                "SELECT notes FROM range_records WHERE _id = %s",
                (key,),
                prepare=True,
            ).fetchone()
            runtime = json.loads(raw)["runtime"]
            assert runtime["result_rows"] == hits
            (scan,) = [n for n in runtime["nodes"] if n.get("managed_access")]
            assert scan["managed_access"]["path"] == "point"
            assert scan["row_upper_bound"] == hits
            work = scan["managed_work"]
            assert work["records_examined"] == work["primary_lookups"] == 1
            assert work["owner_pages"] == 1 and work["public_scores"] == 0
            assert work["decrypted_cells"] == hits
            assert (work["projected_bytes"] > 0) == bool(hits)

        assert read_mixed(bare_projection) == [("three", rows[0][2])]
        # This native filter is unrelated to the join key. An empty
        # public build needs no remote data page after cut confirmation.
        # Reusing the syntax with a real build must still open the probe.
        for identifier in ("absent", "three", "absent"):
            hits, work = read_mixed(explain_public_build, identifier)
            if identifier == "absent":
                assert hits == 0
                assert work["owner_pages"] == work["records_examined"] == 0
                assert work["decrypted_cells"] == 0
            else:
                assert hits == 1
                assert work["owner_pages"] > 0 and work["decrypted_cells"] > 0
        # The explicit public operand is bound to the native input only.
        # Its equality class also limits the protected input before any
        # values are revealed. Reusing the plan must rebind this operand.
        for visits, hits in ((3, 1), (97, 0), (3, 1)):
            (raw,) = read_select(
                "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) SELECT r.notes "
                "FROM range_counts c JOIN range_records r ON c.visits = r.visits "
                "WHERE c.visits = %s",
                (visits,),
                prepare=True,
            ).fetchone()
            runtime = json.loads(raw)["runtime"]
            assert runtime["result_rows"] == hits
            (managed,) = [n for n in runtime["nodes"] if n.get("managed_access")]
            assert managed["managed_access"]["public_conditions"] == 1
            assert managed["managed_work"]["decrypted_cells"] == hits
        assert read_mixed(bare_residual, rows[0][2]) == [("three", "0-lower")]
        assert read_mixed(bare_residual, b"miss") == [("three", None)]
        assert read_mixed(bare_filter) == (1,)

        joined = "FROM range_records r JOIN range_labels l ON r._id = l._id"
        for key, expected in (("0-lower", [(13,)]), (split_key, [])):
            assert (
                read_select(
                    f"SELECT l.visits {joined} WHERE r._id = %s", (key,), prepare=True
                ).fetchall()
                == expected
            )

        assert read_select(
            "SELECT visits FROM range_records ORDER BY notes DESC", prepare=True
        ).fetchall() == [
            (v,) for _, v, _ in sorted(rows, key=lambda r: r[2], reverse=True)
        ]
        assert read_select(
            "SELECT notes FROM range_records ORDER BY visits DESC LIMIT 1 OFFSET 1",
            binary=True,
            prepare=True,
        ).fetchall() == [(rows[1][2],)]

        def hidden_order():
            return reads.execute(
                f"SELECT r._id, r.notes {joined} ORDER BY l.notes DESC",
                binary=True,
                prepare=True,
            ).fetchall()

        def bounded_labels(key):
            return reads.execute(
                "SELECT r._id, r.notes, l.notes FROM range_records r "
                "LEFT JOIN range_labels l ON r._id = l._id WHERE r._id = %s",
                (key,),
                binary=True,
                prepare=True,
            ).fetchall()

        def label_interval(low, high):
            # The ON clause excludes the lower endpoint on the right only.
            return reads.execute(
                "SELECT r._id, r.notes, l.notes FROM range_records r "
                "LEFT JOIN range_labels l ON r._id = l._id AND l._id > %s "
                "WHERE r._id >= %s AND %s >= r._id ORDER BY r._id",
                (low, low, high),
                binary=True,
                prepare=True,
            ).fetchall()

        def native_digests(first, second):
            return reads.execute(
                "SELECT n.score, digest(l.notes, 'sha256') FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id "
                "WHERE n.id IN (%s, %s, NULL) ORDER BY n.score",
                (first, second),
                binary=True,
                prepare=True,
            ).fetchall()

        def native_alternatives(first, second):
            return reads.execute(
                "SELECT n.score, digest(l.notes, 'sha256') FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id "
                "WHERE n.id = %s OR %s = n.id OR n.id = NULL ORDER BY n.score",
                (first, second),
                binary=True,
                prepare=True,
            ).fetchall()

        def native_guarded(first, second):
            # The managed lookup can use both public keys. The protected
            # comparisons still need a live grant even for public output.
            return reads.execute(
                "SELECT n.score FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id "
                "WHERE (n.id = %s AND l.notes = %s) "
                "OR (l.notes = %s AND %s = n.id) ORDER BY n.score",
                (first, rows[0][2], label_marker, second),
                binary=True,
                prepare=True,
            ).fetchall()

        def native_interval(low, high):
            return reads.execute(
                "SELECT n.score, l.notes FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id "
                "WHERE n.id >= %s AND n.id < %s ORDER BY n.score",
                (low, high),
                binary=True,
                prepare=True,
            ).fetchall()

        def native_prefix(prefix, pattern):
            # An ON prefix can narrow the protected side only. Preserve the
            # native row even when the prepared pattern no longer matches.
            return reads.execute(
                "SELECT n.score, l.notes FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id AND l._id LIKE %s ESCAPE '!' "
                "WHERE starts_with(n.id, %s) ORDER BY n.score",
                (pattern, prefix),
                binary=True,
                prepare=True,
            ).fetchall()

        def native_slice(prefix="0-", component="0"):
            # Only the hidden ON predicate reads notes. An inferred scan
            # bound cannot replace the delimiter check or discard a native row.
            return reads.execute(
                "SELECT n.score, l.visits FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id "
                "AND split_part(l._id, '-', 1) = %s AND l.notes IS NOT NULL "
                "WHERE left(n.id, 2) = %s ORDER BY n.score",
                (component, prefix),
                binary=True,
                prepare=True,
            ).fetchall()

        def joined_private(both=False):
            fields = "r._id, r.notes" + (", l.notes" if both else "")
            return sorted(
                reads.execute(
                    f"SELECT {fields} {joined}", binary=True, prepare=True
                ).fetchall()
            )

        expected_private = [(key, notes) for key, _, notes in (rows[0], rows[-1])]

        def late_rank(minimum):
            return reads.execute(
                "SELECT _id, notes FROM range_records WHERE visits >= %s "
                "ORDER BY visits DESC LIMIT 1",
                (minimum,),
                binary=True,
                prepare=True,
            ).fetchall()

        def aliased_rank(minimum):
            return reads.execute(
                "SELECT r.notes FROM range_records r WHERE r.visits >= %s AND r.visits <= %s "
                "ORDER BY r.visits DESC LIMIT 1",
                (minimum, 5),
                binary=True,
                prepare=True,
            ).fetchall()

        def check_public_candidates():
            assert read_mixed(aliased_rank, 3) == [(rows[-1][2],)]
            assert read_mixed(aliased_rank, 6) == []
            size = len(rows[-1][2])
            assert read_mixed(read_length, ranked_lengths, 3) == [
                (size, size, 8 * size)
            ]
            assert read_mixed(read_length, qualified_length, 3) == [(size,)]
            assert read_mixed(read_length, qualified_length, 6) == []
            assert read_select(
                "SELECT r.notes FROM range_records r WHERE r.visits >= %s AND r.notes <> %s "
                "ORDER BY r.visits DESC LIMIT 1",
                (3, rows[-1][2]),
                binary=True,
                prepare=True,
            ).fetchall() == [(rows[1][2],)]
            assert read_mixed(late_rank, 0) == expected_private[-1:]
            assert read_mixed(late_rank, 6) == []
            assert read_select(
                "SELECT _id, notes FROM range_records WHERE visits >= %s "
                "ORDER BY visits DESC LIMIT 1 OFFSET 1",
                (3,),
                binary=True,
                prepare=True,
            ).fetchall() == [(split_key, rows[1][2])]
            # An unpushed private condition can remove the winner. Neither
            # a row goal nor a bounded sort is a proof of predicate coverage.
            for query, arguments, cap in (
                (ranked_lengths, (3,), 1),
                (qualified_length, (3,), 1),
                (
                    "SELECT octet_length(notes) FROM range_records "
                    "WHERE visits >= %s AND notes <> %s ORDER BY visits DESC LIMIT 1",
                    (3, rows[-1][2]),
                    0,
                ),
                (
                    "SELECT octet_length(r.notes) AS n FROM range_records r "
                    "WHERE r.visits >= %s ORDER BY n DESC LIMIT 1",
                    (3,),
                    0,
                ),
                (
                    "SELECT octet_length(coalesce(notes, notes)) FROM range_records "
                    "WHERE visits >= %s ORDER BY visits DESC LIMIT 1",
                    (3,),
                    0,
                ),
                (
                    "SELECT _id, notes FROM range_records WHERE visits >= %s "
                    "ORDER BY visits DESC LIMIT 1",
                    (3,),
                    1,
                ),
                (
                    "SELECT _id, notes FROM range_records WHERE visits >= %s AND notes <> %s "
                    "ORDER BY visits DESC LIMIT 1",
                    (3, rows[-1][2]),
                    0,
                ),
                (
                    "SELECT r.notes FROM range_records r WHERE r.visits >= %s AND r.visits <= %s "
                    "ORDER BY r.visits DESC LIMIT 1",
                    (3, 5),
                    1,
                ),
                (
                    "SELECT notes FROM range_records WHERE _id >= %s AND _id <= %s "
                    "ORDER BY visits DESC LIMIT 1",
                    (rows[0][0], rows[-1][0]),
                    1,
                ),
                (
                    "SELECT notes FROM range_records WHERE _id >= %s AND _id <= %s "
                    "AND visits >= %s ORDER BY visits DESC LIMIT 1",
                    (rows[0][0], rows[-1][0], 3),
                    1,
                ),
                (
                    "SELECT notes FROM range_records WHERE _id > %s AND _id <= %s "
                    "AND notes <> %s ORDER BY visits DESC LIMIT 1",
                    (rows[0][0], rows[-1][0], rows[-1][2]),
                    0,
                ),
                (
                    "SELECT r.notes FROM range_records r WHERE r._id >= %s AND r._id <= %s "
                    "ORDER BY r.visits DESC LIMIT 1",
                    (rows[0][0], rows[-1][0]),
                    1,
                ),
                (
                    "SELECT r.notes FROM range_records r WHERE r._id >= %s AND r._id <= %s "
                    "AND r.visits >= %s ORDER BY r.visits DESC LIMIT 1",
                    (rows[0][0], rows[-1][0], 3),
                    1,
                ),
                (
                    "SELECT r.notes FROM range_records r WHERE r._id > %s AND r._id <= %s "
                    "AND r.notes <> %s ORDER BY r.visits DESC LIMIT 1",
                    (rows[0][0], rows[-1][0], rows[-1][2]),
                    0,
                ),
                (
                    "SELECT r.notes FROM range_records r WHERE r.visits >= %s AND r.notes <> %s "
                    "ORDER BY r.visits DESC LIMIT 1",
                    (3, rows[-1][2]),
                    0,
                ),
            ):
                try:
                    (raw,) = read_select(
                        "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) " + query,
                        arguments,
                        prepare=True,
                    ).fetchone()
                except psycopg.Error as exc:
                    exc.add_note(f"managed candidate query {query}")
                    raise
                plan = json.loads(raw)
                assert plan["runtime"]["result_rows"] == 1, query
                scans = [n for n in plan["runtime"]["nodes"] if n.get("managed_access")]
                assert len(scans) == 1
                assert scans[0]["managed_access"]["candidate_limit_per_shard"] == cap, (
                    query
                )
                work = scans[0]["managed_work"]
                assert work["records_examined"] >= work["decrypted_cells"] >= 1, query
                if cap:
                    assert scans[0]["row_upper_bound"] == 2
                    assert scans[0]["rows"] <= 2
                    assert work["decrypted_cells"] == work["primary_lookups"] <= 2, (
                        query
                    )
                    assert work["public_scores"] >= work["decrypted_cells"], query
                    assert work["owner_pages"] > 1, query
                else:
                    assert work["public_scores"] == 0, query
            assert read_select(
                "SELECT _id, notes FROM range_records WHERE visits >= %s "
                "AND notes <> %s ORDER BY visits DESC LIMIT 1",
                (3, rows[-1][2]),
                binary=True,
                prepare=True,
            ).fetchall() == [(split_key, rows[1][2])]

        def wrapped_mixed_sum(secret, minimum):
            return reads.execute(
                "SELECT COALESCE(SUM(n.score) FILTER (WHERE r.notes = %s), 0)::bigint + 1 "
                "FROM range_native n JOIN range_records r ON n.id = r._id "
                "WHERE n.score >= %s",
                (secret, minimum),
                binary=True,
                prepare=True,
            ).fetchone()

        def mixed_rows():
            return sorted(
                reads.execute(
                    "SELECT n.score, r.notes FROM range_native n "
                    "JOIN range_records r ON n.id = r._id",
                    binary=True,
                    prepare=True,
                ).fetchall()
            )

        expected_mixed = [(9, rows[0][2]), (11, rows[-1][2])]

        # The only explicit predicate is on the public native input.
        # Both protected aliases must keep their own grants at each bind.
        def mixed_chain(key):
            return reads.execute(
                "SELECT n.score, r.notes, l.notes FROM range_native n "
                "JOIN range_records r ON n.id = r._id "
                "JOIN range_labels l ON r._id = l._id WHERE n.id = %s",
                (key,),
                binary=True,
                prepare=True,
            ).fetchall()

        def optional_mixed_chain(key):
            # Only the public native key narrows the two protected scans.
            # The hidden label predicate may leave a preserved row unmatched.
            return reads.execute(
                "SELECT n.score, r.notes, l.visits FROM range_native n "
                "JOIN range_records r ON n.id = r._id "
                "LEFT JOIN range_labels l ON r._id = l._id AND l.notes = %s "
                "WHERE n.id = %s",
                (label_marker, key),
                binary=True,
                prepare=True,
            ).fetchall()

        def shared_native_key(key):
            # Both managed IDs equal the same public column. Restricting the
            # label scan to one key still requires its hidden notes grant.
            return reads.execute(
                "SELECT n.score, r.notes FROM range_native n "
                "JOIN range_records r ON n.id = r._id "
                "JOIN range_labels l ON n.id = l._id "
                "WHERE r._id = %s AND l.notes IS NOT NULL",
                (key,),
                binary=True,
                prepare=True,
            ).fetchall()

        # These are four distinct inputs. The protected primary keys are
        # equal only through a native key and a managed public TEXT column.
        bridge = (
            "FROM range_records r JOIN range_native n ON n.id = r._id "
            "JOIN range_links m ON m.public_ref = n.id "
        )
        linked = bridge + "JOIN range_labels l ON l._id = m.public_ref "
        expected_links = [(9, "z-link", 13), (11, "0-link", 15)]

        def public_links(low=rows[0][0], high=rows[-1][0]):
            return reads.execute(
                f"SELECT n.score, m._id, l.visits {linked}"
                "WHERE l._id >= %s AND r._id <= %s ORDER BY n.score",
                (low, high),
                prepare=True,
            ).fetchall()

        def private_links(key, marker):
            # Only the record is projected. Link and label predicates
            # still require their own decrypt grants, even for a miss.
            return reads.execute(
                f"SELECT n.score, m._id, r.notes {linked}"
                "WHERE r._id = %s AND m.notes = %s AND l.notes IS NOT NULL",
                (key, marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def filtered_link(reference):
            offsets = _managed_log_offsets(cluster)
            try:
                return reads.execute(
                    "SELECT notes FROM range_links WHERE _id = %s AND public_ref = %s",
                    (identity_link[0], reference),
                    binary=True,
                    prepare=True,
                ).fetchall()
            except psycopg.Error as exc:
                exc.add_note(
                    f"filtered link request failed with SQLSTATE {exc.sqlstate}, "
                    f"diagnostics={_managed_error_classes(offsets)}"
                )
                raise

        def composite_link(key, marker):
            # m.public_ref can narrow m._id only because both equal r._id.
            # Keep the private predicate even when that lookup misses.
            return reads.execute(
                "SELECT m._id, r.notes FROM range_links m JOIN range_records r "
                "ON r._id = m.public_ref AND m._id = r._id "
                "WHERE m.public_ref = %s AND m.notes = %s",
                (key, marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def check_composite_denied():
            for _, key, marker in (identity_link, link_rows[0]):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    composite_link(key, marker)

        def optional_links(key):
            # A bound on the nullable side cannot propagate backwards
            # through m.public_ref and n.id to discard a preserved row.
            return reads.execute(
                f"SELECT n.score, m._id, l.visits {bridge}"
                "LEFT JOIN range_labels l ON l._id = m.public_ref "
                "AND l._id = %s AND l.notes IS NOT NULL ORDER BY n.score",
                (key,),
                prepare=True,
            ).fetchall()

        def mapped_label(key, marker):
            # Only the preserved record ID is bound. The nullable label ID
            # follows from n.id and m.public_ref. Neither hidden ON predicate
            # can discard a record, even when both public inputs matched.
            return reads.execute(
                f"SELECT n.score, m._id, r.notes, l.visits {bridge}"
                "LEFT JOIN range_labels l ON l._id = m.public_ref "
                "AND m.notes = %s AND l.notes = %s WHERE r._id = %s",
                (marker, label_marker, key),
                binary=True,
                prepare=True,
            ).fetchall()

        def check_link_denied():
            for key in (rows[0][0], split_key):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    private_links(key, link_rows[0][2])
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    mapped_label(key, link_rows[0][2])

        def check_links():
            assert read_mixed(lambda: composite_link(rows[0][0], link_rows[0][2])) == []
            assert read_mixed(lambda: composite_link(split_key, identity_link[2])) == [
                (split_key, rows[1][2])
            ]
            # Both public keys match. Only the protected predicate rejects it.
            assert read_mixed(lambda: composite_link(split_key, link_rows[1][2])) == []
            assert (
                read_mixed(lambda: composite_link(rows[-1][0], link_rows[1][2])) == []
            )
            assert read_mixed(public_links) == expected_links
            assert (
                read_mixed(lambda: public_links(split_key, rows[-1][0]))
                == expected_links[1:]
            )
            assert read_mixed(lambda: public_links(split_key, split_key)) == []
            for i, (link, key, marker) in enumerate(link_rows):
                assert read_mixed(
                    lambda key=key, marker=marker: private_links(key, marker)
                ) == [(expected_links[i][0], link, expected_private[i][1])]
            assert read_mixed(lambda: private_links(split_key, link_rows[0][2])) == []
            assert read_mixed(lambda: private_links(rows[0][0], link_rows[1][2])) == []
            assert read_mixed(lambda: mapped_label(rows[0][0], link_rows[0][2])) == [
                (9, "z-link", rows[0][2], 13)
            ]
            assert read_mixed(lambda: mapped_label(rows[0][0], link_rows[1][2])) == [
                (9, "z-link", rows[0][2], None)
            ]
            assert read_mixed(lambda: mapped_label(rows[-1][0], link_rows[1][2])) == [
                (11, "0-link", rows[-1][2], None)
            ]
            assert read_mixed(lambda: mapped_label(split_key, identity_link[2])) == []
            assert read_mixed(lambda: optional_links(rows[-1][0])) == [
                (9, "z-link", None),
                expected_links[1],
            ]
            assert read_mixed(lambda: optional_links(split_key)) == [
                (9, "z-link", None),
                (11, "0-link", None),
            ]

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            mixed_chain(split_key)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            optional_mixed_chain(split_key)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            shared_native_key(split_key)
        assert read_mixed(mixed_rows) == expected_mixed
        check_public_candidates()
        assert read_mixed(wrapped_mixed_sum, rows[0][2], 0) == (10,)
        assert read_mixed(wrapped_mixed_sum, rows[-1][2], 0) == (12,)
        assert read_mixed(wrapped_mixed_sum, rows[-1][2], 12) == (1,)
        for (key, _, notes), score in zip((rows[0], rows[-1]), (9, 11), strict=True):
            assert read_select(
                "SELECT n.score, r.notes FROM range_native n "
                "LEFT JOIN range_records r ON n.id = r._id WHERE n.id = %s",
                (key,),
                binary=True,
                prepare=True,
            ).fetchall() == [(score, notes)]
        # Rebind the managed range on each shard without filtering away
        # the preserved native rows when no private cell qualifies.
        assert read_mixed(mixed_point, rows[0][0], 3) == [(9, rows[0][2]), (11, None)]
        assert read_mixed(mixed_point, rows[-1][0], 5) == [(9, None), (11, rows[-1][2])]
        assert read_mixed(mixed_point, rows[-1][0], 6) == [(9, None), (11, None)]
        assert read_mixed(joined_private) == expected_private
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            joined_private(both=True)

        # Both protected keys require decrypt grants even when neither
        # appears in the result. The matching rows have different IDs.
        hidden_keys = (
            "SELECT r._id, l._id FROM range_records r "
            "JOIN range_labels l ON r.notes = l.notes"
        )

        def distinct_values():
            return sorted(
                reads.execute(
                    "SELECT DISTINCT notes FROM range_labels WHERE visits > 0",
                    binary=True,
                    prepare=True,
                ).fetchall()
            )

        def distinct_visits():
            return sorted(
                reads.execute(
                    "SELECT DISTINCT ON (notes) visits FROM range_labels WHERE visits > 0 "
                    "ORDER BY notes, visits DESC",
                    prepare=True,
                ).fetchall()
            )

        def distinct_joined():
            return sorted(
                reads.execute(
                    "SELECT DISTINCT ON (l.notes) r._id " + joined,
                    prepare=True,
                ).fetchall()
            )

        def ambiguous_private():
            return reads.execute(
                "SELECT notes FROM range_records r JOIN range_labels l "
                "ON r._id = l._id",
                prepare=True,
            ).fetchall()

        def ambiguous_key():
            return reads.execute(
                "SELECT DISTINCT ON (notes) n.score FROM range_native n "
                "JOIN range_labels l ON n.id = l._id",
                prepare=True,
            ).fetchall()

        def count_matches():
            return reads.execute(
                "SELECT count(*) FROM range_records r "
                "JOIN range_labels l ON r.notes = l.notes",
                prepare=True,
            ).fetchone()

        def filtered_labels():
            return reads.execute(
                "SELECT visits FROM range_labels WHERE notes = %s ORDER BY visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def filtered_join():
            return reads.execute(
                "SELECT r._id FROM range_records r JOIN range_labels l "
                "ON r._id = l._id WHERE l.notes = %s",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def projected_comparisons():
            # On the unmatched row both comparisons must preserve SQL NULL.
            return reads.execute(
                "SELECT r._id, r.notes = l.notes AS same, "
                "NOT (l.notes <> %s) AS labeled "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def conditional_projection():
            # The protected result can originate on either side. A missing
            # label and an unmatched NOT IN with a NULL entry stay distinct.
            return reads.execute(
                "SELECT r._id, CASE WHEN l.notes IS NULL THEN r.notes "
                "WHEN l.visits = 13 THEN l.notes ELSE r.notes END, "
                "l.notes IN (%s, r.notes), l.notes NOT IN (%s, NULL), "
                "octet_length(r.notes), bit_length(l.notes), "
                "length(coalesce(l.notes, r.notes)) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker, label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def derived_bytes():
            # Even when a label is used only as the HMAC key, both decrypt
            # grants must be checked on every execution of the prepared plan.
            return reads.execute(
                "SELECT digest(r.notes, 'sha256'), hmac(r.notes, l.notes, 'sha256'), "
                "encode(digest(decode(encode(l.notes, 'base64'), 'base64'), 'sha256'), 'hex') "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_bits():
            # The label supplies only the replacement bit. Its grant must
            # still be checked when the caller receives just a count.
            return reads.execute(
                "SELECT pg_catalog.bit_count(set_bit(r.notes, 0, get_bit(l.notes, 2))) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_aes():
            # The right input supplies only key or IV material. The missing
            # outer-join row makes each strict AES function return SQL NULL.
            key = bytes(range(32))
            return reads.execute(
                "SELECT decrypt(encrypt(r.notes, l.notes, 'aes'), l.notes, 'aes'), "
                "decrypt_iv(encrypt_iv(r.notes, %s, l.notes, 'aes-cbc'), "
                "%s, l.notes, 'aes-cbc') "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (key, key),
                binary=True,
                prepare=True,
            ).fetchall()

        def payload_only():
            # Joining on public IDs must not require the unused label secret.
            return reads.execute(
                "SELECT dearmor(armor(r.notes)) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                binary=True,
                prepare=True,
            ).fetchall()

        def packet_only(password=binary_password):
            # An application password does not replace the table decrypt
            # grant. This point read has no dependency on the label grant.
            return reads.execute(
                "SELECT pgp_sym_decrypt_bytea(notes, %s) FROM range_records WHERE _id = %s",
                (password, rows[-1][0]),
                binary=True,
                prepare=True,
            ).fetchall()

        def encrypt_packet():
            return reads.execute(
                "SELECT pgp_sym_encrypt_bytea(notes, %s) FROM range_records WHERE _id = %s",
                (binary_password, rows[0][0]),
                binary=True,
                prepare=True,
            ).fetchone()[0]

        def encrypt_join():
            # The label supplies only the password. A missing label must
            # make both strict functions return NULL, even for non-null data.
            return reads.execute(
                "SELECT pgp_sym_encrypt(%s::text, convert_from(CASE WHEN r.visits = 3 THEN l.notes END, 'UTF8')), "
                "pgp_sym_encrypt_bytea(r.notes, convert_from(CASE WHEN r.visits = 3 THEN l.notes END, 'UTF8'), "
                "'cipher-algo=aes256') "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (pgp_text,),
                binary=True,
                prepare=True,
            ).fetchall()

        def export_native(public_key=recipient):
            # Only recipient selection reads a managed value. The payload
            # is public, but the presence of a packet reveals the match.
            return reads.execute(
                "SELECT pgp_pub_encrypt_bytea(n.notes, CASE WHEN r.notes = %s THEN %s::bytea END) "
                "FROM range_native n JOIN range_records r ON n.id = r._id ORDER BY n.score",
                (rows[0][2], public_key),
                binary=True,
                prepare=True,
            ).fetchall()

        def export_join():
            # Both relations supply private inputs, including the recipient
            # selector. An absent or rejected recipient must yield SQL NULL.
            return reads.execute(
                "SELECT pgp_pub_encrypt(convert_from(CASE WHEN r.visits = 3 THEN l.notes END, 'UTF8'), %s::bytea), "
                "pgp_pub_encrypt_bytea(r.notes, CASE WHEN l.notes = %s THEN %s::bytea END, "
                "'cipher-algo=aes256') "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (recipient, label_marker, recipient),
                binary=True,
                prepare=True,
            ).fetchall()

        def encrypt_options():
            # A protected option is an input even when neither the password
            # nor the encrypted result exposes the option itself.
            return reads.execute(
                "SELECT pgp_sym_encrypt_bytea(r.notes, %s, "
                "CASE WHEN l.notes = %s THEN 'cipher-algo=aes256' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (binary_password, label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def open_packet(packet):
            return reads.execute(
                "SELECT pgp_sym_decrypt_bytea(%s::bytea, %s::text)",
                (packet, binary_password),
                binary=True,
                prepare=True,
            ).fetchone()[0]

        def protected_pgp():
            # The first row provides a protected UTF-8 passphrase. The
            # last provides a protected packet with binary plaintext.
            return reads.execute(
                "SELECT pgp_sym_decrypt(%s, convert_from("
                "CASE WHEN r.visits = 3 THEN l.notes END, 'UTF8')), "
                "pgp_sym_decrypt_bytea(CASE WHEN r.visits = 5 THEN r.notes END, %s, "
                "CASE WHEN l.notes = %s THEN 'cipher-algo=aes256' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (text_packet, binary_password, rows[0][2]),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_armor():
            # Dearmor discards the header. Computing it must still require
            # the label grant, including on a prepared plan after failover.
            return reads.execute(
                "SELECT dearmor(armor(r.notes, ARRAY['Comment'], "
                "ARRAY[CASE WHEN l.notes = %s THEN 'matched' ELSE 'other' END])), "
                "pgp_key_id(CASE WHEN r.notes = %s THEN %s END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker, rows[0][2], bytes.fromhex("8409030123456789abcdef")),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_text():
            # Only the first label is UTF-8. Both private columns contribute
            # to the result even though only one supplies bytes to convert.
            return reads.execute(
                "SELECT starts_with(lower(convert_from("
                "CASE WHEN r.notes = %s THEN l.notes END, 'UTF8')), 'label-'), "
                "convert_to(upper(convert_from("
                "CASE WHEN r.notes = %s THEN l.notes END, 'UTF8')), 'UTF8') "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], rows[0][2]),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_convert():
            # Only the encodings use private inputs. Both grants must follow
            # this prepared read through revocation and the owner change.
            return reads.execute(
                "SELECT pg_catalog.convert(%s::bytea, "
                "CASE WHEN r.notes = %s THEN 'LATIN1' ELSE 'WIN1252' END, "
                "CASE WHEN l.notes = %s THEN 'UTF8' ELSE 'SQL_ASCII' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (b"\x80", rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_escape():
            # Only the pattern and escape depend on private columns. Check
            # both grants on every execution, including after revocation.
            return reads.execute(
                "SELECT 'a_b' ILIKE (CASE WHEN r.notes = %s THEN 'A!_b' ELSE 'A^_c' END) "
                "ESCAPE (CASE WHEN l.notes = %s THEN '!' ELSE '^' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_rank():
            # The result contains only a public ID. Both sides of the score
            # still need their own decrypt grant on every prepared execution.
            return reads.execute(
                "SELECT r._id FROM range_records r "
                "LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY term_coverage("
                "CASE WHEN r.notes = %s THEN 'alpha beta' ELSE 'gamma' END, "
                "CASE WHEN l.notes = %s THEN 'beta' ELSE 'delta' END) DESC, "
                "r.visits DESC LIMIT 1",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_percentile():
            # The ordering expression and filter require independent grants.
            return reads.execute(
                "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY "
                "CASE WHEN r.notes = %s THEN r.visits ELSE 0 END) "
                "FILTER (WHERE l.notes = %s) " + joined,
                (rows[0][2], label_marker),
                prepare=True,
            ).fetchone()

        # Two unmatched labels contribute SQL NULL scores. The remaining
        # scores interpolate to 10, tie for mode, and sort as 9 and -11
        # under the private branch. No label satisfies the final filter.
        ordered_projection = (
            "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY "
            "CASE WHEN l.notes = %s THEN n.score ELSE -n.score END DESC), "
            "percentile_cont(0.5) WITHIN GROUP (ORDER BY n.score), "
            "mode() WITHIN GROUP (ORDER BY n.score) "
            "FILTER (WHERE l.notes IS NOT NULL), "
            "percentile_disc(0.5) WITHIN GROUP (ORDER BY n.score) "
            "FILTER (WHERE l.notes IS NOT NULL), "
            "percentile_cont(0.5) WITHIN GROUP (ORDER BY n.score) "
            "FILTER (WHERE l.notes IS NULL) "
        )
        expected_percentiles = ((9, 10.0, 9, 9, None), (20, 701, 20, 20, 701))

        def ordered_result(cursor):
            return cursor.fetchone(), tuple(col.type_code for col in cursor.description)

        def mixed_percentiles():
            return ordered_result(
                reads.execute(
                    ordered_projection + "FROM range_labels l LEFT JOIN range_native n "
                    "ON n.id = l._id WHERE l.visits > 0",
                    (label_marker,),
                    prepare=True,
                )
            )

        def protected_ordered_text():
            # Both output IDs are public. One private column determines
            # their order and the other selects the delimiter for each row.
            return reads.execute(
                "SELECT string_agg(r._id, CASE WHEN l.notes = %s THEN '/' ELSE ',' END "
                "ORDER BY r.notes = %s, r.visits) FILTER (WHERE l.visits > 0) "
                + joined,
                (label_marker, rows[0][2]),
                prepare=True,
            ).fetchone()

        def mixed_ordered_scores():
            # Only the hidden order and filter read the protected table.
            return reads.execute(
                "SELECT array_agg(n.score ORDER BY l.notes = %s, n.score) "
                "FILTER (WHERE l.notes IS NOT NULL) FROM range_native n "
                "JOIN range_labels l ON n.id = l._id",
                (label_marker,),
                prepare=True,
            ).fetchone()

        def protected_cosine():
            return reads.execute(
                "SELECT cosine_similarity("
                "(CASE WHEN r.notes = %s THEN '[1,0]' ELSE '[0,1]' END)::jsonb, "
                "(CASE WHEN l.notes = %s THEN '[1,0]' ELSE '[0,-1]' END)::jsonb) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_text_part():
            # Public source text still needs both grants when the private
            # values control only the separator and the field number.
            return reads.execute(
                "SELECT split_part(replace('first/second', '/', '-'), "
                "CASE WHEN l.notes = %s THEN '-' ELSE '/' END, "
                "strpos('ab', CASE WHEN r.notes = %s THEN 'b' ELSE 'a' END)) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker, rows[0][2]),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_text_slice():
            # Each bound is derived from a different protected column.
            return reads.execute(
                "SELECT substr(btrim('..abcdef..', '.'), "
                "CASE WHEN l.notes = %s THEN 2 ELSE 1 END, "
                "CASE WHEN r.notes = %s THEN 3 ELSE 2 END), "
                "substring(reverse('abcd'), 3) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker, rows[0][2]),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_padding():
            return reads.execute(
                "SELECT lpad(initcap('row'), CASE WHEN r.notes = %s THEN 5 ELSE 4 END, "
                "CASE WHEN l.notes = %s THEN '-' ELSE '/' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_overlay():
            # The two lengths disclose independent protected comparisons.
            return reads.execute(
                "SELECT overlay('abc' PLACING repeat(chr(88), "
                "CASE WHEN r.notes = %s THEN 2 ELSE 1 END) FROM 2 FOR "
                "CASE WHEN l.notes = %s THEN 2 ELSE 1 END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_regex():
            # The pattern and replacement require independent decrypt grants.
            return reads.execute(
                "SELECT regexp_replace('abc', '^' || "
                "CASE WHEN r.notes = %s THEN 'a' ELSE 'ab' END, "
                "CASE WHEN l.notes = %s THEN 'X' ELSE 'Y' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_tokens():
            # A public list still reveals the private delimiter and search term.
            return reads.execute(
                "SELECT array_position(string_to_array('a,b;c', "
                "CASE WHEN r.notes = %s THEN ',' ELSE ';' END), "
                "CASE WHEN l.notes = %s THEN 'a' ELSE 'c' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_array_predicates():
            # The subscript and search value are protected independently
            # from the array. A miss must require the same grants as a hit.
            return reads.execute(
                "SELECT (string_to_array(CASE WHEN r.notes = %s THEN 'a,b' ELSE 'c,d' END, ','))"
                "[CASE WHEN l.notes = %s THEN 2 ELSE 1 END], "
                "(CASE WHEN l.notes = %s THEN 'b' ELSE 'x' END) "
                "= SOME(string_to_array(CASE WHEN r.notes = %s THEN 'a,b' ELSE 'c,d' END, ',')), "
                "(CASE WHEN l.notes = %s THEN 'b' ELSE 'x' END) "
                "<> ALL(string_to_array(CASE WHEN r.notes = %s THEN 'a,b' ELSE 'c,d' END, ',')), "
                "(CASE WHEN l.notes = %s THEN 'B' ELSE 'x' END) "
                "ILIKE ANY(string_to_array(CASE WHEN r.notes = %s THEN 'a,b' ELSE 'c,d' END, ',')) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker) + (label_marker, rows[0][2]) * 3,
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_array_concat():
            # Both ends of the result depend on independently granted inputs.
            return reads.execute(
                "SELECT array_to_string(array_cat("
                "array_prepend(CASE WHEN r.notes = %s THEN 'p' ELSE 'x' END, "
                "string_to_array('a', ',')), "
                "array_append(string_to_array('b', ','), "
                "CASE WHEN l.notes = %s THEN 'q' ELSE 'y' END)), '-') "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_json_operators():
            # An absent member still discloses the protected selector.
            return reads.execute(
                "SELECT (jsonb_build_object('data', jsonb_build_object('tag', "
                "CASE WHEN r.notes = %s THEN 'lower' ELSE 'other' END)) -> 'data') "
                "->> (CASE WHEN l.notes = %s THEN 'tag' ELSE 'missing' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_json_path():
            # Both the value and its lookup key depend on the joined rows.
            return reads.execute(
                "SELECT jsonb_extract_path_text(jsonb_build_object('tag', "
                "CASE WHEN r.notes = %s THEN 'lower' ELSE 'other' END), "
                "CASE WHEN l.notes = %s THEN 'tag' ELSE 'missing' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_phonetic():
            # A match score discloses both sides even without returning names.
            return reads.execute(
                "SELECT soundex(CASE WHEN r.notes = %s THEN 'Robert' ELSE 'Smith' END), "
                "difference(CASE WHEN r.notes = %s THEN 'Robert' ELSE 'Smith' END, "
                "CASE WHEN l.notes = %s THEN 'Rupert' ELSE 'Jones' END) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (rows[0][2], rows[0][2], label_marker),
                binary=True,
                prepare=True,
            ).fetchall()

        def protected_numeric_label():
            # Only the separator and the divisor depend on private inputs.
            return reads.execute(
                "SELECT concat_ws(CASE WHEN l.notes = %s THEN '-' ELSE '/' END, "
                "concat('row', 's'), mod(abs(-7), "
                "CASE WHEN r.notes = %s THEN 4 ELSE 2 END)) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker, rows[0][2]),
                binary=True,
                prepare=True,
            ).fetchall()

        def conditional_values():
            return reads.execute(
                "SELECT r._id, coalesce(nullif(l.notes, %s), r.notes), "
                "least(r.notes, l.notes), greatest(r.notes, l.notes) "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker,),
                binary=True,
                prepare=True,
            ).fetchall()

        def conditional_fallback():
            # A non-null parameter skips both private values at execution.
            # A prepared plan still needs both roles before opening the scans.
            return reads.execute(
                "SELECT count(coalesce(%s, r.notes, l.notes)) "
                + joined
                + " WHERE r.visits > 0",
                (b"public-code",),
                prepare=True,
            ).fetchone()

        def mixed_fallback():
            return reads.execute(
                "SELECT n.score, coalesce(l.notes, n.notes) FROM range_native n "
                "LEFT JOIN range_labels l ON n.id = l._id "
                "AND nullif(l.notes, %s) IS NOT NULL ORDER BY n.score",
                (rows[0][2],),
                binary=True,
                prepare=True,
            ).fetchall()

        def conditional_unreachable():
            # Even with a matching first entry and a public true condition,
            # the final list item and the ELSE branch require both grants.
            return reads.execute(
                "SELECT CASE WHEN r.visits > 0 THEN r.visits IN (r.visits, "
                "CASE WHEN l.notes IS NULL THEN 0 ELSE 1 END) "
                "ELSE r.notes IS NULL END " + joined + " WHERE r.visits > 0",
                prepare=True,
            ).fetchall()

        def conditional_aggregate():
            return reads.execute(
                "SELECT sum(CASE WHEN l.notes IN (r.notes, %s) THEN l.visits ELSE 0 END), "
                "count(CASE WHEN r.notes NOT IN (l.notes, %s) THEN r.notes END) "
                + joined
                + " WHERE r.visits > 0",
                (label_marker, rows[0][2]),
                prepare=True,
            ).fetchone()

        def mixed_conditional():
            return reads.execute(
                "SELECT n.score, l.visits FROM range_native n LEFT JOIN range_labels l "
                "ON n.id = l._id AND l.notes IN (n.notes, %s) "
                "ORDER BY CASE WHEN l.notes IS NULL THEN 0 ELSE 1 END",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def projected_truth_tests():
            # Both operands need grants even when the result reveals only
            # whether the right side matched an outer join.
            return reads.execute(
                "SELECT (l.notes = %s) IS TRUE, (l.notes = %s) IS NOT TRUE, "
                "(l.notes = %s) IS FALSE, (l.notes = %s) IS NOT FALSE, "
                "(r.notes = l.notes) IS UNKNOWN, (r.notes = l.notes) IS NOT UNKNOWN "
                "FROM range_records r LEFT JOIN range_labels l ON r._id = l._id "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker,) * 4,
                prepare=True,
            ).fetchall()

        def projected_branch():
            # A public true branch does not exempt either protected input.
            return reads.execute(
                "SELECT r.visits > 0 OR r.notes = l.notes AS public_match "
                + joined
                + " WHERE r.visits > 0",
                prepare=True,
            ).fetchall()

        def projected_label():
            return reads.execute(
                "SELECT visits, notes = %s AS matched FROM range_labels "
                "WHERE visits > 0 ORDER BY visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def boolean_join_filter():
            # Public matches must not short-circuit either decrypt grant.
            # NOT over a null-extended row stays unknown and excludes it.
            return reads.execute(
                "SELECT r._id FROM range_records r LEFT JOIN range_labels l "
                "ON r._id = l._id WHERE r.visits > 0 AND "
                "(r.visits = 5 OR NOT (l.notes <> %s OR r.notes = l.notes)) "
                "ORDER BY r.visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def mixed_boolean_filter():
            return reads.execute(
                "SELECT n.score FROM range_native n JOIN range_labels l "
                "ON n.id = l._id WHERE NOT (n.score = 11 OR l.notes <> %s)",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def boolean_count():
            return reads.execute(
                "SELECT count(*) FROM range_labels WHERE visits > 0 AND "
                "(visits = 9 OR NOT (notes <> %s OR visits = 42))",
                (label_marker,),
                prepare=True,
            ).fetchone()

        def outer_residual():
            # A rejected candidate leaves a null-extended row. Moving the
            # protected condition to WHERE would lose that row entirely.
            return reads.execute(
                "SELECT r._id, l.visits FROM range_records r LEFT JOIN range_labels l "
                "ON r._id = l._id AND l.notes = %s WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def full_residual():
            # Protected keys are used only for matching. A failed residual
            # must preserve both input rows independently, even after spill.
            return Counter(
                reads.execute(
                    "SELECT r._id, l._id FROM range_records r FULL OUTER JOIN range_labels l "
                    "ON r.notes = l.notes AND r.visits <> l.visits",
                    prepare=True,
                ).fetchall()
            )

        expected_full = Counter(
            [
                ("0-lower", "z-upper"),
                (split_key, None),
                ("z-upper", None),
                (None, "0-lower"),
                (None, "label-only"),
                (None, "y-duplicate"),
            ]
        )

        def both_residual():
            return reads.execute(
                "SELECT r._id FROM range_records r JOIN range_labels l "
                "ON r._id = l._id AND (r.notes <> l.notes OR l.notes IS NULL) "
                "WHERE r.visits > 0 ORDER BY r.visits",
                prepare=True,
            ).fetchall()

        def branch_residual():
            # The left branch is public. It cannot eliminate the need for
            # the label decrypt grant on the right branch.
            return reads.execute(
                "SELECT r._id FROM range_records r JOIN range_labels l "
                "ON r._id = l._id AND (r.visits = 5 OR l.notes = %s) "
                "WHERE r.visits > 0 ORDER BY r.visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def mixed_residual():
            return reads.execute(
                "SELECT n.score FROM range_native n JOIN range_labels l "
                "ON n.id = l._id AND l.notes <> %s",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def filtered_count():
            return reads.execute(
                "SELECT count(*) FROM range_labels WHERE notes = %s",
                (label_marker,),
                prepare=True,
            ).fetchone()

        def filtered_offset():
            return reads.execute(
                "SELECT visits FROM range_labels WHERE notes = %s "
                "ORDER BY visits LIMIT 1 OFFSET 1",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def wide_groups():
            # Each protected key is unique and omitted from the result. The
            # sum identifies exactly which input row contributed to a group.
            return reads.execute(
                "SELECT count(*), sum(visits) FROM range_labels "
                "WHERE visits < 0 GROUP BY notes",
                prepare=True,
            ).fetchall()

        def grouped_visits():
            return sorted(
                reads.execute(
                    "SELECT count(*), sum(visits) FROM range_labels "
                    "WHERE visits > 0 GROUP BY notes",
                    prepare=True,
                ).fetchall()
            )

        def grouped_join():
            return sorted(
                reads.execute(
                    "SELECT count(l.notes), sum(l.visits) "
                    + joined
                    + " GROUP BY l.notes",
                    prepare=True,
                ).fetchall()
            )

        def aggregate_filter():
            return reads.execute(
                "SELECT count(*) FILTER (WHERE notes = %s), "
                "sum(visits) FILTER (WHERE notes = %s AND visits > 20) "
                "FROM range_labels WHERE visits > 0",
                (label_marker, label_marker),
                prepare=True,
            ).fetchone()

        def boolean_aggregates():
            # The keys agree only across different IDs. Neither private
            # operand appears in the result, but both require grants.
            return reads.execute(
                "SELECT bool_and(r.notes <> l.notes), bool_or(r.notes = l.notes), "
                "bool_or(l.notes = %s) FILTER (WHERE l.visits > 20) " + joined,
                (label_marker,),
                prepare=True,
            ).fetchone()

        def predicate_counts():
            return reads.execute(
                "SELECT count(r.notes = l.notes), "
                "count(DISTINCT r.notes = l.notes), "
                "count(l.notes = %s) FILTER (WHERE l.visits > 20) " + joined,
                (label_marker,),
                prepare=True,
            ).fetchone()

        def conditional_arithmetic():
            # Only the arithmetic argument reads either protected column.
            return reads.execute(
                "SELECT sum((CASE WHEN r.notes <> l.notes THEN l.visits ELSE 0 END * 4 - 2) / 2) "
                + joined,
                prepare=True,
            ).fetchone()

        def hidden_having():
            return reads.execute(
                "SELECT visits FROM range_labels WHERE visits > 0 "
                "GROUP BY visits HAVING count(notes) > 0 ORDER BY visits",
                prepare=True,
            ).fetchall()

        def joined_having():
            return reads.execute(
                "SELECT r._id "
                + joined
                + " GROUP BY r._id HAVING count(*) FILTER (WHERE l.notes = %s) > 0",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def hidden_aggregate_order():
            return reads.execute(
                "SELECT visits FROM range_labels WHERE visits > 0 "
                "GROUP BY visits ORDER BY count(notes) FILTER (WHERE visits = 42) "
                "DESC, visits",
                prepare=True,
            ).fetchall()

        def joined_aggregate_order():
            return reads.execute(
                "SELECT r._id "
                + joined
                + " GROUP BY r._id ORDER BY count(*) FILTER (WHERE l.notes = %s), r._id",
                (label_marker,),
                prepare=True,
            ).fetchall()

        # Both tables contribute hidden operands. The label marker selects
        # one of the two joined rows and the equality requires both grants.
        partition = "(l.notes = %s OR l.notes = r.notes)"

        def grouped_predicate():
            return sorted(
                reads.execute(
                    f"SELECT sum(l.visits) {joined} GROUP BY {partition}",
                    (label_marker,),
                    prepare=True,
                ).fetchall()
            )

        def distinct_predicate():
            return sorted(
                reads.execute(
                    f"SELECT DISTINCT ON ({partition}) r._id {joined}",
                    (label_marker,),
                    prepare=True,
                ).fetchall()
            )

        def ordered_predicate():
            return reads.execute(
                f"SELECT r._id {joined} ORDER BY {partition}, r._id",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def mixed_predicate_order():
            return reads.execute(
                "SELECT n.score FROM range_native n JOIN range_labels l "
                "ON n.id = l._id ORDER BY l.notes = %s, n.score",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def shadowed_order():
            # A bare ORDER BY notes would use the public alias. Within a
            # comparison the name instead denotes the private input.
            return reads.execute(
                "SELECT visits AS notes FROM range_labels WHERE visits > 0 "
                "ORDER BY notes = %s, visits",
                (label_marker,),
                prepare=True,
            ).fetchall()

        def distinct_count():
            return reads.execute(
                "SELECT count(DISTINCT notes) FROM range_labels WHERE visits > 0",
                prepare=True,
            ).fetchone()

        def check_distinct():
            offsets = _managed_log_offsets(cluster)
            try:
                check_distinct_results()
            except psycopg.InternalError as exc:
                exc.add_note(
                    f"managed SQL diagnostics={_managed_error_classes(offsets)}"
                )
                raise

        def check_distinct_results():
            # With decryption authorized, both the native and managed
            # columns participate in standard SQL ambiguity checks.
            for query in (ambiguous_key, ambiguous_private):
                with pytest.raises(psycopg.errors.AmbiguousColumn):
                    query()
            assert read_mixed(distinct_values) == sorted(
                [(label_marker,), (rows[0][2],), (b"public-code",)]
            )
            assert read_mixed(distinct_visits) == [(9,), (15,), (42,)]
            assert read_mixed(count_matches) == (len(expected_matches),)
            assert read_mixed(filtered_labels) == [(13,), (42,)]
            assert read_mixed(filtered_count) == (2,)
            assert read_mixed(filtered_join) == [("0-lower",)]
            assert read_mixed(projected_comparisons) == [
                ("0-lower", False, True),
                (split_key, None, None),
                ("z-upper", False, False),
            ]
            assert read_mixed(conditional_projection) == [
                (
                    "0-lower",
                    label_marker,
                    True,
                    False,
                    len(rows[0][2]),
                    8 * len(label_marker),
                    len(label_marker),
                ),
                (
                    split_key,
                    rows[1][2],
                    None,
                    None,
                    len(rows[1][2]),
                    None,
                    len(rows[1][2]),
                ),
                (
                    "z-upper",
                    rows[-1][2],
                    False,
                    None,
                    len(rows[-1][2]),
                    8 * len(rows[0][2]),
                    len(rows[0][2]),
                ),
            ]
            assert read_mixed(derived_bytes) == [
                (
                    hashlib.sha256(rows[0][2]).digest(),
                    hmac.digest(label_marker, rows[0][2], "sha256"),
                    hashlib.sha256(label_marker).hexdigest(),
                ),
                (hashlib.sha256(rows[1][2]).digest(), None, None),
                (
                    hashlib.sha256(rows[-1][2]).digest(),
                    hmac.digest(rows[0][2], rows[-1][2], "sha256"),
                    hashlib.sha256(rows[0][2]).hexdigest(),
                ),
            ]

            def expected_bits(payload, label):
                modified = bytearray(payload)
                modified[0] = (modified[0] & 0xFE) | ((label[0] >> 2) & 1)
                return sum(byte.bit_count() for byte in modified)

            assert read_mixed(protected_bits) == [
                (expected_bits(rows[0][2], label_marker),),
                (None,),
                (expected_bits(rows[-1][2], rows[0][2]),),
            ]
            assert read_mixed(protected_aes) == [
                (rows[0][2], rows[0][2]),
                (None, None),
                (rows[-1][2], rows[-1][2]),
            ]
            first = read_mixed(encrypt_packet)
            second = read_mixed(encrypt_packet)
            assert first != second
            assert open_packet(first) == open_packet(second) == rows[0][2]
            sealed = read_mixed(encrypt_join)
            assert sealed[1:] == [(None, None), (None, None)]
            assert reads.execute(
                "SELECT pgp_sym_decrypt(%s::bytea, %s::text), "
                "pgp_sym_decrypt_bytea(%s::bytea, %s::text, 'cipher-algo=aes256')",
                (
                    sealed[0][0],
                    label_marker.decode(),
                    sealed[0][1],
                    label_marker.decode(),
                ),
                binary=True,
                prepare=True,
            ).fetchone() == (pgp_text, rows[0][2])
            native_packets = read_mixed(export_native)
            assert native_packets[0][0] and native_packets[1:] == [(None,)]
            exported = read_mixed(export_join)
            assert exported[1:] == [(None, None), (None, None)]
            again = read_mixed(export_join)
            for packet, fresh in zip(exported[0], again[0], strict=True):
                assert packet and fresh and packet != fresh
                assert reads.execute(
                    "SELECT pgp_key_id(%s) = pgp_key_id(%s)",
                    (packet, recipient),
                    prepare=True,
                ).fetchone() == (True,)
            if oracle:
                with oracle() as reference:
                    # Use surrogate label values so no managed plaintext
                    # is copied to the PostgreSQL aggregate fixture.
                    reference_result = ordered_result(
                        reference.execute(
                            ordered_projection
                            + "FROM (VALUES ('0-lower', 'a'::bytea), ('z-upper', 'b'), "
                            "('label-only', 'c'), ('y-duplicate', 'a')) AS l(_id, notes) "
                            "LEFT JOIN (VALUES ('0-lower', 9::bigint), ('z-upper', 11)) "
                            "AS n(id, score) ON n.id = l._id",
                            (b"a",),
                        )
                    )
                    assert reference_result == expected_percentiles
                    reference.execute("CREATE EXTENSION pgcrypto")
                    assert reference.execute(
                        "SELECT pgp_pub_decrypt_bytea(%s,%s)",
                        (native_packets[0][0], secret),
                    ).fetchone() == (b"public-code",)
                    assert reference.execute(
                        "SELECT pgp_pub_decrypt(%s,%s), pgp_pub_decrypt_bytea(%s,%s)",
                        (exported[0][0], secret, exported[0][1], secret),
                    ).fetchone() == (label_marker.decode(), rows[0][2])
            configured = read_mixed(encrypt_options)
            assert configured[1:] == [(None,), (None,)]
            assert open_packet(configured[0][0]) == rows[0][2]
            assert read_mixed(packet_only) == [(pgp_bytes,)]
            assert read_mixed(protected_pgp) == [
                (pgp_text, None),
                (None, None),
                (None, pgp_bytes),
            ]
            assert read_mixed(protected_armor) == [
                (rows[0][2], "0123456789ABCDEF"),
                (rows[1][2], None),
                (rows[-1][2], None),
            ]
            assert read_mixed(protected_text) == [
                (True, label_marker.upper()),
                (None, None),
                (None, None),
            ]
            assert read_mixed(protected_convert) == [
                (b"\xc2\x80",),
                (b"\x80",),
                (b"\x80",),
            ]
            assert read_mixed(protected_escape) == [(True,), (False,), (False,)]
            assert read_mixed(protected_rank) == [(rows[0][0],)]
            assert read_mixed(protected_cosine) == [(1.0,), (-1.0,), (-1.0,)]
            assert read_mixed(protected_ordered_text) == ("z-upper/0-lower",)
            assert read_mixed(protected_percentile) == (3.0,)
            assert read_mixed(mixed_ordered_scores) == ([11, 9],)
            assert read_mixed(mixed_percentiles) == expected_percentiles
            assert read_mixed(protected_text_part) == [
                ("second",),
                ("first-second",),
                ("first-second",),
            ]
            assert read_mixed(protected_text_slice) == [
                ("bcd", "ba"),
                ("ab", "ba"),
                ("ab", "ba"),
            ]
            assert read_mixed(protected_padding) == [("--Row",), ("/Row",), ("/Row",)]
            assert read_mixed(protected_overlay) == [("aXX",), ("aXc",), ("aXc",)]
            assert read_mixed(protected_regex) == [("Xbc",), ("Yc",), ("Yc",)]
            assert read_mixed(protected_array_predicates) == [
                ("b", True, False, True),
                ("c", False, True, False),
                ("c", False, True, False),
            ]
            assert read_mixed(protected_array_concat) == [
                ("p-a-b-q",),
                ("x-a-b-y",),
                ("x-a-b-y",),
            ]
            assert read_mixed(protected_json_operators) == [
                ("lower",),
                (None,),
                (None,),
            ]
            assert read_mixed(protected_json_path) == [("lower",), (None,), (None,)]
            assert read_mixed(protected_tokens) == [(1,), (2,), (2,)]
            assert read_mixed(protected_phonetic) == [
                ("R163", 4),
                ("S530", 2),
                ("S530", 2),
            ]
            assert read_mixed(protected_numeric_label) == [
                ("rows-3",),
                ("rows/1",),
                ("rows/1",),
            ]
            assert read_mixed(conditional_values) == [
                ("0-lower", rows[0][2], label_marker, rows[0][2]),
                (split_key, rows[1][2], rows[1][2], rows[1][2]),
                ("z-upper", rows[0][2], rows[0][2], rows[-1][2]),
            ]
            assert read_mixed(conditional_fallback) == (2,)
            assert read_mixed(mixed_fallback) == [(9, label_marker), (11, b"unrelated")]
            assert read_mixed(conditional_unreachable) == [(True,), (True,)]
            assert read_mixed(conditional_aggregate) == (13, 1)
            assert read_mixed(mixed_conditional) == [(11, None), (9, 13)]
            assert read_mixed(projected_truth_tests) == [
                (True, False, False, True, False, True),
                (False, True, False, True, True, False),
                (False, True, True, False, False, True),
            ]
            assert read_mixed(projected_branch) == [(True,), (True,)]
            assert read_mixed(projected_label) == [
                (9, False),
                (13, True),
                (15, False),
                (42, True),
            ]
            assert read_mixed(boolean_join_filter) == [("0-lower",), ("z-upper",)]
            assert read_mixed(mixed_boolean_filter) == [(9,)]
            assert read_mixed(boolean_count) == (2,)
            assert read_mixed(outer_residual) == [
                ("0-lower", 13),
                (split_key, None),
                ("z-upper", None),
            ]
            assert read_mixed(full_residual) == expected_full
            assert read_mixed(both_residual) == [("0-lower",), ("z-upper",)]
            assert read_mixed(branch_residual) == [("0-lower",), ("z-upper",)]
            assert read_mixed(mixed_residual) == [(11,)]
            assert read_mixed(filtered_offset) == [(42,)]
            assert read_mixed(grouped_visits) == [(1, 9), (1, 15), (2, 55)]
            assert read_mixed(grouped_join) == [(1, 13), (1, 15)]
            assert read_mixed(aggregate_filter) == (2, 42)
            assert read_mixed(boolean_aggregates) == (True, False, None)
            assert read_mixed(predicate_counts) == (2, 1, 0)
            assert read_mixed(conditional_arithmetic) == (54,)
            assert read_mixed(hidden_having) == [(9,), (13,), (15,), (42,)]
            assert read_mixed(joined_having) == [("0-lower",)]
            assert read_mixed(hidden_aggregate_order) == [(42,), (9,), (13,), (15,)]
            assert read_mixed(joined_aggregate_order) == [("z-upper",), ("0-lower",)]
            assert read_mixed(grouped_predicate) == [(13,), (15,)]
            assert read_mixed(distinct_predicate) == [("0-lower",), ("z-upper",)]
            assert read_mixed(ordered_predicate) == [("z-upper",), ("0-lower",)]
            assert read_mixed(mixed_predicate_order) == [(11,), (9,)]
            assert read_mixed(shadowed_order) == [(9,), (15,), (13,), (42,)]
            assert read_mixed(distinct_count) == (3,)
            assert read_mixed(distinct_joined) == [("0-lower",), ("z-upper",)]

        # Two independently encrypted copies of label_marker on separate
        # shards must form a complete 2 x 2 match, even with both aliases
        # referring to the same protected source. Only public IDs escape.
        def label_pairs():
            return sorted(
                reads.execute(
                    "SELECT a._id, b._id FROM range_labels a "
                    "JOIN range_labels b ON a.notes = b.notes",
                    prepare=True,
                ).fetchall()
            )

        expected_pairs = [
            ("0-lower", "0-lower"),
            ("0-lower", "y-duplicate"),
            ("label-only", "label-only"),
            ("y-duplicate", "0-lower"),
            ("y-duplicate", "y-duplicate"),
            ("z-upper", "z-upper"),
        ]

        def matched_ids():
            return sorted(reads.execute(hidden_keys, prepare=True).fetchall())

        def computed_matches():
            return sorted(
                reads.execute(
                    "SELECT r._id, l._id FROM range_records r JOIN range_labels l "
                    "ON sha256(r.notes) = digest(l.notes, 'sha256')",
                    prepare=True,
                ).fetchall()
            )

        def computed_outer_pairs():
            # Both NULL keys stay unmatched. The duplicate label still
            # contributes all four pairs across the two shards.
            return sorted(
                reads.execute(
                    "SELECT a._id, b._id FROM range_labels a LEFT JOIN range_labels b "
                    "ON sha384(CASE WHEN a._id <> 'label-only' THEN a.notes END) = "
                    "sha384(CASE WHEN b._id <> 'label-only' THEN b.notes END)",
                    prepare=True,
                ).fetchall()
            )

        def computed_mixed_outer():
            return sorted(
                reads.execute(
                    "SELECT n.score, l._id FROM range_native n LEFT JOIN range_labels l "
                    "ON pg_catalog.sha512(l.notes) = sha512(n.notes)",
                    prepare=True,
                ).fetchall()
            )

        def check_computed_keys():
            assert read_mixed(computed_matches) == expected_matches
            assert read_mixed(computed_outer_pairs) == [
                (left, None if left == "label-only" else right)
                for left, right in expected_pairs
            ]
            assert read_mixed(computed_mixed_outer) == [(9, "label-only"), (11, None)]

        expected_matches = [("0-lower", "z-upper")]

        def using_rows():
            return reads.execute(
                "SELECT notes, r._id, l._id FROM range_records r "
                "JOIN range_labels l USING (notes)",
                binary=True,
                prepare=True,
            ).fetchall()

        # Even count(*) must authorize every shared column, before the
        # binder merges keys or drops an unused output. Here matching notes
        # have different visits, so both implicit equalities are necessary.
        def natural_count():
            return reads.execute(
                "SELECT count(*) FROM range_records r NATURAL JOIN range_labels l",
                prepare=True,
            ).fetchall()

        def mixed_natural():
            return reads.execute(
                "SELECT n.score, l._id, notes FROM range_native n "
                "NATURAL JOIN range_labels l",
                binary=True,
                prepare=True,
            ).fetchall()

        def mixed_natural_hidden():
            return reads.execute(
                "SELECT l._id, n.score FROM range_labels l "
                "NATURAL LEFT JOIN range_native n",
                prepare=True,
            ).fetchall()

        # Stars return public columns. Hidden comparisons still need the
        # decrypt role, even if the same name is public on the native side.
        def public_star():
            return reads.execute(
                "SELECT l.* FROM range_labels l JOIN range_native n "
                "ON n.id = l._id ORDER BY l.visits",
                prepare=True,
            ).fetchall()

        def natural_star():
            return reads.execute(
                "SELECT * FROM range_labels l NATURAL JOIN range_native n",
                prepare=True,
            ).fetchall()

        def qualified_star():
            return reads.execute(
                "SELECT l.*, n.score FROM range_labels l "
                "JOIN range_native n ON l.notes = n.notes",
                prepare=True,
            ).fetchall()

        def star_with_explicit_key():
            return reads.execute(
                "SELECT l.*, notes AS explicit_key FROM range_labels l "
                "JOIN range_native n USING (notes)",
                binary=True,
                prepare=True,
            ).fetchall()

        def mixed_using():
            return reads.execute(
                "SELECT n.score, l._id FROM range_native n "
                "JOIN range_labels l USING (notes)",
                prepare=True,
            ).fetchall()

        # The managed side must survive both an absent native key and a
        # matching native key rejected by the parameterized ON predicate.
        # Neither output column exposes the protected join key.
        def mixed_outer(minimum=9):
            return sorted(
                reads.execute(
                    "SELECT l._id, n.score FROM range_labels l "
                    "LEFT JOIN range_native n ON l.notes = n.notes AND n.score >= %s",
                    (minimum,),
                    binary=True,
                    prepare=True,
                ).fetchall()
            )

        def check_mixed_outer(extra_keys=()):
            unmatched = [("0-lower", None), ("y-duplicate", None), ("z-upper", None)]
            unmatched.extend((key, None) for key in extra_keys)
            assert read_mixed(mixed_outer) == sorted([*unmatched, ("label-only", 9)])
            assert read_mixed(lambda: mixed_outer(10)) == sorted(
                [*unmatched, ("label-only", None)]
            )

        def explain_mixed(analyze):
            # Treat the buffered plan row as derived data. The join key and
            # the filter consume different grants. Neither is projected.
            options = "ANALYZE, " if analyze else ""
            (raw,) = reads.execute(
                f"EXPLAIN ({options}FORMAT JSON, COSTS OFF) "
                "SELECT n.score FROM range_native n "
                "JOIN range_records r ON n.id = r._id "
                "JOIN range_labels l ON n.notes = l.notes "
                "WHERE r.notes IS NOT NULL AND n.score >= %s",
                (9,),
                prepare=True,
            ).fetchone()
            plan = json.loads(raw)
            assert plan["planning_only"] is (not analyze)
            if analyze:
                assert plan["runtime"]["result_rows"] == 1

        def mixed_key_rows(composite=False):
            extra = " AND l.visits = n.score" if composite else ""
            return reads.execute(
                "SELECT n.score, l._id FROM range_native n "
                "JOIN range_labels l ON n.notes = l.notes" + extra,
                prepare=True,
            ).fetchall()

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            mixed_key_rows()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            mixed_key_rows(composite=True)
        assert read_mixed(public_star) == [(13,), (15,)]
        for query in (
            matched_ids,
            computed_matches,
            computed_outer_pairs,
            computed_mixed_outer,
            label_pairs,
            using_rows,
            natural_star,
            qualified_star,
            star_with_explicit_key,
            natural_count,
            mixed_natural,
            mixed_natural_hidden,
            mixed_using,
            mixed_outer,
            distinct_values,
            distinct_visits,
            distinct_joined,
            count_matches,
            filtered_labels,
            filtered_count,
            filtered_join,
            projected_comparisons,
            conditional_projection,
            derived_bytes,
            protected_bits,
            protected_aes,
            protected_armor,
            protected_pgp,
            encrypt_join,
            export_join,
            encrypt_options,
            protected_text,
            protected_convert,
            protected_escape,
            protected_rank,
            protected_cosine,
            protected_ordered_text,
            protected_percentile,
            protected_text_part,
            protected_text_slice,
            protected_padding,
            protected_overlay,
            protected_regex,
            protected_array_predicates,
            protected_array_concat,
            protected_json_operators,
            protected_tokens,
            protected_json_path,
            protected_phonetic,
            protected_numeric_label,
            conditional_values,
            conditional_fallback,
            conditional_unreachable,
            conditional_aggregate,
            mixed_conditional,
            mixed_fallback,
            projected_truth_tests,
            projected_branch,
            projected_label,
            boolean_join_filter,
            mixed_boolean_filter,
            boolean_count,
            outer_residual,
            full_residual,
            both_residual,
            branch_residual,
            mixed_residual,
            grouped_visits,
            grouped_join,
            aggregate_filter,
            boolean_aggregates,
            predicate_counts,
            conditional_arithmetic,
            hidden_having,
            joined_having,
            hidden_aggregate_order,
            joined_aggregate_order,
            grouped_predicate,
            distinct_predicate,
            ordered_predicate,
            mixed_predicate_order,
            mixed_ordered_scores,
            mixed_percentiles,
            shadowed_order,
            distinct_count,
            ambiguous_key,
            ambiguous_private,
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                query()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            hidden_order()
        for analyze in (False, True):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                explain_mixed(analyze)
        # A missing right-hand row still requires its decrypt grant. Reuse
        # the prepared statement across shard changes and role withdrawal.
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            bounded_labels(split_key)
        digest_reads = (native_digests, native_alternatives)
        protected_windows = (
            label_interval,
            native_interval,
            native_prefix,
            native_slice,
            native_guarded,
            *digest_reads,
        )
        for window in protected_windows:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                window(rows[-1][0], rows[0][0])
        change_grant(4, grant=True)
        assert read_mixed(bounded_labels, rows[0][0]) == [
            (*expected_private[0], label_marker)
        ]
        assert read_mixed(bounded_labels, split_key) == [(split_key, rows[1][2], None)]
        assert read_mixed(bounded_labels, rows[-1][0]) == [
            (*expected_private[1], rows[0][2])
        ]
        assert read_mixed(label_interval, rows[0][0], rows[-1][0]) == [
            (rows[0][0], rows[0][2], None),
            (split_key, rows[1][2], None),
            (*expected_private[1], rows[0][2]),
        ]
        # An empty right-hand interval may still have a preserved left row.
        assert read_mixed(label_interval, split_key, split_key) == [
            (split_key, rows[1][2], None)
        ]
        assert read_mixed(native_interval, rows[0][0], split_key) == [(9, label_marker)]
        assert read_mixed(native_interval, split_key, "zz") == [(11, rows[0][2])]
        assert read_mixed(native_prefix, "0", "0!-%") == [(9, label_marker)]
        assert read_mixed(native_prefix, "z", "z-__per") == [(11, rows[0][2])]
        assert read_mixed(native_prefix, "", "z-!%") == [(9, None), (11, None)]
        assert read_mixed(native_prefix, "", "0%") == [(9, label_marker), (11, None)]
        assert read_mixed(native_prefix, "missing", "%") == []
        assert read_mixed(native_slice) == [(9, 13)]
        assert read_mixed(native_slice, "z-", "z") == [(11, 15)]
        assert read_mixed(native_slice, "0-", "0-") == [(9, None)]
        assert read_mixed(native_slice, "0", "0") == []
        assert read_mixed(native_slice, None, "0") == []
        assert read_mixed(native_guarded, rows[-1][0], rows[0][0]) == [(9,), (11,)]
        # Reversing the keys leaves the span unchanged but rejects both rows.
        assert read_mixed(native_guarded, rows[0][0], rows[-1][0]) == []
        assert read_mixed(native_guarded, rows[-1][0], rows[-1][0]) == [(11,)]
        assert read_mixed(native_guarded, None, rows[0][0]) == [(9,)]
        assert read_mixed(native_guarded, "!", "zz") == []
        expected_digests = [
            (9, hashlib.sha256(label_marker).digest()),
            (11, hashlib.sha256(rows[0][2]).digest()),
        ]
        for lookup in digest_reads:
            assert read_mixed(lookup, rows[-1][0], rows[0][0]) == expected_digests
            assert read_mixed(lookup, rows[-1][0], rows[-1][0]) == expected_digests[1:]
            # The bounding interval spans both rows, but neither key is listed.
            assert read_mixed(lookup, "!", "zz") == []
        assert read_mixed(joined_private, both=True) == [
            (*expected_private[0], label_marker),
            (*expected_private[1], rows[0][2]),
        ]
        assert read_mixed(mixed_chain, rows[0][0]) == [(9, rows[0][2], label_marker)]
        assert read_mixed(mixed_chain, split_key) == []
        assert read_mixed(mixed_chain, rows[-1][0]) == [(11, rows[-1][2], rows[0][2])]
        assert read_mixed(optional_mixed_chain, rows[0][0]) == [(9, rows[0][2], 13)]
        assert read_mixed(optional_mixed_chain, split_key) == []
        assert read_mixed(optional_mixed_chain, rows[-1][0]) == [
            (11, rows[-1][2], None)
        ]
        assert read_mixed(shared_native_key, rows[0][0]) == [(9, rows[0][2])]
        assert read_mixed(shared_native_key, split_key) == []
        assert read_mixed(shared_native_key, rows[-1][0]) == [(11, rows[-1][2])]

        # A decrypt grant does not authorize a read on the mapping table.
        change_grant(6, grant=True)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            public_links()
        check_link_denied()
        check_composite_denied()
        change_grant(5, grant=True)
        check_links()
        # Both inputs exceed the sparse-key estimate. JSON escaping alone
        # pushes the second one over the owner request limit. Falling back
        # to a private point read would incorrectly return an empty result.
        filter_bytes = 384 * 1024
        large_reference = "x" * filter_bytes
        assert read_mixed(filtered_link, identity_link[1]) == [(identity_link[2],)]
        assert read_mixed(filtered_link, large_reference) == []
        with pytest.raises(psycopg.errors.ProgramLimitExceeded):
            filtered_link("\x01" * filter_bytes)
        assert read_mixed(filtered_link, identity_link[1]) == [(identity_link[2],)]
        change_grant(6, grant=False)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            filtered_link(large_reference)
        _managed_sql_check(record_property, "bounded-filtered-point")
        check_link_denied()
        check_composite_denied()
        assert read_mixed(public_links) == expected_links
        assert read_mixed(optional_links, rows[0][0]) == [
            expected_links[0],
            (11, "0-link", None),
        ]
        change_grant(6, grant=True)
        check_links()
        assert read_mixed(hidden_order) == (
            expected_private if label_marker > rows[0][2] else expected_private[::-1]
        )
        assert read_mixed(matched_ids) == expected_matches
        # A column grant cannot replace the source table's reader role.
        # Keep the prepared statement open across both catalog changes.
        assert read_mixed(computed_mixed_outer) == [(9, "label-only"), (11, None)]
        change_grant(3, grant=False)
        try:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                computed_mixed_outer()
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                mixed_chain(rows[-1][0])
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                optional_mixed_chain(rows[-1][0])
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                shared_native_key(rows[-1][0])
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                public_links()
            check_link_denied()
        finally:
            change_grant(3, grant=True)
        check_computed_keys()
        assert read_mixed(mixed_chain, rows[0][0]) == [(9, rows[0][2], label_marker)]
        assert read_mixed(optional_mixed_chain, rows[-1][0]) == [
            (11, rows[-1][2], None)
        ]
        assert read_mixed(shared_native_key, rows[0][0]) == [(9, rows[0][2])]
        assert read_mixed(label_pairs) == expected_pairs
        check_distinct()
        assert read_mixed(using_rows) == [(rows[0][2], "0-lower", "z-upper")]
        assert read_mixed(mixed_using) == [(9, "label-only")]
        assert read_mixed(public_star) == [(13,), (15,)]
        assert read_mixed(natural_star) == [(9, "0-lower", 9)]
        assert read_mixed(qualified_star) == [(9, 9)]
        assert read_mixed(star_with_explicit_key) == [(9, b"public-code")]
        assert read_mixed(natural_count) == [(0,)]
        assert read_mixed(mixed_natural) == [(9, "label-only", b"public-code")]
        assert sorted(read_mixed(mixed_natural_hidden)) == [
            ("0-lower", None),
            ("label-only", 9),
            ("y-duplicate", None),
            ("z-upper", None),
        ]
        check_mixed_outer()
        assert read_mixed(mixed_key_rows) == [(9, "label-only")]
        assert read_mixed(mixed_key_rows, composite=True) == [(9, "label-only")]
        # The only equal protected pair has different public IDs.
        assert (
            read_select(hidden_keys + " AND l._id = r._id", prepare=True).fetchall()
            == []
        )
        with (
            psycopg.ClientCursor(reads) as cursor,
            pytest.raises(psycopg.errors.SyntaxError),
        ):
            cursor.execute(f"DECLARE held_keys CURSOR WITH HOLD FOR {hidden_keys}")
        with (
            psycopg.ClientCursor(reads) as cursor,
            pytest.raises(psycopg.errors.SyntaxError),
        ):
            cursor.execute(
                "DECLARE held_distinct CURSOR WITH HOLD FOR "
                "SELECT DISTINCT ON (notes) visits FROM range_labels ORDER BY notes"
            )
        for analyze in (False, True):
            read_mixed(explain_mixed, analyze)
        check_two_source_sets(granted=True)
        change_grant(4, grant=False)
        check_two_source_sets(granted=False)
        assert read_mixed(private_rows) == rows
        assert read_mixed(public_links) == expected_links
        check_link_denied()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            optional_links(split_key)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            bounded_labels(rows[0][0])
        for key in (rows[0][0], split_key):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                mixed_chain(key)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                optional_mixed_chain(key)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                shared_native_key(key)
        for window in protected_windows:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                window(rows[0][0], rows[-1][0])
        for analyze in (False, True):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                explain_mixed(analyze)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            mixed_key_rows()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            mixed_key_rows(composite=True)
        assert read_mixed(public_star) == [(13,), (15,)]
        for query in (
            matched_ids,
            computed_matches,
            computed_outer_pairs,
            computed_mixed_outer,
            label_pairs,
            using_rows,
            natural_star,
            qualified_star,
            star_with_explicit_key,
            natural_count,
            mixed_natural,
            mixed_natural_hidden,
            mixed_using,
            mixed_outer,
            distinct_values,
            distinct_visits,
            distinct_joined,
            count_matches,
            filtered_labels,
            filtered_count,
            filtered_join,
            projected_comparisons,
            conditional_projection,
            derived_bytes,
            protected_bits,
            protected_aes,
            protected_armor,
            protected_pgp,
            encrypt_join,
            export_join,
            encrypt_options,
            protected_text,
            protected_convert,
            protected_escape,
            protected_rank,
            protected_cosine,
            protected_ordered_text,
            protected_percentile,
            protected_text_part,
            protected_text_slice,
            protected_padding,
            protected_overlay,
            protected_regex,
            protected_array_predicates,
            protected_array_concat,
            protected_json_operators,
            protected_tokens,
            protected_json_path,
            protected_phonetic,
            protected_numeric_label,
            conditional_values,
            conditional_fallback,
            conditional_unreachable,
            conditional_aggregate,
            mixed_conditional,
            mixed_fallback,
            projected_truth_tests,
            projected_branch,
            projected_label,
            boolean_join_filter,
            mixed_boolean_filter,
            boolean_count,
            outer_residual,
            full_residual,
            both_residual,
            branch_residual,
            mixed_residual,
            grouped_visits,
            grouped_join,
            aggregate_filter,
            boolean_aggregates,
            predicate_counts,
            conditional_arithmetic,
            hidden_having,
            joined_having,
            hidden_aggregate_order,
            joined_aggregate_order,
            grouped_predicate,
            distinct_predicate,
            ordered_predicate,
            mixed_predicate_order,
            mixed_ordered_scores,
            mixed_percentiles,
            shadowed_order,
            distinct_count,
            ambiguous_key,
            ambiguous_private,
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                query()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            hidden_order()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            joined_private(both=True)
        assert read_mixed(joined_private) == expected_private
        assert read_mixed(payload_only) == [(data,) for _, _, data in rows]
        wrong_password = secrets.token_hex(24)
        with pytest.raises(psycopg.Error) as rejected:
            packet_only(wrong_password)
        assert rejected.value.sqlstate == "39000"
        assert wrong_password not in str(rejected.value)
        assert read_mixed(packet_only) == [(pgp_bytes,)]
        assert open_packet(read_mixed(encrypt_packet)) == rows[0][2]

        # A decrypt grant permits streaming, but does not make protected
        # cells eligible for a held cursor's materialized result.
        with psycopg.ClientCursor(reads) as cursor:
            with pytest.raises(psycopg.errors.SyntaxError):
                cursor.execute(
                    f"DECLARE held_join CURSOR WITH HOLD FOR SELECT r.notes {joined}"
                )
            with pytest.raises(psycopg.errors.SyntaxError):
                cursor.execute(
                    "DECLARE held_private CURSOR WITH HOLD FOR "
                    "SELECT _id, visits, notes FROM range_records WHERE visits >= 3"
                )
            cursor.execute(
                "DECLARE held_public CURSOR WITH HOLD FOR "
                "SELECT _id, visits FROM range_records WHERE visits >= 3"
            )
            assert cursor.execute("FETCH 1 FROM held_public").fetchone() in [
                row[:2] for row in rows
            ]
            change_grant(0, grant=False)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                cursor.execute("FETCH ALL FROM held_public")
            change_grant(0, grant=True)
        assert read_mixed(private_rows) == rows

        # The exclusive bound at the start of the upper shard skips it.
        bounded = (
            "SELECT _id, visits, notes FROM range_records "
            "WHERE _id >= %s AND _id <= %s AND _id < %s"
        )
        assert read_select(
            bounded, ("0-lower", split_key, split_key), prepare=True
        ).fetchall() == [rows[0]]
        assert (
            read_select(
                bounded, (split_key, "z-upper", "z-upperx"), prepare=True
            ).fetchall()
            == rows[1:]
        )
        assert (
            read_select(
                bounded, (split_key, "z-upper", split_key), prepare=True
            ).fetchall()
            == []
        )

        reversed_bounds = (
            "SELECT _id, visits, notes FROM range_records "
            "WHERE NOT (%s > _id OR %s <= _id)"
        )
        for lower, upper, expected in (
            ("0-lower", split_key, rows[:1]),
            (split_key, "z-upperx", rows[1:]),
            (split_key, split_key, []),
        ):
            assert (
                read_select(reversed_bounds, (lower, upper), prepare=True).fetchall()
                == expected
            )

        for key in ("0-lower", split_key, "z-upper", "missing", None):
            assert read_select(
                "SELECT _id, visits, notes FROM range_records "
                "WHERE _id IS NOT DISTINCT FROM %s",
                (key,),
                prepare=True,
            ).fetchall() == [row for row in rows if row[0] == key]

        for predicate in (
            "starts_with(_id, %s)",
            "strpos(_id, %s) = 1",
            "starts_with(_id, %s) IS TRUE",
            "(strpos(_id, %s) <> 1) IS FALSE",
        ):
            prefix_query = (
                "SELECT _id, visits, notes FROM range_records "
                f"WHERE {predicate} ORDER BY _id"
            )
            for prefix in ("0-", split_key, "z-", "missing", ""):
                assert read_select(
                    prefix_query, (prefix,), prepare=True
                ).fetchall() == [row for row in rows if row[0].startswith(prefix)]

        for expression in (
            "left(_id, 2)",
            "substr(_id, 1, 2)",
            "substring(_id, 1, 2)",
            "split_part(_id, '-', 1)",
        ):
            query = f"SELECT _id, visits, notes FROM range_records WHERE {expression} = %s ORDER BY _id"

            def part(key):
                return (
                    key.split("-", 1)[0]
                    if expression.startswith("split_part")
                    else key[:2]
                )

            for prefix in ("", "0", "0-", part(split_key), "z-", "missing"):
                assert read_select(query, (prefix,), prepare=True).fetchall() == [
                    row for row in rows if part(row[0]) == prefix
                ]

            if not expression.startswith("split_part"):
                window = (
                    "SELECT _id, visits, notes FROM range_records "
                    f"WHERE %s < {expression} AND {expression} <= %s ORDER BY _id"
                )
                for lower, upper in (
                    ("0-", part(split_key)),
                    (part(split_key), "z-"),
                    ("0", "z"),
                    ("0-lower", "z-upper"),
                    ("z-", "z-"),
                ):
                    assert read_select(
                        window, (lower, upper), prepare=True
                    ).fetchall() == [
                        row for row in rows if lower < part(row[0]) <= upper
                    ]

            alternatives = (
                "SELECT _id, visits, notes FROM range_records "
                f"WHERE {expression} IN (%s, %s, NULL) ORDER BY _id"
            )
            for parts in (
                (part(rows[-1][0]), part(rows[0][0])),
                (part(split_key), part(split_key)),
                ("missing", "other"),
            ):
                assert read_select(alternatives, parts, prepare=True).fetchall() == [
                    row for row in rows if part(row[0]) in parts
                ]

        for operator, pattern, expected in (
            ("LIKE", "0-lower", rows[:1]),
            ("LIKE", "z-upper", rows[-1:]),
            ("LIKE", "missing", []),
            ("LIKE", "0-%", rows[:1]),
            ("LIKE", "z-%", rows[-1:]),
            ("LIKE", "z-__per", rows[-1:]),
            ("LIKE", "%", rows),
            ("LIKE", "missing%", []),
            ("ILIKE", "Z-%", rows[-1:]),
        ):
            assert (
                read_select(
                    f"SELECT _id, visits, notes FROM range_records WHERE _id {operator} %s ORDER BY _id",
                    (pattern,),
                    prepare=True,
                ).fetchall()
                == expected
            )

        for pattern, escape, expected in (
            ("0!-%", "!", rows[:1]),
            ("z雪-%", "雪", rows[-1:]),
            ("z-__per", "", rows[-1:]),
            ("0-lower", "", rows[:1]),
            ("%", "", rows),
            ("missing!", None, []),
        ):
            assert (
                read_select(
                    "SELECT _id, visits, notes FROM range_records "
                    "WHERE _id LIKE %s ESCAPE %s ORDER BY _id",
                    (pattern, escape),
                    prepare=True,
                ).fetchall()
                == expected
            )

        # Pull one row per request from the upper shard's retained snapshot.
        # An in-place update between pages must be visible only to a new read.
        # Membership changes since enrollment invalidate the initial grants.
        routes = [point_route(lookup) for lookup in lookups]
        upper_route = routes[1]
        upper_leader = wait_until(
            lambda: cluster.managed_row_leader(upper_route, lookups[1]),
            ready_when=lambda value: value is not None,
            timeout_s=20,
        )
        assert upper_leader is not None, cluster.debug_logs()
        endpoint = cluster.data_api_urls[upper_leader].removesuffix("/db/v1")
        range_url = endpoint + "/internal/v1/managed/range-read-v1"
        range_request = {
            "lookup": lookups[1],
            "expected": upper_route["range"],
            "publication": upper_route["publication"],
            "cohort_digest": upper_route["cohort_digest"],
            "grant": cluster.managed_relational_grant(upper_route, "read"),
        }

        # Match the range owner prefix. Each response reports actual work
        # even when a filter or page boundary produced no output.
        prefix = struct.Struct("<8s64x16sQIB4I")
        row_frame = struct.Struct("<IHIIQ")
        records = 1024

        def retained(operation):
            if "page" in operation:
                operation = {"page": {**operation["page"], "records": records}}
            return requests.post(
                range_url,
                json={**range_request, "retained": operation},
                headers=internal_service_headers(),
                timeout=10,
            )

        def response_parts(response):
            response.raise_for_status()
            wire = response.content
            (
                magic,
                incarnation,
                sequence,
                slot,
                more,
                examined,
                lookups,
                scores,
                size,
            ) = prefix.unpack_from(wire)
            assert magic == b"AFRNGE05" and more in (0, 1)
            assert 0 <= lookups <= examined <= records and scores == 0
            assert size <= 1024 * 1024 and wire[-4:] == bytes(4)
            token = {
                "incarnation": int.from_bytes(incarnation, "little"),
                "sequence": sequence,
                "slot": slot,
            }
            payload = wire[prefix.size : -4]
            assert bool(payload) == bool(size)
            return token, bool(more), examined, payload

        def next_wire(sequence, token):
            response = retained(
                {"page": {"token": token, "sequence": sequence, "rows": 1}}
            )
            reply, more, examined, payload = response_parts(response)
            assert not any(reply.values())
            if payload:
                assert examined >= 1
            return more, payload

        def page(sequence, token, key, visits):
            for _ in range(8):
                more, payload = next_wire(sequence, token)
                sequence += 1
                if payload:
                    break
                assert more
            else:
                pytest.fail("retained cursor did not deliver its next row")
            size, key_len, json_len, private_len, version = row_frame.unpack_from(
                payload
            )
            assert version and private_len == 0xFFFFFFFF
            json_start = row_frame.size + key_len
            assert payload[row_frame.size : json_start] == key.encode()
            assert json.loads(payload[json_start:]) == {"visits": visits}
            assert len(payload) == 4 + size == json_start + json_len
            return sequence, more

        def open_lease():
            token, more, examined, payload = response_parts(retained({"open": {}}))
            assert token["incarnation"] and token["sequence"]
            assert not more and not examined and not payload
            return token

        # Warm the same parameterized statement just before the revision
        # changes so the other SQL probes cannot evict its prepared plan.
        check_hidden_group_granted()
        # Revoke between capture and the first page. The direct voter has
        # no SQL principal and must derive the same new revision as pgwire.
        stale = open_lease()
        old_publication = upper_route["publication"]
        change_grant(2, grant=False)
        revoked = point_route(lookups[1])
        assert (
            revoked["publication"]["grant_revision"] > old_publication["grant_revision"]
        )
        assert (
            revoked["administrative_grant_revision"]
            == upper_route["administrative_grant_revision"]
        )
        denied = retained({"page": {"token": stale, "sequence": 0, "rows": 1}})
        assert (
            denied.status_code == 409 and "CatalogGenerationChanged" in denied.text
        ), denied.text
        retained({"close": stale}).raise_for_status()
        check_hidden_group_revoked()
        change_grant(2, grant=True)
        routes = [point_route(lookup) for lookup in lookups]
        upper_route = routes[1]
        assert (
            upper_route["publication"]["grant_revision"]
            > revoked["publication"]["grant_revision"]
        )
        check_hidden_group_granted()
        denied = retained({"open": {}})
        assert (
            denied.status_code == 409 and "CatalogGenerationChanged" in denied.text
        ), denied.text
        range_request.update(
            publication=upper_route["publication"],
            grant=cluster.managed_relational_grant(upper_route, "read"),
        )

        # The prepared read matrix can exceed the writer idle timeout.
        # Keep the reader and its plans, then open a writer for both updates.
        writes = refreshed.enter_context(connect(writer))
        token = open_lease()
        sequence, more = page(0, token, split_key, 4)
        assert more
        if load_rows:
            time.sleep(5)
        replay = retained(
            {"page": {"token": token, "sequence": sequence - 1, "rows": 1}}
        )
        assert replay.status_code == 409, replay.text
        update = "UPDATE range_records SET visits = %s WHERE _id = %s"
        changed = _verified_managed_write(writes, update, (11, "z-upper"))
        assert reads.execute(
            "SELECT visits FROM range_records WHERE _id = 'z-upper'"
        ).fetchone() == (11,)
        sequence, more = page(sequence, token, "z-upper", 5)
        if more:
            assert next_wire(sequence, token) == (False, b"")
            sequence += 1
        closed = retained({"page": {"token": token, "sequence": sequence, "rows": 1}})
        assert closed.status_code == 409, closed.text
        restored = _verified_managed_write(writes, update, (5, "z-upper"))
        assert restored > changed
        assert reads.execute(
            "SELECT visits FROM range_records WHERE _id = 'z-upper'"
        ).fetchone() == (5,)

        if load_rows:
            assert load_rows >= 256 and load_rows % 2 == 0
            range_request["grant"] = cluster.managed_relational_grant(
                upper_route, "read"
            )
            abandoned = open_lease()
            abandoned_at = time.monotonic()
            # The protected column frame, including its headers, is capped at 64 KiB.
            payload = secrets.token_bytes(60 * 1024)
            midpoint = load_rows // 2
            encoded_payload = base64.b64encode(payload).decode()
            if wide_join:
                label_payload = secrets.token_bytes(len(payload))

            def load_key(index, table=target):
                prefix = "1" if index < midpoint else "y"
                suffix = "load" if table == target else "label"
                return f"{prefix}-{suffix}-{index:06d}"

            def load_value(index, table=target):
                if not wide_join:
                    return payload
                # Distinct keys per side. Dense runs match every added key,
                # sparse runs only the last one. The two row IDs always differ.
                body = (
                    payload
                    if table == target or dense_join or index == load_rows - 1
                    else label_payload
                )
                return body[:33] + index.to_bytes(8, "big") + body[41:]

            def seed_shard(table, route, indices):
                urls = [url for url in route["data_urls"] if url is not None]
                with requests.Session() as client:
                    for index in indices:
                        encoded = (
                            base64.b64encode(load_value(index, table)).decode()
                            if wide_join
                            else encoded_payload
                        )
                        lookup = {
                            "target": table,
                            "key_hex": load_key(index, table).encode().hex(),
                            "require_serving": True,
                        }

                        def insert():
                            body = {
                                "lookup": lookup,
                                "expected": route["range"],
                                "grant": cluster.managed_relational_grant(
                                    route, "write"
                                ),
                                "condition": {"absent": {}},
                                "row": {
                                    "json": json.dumps({"visits": -index - 1}),
                                    "private_base64": encoded,
                                },
                            }
                            # Each seed owns its key in a fresh table. Retrying
                            # these same bytes under the absence predicate cannot
                            # overwrite a commit whose response was lost.
                            for position, url in enumerate(urls):
                                try:
                                    response = client.post(
                                        url + "/internal/v1/managed/point-write-v1",
                                        headers=internal_service_headers(),
                                        json=body,
                                        timeout=15,
                                    )
                                except (requests.ConnectionError, requests.Timeout):
                                    continue
                                if response.status_code in (503, 504):
                                    continue
                                outcome = response.headers.get(
                                    "X-Antfly-Raft-Mutation-Outcome"
                                )
                                if not (
                                    response.status_code == 409
                                    and response.text == "UniqueConstraintViolation"
                                    and outcome == "committed-v1"
                                ):
                                    response.raise_for_status()
                                    assert outcome == "committed-v1"
                                urls.insert(0, urls.pop(position))
                                return True
                            return None

                        assert wait_until(insert, timeout_s=45, interval_s=0.1), index
                        if (index - indices.start + 1) % 256 == 0:
                            print(
                                f"Seeded {index - indices.start + 1}/{len(indices)} rows in group {route['range']['group_id']}"
                            )

            def seed_table(table, table_routes):
                started = time.monotonic()
                with ThreadPoolExecutor(max_workers=2) as workers:
                    left = workers.submit(
                        seed_shard, table, table_routes[0], range(midpoint)
                    )
                    right = workers.submit(
                        seed_shard, table, table_routes[1], range(midpoint, load_rows)
                    )
                    left.result()
                    right.result()
                print(
                    f"Seeded {load_rows} protected rows in {table['table']} in {time.monotonic() - started:.3f}s"
                )

            seed_table(target, routes)
            if wide_join:
                label_routes = [
                    point_route({**lookup, "target": other}) for lookup in lookups
                ]
                assert len({route["range"]["group_id"] for route in label_routes}) == 2
                seed_table(other, label_routes)
                expected_matches.extend(
                    (load_key(index), load_key(index, other))
                    for index in range(0 if dense_join else load_rows - 1, load_rows)
                )
                expected_matches.sort()

            expected_full.update((load_key(i), None) for i in range(load_rows))
            if wide_join:
                expected_full.update(
                    (None, load_key(i, other)) for i in range(load_rows)
                )

            # Setup can outlast the Pgwire idle timeout.
            fresh = _connect_after_publication(connect, reader)
            reads = refreshed.enter_context(fresh)
            load_query = "SELECT _id, visits, notes FROM range_records WHERE visits < 0"
            with reads.cursor(binary=True) as cursor:
                seen = set()
                started = time.monotonic()
                first_row = None
                for key, visits, notes in cursor.stream(load_query, binary=True):
                    if first_row is None:
                        first_row = time.monotonic() - started
                        print(f"First protected Pgwire row in {first_row:.3f}s")
                        if pause_seconds:
                            print(
                                f"Pausing protected Pgwire consumption for {pause_seconds}s"
                            )
                            time.sleep(pause_seconds)
                    index = -visits - 1
                    assert 0 <= index < load_rows and key == load_key(index)
                    assert index not in seen and notes == load_value(index)
                    seen.add(index)
                elapsed = time.monotonic() - started
                assert len(seen) == load_rows and first_row is not None
                mib = load_rows * len(payload) / (1024 * 1024)
                print(
                    f"Protected Pgwire range: {len(seen)} rows, {mib:.2f} MiB, "
                    f"first row {first_row:.3f}s, total {elapsed:.3f}s, "
                    f"{mib / elapsed:.2f} MiB/s"
                )
            # The socket can already contain authorized rows when the client
            # stops reading. Neither interruption may deliver a complete result.
            for revoke_during_scan in (False, True):
                with reads.cursor(binary=True) as cursor:
                    stream = cursor.stream(load_query, binary=True)
                    _, visits, notes = next(stream)
                    assert notes == load_value(-visits - 1)
                    if revoke_during_scan:
                        change_grant(2, grant=False)
                        expected_error = psycopg.errors.InsufficientPrivilege
                    else:
                        reads.cancel()
                        expected_error = psycopg.errors.QueryCanceled
                    delivered = 1
                    with pytest.raises(expected_error):
                        for _, visits, notes in stream:
                            assert notes == load_value(-visits - 1)
                            delivered += 1
                    assert delivered < load_rows
                # Reuse the same session and query. No row may be returned
                # under the previous statement's decryption authority.
                if not revoke_during_scan:
                    change_grant(2, grant=False)
                with reads.cursor(binary=True) as cursor:
                    with pytest.raises(psycopg.errors.InsufficientPrivilege):
                        next(cursor.stream(load_query, binary=True))
                assert read_mixed(public_rows) == [("z-upper", 5)]
                change_grant(2, grant=True)
                assert read_mixed(private_rows) == rows
            if wide_join:
                change_grant(4, grant=True)

                # Every added match has equal visit counts. The residual
                # must reject those matches and retain every left row.
                def wide_outer():
                    return sorted(
                        reads.execute(
                            "SELECT r._id, l._id FROM range_records r LEFT JOIN range_labels l "
                            "ON r.notes = l.notes AND r.visits <> l.visits",
                            prepare=True,
                        ).fetchall()
                    )

                expected_outer = sorted(
                    [("0-lower", "z-upper"), (split_key, None), ("z-upper", None)]
                    + [(load_key(i), None) for i in range(load_rows)]
                )
                extra_keys = [load_key(i, other) for i in range(load_rows)]
                # Each new label has a unique protected value, so only its
                # own row can match it, including after leader replacement.
                expected_pairs.extend((key, key) for key in extra_keys)
                expected_pairs.sort()
                assert read_mixed(label_pairs) == expected_pairs
                check_mixed_outer(extra_keys)
                assert read_mixed(full_residual) == expected_full
                assert read_mixed(wide_outer) == expected_outer

                def wide_ordered():
                    return reads.execute(
                        "SELECT r._id, l._id FROM range_records r LEFT JOIN range_labels l "
                        "ON r.notes = l.notes WHERE r.visits < 0 "
                        "ORDER BY l.notes DESC NULLS LAST, r.visits DESC LIMIT 3",
                        prepare=True,
                    ).fetchall()

                # The big-endian index orders matched keys. In sparse runs the
                # sole match precedes the NULLs, whose visits start at -1, -2.
                last = load_rows - 1
                expected_top = (
                    [
                        (load_key(i), load_key(i, other))
                        for i in (last, last - 1, last - 2)
                    ]
                    if dense_join
                    else [
                        (load_key(last), load_key(last, other)),
                        (load_key(0), None),
                        (load_key(1), None),
                    ]
                )
                assert read_mixed(wide_ordered) == expected_top
                # Observe the private query directory while the server owns
                # the unlinked files. A clean directory afterward is also
                # possible when execution stays entirely in memory.
                assert not list(spill_root.iterdir())
                with ThreadPoolExecutor(max_workers=1) as worker:
                    result = worker.submit(matched_ids)
                    observed = False
                    while not result.done():
                        if any(spill_root.glob("antfly-sql-*")):
                            observed = True
                            break
                        time.sleep(0.002)
                    print(f"Wide managed join observed spill directory={observed}")
                    assert result.result() == expected_matches
                assert observed, "wide managed join did not create a spill directory"
                assert not list(spill_root.iterdir())

                # The two inputs have distinct primary keys. Equal public
                # visit counts put every pair of wide protected values in
                # the same row, then the hidden comparison partitions them.
                def wide_partition():
                    return sorted(
                        reads.execute(
                            "SELECT count(*), max(r.visits) FROM range_records r "
                            "JOIN range_labels l ON r.visits = l.visits "
                            "WHERE r.visits < 0 GROUP BY r.notes = l.notes",
                            prepare=True,
                        ).fetchall()
                    )

                def wide_conditional():
                    return reads.execute(
                        "SELECT sum(CASE WHEN r.notes IN (l.notes, NULL) THEN 1 ELSE 0 END), "
                        "count(CASE WHEN r.notes NOT IN (l.notes, NULL) THEN 1 END), "
                        "count(nullif(r.notes, l.notes)) "
                        "FROM range_records r JOIN range_labels l ON r.visits = l.visits "
                        "WHERE r.visits < 0",
                        prepare=True,
                    ).fetchone()

                # A nonmatch against a list containing NULL is unknown, so
                # the second expression contributes no rows even in sparse runs.
                equal_rows = load_rows if dense_join else 1
                expected_conditional = (equal_rows, 0, load_rows - equal_rows)
                expected_partition = (
                    [(load_rows, -1)]
                    if dense_join
                    else [(1, -load_rows), (load_rows - 1, -1)]
                )
                assert read_mixed(wide_partition) == expected_partition
                assert read_mixed(wide_conditional) == expected_conditional
                assert not list(spill_root.iterdir())
                expected_groups = [(1, -i) for i in range(load_rows, 0, -1)]
                assert sorted(read_mixed(wide_groups)) == expected_groups
                assert not list(spill_root.iterdir())
                if repetitions:
                    # The observed run warms the prepared statement. Time only
                    # Pgwire execution and fetch, excluding Python validation.
                    samples = []
                    for _ in range(repetitions):
                        start = time.perf_counter_ns()
                        matches = reads.execute(hidden_keys, prepare=True).fetchall()
                        samples.append(time.perf_counter_ns() - start)
                        assert sorted(matches) == expected_matches
                        assert not list(spill_root.iterdir())
                    print(
                        "Managed join benchmark "
                        + json.dumps(
                            {
                                "added_rows_per_side": load_rows,
                                "added_bytes_per_side": load_rows * len(payload),
                                "matched_pairs": len(expected_matches),
                                "samples_ns": samples,
                                "median_ns": statistics.median(samples),
                            }
                        )
                    )
                    group_samples = []
                    for _ in range(repetitions):
                        start = time.perf_counter_ns()
                        groups = wide_groups()
                        group_samples.append(time.perf_counter_ns() - start)
                        assert sorted(groups) == expected_groups
                        assert not list(spill_root.iterdir())
                    print(
                        "Managed grouping benchmark "
                        + json.dumps(
                            {
                                "input_rows": load_rows,
                                "input_bytes": load_rows * len(payload),
                                "groups": len(expected_groups),
                                "samples_ns": group_samples,
                                "median_ns": statistics.median(group_samples),
                            }
                        )
                    )
                change_grant(4, grant=False)
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    matched_ids()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    full_residual()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    wide_outer()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    wide_ordered()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    mixed_outer()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    wide_groups()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    wide_partition()
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    wide_conditional()
                assert not list(spill_root.iterdir())
                shape = "dense" if dense_join else "sparse"
                _managed_sql_check(record_property, f"wide-{shape}-{load_rows}")

            load_marker = payload[:33]
            time.sleep(max(0, 32 - (time.monotonic() - abandoned_at)))
            expired_page = retained(
                {"page": {"token": abandoned, "sequence": 0, "rows": 1}}
            )
            assert expired_page.status_code == 409, expired_page.text
            expired = retained({"close": abandoned})
            assert expired.status_code == 409, expired.text
            assert read_mixed(private_rows) == rows

            # The cancellation and revocation drills advanced the publication
            # revision. Sign the election probes against the current routes,
            # keeping the reader and its prepared plans across the election.
            previous_routes = routes
            routes = [point_route(lookup) for lookup in lookups]
            for previous, current in zip(previous_routes, routes, strict=True):
                assert (
                    current["publication"]["grant_revision"]
                    > previous["publication"]["grant_revision"]
                )

        leader = wait_until(
            lambda: cluster.managed_row_leader(routes[0], lookups[0]),
            ready_when=lambda value: value is not None,
            timeout_s=20,
        )
        assert leader is not None, cluster.debug_logs()
        stopped = cluster.data_procs[leader]
        stopped.kill()
        stopped.wait(timeout=10)
        for route, lookup in zip(routes, lookups, strict=True):
            successor = wait_until(
                lambda: cluster.managed_row_leader(route, lookup),
                ready_when=lambda value: value is not None and value != leader,
                timeout_s=30,
            )
            assert successor is not None, cluster.debug_logs()

        # Records, labels and native scores have independent elections. Each
        # positive query opens a new read, even on a warmed prepared plan.
        # Never repeat the surrounding assertions, grants or denial probes.
        after_election = True

        assert read_mixed(public_rows) == [("z-upper", 5)]
        assert read_mixed(private_rows) == rows
        assert read_mixed(mixed_rows) == expected_mixed
        assert read_mixed(late_rank, 0) == expected_private[-1:]
        assert read_mixed(aliased_rank, 3) == [(rows[-1][2],)]
        assert read_mixed(joined_private) == expected_private
        assert read_mixed(joined_rows) == expected_join
        check_private_keys()
        check_nested_reads()
        assert read_mixed(protected_cast_group) == grouped
        assert read_mixed(explain_sparse)
        change_grant(4, grant=True)
        check_links()
        assert read_mixed(native_slice) == [(9, 13)]
        assert read_mixed(matched_ids) == expected_matches
        check_computed_keys()
        assert read_mixed(label_pairs) == expected_pairs
        check_distinct()
        check_mixed_outer(extra_keys if wide_join else ())
        if wide_join:
            # Each aggregate opens its own consistent read, even when a
            # preceding prepared query succeeded on the same connection.
            assert read_mixed(wide_outer) == expected_outer
            assert read_mixed(wide_ordered) == expected_top
            assert sorted(read_mixed(wide_groups)) == expected_groups
            assert read_mixed(wide_partition) == expected_partition
            assert read_mixed(wide_conditional) == expected_conditional
            _managed_sql_check(record_property, "leader-failover")
        check_hidden_group_granted()
        check_two_source_sets(granted=True)
        change_grant(2, grant=False)
        check_two_source_sets(granted=False)
        check_hidden_group_revoked()
        _managed_sql_check(record_property, "hidden-group-grants")
        check_link_denied()
        check_composite_denied()
        assert read_mixed(public_links) == expected_links
        _managed_sql_check(record_property, "mixed-mapping-grants")
        _managed_sql_check(record_property, "composite-mapping-grants")
        check_bare_denied()
        _managed_sql_check(record_property, "set-projection-grants")
        _managed_sql_check(record_property, "shared-projection-grants")
        for analyze in (False, True):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                explain_mixed(analyze)
        assert read_mixed(label_pairs) == expected_pairs
        _managed_sql_check(record_property, "two-source-set-grants")
        _managed_sql_check(record_property, "two-source-union-all-grants")
        _managed_sql_check(record_property, "two-source-except-grants")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            ambiguous_private()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            matched_ids()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            computed_matches()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            both_residual()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            full_residual()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            projected_comparisons()
        # Revocation must stop the same prepared statement before it can
        # disclose whether the supplied application password was correct.
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            packet_only(wrong_password)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            export_native(b"invalid recipient")
        for query in (
            export_native,
            payload_only,
            packet_only,
            encrypt_packet,
            conditional_projection,
            derived_bytes,
            protected_bits,
            protected_aes,
            protected_armor,
            protected_pgp,
            encrypt_join,
            export_join,
            encrypt_options,
            protected_text,
            protected_convert,
            protected_escape,
            protected_rank,
            protected_cosine,
            protected_ordered_text,
            protected_percentile,
            protected_text_part,
            protected_text_slice,
            protected_padding,
            protected_overlay,
            protected_regex,
            protected_array_predicates,
            protected_array_concat,
            protected_json_operators,
            protected_tokens,
            protected_json_path,
            protected_phonetic,
            protected_numeric_label,
            conditional_values,
            conditional_fallback,
            conditional_unreachable,
            conditional_aggregate,
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                query()
        assert read_mixed(mixed_conditional) == [(11, None), (9, 13)]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            projected_truth_tests()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            projected_branch()
        assert read_mixed(projected_label) == [
            (9, False),
            (13, True),
            (15, False),
            (42, True),
        ]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            boolean_join_filter()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            boolean_aggregates()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            predicate_counts()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conditional_arithmetic()
        if wide_join:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                wide_partition()
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                wide_conditional()
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                wide_ordered()
        for query in (grouped_predicate, distinct_predicate, ordered_predicate):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                query()
        assert read_mixed(mixed_predicate_order) == [(11,), (9,)]
        assert read_mixed(mixed_ordered_scores) == ([11, 9],)
        assert read_mixed(mixed_percentiles) == expected_percentiles
        assert read_mixed(shadowed_order) == [(9,), (15,), (13,), (42,)]
        assert read_mixed(mixed_boolean_filter) == [(9,)]
        assert read_mixed(branch_residual) == [("0-lower",), ("z-upper",)]
        assert read_mixed(mixed_residual) == [(11,)]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            mixed_rows()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            late_rank(6)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            aliased_rank(6)
        # The filter consumes a private input even with an empty public side.
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            wrapped_mixed_sum(rows[0][2], 12)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            joined_private()
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            private_rows()
        for query in (protected_cast_group, explain_sparse):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                query()
        _managed_sql_check(record_property, "decrypt-revoked")
        assert read_mixed(public_rows) == [("z-upper", 5)]
        _managed_sql_check(record_property, "public-retained")

    markers = (
        label_marker,
        pgp_text.encode(),
        pgp_bytes,
        binary_password.encode(),
        *(notes for _, _, notes in rows),
        *(notes for _, _, notes in link_rows),
        identity_link[2],
    )
    if load_rows:
        markers += (load_marker,)
    if wide_join:
        markers += (label_payload[:33],)
        assert not list(spill_root.iterdir())
    # The elected leader was stopped above. Keep every other process alive
    # through the final read, then drain writers before walking the files.
    # Compaction can retire a WAL run between enumeration and lstat.
    from process_lifecycle import stop_processes

    for process in (*cluster.data_procs, *cluster.metadata_procs):
        if process is not stopped:
            assert process.poll() is None, cluster.debug_logs()
    stop_processes(cluster.data_procs)
    stop_processes(cluster.metadata_procs)
    encoded_markers = markers + tuple(base64.b64encode(notes) for notes in markers)
    if wide_join:
        assert not list(spill_root.iterdir())
        assert_no_cleartext(cluster.root, encoded_markers)
        _managed_sql_check(record_property, "spill-clean")
    else:
        for node in range(4, 7):
            assert_no_cleartext(cluster.root / f"data-{node}-replicas", encoded_markers)
