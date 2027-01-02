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

"""Retained read checks for the voter and standby recovery drills."""

import logging
import re
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from dataclasses import dataclass, field, replace
from datetime import timedelta
from time import monotonic, sleep

import requests

from encryption_qualification import MODES, Workload
from recovery import operation_control
from recovery.evidence import canonical_json_sha256
from recovery_files import log_positions, recent_log_blocks
from test_context_sources_auth import _assert_query_withheld

_LOG = logging.getLogger(__name__)
_MAX_CAPTURE_ATTEMPTS = 3
_CONSISTENT_READ = "A consistent SQL statement read is temporarily unavailable."
_COMMAND_ADMISSION = "The metadata group could not admit the SQL command."
_CAPACITY = "SQL execution capacity is temporarily exhausted."


def _initial_read_refusal(payload):
    # The SQL wire can append the server's fixed hint to the message. The
    # transaction may have failed, but no result or effect can be present.
    return (
        payload.get("retryable") is True
        and payload.get("transaction_status") in ("failed", "in_transaction", "idle")
        and payload.get("message")
        in (
            _CONSISTENT_READ,
            _CONSISTENT_READ + " Retry the complete statement after a bounded delay.",
            _COMMAND_ADMISSION,
            _COMMAND_ADMISSION
            + " No SQL statement was executed. Retry after a bounded delay.",
            _CAPACITY + " No statement was admitted.",
        )
        and payload.keys().isdisjoint(
            {"rows", "columns", "rows_affected", "command_tag"}
        )
        and all(
            payload.get(field_name) is None
            for field_name in (
                "transaction_id",
                "session_id",
                "reconciliation_id",
                "status",
                "mutation_outcome",
                "admission_outcome",
                "ddl_receipt",
                "catalog_receipt",
            )
        )
    )


def _execution_marker(level, message):
    # Accept complete std.log and structlog records only. A quoted marker
    # inside a request body must never turn user data into a diagnostic.
    stamp = rb"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"
    prefix = {b"warn": b"warning", b"err": b"error", b"debug": b"debug"}[level]
    return re.compile(
        rb"(?m)^(?:%s: |%s %-5s \[default\] |"
        rb'(?P<json>{"ts":"%s","level":"%s","scope":"default","msg":"))?'
        rb'%s(?P<code>[A-Z][A-Za-z0-9_]{0,79})(?(json)"}|(?:\x1b\[0m)?)\r?\n'
        % (prefix, stamp, level, stamp, level, message)
    )


def _execution_errors(positions):
    # The SQL handler may see only RuntimeBoundaryFailure. Preserve the
    # callback's compile-time field name and original @errorName together.
    sql = _execution_marker(b"warn", rb"SQL execution internal failure err=")
    callback = _execution_marker(
        b"err",
        rb"runtime callback returned untransportable error "
        rb"method=(?P<method>[A-Za-z_][A-Za-z0-9_]{0,79}) err=",
    )
    boundary = _execution_marker(b"debug", rb"runtime boundary unclassified error=")
    codes, observations = set(), set()
    for _, block in recent_log_blocks(positions):
        codes.update(m["code"] for m in sql.finditer(block))
        for m in callback.finditer(block):
            observations.add(b"observed=callback/" + m["method"] + b"/" + m["code"])
        for m in boundary.finditer(block):
            observations.add(b"observed=boundary/" + m["code"])
    return b",".join(sorted(codes)[:3] + sorted(observations)[:3]).decode("ascii")


def _unconfirmed_errors(positions):
    # Only Debug emits this fixed marker. Keep the cause paired with its
    # cleanup error and never infer a confirmed abort from either of them.
    marker = re.compile(
        rb"(?m)^SQL transaction failure unconfirmed "
        rb"statement=([A-Z][A-Za-z0-9_]{0,79}) "
        rb"cleanup=([A-Z][A-Za-z0-9_]{0,79})\r?\n"
    )
    command = re.compile(
        rb"(?m)^SQL command outcome unconfirmed "
        rb"cause=([A-Z][A-Za-z0-9_]{0,79}) "
        rb"finish=(none|[A-Z][A-Za-z0-9_]{0,79}) entered=(true|false)\r?\n"
    )
    implicit = re.compile(
        rb"(?m)^implicit SQL failure stage=(statement|commit|abort|abort_inspect|abort_rollback) "
        rb"phase=(active|deciding|done|owned) mutation=(true|false) "
        rb"err=([A-Z][A-Za-z0-9_]{0,79})\r?\n"
    )
    scoped = re.compile(
        rb"(?m)^scoped SQL admission failure stage="
        rb"(payload|cohort|lock_cohort|admit|prepare|recover|session|session_receipt|"
        rb"session_scope|session_outbox_ack|session_native_recover|session_index_scope|"
        rb"session_load|session_read|session_reject_cancel|session_reject_release|session_reject_native|"
        rb"predecessor_resolve|predecessor_lock_release|command|seal) "
        rb"err=([A-Z][A-Za-z0-9_]{0,79})\r?\n"
    )
    preparation = re.compile(
        rb"(?m)^SQL participant preparation failed phase="
        rb"(admission|begin|locks|vote|ordinary_vote|observe_vote|capture_plan|capacity_request|"
        rb"capacity_reserve|capacity_verify|capacity_record|capture_vote|capture_receipt|prepared)\r?\n"
    )
    lock = re.compile(
        rb"(?m)^SQL native lock recovery failed phase="
        rb"(proof|lookup|release|metadata_read|metadata_retire) resolving=(true|false)\r?\n"
    )
    observations = set()
    phases = set()
    for _, block in recent_log_blocks(positions):
        for phase in preparation.findall(block):
            phases.add(b"observed=participant/" + phase)
        for phase, resolving in lock.findall(block):
            phases.add(b"observed=lock/" + phase + b"/" + resolving)
        for stage, phase, mutation, error in implicit.findall(block):
            observations.add(
                b"observed=implicit/" + b"/".join((stage, phase, mutation, error))
            )
        for stage, error in scoped.findall(block):
            observations.add(b"observed=scoped/" + stage + b"/" + error)
        for cause, cleanup in marker.findall(block):
            observations.add(b"statement=" + cause + b" cleanup=" + cleanup)
        for cause, finish, entered in command.findall(block):
            observations.add(
                b"cause=" + cause + b" finish=" + finish + b" entered=" + entered
            )
    # Preserve the specific failed release step even when command, implicit
    # scope and session layers also reported the same terminal failure.
    details = sorted(
        observations,
        key=lambda value: (not value.startswith(b"observed=scoped/session_"), value),
    )[:4]
    details = sorted(details) + sorted(phases)[:2]
    return ", ".join(value.decode("ascii") for value in details)


def _request_detail(response, payload):
    details = []
    status = payload.get("transaction_status")
    if status in ("idle", "in_transaction", "failed"):
        details.append(f"transaction={status}")
    elapsed = getattr(response, "elapsed", None)
    if isinstance(elapsed, timedelta) and elapsed >= timedelta(0):
        details.append(f"elapsed_ms={elapsed // timedelta(milliseconds=1)}")
    return details


def _cancellation_detail(response, payload, positions):
    # 57014 combines cancellation and several deadline boundaries. Record
    # the client's time to headers without inferring a cause from duration.
    details = []
    message = payload.get("message")
    for text, hint, label in (
        (
            "The SQL operation was canceled or its deadline expired.",
            " Reduce the operation's work or choose a suitable deadline.",
            "operation",
        ),
        (
            "The statement's deadline expired before it committed; nothing was applied.",
            " Retry with a longer deadline.",
            "before_commit",
        ),
        (
            "Request deadline exceeded before forwarding to the SQL owner.",
            "",
            "forward",
        ),
    ):
        if message in (text, text + hint):
            details.append(label)
            break
    details.extend(_request_detail(response, payload))
    # These local Debug markers may also belong to concurrent work. Never
    # disclose raw response text, identifiers, statements or log lines.
    marker = re.compile(
        rb"(?m)^(?:warning: )?managed_read_failure "
        rb"stage=(capture|confirm|native|owner|page|admission|endpoint) "
        rb"class=(Canceled|Cancelled|QueryCanceled|DeadlineExceeded|Timeout)\r?\n"
    )
    seen = {
        match
        for _, block in recent_log_blocks(positions)
        for match in marker.findall(block)
    }
    for stage, error in sorted(seen)[:3]:
        details.append(f"observed={stage.decode('ascii')}/{error.decode('ascii')}")
    return f" ({', '.join(details)})" if details else ""


class _StatementFailure(AssertionError):
    """Keep SQL, credentials and response bodies out of diagnostics."""

    def __init__(self, mode, phase, response, positions=()):
        try:
            payload = response.json()
        except ValueError:
            payload = None
        code = payload.get("code") if isinstance(payload, dict) else None
        if not isinstance(code, str) or not re.fullmatch("[0-9A-Z]{5}", code):
            code = "unknown"
        self.retry_capture = (
            phase == "capture"
            and response.status_code == 503
            and code == "53300"
            and _initial_read_refusal(payload)
        )
        detail = ""
        if code == "57014":
            detail = _cancellation_detail(response, payload, positions)
        if code == "XX000" and (cause := _execution_errors(positions)):
            detail = f" ({cause})"
        if code == "53300":
            message = payload.get("message")
            for text, label in (
                (_CONSISTENT_READ, "consistent_read"),
                (_COMMAND_ADMISSION, "admission"),
                (_CAPACITY, "capacity"),
                ("Durable SQL connection storage is unavailable.", "connection_store"),
                (
                    "The requested write is not yet visible within the readiness budget.",
                    "write_readiness",
                ),
            ):
                if isinstance(message, str) and message.startswith(text):
                    detail = f" ({label})"
                    break
        if code == "40003":
            # Distinguish ownership loss from a failed forward without
            # echoing response data. No uncertain outcome permits a retry.
            message = payload.get("message")
            for text, hint, label in (
                (
                    "SQL session ownership changed; reconcile the original"
                    " transaction before continuing.",
                    "Reconnect through the active session owner; do not"
                    " replay staged mutations.",
                    "session_owner",
                ),
                (
                    "The mutation outcome is unknown; it may already have committed.",
                    "Do not replay the statement. Use its transaction receipt"
                    " to reconcile the outcome.",
                    "mutation_outcome",
                ),
                (
                    "The peer may have executed the request; reconcile the"
                    " transaction before retrying.",
                    None,
                    "peer_outcome",
                ),
            ):
                if message == text or (hint and message == f"{text} {hint}"):
                    detail = f" ({label})"
                    break
            if context := _request_detail(response, payload):
                detail += f" ({', '.join(context)})"
            if errors := _unconfirmed_errors(positions):
                detail += f" ({errors})"
        if code == "40001":
            message = payload.get("message")
            for prefix, label in (
                ("The retained read snapshot is no longer available.", "snapshot_lost"),
                ("The native relation owner changed", "relation_owner"),
                ("The SQL connection scope or setting overlay changed", "connection"),
                ("The SQL setting definition changed", "settings"),
                ("The table or policy definition changed", "catalog"),
                ("The row security policy changed", "row_policy"),
                ("The transaction snapshot cannot include", "snapshot_too_old"),
                ("Could not serialize access", "serialization"),
            ):
                if isinstance(message, str) and message.startswith(prefix):
                    detail = f" ({label})"
                    break
        if code == "55000":
            message = payload.get("message")
            for text, label in (
                (
                    "SQL preparation authority is not configured.",
                    "preparation_authority",
                ),
                ("A participating physical store root is not enrolled.", "store_root"),
                ("The SQL connection belongs to another API node.", "connection_owner"),
            ):
                if message == text:
                    detail = f" ({label})"
                    break
        super().__init__(
            f"{mode} {phase} HTTP {response.status_code} SQLSTATE {code}{detail}"
        )


@contextmanager
def _release(phase, cleanup):
    """Still run cleanup if the read fails and preserve the first failure."""
    try:
        yield
    except BaseException as original:
        try:
            cleanup()
        except Exception as extra:
            if isinstance(original, _StatementFailure):
                original.retry_capture = False
            detail = str(extra) if isinstance(extra, _StatementFailure) else phase
            original.add_note(f"Cleanup also failed during {detail}")
        raise
    else:
        cleanup()


@contextmanager
def voter_statement(session, gateway, case, before, after, *, evidence, step, logs=()):
    """Own one repeatable-read cut on a surviving voter across a handoff."""
    assert case.mode == evidence.mode
    assert evidence.backend in ("raft", "quepaxa")
    assert step in ("reader_rewrap", "reader_rejoin")
    assert before and before.keys() <= after.keys()
    assert any(before[key]["body"] != after[key]["body"] for key in before)
    # Snapshot the expected images independently of mutable fixture rows.
    before = [[key, before[key]["body"]] for key in sorted(before)]
    after = [[key, after[key]["body"]] for key in sorted(after)]
    connections, transactions = set(), set()
    deadline = monotonic() + 30
    with ExitStack() as held:
        for attempt in range(1, _MAX_CAPTURE_ATTEMPTS + 1):
            try:
                compare = held.enter_context(
                    _voter_attempt(
                        session,
                        gateway,
                        case,
                        before,
                        after,
                        evidence,
                        step,
                        logs,
                        connections,
                        transactions,
                    )
                )
            except _StatementFailure as failure:
                # __enter__ has already unwound ROLLBACK and close. A failed
                # cleanup makes the original refusal terminal.
                if (
                    not failure.retry_capture
                    or attempt == _MAX_CAPTURE_ATTEMPTS
                    or monotonic() + 1 >= deadline
                ):
                    if attempt > 1:
                        failure.add_note(f"Initial reader attempts={attempt}")
                    raise
                _LOG.warning(
                    "%s-%s %s initial capture refused after attempt %d",
                    evidence.backend,
                    case.mode,
                    step,
                    attempt,
                )
                sleep(1)
                if monotonic() >= deadline:
                    failure.add_note(f"Initial reader attempts={attempt}")
                    raise
                continue
            _LOG.info(
                "%s-%s %s initial capture attempts=%d",
                evidence.backend,
                case.mode,
                step,
                attempt,
            )
            # No error from a transition, held reader, or cleanup can
            # reenter the admission loop after this point.
            yield compare
            return


@contextmanager
def _sql_connection(session, gateway_url, case, connections, transactions, logs=()):
    """One connection and explicit read transaction, including error cleanup."""
    # A wire execution budget opts into idle-only connection admission.
    # Bound active requests at the client and forbid owner redirects.
    options = {"timeout": (5, 35), "allow_redirects": False}
    opened = session.post(gateway_url + "/sql/connections", json={}, **options)
    if opened.status_code != 200:
        raise _StatementFailure(case.mode, "open", opened)
    connection = opened.json()["connection_id"]
    assert isinstance(connection, str) and connection
    transaction = None

    def execute(statement, phase, *, endpoint=gateway_url, held=True):
        payload = {"statement": statement}
        if held:
            payload["connection_id"] = connection
        headers = {} if held else {"x-antfly-timeout-ms": "30000"}
        positions = tuple(log_positions(logs))
        response = session.post(
            endpoint + "/sql", json=payload, headers=headers, **options
        )
        if phase == "withdrawn":
            return denied(case, response, 403)
        if response.status_code != 200:
            raise _StatementFailure(case.mode, phase, response, positions)
        result = response.json()
        if phase == "begin":
            return result
        if phase in ("rollback", "fresh", "released"):
            if (
                result.get("transaction_status") != "idle"
                or result.get("session_id") is not None
            ):
                raise AssertionError(f"{case.mode} {phase} had an active transaction")
        elif (
            result.get("transaction_status") != "in_transaction"
            or result.get("session_id") != transaction
        ):
            raise AssertionError(f"{case.mode} {phase} lost the original transaction")
        if phase == "rollback" and result.get("command_tag") != "ROLLBACK":
            raise AssertionError("missing rollback confirmation")
        return result

    def close():
        closed = session.delete(
            f"{gateway_url}/sql/connections/{connection}", **options
        )
        if closed.status_code not in (200, 204):
            raise _StatementFailure(case.mode, "close", closed)
        if closed.status_code == 200 and closed.json() != {}:
            raise AssertionError("unexpected connection close response")

    @contextmanager
    def repeatable_read():
        nonlocal transaction
        begun = execute("BEGIN", "begin")
        with _release("rollback", lambda: execute("ROLLBACK", "rollback")):
            transaction = begun.get("session_id")
            if (
                begun.get("transaction_status") != "in_transaction"
                or not isinstance(transaction, str)
                or not transaction
                or transaction in transactions
            ):
                raise AssertionError("initial reader did not open a fresh transaction")
            transactions.add(transaction)
            execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY", "set")
            yield

    with _release("close", close):
        if connection in connections:
            raise AssertionError("initial reader reused a closed connection")
        connections.add(connection)
        yield execute, repeatable_read


@contextmanager
def _voter_attempt(
    session,
    gateway,
    case,
    before,
    after,
    evidence,
    step,
    logs,
    connections,
    transactions,
):
    gateway_node, gateway_url = gateway
    baseline = set(case.rows) | {"new"}
    # Include new keys absent at admission. A schema-less document does
    # not expose body as a named SQL column.
    body = "_doc->>'body'" if case.mode == "document" else '"body"'
    keys = ",".join("'" + key.replace("'", "''") + "'" for key, _ in after)
    table = case.table.replace('"', '""')
    select = f'SELECT _id,{body} FROM "{table}" WHERE _id IN ({keys}) ORDER BY _id'

    def check(result, expected):
        rows = result["rows"]
        if rows != expected:
            raise AssertionError(f"{case.mode} reader returned a different image")
        return deepcopy(rows)

    observed = {}
    comparisons = 0

    def compare(receiver, endpoint):
        # The receiver can route SQL. The caller checks its local ranges
        # separately before passing its endpoint here.
        nonlocal comparisons
        comparisons += 1
        assert comparisons == 1 and receiver != gateway_node and endpoint != gateway_url
        fresh = check(execute(select, "fresh", endpoint=endpoint, held=False), after)
        retained = check(execute(select, "retained"), before)
        latest = dict(fresh)
        observed.update(
            receiver=receiver,
            fresh_rows=len(fresh),
            rewritten_rows=sum(latest[k] != value for k, value in retained),
            fresh_sha256=canonical_json_sha256(fresh),
            retained_sha256=canonical_json_sha256(retained),
        )

    with _sql_connection(
        session, gateway_url, case, connections, transactions, logs
    ) as (execute, repeatable_read):
        with repeatable_read():
            captured = check(execute(select, "capture"), before)
            yield compare
            assert comparisons == 1 and observed, (
                "missing or repeated reader comparison"
            )
        # Reusing the same connection after rollback must drop the old cut.
        released = check(execute(select, "released"), after)
    # Publish only after successful rollback, reread and connection close.
    if step == "reader_rejoin":
        observed["baseline_sha256"] = canonical_json_sha256(
            [row for row in captured if row[0] in baseline]
        )
    evidence.record_reader(
        step,
        gateway=gateway_node,
        before_rows=len(captured),
        before_sha256=canonical_json_sha256(captured),
        released_sha256=canonical_json_sha256(released),
        **observed,
    )


@dataclass(frozen=True)
class _Listener:
    api_url: str
    session: requests.Session = field(repr=False)


@contextmanager
def bearer_reader(client, credential):
    # Keep a reader's identity independent of the concurrent admin session.
    with requests.Session() as session:
        session.trust_env = False
        session.headers["Authorization"] = f"Bearer {credential['encoded']}"
        yield _Listener(client.url, session)


@contextmanager
def held_statement(api, case, credential, connections, transactions, *, logs=()):
    """Keep one authenticated transaction open across the caller's transition."""
    query = f'SELECT "body" FROM "{case.table}"'
    original = sorted([row["body"]] for row in case.rows.values())
    with (
        bearer_reader(api, credential) as reader,
        _sql_connection(
            reader.session, reader.api_url, case, connections, transactions, logs
        ) as (execute, repeatable_read),
        repeatable_read(),
    ):

        def retained(phase):
            result = execute(query, phase)
            if phase == "withdrawn":
                return result.status_code
            if sorted(result["rows"]) != original:
                raise AssertionError(f"{case.mode} SQL reader lost its pre-write view")
            # execute checks HTTP 200 and the original transaction identity.
            return 200

        yield retained


@contextmanager
def revocable_statement(api, permissions, case, updated, credential, *, logs=()):
    """Hold the pre-write view, then remove its read grant without deleting the key."""
    assert case.rows != updated.rows
    with held_statement(api, case, credential, set(), set(), logs=logs) as retained:
        retained("capture")
        yield
        retained("retained")
        withdraw(api, permissions, case)
        try:
            # The same open connection and bearer must be denied while the
            # independent admin can still read the replacement image.
            retained("withdrawn")
            positions = tuple(log_positions(logs))
            control = api.request_raw(
                "POST",
                "/sql",
                json={"statement": f'SELECT "body" FROM "{case.table}"'},
                timeout=30,
                allow_redirects=False,
            )
            if control.status_code != 200:
                raise _StatementFailure(case.mode, "admin_control", control, positions)
            allowed(updated, control)
        finally:
            api.post(permissions, grant(case))


@dataclass(frozen=True)
class StandbyPage:
    """A native ordered page retained on the primary before replay.

    HA does not admit POST /sql. Its query continuation is durable across
    a primary restart, and bound to that primary's artifact repository.
    """

    origin: str
    case: Workload = field(repr=False)
    continuation: dict = field(repr=False)
    _warm_binding: str | None = field(default=None, repr=False)

    @staticmethod
    def _post(session, endpoint, case, request):
        response = session.post(
            f"{endpoint}/tables/{case.table}/query",
            headers={"Prefer": "retained-snapshot"},
            json=deepcopy(request),
            timeout=operation_control.request_timeout(30),
            allow_redirects=False,
        )
        operation_control.check()
        return response

    @staticmethod
    def _first_request():
        return {
            "query": {"match_all": {}},
            "order_by": [{"field": "_id"}],
            "fields": ["body"],
            "limit": 1,
        }

    @classmethod
    def capture(cls, backend, case, *, responses=None):
        # Workload is frozen but its source dictionaries are mutable. A
        # caller's in-place rewrite must never change the expected page.
        case = deepcopy(case)
        first = cls._first_request()
        response = cls._post(backend.session, backend.api_url, case, first)
        assert response.status_code == 200, (case.mode, response.status_code)
        (page,) = response.json()["responses"]
        (hit,) = page["hits"]["hits"]
        key = min(case.rows)
        if hit["_id"] != key or hit["_source"] != case.rows[key]:
            raise AssertionError("standby reader captured a different first row")
        token = page["remote_snapshot"]
        if (
            not isinstance(token, str)
            or not token.startswith("native2:")
            or not token[8:]
        ):
            raise AssertionError("standby reader did not capture a native continuation")
        assert hit["_sort"]
        if responses is not None:
            responses.append(response)
        return cls(
            backend.api_url,
            case,
            dict(
                first,
                remote_snapshot=token,
                search_after=deepcopy(hit["_sort"]),
                limit=len(case.rows) + 1,
            ),
        )

    def resume(self, backend, *, responses=None):
        assert backend.api_url == self.origin
        response = self._post(
            backend.session, self.origin, self.case, self.continuation
        )
        assert response.status_code == 200, (self.case.mode, response.status_code)
        (page,) = response.json()["responses"]
        if page["remote_snapshot"] != self.continuation["remote_snapshot"]:
            raise AssertionError("standby reader changed its retained token")
        # Compare the complete tail of this cut, including any rewritten row.
        resumed = [[hit["_id"], hit["_source"]] for hit in page["hits"]["hits"]]
        expected = [[key, self.case.rows[key]] for key in sorted(self.case.rows)[1:]]
        if resumed != expected:
            raise AssertionError("standby reader returned a different image")
        if responses is not None:
            responses.append(response)
        return dict(
            page_sha256=canonical_json_sha256(page["remote_snapshot"]),
            resumed_rows=len(resumed),
            expected_sha256=canonical_json_sha256(expected),
            resumed_sha256=canonical_json_sha256(resumed),
        )

    def assert_current(self, reader, current, *, responses=None):
        """Prove the same retained-query surface serves the post-replay image."""
        assert (current.mode, current.table) == (self.case.mode, self.case.table)
        fresh = StandbyPage.capture(
            reader,
            replace(current, rows=current.rows | {"later": current.later}),
            responses=responses,
        )
        if (
            fresh.continuation["remote_snapshot"]
            == self.continuation["remote_snapshot"]
        ):
            raise AssertionError("new reader reused the pre-write cut")
        observed = fresh.resume(reader, responses=responses)
        # The continuation stays with the caller. Only the digest of its
        # token and the verified tail returned by this listener are public.
        return fresh, dict(
            fresh_page_sha256=observed["page_sha256"],
            fresh_tail_rows=observed["resumed_rows"],
            fresh_tail_sha256=observed["resumed_sha256"],
        )

    def _assert_withheld(self, response, status, current):
        _assert_query_withheld(
            response,
            ('"remote_snapshot"', '"_id"', '"row"', '"body"', '"later"'),
            (status,),
        )
        withheld = (
            "native2:",
            *(key for key in self.case.rows if key != "later"),
            *(row["body"] for row in self.case.rows.values()),
            *(row["body"] for row in current.rows.values()),
            self.case.later["body"],
        )
        if any(name.lower() == "x-antfly-version" for name in response.headers) or any(
            value in content
            for content in (response.text, *response.headers.values())
            for value in withheld
        ):
            raise AssertionError("denied standby reader disclosed retained data")

    def assert_promoted_unavailable(self, backend, current, *, responses=None):
        # The promoted host has the same data, but never owned this cut.
        assert backend.api_url != self.origin
        promoted = self._post(
            backend.session, backend.api_url, self.case, self.continuation
        )
        self._assert_withheld(promoted, 409, current)
        assert promoted.json() == {"error": "retained_query_snapshot_unavailable"}
        # A listener rejecting every continuation cannot prove fencing.
        if responses is not None:
            responses.append(promoted)
        _, control = self.assert_current(backend, current, responses=responses)
        return dict(promoted_status=promoted.status_code, **control)

    def _binding(self, credential, control):
        # Private to the fixture. Bind the exact request, expected image and
        # both bearer values, even if a credential is replaced under the same
        # key ID. Neither the binding nor its inputs go into the receipt.
        return canonical_json_sha256(
            [
                self.origin,
                self.case.mode,
                self.case.table,
                self.case.rows,
                self.continuation,
                (credential["key_id"], credential["encoded"]),
                (control["key_id"], control["encoded"]),
            ]
        )

    def assert_withdrawn(self, client, credential, control):
        # This credential was valid when the primary issued and resumed the
        # page. Its withdrawal must win even on a listener missing that cut.
        assert credential["key_id"] != control["key_id"]
        responses = []
        with bearer_reader(client, credential) as withdrawn:

            def deny(request, current):
                response = self._post(
                    withdrawn.session, withdrawn.api_url, self.case, request
                )
                self._assert_withheld(response, 401, current)
                responses.append(response)

            deny(self.continuation, self.case)
            with bearer_reader(client, control) as reader:
                fresh, _ = self.assert_current(reader, self.case, responses=responses)
            # The sibling key just resumed this valid cut on this listener.
            # Its warmed account must not restore authority to the retired key.
            deny(fresh.continuation, fresh.case)
            deny(self._first_request(), fresh.case)
        # Keep the sibling's exact page for the promoted listener's restart.
        # A newly captured page on the cold process proves a different claim.
        return responses, replace(
            fresh, _warm_binding=fresh._binding(credential, control)
        )

    def assert_reopened(self, client, current, credential, control):
        """Retry the promoted writer's warm continuation with both identities."""
        assert client.url == self.origin
        assert (self.case.mode, self.case.table) == (current.mode, current.table)
        current.assert_rows(self.case.rows, include_later=True)
        if self._warm_binding != self._binding(credential, control):
            raise AssertionError("standby restart changed the warm page or its readers")
        responses = []
        with bearer_reader(client, credential) as withdrawn:

            def deny():
                response = self._post(
                    withdrawn.session, self.origin, self.case, self.continuation
                )
                self._assert_withheld(response, 401, current)
                responses.append(response)

            # Check both before and after the successful reader warms the
            # account. No first-page request can replace the original cut.
            deny()
            with bearer_reader(client, control) as reader:
                self.resume(reader, responses=responses)
            deny()
        return responses

    def assert_fenced(self, backend, current, *, responses=None):
        assert backend.api_url != self.origin
        former = self._post(backend.session, self.origin, self.case, self.continuation)
        self._assert_withheld(former, 503, current)
        assert former.json()["code"] == "read_requires_primary"
        if responses is not None:
            responses.append(former)
        return dict(
            page_sha256=canonical_json_sha256(self.continuation["remote_snapshot"]),
            former_status=former.status_code,
            **self.assert_promoted_unavailable(backend, current, responses=responses),
        )


def raft_reader_authority(snapshots, group, owners):
    """Require the named voters and all catalog replicas to agree before dispatch."""
    if not snapshots or not owners:
        return None
    agreed = None
    for snapshot in snapshots:
        if snapshot is None:
            return None
        reports = [
            (int(store["store_id"]), status)
            for store in snapshot["stores"]
            for status in store.get("group_statuses", ())
            if int(status["group_id"]) == group and status.get("local_voter")
        ]
        if len(reports) != len(owners) or {node for node, _ in reports} != owners:
            return None
        leaders = [node for node, state in reports if state.get("local_leader")]
        terms = {int(state.get("raft_term", 0)) for _, state in reports}
        if len(leaders) != 1 or len(terms) != 1 or 0 in terms:
            return None
        if any(
            int(state.get("raft_applied_index", 0)) <= 0
            or state.get("joint_consensus")
            or state.get("transition_pending")
            for _, state in reports
        ):
            return None
        merged = [
            item
            for item in snapshot["merged_group_statuses"]
            if int(item["group_id"]) == group
        ]
        if (
            len(merged) != 1
            or not merged[0].get("leader_known")
            or int(merged[0]["leader_store_id"]) != leaders[0]
        ):
            return None
        current = (leaders[0], terms.pop())
        if agreed is not None and current != agreed:
            return None
        agreed = current
    return agreed


def cases():
    return tuple(Workload(mode, f"retained_{mode}") for mode in MODES)


def definition(case):
    table = case.definition()
    if case.mode == "document":
        # A named SQL projection needs a declared document field.
        table["schema"] = {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {"body": {"type": "string"}},
                        "required": ["body"],
                    }
                }
            },
        }
    return table


def grant(case):
    return {"resource": case.table, "resource_type": "table", "type": "read"}


def withdraw(api, permissions, case):
    response = api.request_raw(
        "DELETE", f"{permissions}?resource={case.table}&resourceType=table"
    )
    assert response.status_code == 204, response.status_code


def fetch(api, case, credential):
    # Leave the admin session free to withdraw the key while the remote
    # reader waits for the intercepted page. No retry across a policy edit.
    return requests.post(
        f"{api.url}/sql",
        json={"statement": f'SELECT "body" FROM "{case.table}"'},
        headers={"Authorization": f"Bearer {credential['encoded']}"},
        timeout=30,
    )


def allowed(case, response, *, streamed=False):
    assert response.status_code == 200, (case.mode, response.status_code)
    expected = [[value["body"]] for value in case.rows.values()]
    if streamed:
        expected.append([case.later["body"]])
    assert sorted(response.json()["rows"]) == sorted(expected)
    return response


def denied(case, response, status):
    private = (
        '"rows"',
        '"columns"',
        '"sql_nulls"',
        '"resolved_indexes"',
        *case.rows,
        *(row["body"] for row in case.rows.values()),
        case.later["body"],
    )
    _assert_query_withheld(response, private, (status,))
    if status == 403:
        assert response.json()["code"] == "42501"
    return response
