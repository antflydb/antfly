# SPDX-License-Identifier: Apache-2.0
"""Regression tests for matched trials and ambiguous writes at the fault cut."""

import errno
import io
import json
import os
import signal
import tempfile
import unittest
import urllib.error
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPMessage
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import Mock, patch
from unittest.mock import call as expected_call

from archive_hosted_comparison import export, replay
from hosted_catalog_recovery import (
    CatalogFaultCut,
    ColdReader,
    ContendedCounter,
    CrashRead,
    PlacedTableReadiness,
    SqlCatalogFixture,
    UnconfirmedIncrement,
    assert_data_capacity_failure,
    assert_mixed_document,
    assert_storage_error_transport,
    catalog_sequence_identities,
    check_counter_history,
    check_unconfirmed_sequence,
    crash_payload,
    create_mixed_catalog_objects,
    drive_wal_fault,
    exercise_public_cutover_traffic,
    journal_counters,
    journal_deltas,
    longest_ack_gap_ms,
    measure_cutover_stage,
    measure_public_mixed_rows,
    measure_public_voter_crash,
    placement_intents_complete,
    read_cold_receipt,
    read_mixed_document,
    recovery_snapshot,
    request,
    restart_catalog_majority,
    stop_catalog_writer,
    submit_relocation_transaction,
    verify_identified_receipt,
    verify_relocated_transactions,
    write_failure_evidence,
    write_identified_batch,
)
from hosted_failover_comparison import (
    PROFILES,
    arguments,
    catalog_totals,
    digest,
    retained_storage,
    trial_medians,
    trial_metrics,
    verify,
    verify_append_sync,
    verify_voter_counts,
)


def voter_samples(data=3, metadata=3):
    def readings(start, end):
        return {"initial": {"live_voters": start}, "final": {"live_voters": end}}

    return {
        "samples": 2,
        "data": readings(3, data),
        "metadata": readings(3, metadata),
        "cluster": readings(6, data + metadata),
    }


class VoterCountTests(unittest.TestCase):
    def test_only_the_expected_voter_may_exit(self):
        for profile, samples in (
            ("steady", voter_samples(data=2)),
            ("contended", voter_samples(metadata=2)),
            ("metadata_crash", voter_samples(data=2)),
            ("catalog_concurrent_crash", voter_samples(metadata=2, data=2)),
            ("public_voter_crash", voter_samples()),
        ):
            with self.subTest(profile=profile), self.assertRaises(ValueError):
                verify_voter_counts(samples, profile)

    def test_rejects_missing_or_inconsistent_observations(self):
        for role, boundary in (("data", "initial"), ("cluster", "final")):
            samples = voter_samples(data=2)
            del samples[role][boundary]
            with self.assertRaisesRegex(ValueError, f"live {role} voters"):
                verify_voter_counts(samples, "public_voter_crash")


class CatalogSurvivorTests(unittest.TestCase):
    @staticmethod
    def outcomes(*values):
        headers = HTTPMessage()
        for value in values:
            headers.add_header("X-Antfly-Raft-Mutation-Outcome", value)
        return headers

    def test_create_requires_a_committed_success_receipt(self):
        committed = self.outcomes("committed-v1")
        success = b'{"success":{"revision":1}}'
        catalog = SqlCatalogFixture(Mock())
        self.assertEqual(
            catalog.created((200, success, committed)), {"success": {"revision": 1}}
        )
        for response in (
            (200, b'{"rejected":"CatalogOccupancyNotReady"}', committed),
            (200, b'{"rejected":"CatalogGenerationChanged"}', committed),
            (200, b"null", committed),
            (200, success, self.outcomes("unknown-v1")),
            (200, success, self.outcomes("committed-v1", "unknown-v1")),
            (503, success, committed),
        ):
            with self.subTest(response=response), self.assertRaises(AssertionError):
                catalog.created(response)

    def test_create_retry_requires_one_unambiguous_refusal(self):
        command = {"mutation": {"table_id": 7}}
        success = (200, b'{"success":{}}', self.outcomes("committed-v1"))
        for outcomes, retry in (
            (("not-proposed-v1",), True),
            (("not-applied-v1",), True),
            ((), False),
            (("unknown-v1",), False),
            (("committed-v1",), False),
            (("not-applied-v1", "unknown-v1"), False),
            (("not-proposed-v1", "not-proposed-v1"), False),
        ):
            with self.subTest(outcomes=outcomes):
                refused = (503, b"DeadlineExceeded", self.outcomes(*outcomes))
                catalog = SqlCatalogFixture(Mock())
                catalog.sql_catalog = Mock(side_effect=[refused, success])
                with patch("hosted_catalog_recovery.time.sleep"):
                    result = catalog.submit(1, command)
                self.assertEqual(result, success if retry else refused)
                self.assertEqual(
                    catalog.sql_catalog.call_args_list,
                    [expected_call(1, {"sql_catalog_mutate": command})] * (1 + retry),
                )

    def test_decoder_timeout_repeats_preparation_with_the_original_nonce(self):
        catalog = SqlCatalogFixture(Mock())
        ambiguous = (
            503,
            b"MetadataMutationOutcomeUnknown",
            self.outcomes("unknown-v1"),
        )
        catalog.sql_catalog = Mock(
            side_effect=[ambiguous, (200, b'{"prepared":true}', self.outcomes())]
        )
        with patch("hosted_catalog_recovery.time.sleep"):
            self.assertEqual(catalog.prepare(1, "rows", "test"), {"prepared": True})
        first, second = catalog.sql_catalog.call_args_list
        self.assertEqual(first, second)
        self.assertEqual(first.args[1].keys(), {"sql_catalog_prepare"})
        catalog.sql_catalog = Mock(return_value=ambiguous)
        self.assertEqual(catalog.submit(1, {"mutation": {}}), ambiguous)
        catalog.sql_catalog.assert_called_once()

    def test_decoder_rejoin_requires_a_proven_refusal_and_two_empty_receipts(self):
        command = {"mutation": {"table_id": 7}}
        reason = b"TableTopologyProtocolUpgradeRequired"
        rejected = (426, reason, self.outcomes("not-proposed-v1"))
        for reply, receipts in (
            ((426, reason, self.outcomes()), []),
            ((426, reason, self.outcomes("unknown-v1")), []),
            ((426, b"unexpected error", rejected[2]), []),
            ((503, reason, rejected[2]), []),
            (rejected, [{"success": {}}]),
            (rejected, [None, {"success": {}}]),
        ):
            with self.subTest(reply=reply, receipts=receipts):
                catalog = SqlCatalogFixture(Mock())
                catalog.submit = Mock(return_value=reply)
                catalog.observe = Mock(side_effect=receipts)
                with self.assertRaises(AssertionError):
                    catalog.rejoin_create_decoder(command, 2, 1, (2, 3))
                catalog.submit.assert_called_once_with(2, command)
                catalog.cluster.start.assert_not_called()

    def test_decoder_rejoin_checks_both_survivors_before_electing_a_writer(self):
        command = {"mutation": {"table_id": 7}}
        catalog = SqlCatalogFixture(Mock())
        catalog.submit = Mock(
            return_value=(
                426,
                b"TableTopologyProtocolUpgradeRequired",
                self.outcomes("not-proposed-v1"),
            )
        )
        catalog.observe = Mock(return_value=None)
        with (
            patch("hosted_catalog_recovery.await_ready") as ready,
            patch("hosted_catalog_recovery.await_raft_metadata_leader", return_value=3),
        ):
            result = catalog.rejoin_create_decoder(command, 2, 1, (2, 3))
        ready.assert_called_once_with(catalog.cluster, (1, 2, 3))
        self.assertEqual(result, 3)
        self.assertEqual(
            catalog.observe.call_args_list,
            [expected_call(2, command), expected_call(3, command)],
        )
        catalog.submit.assert_called_once_with(2, command)

    def test_baseline_stops_only_the_writer(self):
        cluster = Mock(processes={i: Mock() for i in (1, 2, 3)})
        with patch("hosted_catalog_recovery.time.sleep") as wait:
            stop_catalog_writer(cluster, 2, 0)
        cluster.stop.assert_called_once_with(2)
        wait.assert_not_called()
        for process in cluster.processes.values():
            process.send_signal.assert_not_called()

    def test_metadata_pause_brackets_writer_loss_and_records_the_survivors(self):
        trace = Mock()
        trace.first.poll.return_value = trace.third.poll.return_value = None
        cluster = Mock(
            processes={1: trace.first, 2: Mock(), 3: trace.third}, stop=trace.stop
        )
        with (
            patch("hosted_catalog_recovery.time.sleep", trace.wait),
            patch("sys.stdout", new_callable=io.StringIO) as report,
        ):
            stop_catalog_writer(cluster, 2, 5350)
        self.assertEqual(
            trace.mock_calls,
            [
                expected_call.first.poll(),
                expected_call.first.send_signal(signal.SIGSTOP),
                expected_call.third.poll(),
                expected_call.third.send_signal(signal.SIGSTOP),
                expected_call.stop(2),
                expected_call.wait(5.35),
                expected_call.third.send_signal(signal.SIGCONT),
                expected_call.first.send_signal(signal.SIGCONT),
            ],
        )
        event = json.loads(report.getvalue())
        self.assertEqual(event["survivors"], [1, 3])
        self.assertEqual(event["requested_ms"], 5350)
        cluster.processes[2].send_signal.assert_not_called()

    def test_pause_failure_resumes_every_process_already_stopped(self):
        for failure in ("pause", "stop", "wait"):
            with (
                self.subTest(failure=failure),
                patch("hosted_catalog_recovery.time.sleep") as wait,
            ):
                first, last = Mock(), Mock()
                first.poll.return_value = last.poll.return_value = None
                cluster = Mock(processes={1: first, 2: Mock(), 3: last})
                fault = {"pause": last.send_signal, "stop": cluster.stop, "wait": wait}
                fault[failure].side_effect = RuntimeError(failure)
                with self.assertRaisesRegex(RuntimeError, failure):
                    stop_catalog_writer(cluster, 2, 3000)
                resumed = [expected_call(signal.SIGSTOP), expected_call(signal.SIGCONT)]
                self.assertEqual(first.send_signal.call_args_list, resumed)
                if failure != "pause":
                    self.assertEqual(last.send_signal.call_args_list, resumed)

    def test_crash_on_other_survivor_is_reported_before_cold_restart(self):
        cluster = Mock(processes={2: Mock(), 3: Mock()})
        cluster.processes[2].poll.return_value = None
        cluster.processes[3].poll.return_value = -6
        with self.assertRaisesRegex(AssertionError, "voter 3 .*status -6"):
            restart_catalog_majority(cluster)
        cluster.stop.assert_not_called()

    @patch("hosted_catalog_recovery.await_ready")
    @patch("hosted_catalog_recovery.start_catalog_voter")
    def test_intentional_owner_loss_allows_restart_of_survivors(self, start, ready):
        cluster = Mock(processes={1: Mock(), 3: Mock()})
        for process in cluster.processes.values():
            process.poll.return_value = None
        restart_catalog_majority(cluster, voters=(1, 3))
        self.assertEqual([c.args[1] for c in start.call_args_list], [1, 3])
        ready.assert_called_once_with(cluster, (1, 3))


class RecoverySnapshotTests(unittest.TestCase):
    unavailable = (
        503,
        b"metadata authority unavailable",
        {
            "X-Antfly-Metadata-Not-Leader": "true",
            "Retry-After": "1",
        },
    )

    def setUp(self):
        self.cluster = Mock(cluster={"1": {"orchestration_url": "http://node"}})
        for name in ("service_token", "json_response", "time.sleep", "time.monotonic"):
            mock = patch("hosted_catalog_recovery." + name)
            setattr(self, name.split(".")[-1], mock.start())
            self.addCleanup(mock.stop)
        self.monotonic.return_value = 10

    def test_authority_read_retries_with_remaining_time(self):
        self.monotonic.side_effect = [10, 10, 11]
        self.json_response.side_effect = [self.unavailable, (200, b'{"tables":[]}', {})]
        self.assertEqual(recovery_snapshot(self.cluster, 1, 13), {"tables": []})
        self.sleep.assert_called_once_with(1)
        for call, timeout in zip(
            self.json_response.call_args_list, [3, 2], strict=True
        ):
            self.assertEqual(
                call.args,
                ("http://node/internal/v1/catalog/linearizable-snapshot", "POST", {}),
            )
            self.assertEqual(call.kwargs["timeout"], timeout)

    def test_no_retry_without_hint_or_time_for_another_read(self):
        for reply in ((503, b"busy", {}), self.unavailable):
            self.json_response.return_value = reply
            with self.assertRaises(AssertionError):
                recovery_snapshot(self.cluster, 1, 11)
        self.assertEqual(self.json_response.call_count, 2)
        self.sleep.assert_not_called()

    def test_persistent_refusal_is_bounded(self):
        self.json_response.return_value = self.unavailable
        with self.assertRaises(AssertionError):
            recovery_snapshot(self.cluster, 1, 60)
        self.assertEqual(self.json_response.call_count, 3)
        self.assertEqual(self.sleep.call_count, 2)

    def test_authority_hint_cannot_retry_an_ambiguous_table_create(self):
        self.json_response.return_value = self.unavailable
        result = request(self.cluster, 1, "POST", "/internal/v1/tables/companion", {})
        self.assertEqual(result, self.unavailable[:2])
        self.json_response.assert_called_once()
        self.sleep.assert_not_called()


class RelocationOutcomeTests(unittest.TestCase):
    def test_pending_decisions_require_recovery_on_every_shard(self):
        tables = ("left", "right")
        doc = {"count": 4}
        found = (200, json.dumps(doc).encode())
        missing = (404, b"")
        for status in (
            "committed_recovery_pending",
            "committed_visibility_pending",
            "committed_repair_required",
        ):
            with self.subTest(status=status):
                reply = {
                    "status": status,
                    "tables": {table: {"inserted": 1} for table in tables},
                }
                with patch(
                    "hosted_catalog_recovery.json_response",
                    return_value=(202, json.dumps(reply), {}),
                ) as post:
                    result = submit_relocation_transaction("api", tables, [], "k", doc)
                post.assert_called_once()
                self.assertEqual(result, status)
                attempts = [("k", doc, result, None)]
                for pair in ((found, missing), (missing, missing)):
                    with (
                        patch("hosted_catalog_recovery.json_request", side_effect=pair),
                        self.assertRaises(AssertionError),
                    ):
                        verify_relocated_transactions("api", tables, attempts)
                with patch("hosted_catalog_recovery.json_request", return_value=found):
                    self.assertEqual(
                        verify_relocated_transactions("api", tables, attempts), {"k"}
                    )


class WalPressureTests(unittest.TestCase):
    marker = b"warning: QuePaxa WAL full group_id=12 voter=100 available_bytes=1024\n"

    def setUp(self):
        self.path = Mock()
        self.log = io.BytesIO(self.marker)
        self.path.open.return_value = self.log
        self.batch = {"sync_level": "write", "transforms": [{"key": "first"}]}
        self.headers = {"Idempotency-Key": "12:full-disk"}
        for name in ("json_request", "time.sleep", "time.monotonic"):
            mock = patch("hosted_catalog_recovery." + name)
            setattr(self, name.split(".")[-1], mock.start())
            self.addCleanup(mock.stop)

    def drive(self):
        return drive_wal_fault(
            "http://writer/batch",
            self.batch,
            self.headers,
            self.path,
            len(self.marker),
            12,
            100,
        )

    def test_unknown_response_before_wal_fault_keeps_identity_and_deadline(self):
        def send(*args, **kwargs):
            self.log.seek(0, io.SEEK_END)
            if self.json_request.call_count == 1:
                self.log.write(b"lsm maintenance failed: error.NoSpaceLeft\n")
                self.log.write(self.marker.replace(b"voter=100", b"voter=101"))
                return 409, b'{"code":"transaction_outcome_unknown","retryable":true}'
            self.log.write(self.marker)
            return 503, b"unavailable"

        self.json_request.side_effect = send
        self.monotonic.side_effect = [10, 10, 11, 12]
        self.assertEqual(self.drive(), [409, 503])
        self.assertEqual(self.json_request.call_count, 2)
        for call, timeout in zip(
            self.json_request.call_args_list, (35, 33), strict=True
        ):
            self.assertEqual(call.args, ("http://writer/batch", "POST", self.batch))
            self.assertEqual(call.kwargs, {"headers": self.headers, "timeout": timeout})

    def test_prior_wal_marker_and_failed_request_do_not_prove_this_fault(self):
        self.monotonic.side_effect = [10, 10, 45]
        self.json_request.return_value = 504, b"timeout"
        with self.assertRaisesRegex(AssertionError, "WAL fault not observed"):
            self.drive()
        self.json_request.assert_called_once()
        self.sleep.assert_not_called()

    def test_an_unretryable_conflict_cannot_drive_a_second_probe(self):
        self.monotonic.side_effect = [10, 10]
        self.json_request.return_value = (
            409,
            b'{"code":"transaction_outcome_unknown","retryable":false}',
        )
        with self.assertRaises(AssertionError):
            self.drive()
        self.json_request.assert_called_once()
        self.sleep.assert_not_called()

    def test_rejects_anonymous_or_successful_pressure_writes(self):
        self.headers.clear()
        with self.assertRaisesRegex(AssertionError, "identified write"):
            self.drive()
        self.json_request.assert_not_called()
        self.headers["Idempotency-Key"] = "12:full-disk"
        self.monotonic.side_effect = [10, 10]
        self.json_request.return_value = 201, b'{"status":"committed"}'
        with self.assertRaises(AssertionError):
            self.drive()
        self.json_request.assert_called_once()


class MatchedArchiveTests(unittest.TestCase):
    def setUp(self):
        path = (
            Path(__file__).parent
            / "results"
            / "hosted-matched-2027-01-01-release-macos-arm64.jsonl"
        )
        self.trials = [json.loads(line) for line in path.read_text().splitlines()]

    def test_verified_replay_covers_both_orders_and_cold_recovery(self):
        result = replay(self.trials)
        self.assertEqual(set(result["trial_medians"]), set(PROFILES))
        for engines in result["trial_medians"].values():
            self.assertEqual(set(engines), {"raft", "quepaxa"})
        self.assertFalse(result["trace_append_sync"])
        self.assertEqual(
            result["catalog_totals"]["catalog_concurrent"]["raft"]["count"], 128
        )

    def test_rejects_missing_repeated_or_reordered_trials(self):
        for records in (
            [],
            self.trials[:-1],
            self.trials + self.trials[:1],
            [self.trials[1], self.trials[0], *self.trials[2:]],
        ):
            with self.assertRaises(ValueError):
                replay(records)

    def test_rejects_mixed_builds_and_instrumented_baselines(self):
        one = self.trials[1]
        for changed in (
            dict(binary_sha256="0" * 64),
            dict(cooldown_seconds=one["cooldown_seconds"] + 1),
            dict(trace_append_sync=True),
            dict(arguments=one["arguments"][:-1]),
        ):
            with self.assertRaises(ValueError):
                replay([self.trials[0], one | changed, *self.trials[2:]])
        one["observations"][0]["voter_resources"]["cluster"]["append_sync_calls"] = 1
        with self.assertRaisesRegex(ValueError, "Instrumented"):
            replay(self.trials)

    def test_export_rejects_changed_executable_log_and_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            binary = directory / "antfly"
            binary.write_bytes(b"fixture")
            sha = digest(binary)
            trials = []
            for row in self.trials:
                row["binary_sha256"] = sha
                trials.append(
                    {
                        "label": row["label"],
                        "command": arguments(binary, row["engine"], row["profile"], 75),
                        "observations": row["observations"],
                        "cooldown_seconds": row["cooldown_seconds"],
                        "retained_storage": row["retained_storage"],
                    }
                )
                log = directory / f"{row['label']}.log"
                log.write_text(
                    "".join(json.dumps(item) + "\n" for item in row["observations"])
                )
            report = replay(self.trials) | {"trials": trials}
            path = directory / "comparison.json"
            path.write_text(json.dumps(report))

            def run():
                return export(directory, binary, report["commit"], 75)

            self.assertEqual(run(), self.trials)
            report["trial_medians"]["steady"]["raft"]["sampled_cpu_s"] += 1
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, "trial_medians"):
                run()
            log.write_text("")
            with self.assertRaisesRegex(ValueError, "Log does not match"):
                run()
            binary.write_bytes(b"replacement")
            with self.assertRaisesRegex(ValueError, "different executable"):
                run()

    def test_rejects_partial_storage_and_unrecovered_writes(self):
        trial = self.trials[-1]
        storage = trial["retained_storage"]["metadata"]
        storage["total_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "storage"):
            replay(self.trials)
        storage["total_bytes"] -= 1
        cold = next(
            row
            for row in trial["observations"]
            if row["phase"] == "public_voter_crash_cold_verification"
        )
        cold["acknowledged_recovered"] -= 1
        with self.assertRaisesRegex(ValueError, "Incomplete recovery"):
            replay(self.trials)


class ComparisonTests(unittest.TestCase):
    def test_capacity_fault_must_match_the_group_and_storage_layer(self):
        wal = b"warning: QuePaxa WAL full group_id=12 voter=100 available_bytes=1000\n"
        table = (
            b"error: lsm appendFileAbsolute finish failed "
            b"path=/db/table-db/wal/1 bytes=1024 err=NoSpaceLeft\n"
        )
        assert_data_capacity_failure(wal, 12, 100, projection_only=False)
        assert_data_capacity_failure(table, 12, 100, projection_only=True)
        for log, group, voter, projection in (
            (wal, 13, 100, False),
            (wal, 12, 10, False),
            (wal, 12, 100, True),
            (table, 12, 100, False),
            (table + wal, 12, 100, True),
            (
                b"lsm maintenance background round failed: error.NoSpaceLeft",
                12,
                100,
                False,
            ),
        ):
            with self.assertRaises(AssertionError):
                assert_data_capacity_failure(
                    log, group, voter, projection_only=projection
                )

    def test_pressure_recovery_rejects_lost_callback_errors_after_fault(self):
        with tempfile.TemporaryDirectory() as root:
            log = Path(root) / "voter.log"
            before = b"runtime boundary unclassified error=Earlier\n"
            log.write_bytes(before + b"apply deferred err=ApplyStorageFull\n")
            assert_storage_error_transport(log, len(before))
            for marker in (
                b"runtime boundary unclassified error=ApplyStorageFull",
                b"untransportable error method=replicated_work err=RecoveryRequired",
                b"RuntimeBoundaryFailure",
            ):
                with self.subTest(marker=marker), self.assertRaises(AssertionError):
                    log.write_bytes(before + marker + b"\n" + b"other\n" * 1024)
                    assert_storage_error_transport(log, len(before))
            log.write_bytes(b"")
            with self.assertRaisesRegex(AssertionError, "truncated"):
                assert_storage_error_transport(log, len(before))

    def test_catalog_totals_keep_rare_retries_and_unknowns_separate(self):
        clean = {
            "count": 64,
            "unconfirmed": 0,
            "admission_retry_reasons": {},
            "admission_retries": 0,
            "dispatch_retries": 0,
            "recovered_commit_receipts": 0,
        }
        slow = dict(
            clean,
            count=63,
            unconfirmed=1,
            admission_retry_reasons={"statement_read": 1, "superseded": 2},
            admission_retries=3,
            recovered_commit_receipts=1,
        )
        totals = catalog_totals(
            [
                ("first", clean),
                ("second", slow),
                ("third", clean),
                ("fourth", dict(clean, dispatch_retries=2)),
            ]
        )
        self.assertEqual(totals["count"], 255)
        self.assertEqual(totals["unconfirmed"], 1)
        self.assertEqual(totals["recovered_commit_receipts"], 1)
        self.assertEqual(totals["trials_with_retries"], ["second", "fourth"])
        self.assertEqual(
            totals["admission_retry_reasons"], slow["admission_retry_reasons"]
        )
        self.assertEqual(totals["admission_retries"], 3)
        self.assertEqual(totals["dispatch_retries"], 2)
        with self.assertRaisesRegex(ValueError, "second"):
            catalog_totals([("second", dict(slow, admission_retries=2))])

    def test_catalog_fault_waits_for_request_body_and_keeps_original_reply(self):
        cut = CatalogFaultCut(2)
        stopped = Event()
        sent = Event()

        def inject(before_stop):
            before_stop()
            self.assertTrue(sent.is_set())
            stopped.set()
            return 2, 123

        def committed(name):
            body = {
                "catalog_receipt": {
                    "name": name,
                    "kind": "sequence",
                    "state": "committed",
                }
            }
            return 200, json.dumps(body).encode(), {}

        def normal(endpoint, method, body, timeout):
            return committed(body["statement"].split()[2])

        def send(method, path, *, body, headers):
            self.assertFalse(cut.sent.is_set())
            self.assertEqual((method, path), ("POST", "/db/v1/sql"))
            self.assertIn("CREATE SEQUENCE peer2 ", json.loads(body)["statement"])
            sent.set()

        def reply():
            self.assertTrue(stopped.wait(timeout=5))
            return response

        with (
            patch(
                "hosted_catalog_recovery.json_response", side_effect=normal
            ) as normal_post,
            patch("hosted_catalog_recovery.http.client.HTTPConnection") as connect,
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            conn = connect.return_value
            conn.request.side_effect = send
            response = conn.getresponse.return_value
            raw = response.__enter__.return_value
            raw.status, raw.read.return_value, raw.headers = committed("peer2")
            conn.getresponse.side_effect = reply
            futures = [
                pool.submit(
                    create_mixed_catalog_objects,
                    "http://localhost:8080",
                    "reader",
                    [name + "1", name + "2"],
                    crash=inject if name == "owner" else None,
                    kind="sequence",
                    cut=cut,
                )
                for name in ("peer", "owner")
            ]
            peer, owner = [future.result(timeout=10) for future in futures]
        self.assertEqual(owner[-1], (2, 123))
        self.assertIsNone(peer[-1])
        self.assertEqual([r["name"] for r in peer[3]], ["peer1", "peer2"])
        conn.request.assert_called_once()
        self.assertEqual(normal_post.call_count, 3)

    def test_journal_measurement_requires_all_voters_or_legacy_absence(self):
        cluster = Mock(processes={1: None, 2: None})
        with patch("hosted_catalog_recovery.request") as read:
            read.return_value = (404, b"")
            self.assertEqual(journal_counters(cluster), {})
            first = (200, b'{"version":1,"node":1,"system_catalog":{"committed":7}}')
            read.side_effect = [first, (404, b"")]
            with self.assertRaisesRegex(AssertionError, "partial"):
                journal_counters(cluster)
            read.side_effect = [first, (403, b"")]
            with self.assertRaises(AssertionError):
                journal_counters(cluster)

    def test_journal_deltas_exclude_warmup_and_reject_resets(self):
        start = {1: {"committed": 1, "prefix_changed": 4}}
        end = {1: {"committed": 65, "prefix_changed": 6}}
        self.assertEqual(
            journal_deltas(start, end), {1: {"committed": 64, "prefix_changed": 2}}
        )
        for invalid in ({}, {1: {}}, end):
            with self.assertRaises(AssertionError):
                journal_deltas(invalid, start)

    def test_ack_gaps_follow_completion_order_and_require_two_successes(self):
        self.assertIsNone(longest_ack_gap_ms([]))
        self.assertIsNone(longest_ack_gap_ms([42]))
        self.assertEqual(longest_ack_gap_ms([42, 42]), 0)
        completions = (t for t in [14_000_000, 1_750_000, 19_000_000, 1_000_000])
        self.assertEqual(longest_ack_gap_ms(completions), 12.25)

    def test_append_sync_requires_each_active_role_and_balanced_totals(self):
        samples = {
            "data": {"append_sync_calls": 4, "append_sync_ns": 100},
            "metadata": {"append_sync_calls": 0, "append_sync_ns": 0},
            "cluster": {"append_sync_calls": 4, "append_sync_ns": 100},
        }
        verify_append_sync(samples, "public_voter_crash")
        with self.assertRaisesRegex(ValueError, "metadata"):
            verify_append_sync(samples, "metadata_crash")
        samples["metadata"].update(append_sync_calls=1, append_sync_ns=10)
        with self.assertRaisesRegex(ValueError, "cluster"):
            verify_append_sync(samples, "steady")
        samples["cluster"].update(append_sync_calls=5, append_sync_ns=110)
        verify_append_sync(samples, "steady")
        del samples["data"]["append_sync_ns"]
        with self.assertRaisesRegex(ValueError, "data"):
            verify_append_sync(samples, "steady")

    def test_trial_summary_keeps_fault_and_throughput_units_distinct(self):
        storage = {
            "metadata": {"total_bytes": 20, "allocated_total_bytes": 16},
            "data": {"total_bytes": 40, "allocated_total_bytes": 32},
        }
        resources = {
            "host_busy_percent": 71,
            "data": {"sampled_cpu_s": 1.5, "sampled_peak_rss_bytes": 48},
            "metadata": {"sampled_cpu_s": 0.5, "sampled_peak_rss_bytes": 20},
            "cluster": {
                "sampled_disk_write_bytes": 1024,
                "append_sync_calls": 6,
                "append_sync_ns": 160,
                "sampled_cpu_s": 2,
                "sampled_peak_rss_bytes": 50,
                "sampled_peak_threads": 20,
                "threads_at_peak_rss": 15,
            },
        }
        row = {
            "voter_resources": resources,
            "operations_per_s": 123,
            "updates": {"p99_ms": 10},
            "strong_reads": {"p99_ms": 7},
            "catalog_creates": {"operations_per_s": 5, "p99_ms": 100},
            "ms_to_first_new_update_ack": 11,
            "ms_to_first_new_catalog_commit": 200,
        }
        row["updates"]["longest_ack_gap_ms"] = 0
        row["catalog_creates"]["longest_ack_gap_ms"] = 250
        first = trial_metrics("metadata_crash", row, storage)
        self.assertEqual(first["append_sync_calls"], 6)
        self.assertEqual(first["append_sync_ns"], 160)
        self.assertEqual(first["longest_catalog_ack_gap_ms"], 250)
        self.assertEqual(first["longest_update_ack_gap_ms"], 0)
        self.assertEqual(first["retained_allocated_bytes"], 48)
        self.assertEqual(first["ms_to_first_new_catalog_commit"], 200)
        self.assertEqual(first["data_operations_per_s"], 123)
        self.assertEqual(first["sampled_disk_write_bytes"], 1024)
        del resources["cluster"]["sampled_disk_write_bytes"]
        del storage["data"]["allocated_total_bytes"]
        resources["cluster"]["sampled_peak_threads"] = 24
        resources["cluster"]["threads_at_peak_rss"] = 17
        row["updates"]["p99_ms"] = 30
        second = trial_metrics("metadata_crash", row, storage)
        summary = trial_medians([first, second])
        self.assertNotIn("retained_allocated_bytes", summary)
        self.assertNotIn("sampled_disk_write_bytes", summary)
        self.assertEqual(summary["host_busy_percent"], 71)
        self.assertEqual(summary["metadata_sampled_cpu_s"], 0.5)
        self.assertEqual(summary["data_sampled_peak_rss_bytes"], 48)
        self.assertEqual(summary["sampled_peak_rss_bytes"], 50)
        self.assertEqual(summary["retained_logical_bytes"], 60)
        self.assertEqual(summary["update_p99_ms"], 20)
        self.assertEqual(summary["sampled_peak_threads"], 22)
        self.assertEqual(summary["threads_at_peak_rss"], 16)
        crash = trial_metrics(
            "public_voter_crash",
            {
                "voter_resources": resources,
                "acknowledged_writes_per_s": 45,
                "unacknowledged_visible": 3,
                "unacknowledged_missing": 2,
                "post_crash_dispatched_unacknowledged": 1,
                "unacknowledged_first_seen_cold": 1,
                "unacknowledged_absent_cold": 1,
                "acknowledged_write_latency": {"p99_ms": 17},
                "strong_read_latency": {"p99_ms": 8},
                "ms_to_first_new_write_ack": 150,
                "longest_ack_gap_ms": 170,
            },
            storage,
        )
        self.assertNotIn("data_operations_per_s", crash)
        self.assertEqual(crash["acknowledged_writes_per_s"], 45)
        self.assertEqual(crash["ms_to_first_new_write_ack"], 150)
        self.assertEqual(crash["longest_write_ack_gap_ms"], 170)

    def test_voter_outcomes_survive_unrelated_log_traffic(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "process.log"
            self.assertIn("error", write_failure_evidence(path))
            errors = [
                "warning: QuePaxa write outcome unknown group_id=5 slot=3 phase=apply",
                "warning: data raft batch forward outcome unknown group_id=6",
                "warning: data raft batch outcome missing group_id=6 index=42",
                "warning: public table batch outcome unknown table=placed err=DeadlineExceeded",
            ]
            raft_apply = [
                "warning: data apply backlog group_id=6 capacity=true durable_index=260",
                "warning: data raft local apply group_id=6 target=261 budget_ms=0 elapsed_ms=0",
                "warning: data raft apply wait timed out group_id=6 target=261 applied=260",
            ]
            path.write_text(
                "\n".join(errors + raft_apply)
                + "\n"
                + "warning: data raft pre-admission failed phase=metadata_refresh\n"
                * 60
                + "warning: QuePaxa write wait interrupted group_id=5 slot=3 err=Canceled\n"
                * 32
                + "warning: data read-index wait failed error=ReadIndexTimeout\n" * 40
                + "info: antfly_stall_lookup phase=lookup_unavailable err=StorageBusy\n"
                + "warning: data raft document apply deferred\n" * 100
            )
            report = write_failure_evidence(path)
            self.assertEqual(report["unconfirmed"], errors)
            self.assertEqual(report["raft_apply"], raft_apply)
            self.assertEqual(len(report["interrupted_waits"]), 8)
            self.assertIn("slot=3 err=Canceled", report["interrupted_waits"][-1])
            self.assertEqual(len(report["refusals"]), 8)
            self.assertEqual(len(report["reads"]), 12)
            self.assertIn("StorageBusy", report["reads"][-1])

    def test_cold_reader_keeps_connections_per_gateway_and_closes_failed_get(self):
        reader = ColdReader()
        first, second = Mock(), Mock()
        for conn in (first, second):
            conn.sock = None
        path = "/documents/key?consistency=read_index"
        with patch(
            "hosted_catalog_recovery.http.client.HTTPConnection",
            side_effect=[first, second],
        ) as connect:
            first.request.side_effect = OSError(errno.EADDRNOTAVAIL, "busy")
            with self.assertRaises(OSError):
                reader.get("http://one" + path, 5)
            first.close.assert_called_once()
            first.request.side_effect = None
            for conn, origin in ((first, "one"), (second, "two")):
                response = conn.getresponse.return_value = Mock()
                response.__enter__ = Mock(return_value=response)
                response.__exit__ = Mock(return_value=False)
                response.status = 200
                response.read.return_value = origin.encode()
                self.assertEqual(
                    reader.get("http://" + origin + path, 4), (200, origin.encode())
                )
                conn.request.assert_called_with("GET", path)
            first.sock = Mock()
            self.assertEqual(reader.get("http://one" + path, 2), (200, b"one"))
            first.sock.settimeout.assert_called_with(2)
            self.assertEqual(connect.call_count, 2)
            self.assertEqual(reader.connects, 3)
        reader.close()
        second.close.assert_called_once()
        self.assertEqual(first.close.call_count, 2)

    def test_cold_identified_receipt_retries_only_the_same_key_and_bytes(self):
        headers = {"Idempotency-Key": "42:counter-1"}
        increment = {"transforms": ["increment"]}
        receipt = {"status": "committed", "transformed": 1}
        unknown = b'{"code":"transaction_outcome_unknown","retryable":true}'
        with (
            patch("hosted_catalog_recovery.time.sleep"),
            patch(
                "hosted_catalog_recovery.time.monotonic", side_effect=[0, 1, 2, 3, 5]
            ),
            patch(
                "hosted_catalog_recovery.json_request",
                side_effect=[(409, unknown), (201, json.dumps(receipt).encode())],
            ) as post,
        ):
            retries = Counter()
            verify_identified_receipt("url", increment, headers, receipt, retries)
        self.assertEqual(retries, {"outcome_unknown": 1})
        self.assertEqual(
            post.call_args_list,
            [
                expected_call(
                    "url",
                    "POST",
                    json.dumps(increment).encode(),
                    headers=headers,
                    timeout=t,
                )
                for t in (7, 5)
            ],
        )

    def test_compacting_voter_preserves_uncertainty_across_later_precommit_refusal(
        self,
    ):
        headers = {"Idempotency-Key": "42:scheduled-next-2"}
        receipt = {"status": "committed", "transformed": 1}
        retries = Counter()
        with (
            patch("hosted_catalog_recovery.time.sleep"),
            patch(
                "hosted_catalog_recovery.json_request",
                side_effect=[
                    (409, b'{"code":"transaction_outcome_unknown","retryable":true}'),
                    (
                        503,
                        b'{"code":"transaction_precommit_read_unavailable","retryable":true}',
                    ),
                    (201, json.dumps(receipt).encode()),
                ],
            ) as post,
        ):
            verify_identified_receipt("url", {}, headers, receipt, retries)
        self.assertEqual(retries, {"outcome_unknown": 1, "precommit": 1})
        self.assertEqual(
            [c.kwargs["headers"] for c in post.call_args_list], [headers] * 3
        )

    def test_cold_receipt_refuses_wrong_results_and_ambiguous_or_late_replies(self):
        headers = {"Idempotency-Key": "42:counter-1"}
        receipt = {"status": "committed", "transformed": 1}
        for response in (
            (409, b"already used"),
            (409, b"write outcome unknown"),
            (409, b'{"code":"transaction_outcome_unknown","retryable":false}'),
            (503, b"unavailable"),
            (201, b'{"status":"committed","transformed":2}'),
        ):
            with (
                self.subTest(response=response),
                patch(
                    "hosted_catalog_recovery.json_request", return_value=response
                ) as post,
                self.assertRaises(AssertionError),
            ):
                verify_identified_receipt("url", {}, headers, receipt, Counter())
            post.assert_called_once()
        with (
            patch("hosted_catalog_recovery.time.monotonic", side_effect=[0, 1, 8]),
            patch(
                "hosted_catalog_recovery.json_request",
                return_value=(201, json.dumps(receipt).encode()),
            ),
            self.assertRaises(TimeoutError),
        ):
            verify_identified_receipt("url", {}, headers, receipt, Counter())

    def test_cutover_rejects_a_late_acknowledgement_without_another_attempt(self):
        # A transport timeout bounds inactivity, not elapsed time. Even a
        # complete receipt cannot make an over-budget cutover look healthy.
        for arrived in (35, 35.1):
            with (
                self.subTest(arrived=arrived),
                patch(
                    "hosted_catalog_recovery.time.monotonic",
                    side_effect=[0, 30, arrived],
                ),
                patch(
                    "hosted_catalog_recovery.json_request",
                    return_value=(201, b'{"status":"committed"}'),
                ) as post,
                self.assertRaisesRegex(TimeoutError, "42:counter-1"),
            ):
                write_identified_batch("url", 42, "counter", 1, {}, [], Counter())
            post.assert_called_once()
            self.assertEqual(post.call_args.kwargs["timeout"], 5)

    def test_cutover_stage_includes_failed_control_time(self):
        control_ms = {}
        failure = TimeoutError("incoming voter unavailable")
        with (
            patch(
                "hosted_catalog_recovery.time.monotonic_ns",
                side_effect=[0, 7_500_000, 7_500_000, 28_000_000],
            ),
            self.assertRaises(TimeoutError) as caught,
        ):
            with measure_cutover_stage(control_ms, "seal"):
                pass
            with measure_cutover_stage(control_ms, "stage_incoming"):
                raise failure
        self.assertIs(caught.exception, failure)
        self.assertEqual(control_ms, {"seal": 7.5, "stage_incoming": 20.5})

    def test_cutover_preserves_client_failure_and_reports_activation(self):
        failure = TimeoutError("read deadline")
        failure.add_note("original GET budget")
        control_ms = {}

        def cutover():
            control_ms["activate"] = 13.25

        with (
            patch(
                "hosted_catalog_recovery.write_identified_batch",
                side_effect=[{"inserted": 1}, {"transformed": 1}],
            ) as write,
            patch(
                "hosted_catalog_recovery.assert_mixed_document",
                side_effect=[{}, failure],
            ) as read,
            self.assertRaises(TimeoutError) as caught,
        ):
            exercise_public_cutover_traffic(
                7, "writer", "reader", cutover, clients=1, control_ms=control_ms
            )
        self.assertIs(caught.exception, failure)
        self.assertEqual((write.call_count, read.call_count), (2, 2))
        self.assertEqual(failure.__notes__[0], "original GET budget")
        self.assertRegex(
            failure.__notes__[1], r"cutover=relocation start_ns=\d+ observed_ns=\d+"
        )
        self.assertIn("'activate': 13.25", failure.__notes__[1])

    def test_cutover_read_reacquires_a_route_under_one_caller_deadline(self):
        with (
            patch(
                "hosted_catalog_recovery.time.monotonic",
                side_effect=[0, 0, 2.5, 2.75, 3.5],
            ),
            patch("hosted_catalog_recovery.time.sleep"),
            patch(
                "hosted_catalog_recovery.json_response",
                side_effect=[
                    (504, b"request deadline exceeded", {}),
                    (200, b'{"count":2}', {}),
                ],
            ) as get,
        ):
            self.assertEqual(
                read_mixed_document(
                    "peer", "row", 2, False, timeout=4, server_attempt_ms=2500
                ),
                (True, {"deadline": 1}),
            )
        first, second = get.call_args_list
        self.assertEqual(first.args, second.args)
        self.assertEqual(first.kwargs["headers"], {"X-Antfly-Timeout-Ms": "2500"})
        self.assertEqual(second.kwargs["headers"], {"X-Antfly-Timeout-Ms": "1150"})
        self.assertEqual((first.kwargs["timeout"], second.kwargs["timeout"]), (4, 1.25))

    def test_cutover_read_rejects_late_success_and_wrong_value(self):
        for end, count, failure in [(8.1, 2, TimeoutError), (1, 1, AssertionError)]:
            with (
                self.subTest(end=end, count=count),
                patch(
                    "hosted_catalog_recovery.time.monotonic", side_effect=[0, 0, end]
                ),
                patch(
                    "hosted_catalog_recovery.json_response",
                    return_value=(200, json.dumps({"count": count}).encode(), {}),
                ) as get,
                self.assertRaises(failure),
            ):
                read_mixed_document("peer", "row", 2, False, server_attempt_ms=2500)
            get.assert_called_once()

    def test_read_timeout_reports_budget_without_issuing_another_read(self):
        failure = TimeoutError("timed out")
        permit = Mock()
        with (
            patch("hosted_catalog_recovery.time.monotonic", side_effect=[1, 1, 1.5]),
            patch("hosted_catalog_recovery.json_response", side_effect=failure) as get,
            self.assertRaises(TimeoutError) as caught,
        ):
            read_mixed_document("peer", "row", 1, False, admission=permit, timeout=2)
        self.assertIs(caught.exception, failure)
        self.assertIn("key=row count=1 reader=peer", failure.__notes__[0])
        self.assertIn("attempt_budget_s=1.500", failure.__notes__[0])
        permit.release.assert_called_once()
        get.assert_called_once()

    def test_cold_document_backoff_releases_admission_and_shares_deadline(self):
        busy = urllib.error.URLError(OSError(errno.EADDRNOTAVAIL, "busy"))
        permit = Mock()
        with (
            patch(
                "hosted_catalog_recovery.time.monotonic",
                side_effect=[0, 0, 0, 0.25, 0.5, 0.5, 0.75, 1.75, 1.75],
            ),
            patch(
                "hosted_catalog_recovery.time.sleep",
                side_effect=lambda _: self.assertEqual(
                    permit.acquire.call_count, permit.release.call_count
                ),
            ) as sleep,
            patch(
                "hosted_catalog_recovery.json_response",
                side_effect=[
                    busy,
                    (503, b"", {"Retry-After": "1"}),
                    (200, b'{"count":1}', {}),
                ],
            ) as get,
        ):
            self.assertEqual(
                read_mixed_document(
                    "peer", "row", 1, False, cold=True, admission=permit, timeout=2
                ),
                (True, {"loopback_unavailable": 1, "cold_unavailable": 1}),
            )
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [0.25, 1])
        self.assertEqual(
            [c.kwargs["timeout"] for c in get.call_args_list], [2, 1.5, 0.25]
        )
        self.assertEqual(permit.release.call_count, 3)

    def test_cold_receipt_reads_share_the_original_deadline_across_port_pressure(self):
        uri = "http://localhost/documents/key?consistency=read_index"
        reader = ColdReader()
        busy = urllib.error.URLError(OSError(errno.EADDRNOTAVAIL, "busy"))
        with (
            patch(
                "hosted_catalog_recovery.time.monotonic", side_effect=[0, 0, 1, 1, 1.05]
            ),
            patch("hosted_catalog_recovery.time.sleep") as sleep,
            patch(
                "hosted_catalog_recovery.ColdReader.get",
                side_effect=[busy, (503, b""), (404, b"")],
            ) as get,
        ):
            self.assertEqual(read_cold_receipt(uri, 2, reader=reader), (404, b"", 1))
        self.assertEqual([call.args for call in get.call_args_list], [(uri,)] * 3)
        self.assertEqual(
            [call.kwargs["timeout"] for call in get.call_args_list], [2, 1, 0.95]
        )
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 0.05])

        with (
            patch("hosted_catalog_recovery.time.monotonic", side_effect=[0, 0, 0.5]),
            patch("hosted_catalog_recovery.time.sleep") as sleep,
            patch("hosted_catalog_recovery.ColdReader.get", side_effect=busy) as get,
            self.assertRaises(TimeoutError),
        ):
            read_cold_receipt(uri, 0.5, reader=reader)
        sleep.assert_called_once_with(0.5)
        get.assert_called_once()
        with (
            patch("hosted_catalog_recovery.time.monotonic", return_value=0),
            patch(
                "hosted_catalog_recovery.ColdReader.get",
                side_effect=ConnectionResetError(),
            ) as get,
            self.assertRaises(ConnectionResetError),
        ):
            read_cold_receipt(uri, 1, reader=reader)
        get.assert_called_once()

    def test_unknown_increments_are_observed_without_replay_or_success(self):
        both = Barrier(2, timeout=5)

        def send(url, method, payload, **kwargs):
            if "inserts" in payload:
                return 201, b'{"status":"committed","inserted":1}', {}
            both.wait()
            if payload["transforms"][0]["operations"][1]["path"] == "writer_0":
                return 409, b"write outcome unknown", {}
            raise ConnectionResetError("response lost")

        with (
            patch("hosted_catalog_recovery.json_response", side_effect=send) as post,
            patch("hosted_catalog_recovery.assert_mixed_document"),
            patch(
                "hosted_catalog_recovery.json_request",
                side_effect=[
                    TimeoutError("offline"),
                    urllib.error.URLError(OSError(errno.EADDRNOTAVAIL, "busy")),
                    (200, b'{"writer_0":1,"writer_1":0}'),
                ],
            ) as get,
            patch("hosted_catalog_recovery.time.sleep") as sleep,
            patch("sys.stderr", new_callable=io.StringIO) as log,
            self.assertRaisesRegex(UnconfirmedIncrement, "write outcome unknown"),
        ):
            measure_public_mixed_rows(
                "writer", ["one", "two"], "raft", 2, 3, contended=True
            )
        self.assertEqual(post.call_count, 3)
        self.assertEqual(get.call_count, 3)
        sleep.assert_called_once_with(1)
        for call in get.call_args_list:
            self.assertEqual(call.args[1], "GET")
            self.assertIn("consistency=read_index", call.args[0])
        first, second = [
            json.loads(line.removeprefix("Unconfirmed increments: "))
            for line in log.getvalue().splitlines()
        ]
        self.assertEqual(first["error"], "offline")
        self.assertEqual(second["port_retries"], 1)
        self.assertEqual(second["attempted"], {"writer_0": 1, "writer_1": 1})
        self.assertEqual(second["observed"], {"writer_0": 1, "writer_1": 0})
        for observation in (first, second):
            self.assertEqual(
                observation["write_failures"],
                {
                    "writer_0": {"status": 409, "body": "write outcome unknown"},
                    "writer_1": {"error": "ConnectionResetError"},
                },
            )

    def test_independent_unknown_increments_read_each_key_without_replay(self):
        both = Barrier(2, timeout=5)

        def send(url, method, payload, **kwargs):
            if "inserts" in payload:
                return 201, b'{"status":"committed","inserted":1}', {}
            both.wait()
            return 409, b"write outcome unknown", {}

        def observe(uri, method, **kwargs):
            self.assertEqual(method, "GET")
            self.assertIn("?consistency=read_index", uri)
            return 200, b'{"count":1}' if "mixed-000001?" in uri else b'{"count":0}'

        with (
            patch("hosted_catalog_recovery.json_response", side_effect=send) as post,
            patch("hosted_catalog_recovery.assert_mixed_document"),
            patch("hosted_catalog_recovery.json_request", side_effect=observe) as get,
            patch("sys.stderr", new_callable=io.StringIO) as log,
            self.assertRaisesRegex(UnconfirmedIncrement, "write outcome unknown"),
        ):
            measure_public_mixed_rows("writer", ["one", "two"], "raft", 2, 3)
        self.assertEqual(post.call_count, 4)
        self.assertEqual(get.call_count, 4)
        diagnostics = [
            json.loads(line.removeprefix("Unconfirmed increments: "))
            for line in log.getvalue().splitlines()
        ]
        self.assertEqual(
            {(d["key"], d["reader"], d["observed"]["count"]) for d in diagnostics},
            {
                (f"mixed-{i:06d}", reader, i)
                for i in range(2)
                for reader in ("one", "two")
            },
        )
        for d in diagnostics:
            self.assertEqual(d["attempted"], {"count": 1})
            self.assertEqual(
                d["write_failures"],
                {"count": {"status": 409, "body": "write outcome unknown"}},
            )

    def test_failed_read_before_cut_keeps_original_error(self):
        process = Mock()
        with (
            patch(
                "hosted_catalog_recovery.json_response",
                return_value=(201, b'{"status":"committed","inserted":1}', {}),
            ),
            patch(
                "hosted_catalog_recovery.read_mixed_document",
                side_effect=TimeoutError("read timed out"),
            ),
            self.assertRaisesRegex(
                AssertionError,
                "Crash read failed.*survivor.*'acknowledged': True.*'start_ms_from_crash': None.*read timed out",
            ),
        ):
            measure_public_voter_crash(
                "writer", ["survivor"], process, 1, 4, indexed=False
            )
        process.kill.assert_not_called()

    def test_crash_waits_for_next_dispatch_when_halfway_ack_drains_writes(self):
        killed = Event()
        process = Mock()
        process.poll.return_value = None
        process.kill.side_effect = killed.set
        endpoints = []

        reads = []

        def send(url, method, payload=None, *, timeout):
            if method == "GET":
                reads.append(url)
                return 200, json.dumps({"count": len(reads)}), {}
            self.assertEqual(payload["sync_level"], "write")
            endpoints.append(url.split("/")[0])
            if len(endpoints) == 3:
                self.assertTrue(killed.wait(5))
                raise ConnectionResetError()
            return 201, b'{"status":"committed","inserted":1}', {}

        with patch("hosted_catalog_recovery.json_response", side_effect=send):
            receipts, timing = measure_public_voter_crash(
                "writer", ["survivor"], process, 1, 4, indexed=False
            )
        process.kill.assert_called_once()
        self.assertEqual(endpoints, ["writer", "writer", "writer", "survivor"])
        self.assertEqual(timing["write_sync_level"], "write")
        self.assertEqual(timing["read_consistency"], "read_index")
        self.assertTrue(all(url.endswith("?consistency=read_index") for url in reads))
        self.assertEqual(timing["write_attempts_in_flight_at_crash"], 1)
        self.assertEqual(timing["pre_crash_acknowledged"], 2)
        self.assertEqual(timing["post_crash_dispatched_and_acknowledged"], 1)
        self.assertEqual([r.acknowledged for r in receipts], [True, True, False, True])
        self.assertIn(
            "/voter-crash-0000-00003?consistency=read_index",
            reads[2],
        )
        self.assertEqual(timing["unacknowledged_visible"], 1)
        self.assertEqual(timing["unacknowledged_missing"], 0)
        receipts[2].check_recovery([True, True])
        with self.assertRaises(AssertionError):
            receipts[2].check_recovery([False, False])

    def test_crash_separates_inflight_rejection_from_uncertain_retry(self):
        killed = Event()
        process = Mock()
        process.poll.return_value = None
        process.kill.side_effect = killed.set
        endpoints = []

        def send(url, method, payload=None, *, timeout):
            endpoints.append(url.split("/")[0])
            if len(endpoints) == 3:
                self.assertTrue(killed.wait(5))
                return 429, b"write capacity exhausted", {}
            if len(endpoints) == 4:
                return 409, b"write outcome unknown", {}
            return 201, b'{"status":"committed","inserted":1}', {}

        with (
            patch("hosted_catalog_recovery.json_response", side_effect=send),
            patch(
                "hosted_catalog_recovery.read_mixed_document", return_value=(True, {})
            ),
        ):
            receipts, timing = measure_public_voter_crash(
                "writer", ["survivor"], process, 1, 4, indexed=False
            )
        self.assertEqual(endpoints, ["writer"] * 3 + ["survivor"] * 2)
        self.assertFalse(receipts[2].acknowledged)
        self.assertEqual(timing["definite_write_retries"], 1)
        self.assertEqual(timing["in_flight_definite_rejections"], 1)
        self.assertEqual(timing["post_crash_dispatched_unacknowledged"], 1)

    def test_read_index_election_retries_only_the_same_get_within_budget(self):
        failure = b"group leader unavailable"
        with (
            patch("hosted_catalog_recovery.time.monotonic", side_effect=[0, 0, 0, 1]),
            patch("hosted_catalog_recovery.time.sleep") as sleep,
            patch(
                "hosted_catalog_recovery.json_response",
                side_effect=[
                    (503, failure, {"Retry-After": "1"}),
                    (200, b'{"count":1}', {}),
                ],
            ) as get,
        ):
            self.assertEqual(
                assert_mixed_document("peer", "row", 1, False, timeout=2),
                {"group_leader_unavailable": 1},
            )
        sleep.assert_called_once_with(1)
        self.assertEqual(
            [call.kwargs["timeout"] for call in get.call_args_list], [2, 1]
        )
        self.assertEqual(
            [call.args for call in get.call_args_list],
            [("peer/db/v1/tables/placed/documents/row?consistency=read_index", "GET")]
            * 2,
        )
        for reply in ((500, failure), (503, b"other failure")):
            with patch(
                "hosted_catalog_recovery.json_response", return_value=(*reply, {})
            ) as get:
                with self.assertRaises(AssertionError):
                    assert_mixed_document("peer", "row", 1, False)
                get.assert_called_once()

    def test_storage_read_backoff_does_not_extend_the_deadline(self):
        failure = b'{"code":"storage_read_temporarily_unavailable","retryable":true}'
        with (
            patch(
                "hosted_catalog_recovery.time.monotonic", side_effect=[0, 0, 0.1, 0.5]
            ),
            patch("hosted_catalog_recovery.time.sleep") as sleep,
            patch(
                "hosted_catalog_recovery.json_response",
                return_value=(503, failure, {"Retry-After": "1"}),
            ) as get,
            self.assertRaises(AssertionError),
        ):
            assert_mixed_document("peer", "row", 1, False, timeout=0.5)
        sleep.assert_called_once_with(0.4)
        get.assert_called_once()

    def test_crash_payload_verifies_all_bytes_even_after_reply_loss(self):
        key = "voter-crash-0000-00001"
        size = 65537
        payload = crash_payload(key, size)
        self.assertEqual(size, len(payload.encode()))
        for received in (payload, payload[:-1], crash_payload("another", size), None):
            body = json.dumps({"count": 1, "payload": received})
            with patch(
                "hosted_catalog_recovery.json_response", return_value=(200, body, {})
            ):

                def read():
                    return read_mixed_document(
                        "reader", key, 1, False, allow_absent=True, payload_bytes=size
                    )

                if received == payload:
                    self.assertTrue(read()[0])
                else:
                    with self.assertRaisesRegex(AssertionError, "65537-byte payload"):
                        read()
        for engine in ("raft", "quepaxa"):
            args = arguments("antfly", engine, "public_voter_crash", payload_bytes=size)
            self.assertEqual(str(size), args[args.index("--crash-payload-bytes") + 1])

    def test_mixed_reads_return_only_retry_counts(self):
        with patch(
            "hosted_catalog_recovery.json_response",
            side_effect=[
                (504, b"request deadline exceeded", {}),
                (200, b'{"count":1}', {}),
                (404, b"", {}),
            ],
        ):
            self.assertEqual(
                assert_mixed_document("peer", "row", 1, False), {"deadline": 1}
            )
            self.assertEqual(assert_mixed_document("peer", "deleted", None, False), {})

    def test_unconfirmed_crash_read_accepts_late_commit_but_checks_payload(self):
        with patch(
            "hosted_catalog_recovery.json_response", return_value=(404, b"", {})
        ):
            visible, _ = read_mixed_document("peer", "row", 1, True, allow_absent=True)
            self.assertFalse(visible)
            with self.assertRaises(AssertionError):
                read_mixed_document("peer", "row", 1, True)
        row = CrashRead("row", 1, False, visible)
        row.check_recovery([False, False])
        row.check_recovery([True, True])
        with self.assertRaises(AssertionError):
            row.check_recovery([False, True])
        for invalid in ({"count": 2}, {"count": 1, "label": "wrong"}):
            with patch(
                "hosted_catalog_recovery.json_response",
                return_value=(200, json.dumps(invalid), {}),
            ):
                with self.assertRaises(AssertionError):
                    read_mixed_document("peer", "row", 1, True, allow_absent=True)

    def test_partial_placement_waits_only_for_missing_intents(self):
        ids = [100, 101, 102]

        def intent(member, group=1, peers=None):
            return {
                "record": {"local_node_id": member, "group_id": group},
                "peer_node_ids": peers if peers is not None else [100, 102, 101],
            }

        ready = [intent(i) for i in ids]
        for count in range(3):
            self.assertFalse(placement_intents_complete(ready[:count], ids))
        self.assertTrue(placement_intents_complete(ready, ids))
        for invalid in (
            intent(100),
            intent(103),
            intent(101, group=2),
            intent(101, peers=[100, 101]),
        ):
            with self.assertRaises(AssertionError):
                placement_intents_complete([ready[0], invalid], ids)

    def test_placement_waits_for_the_enrolled_table_to_activate(self):
        enroll = Mock()
        gate = PlacedTableReadiness()
        voters = (100, 101, 102)
        stores = {i: {"replica_root_incarnation": i + 1} for i in voters}
        placed = {"name": "placed", "table_id": 7, "requires_statement_timeline": True}
        view = {"tables": [placed], "status": {"metadata_incarnation": "abc"}}
        for _ in range(2):
            self.assertFalse(gate.ready(view, voters, stores, enroll))
        enroll.assert_called_once_with("abc", voters)
        placed["statement_timeline"] = {"activation_epoch": 1}
        self.assertTrue(gate.ready(view, voters, stores, enroll))
        for target, change in (
            (placed, {"table_id": 8}),
            (placed, {"requires_statement_timeline": False}),
            (placed, {"statement_timeline": {"activation_epoch": 0}}),
            (view["status"], {"metadata_incarnation": "abc2"}),
            (stores[101], {"replica_root_incarnation": 888}),
        ):
            with patch.dict(target, change), self.assertRaises(AssertionError):
                gate.ready(view, voters, stores, enroll)
        enroll.assert_called_once_with("abc", voters)

    def test_public_create_enrolls_before_the_first_installation(self):
        gate = PlacedTableReadiness()
        voters = tuple(range(100, 105))
        stores = {i: {"replica_root_incarnation": i + 1} for i in voters}
        enroll = Mock()
        old = {"name": "physical:prior", "table_id": 3}
        view = {"tables": [old], "status": {"metadata_incarnation": "abc"}}
        gate.before_public_create(view, voters, stores, enroll)
        enroll.assert_called_once_with("abc", voters)
        gate.before_public_create(view, voters, stores, enroll)
        self.assertIsNone(gate.placed(view))
        with (
            patch.dict(stores[104], {"replica_root_incarnation": 111}),
            self.assertRaises(AssertionError),
        ):
            gate.enroll_once(view, voters, stores, enroll)
        table = {
            "name": "physical:placed",
            "table_id": 7,
            "requires_statement_timeline": True,
        }
        with self.assertRaises(AssertionError):
            gate.placed({"tables": [old, table, {"name": "another", "table_id": 9}]})
        view["tables"].append(table)
        self.assertIs(gate.placed(view), table)
        self.assertFalse(gate.ready(view, voters, stores, enroll))
        table["statement_timeline"] = {"activation_epoch": 2}
        self.assertTrue(gate.ready(view, voters, stores, enroll))
        enroll.assert_called_once_with("abc", voters)

    def test_placement_without_a_statement_timeline_needs_no_proof(self):
        enroll = Mock()
        gate = PlacedTableReadiness()
        view = {"tables": [{"name": "placed", "table_id": 7}]}
        self.assertTrue(gate.ready(view, (), {}, enroll))
        enroll.assert_not_called()

    def test_retained_storage_counts_offline_voters_and_excludes_process_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for voter in range(1, 4):
                for name, role in (
                    (str(voter), "metadata"),
                    (f"data-{99 + voter}", "data"),
                ):
                    home = root / name / role / "replicas"
                    home.mkdir(parents=True)
                    (home / "wal").write_bytes(bytes(voter))
                    (root / name / "process.log").write_bytes(bytes(1000))
            (root / "data-before-mount" / "data").mkdir(parents=True)
            data = root / "data-102" / "data"
            (data / "snapshot").write_bytes(bytes(15))
            (data / "alias").symlink_to(data / "snapshot")
            result = retained_storage(root)
            self.assertEqual(result["metadata"]["total_bytes"], 6)
            self.assertEqual(result["data"]["total_bytes"], 21)
            self.assertEqual(result["data"]["voters"]["data-102"], 18)
            (data / "replicas" / "wal").unlink()
            (data / "snapshot").unlink()
            with self.assertRaisesRegex(ValueError, "Empty voter"):
                retained_storage(root)

    @unittest.skipUnless(hasattr(os.stat_result, "st_blocks"), "requires block counts")
    def test_retained_storage_deduplicates_hard_links_and_measures_sparse_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for voter in range(1, 4):
                for home in (
                    root / str(voter) / "metadata",
                    root / f"data-{99 + voter}" / "data",
                ):
                    home.mkdir(parents=True)
                    (home / "log").write_bytes(b"x")
            home = root / "data-100" / "data"
            snapshot = home / "snapshot"
            with snapshot.open("wb") as stream:
                stream.seek(1 << 20)
                stream.write(b"x")
            (home / "link").hardlink_to(snapshot)
            (root / "data-101" / "data" / "link").hardlink_to(snapshot)
            (home / "alias").symlink_to(snapshot)
            data = retained_storage(root)["data"]
            logs = [
                p.stat().st_blocks * 512 for p in sorted(root.glob("data-*/data/log"))
            ]
            extent = snapshot.stat().st_blocks * 512
            self.assertEqual(data["allocated_total_bytes"], sum(logs) + extent)
            self.assertEqual(
                data["allocated_voter_bytes"],
                {
                    "data-100": logs[0] + extent,
                    "data-101": logs[1] + extent,
                    "data-102": logs[2],
                },
            )
            self.assertEqual(data["total_bytes"], 3 + 3 * snapshot.stat().st_size)

    def test_only_engine_changes_within_pair(self):
        for profile in PROFILES:
            raft = arguments("antfly", "raft", profile)
            quepaxa = arguments("antfly", "quepaxa", profile)
            self.assertEqual(raft.count("raft"), 2)
            self.assertEqual(raft.count("antfly"), 2)
            self.assertEqual(
                ["quepaxa" if item == "raft" else item for item in raft], quepaxa
            )

    @staticmethod
    def _trial_rows():
        measured = {
            "phase": "steady",
            "data_backend": "raft",
            "metadata_backend": "raft",
            "default_full_text": True,
            "write_sync_level": "write",
            "read_consistency": "read_index",
            "full_text_indexes": ["full_text_index_v0"],
            "clients": 16,
            "pairs_per_client": 150,
            "voter_resources": voter_samples(),
            "write_admission_limit_override": 32,
            "read_voters": 2,
            "read_concurrency_limit": 8,
            "updates": {"count": 2400},
            "strong_reads": {"count": 2400},
            "catalog_creates": {
                "count": 16,
                "concurrency": 1,
                "kind": "sequence",
                "committed_during_data": 16,
                "verified_exact_receipt": True,
            },
            "writers_per_key": 16,
            "counter_history_verified": True,
        }
        data = {
            "phase": "cold_majority",
            "recovered_counters": 1,
            "verified_increments": 2400,
            "verified_voters": 2,
        }
        catalog = {
            "phase": "cold_metadata_majority",
            "verified_catalog_creates": 17,
            "verified_catalog_receipts": 17,
            "verified_expired_receipts": 0,
            "verified_receipt_endpoints": 2,
        }
        return measured, data, catalog

    def test_lifecycle_needs_all_six_operations_and_a_cold_delete_check(self):
        profile = "row_lifecycle"
        self.assertIn(profile, PROFILES)
        self.assertIn("--mixed-row-lifecycle", arguments("antfly", "raft", profile))
        self.assertNotIn("--mixed-row-lifecycle", arguments("antfly", "raft", "steady"))
        measured, data, catalog = self._trial_rows()
        measured.update(
            row_lifecycle=True,
            writers_per_key=1,
            counter_history_verified=False,
            longest_write_ack_gap_ms=7,
            operations_per_s=200,
        )
        data.update(recovered_counters=16, verified_deleted_documents=16)
        times = {
            "updates": 10,
            "inserts": 6,
            "deletes": 8,
            "strong_reads": 11,
            "reads_after_insert": 12,
            "reads_after_delete": 9,
        }
        for kind, latency in times.items():
            measured[kind] = {"count": 2400, "p99_ms": latency}
        rows = [measured, data, catalog]
        verify(rows, "raft", profile, 150)
        for kind in times:
            for change in ({"count": 2399}, {"p99_ms": float("nan")}):
                with (
                    self.subTest(kind=kind, change=change),
                    patch.dict(measured[kind], change),
                    self.assertRaises(ValueError),
                ):
                    verify(rows, "raft", profile, 150)
        with self.assertRaises(ValueError):
            verify(rows, "raft", "steady", 150)
        for record, change in (
            (data, {"verified_deleted_documents": 15}),
            (measured, {"row_lifecycle": False}),
            (measured, {"longest_write_ack_gap_ms": -1}),
        ):
            with patch.dict(record, change), self.assertRaises(ValueError):
                verify(rows, "raft", profile, 150)
        measured["catalog_creates"].update(operations_per_s=5, p99_ms=70)
        measured["voter_resources"]["cluster"].update(
            sampled_cpu_s=5, sampled_peak_rss_bytes=99
        )
        metrics = trial_metrics(profile, measured, {"data": {"total_bytes": 16}})
        self.assertEqual(metrics["insert_p99_ms"], 6)
        self.assertEqual(metrics["delete_p99_ms"], 8)
        self.assertEqual(metrics["update_p99_ms"], 10)
        self.assertEqual(metrics["read_after_insert_p99_ms"], 12)
        self.assertEqual(metrics["read_after_delete_p99_ms"], 9)
        self.assertEqual(metrics["strong_read_p99_ms"], 11)
        self.assertEqual(metrics["longest_write_ack_gap_ms"], 7)

    def test_lifecycle_ack_gap_includes_intervening_inserts_and_deletes(self):
        replies = []
        gaps = []

        def send(_url, _method, request, **_kwargs):
            self.assertEqual(request["sync_level"], "write")
            for field, outcome in (
                ("inserts", "inserted"),
                ("transforms", "transformed"),
                ("deletes", "deleted"),
            ):
                if field in request:
                    replies.append(outcome)
                    return 201, json.dumps({"status": "committed", outcome: 1}), {}
            self.fail("unexpected write")

        def gap(times):
            gaps.append(len(list(times)))
            return gaps[-1]

        with (
            patch("hosted_catalog_recovery.json_response", side_effect=send),
            patch("hosted_catalog_recovery.assert_mixed_document", return_value={}),
            patch("hosted_catalog_recovery.longest_ack_gap_ms", side_effect=gap),
            patch("sys.stdout", new_callable=io.StringIO) as output,
        ):
            measure_public_mixed_rows(
                "writer", ["reader"], "raft", 1, 2, row_lifecycle=True
            )
        row = json.loads(output.getvalue())
        self.assertEqual(
            replies, ["inserted"] + ["transformed", "inserted", "deleted"] * 2
        )
        self.assertEqual(row["updates"]["longest_ack_gap_ms"], 2)
        self.assertEqual(row["longest_write_ack_gap_ms"], 6)
        self.assertCountEqual(gaps, [2, 6])
        self.assertEqual(row["reads_after_delete"]["count"], 2)

    def test_longer_trials_require_the_full_history_and_cold_count(self):
        command = arguments("antfly", "raft", "contended", 150)
        offset = command.index("--mixed-rows")
        self.assertEqual(command[offset + 1 : offset + 3], ["16", "150"])
        measured, data, catalog = self._trial_rows()
        verify([measured, data, catalog], "raft", "contended", 150)
        for record, field, short in (
            (data, "verified_increments", 2399),
            (measured, "updates", {"count": 400}),
            (measured, "strong_reads", {"count": 2399}),
            (measured, "counter_history_verified", False),
            (measured, "write_sync_level", "propose"),
            (measured, "read_consistency", "local"),
        ):
            with patch.dict(record, {field: short}), self.assertRaises(ValueError):
                verify([measured, data, catalog], "raft", "contended", 150)

    def test_sequence_lookup_preserves_unique_ids_across_setup_and_full_batch(self):
        names = [f"s{i}" for i in range(65)]
        ids = dict(zip(names, range(1, 66)))
        sizes = []

        def snapshot(cluster, voter, request):
            targets = request["sql_sequence_snapshot"]["targets"]
            sizes.append(len(targets))
            return {
                "entries": [
                    {
                        "target": target,
                        "value": {"sequence": {"id": ids[target["table"]]}},
                    }
                    for target in reversed(targets)
                ]
            }

        with patch("hosted_catalog_recovery.catalog_call", side_effect=snapshot):
            self.assertEqual(catalog_sequence_identities(None, 1, names), ids)
            self.assertEqual(sizes, [64, 1])
            ids["s64"] = ids["s0"]
            with self.assertRaises(AssertionError):
                catalog_sequence_identities(None, 1, names)

    def test_concurrent_catalog_requires_overlap_and_every_cold_receipt(self):
        profile = "catalog_concurrent"
        command = arguments("antfly", "quepaxa", profile)
        self.assertEqual(command[command.index("--mixed-catalog-creates") + 1], "64")
        self.assertEqual(command[command.index("--mixed-catalog-concurrency") + 1], "4")
        creates = {
            "count": 64,
            "concurrency": 4,
            "kind": "sequence",
            "committed_during_data": 20,
            "verified_exact_receipt": True,
        }
        measured = {
            "phase": "steady",
            "data_backend": "quepaxa",
            "metadata_backend": "quepaxa",
            "default_full_text": True,
            "write_sync_level": "write",
            "read_consistency": "read_index",
            "full_text_indexes": ["full_text_index_v0"],
            "clients": 16,
            "pairs_per_client": 25,
            "voter_resources": voter_samples(),
            "write_admission_limit_override": 32,
            "read_voters": 2,
            "read_concurrency_limit": 8,
            "updates": {"count": 400},
            "strong_reads": {"count": 400},
            "catalog_creates": creates,
            "writers_per_key": 1,
            "counter_history_verified": False,
        }
        data = {
            "phase": "cold_majority",
            "recovered_counters": 16,
            "verified_increments": 400,
            "verified_voters": 2,
        }
        catalog = {
            "phase": "cold_metadata_majority",
            "verified_catalog_creates": 65,
            "verified_catalog_receipts": 64,
            "verified_expired_receipts": 1,
            "verified_receipt_endpoints": 2,
        }
        verify([measured, data, catalog], "quepaxa", profile)
        for record, field, invalid in (
            (creates, "concurrency", 1),
            (creates, "committed_during_data", 0),
            (creates, "count", 63),
            (catalog, "verified_catalog_receipts", 63),
            (catalog, "verified_expired_receipts", 0),
            (catalog, "verified_catalog_creates", 64),
        ):
            with patch.dict(record, {field: invalid}), self.assertRaises(ValueError):
                verify([measured, data, catalog], "quepaxa", profile)

        fault = "catalog_concurrent_crash"
        self.assertIn("--mixed-metadata-crash", arguments("antfly", "raft", fault))
        measured.update(
            phase="metadata_crash",
            voter_resources=voter_samples(metadata=2),
            pre_crash_acknowledged_updates=70,
            post_crash_dispatched_and_acknowledged_updates=316,
            ms_to_first_new_catalog_commit=30,
            pre_crash_catalog_commits=30,
            outstanding_catalog_operations=3,
            post_crash_new_catalog_commits=31,
        )
        verify([measured, data, catalog], "quepaxa", fault)
        pause = {
            "phase": "metadata_survivor_pause",
            "writer": 2,
            "survivors": [3, 1],
            "requested_ms": 1000,
            "elapsed_ms": 1001.25,
        }
        with patch.dict(measured, crashed_metadata_voter=2):
            rows = [pause, measured, data, catalog]
            with self.assertRaisesRegex(ValueError, "survivor pause"):
                verify(rows, "quepaxa", fault)
            verify(rows, "quepaxa", fault, metadata_pause_ms=1000)
            for events in (rows[1:], [pause] + rows):
                with self.assertRaises(ValueError):
                    verify(events, "quepaxa", fault, metadata_pause_ms=1000)
            for field, invalid in (
                ("writer", 3),
                ("survivors", [3, 2]),
                ("survivors", [3, 1, 1]),
                ("requested_ms", 500),
                ("elapsed_ms", 999.999),
                ("elapsed_ms", float("nan")),
            ):
                with patch.dict(pause, {field: invalid}), self.assertRaises(ValueError):
                    verify(rows, "quepaxa", fault, metadata_pause_ms=1000)
        for outstanding, after in ((0, 34), (4, 30), (3, 30)):
            with (
                patch.dict(
                    measured,
                    outstanding_catalog_operations=outstanding,
                    post_crash_new_catalog_commits=after,
                ),
                self.assertRaisesRegex(ValueError, "concurrent catalog work"),
            ):
                verify([measured, data, catalog], "quepaxa", fault)

        # An unconfirmed request consumes no place in the observed cold
        # journal. The warmup receipt must still be retained in this case.
        creates.update(count=63, unconfirmed=1)
        catalog.update(
            verified_catalog_creates=64,
            verified_expired_receipts=0,
            unconfirmed_absent_at_cold_read=1,
        )
        verify([measured, data, catalog], "quepaxa", fault)
        for record, field, invalid in (
            (creates, "count", 64),
            (creates, "unconfirmed", 4),
            (catalog, "verified_expired_receipts", 1),
            (catalog, "verified_catalog_receipts", 63),
            (catalog, "unconfirmed_absent_at_cold_read", 0),
        ):
            with patch.dict(record, {field: invalid}), self.assertRaises(ValueError):
                verify([measured, data, catalog], "quepaxa", fault)

    def test_crashed_create_retains_exact_unknown_without_reissuing(self):
        receipt = {
            "name": "s",
            "state": "unknown",
            "kind": "sequence",
            "recovery_token": "token",
        }
        response = (409, json.dumps({"catalog_receipt": receipt}), {})
        with (
            patch(
                "hosted_catalog_recovery.json_response", return_value=response
            ) as submit,
            patch(
                "hosted_catalog_recovery.observe_sql_catalog_operation",
                return_value=receipt,
            ) as observe,
            patch(
                "hosted_catalog_recovery.time.monotonic",
                side_effect=[0, 0, 0, 0, 26, 26],
            ),
        ):
            _, outcomes, _, receipts, _ = create_mixed_catalog_objects(
                "writer", "reader", ["s"], kind="sequence", retain_unknown=True
            )
        submit.assert_called_once()
        observe.assert_called_once()
        self.assertEqual(receipts, [receipt])
        self.assertEqual(outcomes["recovered_commit_receipts"], 0)
        entry = {"target": {"table": "s"}, "value": {"absent": {}}}
        with patch(
            "hosted_catalog_recovery.catalog_call", return_value={"entries": [entry]}
        ):
            check_unconfirmed_sequence(None, 2, receipt)
            entry["value"] = {"sequence": {"id": 42}}
            with self.assertRaises(AssertionError):
                check_unconfirmed_sequence(None, 2, receipt)

    def test_contended_updates_require_per_writer_progress_and_atomic_labels(self):
        self.assertIn("--mixed-contended", arguments("antfly", "raft", "contended"))
        self.assertNotIn("--mixed-contended", arguments("antfly", "raft", "steady"))
        reader = ContendedCounter(2, 3, writer=0)
        first = {
            "count": 3,
            "writer_0": 1,
            "writer_1": 2,
            "last_writer": 1,
            "label": "queuedindexeven",
        }
        reader.check(first, 1, True)
        second = first | {"writer_0": 2, "count": 4, "last_writer": 0}
        for change in (
            {"count": 5},
            {"label": "queuedindexodd"},
            {"writer_0": 1, "writer_1": 3, "last_writer": 1, "label": "queuedindexodd"},
            {"writer_1": 1, "count": 3},
        ):
            with self.subTest(change=change), self.assertRaises(AssertionError):
                reader.check(second | change, 2, True)
        reader.check(second, 2, True)
        cold = ContendedCounter(2, 3)
        with self.assertRaises(AssertionError):
            cold.check(second | {"count": 6, "writer_1": 4}, 3, True)
        cold.check(
            {
                "count": 6,
                "writer_0": 3,
                "writer_1": 3,
                "last_writer": 1,
                "label": "queuedindexodd",
            },
            3,
            True,
        )

    def test_counter_snapshots_must_share_one_real_time_order(self):
        a = ((1, 3), (4, 9), (1, 0), 0)
        b = ((2, 5), (6, 7), (1, 1), 1)
        check_counter_history([[a], [b]])
        check_counter_history([[(a[0], a[1], b[2], 1)], [b]])
        for other in (
            (b[0], b[1], (0, 1), 1),  # incompatible snapshots
            (b[0], b[1], b[2], 0),  # writer zero was already visible
            ((2, 3), b[1], b[2], 1),  # missing completed increment
        ):
            with self.subTest(other=other), self.assertRaises(AssertionError):
                check_counter_history([[a], [other]])
        with self.assertRaises(AssertionError):
            check_counter_history([[(a[0], a[1], b[2], 0)], [b]])
        with self.assertRaises(AssertionError):
            check_counter_history(
                [[((1, 2), (5, 6), b[2], 0)], [((3, 4), b[1], b[2], 0)]]
            )

    def test_ambiguous_writes_cannot_replace_missing_acknowledgements(self):
        measured = {
            "phase": "public_voter_crash",
            "data_backend": "raft",
            "metadata_backend": "raft",
            "default_full_text": True,
            "write_sync_level": "write",
            "read_consistency": "read_index",
            "full_text_indexes": ["full_text_index_v0"],
            "clients": 16,
            "writes_per_client": 25,
            "write_admission_limit_override": 32,
            "unacknowledged_visible": 1,
            "unacknowledged_missing": 1,
            "voter_resources": voter_samples(data=2),
            "strong_read_latency": {"count": 400},
            "acknowledged_write_latency": {"count": 398},
            "pre_crash_acknowledged": 200,
            "post_crash_dispatched_and_acknowledged": 198,
            "write_attempts_in_flight_at_crash": 2,
            "in_flight_definite_rejections": 0,
            "definite_write_retries": 1,
            "post_crash_dispatched_unacknowledged": 0,
        }
        cold = {
            "phase": "public_voter_crash_cold_verification",
            "cold_voters": 2,
            "acknowledged_recovered": 398,
            "unacknowledged_present": 1,
            "unacknowledged_absent": 1,
        }
        report = verify([measured, cold], "raft", measured["phase"])
        self.assertEqual(report["unacknowledged_absent_cold"], 1)
        for field in ("write_sync_level", "read_consistency"):
            incomplete = measured.copy()
            del incomplete[field]
            with self.subTest(missing=field), self.assertRaises(ValueError):
                verify([incomplete, cold], "raft", measured["phase"])
        retried = measured | {
            "in_flight_definite_rejections": 1,
            "post_crash_dispatched_unacknowledged": 1,
        }
        delayed = cold | {"unacknowledged_present": 2, "unacknowledged_absent": 0}
        report = verify([retried, delayed], "raft", measured["phase"])
        self.assertEqual(report["unacknowledged_first_seen_cold"], 1)
        for change in (
            {"post_crash_dispatched_unacknowledged": 1},
            {"pre_crash_acknowledged": 201},
            {"write_attempts_in_flight_at_crash": 3},
            {"in_flight_definite_rejections": -1},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify([measured | change, cold], "raft", measured["phase"])
        large = {"crash_payload_bytes": 65536}
        verify(
            [measured | large, cold | large],
            "raft",
            measured["phase"],
            payload_bytes=65536,
        )
        for rows in ([measured, cold | large], [measured | large, cold]):
            with self.assertRaises(ValueError):
                verify(rows, "raft", measured["phase"], payload_bytes=65536)
        for change in (
            {"acknowledged_recovered": 397, "unacknowledged_present": 2},
            {"unacknowledged_present": 0, "unacknowledged_absent": 2},
            {"unacknowledged_absent": 0},
            {"cold_voters": 1},
            {"metadata_backend": "quepaxa"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify([measured, cold | change], "raft", measured["phase"])
