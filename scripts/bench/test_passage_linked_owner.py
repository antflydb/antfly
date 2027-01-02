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

import json
import unittest

from passage_linked_owner import (
    CLOSE_MILESTONES,
    OWNER_STAGES,
    SCOPES,
    checked_stop,
    ordered_ids,
    sample,
    scoped_reply,
)


def metrics():
    values = {
        "dense_probe_enabled": 1,
        "dense_probe_live_bytes": 659,
        "dense_probe_small_bytes": 9,
        "dense_probe_medium_bytes": 620,
        "dense_probe_large_bytes": 30,
        "probe_unclassified_bytes": 2,
        "dense_hot_posting_bytes": 20,
        "dense_idle_workspace_bytes": 23,
        "posting_live_roots": 6,
        "posting_live_blob_bytes": 102,
    }
    for size in ("medium", "large"):
        for name in (*SCOPES, "other"):
            values[f"probe_{size}_{name}_bytes"] = 0
    values.update(
        probe_medium_dense_replay_bytes=600,
        probe_large_dense_replay_bytes=12,
        probe_large_text_replay_bytes=18,
        probe_medium_other_bytes=18,
    )
    return "".join(f"antfly_{key} {value}\n" for key, value in values.items())


class LinkedOwnerTest(unittest.TestCase):
    def test_cache_slabs_require_independent_unprofiled_restart(self):
        import io
        import tempfile
        from unittest.mock import patch

        import passage_linked_owner as linked

        with tempfile.NamedTemporaryFile() as binary:
            common = ["bench", binary.name, "--cache-slabs", "--verify-restart"]
            for invalid in [
                ["--unprofiled"],
                ["--tenant-lifecycle"],
                ["--unprofiled", "--paper-io", "--legacy-close-trace"],
                ["--unprofiled", "--paper-io", "--owner-slabs"],
            ]:
                with (
                    patch("sys.argv", common + invalid),
                    patch("sys.stderr", new_callable=io.StringIO),
                    self.assertRaises(SystemExit),
                ):
                    linked.main()
            for mode in ("--paper-io", "--tenant-lifecycle"):
                with (
                    patch("sys.argv", common + ["--unprofiled", mode]),
                    patch.object(linked, "run", return_value={}) as execute,
                    patch("sys.stdout", new_callable=io.StringIO) as output,
                ):
                    linked.main()
                    execute.assert_called_once()
                    result = json.loads(output.getvalue())
                    self.assertTrue(result["cache_slabs"])
                    self.assertFalse(
                        result["owner_slabs"] or result["allocation_probe"]
                    )

    def test_legacy_receipt_cannot_certify_shared_owner_teardown(self):
        import io
        import tempfile
        from unittest.mock import patch

        import passage_linked_owner as linked

        with tempfile.NamedTemporaryFile() as binary:
            args = [
                "bench",
                binary.name,
                "--paper-io",
                "--verify-restart",
                "--unprofiled",
            ]
            for legacy in (False, True):
                argv = args + (["--legacy-close-trace"] if legacy else [])
                with (
                    patch("sys.argv", argv),
                    patch.object(linked, "run", return_value={}) as execute,
                    patch("sys.stdout", new_callable=io.StringIO) as output,
                ):
                    linked.main()
                    execute.assert_called_once()
                    self.assertTrue(execute.call_args.args[1])
                    receipt = json.loads(output.getvalue())
                    self.assertIs(receipt["owner_close_checked"], not legacy)

    def test_invalid_owner_proof_request_leaves_server_running(self):
        from unittest.mock import Mock

        docker = Mock()
        with self.assertRaisesRegex(ValueError, "requires close tracing"):
            checked_stop(docker, "subject", "test", owner_slabs=True)
        docker.assert_not_called()

    def test_shutdown_catches_failures_after_both_databases_close(self):
        events = [
            f"antfly_close phase={stage} at_ns=7 close_id={i}"
            for i in (1, 2)
            for stage in CLOSE_MILESTONES
        ]
        state = {
            "Status": "exited",
            "ExitCode": 0,
            "OOMKilled": False,
            "StartedAt": "new",
        }

        def docker(*args, **kwargs):
            if args[0] == "inspect":
                return json.dumps(state)
            if args[0] == "logs":
                return "\n".join(events + extra)

        def verify(slabs):
            checked_stop(
                docker, "subject", "ingestion", profile=True, owner_slabs=slabs
            )

        def owner(i):
            return [f"antfly_owner_close stage={s} sequence={i}" for s in OWNER_STAGES]

        extra = []
        with self.assertRaisesRegex(RuntimeError, "incomplete owner"):
            verify(False)
        extra = owner(4)
        verify(False)
        with self.assertRaisesRegex(RuntimeError, "incomplete owner"):
            verify(True)
        extra.insert(-2, "antfly_owner_slabs remaining_bytes=0 sequence=4")
        verify(True)
        with self.assertRaisesRegex(RuntimeError, "incomplete owner"):
            verify(False)

        def check_construction(phase="ingestion", storage=False):
            return checked_stop(
                docker,
                "subject",
                phase,
                profile=True,
                owner_slabs=True,
                construction=not storage,
                storage=storage,
            )

        with self.assertRaisesRegex(RuntimeError, "mismatched"):
            check_construction()
        extra.insert(
            -3, "antfly_owner_construction peak_bytes=0 pool_misses=0 sequence=4"
        )
        with self.assertRaisesRegex(RuntimeError, "unused"):
            check_construction()
        self.assertEqual(
            check_construction("recovery 1")["largest_owner_peak_bytes"], 0
        )
        extra[-4] = (
            "antfly_owner_construction peak_bytes=1073741824 pool_misses=0 sequence=4"
        )
        with self.assertRaisesRegex(RuntimeError, "invalid construction"):
            check_construction()
        self.assertEqual(
            check_construction(storage=True)["largest_owner_peak_bytes"], 2**30
        )
        extra[-4] = "antfly_owner_construction peak_bytes=9999 pool_misses=0 sequence=4"
        with self.assertRaisesRegex(RuntimeError, "invalid construction"):
            check_construction()
        extra[-4] = (
            "antfly_owner_construction peak_bytes=32768 pool_misses=3 sequence=4"
        )
        self.assertEqual(
            check_construction(), {"largest_owner_peak_bytes": 32768, "pool_misses": 3}
        )
        with self.assertRaisesRegex(RuntimeError, "unexpected"):
            verify(True)
        extra[-4] = (
            "antfly_owner_construction peak_bytes=32768 pool_misses=3 sequence=5"
        )
        with self.assertRaisesRegex(RuntimeError, "mismatched"):
            check_construction()
        extra.pop(-4)
        extra[-3] = "antfly_owner_slabs remaining_bytes=131072 sequence=4"
        with self.assertRaisesRegex(RuntimeError, "131072"):
            verify(True)
        extra = owner(4) + owner(5)[:-3]
        with self.assertRaisesRegex(RuntimeError, "incomplete owner"):
            verify(False)
        state["ExitCode"] = 139
        extra += [
            "unrelated private output",
            "antfly_owner_close stage=private sequence=7",
        ]
        with self.assertRaisesRegex(RuntimeError, "139.*caches") as err:
            verify(False)
        self.assertNotIn("private", str(err.exception))

    def test_shutdown_progress_separates_owners_and_redacts_other_events(self):
        def docker(*args, **kwargs):
            if args[0] == "inspect":
                return json.dumps(
                    {
                        "Status": "exited",
                        "ExitCode": 139,
                        "OOMKilled": False,
                        "StartedAt": "current",
                    }
                )
            if args[0] == "logs":
                return (
                    "unrelated log output\n"
                    "antfly_close phase=begin at_ns=22 close_id=5\n"
                    "antfly_close phase=begin at_ns=34 close_id=6\n"
                    "antfly_close phase=core_deinit at_ns=35 close_id=6\n"
                    "antfly_close phase=end at_ns=47 close_id=5\n"
                )
            return "subject"

        with self.assertRaises(RuntimeError) as failure:
            checked_stop(docker, "subject", "ingestion", profile=True)
        self.assertEqual(
            str(failure.exception),
            "unclean shutdown after ingestion, exit=139 oom=False, "
            "close phases=['core_deinit', 'end']",
        )

    def test_transition_requires_both_closes_in_current_process(self):
        def docker(*args, **kwargs):
            if args[0] == "inspect":
                return json.dumps(
                    {
                        "Status": "exited",
                        "ExitCode": 0,
                        "OOMKilled": False,
                        "StartedAt": "new-start",
                    }
                )
            if args[0] == "logs":
                self.assertEqual(args[1:3], ("--since", "new-start"))
                return "\\n".join(events)
            return "subject"

        def event(step, owner):
            return f"antfly_close phase={step} at_ns=1 close_id={owner}"

        events = [event(step, owner) for step in CLOSE_MILESTONES for owner in (3, 4)]
        checked_stop(docker, "subject", "recovery", profile=True)
        complete = events.copy()
        for events in (
            [],
            complete[::2],
            complete[:-1],
            complete + [event("begin", 7)],
            complete + [event("end", 3)],
            complete[:4] + complete[6:8] + complete[4:6] + complete[8:],
        ):
            with self.assertRaisesRegex(RuntimeError, "shutdown"):
                checked_stop(docker, "subject", "recovery", profile=True)

    def test_shutdown_status_is_checked_even_after_a_successful_stop(self):
        state = {"Status": "exited", "ExitCode": 0, "OOMKilled": False}

        def docker(*args):
            self.assertEqual(args[-1], "subject")
            return json.dumps(state) if args[0] == "inspect" else "subject"

        checked_stop(docker, "subject", "ingestion")
        state["ExitCode"] = 139
        with self.assertRaisesRegex(RuntimeError, "recovery 2, exit=139 oom=False"):
            checked_stop(docker, "subject", "recovery 2")
        state.update(ExitCode=137, OOMKilled=True)
        with self.assertRaisesRegex(RuntimeError, "exit=137 oom=True"):
            checked_stop(docker, "subject", "ingestion")

    def test_recovery_orders(self):
        def hits(ids):
            return {"hits": {"hits": [{"_id": str(i)} for i in ids]}}

        order = list(reversed(range(10)))
        self.assertEqual(
            ordered_ids({"responses": [hits(order)]}, 10), list(map(str, order))
        )
        for ids in (order[:9], [0] * 10, range(1, 11), range(-1, 9), [*range(9), "00"]):
            with self.assertRaises(ValueError):
                ordered_ids(hits(ids), 10)

    def test_filtered_ids_and_mapping_proof(self):
        ids = [str(i * 2) for i in range(10)]
        profile = {
            "ordinal_lookups": 10,
            "ordinal_cache_hits": 7,
            "ordinal_window_lookups": 10,
        }
        reply = {
            "hits": {"hits": [{"_id": i} for i in ids]},
            "profile": {"dense_search": profile},
        }
        self.assertEqual(scoped_reply(reply, 0, 20, cached=True), (ids, 10, 7))
        with self.assertRaises(ValueError):
            scoped_reply(reply, 1, 20, cached=True)
        # Compact pages also count as cache hits. They cannot demonstrate
        # that a filtered search went through the window path.
        for windows in (0, 11, True):
            profile["ordinal_window_lookups"] = windows
            with self.assertRaises(ValueError):
                scoped_reply(reply, 0, 20, cached=True)
        profile["ordinal_window_lookups"] = 10
        profile["ordinal_cache_hits"] = 11
        with self.assertRaises(ValueError):
            scoped_reply(reply, 0, 20, cached=True)
        profile["ordinal_cache_hits"] = 0
        with self.assertRaises(ValueError):
            scoped_reply(reply, 0, 20, cached=False)
        profile["ordinal_window_lookups"] = 0
        self.assertEqual(scoped_reply(reply, 0, 20, cached=False), (ids, 10, 0))

    def test_scope_and_unknowns(self):
        r = sample(metrics())
        self.assertEqual(r["by_scope"]["dense_replay"], 612)
        self.assertEqual(
            (r["named"], r["other"], r["missed"], r["skew"]), (630, 18, 2, 0)
        )
        self.assertEqual(
            (r["posting"], r["idle_workspace"], r["roots"], r["blobs"]),
            (20, 23, 6, 102),
        )

    def test_skew_is_not_assigned_to_a_scope(self):
        self.assertEqual(
            sample(metrics().replace("medium_bytes 620", "medium_bytes 619"))["skew"],
            -1,
        )

    def test_unavailable_and_duplicate(self):
        for text in (
            metrics().replace("enabled 1", "enabled 0"),
            metrics() * 2,
            metrics().replace("roots 6", "roots -1"),
        ):
            with self.assertRaises(ValueError):
                sample(text)
        with self.assertRaises(KeyError):
            sample(metrics().replace("probe_large_checkpoint_bytes", "unknown"))


if __name__ == "__main__":
    unittest.main()
