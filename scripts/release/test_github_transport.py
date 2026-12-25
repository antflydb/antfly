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

from datetime import datetime, timezone
from http.client import IncompleteRead
from io import BytesIO
from pathlib import Path
import tempfile
import unittest
from unittest import mock
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import create_github_release as github


class GitHubReadTests(unittest.TestCase):
    def test_truncated_read_restarts_get_and_decodes_only_complete_response(self):
        broken = mock.MagicMock()
        broken.__enter__.return_value.read.side_effect = IncompleteRead(b'{"id":', 3)
        with (
            mock.patch.object(
                github, "urlopen", side_effect=[broken, BytesIO(b'{"id":42}')]
            ) as opened,
            mock.patch.object(github.time, "sleep") as sleep,
        ):
            self.assertEqual(
                github.request_json("GET", "https://example.test/42", "token"),
                {"id": 42},
            )
        self.assertEqual(opened.call_count, 2)
        self.assertEqual(opened.call_args.kwargs["timeout"], 60)
        broken.__exit__.assert_called_once()
        sleep.assert_called_once_with(1)

    def test_read_retries_are_bounded(self):
        with (
            mock.patch.object(
                github, "urlopen", side_effect=ConnectionResetError("reset")
            ) as opened,
            mock.patch.object(github.time, "sleep") as sleep,
        ):
            with self.assertRaisesRegex(github.GitHubError, "after 3 attempt"):
                github.download_bytes("https://example.test/asset", "token")
        self.assertEqual(opened.call_count, 3)
        self.assertEqual(sleep.call_args_list, [mock.call(1), mock.call(2)])

    def test_mutations_are_never_replayed_after_an_ambiguous_transport_result(self):
        for method in ("POST", "PATCH", "DELETE"):
            with (
                self.subTest(method=method),
                mock.patch.object(
                    github, "urlopen", side_effect=IncompleteRead(b"partial", 5)
                ) as opened,
                mock.patch.object(github.time, "sleep") as sleep,
            ):
                with self.assertRaises(github.GitHubError):
                    github.request_json(method, "https://example.test/release", "token")
            opened.assert_called_once()
            sleep.assert_not_called()

    def test_upload_streams_once_with_content_length_and_longer_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            asset = Path(directory) / "archive.tar.gz"
            asset.write_bytes(b"archive")

            def send(req, timeout):
                self.assertEqual(req.get_method(), "POST")
                self.assertEqual(req.get_header("Content-length"), "7")
                self.assertEqual(req.data.read(), b"archive")
                self.assertEqual(timeout, 300)
                raise TimeoutError()

            with mock.patch.object(github, "urlopen", side_effect=send) as opened:
                with self.assertRaises(github.GitHubError):
                    github.post_asset("https://example.test/asset", "token", asset)
                opened.assert_called_once()
                self.assertTrue(opened.call_args.args[0].data.closed)

    def test_retry_after_and_terminal_statuses(self):
        error = HTTPError(
            "https://example.test", 429, "rate limited", {"Retry-After": "7"}, BytesIO()
        )
        with (
            mock.patch.object(github, "urlopen", side_effect=[error, BytesIO(b"[]")]),
            mock.patch.object(github.time, "sleep") as sleep,
        ):
            self.assertEqual(
                github.request_json("GET", "https://example.test", "token"), []
            )
        sleep.assert_called_once_with(7)
        for status in (401, 403, 404):
            with (
                self.subTest(status=status),
                mock.patch.object(
                    github,
                    "urlopen",
                    side_effect=HTTPError(
                        "https://example.test", status, "denied", {}, BytesIO()
                    ),
                ) as opened,
            ):
                with self.assertRaisesRegex(
                    github.GitHubError, f"failed with {status}"
                ):
                    github.request_json("GET", "https://example.test", "token")
                opened.assert_called_once()

    def test_multi_asset_draft_refreshes_once_by_id_and_checks_final_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            names = {"a.bin", "b.bin", "c.bin"}
            for name in names:
                (root / name).write_bytes(name.encode())
            uploaded = []
            reads = []
            release = {
                "id": 42,
                "tag_name": "v1.2.3",
                "target_commitish": "a" * 40,
                "draft": True,
            }

            def api(method, repo, path, token):
                self.assertEqual(method, "GET")
                reads.append(path)
                if path == "/releases/42":
                    return release
                if path.startswith("/releases/42/assets?"):
                    return [
                        {
                            "id": i,
                            "name": name,
                            "state": "uploaded",
                            "digest": "sha256:" + github.sha256(root / name),
                        }
                        for i, name in enumerate(uploaded)
                    ]
                self.fail(f"unexpected release lookup: {path}")

            def upload(url, token, asset):
                name = parse_qs(urlsplit(url).query)["name"][0]
                self.assertNotIn(name, uploaded)
                uploaded.append(name)
                self.assertEqual(asset, root / name)

            arguments = [
                "create_github_release.py",
                "--repo",
                "antflydb/antfly",
                "--tag",
                "v1.2.3",
                "--commit",
                "a" * 40,
                "--asset",
                str(root / "*.bin"),
                "--draft",
                "--immutable-assets",
                "--exact-assets",
            ]
            with (
                mock.patch("sys.argv", arguments),
                mock.patch.dict("os.environ", {"GITHUB_TOKEN": "token"}),
                mock.patch.object(github, "release_body", return_value="notes"),
                mock.patch.object(
                    github, "create_or_update_release", return_value=release
                ),
                mock.patch.object(
                    github,
                    "get_release_by_tag",
                    side_effect=AssertionError("draft lookup repeated"),
                ),
                mock.patch.object(github, "github_api", side_effect=api),
                mock.patch.object(github, "post_asset", side_effect=upload),
            ):
                self.assertEqual(github.main(), 0)
            self.assertEqual(set(uploaded), names)
            self.assertEqual(reads.count("/releases/42"), 1)
            self.assertEqual(len(reads), 3)


class DraftUploadTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.asset = Path(directory.name) / "Linux_arm64_gnu.tar.gz"
        self.asset.write_bytes(b"archive")
        self.repo = "antflydb/antfly"
        self.release = {
            "id": 42,
            "tag_name": "v1.2.3",
            "target_commitish": "a" * 40,
            "draft": True,
        }
        self.starter = {
            "id": 7,
            "name": self.asset.name,
            "state": "starter",
            "size": 7,
            "digest": None,
            "updated_at": "2020-01-01T00:00:00Z",
        }
        self.complete = self.starter | {
            "state": "uploaded",
            "digest": "sha256:" + github.sha256(self.asset),
        }

    def upload(self, *entries):
        return github.upload_asset(
            self.repo,
            self.release | {"assets": list(entries)},
            self.asset,
            "token",
            False,
            True,
        )

    def test_refuses_to_retarget_an_existing_draft(self):
        with (
            mock.patch.object(github, "get_release_by_tag", return_value=self.release),
            mock.patch.object(github, "github_api") as api,
            self.assertRaisesRegex(github.GitHubError, "requested tag and commit"),
        ):
            github.create_or_update_release(
                self.repo,
                "v1.2.3",
                "token",
                {"draft": True, "target_commitish": "f" * 40},
            )
        api.assert_not_called()

    def test_final_verification_requires_unique_completed_matching_assets(self):
        for entries in (
            [self.starter],
            [self.complete | {"digest": "sha256:" + "f" * 64}],
            [self.complete, self.complete],
            [],
        ):
            with self.subTest(entries=entries), self.assertRaises(github.GitHubError):
                github.verify_uploaded_assets(
                    {"assets": entries},
                    {self.asset.name: github.sha256(self.asset)},
                    "token",
                    True,
                )

    def test_repair_never_deletes_an_unledgered_upload_in_progress(self):
        with (
            mock.patch.object(github, "github_api") as api,
            self.assertRaisesRegex(github.GitHubError, "unledgered incomplete"),
        ):
            github.reconcile_release_asset_names(
                self.repo,
                self.release | {"assets": [self.starter]},
                set(),
                "token",
                True,
            )
        api.assert_not_called()

    def test_recovers_abandoned_draft_starter_with_declared_archive_size(self):
        with (
            mock.patch.object(
                github, "github_api", side_effect=[self.release, [self.starter], None]
            ) as api,
            mock.patch.object(github, "post_asset") as post,
            mock.patch.object(
                github,
                "download_bytes",
                side_effect=AssertionError("starter has no bytes"),
            ),
        ):
            self.upload(self.starter)
        self.assertEqual(
            api.call_args_list,
            [
                mock.call("GET", self.repo, "/releases/42", "token"),
                mock.call(
                    "GET", self.repo, "/releases/42/assets?per_page=100&page=1", "token"
                ),
                mock.call("DELETE", self.repo, "/releases/assets/7", "token"),
            ],
        )
        post.assert_called_once()

    def test_changed_or_in_flight_upload_is_never_deleted(self):
        recent = datetime.now(timezone.utc).isoformat()
        for change, entries in [
            ({"draft": False}, [self.starter]),
            ({"immutable": True}, [self.starter]),
            ({"tag_name": "v9.9.9"}, [self.starter]),
            ({"target_commitish": "b" * 40}, [self.starter]),
            ({}, []),
            ({}, [self.starter, self.starter]),
            ({}, [self.starter | {"id": 8}]),
            ({}, [self.starter | {"digest": "sha256:" + "f" * 64}]),
            ({}, [self.starter | {"updated_at": recent}]),
            ({}, [self.starter | {"updated_at": "2021-01-01T00:00:00Z"}]),
            ({}, [self.starter | {"size": 1234}]),
            ({}, [self.starter | {"updated_at": None}]),
            ({}, [self.starter | {"state": "unknown"}]),
            ({}, [self.complete | {"digest": "sha256:" + "f" * 64}]),
        ]:
            with (
                self.subTest(change=change, entries=entries),
                mock.patch.object(
                    github, "github_api", side_effect=[self.release | change, entries]
                ) as api,
                mock.patch.object(github, "post_asset") as post,
            ):
                with self.assertRaises(github.GitHubError):
                    self.upload(self.starter)
                self.assertTrue(
                    all(call.args[0] == "GET" for call in api.call_args_list)
                )
                post.assert_not_called()

    def test_finished_while_rechecking_is_verified_and_preserved(self):
        with (
            mock.patch.object(
                github, "github_api", side_effect=[self.release, [self.complete]]
            ) as api,
            mock.patch.object(github, "post_asset") as post,
        ):
            self.upload(self.starter)
        self.assertEqual(api.call_count, 2)
        post.assert_not_called()

    def test_lost_post_response_only_accepts_completed_matching_asset(self):
        for entries in (
            [self.complete],
            [],
            [self.starter],
            [self.complete | {"digest": "sha256:" + "f" * 64}],
        ):
            with (
                self.subTest(entries=entries),
                mock.patch.object(
                    github, "github_api", side_effect=[self.release, entries]
                ) as api,
                mock.patch.object(
                    github, "urlopen", side_effect=TimeoutError()
                ) as post,
            ):
                if entries == [self.complete]:
                    self.upload()
                else:
                    with self.assertRaises(github.GitHubError):
                        self.upload()
                post.assert_called_once()
                self.assertEqual(api.call_count, 2)

    def test_permission_error_is_terminal(self):
        with (
            mock.patch.object(github, "github_api") as api,
            mock.patch.object(
                github,
                "urlopen",
                side_effect=HTTPError(
                    "https://example.test", 403, "denied", {}, BytesIO()
                ),
            ) as post,
        ):
            with self.assertRaisesRegex(github.GitHubError, "failed with 403"):
                self.upload()
            api.assert_not_called()
            post.assert_called_once()


if __name__ == "__main__":
    unittest.main()
