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

"""Exercise native maintenance while a private encrypted disk is below its reserve."""

import os
import shutil
import tempfile
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path

import pytest
from encrypted_volumes import encrypted_image, record_volume_evidence
from helpers import wait_until

ROOT = Path(__file__).resolve().parents[3]
SDK = ROOT / "py/packages/embedded"
ROWS = 13_000
MIB = 1 << 20


@contextmanager
def _below_reserve(volume):
    # Only allocate in the dedicated 2 GiB image. Never consume the host's
    # free space down to its own reserve or change the storage policy.
    if (
        not volume.is_mount()
        or volume.stat().st_dev == volume.parent.stat().st_dev
        or not 1_500 * MIB < shutil.disk_usage(volume).total <= 2_048 * MIB
    ):
        raise RuntimeError("expected an isolated 2 GiB test volume")
    with tempfile.TemporaryFile(dir=volume) as filler:
        block = os.urandom(4 * MIB)
        for _ in range(400):
            if shutil.disk_usage(volume).free < 900 * MIB:
                break
            filler.write(block)
        filler.flush()
        os.fsync(filler.fileno())
        assert 500 * MIB < shutil.disk_usage(volume).free < 1_024 * MIB
        yield
    wait_until(
        lambda: shutil.disk_usage(volume).free > 1_250 * MIB,
        timeout_s=30,
        interval_s=0.1,
        ready_when=bool,
    )


@pytest.mark.skipif(not os.environ.get("ANTFLY_LIBRARY"), reason="requires libantfly")
def test_embedded_capacity_recovers_without_resubmission(request, monkeypatch):
    monkeypatch.syspath_prepend(str(SDK / "src"))
    monkeypatch.syspath_prepend(str(SDK / "tests"))
    import antfly_embedded as af
    from test_cypher_performance import _seed_graph
    from test_file_encryption import write_ring

    assert Path(af.__file__).resolve().parent == SDK / "src/antfly_embedded"
    with encrypted_image("embedded-capacity", size_gib=2) as volume:
        if shutil.disk_usage(volume.parent).free < 4_096 * MIB:
            pytest.fail("need 4 GiB of free space on the backing filesystem")
        stores = (
            (
                volume / "file.aflite",
                af.OpenOptions(
                    storage=af.Storage.LITE,
                    profile=af.Profile.HOSTED,
                    file_keyring=write_ring(volume / "lite.json"),
                ),
                af.create_with_options,
            ),
            (
                volume / "store",
                af.OpenOptions(
                    storage=af.Storage.DIRECTORY,
                    profile=af.Profile.HOSTED,
                    directory_keyring=write_ring(volume / "directory.json"),
                    directory_owner="capacity-recovery",
                ),
                af.open_with_options,
            ),
        )
        with ExitStack() as stack:
            databases = []
            for path, options, open_db in stores:
                db = stack.enter_context(closing(open_db(path, options)))
                databases.append(db)
                _seed_graph(db)
                db.sql("CREATE INDEX ranked ON docs(score DESC)")
                db.run_until_idle()
                with db.open_table("docs") as table:
                    table.batch(
                        [
                            af.WriteIntent(
                                key=f"n{i}", value={"id": f"n{i}", "score": i}
                            )
                            for i in range(ROWS)
                        ],
                        timestamp=1,
                    )

            # Both primary writes have returned. The hosted profile leaves
            # replay to the caller so no worker can drain the test backlog.
            with _below_reserve(volume):
                for db in databases:
                    for drain in (db.run_until_idle, db.run_until_idle_status):
                        with pytest.raises(af.StalledError) as failed:
                            drain()
                        assert failed.value.message == "CapacityUnavailable"
            for db in databases:
                # Cold reopen may advance replay itself. Prove that this
                # drain reached the accepted batch on both derived indexes.
                status = db.run_until_idle_status()
                debt = status["tables"]["docs"]["index_replay_debt"]
                assert {"full_text_index_v0", "links"} <= {
                    item["index_name"] for item in debt
                }
                for item in debt:
                    assert not item["catch_up_required"]
                    assert item["applied_sequence"] >= item["target_sequence"] > 0
                    assert item["replay_document_not_visible_skipped"] == 0

        for path, options, _ in stores:
            with closing(af.open_with_options(path, options)) as db:
                db.run_until_idle()
                result = db.cypher_json(
                    "g",
                    {
                        "query": "MATCH (n:D) RETURN count(n), min(n.score), max(n.score)"
                    },
                )
                (row,) = result["rows"]
                assert [int(v["value"]) for v in row] == [ROWS, 0, ROWS - 1]
    record_volume_evidence(request, maintenance_capacity=True)
