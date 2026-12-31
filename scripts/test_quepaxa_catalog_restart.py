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

"""A catalog restart must follow its audited selector and voter enrollment."""

import hashlib
import json

import pytest
from recovery.envelope_rotation import check_voter_controls
from recovery.evidence import voter_key_index
from recovery.generations import current_generations
from recovery.metadata_auth import require_catalog_auth
from recovery.quepaxa import catalog_targets
from recovery.quepaxa_journals import SELECTOR_NAME
from recovery.replica_roster import LiveReplicaOwners
from recovery.restart_files import RestartFiles
from recovery.retained_inventory import directory_envelope_members
from test_collect_quepaxa_catalog_inventory import (
    SCOPE,
    collect_selected,
    collector,
    replica,
    selected_voters,
    verify_selected,
)


def _restart(tmp_path, *, installed=False, retained=False):
    voters, package, report = selected_voters(tmp_path, installed=installed)
    if retained:
        old = voters[1]
        voters = [replica(tmp_path / "live", n) for n in (1, 2, 3)]
        manifest = collector.collect(
            SCOPE,
            [1, 2, 3],
            voters,
            [old],
            retained_catalog_voters=[(old[1], report["catalog_voters"])],
        )
    else:
        manifest = collect_selected(voters, report)
    inventory = tmp_path / "inventory.json"
    inventory.write_text(json.dumps(manifest))
    scope = dict(
        id="local",
        audit="retained-backup-keys",
        inventory=inventory.name,
        inventory_sha256=hashlib.sha256(inventory.read_bytes()).hexdigest(),
    )
    planned = {
        (SCOPE, voter): dict(cluster=SCOPE, voter=voter, scope_id="local", stores={})
        for voter, *_ in voters
    }
    audited = {}
    history = {}
    for row in manifest["copies"]:
        if row["format"] != "directory_key":
            continue
        ref = row["ref"]
        if "quepaxa_generation" in row:
            row = verify_selected(tmp_path, row, report)
        audited[ref] = dict(
            row,
            wrapping_key_id=row["recovery_profile"],
            object_id=ref,
            expected_sha256=row["sha256"],
        )
        voter = row["owner"].rsplit("/", 1)[-1]
        if ref.startswith("retained-"):
            history.setdefault((SCOPE, voter), {})["local", ref] = audited[ref]
        else:
            planned[SCOPE, voter]["stores"][ref] = row["recovery_profile"]
    order = [voter for voter, *_ in voters]
    index = voter_key_index(
        {SCOPE: {"order": order}},
        planned,
        {"local": audited},
        history=history,
    )
    files = RestartFiles(tmp_path, [scope])
    return lambda: files.check(SCOPE, order, index), index, package, voters


@pytest.mark.parametrize(
    "installed,retained", [(False, False), (True, False), (True, True)]
)
@pytest.mark.parametrize(
    "fault",
    ["enrollment", "pending", "rebuild", "partial", "stage", "selector", "snapshot"],
)
def test_catalog_restart_pins_the_original_enrollment_and_selection(
    tmp_path, installed, retained, fault
):
    check, index, package, _ = _restart(
        tmp_path, installed=installed, retained=retained
    )
    (use,) = index["snapshot-key"]
    assert use.get("retained", False) is retained
    assert use["voter_generation"] == ("de" * 16 if installed else None)
    pins = check()
    selected, root = package.parent, package.parent.parent
    # Ordinary serving progress must not invalidate the next outage decision.
    (selected / "wal/new.segment").write_bytes(b"progress")
    (root / "quepaxa-applied.v1").write_bytes(b"advanced")
    assert current_generations(pins)
    extra = {
        "enrollment": root / "quepaxa-generation.v1",
        "pending": root / "quepaxa-generation.pending",
        "rebuild": selected / "quepaxa-rebuild.pending",
        "partial": selected / "quepaxa-rebuild.pending.partial",
        "stage": root / "quepaxa-wal-staging",
        "selector": root / SELECTOR_NAME,
        "snapshot": package,
    }[fault]
    if fault == "stage":
        extra.mkdir()
    else:
        extra.write_bytes(b"ef" * 16)
    assert not current_generations(pins)
    with pytest.raises(ValueError):
        check()


@pytest.mark.parametrize("installed", [False, True])
def test_catalog_restart_checks_the_unselected_peers(tmp_path, installed):
    check, _, _, voters = _restart(tmp_path, installed=installed)
    pins = check()
    marker = voters[0][1] / "quepaxa-generation.v1"
    marker.write_bytes(b"ab" * 16)
    assert not current_generations(pins)
    with pytest.raises(ValueError, match="restart"):
        check()


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "node",
        "enrollment",
        "package",
        "roster",
        "selector",
        "store",
    ],
)
def test_catalog_restart_requires_one_matching_snapshot_key_use(tmp_path, fault):
    check, index, _, _ = _restart(tmp_path, installed=True)
    assert check()
    (use,) = index["snapshot-key"]
    if fault == "missing":
        del index["snapshot-key"]
    elif fault == "duplicate":
        index["wal-new"].append(use)
    else:
        use.update(
            {
                "node": dict(catalog_node=3),
                "enrollment": dict(voter_generation=None),
                "package": dict(package_sha256="ca" * 32),
                "roster": dict(catalog_voters=[1, 2, 3]),
                "selector": dict(selector_sha256="ef" * 32),
                "store": dict(store_id="retained"),
            }[fault]
        )
    with pytest.raises(ValueError, match="catalog restart"):
        check()


@pytest.mark.parametrize(
    "fault", ["duplicate", "enrollment", "unbound", "foreign", "wrong_id"]
)
def test_catalog_controls_follow_one_selected_wal_per_disk(tmp_path, fault):
    voters, package, report = selected_voters(tmp_path, installed=True)
    copies = collect_selected(voters, report)["copies"]
    (wal,) = [item for item in copies if "quepaxa_generation" in item]
    receipts = {
        row["ref"]: dict(
            object_id=row["owner"], wrapping_key_id=row["recovery_profile"]
        )
        for row in copies
    }

    def check():
        return check_voter_controls(
            tmp_path,
            copies,
            receipts,
            family="metadata",
            generations=directory_envelope_members(tmp_path.resolve())[2],
        )

    assert len(check()) == 4 * len(voters)
    root = package.parent.parent
    if fault == "duplicate":
        bare = {
            k: v for k, v in wal.items() if not k.startswith(("quepaxa_", "catalog_"))
        }
        bare["quepaxa_voter_generation"] = report["voter_generation"]
        copies.append(dict(bare, ref="duplicate", path=str(root / "wal/directory.key")))
    elif fault == "enrollment":
        (root / "quepaxa-generation.v1").write_bytes(b"12" * 16)
    elif fault == "unbound":
        del wal["quepaxa_generation"]
    elif fault == "wrong_id":
        wal["path"] = str(root / ("quepaxa-wal-" + "04" * 16) / "wal/directory.key")
    else:
        wal["quepaxa_generation"]["catalog_node"] = 3
    error = "duplicate QuePaxa metadata role" if fault == "duplicate" else "catalog"
    with pytest.raises(ValueError, match=error):
        check()


@pytest.mark.parametrize("indexed", [False, True])
def test_catalog_roster_allows_compaction_but_rejects_a_data_voter_root(
    tmp_path, indexed
):
    owners = {t.role: t.owner for t in catalog_targets(2, SCOPE.encode().hex())}
    member = dict(
        cluster=SCOPE, voter="2", scope_id="local", stores=dict.fromkeys(owners, "new")
    )

    def bind(root):
        roster = LiveReplicaOwners()
        paths = dict(
            wal=root / ("quepaxa-wal-" + "02" * 16) / "wal/directory.key",
            metadata=root / "metadata/metadata-apply-store/directory.key",
        )
        if indexed:
            roster.index_scope("local", paths, tmp_path, owners)
        return roster.bind_member(member, paths, owners, tmp_path)

    assert bind(tmp_path / "node-2") == {"wal": 2, "metadata": 2}
    with pytest.raises(ValueError, match="data WAL"):
        bind(tmp_path / "group-41/node-2")


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    "fault", ["omitted", "other-owner", "duplicate", "initial", "second"]
)
def test_live_catalog_must_reopen_the_selected_wal_and_neighboring_auth(
    tmp_path, indexed, fault
):
    root = tmp_path.resolve() / "metadata/replicas"
    accounts = root.with_name("auth")
    accounts.mkdir(parents=True)
    (accounts / "directory.key").write_bytes(b"auth-key")
    owners = {t.role: t.owner for t in catalog_targets(2, SCOPE.encode().hex())}
    owners["auth"] = "antfly/auth-store/v1/" + "cd" * 16
    paths = dict(
        wal=root / ("quepaxa-wal-" + "03" * 16) / "wal/directory.key",
        metadata=root / "metadata/metadata-apply-store/directory.key",
        auth=accounts / "directory.key",
    )
    copies = [
        dict(format="directory_key", path=str(paths[ref]), owner=owners[ref])
        for ref in ("wal", "auth")
    ]
    # The selected WAL alone must also lead the initial scan to BASE/metadata/auth.
    with pytest.raises(ValueError, match="--auth-root"):
        require_catalog_auth(copies[:1], tmp_path, {})
    require_catalog_auth(copies, tmp_path, {})
    member = dict(
        cluster=SCOPE, voter="2", scope_id="live", stores=dict.fromkeys(paths, "new")
    )
    retained = {}

    def bind():
        roster = LiveReplicaOwners()
        if indexed:
            roster.index_scope("history", retained, tmp_path, owners)
            roster.index_scope("live", paths, tmp_path, owners)
        return roster.bind_member(member, paths | retained, owners, tmp_path)

    # An independent retained disk with the same owner does not serve this voter.
    retained["old"] = root.parent / "retained/wal/directory.key"
    owners["old"] = owners["wal"]
    assert bind()["wal"] == 2
    if fault == "omitted":
        del member["stores"]["auth"]
        retained["auth"] = paths.pop("auth")
    elif fault == "other-owner":
        owners["auth"] = "opaque"
    elif fault == "duplicate":
        retained["old"] = paths["auth"]
    elif fault == "initial":
        retained["old"] = root / "wal/directory.key"
    else:
        retained["old"] = root / ("quepaxa-wal-" + "04" * 16) / "wal/directory.key"
    with pytest.raises(ValueError, match="catalog (auth|WAL)"):
        bind()
