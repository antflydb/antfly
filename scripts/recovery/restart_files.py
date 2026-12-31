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

"""Recheck the physical inputs of a verified rolling checkpoint before stopping a voter."""

import hashlib
import json
import re
import stat
from pathlib import Path

from .authority import pin_file, read_bytes
from .envelope_rotation import store_control_members
from .evidence import (
    enrollment_envelopes,
    file_generation,
    mutable_table_primary,
    nested_voter_use,
    pin_inventory_file,
    unique_fields,
)
from .generations import (
    DirectoryListing,
    ReservedDirectories,
    current_generations,
    path_absent,
)
from .index_controls import (
    WAL_CONTROLS,
    WAL_RECEIPTS,
    frozen_index_controls,
    index_restart_controls,
)
from .key_dependency import (
    quepaxa_package_digest,
    restore_spool_paths,
    validate_wal_owner,
)
from .quepaxa import (
    CATALOG_BINDING_FIELDS,
    Shard,
    applied_checkpoint,
    catalog_wal_owner,
    parse_consensus_owner,
    require_catalog_binding,
    require_install_claim,
)
from .quepaxa_journals import (
    HISTORY_PACKAGE,
    REBUILD_PENDING,
    SELECTOR_NAME,
    SNAPSHOT_NAME,
    TRANSFER_NAMES,
    transfer_member,
)
from .replica_directories import (
    physical_table_role,
    raft_catalog_location,
    replica_table_path,
    replica_wal_path,
)
from .retained_inventory import (
    frozen_enrollment_markers,
    inventory,
    match_history_pin,
    table_sibling_snapshot,
)


def _members(directory, observed):
    # Reuse the enumeration that validated the members. A separate walk
    # here could capture a new name we never classified. The directory's
    # device, inode and timestamps are still pinned by the caller.
    names = set()
    for path in directory.iterdir():
        names.add(path.name)
        yield path
    observed.add((directory, DirectoryListing(frozenset(names))))


def _check_raft_directory(directory, files, observed, *, retained=False):
    """An empty audited set also rules out newly published snapshots."""
    try:
        info = directory.lstat()
    except FileNotFoundError:
        observed.add((directory, None))
        return
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("invalid Raft restart snapshot directory")
    observed.add((directory, file_generation(info)))
    for path in _members(directory, observed):
        if not retained and path.name == "retained":
            _check_raft_directory(path, files, observed, retained=True)
        elif path not in files:
            raise ValueError("unlisted Raft restart snapshot")


def _archive_index(base, copies):
    """Index approved history once per scope, including older sealed cuts."""
    by_group = {}
    for row in copies.values():
        if "quepaxa_history" not in row or row["format"] != "directory_key":
            continue
        ready = row["quepaxa_history"]["ready"]
        group, epoch = ready["group"], ready["predecessor_epoch"]
        # Only an approved on-disk archive can account for a voter sibling.
        # A portable copy of its key or a copy on a different disk cannot.
        folder = (base / row["path"]).parent.parent
        if folder.name != f"{group}-{epoch}":
            continue
        archives = by_group.setdefault((folder.parent, group), {})
        if epoch in archives:
            raise ValueError("duplicate QuePaxa restart archive")
        archives[epoch] = row
    return by_group


def _check_catalog_use(item, use):
    """Tie the separately wrapped image to its own live or historical journal."""
    pin = item.get("quepaxa_generation")
    if not nested_voter_use(use):
        if item.get("quepaxa_voter_generation") != use.get("quepaxa_voter_generation"):
            raise ValueError("QuePaxa restart enrollment differs from inventory")
        return
    if (
        not pin
        or use.get("backend") != "quepaxa"
        or use.get("group") != pin["group"]
        or use.get("transfer_role") != "catalog_snapshot"
        or use.get("generation_id") != pin["id"]
        or use.get("selector_sha256") != pin["selector_sha256"]
        or use.get("package_sha256") != item["quepaxa_package_sha256"]
        or type(use.get("snapshot_index")) is not int
        or use.get("snapshot_index") != pin["snapshot_index"]
        or any(use.get(name) != pin[name] for name in CATALOG_BINDING_FIELDS)
    ):
        raise ValueError("QuePaxa catalog restart snapshot differs from inventory")
    require_catalog_binding(use)


def _sealed_predecessor(root, owner, histories, expect, packages, observed):
    """Pin this group's sealed history before allowing a reclaimed predecessor."""
    incarnation, app, group, epoch, node, _ = parse_consensus_owner(owner)
    disk = root.parent.parent
    catalog = disk / "quepaxa-history-archives" / incarnation
    archives = histories.get((catalog, group), {})

    # A pending publication can hold a separate key before it has a WAL.
    # Reclamation moves an archive to .reclaimed-* before removal. Pin the
    # whole roster for this group without observing unrelated serving WALs.
    if path_absent(catalog):
        if archives:
            raise ValueError("missing QuePaxa restart archive catalog")
        observed.add((catalog, None))
        return None
    observed.add(
        (catalog.parent, ReservedDirectories(incarnation, frozenset({incarnation})))
    )
    boundary = ReservedDirectories(
        rf"(?:\.(?:pending|reclaimed)-)?{group}-[1-9][0-9]*",
        frozenset(f"{group}-{cut}" for cut in archives),
    )
    if (catalog, boundary) not in observed and not boundary.matches(catalog):
        raise ValueError("unlisted or missing QuePaxa restart archive publication")
    observed.add((catalog, boundary))

    previous = None
    for cut, archive in archives.items():
        prior = Shard(group, app, cut)
        if cut >= epoch or archive["owner"] != prior.history_owner(node, incarnation):
            raise ValueError("QuePaxa archive differs from active voter history")
        folder = catalog / f"{group}-{cut}"
        observed.add((folder, ReservedDirectories("wal", frozenset({"wal"}))))
        expect(folder / "wal/directory.key", archive["sha256"])
        expect(
            folder / "archive.v1.json", archive["quepaxa_history"]["manifest_sha256"]
        )
        for name in TRANSFER_NAMES:
            digest = packages.get(archive["ref"]) if name == HISTORY_PACKAGE else None
            expect(folder / name, digest)
        if cut == epoch - 1:
            previous = (disk / prior.wal_path(group, node, cut)).parent
    return previous


def _reclaimed_epoch(directory, observed):
    """Only enrollment and result metadata may remain after WAL reclamation."""
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("invalid reclaimed QuePaxa epoch")
    observed.add((directory, file_generation(info)))
    names = set()
    for path in _members(directory, observed):
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unexpected file in reclaimed QuePaxa epoch")
        observed.add((path, file_generation(info)))
        if re.fullmatch(r"quepaxa-genesis-v1-[0-9a-f]{64}", path.name):
            name = "genesis"
        elif path.name in {
            "quepaxa-replica.lock",
            "quepaxa-applied.lock",
            "quepaxa-serving.v1",
            "quepaxa-applied.v1",
            "quepaxa-results.v1",
            "quepaxa-results.v2",
            "quepaxa-results-prefix.v1",
        }:
            name = path.name
        else:
            raise ValueError(f"unexpected reclaimed QuePaxa epoch member: {path.name}")
        if name in names or (
            name
            in {
                "genesis",
                "quepaxa-replica.lock",
                "quepaxa-applied.lock",
                "quepaxa-serving.v1",
            }
            and info.st_size
        ):
            raise ValueError("invalid reclaimed QuePaxa enrollment")
        names.add(name)
    if not {"genesis", "quepaxa-serving.v1"} <= names:
        raise ValueError("missing reclaimed QuePaxa enrollment")


def _check_quepaxa_group(directory, roots, observed, reclaimed):
    """Successor control spools learner images beside the genesis replica."""
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("invalid QuePaxa restart group directory")
    # Include the listing generation even when the group has no spool yet.
    # Ordinary voter writes below the WAL do not change this directory.
    observed.add((directory, file_generation(info)))
    for item in _members(directory, observed):
        if transfer_member(item.name):
            raise ValueError("unlisted QuePaxa restart transfer")
        # An incoming epoch can contain a snapshot before it has a WAL.
        if replica_wal_path(item / "wal") and item not in roots:
            if item not in reclaimed:
                raise ValueError("unlisted QuePaxa restart epoch")
            _reclaimed_epoch(item, observed)


def _check_table_group(group, files, observed):
    """Check enrollment boundaries without walking index pages or WAL segments."""
    pending = [group]
    checked_sources = False
    while pending:
        directory = pending.pop()
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("invalid restart table directory")
        observed.add((directory, file_generation(info)))
        for path in _members(directory, observed):
            name = path.name
            if (
                directory == group
                and not name.startswith("table-db")
                and name != "table-directory-key.enrolled"
            ):
                continue
            if name == "directory.key":
                if path not in files:
                    raise ValueError("unlisted restart table envelope")
                continue
            if required := enrollment_envelopes(path):
                marker = path.lstat()
                if not stat.S_ISREG(marker.st_mode) or any(
                    key not in files for key in required
                ):
                    raise ValueError("unlisted restart table enrollment")
                observed.add((path, file_generation(marker)))
                continue
            if (
                directory == group
                and name.startswith("table-db.frozen-import-")
                and name.endswith(".generation-images")
            ):
                pending.append(path)
                continue
            if not (
                directory == group
                or directory.name.endswith(".generation-images")
                or name.startswith(("frozen-archive-", "change_journal"))
            ):
                continue
            # Frozen readers lock an empty sibling file for the lifetime of
            # a cut. It is neither a store nor evidence of an enrolled key.
            if name.endswith(".lease"):
                _, role = replica_table_path(path.with_suffix(""))
                info = path.lstat()
                if (
                    not role
                    or not role["frozen"]
                    or role["journal"]
                    or not stat.S_ISREG(info.st_mode)
                    or info.st_size
                ):
                    raise ValueError("invalid frozen restart lease")
                observed.add((path, file_generation(info)))
                continue
            # Generation exchange leaves locks and an empty cleanup
            # directory behind. A pending cleanup can still retire a cut.
            prefix, sep, suffix = name.rpartition(".antfly-generation")
            decoder = directory == group and re.fullmatch(
                r"table-db\.restore-source-[0-9a-f]{64}(?:\.materializing)?",
                prefix if sep else name,
            )
            if decoder and not sep:
                if not checked_sources:
                    _, pins = table_sibling_snapshot(group / "table-db")
                    for member in pins:
                        if (
                            member.name in ("source.spool.key", "directory.key")
                            and member not in files
                        ):
                            raise ValueError("unlisted restart decoder or spool")
                    observed.update(pins.items())
                    checked_sources = True
                continue
            if (
                sep
                and prefix
                and (decoder or replica_table_path(directory / prefix)[1])
            ):
                info = path.lstat()
                if suffix in (".lock", "-prepare.lock") and stat.S_ISREG(info.st_mode):
                    continue
                if suffix == "-cleanup-v1" and stat.S_ISDIR(info.st_mode):
                    observed.add((path, file_generation(info)))
                    if not any(_members(path, observed)):
                        continue
                raise ValueError("unresolved restart table generation control")
            _, role = replica_table_path(path)
            if not role:
                raise ValueError("unexpected restart table layout")
            if role["journal"]:
                # Active journal files churn. Only the independent key is
                # relevant here, and the file loop pins it through observation.
                if path / "directory.key" not in files or not stat.S_ISDIR(
                    path.lstat().st_mode
                ):
                    raise ValueError("unlisted restart table journal")
            else:
                if name != "table-db" and path / "directory.key" not in files:
                    raise ValueError("unlisted restart table generation")
                for marker in frozen_enrollment_markers(path):
                    if path_absent(marker):
                        raise ValueError("missing frozen restart enrollment")
                pending.append(path)


class RestartFiles:
    """Resolve refs only through the operator's pinned local inventories.

    Reuse hashes of unchanged generations across restart boundaries. A changed
    selector, package or envelope requires fresh evidence, even on a peer.
    """

    def __init__(self, directory, scopes, *, verified_report=None):
        self.verified_report = verified_report
        self.scopes = {}
        self.loaded = {}
        self.packages = {}
        self.frozen_controls = {}
        self.index_controls = {}
        self.cache = {}
        for entry in scopes:
            if entry["audit"] != "retained-backup-keys":
                continue
            scope = entry["id"]
            if scope in self.scopes:
                raise ValueError("duplicate restart inventory")
            self.scopes[scope] = entry

        self.directory = Path(directory)

    def _report(self, entry):
        # The fleet verifier already checked the report digest and holds its
        # original generations. Standalone restart probes read the same pin.
        if not entry.get("report") or not entry.get("report_sha256"):
            raise ValueError("missing QuePaxa restart report pin")
        if self.verified_report is not None:
            return self.verified_report(entry)
        pins = pin_file(self.directory / entry["report"])
        data = read_bytes(pins)
        if hashlib.sha256(data).hexdigest() != entry["report_sha256"]:
            raise ValueError("QuePaxa restart report differs from plan")
        return json.loads(data, object_pairs_hook=unique_fields), pins

    def _frozen_wal(self, scope, directory, key, expect, observed):
        """Recheck frozen controls without treating live WAL progress as drift."""
        if scope not in self.frozen_controls:
            base, copies, _ = self._scope(scope)
            controls = {}
            for item in copies.values():
                if (
                    item["format"] != "directory_manifest_artifact"
                    or item["kind"] not in WAL_RECEIPTS
                    or "lsm_scope" in item
                ):
                    continue
                path = base / item["path"]
                if path in controls:
                    raise ValueError("duplicate restart WAL control")
                controls[path] = item
            self.frozen_controls[scope] = controls
        controls = self.frozen_controls[scope]
        mode = controls.get(directory / "wal.protection", {}).get("kind")
        for path, item in store_control_members(directory, mode, key, controls):
            expect(path, item["sha256"])
        wal = directory / "wal"
        if mode == "unlogged_protection":
            expect(directory / "wal.log", None)
        try:
            info = wal.lstat()
        except FileNotFoundError:
            if mode != "unlogged_protection":
                raise ValueError("missing frozen restart WAL") from None
            observed.add((wal, None))
            return
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("invalid frozen restart WAL directory")
        observed.add((wal, file_generation(info)))
        if mode == "unlogged_protection":
            if any(_members(wal, observed)):
                raise ValueError("unexpected restart WAL in unlogged store")
            return
        for name in WAL_CONTROLS:
            if wal / name not in controls:
                expect(wal / name, None)

    def _scope(self, scope):
        if scope not in self.loaded:
            entry = self.scopes.get(scope)
            if not entry or not entry.get("inventory"):
                raise ValueError("missing restart inventory")
            path = self.directory / entry["inventory"]
            observations = pin_file(path)
            raw = read_bytes(observations)
            if hashlib.sha256(raw).hexdigest() != entry["inventory_sha256"]:
                raise ValueError("restart inventory differs from plan")
            copies = {item["ref"]: item for item in inventory(raw)}
            sealed = {
                ref: row
                for ref, row in copies.items()
                if "snapshot_index" in row.get("quepaxa_history", {})
            }
            packages = {}
            if sealed:
                # Only the native replay receipt carries the digest. Load
                # once per scope and retain both file generations together.
                report, pins = self._report(entry)
                observations += pins
                for row in report["copies"]:
                    ref = row["ref"]
                    if ref not in sealed:
                        continue
                    if (
                        ref in packages
                        or row.get("expected_sha256") != sealed[ref]["sha256"]
                    ):
                        raise ValueError("mismatched QuePaxa archive receipt")
                    match_history_pin(sealed[ref], row)
                    packages[ref] = quepaxa_package_digest(row)
                if packages.keys() != sealed.keys():
                    raise ValueError("missing QuePaxa archive receipt")
            self.packages[scope] = packages
            self.loaded[scope] = path.parent, copies, observations
        return self.loaded[scope]

    def data_checkpoints(
        self,
        cluster,
        key_index,
        members,
        *,
        offline=None,
        sources=None,
        cursor_sources=None,
    ):
        """Sample only the approved QuePaxa WAL generations on available voters."""
        if offline is not None and not any(
            use["cluster"] == cluster and use["voter"] == offline
            for uses in key_index.values()
            for use in uses
        ):
            raise ValueError("unknown offline QuePaxa voter")
        expected = {
            (node, group)
            for group, nodes in members.items()
            for node in nodes
            if node != offline
        }
        checkpoints = []
        observed = set()
        for uses in key_index.values():
            for use in uses:
                if use["cluster"] != cluster or "quepaxa_data_owner" not in use:
                    continue
                owner = use["quepaxa_data_owner"]
                _, app, group, _, node, _ = parse_consensus_owner(owner)
                voter = str(node)
                if voter != use["voter"] or use.get("retained"):
                    raise ValueError("wrong QuePaxa checkpoint voter")
                name = str(group)
                if voter == offline or voter not in members.get(name, {}):
                    continue
                if (voter, name) not in expected:
                    raise ValueError("duplicate QuePaxa checkpoint voter")
                expected.remove((voter, name))
                base, copies, pins = self._scope(use["scope_id"])
                observed.update(pins)
                item = copies[use["ref"]]
                directory = (base / item["path"]).parent
                if (
                    item["owner"] != owner
                    or item["sha256"] != use["envelope_sha256"]
                    or directory.name != "wal"
                ):
                    raise ValueError("QuePaxa checkpoint owner differs from audit")
                selected = directory.parent
                generation = item.get("quepaxa_generation")
                if generation and generation["id"] is not None:
                    selector = selected.parent / SELECTOR_NAME
                    pins = pin_file(selector)
                    if len(pins) != 1:
                        raise ValueError("expected physical QuePaxa selector")
                    raw = read_bytes(pins, limit=132)
                    observed.update(pins)
                    if (
                        len(raw) != 132
                        or hashlib.sha256(raw).hexdigest()
                        != generation["selector_sha256"]
                        or raw[4:20].hex() != generation["id"]
                        or selected.name != "quepaxa-wal-" + generation["id"]
                        or raw[:4] not in (b"QWG1", b"QWG2", b"QWG3")
                    ):
                        raise ValueError("changed QuePaxa checkpoint selector")
                    if raw[:4] == b"QWG1":
                        selected = selected.parent
                else:
                    observed.add((selected / SELECTOR_NAME, None))
                path = selected / "quepaxa-applied.v1"
                checkpoints.append((path, voter, name, group, app, generation))
        if expected:
            raise ValueError("incomplete QuePaxa checkpoint inventory")
        # Resolve the full roster and read all inventory reports before
        # pinning any live cursor. A follower can publish many checkpoints
        # during a single retained-copy audit. Keep that work outside the
        # interval in which every cursor must stay unchanged.
        reports = {}
        cursors = set()
        for path, voter, name, group, app, generation in checkpoints:
            cursor_pins = pin_file(path)
            if len(cursor_pins) != 1:
                raise ValueError("expected physical QuePaxa checkpoint")
            cursors.update(cursor_pins)
            cursor = read_bytes(cursor_pins, limit=132)
            if applied_checkpoint(cursor, group)[0] != app:
                raise ValueError("wrong QuePaxa checkpoint application")
            if generation:
                require_install_claim(
                    cursor,
                    generation["snapshot_index"],
                    generation.get("install_tag"),
                )
            reports.setdefault(voter, {})[name] = cursor.hex()
        if not current_generations(observed):
            raise ValueError("changed QuePaxa checkpoint inventory")
        if not current_generations(cursors):
            raise ValueError("QuePaxa application checkpoint changed during sampling")
        if cursor_sources is None:
            observed.update(cursors)
        else:
            cursor_sources.extend(cursors)
        if sources is not None:
            sources.extend(observed)
        return reports

    def check(self, cluster, voters, key_index):
        """Check all peers before acting on a single cluster's next step."""
        return self.check_fleet({cluster: voters}, key_index)

    def check_fleet(self, roster, key_index):
        """Walk a freshly verified index once across all requested clusters."""
        files = {}
        table_groups = set()
        raft_directories = set()
        quepaxa_directories = set()
        quepaxa_groups = set()
        quepaxa_roots = {}
        catalogs = set()
        catalog_wals = set()
        catalog_images = set()
        reclaimed = set()
        histories = {}
        observed = set()
        covered = set()

        def expect(path, digest):
            if files.setdefault(path, digest) != digest:
                raise ValueError("conflicting restart file digests")

        for uses in key_index.values():
            for use in uses:
                if use["cluster"] not in roster:
                    continue
                base, copies, pins = self._scope(use["scope_id"])
                observed.update(pins)
                item = copies.get(use["ref"])
                if (
                    not item
                    or item["format"] != "directory_key"
                    or item["sha256"] != use["envelope_sha256"]
                ):
                    raise ValueError("restart envelope differs from audit")
                path = base / item["path"]
                expect(path, item["sha256"])
                directory = path.parent
                if "decoder_pins" in use or "restore_scope" in use:
                    if directory.name != "table-db":
                        raise ValueError("invalid restore source primary")
                    for scope, digest in use.get("decoder_pins", {}).items():
                        if not re.fullmatch("[0-9a-f]{64}", scope):
                            raise ValueError("invalid decoder scope")
                        expect(
                            directory.with_name(f"table-db.restore-source-{scope}")
                            / "directory.key",
                            digest,
                        )
                    if "restore_scope" in use:
                        _, key = restore_spool_paths(directory, use["restore_scope"])
                        expect(key, use["spool_sha256"])
                if wal := replica_wal_path(directory):
                    table_groups.add(
                        directory.parents[2 if wal["raft"] or wal["generation"] else 1]
                    )
                else:
                    _, table = replica_table_path(directory)
                    if table:
                        group, retained = physical_table_role(directory, table)
                        table_groups.add(group)
                        primary = directory.parent if table["journal"] else directory
                        if retained and not table["journal"]:
                            scope = use["scope_id"]
                            if scope not in self.index_controls:
                                self.index_controls[scope] = index_restart_controls(
                                    base, copies.values()
                                )
                            controls = self.index_controls[scope].get(path, {})
                            for control, digest in frozen_index_controls(
                                base, item, controls, observed
                            ).items():
                                expect(control, digest)
                        if retained and mutable_table_primary(primary):
                            self._frozen_wal(
                                use["scope_id"], directory, item, expect, observed
                            )
                if not use.get("retained") and not nested_voter_use(use):
                    covered.add((use["cluster"], use["voter"]))
                if path.parts[-3:] == (
                    "raft-log",
                    "state-wal",
                    "directory.key",
                ) and (
                    validate_wal_owner(item["owner"])
                    or raft_catalog_location(directory, item["owner"]) is not None
                ):
                    raft_directories.add(path.parents[2] / "snapshots")
                if "raft_snapshot_rotation" in use:
                    pin = use["raft_snapshot_rotation"]
                    root = path.parents[2]
                    info = root.lstat()
                    if (
                        path.parts[-3:] != ("raft-log", "state-wal", "directory.key")
                        or not stat.S_ISDIR(info.st_mode)
                        or root.resolve(strict=True) != root
                        or (info.st_dev, info.st_ino) != (pin["device"], pin["inode"])
                    ):
                        raise ValueError("restart voter differs from snapshot rotation")
                    observed.add((root, file_generation(info)))
                if "snapshot_ref" in use:
                    image = copies.get(use["snapshot_ref"])
                    if (
                        not image
                        or image["format"] != "raft_snapshot"
                        or image["owner"] != item["owner"]
                        or image["sha256"] != use["package_sha256"]
                    ):
                        raise ValueError("restart snapshot differs from audit")
                    expect(base / image["path"], image["sha256"])
                if pin := item.get("quepaxa_generation"):
                    selected = path.parents[1]
                    root = selected if pin["id"] is None else selected.parent
                    quepaxa_directories.update((root, selected))
                    expect(root / SELECTOR_NAME, pin["selector_sha256"])
                    expect(selected / SNAPSHOT_NAME, item["quepaxa_package_sha256"])
                elif (
                    item["owner"].startswith("quepaxa-wal/")
                    and path.parent.name == "wal"
                ):
                    # A newly installed selector can redirect an unchanged WAL.
                    root = path.parents[1]
                    selected = root
                    quepaxa_directories.add(root)
                else:
                    continue
                if catalog_wal_owner(item["owner"]):
                    _check_catalog_use(item, use)
                    catalogs.add(root)
                    enrollment = item.get("quepaxa_voter_generation")
                    if pin:
                        enrollment = pin["voter_generation"]
                        identity = (
                            use["scope_id"],
                            use["ref"],
                            use["cluster"],
                            use["voter"],
                            use["store_id"],
                            use.get("retained", False),
                        )
                        claims = (
                            catalog_images if nested_voter_use(use) else catalog_wals
                        )
                        if identity in claims:
                            raise ValueError("duplicate QuePaxa catalog restart claim")
                        claims.add(identity)
                    # The peer key changes with the voter generation, even
                    # when the WAL, projection and snapshot are unchanged.
                    for pending in REBUILD_PENDING:
                        expect(selected / pending, None)
                    expect(root / "quepaxa-generation.pending", None)
                    expect(
                        root / "quepaxa-generation.v1",
                        hashlib.sha256(enrollment.encode("ascii")).hexdigest()
                        if enrollment is not None
                        else None,
                    )
                if replica_wal_path(path.parent):
                    quepaxa_groups.add(root.parent)
                    scope = use["scope_id"]
                    if scope not in histories:
                        histories[scope] = _archive_index(base, copies)
                    prior = _sealed_predecessor(
                        root,
                        item["owner"],
                        histories[scope],
                        expect,
                        self.packages[scope],
                        observed,
                    )
                    if prior is not None:
                        reclaimed.add(prior)
                if quepaxa_roots.setdefault(root, selected) != selected:
                    raise ValueError("conflicting QuePaxa restart generations")

        expected_voters = {
            (cluster, voter) for cluster, voters in roster.items() for voter in voters
        }
        if not covered or covered != expected_voters:
            raise ValueError("incomplete live restart inventory")
        if catalog_wals != catalog_images:
            raise ValueError("missing QuePaxa catalog restart dependency")

        for group in table_groups:
            _check_table_group(group, files, observed)

        for directory in raft_directories:
            _check_raft_directory(directory, files, observed)

        for directory in quepaxa_groups:
            _check_quepaxa_group(directory, quepaxa_roots, observed, reclaimed)

        # A staged compaction can acquire its own snapshot and key before
        # publishing the selector. Never use the directory order to pick a WAL.
        for root, selected in quepaxa_roots.items():
            expected = "wal" if selected == root else selected.name
            listing = ReservedDirectories(
                r"wal|quepaxa-wal-[\s\S]*"
                if root in catalogs
                else r"wal|quepaxa-wal-[0-9a-f]{32}",
                frozenset([expected]),
            )
            if not listing.matches(root):
                raise ValueError("unlisted or missing QuePaxa restart generation")
            observed.add((root, listing))

        # Check reserved names without observing changing journal segments.
        # Partial images can carry their own recoverable transfer keys.
        for directory in quepaxa_directories:
            for name in (*TRANSFER_NAMES, SELECTOR_NAME, SELECTOR_NAME + ".partial"):
                files.setdefault(directory / name, None)

        active = set()
        for path, expected in files.items():
            if expected is None:
                if not path_absent(path):
                    if path.name == "wal.log" or path.name in WAL_CONTROLS:
                        raise ValueError("unexpected restart WAL control")
                    raise ValueError("unexpected restart selector or snapshot")
                observed.add((path, None))
                continue
            generation = file_generation(path.lstat())
            if path.name == "quepaxa-generation.v1" and generation[2] != 32:
                raise ValueError("invalid QuePaxa restart enrollment size")
            _, actual = pin_inventory_file(path, generation, self.cache)
            if actual != expected:
                raise ValueError("restart file differs from audit")
            active.add(generation)
            observed.add((path, generation))
        if not current_generations(observed):
            raise ValueError("restart inputs changed during verification")
        self.cache = {key: (b"", self.cache[key][1]) for key in active}
        return observed
