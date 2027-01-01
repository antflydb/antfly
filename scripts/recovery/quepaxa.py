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

# SPDX-License-Identifier: Apache-2.0
"""Active QuePaxa data directory identities shared by recovery and rotation."""

from dataclasses import dataclass
import hashlib
from pathlib import Path
import re

from .replica_directories import (
    CATALOG_JOBS,
    mount_digest,
    Directory,
    group_projection,
    root_directories,
    table_directories,
)


def _positive(value, bits):
    return type(value) is int and 0 < value < 1 << bits


@dataclass(frozen=True)
class Shard:
    group: int
    application: int
    epoch: int = 1

    def __post_init__(self):
        if not (
            _positive(self.group, 63)
            and _positive(self.application, 64)
            and _positive(self.epoch, 64)
        ):
            raise ValueError("invalid QuePaxa group, application or epoch")

    @staticmethod
    def wal_path(group, node, epoch):
        if not (_positive(group, 63) and _positive(node, 64) and _positive(epoch, 64)):
            raise ValueError("invalid QuePaxa WAL location")
        suffix = "" if epoch == 1 else f"-quepaxa-epoch-{epoch}"
        return f"group-{group}/node-{node}{suffix}/wal"

    def wal_owner(self, node, incarnation_hex):
        _validate_voter(node, incarnation_hex)
        return (
            f"quepaxa-wal/{incarnation_hex}/{self.application}/"
            f"{self.group}/{self.epoch}/{node}"
        )

    def history_owner(self, node, incarnation_hex):
        _validate_voter(node, incarnation_hex)
        return (
            f"quepaxa-history-archive/{incarnation_hex}/{self.application}/"
            f"{self.group}/{self.epoch}/{node}"
        )


def applied_checkpoint(raw, group, *, allow_restored=True):
    """Read placement and progress from a running voter's settled checkpoint.

    Check the same BLAKE3 checksum as the engine. Only a cold reopen can
    also authenticate the recorded prefix against the selected log.
    """
    # Legacy, compact and archived result journals share the cursor layout.
    # Neither QPR1 nor QPR2 is settled, even when its snapshot claim is valid.
    restored = raw[:4] in (b"QPC3", b"QPC5", b"QPC7") and len(raw) == 132
    applied = raw[:4] in (b"QPC2", b"QPC4", b"QPC6") and len(raw) == 92
    if not applied and not (allow_restored and restored):
        raise ValueError("expected a settled QuePaxa checkpoint")
    try:
        from blake3 import blake3
    except ImportError as exc:
        raise ValueError("QuePaxa checkpoint verification requires blake3") from exc
    if blake3(raw[:-32]).digest() != raw[-32:]:
        raise ValueError("wrong QuePaxa checkpoint checksum")
    if int.from_bytes(raw[4:12], "little") != group:
        raise ValueError("wrong QuePaxa checkpoint group")
    shard = Shard(group, int.from_bytes(raw[12:20], "little"))
    index = int.from_bytes(raw[20:28], "little")
    if restored and not 0 < int.from_bytes(raw[60:68], "big") <= index:
        raise ValueError("invalid QuePaxa snapshot boundary")
    return shard.application, index


def require_generation_selector(pin):
    """Reproduce voter_wal.Generation's fixed selector from validated anchors.

    Offline retirement has only its digest. Check the two coordinates and
    installation mode together so a missing claim cannot become a copied WAL.
    """
    try:
        from blake3 import blake3
    except ImportError as exc:
        raise ValueError("QuePaxa selector verification requires blake3") from exc
    anchors = bytes.fromhex(pin["id"])
    for name in ("cut", "snapshot"):
        anchors += pin[name + "_index"].to_bytes(8, "little")
        anchors += bytes.fromhex(pin[name + "_hash"])
    for magic in (b"QWG3", b"QWG1", b"QWG2"):
        body = magic + anchors
        if (
            hashlib.sha256(body + blake3(body).digest()).hexdigest()
            != pin["selector_sha256"]
        ):
            continue
        catalog = "catalog_owner" in pin
        install = pin["catalog_install"] if catalog else "install_tag" in pin
        if (
            (catalog and magic == b"QWG3")
            or (magic == b"QWG2") != install
            or (install and pin["cut_index"] != pin["snapshot_index"])
        ):
            raise ValueError("wrong QuePaxa installation tag coverage")
        return
    raise ValueError("QuePaxa selector digest differs from generation anchors")


def require_install_claim(cursor, index, tag):
    """A QWG2 restore must name the exact package reopened by the engine."""
    if tag is not None and (
        len(cursor) != 132
        or int.from_bytes(cursor[60:68], "big") != index
        or cursor[68:100].hex() != tag
    ):
        raise ValueError("wrong QuePaxa installed snapshot claim")


class CheckpointPrefixes:
    """Compare observed log prefixes within one catalog incarnation."""

    def __init__(self):
        self._prefixes = {}

    def observe(self, shard, index, prefix):
        # Successors carry the original epochs of the inherited log.
        key = (shard.group, shard.application, index)
        if self._prefixes.setdefault(key, prefix) != prefix:
            raise ValueError("conflicting QuePaxa log prefix at the same index")

    def between(self, shards, positions):
        """Keep only witnessed indexes still reachable by a lagging voter."""
        current = {}
        for (_, group), index in positions.items():
            current.setdefault(group, set()).add(index)
        bounds = {
            (shards[name].group, shards[name].application): (name, min(seen), max(seen))
            for name, seen in current.items()
        }
        pending = {}
        for (group, app, index), prefix in self._prefixes.items():
            if boundary := bounds.get((group, app)):
                name, low, high = boundary
                if low < index < high and index not in current[name]:
                    pending.setdefault(name, []).append([index, prefix.hex()])
        for rows in pending.values():
            rows.sort()
        return pending


class DataProgress:
    """Replay settled checkpoints by shard, epoch and voter across one rotation."""

    def __init__(self, shards, *, installations=None, allow_restored=True):
        self.shards = shards
        self.prefixes = CheckpointPrefixes()
        self.positions = {}
        self.floors = {}
        self.roster = {}
        self.installations = installations or {}
        self.allow_restored = allow_restored

    def anchor(self, group, index, prefix):
        self.prefixes.observe(self.shards[group], index, prefix)
        self.floors[group] = max(index, self.floors.get(group, 0))

    def sample(self, reports, members, *, offline=None):
        expected = {}
        for group, nodes in members.items():
            for node in nodes:
                if node != offline:
                    expected.setdefault(node, set()).add(group)
        if not isinstance(reports, dict) or reports.keys() != expected.keys():
            raise ValueError("wrong QuePaxa checkpoint voter roster")
        positions = {}
        for node, groups in expected.items():
            rows = reports[node]
            if not isinstance(rows, dict) or rows.keys() != groups:
                raise ValueError("wrong QuePaxa checkpoint shard roster")
            for group in groups:
                encoded = rows[group]
                if (
                    not isinstance(encoded, str)
                    or len(encoded) not in (184, 264)
                    or not re.fullmatch("[0-9a-f]+", encoded)
                ):
                    raise ValueError("malformed QuePaxa application checkpoint")
                raw = bytes.fromhex(encoded)
                shard = self.shards[group]
                app, index = applied_checkpoint(
                    raw, shard.group, allow_restored=self.allow_restored
                )
                if claim := self.installations.get((node, group)):
                    require_install_claim(raw, *claim)
                if (
                    app != shard.application
                    or not index
                    or index < self.positions.get((node, group), 0)
                    or index < self.floors.get(group, 0)
                ):
                    raise ValueError("wrong QuePaxa checkpoint application or progress")
                self.prefixes.observe(shard, index, raw[28:60])
                positions[node, group] = index
        if offline is None:
            # Only full samples define a membership boundary. A stopped voter
            # is still in the configuration while the outage is in progress.
            for group, nodes in members.items():
                previous = self.roster.get(group)
                if previous and previous != set(nodes):
                    prior = max(self.positions[node, group] for node in previous)
                    if any(positions[node, group] < prior for node in nodes):
                        raise ValueError("QuePaxa handoff missed the prior group cut")
            self.roster = {group: set(nodes) for group, nodes in members.items()}
        self.positions.update(positions)
        return positions

    def resume_mounted(self, reports, members, pending):
        """Recover witnessed prefixes without advancing the slowest voter."""
        positions = self.sample(reports, members)
        if not isinstance(pending, dict) or not pending.keys() <= members.keys():
            raise ValueError("invalid mounted QuePaxa prefix groups")
        for group, rows in pending.items():
            if not isinstance(rows, list):
                raise ValueError("invalid mounted QuePaxa prefixes")
            for row in rows:
                if (
                    not isinstance(row, list)
                    or len(row) != 2
                    or not _positive(row[0], 64)
                    or not isinstance(row[1], str)
                    or not re.fullmatch("[0-9a-f]{64}", row[1])
                ):
                    raise ValueError("invalid mounted QuePaxa prefix")
                self.prefixes.observe(self.shards[group], row[0], bytes.fromhex(row[1]))
        if self.prefixes.between(self.shards, positions) != pending:
            raise ValueError("inconsistent mounted QuePaxa prefix history")

    def restart(self, captures, voter, members, *, require_write=False):
        if not isinstance(captures, dict) or captures.keys() != {
            "before",
            "during",
            "after",
        }:
            raise ValueError("missing QuePaxa data restart checkpoints")
        before = self.sample(captures["before"], members)
        during = self.sample(captures["during"], members, offline=voter)
        after = self.sample(captures["after"], members)
        cuts = self.outage_cuts(
            before, during, voter, members, require_write=require_write
        )
        if cuts is None:
            raise ValueError("QuePaxa survivors missed the pre-restart cut")
        if not self.caught_up(after, voter, cuts):
            raise ValueError("returning QuePaxa voter missed the outage cut")

    @staticmethod
    def outage_cuts(before, during, voter, members, *, require_write=False):
        """Freeze the highest observed survivor position for each affected group."""
        result = {}
        for group, nodes in members.items():
            if voter not in nodes:
                continue
            prior = max(before[node, group] for node in nodes)
            cuts = [during[node, group] for node in nodes if node != voter]
            if not cuts or min(cuts) < prior + int(require_write):
                return None
            result[group] = max(cuts)
        return result

    @staticmethod
    def caught_up(after, voter, cuts):
        return all(after[voter, group] >= index for group, index in cuts.items())


class RestartCheckpointCapture:
    """Collect complete samples while one QuePaxa voter is being restarted.

    Only lag is retryable. Preserve monotonicity and prefix checks across
    attempts, and never move the target once the outage sample is accepted.
    """

    def __init__(self, progress, voter, *, nonvoting=(), require_write=False):
        # Keep the verified WAL anchors, handoff prefixes and mounted observations.
        # Freeze the serving roster and pre-stop cut before sampling survivors.
        self.progress = progress
        self.members = {
            group: frozenset(nodes) for group, nodes in progress.roster.items()
        }
        if voter not in nonvoting and not any(
            voter in nodes for nodes in self.members.values()
        ):
            raise ValueError("expected a QuePaxa restart voter")
        self.require_write = require_write
        self.voter = voter
        self.before = progress.positions.copy()
        self.cuts = None

    def during(self, reports):
        if self.cuts is not None:
            raise ValueError("outage checkpoints already captured")
        positions = self.progress.sample(reports, self.members, offline=self.voter)
        self.cuts = self.progress.outage_cuts(
            self.before,
            positions,
            self.voter,
            self.members,
            require_write=self.require_write,
        )
        return reports if self.cuts is not None else None

    def after(self, reports):
        if self.cuts is None:
            raise ValueError("missing outage checkpoints")
        positions = self.progress.sample(reports, self.members)
        return (
            reports
            if self.progress.caught_up(positions, self.voter, self.cuts)
            else None
        )


def quepaxa_position(key, value):
    """Return a common position for a selected WAL, snapshot or sealed predecessor."""
    if not isinstance(key, tuple) or not key:
        return None
    if key[0] == "quepaxa_predecessor":
        cut = value[2]["cut"]
        return cut["index"], bytes(cut["hash"]).hex()
    if key[0] == "quepaxa_position":
        return key[4], value[1]
    return None


class DataLineage:
    """Register serving placements first, then compare stopped and sealed copies."""

    def __init__(self):
        self.applications = {}
        self.live_epochs = {}
        self.recovery_floors = {}

    def observe_audit(self, key, value):
        """Check all scopes against serving epochs and keep one floor per group."""
        position = quepaxa_position(key, value)
        if position is None:
            return
        catalog, group, epoch = key[1:4]
        application = value[0]
        self.retained(
            catalog,
            int(group),
            int(application),
            int(epoch),
            sealed=key[0] == "quepaxa_predecessor",
        )
        identity = catalog, application, group
        index, prefix = position
        prior = self.recovery_floors.get(identity)
        if prior is None or prior["index"] < index:
            self.recovery_floors[identity] = dict(index=index, prefix=prefix)
        elif prior["index"] == index and prior["prefix"] != prefix:
            raise ValueError("conflicting QuePaxa recovery positions")

    def live(self, catalog, group, application, epoch):
        key = catalog, group
        if (
            self.applications.setdefault(key, application) != application
            or self.live_epochs.setdefault(key, epoch) != epoch
        ):
            raise ValueError("inconsistent live QuePaxa placements")

    def retained(self, catalog, group, application, epoch, *, sealed=False):
        # An outage copy may still share the live epoch. A seal requires a
        # successor. Retired-only groups must agree on the application too.
        key = catalog, group
        current = self.live_epochs.get(key)
        if self.applications.setdefault(key, application) != application or (
            current is not None and (epoch > current or (sealed and epoch == current))
        ):
            raise ValueError("inconsistent retained QuePaxa placement")


def _validate_voter(node, incarnation_hex):
    if not _positive(node, 64) or not re.fullmatch(r"[0-9a-f]{64}", incarnation_hex):
        raise ValueError("invalid QuePaxa voter identity")


CATALOG_GROUP = (1 << 63) | 1
CATALOG_BINDING_FIELDS = frozenset(
    (
        "catalog_owner",
        "catalog_voters",
        "catalog_node",
        "catalog_install",
        "voter_generation",
    )
)
CATALOG_APP = int.from_bytes(b"AFMCATL1", "big")
AGENT_APP = int.from_bytes(b"AFMJOBS4", "big")
CATALOG_STORES = {"wal": "wal", "metadata": "metadata/metadata-apply-store"}


def catalog_snapshot_owner(incarnation):
    """The snapshot is portable within a catalog, independently of the WAL."""
    if not isinstance(incarnation, str) or not re.fullmatch(
        r"[0-9a-f]{64}", incarnation
    ):
        raise ValueError("invalid catalog snapshot incarnation")
    encoded = bytes.fromhex(incarnation)
    if not re.fullmatch(rb"[0-9a-f]{32}", encoded) or not int(encoded, 16):
        raise ValueError("invalid catalog snapshot incarnation")
    return f"quepaxa/catalog/{CATALOG_GROUP:x}/{incarnation}"


def require_catalog_voters(node, voters):
    """The native catalog peer key commits the ordered three- or five-voter group."""
    if (
        not _positive(node, 64)
        or not isinstance(voters, list)
        or len(voters) not in (3, 5)
        or not all(_positive(v, 64) for v in voters)
        or voters != sorted(set(voters))
        or node not in voters
    ):
        raise ValueError("invalid QuePaxa catalog voter roster")


def require_catalog_binding(pin):
    """Check the signer roster separately from the shared snapshot owner."""
    if not CATALOG_BINDING_FIELDS <= pin.keys():
        raise ValueError("missing QuePaxa catalog recovery binding")
    owner = pin["catalog_owner"]
    node = pin["catalog_node"]
    require_catalog_voters(node, pin["catalog_voters"])
    generation = pin["voter_generation"]
    if (
        pin["group"] != CATALOG_GROUP
        or not isinstance(owner, str)
        or owner != catalog_snapshot_owner(owner.rsplit("/", 1)[-1])
        or type(pin["catalog_install"]) is not bool
        or (
            generation is not None
            and (
                not isinstance(generation, str)
                or not re.fullmatch(r"[0-9a-f]{32}", generation)
                or not int(generation, 16)
            )
        )
    ):
        raise ValueError("invalid QuePaxa catalog recovery binding")


def catalog_wal_root(directory):
    """Return the catalog root for either the initial or selected journal."""
    parent = directory.parent
    if parent.name.startswith("quepaxa-wal-"):
        if not re.fullmatch(r"quepaxa-wal-[0-9a-f]{32}", parent.name):
            raise ValueError("invalid QuePaxa catalog journal generation")
        return parent.parent
    return parent


def metadata_role(owner):
    """Classify a catalog or agent owner independently of a retained disk's location."""
    parts = owner.split("/") if isinstance(owner, str) else []
    if len(parts) != 6 or (
        parts[3] != str(CATALOG_GROUP) and parts[2] != str(AGENT_APP)
    ):
        return None
    if parts[0] in ("quepaxa-wal", "quepaxa-metadata"):
        return parts[0].removeprefix("quepaxa-")
    return None


def catalog_wal_owner(owner):
    """Identify the catalog WAL without depending on the physical mount name."""
    return (
        metadata_role(owner) == "wal"
        and parse_consensus_owner(owner)[2] == CATALOG_GROUP
    )


def initial_catalog_root(path, item):
    """Match an unselected catalog WAL after resolving its inventory path."""
    if (
        item.get("format") == "directory_key"
        and "quepaxa_generation" not in item
        and path.parts[-2:] == ("wal", "directory.key")
        and catalog_wal_owner(item.get("owner"))
    ):
        return path.parents[1]
    return None


def catalog_directory(directory, owner, directories):
    """Recognize a native catalog or agent path after validating the consensus owner."""
    role = metadata_role(owner)
    if role is None:
        # The projection has a dedicated layout. A bare WAL name alone
        # is ambiguous, so also check for its projection across scopes.
        projection = CATALOG_STORES["metadata"]
        if directory.parts[-2:] == Path(projection).parts or (
            directory.name == CATALOG_STORES["wal"]
            and catalog_wal_root(directory).absolute() / projection in directories
        ):
            raise ValueError("expected QuePaxa catalog or agent owner")
        return None
    for expected, path in CATALOG_STORES.items():
        suffix = Path(path).parts
        if directory.parts[-len(suffix) :] != suffix:
            continue
        if role != expected:
            raise ValueError("QuePaxa catalog owner differs from physical role")
        if role == "wal":
            root = catalog_wal_root(directory)
            if (
                root != directory.parent
                and parse_consensus_owner(owner)[2] != CATALOG_GROUP
            ):
                raise ValueError("QuePaxa agent cannot own a catalog checkpoint")
            return root.absolute(), role
        return directory.parents[len(suffix) - 1].absolute(), role
    raise ValueError("unrecognized live QuePaxa catalog directory")


def parse_consensus_owner(owner):
    parts = owner.split("/")
    # Match replica_protection.QuePaxa.encode, including arbitrary
    # agent groups and the opaque ordered log with application zero.
    if (
        len(parts) != 6
        or parts[0] not in ("quepaxa-wal", "quepaxa-metadata")
        or not re.fullmatch(r"[0-9a-f]{64}", parts[1])
        or not all(
            re.fullmatch(r"0|[1-9][0-9]{0,19}", part) and int(part) < 2**64
            for part in parts[2:]
        )
    ):
        raise ValueError("invalid QuePaxa directory owner")
    incarnation = parts[1]
    application, group, epoch, node = map(int, parts[2:])
    if not group or not epoch or not node:
        raise ValueError("invalid QuePaxa consensus identity")
    role = parts[0].removeprefix("quepaxa-")
    if group == CATALOG_GROUP and application != CATALOG_APP:
        raise ValueError("invalid QuePaxa catalog application")
    if metadata_role(owner) is not None and epoch != 1:
        raise ValueError("QuePaxa catalog and agent stores require epoch one")
    return incarnation, application, group, epoch, node, role


def catalog_targets(node, incarnation, *, agent_group=None):
    """Derive epoch-one owners for one catalog or independently enrolled agent."""
    _validate_voter(node, incarnation)
    application, group = CATALOG_APP, CATALOG_GROUP
    if agent_group is not None:
        if not _positive(agent_group, 64) or agent_group == CATALOG_GROUP:
            raise ValueError("invalid QuePaxa agent group")
        application, group = AGENT_APP, agent_group
    suffix = f"{incarnation}/{application}/{group}/1/{node}"
    return [
        Directory(role, path, f"quepaxa-{role}/{suffix}")
        for role, path in CATALOG_STORES.items()
    ]


def metadata_mount_digest(root, generations):
    """Identify catalog stores and any issuer directory across cold restart."""
    # Import here because journals also use the consensus owner parser.
    from .quepaxa_journals import SELECTOR_NAME, resolve_catalog_generation

    directories = list(CATALOG_STORES.values())
    if root / SELECTOR_NAME in generations:
        selected = resolve_catalog_generation(root, generations)
        directories = [
            CATALOG_STORES["metadata"],
            str(selected.wal.parent.relative_to(root)),
            str(selected.wal.relative_to(root)),
        ]
    if root / CATALOG_JOBS in generations:
        directories.append(CATALOG_JOBS)
    return mount_digest(
        root,
        generations,
        directories,
        b"antfly/quepaxa/metadata-mount/v1\x00",
    )


def consensus_mount_digest(root, generations, directories):
    return mount_digest(
        root, generations, directories, b"antfly/quepaxa/consensus-mount/v1\x00"
    )


def data_store_count(shards):
    return 2 + 4 * shards


def data_directories(node, incarnation_hex, root, shards):
    """Bind local owners to the root and WALs to the active consensus epoch.

    Incarnations are hex-encoded catalog bytes. The root is the 16-byte
    local identity in lowercase hex. A predecessor archive is a separate
    retained dependency, never another active epoch of the same shard.
    """
    _validate_voter(node, incarnation_hex)
    targets = root_directories(root)
    groups = set()
    for shard in shards:
        group = shard.group
        if group in groups:
            raise ValueError("duplicate active QuePaxa group")
        groups.add(group)
        wal = Shard.wal_path(group, node, shard.epoch)
        owner = shard.wal_owner(node, incarnation_hex)
        targets.extend(
            [
                Directory("wal", wal, owner),
                group_projection(root, group),
                *table_directories("quepaxa", root, group),
            ]
        )
    if not groups or len(targets) != data_store_count(len(groups)):
        raise ValueError("incomplete QuePaxa directory inventory")
    return targets


def require_ready_cut(ready):
    if (
        not isinstance(ready, dict)
        or ready.keys() != {"group", "predecessor_epoch", "plan_digest", "cut"}
        or not isinstance(ready["cut"], dict)
        or ready["cut"].keys() != {"index", "hash"}
    ):
        raise ValueError("invalid QuePaxa ready cut")
    for value in (
        ready["group"],
        ready["predecessor_epoch"],
        ready["cut"]["index"],
    ):
        if type(value) is not int or not 0 < value < 2**64:
            raise ValueError("invalid QuePaxa history identity")
    if ready["group"] >= 2**63 or ready["predecessor_epoch"] == 2**64 - 1:
        raise ValueError("invalid QuePaxa successor identity")
    for digest in (ready["plan_digest"], ready["cut"]["hash"]):
        if (
            not isinstance(digest, list)
            or len(digest) != 32
            or any(type(v) is not int or not 0 <= v <= 255 for v in digest)
            or not any(digest)
        ):
            raise ValueError("invalid QuePaxa history digest")


def _root_identity(identities, member, public):
    root = member["root_incarnation"]
    identity = (member["node_id"], member["store_id"], root, public)
    for key in (root, public):
        if identities.setdefault(key, identity) != identity:
            raise ValueError("inconsistent QuePaxa physical identity")
    return identity


def successor_digest(plan):
    """Reproduce Plan.digest from metadata/quepaxa_successor_plan.zig for catalog reads."""
    digest = hashlib.sha256(b"antfly-quepaxa-data-successor-plan-v1")

    def integer(value, size=8):
        if not _positive(value, size * 8):
            raise ValueError("invalid QuePaxa plan integer")
        digest.update(value.to_bytes(size, "big"))

    def octets(value, size=32):
        if isinstance(value, str):
            value = list(value.encode())
        if (
            not isinstance(value, list)
            or len(value) != size
            or any(type(b) is not int or not 0 <= b <= 255 for b in value)
            or not any(value)
        ):
            raise ValueError("invalid QuePaxa plan bytes")
        raw = bytes(value)
        digest.update(raw)
        return raw

    scalar_fields = (
        "metadata_group",
        "table_id",
        "group",
        "application",
        "predecessor_epoch",
    )
    if (
        plan.keys()
        - set(scalar_fields)
        - {
            "metadata_incarnation",
            "predecessor",
            "successor",
            "fk_reservation",
            "restore_origin",
            "split_reservation",
        }
    ):
        raise ValueError("unknown QuePaxa plan field")
    octets(plan["metadata_incarnation"])
    for key in scalar_fields:
        integer(plan[key])
    identities = {}
    for role in ("predecessor", "successor"):
        members = plan[role]
        integer(len(members), 1)
        stores = set()
        for member in members:
            if not isinstance(member, dict) or member.keys() != {
                "node_id",
                "store_id",
                "root_incarnation",
                "root_public_key",
            }:
                raise ValueError("invalid QuePaxa plan member")
            integer(member["node_id"])
            integer(member["store_id"])
            integer(member["root_incarnation"], 16)
            public = octets(member["root_public_key"])
            store = member["store_id"]
            if store in stores:
                raise ValueError("duplicate QuePaxa store")
            stores.add(store)
            _root_identity(identities, member, public)
    proposal = plan.get("fk_reservation")
    restore = plan.get("restore_origin")
    split = plan.get("split_reservation")
    if sum(x is not None for x in (proposal, restore, split)) > 1:
        raise ValueError("conflicting QuePaxa placement reservations")
    if proposal is not None:
        if (
            not isinstance(proposal, dict)
            or proposal.keys()
            != {"plan_id", "plan_digest", "child_table_id", "range_id"}
            or type(proposal["child_table_id"]) is not int
            or proposal["child_table_id"] != plan["table_id"]
        ):
            raise ValueError("inconsistent QuePaxa placement reservation")
        digest.update(b"initial-foreign-key-v1")
        octets(proposal["plan_id"], 16)
        octets(proposal["plan_digest"])
        integer(proposal["range_id"])
    if restore is not None:
        if not isinstance(restore, dict) or restore.keys() != {
            "reservation",
            "scope_digest",
            "target",
        }:
            raise ValueError("invalid QuePaxa restore origin")
        proof = restore["reservation"]
        target = restore["target"]
        if (
            not isinstance(proof, dict)
            or proof.keys() != {"plan_id", "plan_digest"}
            or not isinstance(target, dict)
            or target.keys() != {"table_id", "shard_id", "range_id"}
            or type(target["table_id"]) is not int
            or type(target["shard_id"]) is not int
            or target["table_id"] != plan["table_id"]
            or target["shard_id"] != plan["group"]
        ):
            raise ValueError("invalid QuePaxa restore target")
        digest.update(b"published-restore-v1")
        octets(proof["plan_id"], 16)
        octets(proof["plan_digest"])
        octets(restore["scope_digest"])
        integer(target["range_id"])
    if split is not None:
        if (
            not isinstance(split, dict)
            or split.keys() != {"transition_id", "attempt_epoch", "source_group_id"}
            or not _positive(split["source_group_id"], 63)
            or split["source_group_id"] == plan["group"]
        ):
            raise ValueError("invalid QuePaxa split reservation")
        digest.update(b"published-split-v1")
        integer(split["transition_id"])
        integer(split["attempt_epoch"])
        integer(split["source_group_id"])
    return digest.digest()


def native_ready_cut(receipt):
    # Zig serializes a fixed byte array as a string when it is valid UTF-8.
    if not isinstance(receipt, dict) or not isinstance(receipt.get("cut"), dict):
        raise ValueError("invalid native QuePaxa receipt")
    result = dict(receipt)
    result["cut"] = dict(result["cut"])
    for row, key in ((result, "plan_digest"), (result["cut"], "hash")):
        if isinstance(row.get(key), str):
            row[key] = list(row[key].encode())
    require_ready_cut(result)
    return result


def _approved_plan_digest(plan, *, incarnation, shard, predecessor, successor):
    """Bind a catalog plan to the preflight shard and physical root incarnations."""
    try:
        if (
            not isinstance(plan, dict)
            or not isinstance(shard, Shard)
            or plan["metadata_incarnation"] != incarnation
            or plan["metadata_group"] != CATALOG_GROUP
            or plan["group"] != shard.group
            or plan["application"] != shard.application
            or plan["predecessor_epoch"] != shard.epoch
            or shard.epoch == 2**64 - 1
        ):
            raise ValueError("QuePaxa plan disagrees with approved handoff")
        digest = successor_digest(plan)
        for role, expected in (("predecessor", predecessor), ("successor", successor)):
            members = plan[role]
            if (
                not isinstance(members, list)
                or not isinstance(expected, dict)
                or any(
                    not _positive(node, 64) or not _positive(root, 128)
                    for node, root in expected.items()
                )
                or len(members) != len(expected)
                or len(set(expected.values())) != len(expected)
                or {m["node_id"]: m["root_incarnation"] for m in members} != expected
            ):
                raise ValueError("QuePaxa physical roster mismatch")
        return digest
    except (TypeError, KeyError, OverflowError) as exc:
        raise ValueError("invalid QuePaxa plan") from exc


def require_activation(
    plan, ready, active, *, incarnation, shard, predecessor, successor
):
    """Bind trusted catalog responses to preflight root incarnations and the applied WAL."""
    digest = _approved_plan_digest(
        plan,
        incarnation=incarnation,
        shard=shard,
        predecessor=predecessor,
        successor=successor,
    )
    cut = native_ready_cut(ready)
    if (
        cut != native_ready_cut(active)
        or cut["group"] != shard.group
        or cut["predecessor_epoch"] != shard.epoch
        or digest != bytes(cut["plan_digest"])
    ):
        raise ValueError("QuePaxa activation disagrees with approved handoff")
    return cut


def _catalog_records(records, voters):
    try:
        voters = tuple(voters)
    except TypeError as exc:
        raise ValueError("invalid QuePaxa metadata voters") from exc
    if (
        not voters
        or any(not _positive(v, 64) for v in voters)
        or len(set(voters)) != len(voters)
        or not isinstance(records, dict)
        or records.keys() != {str(v) for v in voters}
    ):
        raise ValueError("expected exactly the approved metadata voters")
    for voter in voters:
        item = records[str(voter)]
        if not isinstance(item, dict) or item.keys() != {"plan", "ready", "active"}:
            raise ValueError("expected plan, ready and active catalog responses")
        yield item


def reconcile_pending(records, voters, *, incarnation, shard, predecessor, successor):
    """Require a unanimous approved plan and explicit absence of both receipts."""
    agreed = None
    for item in _catalog_records(records, voters):
        if item["ready"] is not None or item["active"] is not None:
            raise ValueError(
                "expected pending QuePaxa plan without ready or active cut"
            )
        digest = _approved_plan_digest(
            item["plan"],
            incarnation=incarnation,
            shard=shard,
            predecessor=predecessor,
            successor=successor,
        )
        if agreed is not None and agreed != digest:
            raise ValueError("metadata voters disagree on pending QuePaxa plan")
        agreed = digest
    return agreed


def reconcile_activation(records, voters, **placement):
    agreed = None
    for item in _catalog_records(records, voters):
        cut = require_activation(**item, **placement)
        if agreed is not None and agreed != cut:
            raise ValueError("metadata voters disagree on QuePaxa activation")
        agreed = cut
    return agreed


def _activation_assignment(plan, role, identities):
    """Compare the ordered serving assignment after successor_digest validated it."""

    def raw(value):
        # A Zig fixed-size byte array can appear as UTF-8 or JSON octets.
        return value.encode() if isinstance(value, str) else bytes(value)

    fk = plan.get("fk_reservation")
    restore = plan.get("restore_origin")
    split = plan.get("split_reservation")
    return (
        plan["table_id"],
        plan["group"],
        plan["application"],
        None
        if fk is None
        else (
            raw(fk["plan_id"]),
            raw(fk["plan_digest"]),
            fk["child_table_id"],
            fk["range_id"],
        ),
        None
        if restore is None
        else (
            raw(restore["reservation"]["plan_id"]),
            raw(restore["reservation"]["plan_digest"]),
            raw(restore["scope_digest"]),
            restore["target"]["range_id"],
        ),
        None
        if split is None
        else (split["transition_id"], split["attempt_epoch"], split["source_group_id"]),
        tuple(
            _root_identity(identities, m, raw(m["root_public_key"])) for m in plan[role]
        ),
    )


def reconcile_activation_chain(handoffs, voters, *, incarnation):
    """Reconcile a contiguous window of approved handoffs in observation order."""
    if not isinstance(handoffs, list) or not handoffs:
        raise ValueError("expected a nonempty QuePaxa activation chain")
    cuts = []
    serving = None
    # A removed root can appear again after several plans. Retain the
    # root-to-key and key-to-root bindings for the entire approved window.
    identities = {}
    for step in handoffs:
        if (
            not isinstance(step, dict)
            or step.keys() != {"records", "shard", "predecessor", "successor"}
            or not isinstance(step["shard"], Shard)
        ):
            raise ValueError("invalid QuePaxa activation step")
        records = step["records"]
        cut = reconcile_activation(
            records,
            voters,
            incarnation=incarnation,
            shard=step["shard"],
            predecessor=step["predecessor"],
            successor=step["successor"],
        )
        # All catalog voters agreed on the same ready and active cut, and each
        # response bound its complete plan to the digest in that cut.
        plan = next(iter(records.values()))["plan"]
        prior_assignment = _activation_assignment(plan, "predecessor", identities)
        if cuts:
            prior = cuts[-1]
            if cut["predecessor_epoch"] != prior["predecessor_epoch"] + 1:
                raise ValueError("noncontiguous QuePaxa activation epochs")
            if cut["cut"]["index"] <= prior["cut"]["index"]:
                raise ValueError("QuePaxa activation seal did not advance")
            if prior_assignment != serving:
                raise ValueError("QuePaxa predecessor differs from serving assignment")
        serving = _activation_assignment(plan, "successor", identities)
        cuts.append(cut)
    return cuts
