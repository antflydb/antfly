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

"""QuePaxa journal layout checks shared by collection and rotation."""

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import stat

from . import operation_control
from .authority import FileGenerationChanged, read_bytes
from .evidence import file_generation
from .generations import path_absent
from .replica_directories import replica_wal_path
from .quepaxa import (
    CATALOG_APP,
    CATALOG_GROUP,
    catalog_snapshot_owner,
    require_catalog_binding,
    CheckpointPrefixes,
    Shard,
    applied_checkpoint,
    parse_consensus_owner,
    require_install_claim,
)

SELECTOR_NAME = "quepaxa-voter-wal.v1"
SNAPSHOT_NAME = "quepaxa-compaction-snapshot.v1"
REBUILD_PENDING = frozenset(
    ("quepaxa-rebuild.pending", "quepaxa-rebuild.pending.partial")
)
HISTORY_PACKAGE = "quepaxa-handoff-archive.v1"
# These are separately wrapped images, not payloads under wal/directory.key.
# Even a partial transfer can already contain a recoverable key envelope.
TRANSFER_NAMES = frozenset(
    name + suffix
    for name in (
        HISTORY_PACKAGE,
        SNAPSHOT_NAME,
        "quepaxa-learner-source.v1",
        "quepaxa-snapshot-download.v1",
    )
    for suffix in ("", ".partial")
) | {
    # stageVoterSnapshot retains the image at the voter root until it
    # moves into a generation as SNAPSHOT_NAME. Its progress marker only
    # contains hashes and offsets.
    "quepaxa-voter-snapshot.partial",
    SNAPSHOT_NAME + ".rewrap",
}


def confirmed_learner_progress(plan_digest, index, image_id, size):
    """Reproduce the synced QPSPOOL1 marker at a fully copied learner cut."""
    if (
        any(
            type(pin) is not bytes or len(pin) != 32 or not any(pin)
            for pin in (plan_digest, image_id)
        )
        or type(index) is not int
        or not 0 < index < 1 << 64
        or type(size) is not int
        # Match wire.zig's inclusive max_handoff_snapshot_bytes limit.
        or not 88 + 32 < size <= 16 << 30
    ):
        raise ValueError("invalid QuePaxa learner confirmation")
    try:
        from blake3 import blake3
    except ImportError as exc:
        raise ValueError("QuePaxa learner confirmation requires blake3") from exc
    # handoff_client.SnapshotResume.learner scopes the transfer by the
    # replacement plan and the offered index. The final durable offset
    # must cover every encrypted byte, including the image authenticator.
    scope = blake3(plan_digest + index.to_bytes(8, "little")).digest()
    length = size.to_bytes(8, "little")
    prefix = b"QPSPOOL1" + scope + image_id + length + length
    return prefix + blake3(prefix).digest()


def transfer_member(name):
    # Successor control spools beside the voter root before it has a WAL.
    return name in TRANSFER_NAMES or bool(
        re.fullmatch(
            r"node-[1-9][0-9]*-learner(?:\.partial|-[0-9a-f]{64}\.snapshot)", name
        )
    )


def require_transfer_coverage(generations, approved=()):
    """Only explicitly pinned history packages have a native replay receipt."""
    expected = set(approved)
    if any(path.name in REBUILD_PENDING for path in generations):
        raise ValueError("unfinished QuePaxa catalog rebuild")
    actual = {p for p in generations if transfer_member(p.name)}
    if actual != expected or any(
        not generations[p][2] or not stat.S_ISREG(p.lstat().st_mode) for p in actual
    ):
        # Learner spool names can contain a node identifier and image digest.
        extra = actual - expected
        raise ValueError(
            "unaccounted or missing QuePaxa snapshot package "
            f"(unexpected={len(extra)}, "
            f"unexpected_partial={sum(p.name.endswith('.partial') for p in extra)}, "
            f"missing={len(expected - actual)})"
        )


def _read_member(path, generations, limit, *, offset=0):
    # Read only fixed-size metadata, never the complete journal or snapshot.
    generation = generations.get(path)
    if generation is None:
        raise ValueError("missing QuePaxa result journal member")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb", buffering=0) as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or file_generation(info) != generation:
            raise ValueError("changed QuePaxa result journal member")
        if offset:
            stream.seek(offset)
        data = stream.read(limit)
        if file_generation(os.fstat(fd)) != generation:
            raise ValueError("changed QuePaxa result journal member")
    return data, generation[2]


@dataclass(frozen=True)
class WalGeneration:
    wal: Path
    checkpoint_dir: Path
    checkpoint: str = "root"
    generation_id: bytes | None = None
    snapshot: Path | None = None
    cut_index: int | None = None
    cut_hash: bytes | None = None
    snapshot_index: int | None = None
    snapshot_hash: bytes | None = None
    selector_sha256: str | None = None
    install_tag: str | None = None

    def catalog_pin(self, owner, voters, voter_generation):
        """The catalog verifies its own AFMJSNP1 cut, without a data install tag."""
        incarnation, app, group, epoch, node, role = parse_consensus_owner(owner)
        if (
            (app, group, epoch, role) != (CATALOG_APP, CATALOG_GROUP, 1, "wal")
            or self.generation_id is None
            or self.checkpoint not in ("root", "install_snapshot")
            or self.install_tag is not None
        ):
            raise ValueError("expected selected QuePaxa catalog WAL")
        pin = self._anchors(group)
        pin.update(
            catalog_owner=catalog_snapshot_owner(incarnation),
            catalog_voters=list(voters),
            catalog_node=node,
            voter_generation=voter_generation,
            catalog_install=self.checkpoint == "install_snapshot",
        )
        require_catalog_binding(pin)
        return pin

    def matches_pin(self, pin):
        """Compare physical selection, with catalog authority checked by the caller."""
        if self.snapshot is None:
            return False
        if "catalog_owner" not in pin:
            return self.pin(pin["group"], pin["transfer_scope"]) == pin
        require_catalog_binding(pin)
        return (
            self.checkpoint in ("root", "install_snapshot")
            and (self.checkpoint == "install_snapshot") == pin["catalog_install"]
            and all(
                pin[name] == value
                for name, value in self._anchors(pin["group"]).items()
            )
        )

    def pin(self, group, transfer_scope):
        return dict(self._anchors(group), transfer_scope=transfer_scope)

    def _anchors(self, group):
        return dict(
            group=group,
            id=self.generation_id.hex() if self.generation_id is not None else None,
            selector_sha256=self.selector_sha256,
            snapshot_index=self.snapshot_index,
            snapshot_hash=self.snapshot_hash.hex(),
            cut_index=self.cut_index,
            cut_hash=self.cut_hash.hex() if self.cut_hash is not None else None,
            **(
                {"install_tag": self.install_tag}
                if self.install_tag is not None
                else {}
            ),
        )


def _pinned(path, generations, *, directory=False):
    info = path.lstat()
    valid = stat.S_ISDIR if directory else stat.S_ISREG
    if not valid(info.st_mode) or file_generation(info) != generations.get(path):
        raise ValueError("changed or invalid QuePaxa generation member")
    if directory:
        # Only stopped or mounted trees reach this selector. Each has a
        # complete inventory. A new name can leave every stat field of
        # its parent unchanged within a single filesystem clock tick.
        with os.scandir(path) as entries:
            for entry in entries:
                member = path / entry.name
                observed = generations.get(member)
                if observed is None:
                    raise ValueError("unlisted QuePaxa generation member")
                if file_generation(entry.stat(follow_symlinks=False)) != observed:
                    raise ValueError("changed QuePaxa generation member")


def _selected_generation(root, generations, *, pin, catalog=False):
    """Resolve the native selector, WAL, snapshot and checkpoint owner together."""
    selector = root / SELECTOR_NAME
    pin(selector, generations)
    raw, size = _read_member(selector, generations, 132)
    kinds = {b"QWG1": "root", b"QWG2": "install_snapshot", b"QWG3": "copied"}
    if size != 132 or len(raw) != size or raw[:4] not in kinds:
        raise ValueError("invalid QuePaxa generation selector")
    try:
        from blake3 import blake3
    except ImportError as exc:
        raise ValueError("QuePaxa generation verification requires blake3") from exc
    if blake3(raw[:100]).digest() != raw[100:]:
        raise ValueError("wrong QuePaxa generation checksum")
    checkpoint = kinds[raw[:4]]
    identifier = raw[4:20]
    cut = int.from_bytes(raw[20:28], "little")
    snapshot = int.from_bytes(raw[60:68], "little")
    if (
        not 0 < snapshot <= cut
        or (checkpoint == "install_snapshot" and snapshot != cut)
        or (snapshot == cut and raw[68:100] != raw[28:60])
    ):
        raise ValueError("invalid QuePaxa generation anchors")
    selected = root / ("quepaxa-wal-" + identifier.hex())
    payload = selected / SNAPSHOT_NAME
    pin(selected, generations, directory=True)
    pin(selected / "wal", generations, directory=True)
    pin(payload, generations)
    if not generations[payload][2]:
        raise ValueError("empty QuePaxa generation snapshot")
    install_tag = None
    if catalog:
        # The outer encrypted file has no data-application installation tag.
        # The native verifier must still authenticate the entire file and the
        # inner prefix before this untrusted candidate is usable as evidence.
        prefix, size = _read_member(payload, generations, 12)
        if (
            checkpoint == "copied"
            or size <= 12
            or prefix != b"AFRSPAY\x00\x03\x00\x00\x00"
        ):
            raise ValueError("expected a protected QuePaxa catalog snapshot")
    elif checkpoint == "install_snapshot":
        # application_snapshot.Snapshot stores its authenticated tag in
        # the final 32 bytes. Native replay still verifies the full MAC.
        size = generations[payload][2]
        if size <= 88 + 32:
            raise ValueError("truncated QuePaxa installation package")
        tag, _ = _read_member(payload, generations, 32, offset=size - 32)
        if len(tag) != 32:
            raise ValueError("short QuePaxa installation tag")
        install_tag = tag.hex()
    return WalGeneration(
        wal=selected / "wal",
        checkpoint_dir=root if checkpoint == "root" else selected,
        checkpoint=checkpoint,
        generation_id=identifier,
        snapshot=payload,
        cut_index=cut,
        cut_hash=raw[28:60],
        snapshot_index=snapshot,
        snapshot_hash=raw[68:100],
        selector_sha256=hashlib.sha256(raw).hexdigest(),
        install_tag=install_tag,
    )


def _pin_live(path, generations, *, directory=False):
    # Live WAL and result directories can grow while we read the application
    # cursor. Only the selector and its snapshot are immutable for this cut.
    info = path.lstat()
    valid = stat.S_ISDIR if directory else stat.S_ISREG
    if not valid(info.st_mode):
        raise ValueError("expected physical QuePaxa generation member")
    if not directory:
        generations[path] = file_generation(info)


def _check_cursor(selected, group, raw):
    app, index = applied_checkpoint(raw, group)
    if selected.snapshot_index is not None:
        if (
            index < selected.snapshot_index
            or (
                index == selected.snapshot_index
                and raw[28:60] != selected.snapshot_hash
            )
            or (index == selected.cut_index and raw[28:60] != selected.cut_hash)
        ):
            raise ValueError("QuePaxa checkpoint differs from selected generation")
        require_install_claim(raw, selected.snapshot_index, selected.install_tag)
    return app, index


def _sample_cursor(path, generations):
    # The apply worker replaces its cursor by rename. A new inode can
    # supersede an observation while the old descriptor is still open.
    # Never follow a replacement for a stopped cut or another WAL member.
    parent = path.parent.lstat()
    if (
        not stat.S_ISDIR(parent.st_mode)
        or path.parent.resolve(strict=True) != path.parent
    ):
        raise ValueError("expected physical QuePaxa checkpoint directory")
    info = path.lstat()
    for attempt in range(3):
        operation_control.check()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("expected physical QuePaxa checkpoint")
        generation = file_generation(info)
        if path in generations and generation != generations[path]:
            raise ValueError("pinned QuePaxa checkpoint changed")
        try:
            raw = read_bytes(((path, generation),), limit=132)
        except FileGenerationChanged:
            if attempt == 2 or path in generations:
                raise
            current = path.lstat()
            if (
                current.st_dev != info.st_dev
                or os.path.samestat(current, info)
                or not os.path.samestat(parent, path.parent.lstat())
            ):
                raise
            info = current
            continue
        if not os.path.samestat(parent, path.parent.lstat()):
            raise ValueError("QuePaxa checkpoint directory changed")
        return raw


def live_generation_checkpoint(voter_root, group, generations):
    """Sample a live WAL and cursor. Recheck generations after the observation.

    An unselected root may retain a successor image. Only a stopped inventory
    identifies all such packages and their independent key dependencies.
    """
    operation_control.check()
    root = Path(voter_root).absolute()
    if root.resolve(strict=True) != root:
        raise ValueError("expected a physical QuePaxa voter root")
    selector = root / SELECTOR_NAME
    if path_absent(selector):
        generations[selector] = None
        selected = WalGeneration(wal=root / "wal", checkpoint_dir=root)
    else:
        selected = _selected_generation(root, generations, pin=_pin_live)
    cursor = _sample_cursor(selected.checkpoint_dir / "quepaxa-applied.v1", generations)
    _check_cursor(selected, group, cursor)
    return selected, cursor


def live_checkpoint(voter_root, group, generations):
    """Sample a settled cursor. Recheck generations after the catalog observation."""
    return live_generation_checkpoint(voter_root, group, generations)[1]


def resolve_catalog_generation(voter_root, generations):
    """Resolve only catalog checkpoints and reject abandoned journal stages."""
    root = Path(voter_root)
    selected = resolve_generation(root, generations, catalog=True)
    active = selected.wal.parent
    if any(active / marker in generations for marker in REBUILD_PENDING):
        raise ValueError("unfinished QuePaxa catalog rebuild")
    for path in generations:
        if path.parent != root:
            continue
        if (
            path.name.startswith("quepaxa-wal-")
            and path != active
            or path.name == "wal"
            and active != root
            or path.name == SELECTOR_NAME + ".partial"
        ):
            raise ValueError("unaccounted QuePaxa catalog journal stage")
    return selected


def resolve_generation(
    voter_root: Path, generations: dict, *, catalog=False
) -> WalGeneration:
    """Resolve voter_wal.Generation.read against a pinned physical walk.

    A missing selector alone selects the initial WAL. Never scan for the newest
    directory or fall back to the original after a failed publication. The
    caller must still verify the snapshot and log before trusting their cut.
    """
    root = Path(voter_root)
    try:
        if not root.is_absolute() or root.resolve(strict=True) != root:
            raise ValueError("expected a physical QuePaxa voter root")
        _pinned(root, generations, directory=True)
        selector = root / SELECTOR_NAME
        if selector not in generations:
            try:
                selector.lstat()
            except FileNotFoundError:
                _pinned(root / "wal", generations, directory=True)
                _pinned(root, generations, directory=True)
                package = root / SNAPSHOT_NAME
                if package in generations:
                    if catalog:
                        raise ValueError("QuePaxa catalog snapshot requires a selector")
                    # A replacement voter without a selector retains the
                    # predecessor's authenticated base beside its initial WAL.
                    # Read only a candidate anchor. The CLI verifies the MAC.
                    header, size = _read_member(package, generations, 88)
                    if len(header) != 88 or header[:8] != b"AFQASNP4" or size <= 88:
                        raise ValueError("invalid QuePaxa successor snapshot")
                    index = int.from_bytes(header[24:32], "big")
                    if not index:
                        raise ValueError("invalid QuePaxa successor snapshot index")
                    return WalGeneration(
                        wal=root / "wal",
                        checkpoint_dir=root,
                        checkpoint="successor",
                        snapshot=package,
                        snapshot_index=index,
                        snapshot_hash=header[32:64],
                    )
                return WalGeneration(wal=root / "wal", checkpoint_dir=root)
            raise ValueError("unlisted QuePaxa generation selector")

        selected = _selected_generation(root, generations, pin=_pinned, catalog=catalog)
        _pinned(selector, generations)
        _pinned(root, generations, directory=True)
        return selected
    except (OSError, RuntimeError) as exc:
        raise ValueError("missing or inaccessible QuePaxa generation member") from exc


def _check_successor(selected, generations, group, app, index, epoch):
    header, _ = _read_member(selected.snapshot, generations, 88)
    if (
        epoch <= 1
        or index < selected.snapshot_index
        or int.from_bytes(header[8:16], "big") != group
        or int.from_bytes(header[16:24], "big") != app
    ):
        raise ValueError("wrong QuePaxa successor snapshot identity")


def stopped_generation_checkpoint(voter_root, group, generations):
    """Read the selected cursor from the same physical cut as its stopped WAL."""
    operation_control.check()
    root = Path(voter_root)
    selected = resolve_generation(root, generations)
    path = selected.checkpoint_dir / "quepaxa-applied.v1"
    cursor, _ = _read_member(path, generations, 133)
    app, index = _check_cursor(selected, group, cursor)
    if selected.checkpoint == "successor":
        location = replica_wal_path(selected.wal)
        epoch = int(location["epoch"]) if location and location["epoch"] else 1
        _check_successor(selected, generations, group, app, index, epoch)
    if selected.snapshot is not None:
        _pinned(selected.snapshot, generations)
    _pinned(path, generations)
    _pinned(root, generations, directory=True)
    operation_control.check()
    return selected, cursor


def _archive_end(path, generations, cursor):
    # Compare the fixed header with other observed cuts. Native replay
    # also checks the prefix against the local log and verifies the records.
    from blake3 import blake3

    header, size = _read_member(path, generations, 100)
    layouts = {b"QRA1": (84, 0), b"QRA2": (52, 0), b"QRA3": (36, 74), b"QRA4": (32, 86)}
    if len(header) != 100 or header[:4] not in layouts or header[4:20] != cursor[4:20]:
        raise ValueError("invalid QuePaxa result archive header")
    if blake3(header[:68]).digest() != header[68:100]:
        raise ValueError("wrong QuePaxa result archive checksum")
    base = int.from_bytes(header[20:28], "little")
    end = int.from_bytes(header[28:36], "little")
    index = int.from_bytes(cursor[20:28], "little")
    snapshot = int.from_bytes(cursor[60:68], "big") if len(cursor) == 132 else 0
    if not (base < end <= index and snapshot <= end) or (
        end == index and header[36:68] != cursor[28:60]
    ):
        raise ValueError("wrong QuePaxa result archive cut")
    records = end - base
    width, overhead = layouts[header[:4]]
    extra = size - 100 - width * records - overhead * ((records + 15) // 16)
    max_extra = 4 * records if header[:4] == b"QRA4" else 0
    if not 0 <= extra <= max_extra or extra % 4:
        raise ValueError("wrong QuePaxa result archive length")
    return end, header[36:68]


def check_result_journals(root, generations, targets, *, prefixes=None):
    """Check settled data cursors with their compact or legacy outcome files.

    Results are checksummed outcome records with no independent wrapping key.
    Keep them in the stopped disk's generation pin instead of inventing a DEK.
    """
    if prefixes is None:
        prefixes = CheckpointPrefixes()
    for target in targets:
        if target.role != "wal":
            continue
        _, app, group, epoch, _, _ = parse_consensus_owner(target.owner)
        wal = root / target.path
        voter = wal.parent
        if voter.name.startswith("quepaxa-wal-"):
            voter = voter.parent
        selected = resolve_generation(voter, generations)
        if selected.wal != wal:
            raise ValueError("QuePaxa WAL is not the selected generation")
        directory = selected.checkpoint_dir
        checkpoint = directory / "quepaxa-applied.v1"
        legacy = directory / "quepaxa-results.v1"
        compact = directory / "quepaxa-results.v2"
        archive = directory / "quepaxa-results-prefix.v1"
        if selected.snapshot is None and not any(
            path in generations for path in (checkpoint, legacy, compact, archive)
        ):
            continue
        cursor, _ = _read_member(checkpoint, generations, 133)
        application, index = applied_checkpoint(cursor, group)
        if application != app:
            raise ValueError("wrong QuePaxa checkpoint application")
        shard = Shard(group, app, epoch)
        prefixes.observe(shard, index, cursor[28:60])
        for anchor, prefix in (
            (selected.cut_index, selected.cut_hash),
            (selected.snapshot_index, selected.snapshot_hash),
        ):
            if anchor is not None:
                prefixes.observe(shard, anchor, prefix)
        if selected.checkpoint == "successor":
            _check_successor(selected, generations, group, app, index, epoch)
        require_install_claim(cursor, selected.snapshot_index, selected.install_tag)
        tail = legacy if cursor[:4] in (b"QPC2", b"QPC3") else compact
        width = 256 if tail == legacy else 128
        _, length = _read_member(tail, generations, 0)
        # A native Raft import may have a nonzero base. The exact base is
        # available here only for an archived prefix. Recovery may encounter
        # up to one additional (possibly incomplete) frame after the cursor.
        end = 0
        if cursor[:4] in (b"QPC6", b"QPC7"):
            end, prefix = _archive_end(archive, generations, cursor)
            prefixes.observe(shard, end, prefix)
            if selected.checkpoint == "copied" and end < selected.snapshot_index:
                raise ValueError("QuePaxa result archive predates selected snapshot")
            if length < (index - end) * width:
                raise ValueError("truncated QuePaxa result journal")
        if length > (index - end + 1) * width:
            raise ValueError("oversized QuePaxa result journal")
