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

"""Offline managed-directory inspection and read-only fleet reconciliation."""

import os
import re
import stat
from pathlib import Path

from recovery import lifecycle
from recovery.archives import managed_table_inventory
from recovery.authority import (
    digest_pinned,
    pin_file,
    read_document,
    read_verified_document,
)
from recovery.evidence import canonical_json_sha256, file_generation
from recovery.generations import (
    current_generations,
    root_generation,
)
from recovery.key_dependency import (
    TABLE_KEY_FIELDS,
    KeyDependency,
    ManagedGeneration,
    RetainedDependencies,
    check_nested_key_claims,
    managed_descriptors,
    managed_envelope_bindings,
    MANAGED_CIPHERS,
    valid_name,
)
from recovery.managed_generations import JOURNAL_LOCKS, LITE_STAGE, require_idle
from recovery.tenant_backups import identifier

FORMAT = "managed_directory"
HEX = re.compile("[0-9a-f]{64}")
ID = re.compile("[0-9a-f]{32}")


def validate_pins(pins, base, seen):
    if not isinstance(pins, list) or not pins:
        raise ValueError("missing managed directory pins")
    for pin in pins:
        if (
            not isinstance(pin, dict)
            or pin.keys() - {"ordinary_tables"}
            != {"directory", "receipt", "sha256", "tables"}
            or not all(identifier(pin[k]) for k in ("directory", "receipt", "sha256"))
            or not HEX.fullmatch(pin["sha256"])
            or not isinstance(pin["tables"], dict)
            or not pin["tables"]
        ):
            raise ValueError("invalid managed directory pin")
        _, ordinary = managed_table_inventory(
            dict(
                tables=list(pin["tables"]),
                ordinary_tables=pin.get("ordinary_tables", []),
            )
        )
        if "default" in ordinary or "default" in pin["tables"]:
            raise ValueError("expected named tables in managed directory")
        pin["ordinary_tables"] = ordinary
        for key in ("directory", "receipt"):
            path = pin[key] = (base / pin[key]).resolve()
            if path in seen:
                raise ValueError("duplicate managed directory or receipt")
            seen.add(path)
        for name, policy in pin["tables"].items():
            if (
                not identifier(name)
                or not isinstance(policy, str)
                or not ID.fullmatch(policy)
            ):
                raise ValueError("invalid managed policy pin")


def _check_member(path, info):
    # A private table generation can outlive the creating process before
    # publication. The catalog and the flat *.aflite census both omit it.
    name = os.fsdecode(os.path.basename(path))
    if LITE_STAGE.fullmatch(name):
        raise ValueError("managed_generation_staging_incomplete")
    # Readers can hold the data inode itself before a sidecar is created.
    # A writer can also take an existing sidecar between fleet checks.
    if (
        name in JOURNAL_LOCKS
        or name == ".aflite-lease-publication.lock"
        or name.endswith((".aflite", ".aflite.lock", ".aflite.aflite-lock"))
        or (name.startswith(".aflite-maintenance-") and name.endswith(".lock"))
    ):
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("invalid managed owner member")
        require_idle(Path(os.fsdecode(path)), file_generation(info), allow_payload=True)


def _generation(directory, visit_file=None, *, visit_table=None):
    table_dir = os.fsencode(directory / "embedded/tables")

    def visit(path, info):
        # The entire managed root is pinned. Only direct children of
        # embedded/tables can have authenticated catalog dependency rows.
        if path.endswith(b".aflite"):
            if os.path.dirname(path) != table_dir:
                raise ValueError("untracked_managed_generation")
            if visit_table is not None:
                visit_table(os.fsdecode(os.path.basename(path)), info)
        if visit_file is not None:
            visit_file(path, info)

    return root_generation(
        directory,
        (1 << 63) - 1,
        independent=True,
        visit_file=visit,
        check_member=_check_member,
    )


def _valid_generation_id(value):
    return (
        isinstance(value, str)
        and ID.fullmatch(value) is not None
        and value != "00" * 16
    )


def _filename(table_id, version):
    # Named tables start at 2 and must precede the catalog's u64 next_id.
    # Only null denotes the unsuffixed file, even in retired history.
    if (
        type(table_id) is not int
        or not 2 <= table_id < 2**64 - 1
        or (version is not None and not _valid_generation_id(version))
    ):
        raise ValueError("invalid managed generation")
    return str(table_id) + ("-" + version if version else "") + ".aflite"


def _binary(value):
    # Zig serializes byte arrays as strings when they are valid UTF-8.
    return value.encode() if isinstance(value, str) else bytes(value)


def _observe_store(directory, owner, *, migration, preview, occupied):
    """Bind mounted storage separately from its enclosing directory."""
    roots = []
    tables = None
    for name in (".", "embedded", "embedded/tables"):
        try:
            info = (directory / name).lstat()
        except FileNotFoundError:
            if name == "embedded/tables" or (preview and name == "embedded"):
                break
            raise ValueError("expected existing embedded directory") from None
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("expected independent managed storage directories")
        identity = (info.st_dev, info.st_ino)
        if identity in roots or (occupied is not None and identity in occupied):
            raise ValueError("duplicate or nested managed store")
        # Fleet exclusion uses every live mount, including directories
        # that cannot be included in the stable migration checkpoint.
        if occupied is not None:
            occupied.add(identity)
        # A migration may create the tables directory between steps. Its
        # staged file ID and digest bind that publication independently.
        if name == "embedded/tables" and migration:
            tables = identity
        else:
            roots.append(identity)
    return dict(directory=str(directory), owner=owner, roots=roots), tables


class StorePin:
    """Keep a durable store identity and the mounts observed during this invocation."""

    def __init__(
        self, directory, owner, *, migration=False, preview=False, occupied=None
    ):
        self.mount = Path(directory).absolute()
        self.directory = self.mount.resolve(strict=True)
        self.owner = owner
        self.migration = migration
        self.identity, self.tables = self._observe(occupied, preview)
        self.predecessor = None
        self.active = None
        self.active_read_only = False
        self.stage = None

    @staticmethod
    def _generation(path):
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("expected independent managed predecessor")
        return file_generation(info)

    def generation_size(self, table_id, version):
        """Preflight a named physical generation before it receives a writer fence."""
        path = self.directory / "embedded/tables" / _filename(table_id, version)
        generation = self._generation(path)
        if generation is None:
            raise ValueError("missing managed generation")
        return generation[2]

    def _stage_generation(self, directory, final):
        try:
            info = directory.lstat()
        except FileNotFoundError:
            identity = staged = None
        else:
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError("invalid migration stage directory")
            identity = info.st_dev, info.st_ino
            staged = self._generation(directory / "table.aflite")
        return identity, staged, self._generation(final)

    def _stage_paths(self, table_id, stage_id):
        if (
            not self.migration
            or not isinstance(stage_id, str)
            or not ID.fullmatch(stage_id)
        ):
            raise ValueError("invalid migration stage identity")
        tables = self.directory / "embedded/tables"
        directory = tables / (".antfly-protected-" + stage_id)
        final = tables / _filename(table_id, None)
        return directory, final

    def check_stage_size(self, job, maximum, *, after=0):
        """Bound a writable reservation before another copy or cutover.

        The first intent can precede file creation. A verified import can
        also be between rename and catalog commit after an interruption.
        Leave the immutable post-call pin to pin_stage or pin_cold_active.
        """
        paths = self._stage_paths(job["table_id"], job["stage_id"])
        _, staged, installed = self._stage_generation(*paths)
        if job["state"] == "copying":
            if installed is not None:
                raise ValueError("unverified migration stage at destination")
            if after and staged is None:
                raise ValueError("acknowledged migration stage disappeared")
        elif job["state"] != "verified" or (staged is None) == (installed is None):
            raise ValueError("missing or ambiguous migration stage")
        candidate = staged or installed
        if candidate is not None and candidate[2] > maximum:
            raise ValueError("staged migration exceeds byte limit")

    def pin_stage(self, table_id, stage_id, *, cancelled=False):
        """Hold both possible locations of one authenticated native reservation."""
        directory, final = self._stage_paths(table_id, stage_id)
        current = self._stage_generation(directory, final)
        identity, staged, installed = current
        if cancelled:
            # Native cleanup syncs removal of the directory and any sidecars
            # before dropping the catalog reservation.
            if identity is not None or installed is not None:
                raise ValueError("cancelled migration stage reappeared")
        elif (staged is None) == (installed is None):
            # An interruption between rename and catalog commit can leave
            # the verified copy in its final location, never in both.
            raise ValueError("missing or ambiguous migration stage")
        self.stage = directory, final, current

    def _check_stage(self, occupied=None):
        if self.stage is None:
            return
        directory, final, expected = self.stage
        if self._stage_generation(directory, final) != expected:
            raise ValueError("migration stage changed during verification")
        if occupied is not None and expected[0] is not None:
            if expected[0] in occupied:
                raise ValueError("aliased migration stage directory")
            occupied.add(expected[0])

    def pin_rotation_reservation(self, table_id, version):
        """Bind a first-page retry before native provisioning or writable reopen."""
        if self.active is not None or not _valid_generation_id(version):
            raise ValueError("unexpected managed rotation reservation")
        path = self.directory / "embedded/tables" / _filename(table_id, version)
        # A crash can precede creation. Check that absence until dispatch, then
        # require a real file at exactly this path before acknowledging a page.
        self.active = path, self._generation(path)

    def pin_active(self, table_id, version):
        """Hold the verified successor through peer checks and publication."""
        path = self.directory / "embedded/tables" / _filename(table_id, version)
        generation = self._generation(path)
        # A pending rotation can checkpoint its candidate in place. The
        # candidate must retain its inode across the page and cutover.
        if generation is None or (
            self.active is not None
            and (
                self.active[0] != path
                or (self.active[1] is not None and self.active[1][:2] != generation[:2])
                or (self.active_read_only and self.active[1] != generation)
            )
        ):
            raise ValueError("managed active generation changed during verification")
        self.active = path, generation

    def pin_cold_active(self, table_id, version):
        """Cold dependency reads never own a writer, including on SDK close."""
        # A rotation page may have written the candidate since its
        # preflight pin. Confirm the inode, then freeze its authenticated cut.
        self.pin_active(table_id, version)
        self.active_read_only = True

    def confirm_active_close(self):
        self._check_stage()
        # The SDK may still own a source writer. The file pinned for
        # publication has already been closed by the native operation.
        if self.active is not None:
            path, before = self.active
            if self._generation(path) != before:
                raise ValueError("managed active generation changed during close")

    def pin_predecessor(self, table_id, version, presence, *, removed=False):
        """Keep a read-only predecessor, or its absence, through the fleet cut."""
        path = self.directory / "embedded/tables" / _filename(table_id, version)
        generation = self._generation(path)
        if (generation is None) != (presence == "missing"):
            raise ValueError("managed predecessor changed during verification")
        if removed:
            # Only the acknowledged native unlink can advance an existing pin.
            if (
                self.predecessor is None
                or self.predecessor[0] != path
                or self.predecessor[1] is None
                or generation is not None
            ):
                raise ValueError("unexpected managed predecessor removal")
        elif self.predecessor is not None and self.predecessor != (path, generation):
            raise ValueError("managed predecessor changed during verification")
        self.predecessor = path, generation

    def _observe(self, occupied, preview):
        if (
            self.mount != self.directory
            and self.mount.resolve(strict=True) != self.directory
        ):
            raise ValueError("managed store changed during operation")
        return _observe_store(
            self.directory,
            self.owner,
            migration=self.migration,
            preview=preview,
            occupied=occupied,
        )

    def check(self, occupied=None, *, preview=False):
        identity, tables = self._observe(occupied, preview)
        # Once native migration creates this directory, a later SDK call
        # must still see that mount, including on a different fleet member.
        if identity != self.identity or (
            self.tables is not None and tables != self.tables
        ):
            raise ValueError("managed store changed during operation")
        self.tables = tables
        self._check_stage(occupied)
        if self.active is not None:
            path, generation = self.active
            if self._generation(path) != generation:
                raise ValueError(
                    "managed active generation changed during verification"
                )
        if self.predecessor is not None:
            path, generation = self.predecessor
            if self._generation(path) != generation:
                raise ValueError("managed predecessor changed during verification")


def store_identity(directory, owner, *, migration=False, preview=False, occupied=None):
    identity, _ = _observe_store(
        directory, owner, migration=migration, preview=preview, occupied=occupied
    )
    return identity


def _completed_reclaims(pairs, secret, store, sources):
    approvals = {}
    pinned = []
    for plan_path, checkpoint in pairs:
        pins = pin_file(plan_path)
        sources.extend(pins)
        sources.extend(pin_file(checkpoint))
        pinned.append((pins, checkpoint))
    for pins, checkpoint in pinned:
        plan = read_document(pins)
        digest = lifecycle.completed_retirement(
            plan, checkpoint, operator_secret=secret, store=store
        )
        key = (plan["table"], plan["version"], plan["envelope_sha256"])
        if key in approvals:
            raise ValueError("duplicate reclaim checkpoint")
        approvals[key] = (digest, plan["expected_file_id"])
    return approvals


def _collect(name, table, secret, reclaimed, deadline=None):
    auth = dict(operator_secret=secret)
    lifecycle.check_deadline(deadline)
    active = table.key_dependencies(**auth, include_descriptors=True)
    lifecycle.check_deadline(deadline)
    check_nested_key_claims(active, TABLE_KEY_FIELDS)
    policy = table.policy()
    lifecycle.require_finished_rewrap(policy)
    lifecycle.check_deadline(deadline)
    inventory = table.file_inventory(**auth)
    lifecycle.check_deadline(deadline)
    if policy["policy"]["table_id"] != inventory["table_id"]:
        raise ValueError("managed table identity mismatch")
    previous = {}
    for row in (policy.get("retired_generations") or {}).get("files", []):
        version = None if row["version"] is None else _binary(row["version"]).hex()
        if version in previous:
            raise ValueError("duplicate signed generation")
        previous[version] = row
    retired = []
    current = []
    for entry in inventory["file_generations"]:
        v = entry["version"]
        if entry["role"] == "active" and entry["presence"] == "file":
            current.append(v)
            continue
        if v not in previous:
            raise ValueError("unexpected managed generation")
        record = previous.pop(v)
        keys = record["keys"]
        cancelled = (
            record.get("cancelled_rekey") is not None
            or record.get("cancelled_rewrap") is True
        )
        if entry["role"] != ("cancelled" if cancelled else "retired"):
            raise ValueError("managed generation role mismatch")
        # An unpublished candidate has no predecessor envelope. Its authenticated
        # cancellation record survives cleanup. If still present, count both keys.
        digest = None if cancelled else _binary(keys["file_envelope_sha256"]).hex()
        proof = None
        details = {}
        if entry["presence"] == "file":
            lifecycle.check_deadline(deadline)
            # Each retained or cancelled file shares the original inspection
            # deadline, including time already spent on older generations.
            report = table.retired_key_dependencies(
                v, **auth, **lifecycle._native_timeout(deadline)
            )
            lifecycle.check_deadline(deadline)
            # Check the full native report before selecting the file and field
            # pair. A later verifier cannot see claims omitted by this step.
            check_nested_key_claims(report, TABLE_KEY_FIELDS)
            if (
                report["file_id"] != _binary(keys["file_id"]).hex()
                or report["policy_id"] != active["policy_id"]
                or any(
                    report[field] != keys[field]
                    for field in ("file_wrapping_key_id", "field_wrapping_key_id")
                )
            ):
                raise ValueError("retained generation differs from signed cutover")
            details = {field: report[field] for field in MANAGED_CIPHERS}
            details["key_dependencies"] = report["key_dependencies"]
        elif entry["presence"] == "missing":
            if not cancelled:
                approval = reclaimed.pop((name, v, digest), None)
                if approval is None:
                    raise ValueError("unverified missing predecessor")
                proof, details["reclaim_successor_file_id"] = approval
        else:
            raise ValueError("invalid managed generation type")
        if keys["file_cipher"] != "aes256_gcm":
            raise ValueError("invalid predecessor cipher")
        retired.append(
            dict(
                version=v,
                role=entry["role"],
                reclaim_plan_sha256=proof,
                envelope_sha256=digest,
                presence=entry["presence"],
                file_id=_binary(keys["file_id"]).hex(),
                file_wrapping_key_id=keys["file_wrapping_key_id"],
                field_wrapping_key_id=keys["field_wrapping_key_id"],
                **details,
            )
        )
    if previous or len(current) != 1:
        raise ValueError("incomplete managed inventory")
    # Authenticating the retained files can outlast a concurrent rewrap.
    # Do not combine descriptors from different cuts in a fleet receipt.
    lifecycle.confirm_inventory(
        table, secret, active, inventory, policy, deadline=deadline
    )
    return dict(
        table_id=inventory["table_id"],
        version=current[0],
        active=active,
        retired=retired,
    )


def _catalog_names(db, secret, *, deadline=None):
    lifecycle.check_deadline(deadline)
    if lifecycle.migration_reservations(db, secret):
        raise ValueError("pending plaintext migration")
    lifecycle.check_deadline(deadline)
    rows = db.list_tables()
    lifecycle.check_deadline(deadline)
    if not isinstance(rows, (list, tuple)):
        raise ValueError("invalid managed table inventory")
    names = set()
    for name in rows:
        if not valid_name(name) or name in names:
            raise ValueError("invalid managed table inventory")
        names.add(name)
    names.discard("default")
    return names


def inspect(
    directory,
    options,
    secret,
    *,
    reclaimed=(),
    mount=None,
    ordinary_tables=(),
    check_current=None,
    deadline=None,
):
    """Run under an external maintenance fence held through fleet verification."""
    directory = Path(directory).resolve(strict=True)
    if not (directory / "embedded/tables").is_dir():
        raise ValueError("missing managed directory")
    if ordinary_tables and (
        not mount
        or not mount.get("directory_owner")
        or not mount.get("directory_keyring")
    ):
        raise ValueError("mixed table inventory requires encrypted directory mount")
    owner = (mount or {}).get("directory_owner")
    store = store_identity(directory, owner)

    sources = []

    def check_store():
        lifecycle.check_deadline(deadline)
        if check_current is not None:
            check_current()
        if not current_generations(sources):
            raise ValueError("managed reclaim evidence changed during inspection")
        if store != store_identity(directory, owner):
            raise ValueError("managed store changed during inspection")
        lifecycle.check_deadline(deadline)

    # A later table can take minutes to authenticate. Pin earlier files
    # across that work and SDK close using the two existing metadata walks.
    generations = {}

    def observe(name, info):
        lifecycle.check_deadline(deadline)
        generations[name] = file_generation(info)

    def confirm(name, info):
        lifecycle.check_deadline(deadline)
        # An offline inventory opens active and retained children read-only.
        if generations.pop(name, None) != file_generation(info):
            raise ValueError("managed generation changed during inspection")

    _generation(directory, visit_table=observe)
    reclaimed = tuple(reclaimed)
    approved = _completed_reclaims(reclaimed, secret, store, sources)
    with lifecycle.open_offline(
        directory, mount or {}, options, secret, check_store
    ) as db:
        names = _catalog_names(db, secret, deadline=deadline)
        managed, ordinary = managed_table_inventory(
            dict(
                tables=list(names.difference(ordinary_tables)),
                ordinary_tables=list(ordinary_tables),
            )
        )
        if not set(ordinary) <= names:
            raise ValueError("ordinary table missing from catalog")
        # Never classify a failed protected lookup as ordinary. The operator
        # must enumerate generic handles and each must open under the mount.
        for name in ordinary:
            lifecycle.check_deadline(deadline)
            with db.open_table(name):
                pass
        tables = {}
        for name in managed:
            lifecycle.check_deadline(deadline)
            tables[name] = _collect(
                name, db.protected_table(name), secret, approved, deadline
            )
        lifecycle.check_deadline(deadline)
        # The file walk cannot detect an ordinary table or a migration
        # reservation added while another table's predecessors were read.
        if _catalog_names(db, secret, deadline=deadline) != names:
            raise ValueError("managed table inventory changed during inspection")
    if not tables or approved:
        raise ValueError("missing managed table or unmatched reclaim approval")
    receipt = dict(
        version=1,
        directory=str(directory),
        tables=tables,
        ordinary_tables=ordinary,
    )
    # Exhaust the descriptor walk, including its final coverage check.
    for _ in _components(receipt, generations.keys()):
        pass
    receipt["generation"] = _generation(directory, visit_table=confirm).digest.hex()
    if generations:
        raise ValueError("managed generation changed during inspection")
    check_store()
    return receipt


def _check_reclaims(name, row):
    # Native history is append-only. The active file at reclaim time can
    # itself have been retired later. File rewrap preserves the file ID,
    # whereas field rotation changes it. A cancelled file was never active.
    successors = {row["active"]["file_id"]}
    for item in reversed(row["retired"]):
        if item["role"] == "retired" and item["presence"] == "missing":
            successor = item.get("reclaim_successor_file_id")
            if not isinstance(successor, str) or successor not in successors:
                raise ValueError("unknown managed reclaim successor")
            plan = {
                "operation": "retire",
                "table": name,
                "expected_file_id": successor,
                "version": item["version"],
                "envelope_sha256": item["envelope_sha256"],
            }
            # Apply the same checks as a stopped store before crediting a
            # missing generation, even when all supplied digests agree.
            lifecycle._validate(plan)
            if canonical_json_sha256(plan) != item["reclaim_plan_sha256"]:
                raise ValueError("managed reclaim differs from approved plan")
        elif (
            item["reclaim_plan_sha256"] is not None
            or "reclaim_successor_file_id" in item
        ):
            raise ValueError("unexpected reclaim evidence")
        if item["role"] == "retired":
            successors.add(item["file_id"])


def _components(receipt, observed_files):
    check_nested_key_claims(receipt, {"tables", "ordinary_tables"})
    tables = receipt["tables"]
    descriptors = managed_descriptors(
        [dict(row["active"], table=name) for name, row in tables.items()],
        required=True,
    )
    files = set()
    tracked = set()
    table_ids = set()
    for name, row in tables.items():
        check_nested_key_claims(row)
        # The catalog assigns one ID per current name. Its own historical
        # versions retain that ID, including unsuffixed predecessors.
        table_id = row["table_id"]
        if type(table_id) is not int:
            raise ValueError("invalid managed generation")
        if table_id in table_ids:
            raise ValueError("duplicate managed table ID")
        table_ids.add(table_id)
        _check_reclaims(name, row)
        active = row["active"]
        if any(active[k] != "aes256-gcm" for k in MANAGED_CIPHERS):
            raise ValueError("invalid managed cipher suite")
        for item in [active, *row["retired"]]:
            live = item is active
            version = row["version"] if live else item["version"]
            file = _filename(table_id, version)
            if file in tracked:
                raise ValueError("duplicate managed file")
            tracked.add(file)
            pair = descriptors[name]
            if not live:
                if item["presence"] == "missing" and (
                    "key_dependencies" in item
                    or any(k in item for k in MANAGED_CIPHERS)
                ):
                    raise ValueError(
                        "absent predecessor cannot report authenticated envelopes"
                    )
                cancelled = item["role"] == "cancelled"
                if item["role"] not in (
                    "retired",
                    "cancelled",
                ) or not _valid_generation_id(item["file_id"]):
                    raise ValueError("invalid retired identity")
                if cancelled:
                    if version is None or item["envelope_sha256"] is not None:
                        raise ValueError("invalid cancelled generation")
                elif not HEX.fullmatch(item["envelope_sha256"]):
                    raise ValueError("invalid retired envelope")
                if item["presence"] == "missing":
                    # Historical key IDs remain in signed records, but a
                    # missing file has no independently observed components.
                    check_nested_key_claims(item, TABLE_KEY_FIELDS)
                    continue
                if item["presence"] != "file":
                    raise ValueError("invalid retired file")
                # A file rewrap may preserve the file ID across generations.
                # Authenticate each pair independently, then bind it to the
                # table owner. Never substitute the active wrapper records.
                if any(item.get(k) != "aes256-gcm" for k in MANAGED_CIPHERS):
                    raise ValueError("invalid retained cipher suite")
                pair = managed_descriptors([dict(item, table=name)], required=True)[
                    name
                ]
                if not cancelled and (
                    item["key_dependencies"]["file_envelope_sha256"]
                    != item["envelope_sha256"]
                ):
                    raise ValueError("retained envelope differs from signed cutover")
                if any(
                    item["key_dependencies"][k] != active["key_dependencies"][k]
                    for k in ("kind", "primary_binding")
                ):
                    raise ValueError("retained generation owner changed")
            files.add(file)
            generation = ManagedGeneration.from_table(
                item, policy_id=active["policy_id"]
            )
            components = tuple(
                KeyDependency(
                    FORMAT,
                    role,
                    item[role + "_wrapping_key_id"],
                    member=file,
                    ciphers=frozenset(["aes256-gcm"]),
                    envelope=pair[role],
                    managed_generation=generation,
                )
                for role in ("file", "field")
            )
            yield (
                components,
                dict(
                    format=FORMAT,
                    table=name,
                    file_id=item["file_id"],
                    generation=version,
                    file_envelope_sha256=item["key_dependencies"][
                        "file_envelope_sha256"
                    ],
                    field_envelope_sha256=item["key_dependencies"][
                        "field_envelope_sha256"
                    ],
                    policy_id=active["policy_id"],
                    state="active" if live else item["role"],
                    member=file,
                ),
                (
                    generation.owner_binding(name),
                    *managed_envelope_bindings(item["key_dependencies"]),
                ),
            )
    # Use the census from the pinned tree walk. A second directory listing
    # can observe a different generation or silently omit unreadable entries.
    if files != observed_files:
        raise ValueError("managed file coverage mismatch")


def _verified_generation(directory, envelopes, table_files=None):
    # The embedded table inventory covers Lite generations. The surrounding
    # directory keys have independent local audit rows and key providers.
    def check(path, info):
        if not path.endswith(b"/directory.key"):
            return
        key = Path(os.fsdecode(path))
        expected = envelopes.get(key)
        if not expected:
            raise ValueError("missing managed root envelope audit")
        if digest_pinned([(key, file_generation(info))]) != expected:
            raise ValueError("changed managed root envelope")

    def observe(name, _info):
        if table_files is not None:
            table_files.add(name)

    return _generation(directory, check, visit_table=observe)


def reconcile(pins, sources, fleet, inventory_dir, report, *, observations=pin_file):
    envelopes = {}
    for row in report["copies"]:
        if row["ref"] not in fleet.directory_paths:
            continue
        path = (inventory_dir / fleet.directory_paths[row["ref"]]).resolve()
        if path in envelopes:
            raise ValueError("duplicate managed envelope audit")
        envelopes[path] = row["expected_sha256"]
    count = 0
    for pin in pins:
        directory = pin["directory"]
        path = pin["receipt"]
        receipt_pins = observations(path)
        sources.extend(receipt_pins)
        doc = read_verified_document(
            receipt_pins, pin["sha256"], "changed managed receipt"
        )
        table_files = set()
        generation = _verified_generation(directory, envelopes, table_files)
        sources.append((directory, generation))
        if (
            type(doc["version"]) is not int
            or doc["version"] != 1
            or doc["directory"] != str(directory)
            or doc["generation"] != generation.digest.hex()
            or doc["ordinary_tables"] != pin["ordinary_tables"]
            or not isinstance(doc["tables"], dict)
            or {n: r["active"]["policy_id"] for n, r in doc["tables"].items()}
            != pin["tables"]
        ):
            raise ValueError("stale managed directory or policy")
        for components, resource, bindings in _components(doc, table_files):
            fleet.envelope_bindings.extend(bindings)
            fleet.components(
                RetainedDependencies(components, True),
                digest=None,
                receipt_sha256=pin["sha256"],
                **resource,
            )
            count += 1
    return count
