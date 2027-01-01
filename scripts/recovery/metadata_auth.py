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

"""Pin the local account store alongside a stopped catalog or data voter."""

from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat
import subprocess

from .authority import pin_file, read_bytes
from .drills import verify_denial_diagnostic
from .envelope_rotation import require, verification_command
from .evidence import (
    auth_root_id,
    data_root_id,
    file_generation,
    pin_inventory_file,
    unique_fields,
    validate_data_root,
)
from .native import run_command
from .quepaxa import (
    CATALOG_APP,
    CATALOG_STORES,
    catalog_directory,
    metadata_role,
    parse_consensus_owner,
)
from .replica_directories import Directory, data_auth_path, raft_catalog_location
from .retained_inventory import pin_inventory_mount, validate_standalone_mounts


def catalog_auth_path(catalog):
    """Only resolvePaths' default replica layout determines a sibling auth store."""
    if catalog.parts[-2:] != ("metadata", "replicas"):
        return None
    return catalog.with_name("auth")


def default_catalog_auth(catalog, pins):
    auth = catalog_auth_path(catalog)
    return _default_auth(auth, pins, "catalog") if auth is not None else None


DATA_AUTH_KEYRINGS = (
    "ANTFLY_AUTH_DIRECTORY_KEYRING",
    "ANTFLY_STANDALONE_WORKFLOW_KEYRING",
    "ANTFLY_RAFT_METADATA_KEYRING",
    "ANTFLY_QUEPAXA_METADATA_KEYRING",
    "ANTFLY_RAFT_PRIMARY_KEYRING",
    "ANTFLY_QUEPAXA_PRIMARY_KEYRING",
)


def declared_data_auth(root, args, pins):
    """Match auth_directory.Protection.keyringPath(null) when exported by the host."""
    sibling = default_data_auth(root, pins)
    selected = args.auth_root or args.independent_auth_root
    independent = args.independent_auth_root is not None
    if independent:
        require(
            args.auth_keyring is not None
            and args.auth_profile
            and args.auth_profile.strip()
            and args.auth_profile
            not in (args.inventory_profile, args.retained_profile),
            "independent auth requires a distinct --auth-profile and --auth-keyring",
        )
    else:
        require(
            args.auth_keyring is None and args.auth_profile is None,
            "auth keyring and profile require --independent-auth-root",
        )
    if selected is None and sibling is None:
        return None
    path = selected.absolute() if selected is not None else sibling
    require(
        (sibling is None or sibling == path)
        and path.resolve(strict=True) == path
        and not path.is_relative_to(root)
        and not root.is_relative_to(path),
        "expected the separate physical data auth root",
    )
    configured = next(
        (os.environ[n] for n in DATA_AUTH_KEYRINGS if n in os.environ), None
    )
    if configured is not None:
        allowed = (
            (args.auth_keyring,) if independent else (args.current, args.successor)
        )
        require(
            configured and any(Path(configured).samefile(ring) for ring in allowed),
            "declared data auth keyring differs from runtime selection",
        )
    else:
        require(
            selected is not None,
            "declare --auth-root or --independent-auth-root for the data account store",
        )
    return path


def default_data_auth(root, pins):
    """Data uses BASE/metadata/auth, outside BASE/data/replicas."""
    path = data_auth_path(root)
    if path is None:
        return None
    parent = path.parent
    try:
        info = parent.lstat()
    except FileNotFoundError:
        # The host may have authentication disabled. Pin the parent that
        # would have to change for a sibling installation to appear.
        pins.setdefault(parent.parent, file_generation(parent.parent.lstat()))
        return None
    if not stat.S_ISDIR(info.st_mode) or parent.resolve(strict=True) != parent:
        raise ValueError("expected a physical data auth parent")
    return _default_auth(path, pins, "data")


def _default_auth(auth, pins, family):
    # Fence an absent or empty auth directory too. The host
    # creates an empty directory even when authentication is disabled.
    parent = auth.parent
    pins.setdefault(parent, file_generation(parent.lstat()))
    if any(p.name.startswith("auth.restore-stage-") for p in parent.iterdir()):
        raise ValueError(f"pending {family} auth generation")
    try:
        info = auth.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISDIR(info.st_mode) or auth.resolve(strict=True) != auth:
        raise ValueError("expected a separate physical auth directory")
    pins.setdefault(auth, file_generation(info))
    return auth if any(auth.iterdir()) else None


def _inventory_auth(root, pins, resolve):
    # Only a missing replica volume explains a missing auth ancestor. A bad
    # sibling on a mounted voter is still an invalid inventory.
    if root in pins and pins[root] is None:
        return None
    try:
        return resolve(root, pins)
    except FileNotFoundError:
        if pin_inventory_mount(root, pins):
            raise
        return None


def require_data_auth(copies, base, pins):
    """Check primary inventories independently of voter-supplied path labels."""
    declared = set()
    disks = set()
    for item in copies:
        if item["format"] != "directory_key" or "disposition" in item:
            continue
        store = Path(os.path.abspath(base / item["path"])).parent
        if auth_root_id(item["owner"]) is not None:
            declared.add(store)
        # WAL, apply and detached snapshot rotations have their own scope.
        if store.name == "api-transaction-sessions":
            disks.add(store.parent)
        else:
            primary = store.parent if store.name == "change_journal" else store
            if primary.name == "table-db" and primary.parent.name.startswith("group-"):
                disks.add(primary.parent.parent)
    for root in disks:
        account = _inventory_auth(root, pins, default_data_auth)
        if account is not None and account not in declared:
            raise ValueError(
                "data inventory requires --auth-root for the account store"
            )


def require_catalog_auth(copies, base, pins):
    """A local inventory must include each co-mounted live or retained account store."""
    declared = set()
    catalogs = set()
    for item in copies:
        if item["format"] != "directory_key" or "disposition" in item:
            continue
        path = Path(os.path.abspath(base / item["path"]))
        owner = item["owner"]
        if auth_root_id(owner) is not None:
            declared.add(path)
            continue
        store = path.parent
        if "replicas" not in store.parts:
            continue
        if owner.startswith("antfly/metadata-raft/"):
            location = raft_catalog_location(store, owner)
        elif role := metadata_role(owner):
            suffix = Path(CATALOG_STORES[role]).parts
            if (
                store.parts[-len(suffix) :] != suffix
                or parse_consensus_owner(owner)[1] != CATALOG_APP
            ):
                continue
            location = catalog_directory(store, owner, {})
        else:
            continue
        if location:
            catalogs.add(location[0])
    for catalog in catalogs:
        auth = _inventory_auth(catalog, pins, default_catalog_auth)
        if auth and auth / "directory.key" not in declared:
            raise ValueError(
                "catalog inventory requires --auth-root for the account store"
            )


@dataclass(frozen=True)
class AuthMount:
    root: Path
    device: int
    inode: int
    owner: str
    role: str

    @classmethod
    def capture(cls, root, info, role):
        identity = read_bytes(pin_file(root / "root_identity.checkpoint"), limit=32)
        owner = "antfly/auth-store/v1/" + data_root_id(identity).hex()
        return cls(root, info.st_dev, info.st_ino, owner, role)

    def document(self):
        return dict(
            root=str(self.root),
            device=self.device,
            inode=self.inode,
            owner=self.owner,
            role=self.role,
        )

    @classmethod
    def parse(cls, doc, catalog, *, inherited_role="metadata"):
        if not isinstance(doc, dict) or doc.keys() != {
            "root",
            "device",
            "inode",
            "owner",
            "role",
        }:
            raise ValueError("invalid auth mount")
        path = Path(doc["root"])
        if (
            not path.is_absolute()
            or str(path) != doc["root"]
            or ".." in path.parts
            or catalog.is_relative_to(path)
            or path.is_relative_to(catalog)
            or type(doc["device"]) is not int
            or doc["device"] < 0
            or type(doc["inode"]) is not int
            or doc["inode"] <= 0
            or doc["role"] not in ("auth", inherited_role)
            or auth_root_id(doc["owner"]) is None
        ):
            raise ValueError("invalid auth mount binding")
        return cls(path, doc["device"], doc["inode"], doc["owner"], doc["role"])

    def target(self):
        return Directory(self.role, str(self.root), self.owner)

    def validate(self, generations):
        if generations.get(self.root, ())[:2] != (self.device, self.inode):
            raise ValueError("auth mount changed")
        validate_data_root(self.root, generations, {}, auth_root_id(self.owner))

    def check_publication(self, pins=None):
        validate_standalone_mounts(
            [
                {
                    "format": "directory_key",
                    "owner": self.owner,
                    "path": str(self.root / "directory.key"),
                }
            ],
            key_descriptors=True,
            mount_pins={} if pins is None else pins,
        )

    def verify_independent(
        self, binary, rings, pins, *, family="catalog", deadline=None, memory_bytes=None
    ):
        """Exclude both rotation generations without using the separate auth key."""
        self.check_publication(pins)
        self.validate(pins)
        path = self.root / "directory.key"
        pins[path] = file_generation(path.lstat())
        _, digest = pin_inventory_file(path, pins[path], {})
        for ring in rings:
            result = run_command(
                verification_command(binary, self.root, self.owner, ring),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=30,
                deadline=deadline,
                memory_bytes=memory_bytes,
                check=False,
            )
            require(
                result.returncode == 1,
                "catalog auth may share metadata keys, include --auth-root"
                if family == "catalog"
                else "data auth may share primary keys, include --auth-root",
            )
            verify_denial_diagnostic(
                result.stdout, result.stderr, "storage", "Unavailable"
            )
        # These are exclusion controls. Fleet reconciliation still needs
        # a positive receipt and cold recovery under the independent key.
        return digest

    def verify(self, binary, ring, receipt, *, deadline=None, memory_bytes=None):
        # Verify the actual users and policies using the same owner derivation
        # as the host. A matching wrapping key alone cannot prove this.
        result = run_command(
            [binary, "storage", "verify-auth-store", self.root, ring],
            check=True,
            timeout=60,
            deadline=deadline,
            memory_bytes=memory_bytes,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL if memory_bytes is not None else subprocess.PIPE,
        )
        report = json.loads(result.stdout, object_pairs_hook=unique_fields)
        if (
            report.get("version") != 1
            or report.get("owner") != self.owner
            or report.get("directory") != receipt
            or any(
                type(report.get(k)) is not int or report[k] < 0
                for k in ("user_records", "policy_records")
            )
        ):
            raise ValueError("auth audit differs from directory receipt")


def collect_mount(directory):
    """Authenticate the physical owner and require exactly the account LSM."""
    from .retained_inventory import directory_envelope_members

    extra = directory_envelope_members(directory, track_payloads=True)
    keys, required, observed, snapshots = extra
    if keys != {directory / "directory.key"} or not required <= keys or snapshots:
        raise ValueError("unexpected catalog auth directory inventory")
    mount = AuthMount.capture(directory, directory.lstat(), "auth")
    mount.validate(observed)
    mount.check_publication()
    return mount, extra


def add_arguments(parser):
    parser.add_argument(
        "--auth-root",
        action="append",
        nargs=3,
        default=[],
        metavar=("REPLICA_ROOT", "AUTH_ROOT", "AUTH_PROFILE"),
        help="Bind this separate metadata/auth store to a declared live or retained replica root.",
    )


def catalog_auth_roots(entries):
    roots = {}
    for catalog, path, profile in entries:
        catalog = Path(catalog).absolute()
        if catalog in roots or not isinstance(profile, str) or not profile.strip():
            raise ValueError("invalid or repeated catalog auth binding")
        roots[catalog] = Path(path).absolute(), profile
    return roots
