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

"""Pin the independent auth store alongside a stopped catalog voter."""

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
from .quepaxa import (
    CATALOG_APP,
    CATALOG_STORES,
    catalog_directory,
    metadata_role,
    parse_consensus_owner,
)
from .replica_directories import Directory, raft_catalog_location
from .retained_inventory import validate_standalone_mounts


def default_catalog_auth(catalog, pins):
    """Only resolvePaths' default replica layout determines a sibling auth store."""
    if catalog.parts[-2:] != ("metadata", "replicas"):
        return None
    auth = catalog.with_name("auth")
    # Fence an absent or empty auth directory too. The metadata host
    # creates an empty directory even when authentication is disabled.
    parent = auth.parent
    pins.setdefault(parent, file_generation(parent.lstat()))
    if any(p.name.startswith("auth.restore-stage-") for p in parent.iterdir()):
        raise ValueError("pending catalog auth generation")
    try:
        info = auth.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISDIR(info.st_mode) or auth.resolve(strict=True) != auth:
        raise ValueError("expected a separate physical auth directory")
    pins.setdefault(auth, file_generation(info))
    return auth if any(auth.iterdir()) else None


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
        auth = default_catalog_auth(catalog, pins)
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
    def parse(cls, doc, catalog):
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
            or doc["role"] not in ("auth", "metadata")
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

    def verify_independent(self, binary, rings, pins):
        """Exclude both metadata generations without requesting the separate auth key."""
        self.check_publication(pins)
        self.validate(pins)
        path = self.root / "directory.key"
        pins[path] = file_generation(path.lstat())
        _, digest = pin_inventory_file(path, pins[path], {})
        for ring in rings:
            result = subprocess.run(
                verification_command(binary, self.root, self.owner, ring),
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
                check=False,
            )
            require(
                result.returncode == 1,
                "catalog auth may share metadata keys, include --auth-root",
            )
            verify_denial_diagnostic(
                result.stdout, result.stderr, "storage", "Unavailable"
            )
        # These are exclusion controls. Fleet reconciliation still needs
        # a positive receipt and cold recovery under the independent key.
        return digest

    def verify(self, binary, ring, receipt):
        # Verify the actual users and policies using the same owner derivation
        # as the host. A matching wrapping key alone cannot prove this.
        result = subprocess.run(
            [binary, "storage", "verify-auth-store", self.root, ring],
            check=True,
            timeout=60,
            stdin=subprocess.DEVNULL,
            capture_output=True,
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


def add_arguments(parser):
    parser.add_argument(
        "--auth-root",
        action="append",
        nargs=3,
        default=[],
        metavar=("REPLICA_ROOT", "AUTH_ROOT", "AUTH_PROFILE"),
        help="Bind this separate metadata/auth store to a declared live or retained catalog root.",
    )


def catalog_auth_roots(entries):
    roots = {}
    for catalog, path, profile in entries:
        catalog = Path(catalog).absolute()
        if catalog in roots or not isinstance(profile, str) or not profile.strip():
            raise ValueError("invalid or repeated catalog auth binding")
        roots[catalog] = Path(path).absolute(), profile
    return roots
