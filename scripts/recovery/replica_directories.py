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

"""Physical store identities shared by Raft and QuePaxa voters."""

import hashlib
import re
import stat
from pathlib import Path
from typing import NamedTuple


STANDALONE_METADATA_OWNER = "antfly/standalone/metadata/v1"


def data_auth_path(disk):
    """Only the default data replica path determines the host's account path."""
    if disk.parts[-2:] == ("data", "replicas"):
        return disk.parent.parent / "metadata" / "auth"
    return None


def standalone_metadata_store(store):
    """A standalone projection has no paired consensus WAL."""
    return store.parts[-3:] == ("metadata", "local-state", "metadata-apply-store")


def standby_activation_root(store):
    """Only installed catalogs and credentials use these physical locations."""
    if standalone_metadata_store(store):
        generation = store.parent.parent.parent
    elif store.parts[-2:] == ("metadata", "auth"):
        generation = store.parent.parent
    else:
        return None
    if generation.parent.name == "live-generations":
        return generation.parent.parent
    return None


_WAL_PATH = re.compile(
    r"(?:^|/)group-[1-9][0-9]*/node-(?P<node>[1-9][0-9]*)"
    r"(?:(?P<raft>/raft-log/state-wal)|(?:-quepaxa-epoch-(?P<epoch>[1-9][0-9]*))?"
    r"(?:/quepaxa-wal-(?P<generation>[0-9a-f]{32}))?/wal)\Z"
)


def replica_wal_path(directory):
    """Match only canonical group/node WAL locations, without normalizing staging paths."""
    return _WAL_PATH.search(str(directory))


def voter_walk_root(store, owner=None):
    """Minimum physical walk needed for a voter store to represent its replica."""
    wal = replica_wal_path(store)
    if wal and not wal["raft"]:
        # The generation selector and partial transfers are at the voter
        # root. A successor can also retain a separately wrapped snapshot
        # beside its initial WAL, before it has a selector.
        return store.parents[1] if wal["generation"] else store.parent
    # Catalog and agent voters have no group/node prefix. A detached data
    # voter can also lose that prefix. The pinned WAL owner still identifies
    # the root where an interrupted repair can leave a wrapped transfer.
    if store.name == "wal" and owner and owner.startswith("quepaxa-wal/"):
        if re.fullmatch(r"quepaxa-wal-[0-9a-f]{32}", store.parent.name):
            return store.parents[1]
        return store.parent
    return store


# The incoming learner and pre-publication successor are never serving roots.
# Promotion moves the successor into the selected cohort directory.
PRIVATE_HANDOFF_DIRS = {"managed-incoming", "managed-successors"}
MANAGED_GENERATION_DIRS = {
    *PRIVATE_HANDOFF_DIRS,
    "cohort-rotation",
    "cohort-rotation-input",
    "cohort-recovery",
}


def managed_wal_path(directory):
    """Private and selected generations retain a logged Raft WAL under an opaque owner."""
    parts = Path(directory).parts
    return (
        len(parts) >= 4
        and parts[-4] in MANAGED_GENERATION_DIRS
        and parts[-2:] == ("raft-log", "state-wal")
    )


_TABLE_PATH = re.compile(
    r"(?:^|/)group-[1-9][0-9]*/(?P<table>table-db"
    r"(?P<frozen>\.frozen-import-[0-9a-f]{64}(?:\.generation-images/[0-9a-f]{64})?"
    r"|/frozen-archive-[0-9a-f]{64})?"
    r"(?P<journal>/change_journal)?)\Z"
)


def live_table_root(path):
    return (
        path.name == "table-db"
        and re.fullmatch("group-[1-9][0-9]*", path.parent.name) is not None
    )


def replica_table_path(directory):
    """Classify live and historical table roles after removing exchange suffixes."""
    normalized = re.sub(
        r"\.restore-stage-[a-fA-F0-9]+-[a-fA-F0-9]+(?=/|\Z)", "", str(directory)
    )
    return normalized, _TABLE_PATH.search(normalized)


def physical_table_role(directory, match):
    """Keep the physical group even when an ancestor disk is itself staged."""
    group = directory.parents[match["table"].count("/")]
    # The normalized role identifies a key owner. Only the current primary
    # and journal may advance while their stopped siblings stay pinned.
    retained = directory not in (group / "table-db", group / "table-db/change_journal")
    return group, retained


class Directory(NamedTuple):
    role: str
    path: str
    owner: str


RAFT_CATALOG_GROUP = (1 << 63) | 1


def mount_digest(root, generations, directories, domain):
    digest = hashlib.sha256(domain)
    identities = set()
    for suffix in ("", *sorted(directories)):
        generation = generations.get(root / suffix)
        if not generation or not generation[1] or generation[:2] in identities:
            raise ValueError("missing or repeated rotation directory")
        identities.add(generation[:2])
        digest.update(f"{suffix}\x00{generation[0]}:{generation[1]}\n".encode())
    return digest.hexdigest()


def raft_catalog_mount_digest(root, generations, node):
    directories = [t.path for t in raft_catalog_targets(node)]
    if root / CATALOG_JOBS in generations:
        directories.append(CATALOG_JOBS)
    return mount_digest(
        root,
        generations,
        directories,
        b"antfly/raft/metadata-mount/v1\x00",
    )


def raft_catalog_stores(node):
    """Store labels differ from the shared keyring role."""
    return dict(zip(("wal", "apply"), raft_catalog_targets(node), strict=True))


def raft_catalog_identity(owner):
    if not owner.startswith("antfly/metadata-raft/"):
        return None
    node = owner.rsplit("/", 1)[-1]
    if re.fullmatch(r"[1-9][0-9]{0,19}", node):
        for role, target in raft_catalog_stores(int(node)).items():
            if target.owner == owner:
                return role, int(node)
    raise ValueError("invalid Raft catalog owner")


def raft_catalog_location(store, owner):
    """Resolve native Raft catalog pairs independently of the operator's labels."""
    if owner == STANDALONE_METADATA_OWNER and standalone_metadata_store(store):
        return None
    wal = replica_wal_path(store)
    journal = (
        wal and wal["raft"] and store.parents[2].name == f"group-{RAFT_CATALOG_GROUP}"
    )
    projection = store.name == "metadata-apply-store" and (
        store.parent.name != "metadata" or owner.startswith("antfly/metadata-raft/")
    )
    if not journal and not projection:
        return None
    identity = raft_catalog_identity(owner)
    if identity is None:
        raise ValueError("expected Raft catalog owner")
    role, node = identity
    root = store.parents[3] if journal else store.parent
    target = raft_catalog_targets(node)[0 if journal else 1]
    if owner != target.owner or store != root / target.path:
        raise ValueError("Raft catalog owner differs from physical role")
    return root, role, node


def raft_catalog_targets(node):
    """The Raft catalog journal and projection share a ring and distinct owners."""
    if type(node) is not int or not 0 < node < 1 << 64:
        raise ValueError("invalid Raft catalog voter")
    group = RAFT_CATALOG_GROUP
    return [
        Directory(
            "metadata",
            f"group-{group}/node-{node}/raft-log/state-wal",
            f"antfly/metadata-raft/wal/v1/{group}/{node}",
        ),
        Directory(
            "metadata",
            "metadata-apply-store",
            f"antfly/metadata-raft/apply/v1/{group}/{node}",
        ),
    ]


def _validate_root(root):
    if (
        not isinstance(root, str)
        or not re.fullmatch(r"[0-9a-f]{32}", root)
        or not int(root, 16)
    ):
        raise ValueError("invalid data root")


def root_projection(root):
    _validate_root(root)
    return Directory(
        "data", "data-apply-store", f"antfly/data-raft/apply/v1/{root}/root"
    )


def transaction_sessions(root):
    _validate_root(root)
    return Directory(
        "primary", "api-transaction-sessions", f"antfly/data-sessions/v1/{root}"
    )


def root_directories(root):
    return [root_projection(root), transaction_sessions(root)]


def _validate_group(group):
    if type(group) is not int or not 0 < group < 2**64:
        raise ValueError("invalid apply group")


def group_projection(root, group):
    _validate_root(root)
    _validate_group(group)
    return Directory(
        "data",
        f"data-apply-groups/group-{group}",
        f"antfly/data-raft/apply/v1/{root}/group-{group}",
    )


def table_owners(backend, root, group, *, frozen=False):
    """Mirror replica_protection.zig's backend and little-endian group binding."""
    _validate_root(root)
    _validate_group(group)
    if backend not in ("raft", "quepaxa"):
        raise ValueError("invalid consensus backend")
    primary = hashlib.sha256(
        b"antfly/embedded/directory-table-owner/v1\0"
        + f"antfly/{backend}/table-root/v1/{root}".encode()
        + group.to_bytes(8, "little")
    ).hexdigest()
    if frozen:
        primary = hashlib.sha256(
            f"antfly/{backend}/frozen-primary/v1\0".encode() + primary.encode()
        ).hexdigest()
    journal = hashlib.sha256(
        f"antfly/{backend}/change-journal/v1\0".encode() + primary.encode()
    ).hexdigest()
    return primary, journal


def table_directories(backend, root, group):
    """Return both independently enrolled live stores in physical path order."""
    primary, journal = table_owners(backend, root, group)
    path = f"group-{group}/table-db"
    return (
        Directory("primary", path, primary),
        Directory("primary", path + "/change_journal", journal),
    )


# Keep the persisted role tags in sync with workflow_directory.Role.
WORKFLOW_ROLES = {
    "api-transaction-sessions": None,
    "api-restore-jobs": "restore",
    "api-research-jobs": "research",
    "api-repair-jobs": "repair",
    "incoming-graph-routes": "incoming_graph",
}


def workflow_owner(session, role):
    if role is None:
        return session
    return hashlib.sha256(
        f"antfly/api-workflow/v1/{role}/{session}".encode()
    ).hexdigest()


# Distributed issuers allocate a dedicated directory only on first use.
# Standalone and Lite continue to share the already inventoried repair store.
DATA_JOBS = "api-artifact-reprocess-jobs"
CATALOG_JOBS = "metadata-api-artifact-reprocess-jobs"
ISSUER_JOBS = {DATA_JOBS: "primary", CATALOG_JOBS: "metadata"}


def job_directory(name, parent_owner):
    return Directory(
        ISSUER_JOBS[name], name, workflow_owner(parent_owner, "artifact_reprocess")
    )


def add_catalog_jobs(targets):
    """The optional issuer shares the projection ring, never the QuePaxa WAL."""
    parent = targets["apply" if "apply" in targets else "metadata"]
    targets[CATALOG_JOBS] = job_directory(CATALOG_JOBS, parent.owner)


def job_sibling(store, owner):
    """Derive the local issuer only from a data session or catalog projection."""
    if store.name == "api-transaction-sessions" and owner.startswith(
        "antfly/data-sessions/v1/"
    ):
        return store.parent, job_directory(DATA_JOBS, owner)
    if store.name == "metadata-apply-store":
        if owner.startswith("antfly/metadata-raft/apply/v1/"):
            return store.parent, job_directory(CATALOG_JOBS, owner)
        parts = owner.split("/")
        if (
            store.parent.name == "metadata"
            and len(parts) == 6
            and parts[0] == "quepaxa-metadata"
            and parts[3] == str(RAFT_CATALOG_GROUP)
        ):
            return store.parent.parent, job_directory(CATALOG_JOBS, owner)
    return None


def jobs_present(root, name):
    """An existing issuer requires a complete logged envelope, even if empty."""
    if any(
        member.name.startswith(name + ".restore-stage-") for member in root.iterdir()
    ):
        raise ValueError("pending artifact reprocess generation")
    try:
        kind = (root / name).lstat().st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISDIR(kind):
        raise ValueError("expected a physical artifact reprocess directory")
    return True


def validate_workflow_inventory(rosters, copies):
    """Reconstruct each expected physical role from the independently pinned root."""
    if not isinstance(rosters, list):
        raise ValueError("invalid standalone workflow inventory")
    roots = {}
    required = set()
    for row in rosters:
        if (
            not isinstance(row, dict)
            or row.keys() != {"root", "session_owner", "lite"}
            or type(row["lite"]) is not bool
            or not isinstance(row["root"], str)
            or not isinstance(row["session_owner"], str)
            or not re.fullmatch(
                r"antfly/data-sessions/v1/[0-9a-f]{32}", row["session_owner"]
            )
            or row["session_owner"].endswith("0" * 32)
        ):
            raise ValueError("invalid standalone workflow roster")
        root = Path(row["root"])
        if (
            root.anchor != "/"
            or str(root) != row["root"]
            or ".." in root.parts
            or root in roots
            or "\x00" in row["root"]
        ):
            raise ValueError("invalid standalone workflow root")
        roots[root] = row["session_owner"]
        for name, role in WORKFLOW_ROLES.items():
            if not row["lite"] or role not in (None, "repair"):
                required.add(root / name / "directory.key")

    seen = set()
    for copy in copies:
        if copy["format"] != "directory_key" or "disposition" in copy:
            continue
        path = Path(copy["path"])
        name = path.parent.name
        if name not in WORKFLOW_ROLES or path.name != "directory.key":
            continue
        root = path.parent.parent
        if root not in roots and WORKFLOW_ROLES[name] is None:
            # Raft and QuePaxa voter inventories also include a session store.
            continue
        if (
            root not in roots
            or path in seen
            or str(path) != copy["path"]
            or copy["owner"] != workflow_owner(roots[root], WORKFLOW_ROLES[name])
        ):
            raise ValueError("standalone workflow envelope differs from roster")
        seen.add(path)
    if required - seen:
        raise ValueError("incomplete standalone workflow inventory")
