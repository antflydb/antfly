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

"""GCS generation identity and retained copy inventory."""

import re
from datetime import UTC, datetime

from .object_inventory import generation_key, valid_object_text
from .retirement_targets import KMS_KEY, NUMBER


SCOPE = ("project_number", "bucket", "prefix")


# Use the same partial response in generation listings and direct object GETs.
# Omitting customerEncryption would make customer-supplied keys indistinguishable
# from provider-managed encryption when no Cloud KMS resource is present.
OBJECT_ENCRYPTION_FIELDS = "kmsKeyName,customerEncryption"
OBJECT_LIFECYCLE_FIELDS = "timeDeleted,softDeleteTime,restoreToken"


def encryption_key(metadata, *, bucket_default=False):
    """Only an absent key field can describe a resource without a KMS pin."""
    if not isinstance(metadata, dict) or "customerEncryption" in metadata:
        raise ValueError("unsupported GCS encryption metadata")
    field = "defaultKmsKeyName" if bucket_default else "kmsKeyName"
    if field not in metadata:
        return None
    key = metadata[field]
    if not isinstance(key, str) or not KMS_KEY.fullmatch(key):
        raise ValueError("invalid GCS encryption key")
    return key


def _provider_time(value):
    # Compare full provider precision even though datetime truncates to microseconds.
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z",
        value,
    ):
        return None
    try:
        return datetime.fromisoformat(value), value[:-1].partition(".")[2].ljust(9, "0")
    except ValueError:
        return None


def _observed(instant, completed_at):
    if instant is None:
        return False
    if completed_at is None:
        return instant[0] <= datetime.now(UTC)
    # The collector records its completion time only to the second.
    return instant[0].replace(microsecond=0) <= completed_at


def valid_bucket_revision(created, metageneration, *, completed_at=None):
    """A bucket name can be reused. Pin its creation instant and metadata revision."""
    return (
        _observed(_provider_time(created), completed_at)
        and isinstance(metageneration, str)
        and NUMBER.fullmatch(metageneration) is not None
    )


def valid_bucket_identity(bucket, name, project_number):
    return (
        isinstance(bucket, dict)
        and bucket.get("name") == name
        and bucket.get("projectNumber") == project_number
        and valid_bucket_revision(
            bucket.get("timeCreated"), bucket.get("metageneration")
        )
    )


def _deletion_time(value, *, created=None, completed_at=None):
    instant = _provider_time(value)
    if not _observed(instant, completed_at):
        raise ValueError("invalid GCS deletion time")
    if created is not None:
        start = _provider_time(created)
        if start is None or instant < start:
            raise ValueError("GCS deletion predates the bucket")
    return value


def generation_state(item, *, created=None):
    """Preserve the deletion event that selected the provider's generation state."""
    if "softDeleteTime" in item:
        return {
            "state": "soft_deleted",
            "deleted_at": _deletion_time(item["softDeleteTime"], created=created),
        }
    if "timeDeleted" in item:
        return {
            "state": "noncurrent",
            "deleted_at": _deletion_time(item["timeDeleted"], created=created),
        }
    return {"state": "live"}


def identity(row, *, created=None, completed_at=None):
    state, name, generation, token = (
        row.get(field) for field in ("state", "name", "generation", "restore_token")
    )
    if (
        state not in ("live", "noncurrent", "soft_deleted")
        or not valid_object_text(name)
        or not isinstance(generation, str)
        or not NUMBER.fullmatch(generation)
        or (
            token is not None
            and (state != "soft_deleted" or not valid_object_text(token))
        )
    ):
        raise ValueError("invalid GCS generation identity")
    if "deleted_at" in row:
        if state == "live":
            raise ValueError("live GCS generation has a deletion time")
        _deletion_time(row["deleted_at"], created=created, completed_at=completed_at)
    return generation_key(row)


def generation_identities(rows, prefix, *, created=None, completed_at=None):
    if not valid_object_text(prefix, allow_empty=True):
        raise ValueError("invalid GCS inventory prefix")
    identities = set()
    live = set()
    for row in rows:
        copy = identity(row, created=created, completed_at=completed_at)
        name, _, _, state = copy
        if copy in identities or not name.startswith(prefix):
            raise ValueError("duplicate or out-of-scope retained GCS generation")
        if state == "live":
            if name in live:
                raise ValueError("multiple live GCS generations for one object")
            live.add(name)
        identities.add(copy)
    if len({copy[:3] for copy in identities}) != len(identities):
        raise ValueError("conflicting retained GCS generation states")
    return identities


def inventory_copies(inventory):
    if (
        not isinstance(inventory, dict)
        or set(inventory) != {"version", *SCOPE, "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or not isinstance(inventory["project_number"], str)
        or not NUMBER.fullmatch(inventory["project_number"])
        or not isinstance(inventory["bucket"], str)
        or not re.fullmatch(r"[a-z0-9][a-z0-9._-]*[a-z0-9]", inventory["bucket"])
        or not isinstance(inventory["prefix"], str)
        or not isinstance(inventory["copies"], list)
    ):
        raise ValueError("invalid GCS retirement inventory")
    for row in inventory["copies"]:
        if not isinstance(row, dict) or set(row) - {
            "state",
            "name",
            "generation",
            "restore_token",
        }:
            raise ValueError("invalid retained GCS generation")
    return generation_identities(inventory["copies"], inventory["prefix"])
