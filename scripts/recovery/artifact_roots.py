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

"""Authenticate retained and independently restored artifact trees."""

from pathlib import Path

from . import operation_control
from .authority import pin_file
from .generations import current_generations, root_generation
from .key_dependency import descriptor_fields
from .native import native_report, verification_timeout
from .retained_bindings import ROOT_EVIDENCE
from .retained_dependencies import retained_dependencies
from .retained_inventory import ARTIFACT_ROOTS


DEFAULT_ROOT_BYTES = 64 * 1024**3


class RootVerificationError(ValueError):
    pass


def artifact_generation(root, limit, *, independent):
    # Each restored tree stays on its root device. Retained live trees
    # may span devices and must still count toward key retirement.
    return root_generation(
        root.absolute(), limit, independent=independent, single_filesystem=independent
    )


def authenticate_artifact_root(
    copy,
    args,
    root,
    keyring,
    profile_generation=None,
    *,
    independent=False,
    expected_tree=None,
    authorities=(),
):
    """Return only authenticated fields and the inputs to recheck before publication."""
    observed = list(pin_file(Path(keyring).absolute()))
    if profile_generation is not None:
        observed.append(profile_generation)
    limit = DEFAULT_ROOT_BYTES if args.max_input_bytes is None else args.max_input_bytes
    generation = artifact_generation(root, limit, independent=independent)
    operation_control.reserve_input(args, root, generation.size)
    if expected_tree is not None and generation != expected_tree:
        raise RootVerificationError("source_changed")
    if not current_generations(authorities) or not current_generations(observed):
        raise RootVerificationError("source_changed")
    observed.append((root.absolute(), generation))
    command = [
        args.antfly,
        "storage",
        ARTIFACT_ROOTS[copy["format"]][0],
        root,
        copy["owner"] if copy["format"] == "workflow_artifacts" else copy["namespace"],
        keyring,
    ]
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    report = native_report(command, verification_timeout(args))
    if not current_generations(observed):
        raise RootVerificationError("source_changed")
    if (
        any(
            report[field] != copy[field]
            for field in ("format", "sha256", "namespace", "envelope_sha256")
        )
        or report["file_count"] != generation.files
        or report["physical_bytes"] != generation.size
    ):
        raise RootVerificationError("root_inventory_mismatch")
    proof = {field: report[field] for field in ("format", "sha256", *ROOT_EVIDENCE)}
    if copy["format"] == "workflow_artifacts":
        proof["owner"] = copy["owner"]
    proof.update(descriptor_fields(report))
    retained_dependencies(proof, False)
    return proof, observed
