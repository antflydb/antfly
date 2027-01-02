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

"""Pin the small kind fixture's uncompacted epoch-one QuePaxa journals."""

import base64
from dataclasses import dataclass
import hashlib

from recovery.evidence import canonical_json_sha256, data_root_id
from recovery.quepaxa import Shard, applied_checkpoint, data_directories
from recovery.quepaxa_journals import SELECTOR_NAME, TRANSFER_NAMES


def initial_wal_digest(cursors):
    """The predecessor cut proven by all three stopped init containers."""
    return canonical_json_sha256(["antfly/kind-initial-wals/v1", cursors])


def _layout(node, groups):
    # A selected WAL has a separately wrapped snapshot. The kind roles only
    # rotate the initial directory envelopes. Also reject a missing selector
    # with a staged generation, an installed base or an interrupted transfer.
    voters = [
        "/disk/replicas/" + Shard.wal_path(group, node, 1).removesuffix("/wal")
        for group in groups
    ]
    if len(voters) not in (1, 3) or len(set(voters)) != len(voters):
        raise ValueError("invalid kind WAL group roster")
    reserved = " ".join(
        f'"$voter/{name}"' for name in sorted({SELECTOR_NAME, *TRANSFER_NAMES})
    )
    guard = f"""kind_initial_layout() {{
    for voter in {" ".join(voters)}; do
        group=${{voter%/*}}
        root=${{group%/*}}
        for dir in "$root" "$group" "$voter" "$voter/wal"; do
            test -d "$dir" && test ! -L "$dir" && test -r "$dir" && test -x "$dir" || exit 45
        done
        for entry in {reserved} "$voter"/quepaxa-wal-* "$voter"/quepaxa-retired-wal-* "$root/quepaxa-history-archives" "$group"/node-*-quepaxa-epoch-* "$group"/node-*-learner.partial "$group"/node-*-learner-*.snapshot; do
            if test -e "$entry" || test -L "$entry"; then
                echo 'unsupported kind QuePaxa generation or transfer' >&2
                exit 45
            fi
        done
        for file in "$root/root_identity.checkpoint" "$voter/quepaxa-applied.v1" "$voter/wal/directory.key"; do
            test -f "$file" && test ! -L "$file" && test -s "$file" || exit 45
        done
    done
}}"""
    paths = ["/disk/replicas/root_identity.checkpoint"]
    paths.extend(f"{voter}/quepaxa-applied.v1" for voter in voters)
    return guard, paths


@dataclass(frozen=True)
class InitialWals:
    node: int
    incarnation: str
    root: bytes
    cursors: tuple[tuple[int, bytes], ...]

    def encoded(self):
        return {str(group): cursor.hex() for group, cursor in self.cursors}

    def stopped_guard(self, targets):
        shards = []
        for group, cursor in self.cursors:
            app, _ = applied_checkpoint(cursor, group, allow_restored=False)
            shards.append(Shard(group, app))
        if list(targets) != data_directories(
            self.node, self.incarnation, data_root_id(self.root).hex(), shards
        ):
            raise ValueError("kind rotation targets differ from pinned data voter")
        guard, paths = _layout(self.node, [shard.group for shard in shards])
        metadata = [self.root, *(cursor for _, cursor in self.cursors)]
        pins = "\n".join(
            f"    digest=$(head -c {len(raw) + 1} {path} | sha256sum)\n"
            f'    test "${{digest%% *}}" = {hashlib.sha256(raw).hexdigest()} || exit 45'
            for raw, path in zip(metadata, paths, strict=True)
        )
        # The selected voter is stopped. No cursor or root may advance
        # between inventory, interruption and resume on this PVC.
        return f"""{guard}
kind_check_pins() {{
    kind_initial_layout
{pins}
    kind_initial_layout
}}"""


def sample_initial_wals(run, kube, node, groups, incarnation):
    guard, paths = _layout(node, groups)
    # Read only fixed-size metadata from a single pod, bracketed by the
    # selector checks. One extra byte exposes a truncated or oversized file.
    script = f"""{guard}
kind_initial_layout
for member in {" ".join(paths)}; do
    head -c 133 "$member" | base64 | tr -d '\\n'
    printf '\\n'
done
kind_initial_layout"""
    output = run(kube + ["exec", f"voter-{node}", "--", "sh", "-ec", script])
    lines = output.splitlines()
    if len(lines) != len(paths):
        raise ValueError("incomplete kind data checkpoint inventory")
    root, *cursors = (base64.b64decode(line, validate=True) for line in lines)
    return InitialWals(
        node, incarnation, root, tuple(zip(groups, cursors, strict=True))
    )
