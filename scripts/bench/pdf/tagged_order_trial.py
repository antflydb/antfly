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

"""Conservative page-level experiment for direct, single-run H2/P leaves."""

from pypdf.generic import ArrayObject, DictionaryObject, IndirectObject, NumberObject


def tagged_order(reader, page, native):
    """Return the original page object verbatim whenever ownership is uncertain."""

    def decline(reason):
        return native, reason

    root = reader.trailer["/Root"].get("/StructTreeRoot")
    if root is None or page.rotation or native["diagnostics"]["actual_text_incomplete"]:
        return decline("unsupported page")
    tree = root.get_object()
    if not isinstance(tree, DictionaryObject):
        return decline("invalid structure tree")
    leaves = tree.get("/K")
    if not isinstance(leaves, ArrayObject) or not 2 <= len(leaves) <= 256:
        return decline("unsupported structure")
    parent_tree = tree.get("/ParentTree")
    parent_tree = parent_tree.get_object() if parent_tree else None
    nums = (
        parent_tree.get("/Nums") if isinstance(parent_tree, DictionaryObject) else None
    )
    if (
        not isinstance(nums, ArrayObject)
        or len(nums) != 2
        or nums[0] != page.get("/StructParents")
    ):
        return decline("unresolved parent tree")
    owners = nums[1]
    content = page.get_contents()
    if content is None:
        return decline("empty page")
    painted = {}
    mcid = None
    for args, op in content.operations:
        if op == b"BDC":
            if (
                mcid is not None
                or len(args) != 2
                or args[0] not in ("/P", "/H2")
                or not isinstance(args[1], DictionaryObject)
                or set(args[1]) != {"/MCID"}
            ):
                return decline("unsupported marked content")
            mcid = args[1].get("/MCID")
            if not isinstance(mcid, NumberObject) or mcid in painted:
                return decline("invalid MCID")
        elif op == b"EMC":
            if mcid not in painted:
                return decline("empty or unbalanced content")
            mcid = None
        elif op == b"Tj":
            if (
                mcid is None
                or mcid in painted
                or len(args) != 1
                or not isinstance(args[0], str)
            ):
                return decline("ambiguous paint")
            painted[mcid] = str(args[0])
        elif op not in {b"BT", b"ET", b"Tf", b"Td"}:
            return decline("unsupported operator")
    if mcid is not None or not isinstance(owners, ArrayObject):
        return decline("incomplete ownership")
    runs = native["runs"]
    paint_runs = sorted(runs, key=lambda run: run["paint_order"])
    if len(paint_runs) != len(painted) or len(painted) != len(leaves):
        return decline("unattributed native text")
    by_mcid = {}
    for index, ((key, operand), run) in enumerate(
        zip(painted.items(), paint_runs, strict=True)
    ):
        if run["paint_order"] != index or run["text"] != operand or run["span"] is None:
            return decline("unattributed native text")
        by_mcid[key] = run
    if (
        native["semantic_spans"]
        or native["has_unrendered_annotations"]
        or native["outline_fallback"]
    ):
        return decline("unsupported geometry")
    seen = set()
    ordered = []
    roles = set()
    for ref in leaves:
        if not isinstance(ref, IndirectObject):
            return decline("invalid leaf reference")
        leaf = ref.get_object()
        if not isinstance(leaf, DictionaryObject):
            return decline("invalid leaf")
        key = leaf.get("/K")
        role = leaf.get("/S")
        if (
            leaf.get("/Pg") != page.indirect_reference
            or leaf.get("/P") != root
            or "/ActualText" in leaf
            or role not in ("/H2", "/P")
            or not isinstance(key, NumberObject)
            or key not in painted
            or key in seen
            or key < 0
            or key >= len(owners)
            or owners[key] != ref
        ):
            return decline("inconsistent leaf")
        roles.add(role)
        seen.add(key)
        ordered.append(by_mcid[key])
    if seen != set(painted) or roles != {"/H2", "/P"}:
        return decline("incomplete structure")
    # Only emit a candidate when every non-whitespace source byte belongs to a
    # decoded run. Preserve geometry and rebuild offsets against candidate bytes.
    source = native["text"].encode()
    end = 0
    for run in sorted(runs, key=lambda r: r["span"]["start"]):
        start, stop = run["span"]["start"], run["span"]["end"]
        if (
            not end <= start < stop <= len(source)
            or source[end:start].strip()
            or source[start:stop] != run["text"].encode()
            or not run["bbox"]
        ):
            return decline("inconsistent run offsets")
        end = stop
    if source[end:].strip():
        return decline("loose text")
    output = bytearray()
    regions = []
    for run in ordered:
        start = len(output)
        output.extend(run["text"].encode())
        regions.append(dict(run, span={"start": start, "end": len(output)}))
        output.extend(b"\n")
    # Trial result intentionally exposes only the reprojected text and regions.
    return {"text": output.decode(), "runs": regions}, "accepted"
