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

from pypdf.errors import PdfReadError
from pypdf.generic import (
    ArrayObject,
    DictionaryObject,
    FloatObject,
    IndirectObject,
    NullObject,
    NumberObject,
)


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
    if isinstance(leaves, IndirectObject):
        try:
            document = leaves.get_object()
            if (
                isinstance(document, DictionaryObject)
                and document.get("/S") == "/Document"
                and len(reader.pages) == 1
            ):
                return nested_document_order(tree, page, native)
        except PdfReadError:
            return decline("unresolved document tree")
        return decline("unsupported structure")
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


def nested_document_order(tree, page, native):
    """Qualify a single-page Word-style structure against native paint and UTF-8 spans."""
    from collections import defaultdict

    def require(condition):
        if not condition:
            raise ValueError("incomplete tagged ownership")

    try:
        require(
            not native["semantic_spans"]
            and not native["has_unrendered_annotations"]
            and not native["outline_fallback"]
        )
        parent_tree = tree["/ParentTree"]
        nums = parent_tree["/Nums"]
        require(
            "/Kids" not in parent_tree
            and isinstance(nums, ArrayObject)
            and len(nums) == 2
            and isinstance(nums[0], NumberObject)
            and nums[0] == page.get("/StructParents")
        )
        owners = nums[1].get_object()
        require(isinstance(owners, ArrayObject))
        order = {}
        visited = set()

        def walk(ref, parent, depth=0):
            require(
                isinstance(ref, IndirectObject)
                and ref not in visited
                and depth < 12
                and len(visited) < 256
            )
            visited.add(ref)
            obj = ref.get_object()
            require(
                isinstance(obj, DictionaryObject)
                and obj.get("/P") == parent
                and obj.get("/Type", "/StructElem") == "/StructElem"
                and set(obj) <= {"/K", "/S", "/P", "/Pg", "/Type"}
            )
            kids, role = obj["/K"], obj["/S"]
            if isinstance(kids, NumberObject):
                require(
                    role in ("/H1", "/H2", "/P", "/LBody")
                    and obj.get("/Pg") == page.indirect_reference
                    and 0 <= kids < len(owners)
                    and owners[kids] == ref
                    and kids not in order
                )
                order[kids] = role
            else:
                require(role in ("/Document", "/L", "/LI") and "/Pg" not in obj)
                raw = obj.raw_get("/K")
                for child in kids if isinstance(kids, ArrayObject) else [raw]:
                    walk(child, ref, depth + 1)

        walk(tree.raw_get("/K"), tree.indirect_reference)
        require(order)
        require(
            set(order)
            == {
                i for i, owner in enumerate(owners) if not isinstance(owner, NullObject)
            }
        )
        runs = defaultdict(list)
        for run in native["runs"]:
            runs[run["paint_order"]].append(run)
        pieces = defaultdict(list)
        key = None
        entered = set()
        shows = 0
        for args, op in page.get_contents().operations:
            if op == b"BDC":
                require(key is None and len(args) == 2 and set(args[1]) == {"/MCID"})
                key = args[1]["/MCID"]
                require(
                    isinstance(key, NumberObject)
                    and key in order
                    and key not in entered
                    and args[0] == order[key]
                )
                entered.add(key)
            elif op == b"EMC":
                require(key in entered and pieces[key])
                key = None
            elif op in (b"Tj", b"TJ"):
                require(key is not None and shows in runs)
                require(len(args) == 1)
                if op == b"TJ":
                    values = args[0]
                    require(
                        isinstance(values, ArrayObject)
                        and all(
                            isinstance(v, (str, bytes, NumberObject, FloatObject))
                            for v in values
                        )
                    )
                else:
                    require(isinstance(args[0], (str, bytes)))
                    values = args
                raw = b"".join(
                    v.original_bytes if hasattr(v, "original_bytes") else bytes(v)
                    for v in values
                    if isinstance(v, (bytes, str))
                )
                group = runs.pop(shows)
                # Zig serializes valid UTF-8 byte slices as JSON strings and
                # other byte slices as arrays of unsigned bytes.
                native_bytes = (r["raw_text"] for r in group)
                require(
                    raw
                    == b"".join(
                        v.encode("utf-8") if isinstance(v, str) else bytes(v)
                        for v in native_bytes
                    )
                )
                pieces[key].extend(group)
                shows += 1
            else:
                require(
                    op
                    in {
                        b"BT",
                        b"ET",
                        b"Tf",
                        b"Td",
                        b"TD",
                        b"Tm",
                        b"Tc",
                        b"Tw",
                        b"cs",
                        b"scn",
                    }
                )
        require(key is None and not runs and entered == set(order))
        source = native["text"].encode()
        end = 0
        for run in sorted(
            native["runs"], key=lambda r: r["span"]["start"] if r["span"] else -1
        ):
            span = run["span"]
            if span is None:
                require(not run["text"].strip())
                continue
            a, b = span["start"], span["end"]
            require(
                end <= a < b <= len(source)
                and not source[end:a].strip()
                and source[a:b].strip() == run["text"].encode().strip()
                and run["bbox"]
            )
            end = b
        require(not source[end:].strip())
        out = bytearray()
        regions = []
        for key in order:
            previous = None
            for run in sorted(
                (r for r in pieces[key] if r["span"]), key=lambda r: r["span"]["start"]
            ):
                a, b = run["span"]["start"], run["span"]["end"]
                if previous is not None:
                    require(not source[previous:a].strip())
                    out.extend(source[previous:a])
                start = len(out)
                out.extend(source[a:b])
                regions.append(
                    dict(
                        run,
                        text=source[a:b].decode(),
                        span={"start": start, "end": len(out)},
                    )
                )
                previous = b
            out.extend(b"\n")
        return {"text": out.decode(), "runs": regions}, "accepted"
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, PdfReadError):
        return native, "unsupported nested structure"
