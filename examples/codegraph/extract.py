"""Extract symbols, calls, imports and inheritance from a source tree.

Prototype extractor for the Antfly code graph. It walks tree-sitter syntax
trees and emits one JSON record per file. Names are not resolved here; see
resolve.py.
"""

from __future__ import annotations

import json
import os
import re
import sys
from concurrent.futures import ProcessPoolExecutor

import tree_sitter as ts
import tree_sitter_language_pack as pack

EXT_LANG = {
    ".zig": "zig",
    ".go": "go",
    ".ts": "typescript",
    ".tsx": "tsx",
    ".js": "javascript",
    ".jsx": "javascript",
    ".mjs": "javascript",
    ".py": "python",
    ".rs": "rust",
}

SKIP_DIRS = {
    "node_modules",
    "dist",
    "build",
    "vendor",
    "third_party",
    "deps",
    "testdata",
    "generated",
    "oapi",
    ".git",
    "zig-out",
    ".zig-cache",
    "target",
    "__pycache__",
    "antfarm",
    ".worktrees",
    "prebuilt",
}
SKIP_FILE = re.compile(
    r"(generated|\.gen\.|\.pb\.go$|\.min\.js$|\.d\.ts$|_pb2|unicode_data|/tables\.zig$)"
)
MAX_BYTES = 32 * 1024 * 1024

# node type -> symbol kind
DEFS = {
    "zig": {"function_declaration": "function", "test_declaration": "test"},
    "go": {
        "function_declaration": "function",
        "method_declaration": "method",
        "type_spec": "type",
    },
    "python": {"function_definition": "function", "class_definition": "class"},
    "rust": {
        "function_item": "function",
        "function_signature_item": "function",
        "struct_item": "type",
        "enum_item": "type",
        "trait_item": "type",
        "mod_item": "module",
        "union_item": "type",
    },
}
_JS = {
    "function_declaration": "function",
    "generator_function_declaration": "function",
    "class_declaration": "class",
    "abstract_class_declaration": "class",
    "interface_declaration": "type",
    "type_alias_declaration": "type",
    "enum_declaration": "type",
    "method_definition": "method",
}
DEFS["typescript"] = DEFS["tsx"] = DEFS["javascript"] = _JS

ZIG_CONTAINERS = {
    "struct_declaration",
    "enum_declaration",
    "union_declaration",
    "opaque_declaration",
}
JS_FUNC_VALUES = {"arrow_function", "function_expression", "function"}
CALL_NODES = {"call_expression", "call", "new_expression"}
MEMBER_NODES = {
    "field_expression",
    "selector_expression",
    "member_expression",
    "attribute",
    "scoped_identifier",
    "generic_function",
}
IDENT_NODES = {
    "identifier",
    "property_identifier",
    "field_identifier",
    "type_identifier",
    "shorthand_property_identifier",
    "package_identifier",
}

_parsers: dict[str, ts.Parser] = {}


def parser_for(lang: str) -> ts.Parser:
    if lang not in _parsers:
        _parsers[lang] = ts.Parser(pack.get_language(lang))
    return _parsers[lang]


def text(node) -> str:
    return node.text.decode("utf-8", "replace")


def callee(node):
    """Return (receiver, name) for the callee expression of a call."""
    if node is None:
        return None
    t = node.type
    if t in IDENT_NODES:
        return (None, text(node))
    if t in MEMBER_NODES:
        named = node.named_children
        if not named:
            return None
        if t == "generic_function":
            return callee(named[0])
        last, first = named[-1], named[0]
        if last.type not in IDENT_NODES:
            return None
        if first.type in IDENT_NODES:
            recv = text(first)
        elif first.type in ("self", "this"):
            recv = "self"
        elif first.type in MEMBER_NODES and first.named_children:
            inner = first.named_children[-1]
            recv = text(inner) if inner.type in IDENT_NODES else ""
        else:
            recv = ""
        if recv == "this":
            recv = "self"
        return (recv, text(last))
    return None


def signature(node, src: bytes) -> str:
    body = node.child_by_field_name("body")
    end = (
        body.start_byte
        if body is not None
        else min(node.end_byte, node.start_byte + 300)
    )
    sig = src[node.start_byte : end].decode("utf-8", "replace")
    return " ".join(sig.split())[:300]


def doc_comment(node, lines: list[bytes]) -> str:
    out = []
    i = node.start_point[0] - 1
    while i >= 0 and len(out) < 8:
        s = lines[i].strip()
        if s.startswith((b"///", b"//", b"#", b"*", b"/**")) and not s.startswith(
            b"#["
        ):
            out.append(s.lstrip(b"/#*! ").decode("utf-8", "replace"))
            i -= 1
        else:
            break
    doc = " ".join(reversed(out))
    if not doc and node.type in ("function_definition", "class_definition"):
        body = node.child_by_field_name("body")
        if body is not None and body.named_children:
            first = body.named_children[0]
            if (
                first.type == "expression_statement"
                and first.named_children
                and first.named_children[0].type == "string"
            ):
                doc = " ".join(text(first.named_children[0]).strip("\"' \n").split())
    return doc[:400]


def extract_file(args):
    root, rel = args
    lang = EXT_LANG[os.path.splitext(rel)[1]]
    try:
        with open(os.path.join(root, rel), "rb") as f:
            src = f.read()
    except OSError:
        return None
    if len(src) > MAX_BYTES or b"\x00" in src[:4096]:
        return None
    tree = parser_for(lang).parse(src)
    lines = src.split(b"\n")
    defs = DEFS[lang]
    symbols, calls, imports, extends = [], [], [], []

    def add_symbol(node, name, kind, parent, sig_node=None):
        sig_node = sig_node or node
        symbols.append(
            {
                "name": name,
                "kind": kind,
                "parent": parent,
                "start": sig_node.start_point[0] + 1,
                "end": sig_node.end_point[0] + 1,
                "sig": signature(sig_node, src),
                "doc": doc_comment(sig_node, lines),
            }
        )
        return len(symbols) - 1

    def zig_import(node, name):
        for ch in node.named_children:
            n = ch
            while n is not None and n.type == "field_expression":
                n = n.named_children[0] if n.named_children else None
            if (
                n is not None
                and n.type == "builtin_function"
                and text(n).startswith("@import")
            ):
                m = re.search(r'@import\("([^"]+)"\)', text(n))
                if m:
                    imports.append(
                        {
                            "alias": name,
                            "target": m.group(1),
                            "line": node.start_point[0] + 1,
                        }
                    )

    # Iterative walk carrying the enclosing symbol index.
    stack = [(tree.root_node, -1)]
    while stack:
        node, scope = stack.pop()
        t = node.type
        child_scope = scope
        if t in defs:
            name_node = node.child_by_field_name("name")
            name = None
            kind = defs[t]
            if lang == "zig" and t == "test_declaration":
                s = next(
                    (
                        c
                        for c in node.named_children
                        if c.type in ("string", "identifier")
                    ),
                    None,
                )
                name = "test " + text(s).strip('"') if s is not None else "test"
            elif name_node is not None:
                name = text(name_node)
            if name:
                parent = scope
                if lang == "go" and t == "method_declaration":
                    recv = node.child_by_field_name("receiver")
                    m = (
                        re.search(
                            r"\*?\s*([A-Za-z_]\w*)\s*(\[[^\]]*\])?\s*\)\s*$", text(recv)
                        )
                        if recv is not None
                        else None
                    )
                    if m:
                        parent = ("type", m.group(1))
                if (
                    kind == "function"
                    and scope >= 0
                    and symbols[scope]["kind"] in ("type", "class")
                ):
                    kind = "method"
                child_scope = add_symbol(node, name, kind, parent)
                if t in (
                    "class_declaration",
                    "abstract_class_declaration",
                    "class_definition",
                    "interface_declaration",
                ):
                    for ch in node.children:
                        if ch.type in (
                            "class_heritage",
                            "argument_list",
                            "extends_type_clause",
                            "extends_clause",
                        ):
                            for idn in re.findall(r"[A-Za-z_]\w*", text(ch)):
                                if idn not in (
                                    "extends",
                                    "implements",
                                    "object",
                                    "metaclass",
                                ):
                                    extends.append({"from": child_scope, "name": idn})
        elif lang == "zig" and t == "variable_declaration":
            named = node.named_children
            if named and named[0].type == "identifier":
                name = text(named[0])
                if any(c.type in ZIG_CONTAINERS for c in named[1:]):
                    child_scope = add_symbol(node, name, "type", scope)
                else:
                    zig_import(node, name)
        elif lang == "rust" and t == "impl_item":
            ty = node.child_by_field_name("type")
            if ty is not None:
                tname = re.match(r"[A-Za-z_]\w*", text(ty))
                if tname:
                    child_scope = add_symbol(node, tname.group(0), "impl", scope)
                    tr = node.child_by_field_name("trait")
                    if tr is not None:
                        m = re.match(r"[A-Za-z_]\w*", text(tr))
                        if m:
                            extends.append({"from": child_scope, "name": m.group(0)})
        elif t == "variable_declarator" and lang in ("typescript", "tsx", "javascript"):
            value = node.child_by_field_name("value")
            name_node = node.child_by_field_name("name")
            if (
                value is not None
                and name_node is not None
                and name_node.type == "identifier"
                and value.type in JS_FUNC_VALUES
            ):
                outer = (
                    node.parent.parent
                    if node.parent is not None
                    and node.parent.parent is not None
                    and node.parent.parent.type == "export_statement"
                    else node.parent
                )
                child_scope = add_symbol(
                    node, text(name_node), "function", scope, sig_node=outer or node
                )
        elif t in CALL_NODES:
            fn = node.child_by_field_name("function") or node.child_by_field_name(
                "constructor"
            )
            c = callee(fn)
            if c:
                calls.append(
                    {
                        "from": scope,
                        "recv": c[0],
                        "name": c[1],
                        "line": node.start_point[0] + 1,
                    }
                )
        elif t in ("jsx_opening_element", "jsx_self_closing_element"):
            nm = node.child_by_field_name("name")
            if nm is not None and text(nm)[:1].isupper():
                c = callee(nm)
                if c:
                    calls.append(
                        {
                            "from": scope,
                            "recv": c[0],
                            "name": c[1],
                            "line": node.start_point[0] + 1,
                        }
                    )
        elif t == "import_spec":  # go
            path = node.child_by_field_name("path")
            alias = node.child_by_field_name("name")
            if path is not None:
                p = text(path).strip('"`')
                imports.append(
                    {
                        "alias": text(alias)
                        if alias is not None
                        else p.rsplit("/", 1)[-1],
                        "target": p,
                        "line": node.start_point[0] + 1,
                    }
                )
            continue
        elif t == "import_statement" and lang in ("typescript", "tsx", "javascript"):
            source = node.child_by_field_name("source")
            if source is not None:
                target = text(source).strip("\"'`")
                names = []
                for m in re.finditer(
                    r"(?:(\w+)\s+as\s+)?(\w+)\s*(?:,|\}|from)", text(node)
                ):
                    if m.group(2) not in ("import", "type", "from"):
                        names.append(m.group(2))
                imports.append(
                    {
                        "alias": "",
                        "names": names,
                        "target": target,
                        "line": node.start_point[0] + 1,
                    }
                )
            continue
        elif t in ("import_from_statement", "import_statement") and lang == "python":
            s = text(node)
            m = re.match(r"from\s+([.\w]+)\s+import\s+(.+)", s, re.DOTALL)
            if m:
                names = [
                    x.strip().split(" as ")[-1].strip("() \n")
                    for x in m.group(2).split(",")
                ]
                imports.append(
                    {
                        "alias": "",
                        "names": [n for n in names if n],
                        "target": m.group(1),
                        "line": node.start_point[0] + 1,
                    }
                )
            else:
                for m2 in re.finditer(
                    r"([.\w]+)(?:\s+as\s+(\w+))?", s[len("import") :]
                ):
                    imports.append(
                        {
                            "alias": m2.group(2) or m2.group(1).rsplit(".", 1)[-1],
                            "target": m2.group(1),
                            "line": node.start_point[0] + 1,
                        }
                    )
            continue
        for ch in reversed(node.children):
            if ch.child_count or ch.type in IDENT_NODES:
                stack.append((ch, child_scope))

    return {
        "path": rel,
        "lang": lang,
        "lines": len(lines),
        "symbols": symbols,
        "calls": calls,
        "imports": imports,
        "extends": extends,
    }


def source_files(root: str):
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(
            d for d in dirnames if d not in SKIP_DIRS and not d.startswith(".")
        )
        for fn in sorted(filenames):
            ext = os.path.splitext(fn)[1]
            if ext in EXT_LANG:
                rel = os.path.relpath(os.path.join(dirpath, fn), root)
                if not SKIP_FILE.search(rel):
                    yield rel


def main():
    root, out = sys.argv[1], sys.argv[2]
    files = list(source_files(root))
    n = 0
    with open(out, "w") as f, ProcessPoolExecutor(max_workers=os.cpu_count()) as pool:
        for rec in pool.map(extract_file, [(root, r) for r in files], chunksize=16):
            if rec is not None:
                f.write(json.dumps(rec) + "\n")
                n += 1
    print(f"extracted {n}/{len(files)} files from {root}", file=sys.stderr)


if __name__ == "__main__":
    main()
