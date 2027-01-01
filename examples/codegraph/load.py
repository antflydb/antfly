"""Resolve extracted names and load the code graph into Antfly.

Usage: load.py <antfly-url> <table> <repo>=<extract.jsonl>=<checkout-root> ...

One document per file and per symbol. Edges (contains, calls, imports,
extends) are written as `_edges` on the source document, so replacing a
document retires its old edges. Resolution is name-based with scope hints
(same file, import aliases, enclosing type, Go package); it is not a type
checker. Ambiguous calls are dropped rather than guessed.
"""

from __future__ import annotations

import collections
import json
import os
import posixpath
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

CALLABLE = {"function", "method", "class", "type"}
WORD = re.compile(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+")
TS_EXTS = ("", ".ts", ".tsx", ".js", ".jsx", "/index.ts", "/index.tsx", "/index.js")
MAX_GLOBAL = 2
EDGE_TYPES = ["contains", "calls", "imports", "extends"]


def split_ident(s: str) -> list[str]:
    return [w.lower() for w in WORD.findall(s)]


class Repo:
    def __init__(self, name: str, records: str | list, root: str):
        """`records` is an extract.py JSONL path or its parsed file records."""
        self.name, self.root = name, root
        if isinstance(records, str):
            with open(records) as fh:
                records = [json.loads(line) for line in fh]
        # Resolution annotates records in place; keep the caller's copies clean.
        self.files = [dict(f) for f in sorted(records, key=lambda f: f["path"])]
        self.paths = {f["path"] for f in self.files}
        self.sym = []  # dicts: file, name, kind, parent(gid|-1), key, ...
        self.file_names = collections.defaultdict(lambda: collections.defaultdict(list))
        self.dir_names = collections.defaultdict(lambda: collections.defaultdict(list))
        self.children = collections.defaultdict(lambda: collections.defaultdict(list))
        self.by_name = collections.defaultdict(list)
        self.stats = collections.Counter()
        self._index()

    def _index(self):
        go_types = {}
        for f in self.files:
            base = len(self.sym)
            f["base"] = base
            d = posixpath.dirname(f["path"])
            for s in f["symbols"]:
                gid = len(self.sym)
                p = s["parent"]
                parent = base + p if isinstance(p, int) and p >= 0 else -1
                rec = dict(
                    s,
                    file=f["path"],
                    parent=parent,
                    gid=gid,
                    lang=f["lang"],
                    pending=p if isinstance(p, list) else None,
                )
                self.sym.append(rec)
                if f["lang"] == "go" and s["kind"] == "type":
                    go_types[(d, s["name"])] = gid
        # Go methods attach to their receiver type in the same package.
        for s in self.sym:
            if s["pending"]:
                s["parent"] = go_types.get(
                    (posixpath.dirname(s["file"]), s["pending"][1]), -1
                )
                s["recv_type"] = s["pending"][1]
        seen = collections.Counter()
        for s in self.sym:
            chain, p = [s["name"]], s["parent"]
            while p >= 0 and len(chain) < 6:
                chain.append(self.sym[p]["name"])
                p = self.sym[p]["parent"]
            if s.get("recv_type") and s["parent"] < 0:
                chain.append(s["recv_type"])
            s["qual"] = ".".join(reversed(chain))
            # A key must survive edits elsewhere in the file, so a repeated
            # qualified name is numbered in source order, not by line.
            key = f"{self.name}:{s['file']}#{s['qual']}"
            seen[key] += 1
            s["key"] = key if seen[key] == 1 else f"{key}~{seen[key]}"
            if s["kind"] in CALLABLE:
                self.file_names[s["file"]][s["name"]].append(s["gid"])
                self.by_name[s["name"]].append(s["gid"])
                if s["parent"] < 0 or s.get("recv_type"):
                    self.dir_names[posixpath.dirname(s["file"])][s["name"]].append(
                        s["gid"]
                    )
                if s["parent"] >= 0:
                    self.children[s["parent"]][s["name"]].append(s["gid"])

    # ---- imports -------------------------------------------------------
    def go_modules(self):
        mods = {}
        for dirpath, dirnames, filenames in os.walk(self.root):
            dirnames[:] = [d for d in dirnames if d not in ("node_modules", ".git")]
            if "go.mod" in filenames:
                with open(os.path.join(dirpath, "go.mod")) as fh:
                    m = re.search(r"^module\s+(\S+)", fh.read(), re.MULTILINE)
                if m:
                    mods[m.group(1)] = os.path.relpath(dirpath, self.root).replace(
                        os.sep, "/"
                    )
        return mods

    def resolve_imports(self):
        mods = self.go_modules()
        dirs = {posixpath.dirname(p) for p in self.paths}
        py_suffix = collections.defaultdict(list)
        for p in self.paths:
            if p.endswith(".py"):
                parts = p[:-3].split("/")
                if parts[-1] == "__init__":
                    parts = parts[:-1]
                for i in range(len(parts)):
                    py_suffix[".".join(parts[i:])].append(p)
        for f in self.files:
            d = posixpath.dirname(f["path"])
            aliases, names, targets, external = {}, {}, set(), set()
            for imp in f["imports"]:
                t, target = imp["target"], None
                if f["lang"] == "zig":
                    if t.endswith(".zig"):
                        cand = posixpath.normpath(posixpath.join(d, t))
                        target = ("file", cand) if cand in self.paths else None
                elif f["lang"] == "go":
                    for mod, mdir in mods.items():
                        if t == mod or t.startswith(mod + "/"):
                            cand = posixpath.normpath(
                                posixpath.join(mdir, t[len(mod) :].lstrip("/"))
                            )
                            if cand in dirs:
                                target = ("dir", cand)
                elif f["lang"] in ("typescript", "tsx", "javascript"):
                    if t.startswith("."):
                        stem = posixpath.normpath(posixpath.join(d, t))
                        stem2 = re.sub(r"\.js$", "", stem)
                        for ext in TS_EXTS:
                            for st in (stem, stem2):
                                if st + ext in self.paths:
                                    target = ("file", st + ext)
                                    break
                            if target:
                                break
                elif f["lang"] == "python":
                    mod = t.lstrip(".")
                    cands = py_suffix.get(mod, [])
                    if t.startswith("."):
                        up = len(t) - len(mod)
                        basedir = d
                        for _ in range(up - 1):
                            basedir = posixpath.dirname(basedir)
                        rel = [
                            posixpath.join(basedir, mod.replace(".", "/") + ".py"),
                            posixpath.join(
                                basedir, mod.replace(".", "/"), "__init__.py"
                            ),
                        ]
                        cands = [c for c in rel if c in self.paths]
                    if len(cands) == 1:
                        target = ("file", cands[0])
                if target is None:
                    self.stats["imports_external"] += 1
                    external.add(imp.get("alias") or "")
                    external.update(imp.get("names", []))
                    continue
                self.stats["imports_resolved"] += 1
                if imp.get("alias"):
                    aliases[imp["alias"]] = target
                for n in imp.get("names", []):
                    names[n] = target
                    aliases.setdefault(n, target)
                if target[0] == "file":
                    targets.add(target[1])
            f["aliases"], f["names"], f["import_files"], f["external"] = (
                aliases,
                names,
                sorted(targets),
                external,
            )

    # ---- calls ---------------------------------------------------------
    def in_target(self, target, name, hint=None):
        table = self.file_names if target[0] == "file" else self.dir_names
        cands = table[target[1]].get(name, [])
        if len(cands) > 1 and hint:
            narrowed = [
                g
                for g in cands
                if self.sym[g]["parent"] >= 0
                and self.sym[self.sym[g]["parent"]]["name"] == hint
            ]
            cands = narrowed or cands
        if len(cands) > 1:
            top = [g for g in cands if self.sym[g]["parent"] < 0]
            cands = top or cands
        return cands if len(cands) <= MAX_GLOBAL else []

    def resolve_call(self, f, caller, recv, name):
        path, local = f["path"], self.file_names[f["path"]]
        if recv is None:
            cands = local.get(name, [])
            if cands:
                if len(cands) > 1 and caller >= 0:
                    same = [
                        g
                        for g in cands
                        if self.sym[g]["parent"] == self.sym[caller]["parent"]
                    ]
                    cands = (
                        same or [g for g in cands if self.sym[g]["parent"] < 0] or cands
                    )
                return cands[:MAX_GLOBAL], "file"
            if name in f["names"]:
                c = self.in_target(f["names"][name], name)
                if c:
                    return c, "import"
            if f["lang"] in ("go", "python"):
                c = self.dir_names[posixpath.dirname(path)].get(name, [])
                if 0 < len(c) <= MAX_GLOBAL:
                    return c, "package"
        elif recv in ("self", "this", "Self", "cls"):
            p = self.sym[caller]["parent"] if caller >= 0 else -1
            while p >= 0:
                c = self.children[p].get(name, [])
                if c:
                    return c[:MAX_GLOBAL], "self"
                p = self.sym[p]["parent"]
            c = [g for g in local.get(name, []) if self.sym[g]["parent"] < 0]
            if c:
                return c[:MAX_GLOBAL], "self"
        elif recv:
            if recv in f["external"]:
                return [], None  # call into a dependency outside the repo
            if recv in f["aliases"]:
                c = self.in_target(f["aliases"][recv], name, hint=recv)
                if c:
                    return c, "import"
            types = [
                g
                for g in local.get(recv, [])
                if self.sym[g]["kind"] in ("type", "class")
            ]
            if not types:
                glob = [
                    g
                    for g in self.by_name.get(recv, [])
                    if self.sym[g]["kind"] in ("type", "class")
                ]
                types = glob if len(glob) <= MAX_GLOBAL else []
            c = [g for t in types for g in self.children[t].get(name, [])]
            if c:
                return c[:MAX_GLOBAL], "type"
            c = local.get(name, [])
            if len(c) == 1:
                return c, "file"
        if recv is None and name in f["external"]:
            return [], None
        # Last resort: a repo-wide name match. Only distinctive (multi-word)
        # names qualify; Set, String or init would link unrelated code.
        glob = self.by_name.get(name, [])
        if 0 < len(glob) <= MAX_GLOBAL and len(split_ident(name)) >= 2:
            return glob, "name"
        return [], None

    def edges(self):
        """Yield (source_key, edge_type, target_key, metadata)."""
        out = collections.defaultdict(lambda: collections.defaultdict(dict))
        for f in self.files:
            fkey = f"{self.name}:{f['path']}"
            base = f["base"]
            for i, s in enumerate(f["symbols"]):
                rec = self.sym[base + i]
                src = self.sym[rec["parent"]]["key"] if rec["parent"] >= 0 else fkey
                out[src]["contains"][rec["key"]] = None
            for t in f["import_files"]:
                out[fkey]["imports"][f"{self.name}:{t}"] = None
            for e in f["extends"]:
                cands, _ = self.resolve_call(f, base + e["from"], None, e["name"])
                for g in cands:
                    if (
                        self.sym[g]["kind"] in ("type", "class")
                        and g != base + e["from"]
                    ):
                        out[self.sym[base + e["from"]]["key"]]["extends"][
                            self.sym[g]["key"]
                        ] = None
            for c in f["calls"]:
                caller = base + c["from"] if c["from"] >= 0 else -1
                cands, how = self.resolve_call(f, caller, c["recv"], c["name"])
                if not cands:
                    self.stats["calls_dropped"] += 1
                    continue
                self.stats["calls_" + how] += 1
                src = self.sym[caller]["key"] if caller >= 0 else fkey
                for g in cands:
                    tgt = self.sym[g]["key"]
                    if tgt != src:
                        out[src]["calls"].setdefault(
                            tgt, {"line": c["line"], "via": how}
                        )
        return out

    def documents(self):
        edges = self.edges()

        def edge_field(key):
            # Always send every edge type: a rewrite that omits `_edges` keeps
            # the document's previous edges, an explicit empty list retires them.
            e = edges.get(key, {})
            return {
                "_edges": {
                    "code": {
                        t: [
                            {"target": k, **({"metadata": m} if m else {})}
                            for k, m in list(e.get(t, {}).items())[:2000]
                        ]
                        for t in EDGE_TYPES
                    }
                }
            }

        for f in self.files:
            key = f"{self.name}:{f['path']}"
            yield (
                key,
                {
                    "repo": self.name,
                    "path": f["path"],
                    "kind": "file",
                    "lang": f["lang"],
                    "name": posixpath.basename(f["path"]),
                    "qual": f["path"],
                    "start_line": 1,
                    "end_line": f["lines"],
                    "search_text": " ".join(split_ident(f["path"])),
                    **edge_field(key),
                },
            )
        for s in self.sym:
            words = split_ident(s["qual"]) + split_ident(
                posixpath.splitext(s["file"])[0]
            )
            yield (
                s["key"],
                {
                    "repo": self.name,
                    "path": s["file"],
                    "kind": s["kind"],
                    "lang": s["lang"],
                    "name": s["name"],
                    "qual": s["qual"],
                    "start_line": s["start"],
                    "end_line": s["end"],
                    "signature": s["sig"],
                    "doc": s["doc"],
                    "search_text": " ".join([s["name"], s["qual"], *words, s["doc"]]),
                    **edge_field(s["key"]),
                },
            )


def create_table(client: httpx.Client, table: str):
    """Relational storage mode with indexes on the name columns.

    Cypher serves property predicates such as `MATCH (n:Node {name: $name})`
    from relational indexes. On a document-mode table the same predicate
    scans every document and exhausts the query budget. A relational table
    has a closed schema, so `_edges` is declared as a property.
    """
    kw = {"type": "string", "x-antfly-field": {"type": "keyword"}}
    tx = {"type": "string", "x-antfly-field": {"type": "text"}}
    num = {"type": "integer"}
    properties = {
        "repo": kw, "path": kw, "kind": kw, "lang": kw, "name": kw, "qual": kw,
        "search_text": tx, "doc": tx, "signature": {"type": "string"},
        "start_line": num, "end_line": num,
        # Set on a view's tombstone for a document its snapshot still holds.
        "deleted": {"type": "boolean"},
        "_edges": {"type": "object", "additionalProperties": True},
    }  # fmt: skip
    body = {
        "num_shards": 1,
        "schema": {
            "storage_mode": "relational",
            "default_type": "node",
            "relational_indexes": [
                {"name": f"{table}_by_{c}", "keys": [{"column": c}]}
                for c in ("name", "qual", "path")
            ],
            "document_schemas": {
                "node": {
                    "schema": {
                        "type": "object",
                        "additionalProperties": False,
                        "properties": properties,
                    }
                }
            },
        },
        "indexes": {
            "code": {"type": "graph", "edge_types": [{"name": t} for t in EDGE_TYPES]}
        },
    }
    r = client.post(f"/tables/{table}", json=body)
    if r.status_code >= 300 and "exist" not in r.text:
        raise SystemExit(f"create table failed: {r.status_code} {r.text[:300]}")


def no_edges() -> dict:
    return {"_edges": {"code": {t: [] for t in EDGE_TYPES}}}


def create_graph(
    client: httpx.Client, name: str, table: str, overlay: str | None = None
):
    """Named graph over the table, so Cypher can query it at /graphs/<name>/query.

    With an overlay table the graph reads as the view: a document in the
    overlay replaces the snapshot's document with the same key, a tombstone
    hides it, and relationships come from the replacing document.
    """
    labels = [{"name": "Node", "table": table}]
    rels = [
        {"name": t.upper(), "index": "code", "source_label": "Node", "target_label": "Node", "stored_type": t}
        for t in EDGE_TYPES
    ]  # fmt: skip
    if overlay:
        labels.append(
            {
                "name": "NodeView",
                "table": overlay,
                "overlay_of": "Node",
                "tombstone": "deleted",
            }
        )
        rels += [
            {"name": f"{t.upper()}_VIEW", "index": "code", "source_label": "NodeView", "target_label": "Node", "stored_type": t}
            for t in EDGE_TYPES
        ]  # fmt: skip
    definition = {"labels": labels, "relationships": rels}
    r = client.post(f"/graphs/{name}", json=definition)
    if r.status_code >= 300:
        # The graph exists. Rebind it, in case a table was dropped and recreated.
        current = client.get(f"/graphs/{name}")
        if current.status_code < 300:
            r = client.put(
                f"/graphs/{name}",
                json={
                    "expected_revision": current.json()["revision"],
                    "definition": definition,
                },
            )
    if r.status_code >= 300:
        print(
            f"warning: named graph {name} not created: {r.status_code} {r.text[:200]}",
            file=sys.stderr,
        )
        return False
    return True


def send_batches(
    client: httpx.Client,
    table: str,
    docs: list,
    deletes: list | None = None,
    label: str = "",
):
    """Write (key, document) pairs and delete keys, 500 per batch."""

    def send(body):
        # Antfly answers 429 table_backpressured while indexing catches up.
        for attempt in range(120):
            r = client.post(f"/tables/{table}/batch", json=body)
            if r.status_code < 300:
                return len(body.get("inserts") or body.get("deletes"))
            if r.status_code != 429 and attempt >= 5:
                break
            time.sleep(min(10, 1 + attempt))
        raise RuntimeError(f"batch failed: {r.status_code} {r.text[:300]}")

    bodies = [{"inserts": dict(docs[i : i + 500])} for i in range(0, len(docs), 500)]
    deletes = deletes or []
    bodies += [{"deletes": deletes[i : i + 500]} for i in range(0, len(deletes), 500)]
    t0, done = time.time(), 0
    with ThreadPoolExecutor(4) as pool:
        for n in pool.map(send, bodies):
            done += n
            if label and done % 50000 < 500:
                print(
                    f"  {label}: {done}/{len(docs) + len(deletes)}, {time.time() - t0:.0f}s",
                    file=sys.stderr,
                )


def resolve(name: str, records: str | list, root: str) -> list:
    """Resolved (key, document) pairs for one repository."""
    t0 = time.time()
    repo = Repo(name, records, root)
    repo.resolve_imports()
    docs = list(repo.documents())
    n_edges = sum(len(v) for _, d in docs for v in d["_edges"]["code"].values())
    print(
        f"{name}: {len(repo.files)} files, {len(repo.sym)} symbols, {n_edges} edges, resolved in {time.time() - t0:.0f}s",
        file=sys.stderr,
    )
    return docs


def main():
    url, table, specs = sys.argv[1], sys.argv[2], sys.argv[3:]
    client = httpx.Client(base_url=url.rstrip("/") + "/db/v1", timeout=600)
    create_table(client, table)
    create_graph(client, table, table)
    for spec in specs:
        name, jsonl, root = spec.split("=")
        docs = resolve(name, jsonl, root)
        t0 = time.time()
        send_batches(client, table, docs, label=name)
        print(
            f"{name}: loaded {len(docs)} docs in {time.time() - t0:.0f}s",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
