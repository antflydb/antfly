"""MCP server exposing the Antfly code graph to coding agents.

Environment:
  ANTFLY_URL        Antfly base URL (default http://127.0.0.1:8080)
  CODEGRAPH_TABLE   table holding the graph (default code)
  CODEGRAPH_GRAPH   named graph for Cypher (default: the table name)
  CODEGRAPH_ROOTS   repo=checkout pairs, comma separated, used to read source
"""

from __future__ import annotations

import logging
import os
import re

import httpx
from mcp.server.fastmcp import FastMCP

URL = os.environ.get("ANTFLY_URL", "http://127.0.0.1:8080").rstrip("/") + "/db/v1"
TABLE = os.environ.get("CODEGRAPH_TABLE", "code")
GRAPH = os.environ.get("CODEGRAPH_GRAPH", TABLE)
ROOTS = dict(
    p.split("=", 1)
    for p in os.environ.get("CODEGRAPH_ROOTS", "").split(",")
    if "=" in p
)
FIELDS = [
    "repo",
    "path",
    "kind",
    "name",
    "qual",
    "start_line",
    "end_line",
    "signature",
    "doc",
]
IDENT = re.compile(r"^[A-Za-z_][\w.]*$")

mcp = FastMCP("antfly-codegraph")
http = httpx.Client(timeout=60)
logging.getLogger("httpx").setLevel(logging.WARNING)


def query(body: dict) -> dict:
    r = http.post(f"{URL}/tables/{TABLE}/query", json=body)
    r.raise_for_status()
    return r.json()["responses"][0]


def hits(body: dict) -> list[dict]:
    return [dict(h["_source"], key=h["_id"]) for h in query(body)["hits"]["hits"]]


def filters(
    repo: str | None, kind: str | None, extra: list[dict] | None = None
) -> dict | None:
    conj = list(extra or [])
    if repo:
        conj.append({"term": {"field": "repo", "value": repo}})
    if kind:
        conj.append({"term": {"field": "kind", "value": kind}})
    if not conj:
        return None
    return conj[0] if len(conj) == 1 else {"conjuncts": conj}


def loc(d: dict) -> str:
    return f"{d.get('repo')}/{d.get('path')}:{d.get('start_line')}"


def line(d: dict) -> str:
    sig = d.get("signature") or ""
    return f"{d.get('kind')} {d.get('qual')}  {loc(d)}-{d.get('end_line')}" + (
        f"  | {sig[:140]}" if sig and d.get("kind") != "file" else ""
    )


def rank(ds: list[dict]) -> list[dict]:
    def is_test(d):
        return (
            d.get("kind") == "test"
            or (d.get("qual") or "").startswith("test ")
            or "test" in (d.get("path") or "").lower()
        )

    return sorted(ds, key=is_test)


def find(symbol: str, repo: str | None, limit: int = 5) -> list[dict]:
    """Resolve a key, qualified name or bare name to symbol documents."""
    if "#" in symbol or (":" in symbol and "/" in symbol):
        found = hits({"filter_query": {"ids": [symbol]}, "limit": 1, "fields": FIELDS})
        if found:
            return found
        symbol = symbol.rsplit("#", 1)[-1]
    for field in ("qual", "name"):
        value = symbol if field == "qual" else symbol.rsplit(".", 1)[-1]
        f = filters(repo, None, [{"term": {"field": field, "value": value}}])
        found = rank(hits({"filter_query": f, "limit": 50, "fields": FIELDS}))
        if field == "name" and "." in symbol:
            found = [d for d in found if d["qual"].endswith(symbol)] or found
        if found:
            return found[:limit]
    return []


def read_source(d: dict, max_lines: int) -> str:
    root = ROOTS.get(d.get("repo", ""))
    if not root:
        return ""
    try:
        with open(
            os.path.join(root, d["path"]), encoding="utf-8", errors="replace"
        ) as f:
            lines = f.readlines()
    except OSError:
        return ""
    start, end = d["start_line"], d["end_line"]
    out = [
        f"{i:>6}  {lines[i - 1].rstrip()}"
        for i in range(start, min(end, start + max_lines - 1) + 1)
        if i <= len(lines)
    ]
    if end - start + 1 > max_lines:
        out.append(
            f"        ... {end - start + 1 - max_lines} more lines (read {d['path']}:{start + max_lines}-{end})"
        )
    return "\n".join(out)


def neighbors(key: str, direction: str, edge_types: list[str], depth: int, limit: int):
    res = query(
        {
            "limit": 0,
            "graph_queries": {
                "n": {
                    "index": "code",
                    "traverse": {
                        "start": {"identities": [{"key": key, "table": TABLE}]},
                        "direction": direction,
                        "edge_types": edge_types,
                        "max_depth": depth,
                        "limit": limit,
                        "include_paths": True,
                        "include_documents": True,
                        "fields": FIELDS,
                    },
                }
            },
        }
    )["graph_results"]["n"]
    out = []
    for n in res.get("nodes", []):
        d = dict(n.get("document") or {}, key=n["key"], depth=n.get("depth", 1))
        edges = n.get("path_edges") or []
        if edges:
            d["call_line"] = (edges[-1].get("metadata") or {}).get("line")
            d["via"] = edges[-1]["from"]["key"]
        out.append(d)
    return out, bool(res.get("stats", {}).get("truncated"))


def edge_lines(
    title: str, ds: list[dict], truncated: bool, direction: str, anchor: dict
) -> list[str]:
    if not ds:
        note = (
            " (it may be passed as a value, e.g. registered in a route table or vtable; grep the name to check)"
            if direction == "in"
            else ""
        )
        return [f"{title}: none found{note}"]
    out = [f"{title} ({len(ds)}{'+, truncated' if truncated else ''}):"]
    for d in rank(ds):
        site = ""
        if d.get("call_line"):
            where = d if direction == "in" else anchor
            site = f"  (call at {where.get('path')}:{d['call_line']})"
        out.append(f"  {d.get('kind')} {d.get('qual')}  {loc(d)}{site}")
    return out


@mcp.tool()
def codegraph_search(
    query_text: str, repo: str = "", kind: str = "", limit: int = 12
) -> str:
    """Find symbols (functions, methods, types, tests, files) in the indexed
    repositories by name or by keywords. Use this instead of grep to locate
    where something is defined. `query_text` is an identifier (exact name or
    Qualified.name) or a few keywords describing the code. `repo` filters to
    one repository (antfly or colony). `kind` is one of function, method, type,
    class, test, file. Returns one line per symbol with its file and line
    range."""
    out: list[dict] = []
    if IDENT.match(query_text):
        out = find(query_text, repo or None, limit)
        if kind:
            out = [d for d in out if d["kind"] == kind]
    seen = {d["key"] for d in out}
    if len(out) < limit:
        body = {
            "full_text_search": {"match": {"field": "search_text", "text": query_text}},
            "limit": limit * 4,
            "fields": FIELDS,
        }
        f = filters(repo or None, kind or None)
        if f:
            body["filter_query"] = f
        more = hits(body)
        if not kind:
            more = rank(more)
        out += [d for d in more if d["key"] not in seen][: limit - len(out)]
    if not out:
        return "No symbols found. Try other keywords, or fall back to grep."
    return "\n".join(line(d) for d in out)


@mcp.tool()
def codegraph_explore(
    symbol: str,
    repo: str = "",
    include_source: bool = True,
    max_source_lines: int = 80,
    max_edges: int = 30,
) -> str:
    """Show one symbol in full: its definition (signature, doc comment and
    source), what it calls, and what calls it, each with file:line. Use this
    in place of reading a file and grepping for call sites. `symbol` is a
    bare name (`linearMerge`), a qualified name (`AntflyApiHandler.linearMerge`)
    or a key returned by another codegraph tool. If several symbols share the
    name, the first three are shown and the rest are listed."""
    found = find(symbol, repo or None, 8)
    if not found:
        return f"No symbol named {symbol!r}. Try codegraph_search with keywords."
    out: list[str] = []
    for d in found[:3]:
        out.append(f"## {line(d)}")
        if d.get("doc"):
            out.append(f"doc: {d['doc']}")
        if include_source and d.get("kind") != "file":
            src = read_source(d, max_source_lines)
            if src:
                out.append(src)
        if d.get("kind") in ("file", "type", "class", "impl", "module"):
            members, trunc = neighbors(d["key"], "out", ["contains"], 1, 200)
            out += [f"members ({len(members)}{'+' if trunc else ''}):"] + [
                f"  {line(m)}"
                for m in sorted(members, key=lambda m: m.get("start_line") or 0)
            ]
        if d.get("kind") == "file":
            imps, _ = neighbors(d["key"], "out", ["imports"], 1, 100)
            users, tr = neighbors(d["key"], "in", ["imports"], 1, 100)
            out.append(
                "imports: "
                + (", ".join(i.get("path", "") for i in imps) or "none resolved")
            )
            out.append(
                f"imported by ({len(users)}{'+' if tr else ''}): "
                + (", ".join(i.get("path", "") for i in users) or "none resolved")
            )
        else:
            callers, tr = neighbors(d["key"], "in", ["calls"], 1, max_edges)
            out += edge_lines("callers", callers, tr, "in", d)
            callees, tr = neighbors(d["key"], "out", ["calls"], 1, max_edges)
            out += edge_lines("calls", callees, tr, "out", d)
        out.append("")
    if len(found) > 3:
        out.append("Other symbols with this name:")
        out += [f"  {line(d)}" for d in found[3:]]
    out.append(
        "Edges are resolved by name and scope, not types: calls through interfaces, function pointers or very common method names may be missing."
    )
    return "\n".join(out)


@mcp.tool()
def codegraph_impact(
    symbol: str,
    repo: str = "",
    direction: str = "callers",
    depth: int = 3,
    limit: int = 80,
) -> str:
    """Transitive call graph around a symbol. `direction` is "callers" (what
    would be affected by changing it; who reaches it) or "callees" (everything
    it reaches). Results are grouped by distance up to `depth` hops and each
    line names the symbol it was reached through, so you can reconstruct call
    paths without opening files."""
    found = find(symbol, repo or None, 3)
    if not found:
        return f"No symbol named {symbol!r}. Try codegraph_search with keywords."
    d = found[0]
    way = "in" if direction == "callers" else "out"
    nodes, trunc = neighbors(
        d["key"], way, ["calls"], max(1, min(depth, 6)), min(limit, 400)
    )
    out = [f"{direction} of {line(d)}"]
    if len(found) > 1:
        out.append(
            "(other symbols share this name: "
            + "; ".join(f"{x['qual']} {loc(x)}" for x in found[1:])
            + ")"
        )
    for depth_i in sorted({n["depth"] for n in nodes}):
        level = [n for n in nodes if n["depth"] == depth_i]
        out.append(f"depth {depth_i} ({len(level)}):")
        for n in rank(level):
            via = n.get("via", "").rsplit("#", 1)[-1]
            out.append(
                f"  {n.get('kind')} {n.get('qual')}  {loc(n)}"
                + (f"  via {via}" if depth_i > 1 else "")
            )
    if not nodes:
        out.append("none found")
    if trunc:
        out.append(f"(truncated at {limit}; raise limit or lower depth)")
    return "\n".join(out)


@mcp.tool()
def codegraph_cypher(
    query_text: str, parameters: dict | None = None, max_rows: int = 50
) -> str:
    """Run a read-only Cypher query over the code graph for questions the
    other tools do not answer (custom patterns, paths, aggregates). Nodes have
    label `Node` and properties repo, path, kind, name, qual, start_line,
    end_line, signature. Relationships: CALLS, CONTAINS, IMPORTS, EXTENDS.

    Always start from a small set of nodes. Either anchor on a key returned by
    another codegraph tool:
      MATCH (a:Node)-[:CALLS*1..3]->(b:Node) WHERE antfly.documentKey(b) = $key
      RETURN DISTINCT a.qual, a.path
    or seed from the name index:
      CALL antfly.search("code", {filter_query: {term: {field: "name", value: $name}}, limit: 10})
      YIELD node AS s MATCH (a:Node)-[:CALLS]->(s) RETURN a.qual, s.qual
    A bare property filter such as `MATCH (n:Node {name: $name})` scans the
    whole table and is rejected with CypherStateBudgetExceeded."""
    r = http.post(
        f"{URL}/graphs/{GRAPH}/query",
        json={"query": query_text, "parameters": parameters or {}},
    )
    body = r.json()
    if "error" in body:
        hint = (
            " Anchor the pattern with antfly.documentKey(n) = $key or seed it with CALL antfly.search(...)."
            if body["error"] == "CypherStateBudgetExceeded"
            else ""
        )
        return f"Cypher error: {body['error']}: {body.get('message', '')}{hint}"

    def cell(c):
        value = c.get("value") if isinstance(c, dict) else c
        if isinstance(value, list):
            return "[" + ", ".join(cell(x) for x in value) + "]"
        if isinstance(value, dict):
            props = value.get("properties", value)
            return str(props.get("qual") or props.get("key") or props)
        return str(value)

    rows = body.get("rows", [])
    out = [" | ".join(body.get("columns", []))]
    out += [" | ".join(cell(c) for c in row) for row in rows[:max_rows]]
    if len(rows) > max_rows:
        out.append(f"... {len(rows) - max_rows} more rows")
    return "\n".join(out)


if __name__ == "__main__":
    mcp.run()
