# Code graph for coding agents

A prototype that indexes source repositories into an Antfly graph and exposes it to coding agents over MCP. It tests whether a shared code graph reduces the tokens and tool calls an agent spends navigating a large codebase.

## What it builds

One Antfly table holds a document per file and per symbol (function, method, type, class, test). A graph index on the table stores four edge types, written as `_edges` on the source document:

| Edge | From → to |
|---|---|
| `contains` | file → symbol, type → method |
| `calls` | caller → callee, with the call line in edge metadata |
| `imports` | file → file |
| `extends` | class or type → parent |

Symbol names are also indexed for exact lookup (`name`, `qual`) and full-text search (`search_text`, split on camelCase and snake_case by the loader). A named graph with the same name as the table maps these to Cypher (`Node`, `CALLS`, `CONTAINS`, `IMPORTS`, `EXTENDS`).

## Run it

```bash
antfly standalone &
uv venv && uv pip install tree-sitter tree-sitter-language-pack httpx 'mcp<2'

python extract.py /path/to/repo repo.jsonl
python load.py http://127.0.0.1:8080 code myrepo=repo.jsonl=/path/to/repo
```

`load.py` takes any number of `name=extract.jsonl=checkout` arguments, so several repositories share one graph. Wait for the graph index to finish backfilling before querying (`GET /db/v1/tables/code/indexes/code`, `backfill_state: ready`).

Register the MCP server with an agent:

```json
{"mcpServers": {"codegraph": {
  "command": "python", "args": ["mcp_server.py"],
  "env": {"ANTFLY_URL": "http://127.0.0.1:8080", "CODEGRAPH_ROOTS": "myrepo=/path/to/repo"}}}}
```

| Tool | Use |
|---|---|
| `codegraph_search` | find symbols by name or keywords |
| `codegraph_explore` | one symbol: source, callers, callees |
| `codegraph_impact` | transitive callers or callees, grouped by distance |
| `codegraph_cypher` | ad hoc Cypher over the graph |

## How names are resolved

`extract.py` walks tree-sitter syntax trees for Zig, Go, TypeScript, JavaScript, Python and Rust. `load.py` resolves each call by scope: same file, import alias, enclosing type, Go package, then a repo-wide match for distinctive names. It is not a type checker. Ambiguous calls are dropped, so the graph favors precision over recall:

- Calls through interfaces, vtables and function values are missing.
- Calls on a variable whose method name is common (`init`, `Set`) are missing.
- TypeScript path aliases (`@/components/...`) are not resolved, so cross-file component usage is mostly missing.
- Edges never cross repositories.

The MCP tools say so in their output, and the benchmark prompt tells the agent to confirm with grep when completeness matters.

## Benchmark

`bench/run.py` runs each task in `bench/tasks.json` in a headless Claude Code session twice: with the stock tools, and with the stock tools plus the MCP server. `bench/grade.py` scores answers against checklists that were verified with grep, independently of the graph.

```bash
python bench/run.py /dir/containing/antfly-and-colony results --reps 3
python bench/grade.py results
```

Results on the antfly and colony repositories (412,491 nodes, 1,377,752 edges; Claude Sonnet; 3 runs per cell, means shown) are in `bench/results/summary.md`:

| | Baseline | With graph | Change |
|---|---|---|---|
| Tokens per 7 tasks | 799,683 | 613,421 | −23% |
| Tool calls | 45.4 | 41.4 | −9% |
| Cost | $0.69 | $0.54 | −21% |
| Checklist score | 1.00 | 0.98 | |

The graph helped most on call-chain and impact questions (−37% to −51% tokens) and cost more on a one-grep lookup (+84% on the smallest task). The two lost checklist items were callers the name resolver had dropped.

## Cypher

Cypher queries must start from a small set of nodes. Anchor on a document key, or seed from the name index:

```cypher
MATCH (a:Node)-[:CALLS*1..3]->(b:Node)
WHERE antfly.documentKey(b) = $key
RETURN DISTINCT a.qual, a.path
```

```cypher
CALL antfly.search("code", {filter_query: {term: {field: "name", value: $name}}, limit: 10})
YIELD node AS s
MATCH p = (a:Node)-[:CALLS*1..3]->(s)
RETURN [x IN nodes(p) | x.name] AS chain
```

Both run in 10–500 ms on the full graph. A property filter such as `MATCH (n:Node {name: $name})` is not served from an index on a document table: it scans the table and fails with `CypherStateBudgetExceeded`, even at 26,000 nodes. Cypher also waits for the graph index to be current, so it returns `EnrichmentWaitTimeout` while a bulk load is still backfilling.

## Loading notes

- Rewriting a document without `_edges` keeps its previous edges. `load.py` always sends every edge type, with an empty list where there are none, so a re-index retires stale edges.
- Bulk writes can return `429 table_backpressured`; the loader waits and retries.
