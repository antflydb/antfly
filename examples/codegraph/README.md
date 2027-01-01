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

`load.py` creates the table in relational storage mode with relational indexes on `name`, `qual` and `path`. Cypher serves property predicates on those columns from the index:

```cypher
MATCH p = (a:Node {name: "HandleStripeWebhook"})-[:CALLS*1..3]->(b:Node {name: $name})
RETURN [x IN nodes(p) | x.name] AS chain
```

On the full graph these run in 50–700 ms. Anchoring on a document key (`WHERE antfly.documentKey(b) = $key`) or seeding with `CALL antfly.search(...)` also works.

Three limits found while building this, on Antfly v0.3.9-rc.2:

- On a document-mode table, Cypher does not use the full-text index for property predicates. `MATCH (n:Node {name: $name})` scans every document and fails with `CypherStateBudgetExceeded`, even at 26,000 nodes, although `name` is keyword-mapped and the JSON `filter_query` finds it in milliseconds. The relational layout here works around that. This branch also changes the engine so that a string equality on a keyword-mapped property starts from the exact-value search (see `zig/CYPHER.md`); with that build the same patterns return in 11–190 ms on a document-mode table of the full graph (debug build), for values with fewer than 1,024 matches.
- A predicate on a column with no relational index (`kind`, `lang`) still scans, and fails on the full 412,000-node table.
- Cypher waits for the graph index to be current, so it returns `EnrichmentWaitTimeout` while a bulk load is still backfilling.

A relational table has a closed schema, so the loader declares `_edges` as an object property; without that, writes carrying edges are rejected as `invalid batch request`.

## Branch and commit views

`views.py` keeps one full table per snapshot and one small overlay table per branch, commit or working tree:

```bash
python views.py snapshot code colony=/src/colony@main        # full table at a commit
python views.py create feature colony my-branch              # overlay: documents that differ, plus tombstones
python views.py create wip colony WORKTREE --git /src/colony # uncommitted and untracked files
python views.py merge feature                                # the branch merged: fold the overlay into the snapshot
python views.py delete wip                                   # the branch is gone: drop the overlay
CODEGRAPH_VIEW=feature python mcp_server.py                  # every tool reads the view
```

Document keys are the same in every layer (`repo:path#Qualified.Name`, with no line numbers), so an edge stored in the snapshot reaches the overlay's version of its target. `create` re-parses only the files `git diff` reports, resolves names against the whole repository at that commit, and writes the documents whose content or edges differ. That includes unchanged callers whose call now resolves to a different symbol. A view picks the snapshot the fewest commits away; for history, keep a snapshot every so often and build a commit's view against the nearest one. `merge` rebuilds the other views of the same snapshot, since they were diffs against the old commit.

Two readers understand the layers:

- The MCP tools merge by hand, with no server change: search and lookup query both tables and drop snapshot hits whose key the overlay holds; traversal goes hop by hop, taking outgoing edges from the current version of each source and incoming edges from both tables minus sources the overlay replaced.
- Cypher reads a named graph `<table>__<view>` whose `Node` label has the overlay table as an overlay (`overlay_of`, added to the engine on this branch). The merge then happens inside the engine for any pattern, and `codegraph_cypher` uses that graph. A server without overlay labels rejects the definition and `create` prints a warning; the MCP tools are unaffected.

Measured on colony (25,926 documents), with a snapshot 105 commits behind the branch head:

| | |
|---|---|
| Full snapshot | 15 s |
| View of the head commit (212 changed paths) | 3.7 s; 1,922 documents and 7 tombstones |
| View of a working tree (2 edited files, 1 deleted) | 2.9 s; 25 documents and 7 tombstones |
| `merge`, including the rebuild of one other view | 7.3 s |

Checked against a second full snapshot taken at the head commit: the merged view has the same 25,926 documents; 300 one- and two-hop traversals through the MCP merge return the same nodes; `codegraph_explore` and `codegraph_impact` give the same output for 40 symbols, apart from one equal-depth predecessor; 360 Cypher statements over the layered graph (lookups, callers and callees by key and by name, two-hop and undirected patterns, file members) return the same rows, at 15–51 ms per statement against 17–90 ms on the full snapshot, on a debug build. After `merge` the snapshot table equals the head snapshot. Full-text ranking through the MCP merge is the one difference: it scores two tables with different statistics, so the top hits of a search can differ from a full snapshot's. `CALL antfly.search` on the layered graph ranks both layers with shared statistics.

A view can hold changes from several repositories of one snapshot table (`create <view> <repo> <ref> --and <repo> <ref>`); `merge` folds all of them in. Limits: names are resolved within a repository, so there are no cross-repository edges to follow. SQL `GRAPH_TABLE`, embedded Lite and `CALL antfly.search` read the merged view too. Cypher writes to a layered graph land in the overlay table: a delete of a snapshot document leaves a tombstone.

## Loading notes

- Rewriting a document without `_edges` keeps its previous edges. `load.py` always sends every edge type, with an empty list where there are none, so a re-index retires stale edges.
- Bulk writes can return `429 table_backpressured`; the loader waits and retries.
