# Symbolic Reasoning Design (Fact View, Rule Catalog, Datalog)

## Summary

This document proposes how Antfly answers questions by proof instead of by
retrieved passages: an agent grounds a question in stored facts, writes one
query, and the engine either binds an answer with its evidence or reports that
no proof exists. It then lays out the long-term shape behind that loop: one
predicate view over graph edges, table rows and memory assertions, a versioned
catalog of rules, and three ways to evaluate them.

Investigated 2026-12-31 against `origin/main` at `7c57786b`. This is a
proposal. Phase 1 is implemented as an experimental, opt-in tool; see
"Implementation Status" for what shipped and where it differs from the design
below. Nothing else here is implemented. The first three phases need no rule
language and reuse shipped query surfaces; the Datalog phases are conditional
on an evaluation described under "Evaluation Gate".

It builds on:

- [MEMORY.md](MEMORY.md) for assertions, evidence, support sets and `explain`.
- [GRAPH.md](GRAPH.md) and [CYPHER.md](CYPHER.md) for edges and pattern queries.
- [RESOLUTION.md](RESOLUTION.md) and [AUTOSCHEMA.md](AUTOSCHEMA.md) for
  extracted, entity-resolved facts and schema induction.
- [QUERY_BUILDER.md](QUERY_BUILDER.md) for the validate-and-repair authoring loop.

## Why

The motivating work is Nistor, *Towards Fully Symbolic Knowledge Representation
and Reasoning with Large Language Models* (alphaXiv, submitted 2026-12-05), and
its Towards Data Science summary. A language model encodes a corpus into a
Prolog knowledge base once, a second call writes one clause per question, and
SWI-Prolog derives the answer. Only the abstract and alphaXiv's generated
overview were readable when this was written, so the figures below are
unverified against the paper body.

Findings that shape this design:

- **Grounding dominates.** Of three dimensions tested (14 fact schemas, 3
  groundings, 2 logics), what the query writer can see mattered most. With
  Opus 5.5, pooled F1 was 0.666 when it saw the full knowledge base, 0.633 when
  it could search it, and 0.462 when it saw predicate declarations only.
- **Rules add little accuracy.** Facts-only and facts plus Horn rules performed
  almost alike.
- **The win is conditional.** The pipeline scored 0.968 F1 against 0.861 for
  RAG on 705 held-out questions, 454 of them from MoreHopQA. On the
  conventional pooled corpora no representation reached RAG with BM25 top-3
  passages, and on tenfold-larger corpora every representation degraded more
  than retrieval with Haiku.
- **Precision improves.** On FEVER the symbolic pipeline answered fewer claims
  but was wrong on 2.2 to 4.4% against 6.7% for RAG. An empty or failed query
  is an abstention.
- **A proof does not check its facts.** A wrong extracted fact supports a valid
  proof of a wrong answer.
- **Rewriting the representation overfits.** Letting a model revise the schema
  from failures raised held-out F1 to 0.840 by round 5, then it fell to 0.757
  by round 10, partly because rewrites dropped rules.

What this means for Antfly:

1. Search grounding is the setting that scales past a context window, and
   hybrid search over facts is what Antfly already does. This is the first
   thing to build.
2. A schema description alone is the weakest grounding, so a predicate catalog
   is necessary but not sufficient.
3. A rule language is not an accuracy feature. Its value is consistency,
   explanation and maintenance, so it comes last and only if the evaluation
   supports it.
4. The symbolic path complements retrieval and must fall back to it.

## Current State

Most of the substrate exists. There is no logic layer.

| Needed piece | Shipped today | Gap |
| --- | --- | --- |
| Facts written by a model | Extraction artifacts promoted to `entities`, `events` and `concepts` tables with graph edges (`RESOLUTION.md`, `AUTOSCHEMA.md`); memory assertions with subject, predicate, value | The NLI `verifier` producer is designed but not built (`AUTOSCHEMA.md` engine gap 11) |
| A query language | openCypher, SQL `GRAPH_TABLE`, linear `WITH RECURSIVE` | Memory storage rejects ordinary SQL, join and graph access (`MEMORY.md`, "Remote spaces"); recall is a filter struct without variables |
| A model writing the query | Query-builder agent with `describe_table`, `submit_query` and repair from validation errors | The retrieval agent has no Cypher, SQL or memory tool |
| Proofs | Memory `support_sets`, `depends_on` and `explain` | Nothing derives facts from rules |
| Abstention | Memory reports completeness | No "no proof" result at query time |

Constraints inherited from existing designs:

- SQL recursion is linear only. Mutual and nonlinear recursion and recursive
  aggregates are unsupported
  (`pkg/antfly-embedded/src/sql/COMPILER_SUPPORT.md`).
- `MEMORY.md` declines a full ontology reasoner for the first implementation
  and says not to add hard-coded belief semantics to Antfly core.
- Memory's predicate type carries only `name`, `cardinality`, `subject_type`
  and `object_type` (`pkg/antfly-embedded/src/memory/types.zig`).
- Consolidation reports active `inferred` claims as `unverified`
  (`pkg/antfly-embedded/src/memory/service.zig`).
- Edge validity lives in metadata as `valid_at` and `invalid_at`
  (`specs/openapi/antfly/indexes.yaml`), while memory uses `valid_from` and
  `valid_to`.
- Extraction schemas, graph edge types and memory predicates share no
  vocabulary.

## Design Overview

```text
agents       reason tool: search facts -> write query -> prove or abstain -> fall back
surfaces     Datalog queries | Cypher | SQL GRAPH_TABLE     (same predicates)
rules        versioned catalog: predicate properties, Horn rules, constraints
evaluation   query-time lowering | materialized derived edges | inferred assertions
facts        graph edges | table rows | memory assertions   (viewed as predicates)
sources      extraction + verifier | agent writes | user data
```

Each layer is usable without the ones above it. The agent loop runs on the
bottom two layers plus Cypher.

## Fact Model

Every stored thing is viewable as a predicate with one envelope: arguments,
valid time, recorded time and provenance.

| Storage | Predicate form | Provenance |
| --- | --- | --- |
| Graph edge | `edge_type(Source, Target)` | `owner_document`, `edge_id` |
| Table row | `table(Id, Field...)`, keyed by `_id` | The document |
| Event | Reified: an `events` document plus participant edges | The extraction artifact |
| Memory assertion | `claim(Subject, Predicate, Value)` within one space | `evidence`, `support_sets` |

Rules:

- The view is read-only and adds no storage. It is a naming and typing layer
  over existing indexes.
- N-ary facts stay reified as event documents, as the resolver already keys
  them by participants and predicate. Reified and property-graph forms were
  both among the schemas the paper tested, so the storage model does not
  change.
- Memory facts are visible only through memory's own service capability. The
  fact view does not weaken the catalog admission boundary; see "Memory".
- Time has one convention at the view: half-open `[valid_from, valid_to)` and
  `[recorded_from, recorded_to)` instants. Edge metadata `valid_at` and
  `invalid_at` map onto it. A missing bound is open.

### Predicate catalog

One predicate type in shared core code, used by two registries: the graph
catalog, which extraction schemas and graph edge types reference, and each
memory space's configuration. A single registry is rejected because it would
place memory's predicates in a catalog that generic callers can read, against
memory's admission boundary. A predicate pack or rule pack can be imported
into either registry, which is how the two stay aligned.

The type extends memory's `Predicate` shape:

```yaml
predicates:
  - name: reports_to
    subject_type: Person
    object_type: Person
    cardinality: one
    properties: [transitive]
  - name: part_of
    inverse: has_part
  - name: alternative_to
    properties: [symmetric]
  - name: leads
    sub_predicate_of: member_of
```

- Entries are namespaced and versioned. A change is a migration with an
  explicit reprocessing policy, matching the rule `MEMORY.md` already sets for
  predicate changes.
- Extraction validates relation types and argument types against the catalog
  at promotion.
- Named graph definitions map relationship names to catalog predicates, so
  Cypher and SQL `GRAPH_TABLE` see the same names.

## Rule Catalog

Three kinds of entry, stored and versioned beside named graph definitions.

```prolog
% properties (sugar for the rules they imply)
:- transitive(is_a).
:- symmetric(alternative_to).
:- inverse(part_of, has_part).

% derivation rules
reports_to(X, Z) :- reports_to(X, Y), reports_to(Y, Z).
owner(Svc, P)    :- part_of(Svc, Team), leads(P, Team), not departed(P).

% constraints
violation(born_after_death, P) :- born(P, D1), died(P, D2), D2 < D1.
```

### Language

Datalog with stratified negation and stratified aggregation. No function
symbols, no cut, no clause-order semantics.

The syntax is Prolog-like because models write it well. The semantics are not
Prolog's, for the reasons `RESOLUTION.md` gives for rejecting a scripting
language in the resolver scorer. Rules must be:

- **terminating**, which the absence of function symbols guarantees;
- **deterministic**, so replay on any replica produces the same derived facts;
- **analyzable**, so bodies push down to indexes and the planner can bound work;
- **introspectable**, so a derived fact can name the rule and premises behind it.

Admission rejects a rule set that is not stratifiable, references an unknown
predicate, or violates declared argument types.

### Time

Every body atom carries the envelope implicitly. A derived fact is valid on
the intersection of its premises' valid intervals and is recorded when the
last premise was recorded. A query fixes `valid_at` and `known_at` once for
the whole evaluation, matching the existing edge filter.

### Negation and absence

Negation is over the stored fact set at the query's snapshot. It does not
claim the world lacks the fact. A result that depends on negation says so, and
memory's rule that top-k recall cannot prove absence still holds: negation is
admitted only over predicates whose enumeration is exact and complete for the
query's scope.

## Evaluation

| Mode | Used for | Built on |
| --- | --- | --- |
| Query-time lowering | Default. Properties, non-recursive rules, linear recursion | SQL `WITH RECURSIVE` and Cypher variable-length paths |
| Materialized derived edges | Hot predicates over the document graph | Edges whose `owner_document` names the rule version; incrementally maintained |
| Inferred assertions | Conclusions an agent should remember and explain | Memory assertions with `role: inferred` and one support set per rule firing |

### Query-time lowering

The compiler rewrites a query over derived predicates into the existing
relational and graph plans. Properties lower directly: `transitive` to a
variable-length path, `symmetric` to an undirected match, `inverse` to a
reversed edge. Nothing is stored, so there is nothing to invalidate.

### Fixpoint evaluator

Needed only for mutual or nonlinear recursion and for maintaining materialized
results. It is semi-naive and incremental: a changed base fact produces a
delta that is propagated through the affected strata.

- It runs as leader-owned background work. A leadership change stops it, and
  the new leader resumes from durable progress.
- Derived edges are written through the same managed replay path as other
  graph artifacts, so they inherit catch-up and crash recovery.
- Work is bounded per rule version by depth, derived-fact count and time. A
  rule that exceeds its budget is reported and its predicate falls back to
  query-time evaluation or is marked incomplete.
- Ownership transitions are tested through the Zig simulation harnesses.

### Provenance

A derived fact records the rule version and the premises of each firing.

- **Lowered queries** build proofs from the query result. The plan returns
  the matched paths, and the supporting edges and rows are read from those at
  the same snapshot.
- **Materialized results** store provenance explicitly.
- **Provenance-semiring traversal** (`ALGEBRAIC.md`) is an optimization where
  a traversal is eligible for it, not a dependency. It is opt-in and bounded
  today, so proofs cannot rely on it for every lowered query.

### Rule version changes

A new rule version recomputes its derived facts. Resolver decisions are
recorded and re-applied on replay because a model made them and they are not
reproducible; rule evaluation is deterministic, so recomputing gives the same
result on every replica. The new version's facts are built alongside the old
set, the catalog switches versions, and the old set is then retired through
the normal artifact path. Queries never see a mix of two versions.

### Sharding

Until the global cross-shard projections deferred in `GRAPH.md` exist, a rule
may be materialized only when every body predicate lives in one shard. Other
rules stay query-time under the existing depth and state limits. Cross-shard
fixpoint evaluation is not designed here.

## Memory

Memory already behaves like a truth-maintenance system, so it is where derived
conclusions and their proofs live.

- **Derived claims are assertions.** `role: inferred`, with `depends_on`
  naming the premises and one entry in `support_sets` per rule firing.
  Alternative derivations are alternative support sets.
- **Retraction is inherited.** When a premise is superseded or retracted,
  existing support handling retires the derived claim and its descendants.
- **`explain` returns the proof tree** down to evidence.
- **Constraints feed reconciliation.** A violated constraint raises a dispute
  through the same path as today's deterministic conflict checks. Those checks
  (single-valued conflict, interval overlap, source authority) move into a
  default rule pack shipped with `software_team_v1`.
- **Recall gains conjunctive queries.** A recall may carry a query with
  variables across claims in one space, evaluated by the memory service.

Boundaries:

- Rule evaluation over a space runs inside the memory service under its
  capability. Generic SQL, Cypher and graph access to memory storage stays
  rejected.
- Rule packs are per space and versioned with the space's predicate
  configuration. Nothing belief-specific is added to Antfly core; core
  provides the evaluator, memory supplies the rules.
- Rule-derived claims keep `role: inferred` and add a derivation field naming
  the rule and its version. A new role value is rejected because `role` is a
  public enum describing epistemic status, and adding to it breaks clients
  that switch on it.
- Consolidation flags inferred claims as `unverified` because a model's
  inference needs checking. A rule-derived claim is as good as its premises,
  so it is flagged only while one of its premises is.
- Visibility taint and generation provenance apply unchanged: a derived claim
  inherits the taint of every premise.

## Extraction and Schema Induction

- **Extraction writes against the catalog.** A relation whose type or argument
  types the catalog rejects is not promoted; it goes to the review queue.
- **The verifier gates promotion.** Because proofs do not check facts, the
  designed NLI `verifier` producer becomes a prerequisite for presenting
  answers as proven.
- **Schema induction proposes catalog changes.** New predicates, `is_a` edges
  and candidate rules arrive as proposals through the existing review routes.
- **Proposals are evaluated before promotion.** Each catalog revision is
  scored on held-out questions against the current revision, and a revision
  that removes a rule must show the rule was unused. This addresses the
  overfitting the paper observed.
- **`is_a` gets semantics.** Declaring it transitive gives subclass inference
  by lowering, with no reasoner.
- **Constraints are quality checks.** A violation over extracted facts flags
  the contributing extractions for review.

## Agent Loop

A `reason` tool for the retrieval agent, the main MCP server and the
TypeScript AI SDK.

1. **Ground.** Search the fact view with hybrid search to find the predicates
   and entity keys the question refers to. On the server this can be the
   existing `CALL antfly.search(...)` seed inside the query itself.
2. **Write.** Emit one query. Cypher first; Datalog once the rule catalog
   exists.
3. **Repair.** Validation errors return to the model, as in the query-builder
   agent.
4. **Execute.** Bindings return with the facts that support them and their
   provenance.
5. **Abstain or fall back.** No bindings is reported as "no proof", distinct
   from an error, and the agent continues with ordinary retrieval.

The tool is admitted through the retrieval agent's existing tool policy and
budgets. It needs a new policy value, a tool schema, dispatch and budget
accounting.

Grounding modes are selectable so they can be compared: catalog only, search,
and full fact dump for small corpora.

## API and User Experience

Nobody should need to learn Datalog to benefit. Most users see only "answer,
proof, or not proven". Rules are an opt-in for the few who want them.

| Level | Who | What they touch |
| --- | --- | --- |
| 1. Ask | Application developers and end users | The retrieval agent, with one new tool |
| 2. Inspect | Anyone debugging an answer | Fact search, predicate listing, proofs |
| 3. Declare | Schema owners | Predicate properties on edge types |
| 4. Author | Power users | Rules and constraints |

All shapes below are proposals. Field names follow the shipped request types
where one exists.

### Where it lives

The capability belongs to the graph API. There is no separate knowledge API.

| Surface | What lives there |
| --- | --- |
| `/agents/retrieval` | Asking: the `reason` tool and the `proof` block |
| `/graphs/{graphName}/...` | Facts, predicates, rules, violations, proofs on queries |
| `/memory/v1/spaces/{space}/...` | Pattern recall, rule packs, `explain`, under memory's own access rules |

Reasons:

- A named graph already maps labels to tables and relationships to edge
  types. That mapping is the fact view over rows and edges, so predicates,
  rules and proofs are properties of it.
- Derived relationships must be in the graph catalog for Cypher `MATCH` and
  SQL `GRAPH_TABLE` to see them. A second API would mean a second catalog for
  the same predicates.
- A knowledge API implies one surface over everything Antfly stores, but
  memory storage rejects generic access. It would either exclude memory or
  breach that boundary.
- It would add a third noun beside tables, graphs and memory with no clear
  rule for which one holds a given fact.

The three surfaces share one evaluator and one predicate type. The cost is
that graph facts and memory facts are queried separately and meet only at the
existing join endpoint. If cross-store rules become a demonstrated need, that
is when to revisit a unified surface.

A knowledge-base resource may still be useful later as a convenience: one
declaration that creates the extraction configuration, tables, graph and
default rules together. This is the one-block shorthand `AUTOSCHEMA.md` lists
as open. It would compose the graph API and add no query surface.

### Level 1: ask

One new value, `reason`, in the retrieval agent's `ChatToolName` enum, and one
new block in the result.

```json
POST /agents/retrieval
{
  "query": "Who owns the billing service?",
  "tools": {"enabled_tools": ["reason", "semantic_search"]}
}
```

```json
{
  "answer": "Dana Li",
  "proof": {
    "status": "proven",
    "graph": "org",
    "query": "MATCH (s:Service {name: 'billing'})-[:PART_OF]->(t)<-[:LEADS]-(p) RETURN p.name",
    "bindings": [{"p.name": "Dana Li"}],
    "facts": [
      {
        "predicate": "part_of",
        "args": ["svc/billing", "team/payments"],
        "source": {"document": "docs/org.md", "span": [120, 164]}
      },
      {
        "predicate": "leads",
        "args": ["person/dana", "team/payments"],
        "source": {"document": "docs/org.md", "span": [310, 349]}
      }
    ]
  }
}
```

`proof.status` values:

| Status | Meaning |
| --- | --- |
| `proven` | The query bound an answer; supporting facts are attached |
| `not_proven` | Nothing bound; the answer came from ordinary retrieval with its usual citations |
| `incomplete` | A budget was reached, so an empty result says nothing about absence |

- `not_proven` and `incomplete` are successful responses, not errors.
- Streaming responses emit the proof as its own event before the answer text,
  so a client can render "proven" or "not proven" as soon as it is known.
- A fact derived by a rule carries `rule` and `premises` in place of `source`,
  and each premise is itself a fact with a source.
- `reason` is opt-in until the evaluation gate passes. After that it is on by
  default for tables with a graph index.

### Level 2: inspect

| Endpoint | Purpose |
| --- | --- |
| `POST /graphs/{graphName}/facts/search` | Hybrid search over predicates and entities, returning facts with sources. This is the grounding step exposed directly |
| `GET /graphs/{graphName}/predicates` | Each predicate with types, properties, fact counts and sample facts |
| `POST /graphs/{graphName}/query` with `"proof": true` | The existing query endpoint, returning the same `facts` block per row |

- Predicate listings include sample facts because a schema without examples
  was the weakest grounding in the motivating study.
- Fact search honors the caller's table grants per fact. A fact whose source
  document the caller cannot read is not returned and cannot appear in a
  proof.
- The dashboard gains a proof view: the answer, the query, and each
  supporting fact linking to its highlighted source span. A derived fact
  expands into its rule and premises.

### Level 3: declare

Properties are added to the edge types users already configure
(`EdgeTypeConfig` has `name`, `field` and `topology` today).

```json
{
  "edge_types": [
    {"name": "is_a", "properties": ["transitive"]},
    {"name": "part_of", "inverse": "has_part"},
    {"name": "alternative_to", "properties": ["symmetric"]}
  ]
}
```

- Cypher and SQL `GRAPH_TABLE` then see `has_part` and transitive `is_a` as
  ordinary relationships. No query syntax changes.
- Declaring a property stores nothing; it changes how queries are lowered.
- A property that contradicts `topology` is rejected at admission, for
  example `symmetric` on a `tree` or `dag` edge type.

### Level 4: author

Rules are a versioned resource of a graph.

| Endpoint | Purpose |
| --- | --- |
| `GET /graphs/{graphName}/rules` | List rules with version and evaluation mode |
| `PUT /graphs/{graphName}/rules/{ruleName}` | Create or replace a rule; `?dry_run=true` previews it |
| `DELETE /graphs/{graphName}/rules/{ruleName}` | Remove a rule and its derived facts |
| `GET /graphs/{graphName}/violations` | Current constraint violations with their proofs |

```json
PUT /graphs/org/rules/owner?dry_run=true
{
  "rule": "owner(Svc, P) :- part_of(Svc, Team), leads(P, Team), not departed(P).",
  "mode": "query_time"
}
```

A dry run changes nothing and returns:

- validation errors with positions, in the form the query-builder repair loop
  already consumes;
- the plan the rule lowers to, or a statement that it needs the fixpoint
  evaluator;
- the number of facts it would derive, within a work budget;
- up to ten sample derivations with proofs.

`mode` is `query_time` or `materialized`. Rules proposed by schema induction
enter the existing review queue carrying the same preview.

Datalog is the language rules are written in. It is not a query surface:
queries stay in Cypher and SQL. This keeps one fewer language to document,
plan and secure, and can be revisited if users ask to query in it.

### Memory

- **Pattern recall.** `RecallRequest` gains an optional `pattern` beside its
  existing filters. Each element is subject, predicate, value; a leading `?`
  marks a variable.

  ```json
  POST /memory/v1/spaces/team-notes/recall
  {
    "pattern": [["?svc", "part_of", "?team"], ["?p", "leads", "?team"]],
    "valid_at": 1769904000000
  }
  ```

  Results are bindings, each with the assertions that satisfied it.

  Memory keeps this triple form and graphs keep Cypher. Claims are uniformly
  subject, predicate, value, so triples are complete there, and offering
  Cypher over a space would suggest the generic access memory refuses.
- **Explain.** The existing `explain` endpoints return a rule node and its
  premises for a rule-derived claim, in the graph they already return.
- **Rule packs.** Part of space configuration beside predicates, versioned
  with it.
- **Violations.** Surface as disputes through the existing lifecycle, not as
  a separate list.

### Agents and SDKs

- **MCP.** Two tools, `search_facts` and `prove`, on the main server and on
  the memory agent server (scoped to one space).
- **TypeScript AI SDK.** A `reason` tool beside `graph`, `sql`, `memory` and
  `search` in `ts/packages/ai-sdk/src/tools/`.
- **Other SDKs.** The Go, Python and Rust SDKs pick up the new fields through
  `make generate`; hand-written wrappers expose `proof` on agent results.
- **Tool description.** The text given to models says: search facts first,
  write one query, and treat `not_proven` as "go retrieve", never as "the
  answer is no".

### Limits and errors

| Case | Result |
| --- | --- |
| Query binds nothing | `200`, `status: not_proven` |
| Depth, state or time budget reached | `200`, `status: incomplete`, with the limit named |
| Query or rule fails validation | `400` with positions, suitable for model repair |
| Rule set not stratifiable or badly typed | `400` at `PUT`, nothing stored |
| Rule would close a cycle on a `dag` edge type | `409 graph_cycle`, as for stored edges |

## Phases

| Phase | Deliverable | Needs a rule language |
| --- | --- | --- |
| 1 | `reason` tool with search grounding over Cypher; evaluation harness | No |
| 2 | Predicate catalog, shared by extraction, graph and memory; one time convention | No |
| 3 | Conjunctive recall over memory | No |
| 4 | Predicate properties and non-recursive rules by query-time lowering | Yes |
| 5 | Rule-inferred assertions with support sets; constraints; default rule pack | Yes |
| 6 | Fixpoint evaluator and incremental materialized edges | Yes |

The `verifier` producer is independent of these phases and should land before
phase 1 results are shown to users as proofs.

## Implementation Status

Phase 1 is in the tree as an experimental surface. Its request and response
shapes may change before the evaluation gate is decided.

What shipped:

- **Tool.** `reason` is a `ChatToolName`. It is offered to the model only when
  a request lists it in `enabled_tools` and supplies
  `tools.reason_config.graph`. A default tool policy never enables it, and
  listing one without the other is a `400`.
- **Execution.** The model supplies Cypher text and a purpose, `explore` or
  `answer`. The statement runs
  through the ordinary graph query path with the caller's graph, table and row
  authorization. Write clauses, `EXPLAIN` and `PROFILE` are refused before
  execution.
- **Repair.** Statement defects and budget stops return to the model as
  feedback. Authorization, missing-graph and availability failures end the
  request instead.
- **Proof.** `RetrievalAgentResult.proof` carries `status`, `graph`, the
  `answer` query that bound rows, its `columns`, up to 64 `bindings` rows, and
  the number of `attempts`. Only a statement the model ran with purpose
  `answer` can make the status `proven`. Exploration rows are shown to the
  model as evidence and never reach the proof. The proof records that the
  model's supporting query bound rows; it does not check that the answer
  follows from them. Streaming responses emit a `proof` event after each
  executed statement.
- **Abstention.** A statement that binds nothing is `not_proven` and does not
  count as evidence, so the agent's existing "no grounded answer" check still
  applies. A budget stop without rows is `incomplete`.
- **Grounding.** `reason_config.grounding` is `search` (default) or
  `catalog`. Both give the model the graph's labels and relationships, and
  each label lists the properties its table declares when the caller may read
  that table (at most 64; schemaless tables list none). `search` also tells
  the model to find exact keys and values with the table search tools first,
  and to use `reason` instead of answering multi-hop, comparison or counting
  questions from search results alone.
- **Prompt.** A request with no table scope gets a base prompt that names no
  table tools.
- **Evaluation harness.** `scripts/eval_reason.py` runs the `retrieval`,
  `reason_catalog` and `reason_search` arms against a running server and
  reports the measures listed under "Evaluation Gate".

Where it differs from the design in this document:

| Design | Phase 1 |
| --- | --- |
| `proof.facts` lists supporting facts with source spans | Not present. The proof is the query and its rows |
| `bindings` are plain column-keyed values | Rows of graph wire values (`{"type": ..., "value": ...}`), in column order |
| `POST /graphs/{graphName}/facts/search` and `GET .../predicates` | Not built. Grounding uses the agent's existing table search tools |
| Full-dump grounding mode for small corpora | Not built |
| The graph definition includes properties and sample facts | Labels, their tables and declared properties, and relationship endpoints. No sample facts |
| `reason` on the main MCP server and the TypeScript AI SDK | Not built. Only `POST /agents/retrieval` serves it; the research agent, MCP and A2A reject it |
| `"proof": true` on `POST /graphs/{graphName}/query` | Not built |

Code:

- `pkg/antfly/src/api/agent_reason.zig`: request policy, model-facing text
  and proof bookkeeping.
- `pkg/antfly/src/api/retrieval_agent.zig`: tool schema, dispatch and the
  `proof` result field.
- `pkg/antfly/src/api/graph_execution.zig`: `executeReadOnlyForAgent`,
  `describeForAgent` and `agentRejection`.
- `e2e/antfly/test_reason.py`: the tool through the public API with a
  scripted model.

The NLI `verifier` producer is still not built, so a `proven` result means the
engine derived the rows from stored facts, not that those facts are faithful
to their sources. Keep the tool to evaluation and opt-in use until it lands.

### Rule language

Phase 4 is in the tree, ahead of phases 2 and 3, as an experimental surface.
Rules can travel with a request or be stored on the graph definition.

Stored rules: a graph definition takes `rules` and `rules_key_property`.
They are checked against that definition's labels and relationships when it
is created or replaced, and every statement over the graph then sees the
derived predicates: HTTP graph queries, the `reason` tool, SQL graph queries
and embedded Cypher. A request that carries its own `rules` uses those
instead. A definition with rules needs cluster protocol version 405
(`graph_rules_version`), because an older voter rejects the unknown field; a
definition without rules still needs only version 218. An embedded file
whose graph stores rules cannot be read by an older library.

What shipped:

- **Library.** `lib/datalog` parses rules and property directives, checks
  them against the predicates a graph stores, and lowers one predicate to a
  Cypher statement. It has no dependency on the server.
- **Grammar.** The syntax is `lib/datalog/src/grammar/datalog.y`, compiled
  by `lib/yacc` as the Cypher and SQL grammars are. `zig build
  regen-datalog-grammar` regenerates the checked-in parser and
  `datalog-grammar-generated-check` verifies it. The word `not` is reserved.
- **Admission.** A program is rejected, with a source span, for a syntax
  error, an unknown predicate, inconsistent arity, a rule that defines a
  stored predicate, an unsafe variable, or negation through recursion. Each
  predicate gets a stratum and a recursion class: `none`, `linear` or
  `general`.
- **Lowering.** Non-recursive rules, `transitive`, `symmetric`, `inverse`
  and `sub_predicate` become one read-only statement: a `MATCH` per atom,
  `NOT EXISTS` for negation, and `UNION` across alternative derivations.
  Recursion written as rules is refused, and so is `transitive` over a
  predicate that rules or `inverse` define. Those need the fixpoint
  evaluator.
- **Preview.** `POST /graphs/{graphName}/rules/preview` takes rule text and a
  predicate name. It returns the admitted predicates, the statement the
  predicate lowers to, and the facts that statement binds under the caller's
  permissions. A predicate that cannot be lowered returns
  `fixpoint_required` with the reason and is not run.

- **Use in statements.** `POST /graphs/{graphName}/query` takes `rules`. The
  statement may then write a derived binary predicate as a relationship type
  and a derived unary predicate as a label. `lib/cypher/rule_expansion.zig`
  removes each use from its `MATCH` and replaces it according to what the
  statement has already matched. With both nodes matched it adds a condition,
  one `EXISTS` subquery per derivation. With one node matched it adds a
  `CALL` subquery that starts from that node and produces the other. With
  neither it adds a `CALL` subquery that produces every fact of the
  predicate. A node counts as matched when an earlier clause bound it, or
  when inline properties or an equality in `WHERE` pin it. All three forms
  read stored labels and relationships only. Binding, authorization and
  execution never see a derived name.
- **Set semantics.** A derived fact holds once for the same nodes, however
  many derivations it has, so counts over a derived relationship count facts.
- **Refusals.** A derived relationship takes no variable, properties or
  repetition and cannot be combined with other types, named in a path, or used
  in `OPTIONAL MATCH` or a write clause. Uses inside a pattern comprehension
  are not expanded.
- **`reason` tool.** `reason_config.rules` gives the model the same rules.
  The graph definition in its prompt lists each derived predicate, whether to
  use it as a relationship or a label, and whether it depends on negation,
  followed by the rule text. A use the engine cannot expand returns to the
  model as repair feedback. Rules the graph does not admit fail the request.

Cost to know about: a derived relationship costs what its rules cost over the
facts they read. From a pinned node that is the facts around the node. With
nothing pinned it is every fact of the predicate, once. The patterns of a rule
body are written so that each starts from a node already matched. An
undirected use, and a use from a node to itself, are tested on nodes matched
beforehand and so still scale with the nodes they are tested on.

Where it differs from the design in this document:

| Design | Now |
| --- | --- |
| `PUT /graphs/{graphName}/rules` stores a versioned rule set; `?dry_run=true` previews it | Rules are a field of the graph definition, written with `POST` and `PUT /graphs/{graphName}` and versioned by the definition's revision. There is no separate rules route, and a rejected definition returns `400` without the rule position; `POST .../rules/preview` gives the position |
| Queries and the `reason` tool see derived predicates as relationship types | Built for HTTP graph queries, `reason`, SQL graph queries and embedded Cypher. SQL graph queries use stored rules only |
| Predicate properties are declared on the predicate catalog | Declared as directives in the rule text |
| A binary predicate maps to a relationship by the catalog | Its name must equal a relationship type; a unary predicate must equal a label. Other names are written in quotes |
| A preview reports counts and sample facts | It returns the full bounded query result |
| Transitive closure over derived predicates | Refused until phase 6 |

Code:

- `lib/datalog/src`: `grammar/datalog.y`, `parser.zig`, `analysis.zig` and
  `lower.zig`.
- `lib/cypher/rule_expansion.zig`: admission against a graph and expansion
  of a compiled statement.
- `pkg/antfly/src/api/graph_execution.zig`: `previewRules`, and the expansion
  step in statement execution.
- `e2e/antfly/test_graph_rules.py`: the preview and rules in statements
  against a real graph. `e2e/antfly/test_reason.py` covers the tool.

### Memory: predicates, pattern recall and derivation

Phases 2, 3 and 5 are in the tree for memory, as an experimental surface.
All three run inside the memory service, under the caller's memory
capability, within one space. Nothing here gives SQL or Cypher access to
memory.

- **Predicates.** A space's `predicates` entries accept `inverse`,
  `properties` (`transitive`, `symmetric`) and `sub_predicate_of`. They are
  checked when the space is created or configured. A space on the
  `software_team_v1` ontology pack gets `is_a` and `part_of` as transitive and
  `alternative_to` as symmetric without declaring them.
- **Rule pack.** `rules` in the space configuration holds rule text in the
  language above, at most 64 KiB. A predicate is the claim relation
  `predicate(subject, value)`. A pack that does not parse, is not stratified or
  leaves a head variable unbound is refused with the configuration.
- **Pattern recall.** `pattern` on a recall request is a list of
  `[subject, predicate, value]` triples, at most eight, where a leading `?`
  marks a variable. The response has `retrieval: "pattern"` and a `pattern`
  object with `variables` and `bindings`. Each binding lists its `values`, the
  `memory_ids` that support it and whether a rule or property was needed
  (`inferred`). `items` holds those claims. Properties and the rule pack apply
  at read time, so a derived predicate can be queried without storing
  anything. `valid_at`, `known_at`, `scope`, `environment`, `task` and `kind`
  still filter the claims; `query`, `subject`, `predicate`, `graph`, `cursor`
  and embeddings are refused with a pattern.
- **Derivation.** `POST /memory/v1/spaces/{space}/derivations` evaluates the
  properties and rule pack over the caller's current, settled claims and
  stores each conclusion as an assertion with `role: inferred`,
  `producer: "rules"`, `depends_on` naming its premises, the premises'
  evidence, and a `derivation` with the rule text (or the property) and the
  configuration generation. Its validity interval is the intersection of its
  premises', under the half-open convention. It is team-visible only when
  every premise is. The receipt lists `derived_ids`. A call writes at most
  `limit` claims (128 by default); repeating it writes the rest and then
  nothing. A caller cannot supply `derivation` on its own assertions.
- **Retraction.** A conclusion is a dependent claim, so retracting or losing a
  premise takes it out of recall through the support handling memory already
  has. `explain` on a conclusion reaches its premises.
- **Evaluator.** `lib/datalog/src/eval.zig` evaluates an analyzed program
  bottom-up over facts in memory, stratum by stratum, semi-naive within a
  stratum, and keeps up to four firings per derived fact. It accepts general
  recursion. One evaluation reads at most 4,096 claims and holds at most
  50,000 facts. Past either bound a pattern answer is marked truncated and a
  derivation fails with a work-limit error, because a rule with negation is
  unsound over part of the claims.

Where it differs from the design:

| Design | In the tree |
| --- | --- |
| One predicate type shared by the graph catalog and memory | Memory only. A graph states the same properties as directives in its stored rules. Extraction does not validate against either |
| One `support_sets` entry per rule firing | The first firing becomes `depends_on` and `evidence`. Other firings are not stored |
| Constraints raise disputes | Not built. A rule with a head such as `violation(S, M)` can be queried by pattern or derived like any other predicate; it changes no lifecycle |
| Derivation follows writes | Derivation runs when a caller asks. No background work was added, so nothing here is leader-owned |
| Incremental materialized graph edges (phase 6) | Not built. The evaluator recomputes from the claims each time |

Ordinary values are compared as text, and as numbers when both sides parse
as numbers. Pattern constants and claims use canonical entity ids.

Code:

- `lib/datalog/src/eval.zig`: the evaluator.
- `pkg/antfly-embedded/src/memory/reasoning.zig`: claims to facts, predicate
  properties to directives, a pattern to a rule, and firings back to claims.
- `pkg/antfly-embedded/src/memory/service.zig`: `patternRecall`, `derive`,
  `conclude` and `ruleClaims`.

## Evaluation Gate

Phase 1 ships with an evaluation, and phases 4 to 6 proceed only if it
supports them.

- **Corpus:** MoreHopQA, which is where the paper reports its gain, plus one
  conventional pooled corpus where it reports none.
  `scripts/eval_reason.py` takes questions as JSONL and expects the corpus to
  be loaded and extracted into a named graph already; it downloads nothing.
- **Arms:** the existing retrieval agent; the `reason` tool under each
  grounding mode; the `reason` tool with retrieval fallback.
- **Measures:** answer F1, split into the share of questions where the query
  bound an answer and the F1 of those answers; wrong-answer rate; cost and
  latency per question.
- **Scale check:** repeat at tenfold corpus size.

Proceed past phase 3 if the fallback arm beats retrieval alone on F1 or
wrong-answer rate at both sizes. Phases 4 to 6 are then justified by
explanation and maintenance needs, not by an expected accuracy gain.


### Pilot run, 2026-12-31

A 20-question pilot exercised the phase 1 tool end to end. It is too small to
decide the gate and is recorded for what it showed about the tool.

Setup: 20 questions sampled from the human-verified MoreHopQA split, over 100
pooled paragraphs (39 gold, 61 distractors). Sonnet subagents extracted 1,680
facts and 764 entities without seeing the questions; these were loaded as
`Fact` and `Entity` nodes joined by `ABOUT` and `VALUE` edges. A fresh Sonnet
subagent stood in for the generator in each question-and-arm session, behind a
local chat-completions bridge, so no arm saw another's work. Every arm had a
budget of 16 model calls. Correct means the answer matches gold after
normalizing number and date formats; strict F1 is the harness score.

| Arm | Correct | Strict F1 | Abstained | Wrong | Used `reason` | Mean model calls |
| --- | --- | --- | --- | --- | --- | --- |
| `retrieval` | 18/20 | 0.62 | 1 | 1 | n/a | 7.7 |
| `reason_catalog` | 17/20 | 0.60 | 1 | 2 | 20/20 | 3.5 |
| `reason_search` | 16/20 | 0.57 | 2 | 2 | 2/20 | 8.7 |

What it showed:

- **No accuracy difference at this size.** The arms differ by one or two
  questions out of 20, and two of the misses are shared by all three.
- **The graph-only arm needed fewer than half the model calls** of retrieval
  for the same accuracy.
- **With search available the model rarely used the tool.** In the
  `reason_search` arm it called `reason` in 2 of 20 sessions and answered from
  search results in the rest, so that arm mostly measured retrieval with a
  larger tool list.
- **`proven` is too weak a signal.** The graph-only arm reported `proven` for
  all 20 questions, including one it answered `unknown` and two it got wrong:
  an exploratory query that returns any row counts as proof.
- **The graph definition must carry properties.** The model had to discover
  `subject`, `predicate` and `object` with an exploratory query first.
- **The base prompt names tools the graph-only arm does not offer**
  (`build_query`, `search`).
- **Each retrieval search costs three model calls** (plan, validate, execute),
  so the harness default of six iterations ended two canary sessions without
  an answer.
- **Under about 18 concurrent agent requests the server refused 12** with
  `503 reranker_temporarily_unavailable`, including requests that used no
  reranker. Those sessions were rerun. The cause was the stand-in generator
  dropping connections, which the server misreports (see below).

Changes made after the pilot: statements carry an `explore` or `answer`
purpose and only `answer` statements can establish a proof; labels list their
declared properties; the `search` grounding prompt steers multi-hop questions
to `reason`; requests without a table scope no longer get a prompt naming
table tools; the harness default is 16 iterations.

### Rerun with those changes, 2027-01-01

Same 20 questions, corpus, arms and stand-in model as the pilot.

| Arm | Correct | Strict F1 | Abstained | Wrong | Used `reason` | Proven | Proven but wrong | Model calls |
|---|---|---|---|---|---|---|---|---|
| retrieval | 16 | 0.57 | 2 | 2 | 0 | n/a | n/a | 8.2 |
| reason, catalog grounding | 17 | 0.57 | 1 | 2 | 20 | 19 | 2 | 4.3 |
| reason, search grounding | 17 | 0.72 | 1 | 2 | 20 | 20 | 3 | 8.4 |

- The combined arm now uses `reason` in 20 of 20 sessions, up from 2 of 20.
  That was the pilot's main defect and the prompt change fixed it.
- Correct answers are 16 to 17 of 20 in every arm in both runs. At this size
  the arms cannot be told apart on accuracy, and the retrieval arm moved from
  18 to 16 with no change to its code path, which shows the run-to-run noise.
- Catalog grounding still takes about half the model calls of the other arms.
- Sessions averaged 1.8 explore and 1.6 answer statements with catalog
  grounding, and 0.7 and 1.4 with search grounding.
- `proven` is not a correctness signal. Two questions were answered wrongly by
  every arm with a `proven` proof: the facts were retrieved and the model then
  computed the wrong value from them. One session abstained while its proof
  was `proven`. The proof records that an answer statement bound rows, as
  designed, and says nothing about the arithmetic done afterwards.

The first attempt at this rerun ran 20 sessions at once and 38 of 60 restarted
mid-conversation, so those 38 were repeated at eight at a time and the table
uses only clean sessions. The cause is in the server: above about 11
concurrent agent requests it answers 503 `reranker_temporarily_unavailable`
although no reranker is configured. With a generator that takes 8 seconds per
call, 8 concurrent requests all succeed, 16 give 11 successes and 5 such 503s,
and 32 give 11 and 21. This is a real capacity limit on outbound model calls
reported under the wrong code.

antflydb/antfly#2345 was fixed by #2346, which reports generator connection
failures as 502 `generator_transport_failure`. After merging that fix the
limit is still there under the new code: 8 concurrent requests all succeed, 16
give 14 successes and 2 failures, and 32 give 14 and 18. Each failure is a 502
`generator_transport_failure` with `retryable: false` and no `Retry-After`,
although the generator was reachable and never received those requests. A
saturated server therefore tells clients not to retry a request that is safe
to retry.

### Changes after the rerun

Both address the rerun's one systematic error, a correct retrieval followed by
a wrong derivation in the model.

- The prompt and tool description tell the model to derive the final value in
  the answer statement and return it next to the facts it came from. They list
  what the engine offers: arithmetic, comparisons, the aggregates `count`,
  `sum`, `avg`, `min`, `max` and `collect`, and the functions `size`,
  `substring`, `reverse`, `toUpper`, `toLower`, `trim`, `toInteger`, `toFloat`,
  `toString`, `abs`, `range`, `head`, `last` and `coalesce`. A test keeps that
  list inside the engine's function catalogue.
- The final proof carries `answer_in_bindings`. It is true when the answer
  text contains a returned value, matched case-insensitively on whole words
  and numbers, and false when no returned value appears in the answer. False
  is the useful signal: the model derived its answer after the query, or took
  it from elsewhere. True is weak, because a short value can occur in an
  answer by chance. The field is absent when nothing was proven, no answer was
  generated, or rows were dropped and no retained value matched. Streamed
  per-statement proof events do not carry it, since the answer does not exist
  yet; the final result does.

No function was added to the Cypher engine. It has no date functions and no
`split` or `replace`, so date arithmetic and taking a field out of a stored
date still happen in the model, and those answers will read
`answer_in_bindings: false`. Adding them is a change to the shared Cypher
runtime and its work accounting, and belongs in its own change.

Limits: 20 questions; a stand-in model reached through subagents instead of a
pinned API model, with no control over sampling; gold paragraphs are 39% of the
corpus, far denser than a real one; strict F1 penalizes date and number
formats in every arm.

### Third run with those changes, 2027-01-01

Same 20 questions, arms and stand-in model, on a build that also carries the
generation queueing from PR 2355. All 60 sessions finished without a restart.

| Arm | Correct | Strict F1 | Abstain | Wrong | Proven | Proven, wrong | Model calls |
|---|---|---|---|---|---|---|---|
| retrieval | 17 | 0.57 | 1 | 2 | n/a | n/a | 8.1 |
| reason, catalog | 17 | 0.72 | 1 | 2 | 19 | 2 | 4.9 |
| reason, search | 18 | 0.72 | 1 | 1 | 18 | 1 | 10.2 |

- The answer statement used a function or arithmetic in 14 of 19 proven catalog
  runs and 13 of 18 proven search runs. Catalog strict F1 rose from 0.57 to
  0.72, mostly because answers now restate a returned value instead of a
  sentence around it. Correct counts moved by at most one question per arm,
  which is inside run-to-run noise at this size.
- `answer_in_bindings` was true for 20 proven runs (18 correct) and false for
  17 (16 correct). False marked the runs whose last step the query language
  cannot express (character codes, binary, sorting letters, date arithmetic
  across formats), as intended, but it did not predict wrong answers here.
  Both wrong answers with a true flag returned a computed value that answered
  a misread question, which a containment check cannot catch.
- The same two questions stayed wrong in every arm that answered them (gold 11
  and gold 19), so the remaining errors are in reading the question, not in
  retrieval or derivation.
- Concurrency: with PR 2355, 32 concurrent agent requests against a slow
  generator all succeeded (14 before). About 50 open sessions exceeded
  admission and the excess was rejected at once with HTTP 429 `query capacity
  exhausted`, before any model call, so no session was left half-run.

### Fourth run, with rules, 2027-01-02

Same 20 questions and stand-in model, two arms, 40 sessions. Both arms use the
catalog-grounded `reason` tool; the rules arm also passes `reason_config.rules`.

Setup, which differs from the earlier runs and limits what this shows:

- The rules ran over a second graph on the same facts table, with one node
  label per predicate (60 predicates) and `ABOUT` and `VALUE` relationships
  from each fact to its entities. A fact is a node, so every rule reads a
  predicate through a label on the facts table.
- 60 base rules turn each stored predicate into a relationship between
  entities. 54 composed rules (family relations, film credits, succession)
  were written by a separate model session that saw the predicate list and
  not the questions.
- The server ran a debug build with the graph work ceiling raised from 100,000
  to 2,000,000 states. Statements that identify one end of a derived
  relationship ran in about 0.2 s and stay under the default ceiling.
  Computing every fact of a composed predicate took 3 to 16 s and needs the
  raised ceiling; one (`sibling_in_law_of`) exceeded it, and one composition
  rule for cousins was dropped because it expanded to too many alternatives.

| Arm | Correct | Strict F1 | Abstain | Wrong | Proven | Proven, wrong | Model calls |
|---|---|---|---|---|---|---|---|
| reason, catalog | 16 | 0.78 | 2 | 2 | 18 | 2 | 4.4 |
| reason, catalog + rules | 17 | 0.73 | 1 | 2 | 19 | 2 | 3.8 |

- The one-question difference is a question the catalog arm abstained on and
  the rules arm answered through the base `father` relationship. That is
  inside run-to-run noise at this size.
- The final proof statement used a rule-defined relationship in 10 of 20
  rules-arm runs: a composed one in 6 (`step_parent_of`, `parent_of`,
  `maternal_grandmother_of`, `paternal_grandfather_of`, `married_to`, and
  `directed_work` with `mother_of`) and only base ones in 4. All 10 were
  correct except one whose answer was a date where the question asked for the
  day. The other 10 queried facts directly, as in the catalog arm.
- Where a composed relationship matched the question, the agent finished in 2
  to 3 model calls (4 to 6 for the same questions in the catalog arm). Mean
  model calls fell from 4.4 to 3.8.
- The same two questions stayed wrong in both arms (gold 11 and gold 19), as
  in every earlier run.
- No request failed. Four sessions of the first attempt ended at once with an
  empty result because their ids had been used in an earlier pilot and its
  completion markers were still on disk. They and the sessions not yet started
  ran under unused ids.

What this supports: rules are usable by the agent as written, they shorten
multi-hop questions, and they do not hurt accuracy. It does not show an
accuracy gain; 20 questions with 16 to 17 correct in every arm cannot.

## Non-Goals

- A Prolog implementation, or any Turing-complete rule language.
- OWL or description-logic reasoning. Predicate properties cover the subset
  that lowers to existing plans.
- Replacing retrieval. The symbolic path is tried first and abstains.
- Opening memory storage to generic query surfaces.
- Training a small encoder or query-writer model. The paper's trained 4B
  model stayed at or below its own retrieval baseline.

## Decisions and Open Questions

Proposed answers to questions raised while drafting. Each is stated in full in
the section named.

| Question | Proposed answer | Section |
| --- | --- | --- |
| Where does the predicate catalog live? | One shared type, two registries: the graph catalog and memory space configuration | Predicate catalog |
| How are rule-inferred and model-inferred claims told apart? | A derivation field beside `role: inferred`, not a new role | Memory |
| Do proofs depend on provenance-semiring traversal? | No. Proofs come from matched paths; the semiring is an optimization | Provenance |
| What happens to materialized results when a rule version changes? | Recompute, build alongside, switch, retire | Rule version changes |
| Do memory and graphs share a pattern syntax? | No. Triples for memory, Cypher for graphs | API and User Experience, Memory |
| How is fixpoint evaluation bounded across shards? | Materialize single-shard rules only, for now | Sharding |
| Is Datalog a query surface? | No. It is the rule language; queries stay Cypher and SQL | Level 4: author |
| Is `reason` on by default? | Opt-in until the evaluation gate passes | Level 1: ask |

The last two are product decisions and need confirmation.

Still open:

1. Which traversals are eligible for provenance-semiring evaluation today, and
   is extending it cheaper than reading matched paths for the common proof
   shapes? This needs a closer read of the algebraic law code.
2. How does a predicate pack imported into both registries stay in step when
   one side migrates and the other does not?
3. What does cross-shard fixpoint evaluation look like once global
   projections exist?

## References

- Nistor, *Towards Fully Symbolic Knowledge Representation and Reasoning with
  Large Language Models: An Empirical Study of Formalisms for Neuro-Symbolic
  Question Answering*, alphaXiv, 2026-12-05:
  https://www.alphaxiv.org/abs/2612.towards-fully-symbolic-knowledge-representation-and-reasoning-with-llms
- Nistor, *LLM-Written Prolog Knowledge Bases Beat RAG, 0.968 F1 to 0.861*,
  Towards Data Science:
  https://towardsdatascience.com/llm-written-prolog-knowledge-bases-beat-rag-0968-f1-to-0861/
- AutoSchemaKG, arXiv:2505.23628: https://arxiv.org/abs/2505.23628
