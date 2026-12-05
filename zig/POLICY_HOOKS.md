# Policy Hooks

Status: implemented. [Implementation status](#implementation-status) says what exists and where it
differs from the proposal below; where they disagree, that section describes the code.

Antfly makes many tuning decisions with fixed heuristics: when an agent compacts its context, how a research run
splits its budget, when a shard splits, which algebraic aggregates to materialize, how wide a dense search goes.
This document proposes one mechanism for replacing those heuristics with **policies**: small, pure, checked
programs attached at typed hooks. Agents and operators can write policies; they cannot change the mechanisms that
run them.

The design follows "Agent Harnesses Need Their eBPF" (Wang and Akella, UT Austin, December 2026,
<https://ut-infraai.github.io/2026/12/01/agent-harnesses-need-their-ebpf/>).

## Implementation status

All six rollout phases have code. The proposal's names and units changed in a few places:

**Usage accounting** (`zig/pkg/antfly/src/api/agent_usage.zig`). One `Ledger` per agent run, chained to its
parent, reserves the worst case before each call and settles to reported usage. Cost is integer **micro-USD**
(not micro-cents) from the node's `agents.model_prices` table; a cost budget on a chain with an unpriced model is
rejected with 400. `usage_budget.max_total_tokens` and `max_cost_micro_usd` are accepted by the retrieval agent,
and `ResearchBudget` gained the same caps. Responses carry tokens, cost and a per-role breakdown. Prometheus:
`antfly_agent_{llm_calls,estimated_calls,input_tokens,output_tokens,cost_micro_usd,unpriced_calls}_total` with
`agent`, `role`, `provider` and `model` labels; the table is bounded and folds extra series into `other`. Latency
and a tokens-per-request histogram are not recorded yet.

**Policy language, checker and runtime** (`zig/pkg/antfly-embedded/src/policy/`). Integer-only expressions;
the checker samples, then runs interval analysis, then enumerates, and rejects what it cannot prove as
`unproven`. Relational rules between two inputs defeat interval analysis, so hooks expose differences and
percentages (`shards_left`, `progress_pct`) instead. The registry holds an active policy, a shadow policy and
project rules per hook; installing or promoting a shadow policy resets its shadow counters.

**Hooks.** The catalog uses these names (the proposal's names in parentheses):

| Hook | Output | Default | Built-in rules |
|---|---|---|---|
| `agent.compaction_target` (`should_compact`) | 25-100 % of the target to compact down to | 100 | no thrashing |
| `agent.unit_action` (`compact_action`) | `reduce` / `skip` per exchange | `reduce` | none |
| `agent.tool_output` (`shape_tool_output`) | 10-100 % of the remaining tool context one result may use | 100 | the first result may use at least half |
| `agent.stop_check` (`stop_check`) | `proceed` / `stop` | `proceed` | search before stopping |
| `agent.model_tier` (`choose_effort`) | first chain link to use | 0 | stay in the chain |
| `research.allocate_budget` (`allocate_budget`) | 25-100 % share per researcher round | 100 | spend fully on the last round |
| `research.verify_focus` (`verify_focus`) | `verify` / `skip` per section | `verify` | always verify uncited sections |
| `storage.split_shard` (`split_or_merge`) | `keep` / `split` | the reconciler's threshold | no small splits, shard cap |
| `storage.materialize` (`should_materialize`) | `observe` / `recommend` | the adaptive threshold | at least half the evidence |
| `storage.merge_shards` (`split_or_merge`) | `keep` / `merge` | the reconciler's thresholds | no oversized merges |
| `storage.l0_compaction` (compaction score) | `wait` / `compact` | the level-0 part of the maintenance score | always compact over the hard limit |
| `storage.hbc_search_width` (search width) | 25-400 % of the width the search uses | 100 | keep explicit widths, never narrow filtered searches |
| `storage.lake_maintenance` (lake maintenance) | `run` / `skip` per stage | `run` | never skip a full interval past due |

Agent context hooks also accept request-scoped policies in `context_management.policies`, checked once and cached
by source. Agent hooks run only when a policy is installed; without one the code path is unchanged.

**Storage hooks decide once promoted.** A shadow policy on a storage hook only observes. An active policy, which
an operator installs or promotes, decides for the mechanism, after the mechanism's own safety checks and inside
its built-in rules:

| Hook | Where it decides | What an active policy changes |
|------|------------------|-------------------------------|
| `storage.split_shard` | leader reconciler, per shard past its safety checks | whether the shard splits |
| `storage.merge_shards` | same pass | whether two shards merge; never into a shard at or over the maximum size |
| `storage.materialize` | algebraic index, per persisted query-shape observation | when an observing shape is recommended for materialization |
| `storage.hbc_search_width` | each approximate HBC search | the beam width, as 25-400% of the width the search uses |
| `storage.lake_maintenance` | lake scheduler, per stage | skipping a stage; a skip is undone a full interval past due (`no_starvation`) |
| `storage.l0_compaction` | LSM maintenance step | nothing: shadow only, because the compaction planner picks work from its own limits |

The reconciler and the registry live in different archives, so the reconciler asks through the API-kernel ABI's
`policy_hooks` capability (`policy_observe`, which returns `PolicyDecision{decided, value}`). The storage-engine
archive asks through `policy/observer.zig`, a C-ABI table (`configured`, `decide`, `outcome`) the API installs
with the engine's `antfly_storage_engine_set_policy_observer_v2` export when it creates the registry. Without an
installed policy every path is unchanged. Inputs that compare a value with a mechanism threshold are rounded so
that the threshold stays exact (`size_pct > 100` exactly when the mechanism would split). The promotion gate
promotes a storage hook only when the operator lists it in `promotion.storage_hooks`
(`Definition.automatic_promotion` is false for storage hooks).

**Canaries and outcomes** (`policy/runtime.zig`, `registry.zig`). Disagreement counts say how often a shadow
policy would decide differently, not whether that is better. On hooks whose mechanism reports outcomes
(`Definition.canary`: the agent and research hooks and `storage.hbc_search_width`), a shadow policy may be
installed with `canary_pct` (1-50). Each experiment unit hashes to an arm per hook: an agent run (the root
ledger: a retrieval run inside a research run belongs to the research run) or an HBC search. On the canary arm
the shadow policy decides, if it keeps every rule; on the control arm the active policy or the default does.
When the unit ends it reports its outcome: wall time, priced cost (or tokens when unpriced), failure, and a
hook-specific quality loss (for HBC searches, the k-th result's distance). Counters keep per-arm totals
(`control`, `canary` in the listing). An epoch drops outcomes that arrive after the shadow policy changed. A
research run resumed from a checkpoint, or stopped at one, reports nothing, since its parts could fall on
different arms.

**Statistics** (`api/query_stats.zig`). Per-table query patterns keyed by the request's top-level features, with
counts, errors, latency percentiles and response bytes, plus a slow query log. Per (table, index) latency for
queries that name indexes (a query naming several counts its whole latency for each). Recall@k per index comes
from retrieval-agent eval runs with ground truth: each run records its recall for every index its queries named,
so recall estimates exist where an eval set exists, as proposed; nothing runs extra exhaustive searches.
Compaction debt per table (level-0 runs, runs, bytes, maintenance score and debt hint) comes from the storage
status the table APIs already report. All of it is per node.

**API** (admin listener, storage-maintenance permission): `GET`/`DELETE /admin/v1/stats/queries`,
`GET /admin/v1/policies/hooks`, and under `/admin/v1/policies/hooks/{hook}/`: `POST check`,
`PUT`/`DELETE active|shadow`, `POST promote`, `PUT rules`. The install, remove and promote operations take a
`table` or an `agent` query parameter to act at that scope (see [Scopes](#scopes)); the hook listing reports each
hook's `scopes` and its `scoped` installations with their own counters. Policy counters are exported as
`antfly_policy_{decisions,active_decisions,violations,default_violations,shadow_evaluations,shadow_disagreements,shadow_violations}_total{hook}`,
and each scoped installation's counters as `antfly_policy_scoped_{decisions,...}_total` with `hook`, `scope`,
`name`, `origin` and `extension` labels. To bound the series, an extension's installations of one hook are
summed into one series with `scope="any"`, and past 256 scoped series a hook's remaining installations are
summed into `name="other"`. An install whose `agent` is not a known agent kind, or whose `table` is
not a table this node knows, is refused with 400. `GET /admin/v1/policies/automation` reports the automation
below. The hook listing's `extension_errors` names each extension policy this node refused (it failed to resolve,
or the checker or the project rules rejected it) with the reason, and a `rule_conflict` names the installed policy
it conflicts with, including its scope and the extension that installed it.

**Optimizer agent** (`api/policy_optimizer.zig`, `POST /admin/v1/policies/optimize`). Without a model it only
recommends promote, keep or uninstall for each shadow policy from its counters, with each canary's per-arm
means. The model is an inline `chain`, or a `chain_name` or `generator` from the node configuration; with
`canary_pct` its proposals on hooks that report outcomes start as canaries. With a model it asks the model
for policies, using the hook catalog, counters, query patterns, per-index latency and recall, compaction debt,
and up to four `EXPLAIN ANALYZE` results the caller passes in `explain_analyze`; checks each proposal; gives the
model one repair round with the checker's counterexample; and installs proven proposals in shadow mode on hooks
with no shadow experiment. Proposals may name a `table` or an `agent`; the prompt lists the scopes each hook
takes, the agent kinds and the tables, and a proposal for an unknown scope is refused. A proposal goes to the
scope it names, skipping a scope that already has a shadow. Recommendations cover every shadow installation,
cluster and scoped, with its cluster-wide counters and how many nodes reported them; extension policies are only
noted, since the extension, not the optimizer, owns them. It never installs or promotes an active policy, and it never runs SQL itself, so it
reads no table data with its own authority.

**Replication** (`api/policy_store.zig`). Each hook's active policy, shadow policy, rules and operator table and
agent policies (`scoped`, at most 256 per hook) are one JSON row `policies/<hook>` in the metadata group's replicated job-state store. Only the
metadata leader accepts a change (others return 503 with the not-leader header): it applies the change locally,
writes the row with compare-and-swap against the row it last applied, and reverts on a lost race (409, "retry").
A new leader loads every row before serving. Every metadata node re-reads the rows from its local replica once a
second and replays changed ones into its registry, re-running the checker; a row that no longer proves against
the node's hook version (after an upgrade changed a hook) is not installed and is reported as the hook's
`replication_error`, which is how hook version changes are rechecked. Counters stay per node; the evidence
exchange below combines them. API servers on data-only processes have no replica, so they receive the operator
rows from the metadata leader in each evidence exchange's reply and replay them the same way. Policy changes
sent to a data-only node return 503 with the not-leader header. Extension policies are not in the row; see
below.

**Evidence exchange** (`api/policy_evidence.zig`). Every 15 seconds each API server whose process is not the
metadata leader posts its shadow counters for every installation (hook, scope, name, origin and a digest of the
policy source) to `POST /internal/v1/policies/evidence` on the metadata nodes, trying the last leader first; the
route requires the internal service principal. Metadata nodes post to their peers, and data-only nodes to their
configured metadata API URIs. The leader keeps each node's latest report (at most 512 nodes, 1 MiB per report)
and answers with the committed policy rows. Reports are deltas: each carries a sequence number, the acknowledged
report it is relative to (`base`), the entries that changed since and the entries removed since. When the leader
has no copy at that base (after a leader change, a restart or a lost reply) it answers `full_report`, and the
node sends everything. A node that takes rows sends the digest of the rows it holds; the leader keeps the
committed rows cached (rebuilt when a policy row changes, or after 30 seconds) and sends them only when the
digest differs. The leader accepts a report only for a node id in its catalog snapshot (a metadata node or a
store) and answers 403 otherwise. All nodes share one internal service credential, so this rejects stray and
stale senders, not a node that lies about its id. Cluster-wide evidence for an installation is the leader's own counters
plus every report less than 10 minutes old for the same digest and scope, so a node still running an older
version of a policy does not count. A new leader starts with no reports and waits for the next exchange.

**Automation** (`api/policy_automation.zig`, `agents.policy_automation` in the node config, both off by
default). Only the metadata leader runs it, on the API maintenance tick, and it stops when the leadership term
changes.

- The *promotion gate* runs every `promotion.interval_seconds` (300). For each operator shadow policy on a hook that
  accepts active policies, it promotes when the cluster-wide evidence has at least `min_evaluations` (1,000)
  evaluations from at least `min_nodes` (1) nodes and at most `max_disagreement_pct` (50) percent
  disagreements. A canary is judged on its outcomes as well: it waits until both arms have `min_canary_units`
  (100) outcomes, and is promoted only if the canary arm's mean latency, cost (tokens when unpriced) and quality
  loss are at most `max_latency_regression_pct` (10), `max_cost_regression_pct` (10) and
  `max_quality_regression_pct` (5) percent worse than the control arm's, and its failure rate at most
  `max_failure_regression_pct` (0) points higher. Storage hooks are promoted only when listed in `storage_hooks`;
  `storage.l0_compaction` never is. A shadow policy that broke a rule is uninstalled when `uninstall_violators`
  (true) is set. Each change goes through the replicated store, checking that the shadow is still the one judged,
  so it is a normal policy change that every node replays. The gate never touches extension policies.
- The *scheduled optimizer* runs every `optimizer.interval_seconds` (one day; the first run waits one interval)
  with the configured `hooks` and limits, as the optimize endpoint takes them. Its model is the inline `chain`,
  else the named `chain_name` or `generator` from the node's `chains` and `generators`, else the node's default
  chain, else its default generator, so a named generator's credentials stay in the keystore with the rest of the
  provider configuration. Proposals on hooks that report outcomes are installed with `canary_pct` (0). It
  installs proposals in shadow mode only, as the endpoint does, and never promotes. An inline chain must not hold
  credentials: a string value under a key containing `key`, `token`, `secret`, `password` or `credential` must be
  a `${secret:...}` reference, or the config is rejected.

The automation endpoint reports both settings, the last 64 decisions with their evidence, and the optimizer's
last result or error.

**Decision path** (`policy/registry.zig`, `rcu.zig`, `stripe.zig`). A decision takes no lock. Each hook has
an immutable view, its compiled active and shadow policies, its rules and its scoped installations, published
through an atomic pointer. A decision enters an epoch-based read section (a per-thread stripe counter), reads
the view and leaves. A change builds the new view under the registry lock, swaps the pointer, waits for readers
of the old epoch to leave, and frees the old view. A hook with nothing installed has no view, and the decision
returns the default at once. If building a view runs out of memory, the hook falls back to the locked path
until the next change. Counters are striped per thread on separate cache lines and summed when read.

**Sampling.** Storage hooks on hot paths evaluate their shadow policy for a sample of observations:
`storage.materialize` one in 4 and `storage.hbc_search_width` one in 16 (`Definition.sample_every`). Their
`decisions` and `shadow_*` counters count sampled observations, so the promotion gate's `min_evaluations` and
the optimizer's `min_shadow_evaluations` are in sampled evaluations for them. Only observation is sampled: once
a hook has an active policy or a canary, every call decides.

<a id="scopes"></a>**Scopes** (`policy/registry.zig`). Besides the cluster-wide pair, a hook may hold an active
and a shadow policy per table and per agent kind, from an operator or from an extension. Each hook says which
scopes it takes (`Definition.scopes`): the agent and research hooks take agent policies (`retrieval`, `research`,
`query_builder`, `policy_optimizer`); `storage.split_shard`, `storage.merge_shards` and `storage.lake_maintenance`
take table policies. `storage.materialize`, `storage.l0_compaction` and `storage.hbc_search_width` run inside the
storage engine without a table name and stay cluster-only. A mechanism passes what it knows as a `Context`:
agents pass their ledger chain, innermost first (a retrieval run inside a research run is `retrieval`, then
`research`); the reconciler passes the table through the observation ABI; the lake scheduler passes its table.
The decision uses the most specific matching installation, the innermost agent first, then the table, then the
cluster; at each level an operator policy before an extension's, and among extensions the first by name. Active
and shadow resolve independently, so a table shadow experiment runs next to the cluster's active policy. A
scoped installation keeps its own counters, which count the decisions it shadowed or made. Project rules stay per
hook and bind every installation at every scope. The registry holds at most 1,024 scoped installations.

**Extension policies** (`extensions/policy_member.zig`, `api/extension_policies.zig`). A package may declare
objects of kind `policy` whose `config_json` is `{"hook", "mode", "source", "agent"?}` (`mode` defaults to
`shadow`). Installing the extension resolves the scope (cluster, or the extension's table, or the named agent
with a cluster install), refuses active policies on shadow-only hooks, and runs the checker against the built-in
rules; a refusal fails the install with 400. The members replicate with the extension catalog, so nothing else
is written: every API server reconciles its registry with the `policy` members of its cached catalog snapshot on
its maintenance tick (every 5 seconds at most), installing them with extension origin under the name
`<extension>/<object>` and removing those of dropped or updated extensions. Project rules are checked again then;
a policy they refuse is logged, reported in the hook's `extension_errors`, and not retried until the rules or
the extension change. A policy member naming an unknown agent kind fails the install. Because the catalog
reaches every node, including data-only processes, extension policies do too.

**Checker tests** (`policy/property_tests.zig`). Random policies drawn from every hook's schema and every
single-token mutant of every default policy (swapped comparison or connective, a literal moved by one, another
enum value) go through the checker, and its verdict must agree with concrete evaluation: a proven policy keeps
every rule on 2,000 sampled and boundary inputs, and a counterexample really violates. A registry simulation
interleaves random installs, promotions, uninstalls and decisions and requires that no decision breaks a rule
and no fallback or default violation is ever counted.

**Test coverage.** The registry, replication, admin API, agent chain, extension resolution and sync, and the
lake scheduler's observation have unit tests. Each storage mechanism's call site is tested through the policy
observer with a real index: `storage.hbc_search_width` from HBC searches, `storage.materialize` from persisted
algebraic query-shape observations, the split and merge hooks from the reconciler. The storage, lake and metadata
suites build within 10 GiB per compiler process with `-Dstrip=true`. The registry has tests that decide
from many threads while policies change, and for sampling and the out-of-memory fallback.

**Promotion across leadership changes** (`vopr/policy_gate.zig`, `zig build policy-gate-vopr-test`, part of
`vopr-test`). Three metadata nodes and a data-only node share a fenced job-state store. Seeded runs interleave
elections, traffic, evidence exchanges (some losing their replies), replica syncs and gate runs, and replay
each seed exactly. Every run must keep four properties: a deposed leader's write is fenced, a promotion
happens only on evidence that clears every threshold, a policy is promoted at most once, and no node runs an
active policy that was not committed. A scripted history covers a promotion after a leader change, a lost
reply, and the data node taking the promoted policy.

**End to end** (`zig/e2e/antfly/test_policy_automation.py`). A metadata node with the promotion gate enabled
and a data node: a shadow policy installed on the leader reaches the data node, evidence reported for the data
node gets it promoted, the data node runs it as active, and a report from an unknown node id gets 403.

## Background

The paper studies coding-agent harnesses, which hard-code compaction thresholds, summarization prompts, and
reasoning effort. It tried two ways of letting the agent tune its own harness, and both failed:

- **Give the agent control tools** such as `compact()` and `set_effort()` plus a live context meter. Success on
  long tasks fell from 92% to 52%. The paper calls this "context anxiety".
- **Let the agent edit harness code.** Over half of single-line edits to a simplified controller silently broke a
  baseline rule. One agent-written controller undercounted tokens, and crash rollback, regression tests, and a
  stronger-model reviewer all approved it. In an exokernel-style harness, a model rewrote its own guardian to
  report every update as successful.

Its fix copies the structure of eBPF:

| eBPF | Paper | Antfly |
|---|---|---|
| Attach points (kprobes, XDP, sched_ext) | 15 typed harness hooks | [Hooks](#hooks) on agent loops and storage control loops |
| Restricted bytecode | Loop-free Python subset, read-only state | [Policy language](#policy-language) in Zig |
| Verifier before load | Z3 proves rules for every valid input | [Zig checker](#checker), no SMT solver in the server |
| Default scheduler on failure | Fall back to built-in behavior | Every hook's default policy is today's code |
| Verifier log | Counterexample returned to the authoring model | Checker counterexamples returned by the load API |

Reported results: zero rule violations across about 550 runs, and better solve rates at equal or lower cost on
long-horizon and coding tasks. The task counts are small and the code is not yet released; treat the numbers as
motivation, not as a benchmark Antfly must reproduce.

The lesson Antfly takes is the split of responsibilities:

- **Mechanisms** are trusted Antfly code. They count tokens and cost, render context, store full tool outputs,
  apply shard splits, and run compaction. They enforce invariants regardless of what a policy returns.
- **Policies** are untrusted. They read a snapshot of state and return a bounded decision. They cannot write
  state, perform I/O, loop, or allocate.

The paper's token-undercount bug is impossible under this split, not because a verifier catches it, but because a
policy cannot count tokens at all.

## Goals and non-goals

Goals:

- One policy runtime shared by the agents API, storage self-tuning, and an optimizer agent.
- Mechanisms enforce safety invariants at runtime, so a wrong policy can degrade quality but cannot break
  correctness, budgets, or authorization.
- Policies are deterministic functions of their input, so the Zig simulation harnesses can replay them.
- A failing or rejected policy falls back to the default with no user-visible error beyond diagnostics.

Non-goals:

- General user-defined functions. `zig/FUNCTIONS.md` keeps arbitrary UDFs out of scope, and policies do not change
  that: they only run at hooks.
- Embedding an SMT solver or a proof assistant in the server. See [Checker](#checker).
- Letting agents tune the database through MCP write tools such as `create_index` or `drop_index`.

## Current state

### Agents

- There is no generic hook or middleware layer. The only interception points are `EventSink` and `LiveEmitter` in
  `zig/pkg/antfly/src/api/retrieval_agent.zig` and `BudgetedRunner` in `research_agent.zig`.
- Heuristics are constants or request fields: the history cap and `Budget` in `api/agent_tools.zig`, compaction in
  `api/agent_context.zig`, the iteration cap in `effectiveMaxInternalIterations` (`retrieval_agent.zig`), and the
  research `Budget` and per-researcher tool split in `research_agent.zig`.

### Storage and indexes

Several control loops already adapt, each with its own fixed rules:

| Loop | Code | Fixed knobs |
|---|---|---|
| Shard split and merge | `zig/pkg/antfly/src/metadata/reconciler.zig` (`Reconciler.Config`), `online_merge.zig` | size thresholds, shard limits, cooldowns |
| Algebraic materialization | `zig/pkg/antfly-embedded/src/storage/db/algebraic/adaptive.zig`, `index_config.zig` (`AdaptiveConfig`) | `min_observations`, materialization caps, backfill rows per tick |
| LSM compaction | `storage/lsm_backend/compaction_scheduler.zig`, `work_budget.zig` | scoring and work budget |
| Dense HBC search | `storage/hbc_adapter.zig` | `search_width` admission, EWMA route-cost model |
| Lake maintenance | `zig/pkg/antfly/src/api/lake_maintenance_scheduler.zig` (`Policy`) | intervals and row/byte limits |

### Usage and telemetry

- The retrieval agent returns `RetrievalAgentUsage` (input, output, total, and cached input tokens, `llm_calls`).
  Context compaction returns `AgentContextDiagnostics`.
- The research agent returns `ResearchUsage` with call counts and elapsed time but **no tokens**. Its budgets cap
  calls, not tokens or money.
- Nothing tracks cost.
- Usage exists only in response bodies. `zig/METRICS.md` has no agent or token metric families.
- There is no slow query log, no per-query-pattern statistics, and no OpenTelemetry tracing.

## Design

### Usage accounting

Accounting comes first because every agent hook reads it. It is a mechanism; policies only read its totals.

**One counter for every model call.** Generation, summarization, classification, researchers, the query builder,
and judges all record through one accounting type that every agent shares. Each record holds:

- provider, model, and role (step)
- input, cached input, output, and reasoning tokens
- latency
- whether the counts came from the provider or from `estimateTokens`

**Cost is derived, tokens are the record.** An operator-owned price table, keyed by provider and model, gives
input, cached input, and output prices. Cost is reported only for models with a configured price, in integer
micro-cents, never floats. Prices change; stored tokens let cost be recomputed.

**Reserve, then settle.** Before each call the mechanism reserves the worst case: estimated input plus the call's
`max_tokens` of output, at the highest applicable rate. A call whose reservation would exceed the budget is
refused. After the call, the reservation settles to reported usage. This keeps `reserved + spent <= cap` true at
every point, which is the invariant the checker relies on.

**Where usage appears:**

- **Responses.** Add token fields to `ResearchUsage` to match `RetrievalAgentUsage`. Add optional `cost` and a
  per-role breakdown to both.
- **Durable jobs.** Keep running totals in the job record (`api/research_jobs.zig`) so resume and `advance` keep
  counting across phases. Include them in the signed `ResearchState`, which already protects budget counters
  from client tampering.
- **Prometheus.** Add `antfly_agent_tokens_total{agent,role,provider,model,kind}`,
  `antfly_agent_llm_calls_total`, `antfly_agent_cost_microcents_total`, and a tokens-per-request histogram. Labels
  stay low-cardinality: no table names, user IDs, or request IDs.

**Budgets.** Add optional token and cost budgets next to the existing call-count budgets, enforced by the
reservation. Requests that set neither behave as today.

**Privacy.** Records hold counts only, never prompts or outputs.

### Query and index statistics

Storage policies need state that does not exist yet. Generalize the query-shape observations in
`algebraic/adaptive.zig` into a bounded per-table table of query-pattern statistics (counts, latency percentiles,
rows scanned, index used), plus per-index latency, dense-search recall estimates where an eval set exists, and
compaction debt. This also gives Antfly its first equivalent of `pg_stat_statements` and a slow query log.

### Hooks

A hook is a named attach point with a fixed input struct, a fixed output type, a default policy, and a set of
rules. Inputs are read-only snapshots taken by the mechanism; outputs are enums or bounded numbers.

Agent hooks:

| Hook | Called from | Input (examples) | Output |
|---|---|---|---|
| `should_compact` | `agent_context.zig` before each model call | `ctx_tokens`, `target_input_tokens`, `steps_since_compact`, `size_after_last_compact`, subtask boundary flag | `compact` / `defer` |
| `compact_action` | `agent_context.zig`, once per history item | item `age`, `pinned`, `is_error`, `cited`, `output_tokens`, `in_current_subtask` | `keep` / `mask` / `summarize` / `drop` |
| `shape_tool_output` | retrieval tool execution | output size, tool, `spend_room`, remaining context | `keep` / `preview(n)` / `store_and_reference` |
| `choose_effort` | before each generation call | `cost_spent`, `cost_budget`, `consecutive_errors`, step index | effort level or model tier from the request's allowed set |
| `stop_check` | retrieval loop exit | iterations, evidence count, confidence, `spend_room` | `stop` / `continue` |
| `allocate_budget` | research `runResearchers` | sub-question count, remaining calls, tokens, and cost | per-researcher shares |
| `verify_focus` | research `verify` phase | per-section citation counts, unsupported-claim flags | sections to verify |

Storage hooks:

| Hook | Called from | Output |
|---|---|---|
| `split_or_merge` | reconciler planning | `split` / `merge(with)` / `none` |
| `should_materialize`, `should_dematerialize` | algebraic adaptive lifecycle | `yes` / `no` |
| `compaction_score` | LSM compaction scheduler | bounded score per level |
| `choose_search_width` | HBC dense search | width within the index's configured bounds |
| `lake_maintenance` | lake maintenance scheduler | which tasks run this tick |

The first version of every hook's default policy is the current code, rewritten in the policy language where
practical. That keeps behavior identical until someone installs a different policy.

### Policy language

A small expression language interpreted in Zig.

- Constants, field reads, arithmetic, comparisons, boolean operators, `if` / `else`, `min`, `max`, `abs`, `clamp`.
- No loops, recursion, function definitions, allocation, I/O, or state writes. Evaluation is bounded by program
  size, in the microsecond range.
- Integers and fixed-point decimals only; no floats, so evaluation is deterministic on every platform.
- Typed against the hook: field names, field types, and the output type come from the hook definition, so an
  unknown field or a wrong output type is a load error.
- Output types carry bounds (`Bytes in [min_shard_size, max_shard_size]`, an action enum with no "drop pinned"
  member), so many rules hold by construction.

Example `should_compact`, with the paper's anti-thrashing rule:

```
if s.ctx_tokens >= s.target_input_tokens * 95 / 100 then compact
else if s.at_subtask_boundary
     and s.steps_since_compact >= 2
     and s.ctx_tokens * 3 >= s.size_after_last_compact * 4 then compact
else defer
```

The WASM extension runtime (`zig/pkg/antfly/src/extensions/wasmtime_runtime.zig`) was considered. It provides
sandboxing and fuel limits but no way to check rules about a policy's behavior, and it is not available in every
embedded build. Policies stay in the expression language.

### Checker

The checker is Zig code that runs when a policy is loaded. It does not run on the hot path. It has three layers,
cheapest first:

1. **Type and bounds checks.** Field and output types, and output ranges where the output type is a bounded range.
   Programs have no loops, so they always terminate.
2. **Interval analysis.** Evaluate the policy over input ranges instead of single values and check each rule on
   the resulting output ranges. This is sound but conservative: it may reject a valid policy, never accept a
   broken one. The rejection names the rule and the input range.
3. **Exhaustive and boundary checking.** Where inputs are enums, flags, or bucketed numbers, try every
   combination. Otherwise check boundary values and a seeded random sample. A failure returns a concrete
   counterexample input.

A rule is a logical implication over hook input and output, for example:

- `compact_action`: `item.pinned or item.cited => output != drop`
- `compact_action`: `item.is_error and item.age <= 2 => output == keep`
- `choose_effort`: `s.consecutive_errors >= 3 => output != low`
- `split_or_merge`: `s.since_last_transition < cooldown => output == none`

Each hook ships default rules. Operators can add project rules per table or per agent. Rules are checked against
each other and against the default policy at configuration time, so the fallback always satisfies them.

**The checker is not the safety boundary.** Mechanisms still enforce every safety-relevant rule at runtime:
pinned and cited items are never dropped, shard sizes are clamped, cost is reserved before every call. The
checker's job is early, specific feedback: a counterexample the author, often a model, can fix before the policy
ever runs.

**No Z3 or Lean in the server.** An SMT solver would be a large C++ dependency in every build target, including
embedded Lite and WASM. Interval and exhaustive checking cover the rule shapes above. If richer rules are needed
later, the optimizer agent's tooling can run Z3 out of process; the server still runs its own checker and runtime
enforcement and does not trust the external result. Proving the checker itself correct (Lean or similar) is out of
scope; the simulation harnesses are the better use of verification effort.

### Runtime and fallback

- A loaded policy is stored as validated source plus its compiled form.
- If evaluation fails (it should not, but for example a policy compiled against an older hook version), the
  mechanism uses the default policy and records a fallback counter and diagnostic.
- If a policy's output violates a rule at runtime despite the checker, the mechanism enforces the rule, uses the
  default decision, and records a violation metric. A non-zero violation count is a checker bug.
- Hook definitions are versioned. A hook version change rechecks every installed policy for that hook.

### Storage and Raft

- Policies and project rules are metadata, replicated through Raft. A `policy` object kind in
  `zig/pkg/antfly/src/extensions/mod.zig` lets extensions ship policies.
- Storage hooks that drive reconciliation or background mutation are evaluated only by the active Raft leader, in
  line with the ownership rule in `CLAUDE.md`. Changing the installed policy does not change ownership.
- Policies are pure functions of their input, so the Zig simulation harnesses can replay decisions. Agent hooks
  read live model usage, which is not deterministic; the harness records usage as an input event and replays it.

### Shadow mode

A storage policy can be installed in shadow mode. The mechanism evaluates both the shadow policy and the active
policy on every call, acts only on the active one, and records disagreements and their inputs. An operator, or an
automatic gate, promotes a shadow policy after enough data. Agent policies can be compared the same way across
requests by evaluating both on the same snapshot.

### Optimizer agent

The optimizer agent writes policies and does nothing else. It runs the paper's across-runs loop:

1. Read usage accounting, query-pattern statistics, `EXPLAIN ANALYZE` output, and shadow-mode disagreements.
2. Propose a policy for one hook.
3. Load it through the checker. On rejection, repair using the counterexample and retry, up to a bounded number of
   rounds.
4. Install it in shadow mode.
5. Recommend promotion with the shadow-mode evidence, or retract it. The leader's promotion gate can act on
   the same evidence when the operator turns it on.

It has read access to stats and the policy API only. It has no access to MCP write tools, index DDL, or
configuration outside policies. A policy it writes is limited by the same rules and runtime enforcement as any
other policy.

## API sketch

Exact shapes belong in `specs/openapi/`; this lists the operations needed.

- List hooks with their version, input fields, output type, default policy, and rules.
- Check a policy without installing it. Returns success, or failed rule, counterexample, and checker layer.
- Install, shadow-install, promote, and remove a policy for a hook at cluster, table, or agent scope.
- Add or remove project rules.
- Read policy decision, fallback, violation, and shadow-disagreement counters.
- Agent requests may name a policy per hook, which must already be installed or pass the checker inline.

## Rollout

1. **Usage accounting.** Shared counter, price table, reserve and settle, token and cost fields in `ResearchUsage`,
   job totals, Prometheus metrics, optional token and cost budgets.
2. **Policy language, checker, and runtime**, with agent context hooks first (`should_compact`,
   `compact_action`). These match the paper's evidence most closely, affect one request at a time, and can be
   evaluated with the existing agent eval path.
3. **Remaining agent hooks**: `shape_tool_output`, `choose_effort`, `stop_check`, `allocate_budget`,
   `verify_focus`.
4. **Query and index statistics.**
5. **Storage hooks in shadow mode**, starting with algebraic materialization, then the reconciler, LSM
   compaction, and HBC search width.
6. **Optimizer agent.**

## Testing

- Unit tests for the interpreter and each checker layer, including known-bad policies modeled on the paper's
  failures (compacting away pinned evidence, compaction thrashing, ignoring the spend cap).
- Mutation testing: mutate default policies and confirm the checker or runtime enforcement catches every mutant
  that violates a rule.
- Simulation harness runs with randomized installed policies to confirm leader-only evaluation and that no policy
  breaks storage invariants.
- Agent evals comparing default and candidate policies on success, tokens, and cost.

## Open questions

- Whether interval analysis is precise enough for useful `compact_action` policies, or whether some hooks need
  bucketed inputs so exhaustive checking applies.
- How to estimate dense-search recall online cheaply enough for `choose_search_width` rules.
- Whether per-request inline policies are worth their checking cost, or whether agents should only reference
  installed policies.
- Price table source: operator config only, or a shipped default that operators override.
