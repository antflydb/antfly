# Antfly Memory

Use this skill when an agent keeps durable, evidence-backed memory in Antfly across sessions: what the user
prefers, decisions and their rationale, procedures that worked, and facts that later turn out to be wrong.

## Endpoints

- `/memory/v1/mcp/agent` is the small agent toolset: `memory_brief`, `memory_recall`, `memory_observe`,
  `memory_correct`, `memory_forget`, `memory_outcome`, `memory_get` and `memory_explain`. Prefer it inside a
  task. Mutating tools accept an omitted `idempotency_key`; an identical retry replays the first receipt.
- `/memory/v1/mcp` is the full catalog (configuration, curation, consolidation, evaluation). Use it for
  administration, not for routine recall. Mutations there require `idempotency_key`.

Every call names a `space`; `database` and `namespace` default to `default` and `public`. Arguments carry the
action's typed `body`, for example:

```json
{"name": "memory_recall", "arguments": {"space": "team", "body": {"query": "deployment guidance", "token_budget": 2048}}}
```

## Working loop

1. **Start with a brief.** `memory_brief` returns at most 64 compact items that fit `token_budget`
   (default 1024): pinned items first, then constraints, preferences and procedures. Inject it as context.
2. **Recall on demand.** `memory_recall` with a focused `query` when the task needs more than the brief. Keep
   `token_budget` small; recall ranks and truncates to fit it.
3. **Observe evidence, not conclusions.** `memory_observe` records what actually happened or what the user
   said. Antfly derives claims from evidence and keeps provenance, so record the source text, not your
   paraphrase of it.
4. **Correct and forget explicitly.** When the user says a memory is wrong, call `memory_correct` with the
   replacement; when they ask you to forget, call `memory_forget`. Do not silently ignore stale memories.
5. **Report outcomes.** After you used memories to complete a task, `memory_outcome` with the ids you used and
   whether it worked. Outcome utility reorders future recall.
6. **Explain when asked.** `memory_explain` shows why a memory exists and which evidence supports it.

## Rules

- Memory is scoped by grants. A memory you cannot read does not exist for you; never guess its contents.
- Never store credentials or secrets as observations. Intake screening rejects them; do not try to evade it.
- Private memories stay private to their owner; do not restate them in shared spaces.
