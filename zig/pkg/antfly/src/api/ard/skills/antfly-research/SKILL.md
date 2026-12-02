# Antfly Research

Use this skill when a question needs a planned, multi-step investigation with a cited written report, over one
or more Antfly tables and optionally the web.

## Run research as a task

Call the MCP `research` tool. It creates a durable research job and returns an MCP task immediately; poll it
for progress while you keep working. Each poll lets the server run the next bounded phase (plan, research,
write) under your current grants, so revoked access stops the job at the next phase. Progress is checkpointed
after every phase, so a server restart resumes from the last completed phase instead of replaying model calls.

Clients without the MCP tasks extension cannot run `research` over MCP. Use the REST job API instead:
`POST /db/v1/agents/research/jobs`, then `POST /db/v1/agents/research/jobs/{id}/advance` until the job is
terminal, or `GET /db/v1/agents/research/jobs/{id}` to read it.

## Arguments

- `query`: the research question.
- `queries`: the tables to research, each `{"table": "...", ...}` with optional `indexes`, `fields` and
  `limit`. A bare `tableName` is shorthand for one table.
- `generator` or `chain`, or `steps` with generators for `plan`, `research` and `write`. Reference credentials
  through server connections, the secret store or the environment; durable jobs reject inline API keys.
- `budget`: optional limits on phases, queries and tokens. The job never exceeds its declared worst case.
- `tools`: optional agent tools such as web search, when the deployment enables them.

## While it runs

- Status messages name the current phase.
- Cancelling the task is cooperative: a phase in flight finishes, then the job stops.
- A completed task carries the report and its citations. Cite document ids from it when you answer.
- Jobs and their results are kept for seven days; an owner may hold 16 active jobs.
