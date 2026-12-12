# Antfarm

Antfarm is the web console that ships with Antfly. The `antfly` binary serves it at the
root of its public port, so a standalone server on the default port has its console at
`http://localhost:8080`. It is a React app built with Vite and TypeScript.

## Pages

Every page is one of the page types in the design system's `DESIGN.md`: List, Create,
Detail, Settings, Workbench, List of records, and Entry. Each type is a template in
`@antfly/design-system/console` (`ListPage`, `CreatePage`, `DetailPage`, `SettingsPage`,
`WorkbenchPage`, `RecordsPage`, `EntryShell`), and a page fills its template with what it
shows. `PAGES.md` lists every route, its page type, and what is on each page.

The pages fall in four groups, which are also the groups of the sidebar:

- **Tables.** The tables list, Create table, and every page under `/tables/{table}`: the
  table's overview and settings, documents and artifacts, indexes, privacy, Search and
  the search component, Ask and the answer pipeline, time series, the graph index, eval
  sets and Evaluate, and the embedding, reranking and chunking explorers, which try a model
  on the table's documents.
- **Instance data.** Graphs, Graph query and SQL.
- **Models.** Models, Runtime profile, Connections, the inference gateway, and the
  model playground under `/playground` (Chunk text, Extract, Rerank, Knowledge graph, Embed,
  Read image, Transcribe), whose pages try a model on input a person enters.
- **Instance.** Cluster, Users and Secrets.

Sign in (`/login`) and Preferences (`/preferences`) stand apart from the sidebar.

The sidebar is scoped to the instance, or to one table on every page under it. Its groups
and items are in `src/lib/navigation.ts`, which the sidebar, the breadcrumb and the
command palette all read. Every address is spelled in `src/lib/routes.ts`, with the
addresses that lead elsewhere.

A page keeps what it shows in its address: filters, sort, page, the chosen view, and a
workbench's choices: its operation, model, connection, sample, settings and a short query.
Loading or sharing the address shows the same page, with the request filled in. A request
that only reads the server's own tables and indexes runs when the address is opened:
Search, the search component, Time series, Graph index and Artifacts. A request that sends
what a person entered to a model, a generator or an inference connection, or whose address
chooses the model or connection, waits until the person runs it, and a page that runs as
the person types starts once the person changes something on it. An address never holds a typed text, a document, a
request written as JSON or anything uploaded; those stay in the form and its draft, and an
address that holds one is opened without it and rewritten in place. A playground draft is
filled back in only for the connection and model it was entered for.

## Data

Each noun has a data module, `src/lib/{noun}.ts`, with its types, addresses, requests and
the sentences its pages show, and a hooks file, `src/hooks/use-{noun}.ts`, with its
TanStack Query hooks. Pages call hooks and never call `fetch`.

Requests to the data API go through `@antfly/sdk`, or through `apiRequest` in
`src/lib/api-request.ts` where the SDK has no method. Models run at the inference address,
through `apiRequest`. A refusal carries its HTTP status, and each noun chooses the
sentence it shows by that status. Query defaults are in `src/lib/query-client.ts`.

Some things are kept in the browser rather than on the server: eval sets, runtime
profiles, preferences, the drafts of the workbenches, and the record of a graph write
before it is sent. Drafts, eval sets and the record of a graph write belong to one
person on one server, and are kept in the browser's storage only when Antfarm knows who
is signed in. With `authMode: "external"` it does not, and they last as long as the page.
A draft whose field can hold a credential, such as the gateway's request body, lasts as
long as the page whoever is signed in, and is never kept in the browser's storage.

`AGENTS.md` names the noun to copy from for each kind of page and request.

## Runtime configuration

The page that loads the console can set `window.__ANTFARM_CONFIG__` before the bundle
runs. Every field is optional, and a standalone server sets none of them.

| Field | Meaning | Without it |
|---|---|---|
| `basePath` | The path the console is served under | The root |
| `apiUrl` | The data API's address | `/db/v1` on the same origin |
| `inferenceApiUrl` | The inference API's address | `/ai/v1` on the same origin |
| `authMode` | `local`: Antfarm signs people in when the server asks for it, and has the Users and Secrets pages. `external`: the page that loads the console signs people in, requests carry its same-origin credentials, and those pages are left out | `local` |
| `sourceDiagnostics` | Search reports the access status of the table's sources | Off |
| `instanceName`, `cloudInstanceUrl` | The instance's name, shown at the top of the sidebar, and a "Back to Antfly Cloud" link to its page there, when both are set | "Antfarm", and no link |

The type is `AntfarmRuntimeConfig` in `src/runtime-config.ts`.

A build can also hold only part of the console. `VITE_PRODUCTS` at build time is a
comma-separated list of `antfly` (the data pages) and `inference` (the model pages), and
holds both when unset. `.env.example` shows it.

## Development

Commands run from `ts/`, through the pinned toolchain or with the same Node and pnpm
versions:

```bash
pnpm install
pnpm --filter antfarm dev
```

The Vite dev server is at `http://localhost:5173`. It sends `/db`, `/ai`, `/api`,
`/auth`, `/ml` and `/healthz` to a running Antfly server, `http://127.0.0.1:8080` unless
`ANTFARM_API_PROXY_TARGET` names another:

```bash
ANTFARM_API_PROXY_TARGET=http://127.0.0.1:18080 pnpm --filter antfarm dev
```

Start a server for it with `antfly standalone`. A server started with `--auth true` makes
the console ask for a sign-in.

Checks:

```bash
pnpm --filter antfarm lint        # Biome, then the design-system check
pnpm --filter antfarm typecheck   # the command index, then tsc
pnpm --filter antfarm test        # Vitest unit tests
pnpm --filter antfarm build       # the command index, tsc, then vite build into dist/
```

End-to-end tests are Playwright, in `tests/`, with the API mocked. They run against a
served bundle:

```bash
pnpm --filter antfarm build
cd apps/antfarm
pnpm preview &
BASE_URL=http://localhost:4173 pnpm exec playwright test --project=chromium
```

`ANTFARM_PLAYWRIGHT_USE_SYSTEM_CHROME=1` uses the installed Chrome in place of
Playwright's own browser.

## The design-system check

`pnpm --filter antfarm lint:design-system` runs `ts/scripts/lint-design-system.mjs`
with `design-system-lint.config.mjs`. It fails a raw control where a design-system
component exists, a field built by hand, a control with no accessible name, an inline
color or pixel size, a color written in code, and a clicked `div`. An exception is a comment on the line before that names
the rule and gives a reason:

```tsx
// design-system: allow <rule> because <reason>
```

`PRIMITIVES.md` in the design system maps each need to the component that meets it.

## The bundle in the server

The server embeds the built console from `zig/pkg/antfly/antfarm`, which is committed.
After a change to Antfarm, or to a package it depends on, build it and copy it there:

```bash
cd ts
node scripts/run-pinned-toolchain.mjs pnpm --filter antfarm... build
rm -rf ../zig/pkg/antfly/antfarm/*
cp -r apps/antfarm/dist/* ../zig/pkg/antfly/antfarm/
```

`make generate` at the repository root does the same as its last step. CI builds the
bundle with the pinned toolchain on Linux and fails when
`diff -qr apps/antfarm/dist ../zig/pkg/antfly/antfarm` finds a difference
(`scripts/ci/check.sh`). The build uses esbuild's minifier and one JavaScript and one CSS
file, so the bytes depend only on the sources and the toolchain.

## The command palette

⌘K, or Ctrl+K, opens the palette. It lists the sidebar's items, "Create table" and
"Toggle theme", and filters them by name and by the name of a page's sidebar group, so
"playground" lists the pages of "Model playground". An entry whose name matches is listed
before one whose group alone matches. A phrase that neither contains is matched by meaning
to the closest entries, with embeddings kept in `src/data/`. `src/data/README.md` says
how they are made.
