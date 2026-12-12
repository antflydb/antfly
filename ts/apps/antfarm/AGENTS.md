# Antfarm: agent notes

Antfarm is the console that ships with Antfly. Commands are in `README.md`; how the
console is built, run against a server, configured at runtime and embedded in the server
is in `ANTFARM.md`; workspace conventions are in `ts/AGENTS.md`.

## Console pages

- Read `../../packages/design-system/DESIGN.md` before building or changing a page. It
  is the grammar for Antfly's consoles: the seven page types and the rules for actions,
  confirmations, permissions, errors, empty and loading states, tables and wording.
- `PAGES.md` lists every route, its page type, and what is on it. A change to a page
  changes its entry there.
- A page that needs something the grammar does not allow is a reason to change
  `DESIGN.md` first. Raise it with the person who asked. Do not make an exception on the
  page.
- A page is built from the design system's components. `PRIMITIVES.md` beside
  `DESIGN.md` is the table from a need to the component that meets it, with its import
  path. `pnpm --filter antfarm lint` runs the design-system check, which fails a raw
  control, a field built by hand, an inline color or pixel size, a color written in
  code, and a clicked `div`. An exception is a comment that names the rule and gives a
  reason: `// design-system: allow <rule> because <reason>`.

## Routes and navigation

- Every address is spelled in `src/lib/routes.ts`, which also holds the addresses that
  lead to another page. Pages, links and tests take addresses from it. It has a function
  that builds each address with an object's name in it (`userPath`, `evalSetPath`,
  `artifactPath`), and the pattern the router matches for it (`ROUTES`, and
  `tablePageRoute` for a page under a table). Every `<Route path>` in `src/App.tsx` is
  one of these. A noun's data module re-exports the functions for its own addresses.
- Under a table, every page publishes the table's crumb and its own through its
  template (`parents`), and the navigation names "Tables" before them.
- The sidebar's groups and items are in `src/lib/navigation.ts`, with the pages of the
  account menu (`accountNav`). The sidebar, the breadcrumb and the command palette all
  read it.
- The shell is in `src/components/layout/`. `console.tsx` fills `ConsoleProvider` from
  `react-router-dom`. The header draws its breadcrumb with `HeaderBreadcrumb` from the
  crumbs `navCrumbs` gives it. Sign in stands in
  `EntryShell` from `@antfly/design-system/console`.

## Data

- Each noun has a data module, `src/lib/{noun}.ts`, with its types, its addresses
  (re-exported from `routes.ts`), its requests and the sentences its pages show, and a hooks file, `src/hooks/use-{noun}.ts`,
  with its TanStack Query hooks. Pages call hooks and never call `fetch`. Secrets is the
  noun to copy from: `src/lib/secrets.ts`, `src/hooks/use-secrets.ts`,
  `src/pages/secrets/`. Users is the noun to copy from for a child noun and for a request
  for one object: `src/lib/users.ts`, `src/hooks/use-users.ts`, `src/pages/users/`.
  Tables and Indexes are the nouns to copy from for requests sent through `@antfly/sdk`,
  for a noun under another's route, and for a form with repeating groups and "Edit as
  JSON": `src/lib/tables.ts`, `src/lib/indexes.ts`, `src/lib/table-schema.ts`,
  `src/pages/tables/`, `src/pages/indexes/`.
  Artifacts is the noun to copy from for a workbench whose request is kept in the
  address and for an operation that is resumed from its address:
  `src/lib/artifacts.ts`, `src/pages/artifacts/`. Privacy is the noun to copy from for
  a thing that exists once under a table, for a list the server pages by cursor, and
  for a settings section with a preview: `src/lib/privacy.ts`, `src/pages/privacy/`.
  Search is the noun to copy from for a workbench with a large request: a form with
  nested repeating groups and "Edit as JSON", a request kept in the address as the
  form's fields (a request written as JSON is named there and never held), and
  result views: `src/lib/search.ts` with `search-filters.ts`, `search-request.ts` and
  `search-component.ts`, `src/hooks/use-search.ts`, `src/pages/search/`. Ask is the noun
  to copy from for a conversation workbench and for a result that arrives in parts:
  `src/lib/ask.ts`, `src/hooks/use-ask.ts`, `src/pages/ask/`. Time series and Graph
  index are the nouns to copy from for a workbench with a drawn result: a chart with its
  values as a table (`src/lib/time-series.ts`, `src/pages/time-series/`), and a working
  component of another package framed in a result (`src/lib/graph-index.ts`,
  `src/pages/graph-index/`). A table's explorers are the pages to copy from for a
  workbench that runs a model at the inference address: `src/lib/explorers.ts`,
  `src/hooks/use-explorers.ts`, `src/pages/explorers/`, with `useAddressForm` for a form
  that follows the request in the address and sends it only when the person runs it.
  A request that only reads the server's own tables and indexes runs when its address is
  opened, as Search, Time series and Graph index do; a page that runs without the button
  says so with `run.onlyReadsServer`. Anything that reaches a model, a generator or an
  inference connection waits for the person, and so does a search that has a part other
  than those `searchOnlyReadsServer` in `src/lib/search.ts` allows.
- A request goes through `@antfly/sdk`, or through `apiRequest` in
  `src/lib/api-request.ts` where the SDK has no method (secrets) or its method throws a
  refusal without its HTTP status (users). A refusal carries its HTTP status. A request a
  person can cancel takes the query's abort signal and passes it on.
  `useApiConnection` supplies the API address and the signed-in person's credentials, and
  a query key starts with the API address. A model is run with `apiRequest` and
  `useInferenceConnection`, which is the inference address in use: the SDK client runs
  models of the data API's own server alone.
- Where Antfarm handles sign-in, `apiRequest` sends none of the browser's own credentials,
  so a refusal comes back to the page as a 401 and the browser does not ask for a password
  in a prompt of its own. The shared client of `@antfly/sdk` is made with
  `sessionFetchFor(apiUrl)` as its `fetch`, so its requests do the same. A request sent
  any other way must too.
- The signed-in person's credentials belong to the server of the data API. Every place
  that attaches an `Authorization` header asks `credentialsMayGoTo(target, apiUrl)` in
  `src/lib/api-request.ts` first, so they never go to another server, such as an
  inference address set to somewhere else. `sessionFetchFor(apiUrl)` applies the same
  rule to the SDK client.
- Signing in is in `src/lib/sign-in.ts` and `src/components/auth-provider.tsx`. The
  session is kept in memory and is gone when the page is loaded again. The client the
  screens share (`useApi`) carries it.
- A page that only some people may read shows one notice in place of its content: the
  page checks the signed-in person's permissions, and takes a 403 from the server the same
  way. Sidebar items are never hidden by role.
- A control a person may not use is shown disabled, with one line saying who can use
  it. `createTableUnavailable` and `changeTableUnavailable` in `src/lib/tables.ts` give
  that line for tables and indexes. `addDocumentsUnavailable` in
  `src/lib/documents.ts` and `reprocessUnavailable` in `src/lib/artifacts.ts` give it
  for what needs the Write permission. A settings section a person may not save keeps
  its form and takes the line as `saveDeniedReason`.
- A page under a table reads the table from its address with `useTablePage`, and an
  `index` in its address is its own. There is no "selected table" kept outside the
  address.
- What belongs to one person and is kept in the browser (a draft, an eval set, the
  record of a graph write) is read and written through `draftStore()` in
  `src/lib/drafts.ts`, under `draftKey` or `keptKey`, never through `localStorage`
  directly. It is the browser's storage only when Antfarm knows who is signed in, and
  this page's memory otherwise. A draft whose field can hold a credential (the gateway's
  request body) goes through `memoryDraftStore()`, which is this page's memory for
  everyone, and its old key is in the list `clearUnownedDrafts` removes.
- Eval sets are kept in this browser's storage, behind query hooks, and are the noun to
  copy from for state that belongs to the browser and for a workbench whose rows arrive
  one request at a time: `src/lib/eval-sets.ts`, `src/hooks/use-eval-sets.ts`,
  `src/pages/evals/`. SQL is the page to copy from for a request that must never be
  sent twice: `src/lib/sql.ts`, `src/hooks/use-sql.ts`, `src/pages/sql/`.
- Graphs are the noun to copy from for a definition edited as repeating groups or as
  JSON and saved against a revision: `src/lib/graphs.ts`, `src/hooks/use-graphs.ts`,
  `src/pages/graphs/`. Graph query keeps the record of a write in this browser before
  the write is sent (`src/lib/graph-query.ts`).
- Models are the noun to copy from for objects read out of another noun's list and for
  a single action in a detail header with a confirmation on a related row:
  `src/lib/models.ts`, `src/hooks/use-models.ts`, `src/pages/models/`. Runtime profile is
  the page to copy from for a thing that exists once, is kept in this browser and is
  shown as a chart with its values: `src/lib/runtime-profile.ts`,
  `src/hooks/use-runtime-profile.ts`, `src/pages/runtime-profile/`. Connections are the
  noun to copy from for a list the server configures and Antfarm only shows:
  `src/lib/connections.ts`, `src/hooks/use-connections.ts`, `src/pages/connections/`.
  Cluster is the page to copy from for a detail page that refreshes itself and for
  lists of records under it: `src/lib/cluster.ts`, `src/hooks/use-cluster.ts`,
  `src/pages/cluster/`. A list filter that chooses one of a few values is
  `SelectFilter` in `src/components/select-filter.tsx`.
- A streamed request goes through the shared client of `@antfly/sdk`
  (`streamAnswer` in `src/lib/ask.ts`), which carries the session. The page keeps what
  has arrived in state, and a hook built on a mutation starts and stops the request.
- Preferences are kept in this browser by the providers that apply them: `use-theme`,
  `use-density`, `use-generator-preference` and `use-api-config`.
- A sentence never holds text from the server. Each noun's `*ErrorMessage` function
  chooses a sentence by status, and asks `sharedRequestError` first. The one place the
  server's answer is shown is a workbench request that was refused or failed: it is data
  under the alert, through the result's `error.data`. Each workbench noun has the function
  that reads it (`searchRefusalData` in `src/lib/search.ts`, `sqlFailure` in
  `src/lib/sql.ts`, `graphQueryFailure` in `src/lib/graph-query.ts`, and the
  `*FailureData` functions of the other workbenches).
- Query defaults are in `src/lib/query-client.ts`. An answer with a 4xx status is not
  asked again, and a mutation is never sent twice. A mutation invalidates every query
  that shows what it changed.
- When `@antfly/sdk` says it is not known whether a change was applied
  (`isOutcomeUnknown` in `src/lib/api-request.ts`), the page sends nothing again. It says
  so in a sentence from the noun's `lib/{noun}.ts`, and its Retry reads the object again
  so the person sees whether the change happened. Table settings and Index are the pages
  to copy from.

## Tests

- Unit tests are Vitest with Testing Library, beside the code. `src/test-support/console.tsx`
  renders pages under the router, the console provider and a query client
  (`renderConsole`), and stands in for the API (`stubApi`). `src/test-support/fake-tables.ts`
  is a server of tables and indexes kept in memory, and its `override` answers the
  requests of another noun in a test.
- End-to-end tests are Playwright, in `tests/`, with the API mocked by `page.route`. CI
  runs them in Chromium against `pnpm preview` of the built bundle:
  `BASE_URL=http://localhost:4173 pnpm exec playwright test --project=chromium`.
  A spec takes `test` and `expect` from `tests/fixtures.ts`. A request to the API that
  no mock answers gets a 501 and fails the test with its method and path, so a mock
  answers what the page asks for and passes anything else on with `route.fallback()`.
  `tests/tables-api.ts` keeps tables and indexes, and `tests/playground-api.ts` adds the
  model playground.
- The command palette's matches by meaning come from `src/data/`. Changing a sidebar
  item changes its definition there, and `src/data/README.md` says how to compute the
  embeddings again.
- A test that needs a signed-in person signs in through the form and then moves through
  the console by its links. Loading a page again ends the session.
