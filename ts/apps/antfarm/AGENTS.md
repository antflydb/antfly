# Antfarm: agent notes

Antfarm is the console that ships with Antfly. Commands are in `README.md`, the
information architecture is in `ANTFARM.md`, and workspace conventions are in
`ts/AGENTS.md`.

## Console pages

- Read `../../packages/design-system/DESIGN.md` before building or changing a page. It
  is the grammar for Antfly's consoles: the seven page types and the rules for actions,
  confirmations, permissions, errors, empty and loading states, tables and wording.
- `PAGES.md` is the page plan: every route, its page type, what is on it, and the build
  order.
- A page that needs something the grammar does not allow is a reason to change
  `DESIGN.md` first. Raise it with the person who asked. Do not make an exception on the
  page.
- Before hand-rolling a control, check `@antfly/design-system`.

## Routes and navigation

- Every address is spelled in `src/lib/routes.ts`, which also holds where each old
  address leads. Pages, links and tests take addresses from it.
- The sidebar's groups and items are in `src/lib/navigation.ts`. The sidebar, the
  breadcrumb and the command palette all read it.
- The shell is in `src/components/layout/`. `console.tsx` fills `ConsoleProvider` from
  `react-router-dom`.

## Data

- Each noun has a data module, `src/lib/{noun}.ts`, with its types, its addresses, its
  requests and the sentences its pages show, and a hooks file, `src/hooks/use-{noun}.ts`,
  with its TanStack Query hooks. Pages call hooks and never call `fetch`. Secrets is the
  noun to copy from: `src/lib/secrets.ts`, `src/hooks/use-secrets.ts`,
  `src/pages/secrets/`.
- A request goes through `@antfly/sdk`, or through `apiRequest` in
  `src/lib/api-request.ts` where the SDK has no method. A refusal carries its HTTP
  status. `useApiConnection` supplies the API address and the signed-in person's
  credentials, and a query key starts with the API address.
- Text from the server is never shown to a person. Each noun's `*ErrorMessage` function
  chooses a sentence by status, and asks `sharedRequestError` first.
- Query defaults are in `src/lib/query-client.ts`. An answer with a 4xx status is not
  asked again, and a mutation is never sent twice. A mutation invalidates every query
  that shows what it changed.

## Tests

- Unit tests are Vitest with Testing Library, beside the code. `src/test-support/console.tsx`
  renders pages under the router, the console provider and a query client
  (`renderConsole`), and stands in for the API (`stubApi`).
- End-to-end tests are Playwright, in `tests/`, with the API mocked by `page.route`. CI
  runs them in Chromium against `pnpm preview` of the built bundle:
  `BASE_URL=http://localhost:4173 pnpm exec playwright test --project=chromium`.
