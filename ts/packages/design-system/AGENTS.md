# @antfly/design-system: agent notes

Antfly's shared component library. Public API and usage are in `README.md`; build,
release and workspace conventions are in `ts/AGENTS.md`.

## Console pages

- Read `DESIGN.md` in this directory before building or changing a console page, in this
  package or in an app. It is the grammar for Antfly's consoles: the seven page types and
  the rules for actions, confirmations, permissions, errors, empty and loading states,
  tables and wording.
- A page that needs something `DESIGN.md` does not allow is a reason to change
  `DESIGN.md` first. Raise it with the person who asked. Do not make an exception on the
  page.
- `DESIGN.md` ships in the npm package. Keep it in `files` in `package.json`.
- The templates for the seven page types are in `src/console` and are exported from
  `@antfly/design-system/console`. A template enforces the rules it can check by what it
  accepts and by throwing, with a message that ends "See DESIGN.md." Change a rule in
  `DESIGN.md`, the template and its test together.
- The templates take links, navigation and the current path from `ConsoleProvider`
  (`src/console/provider.tsx`). Do not import a router, a data library or anything that
  belongs to one app into `src/console`.
- Tests are Vitest with Testing Library, beside the code as `*.test.tsx`. Run them with
  `pnpm --filter @antfly/design-system test`. `src/console/test-support/console.tsx` has
  `TestConsole`, a provider with an address kept in memory.
- Examples, tests and comments in this package use neutral nouns: table, index, key,
  backup.
