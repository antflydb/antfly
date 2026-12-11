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
