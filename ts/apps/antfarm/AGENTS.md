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
