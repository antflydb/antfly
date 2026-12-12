# Antfarm

Antfarm is the web console that ships with Antfly. A standalone server serves it at the
root of its public port, `http://localhost:8080` by default. It has pages for tables,
documents, indexes, search, Ask, evals, graphs, SQL, models and the model playground,
connections, the cluster, users and secrets.

- [ANTFARM.md](ANTFARM.md): how the console is built, its data layer, the runtime
  configuration, development against a server, and how the bundle the server embeds is
  produced and checked.
- [PAGES.md](PAGES.md): every route, its page type, and what is on each page.
- [AGENTS.md](AGENTS.md): conventions for changing pages, and the code to copy from.

## Development

From `ts/`:

```bash
pnpm install
ANTFARM_API_PROXY_TARGET=http://127.0.0.1:8080 pnpm --filter antfarm dev
pnpm --filter antfarm lint
pnpm --filter antfarm typecheck
pnpm --filter antfarm test
pnpm --filter antfarm build
```

The dev server is at `http://localhost:5173` and sends API requests to the server
`ANTFARM_API_PROXY_TARGET` names.

## Build into the server

The server embeds the committed build in `zig/pkg/antfly/antfarm`. After changing
Antfarm or a package it depends on, rebuild it from `ts/` and copy `apps/antfarm/dist`
there, as [ANTFARM.md](ANTFARM.md) describes, and commit the result. `make generate`
does the same, and CI fails when the two differ.
