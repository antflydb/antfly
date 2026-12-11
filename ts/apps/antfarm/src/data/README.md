# Antfarm command data

The command palette lists the sidebar's items, which come from
`src/lib/navigation.ts`. The files here serve the palette's other job: matching
a typed phrase to the closest pages when no entry contains it.

`command-definitions.json` holds the phrases that can be matched: for each, a
label and a description, and the route or action it leads to. The palette shows
a match under the name the sidebar gives its route.

`command-index.json` is generated from the definitions. It holds each one with
the precomputed embedding of its label and description.

When changing a definition:

1. Edit `command-definitions.json`.
2. Run `pnpm --filter antfarm generate:commands`.
3. If the script reports missing embeddings, compute them for the changed
   definitions before committing. An embedding is reused only while the label
   and the description it was computed from are unchanged.

`pnpm --filter antfarm typecheck` and `pnpm --filter antfarm build` both verify
that `command-index.json` is synced with the definitions.
