# Antfarm command data

The command palette lists the sidebar's items, which come from
`src/lib/navigation.ts`, with "Create table" and "Toggle theme". Typing filters
them by name. When no name contains what was typed, the palette matches the
phrase to the closest entries by meaning, with the files here.

`command-definitions.json` holds one definition for each instance entry of the
palette: its label (the sidebar's name for it), a description, and the route or
action it leads to. A unit test checks that the labels are the palette's own.

`command-index.json` is generated from the definitions. It holds each one with
the embedding of its label and description, and the name of the model that made
them. In the browser the palette asks the connected server's
`/ai/v1/embed` for the embedding of the typed phrase with that model, and ranks
the entries by cosine similarity. A server without the model gives no matches
by meaning; matching by name still works.

The model is `sentence-transformers/all-MiniLM-L6-v2`, the name an Antfly server
gives it after `antfly inference pull sentence-transformers/all-MiniLM-L6-v2`.

When changing a definition:

1. Edit `command-definitions.json`.
2. Start an Antfly server whose models directory holds the model, for example
   `antfly standalone --models-dir <dir>` after
   `antfly inference pull sentence-transformers/all-MiniLM-L6-v2 --models-dir <dir>`.
3. From `ts/apps/antfarm`, run
   `node scripts/sync-command-index.mjs --embed http://localhost:8080/ai/v1/embed`.
   It computes the embeddings that are missing and keeps the others. An embedding
   is kept only while its model, label and description are unchanged.
   `--model <name>` changes the model and computes every embedding again.

`pnpm --filter antfarm typecheck` and `pnpm --filter antfarm build` both verify
that `command-index.json` is synced with the definitions.
