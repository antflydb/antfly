# Docs authoring standard

Every page under `docs/guides/` is one of four kinds. A **guide** takes a reader who has
finished the [Quickstart](quickstart.mdx) to one named outcome. A **concept** page explains
how one part of Antfly works so the reader can make good decisions with it. A **provider**
page (`providers/`) describes one inference provider, and a **model** page (`models/`)
describes one model Antfly runs locally. Both are
written for people steering an agent-assisted workflow: the agent gets its knowledge from
the `antfly-skills` skill, so the page's job is judgment and context, not exhaustive
reference. Everything under `docs/guides/` publishes to the docs site, `.md` files as unlisted
pages; the site's sync skips only this file by name.

The bar for every sentence: it earns its place or it goes. Nothing stays because it was
there before.

## Voice

Docs are a demonstrating surface. They show the result; they never make the company's
argument. The test for any sentence: if it would survive as a slide in a pitch, it does
not belong here. Mechanism is fine ("closest can still be far away, and an answer
generated from far-away context is confidently wrong"). Slogans are not ("an agent
believes what it retrieves").

- Second person, present tense, imperative for instructions. The reader is the one
  building; Antfly is the tool in their hands.
- Short sentences, one idea each. Contractions are natural.
- No em-dashes, and no double-hyphen stand-ins. Recast with a period, colon, comma, or
  parentheses.
- No hype, no pain exaggeration, no rhetorical-question hooks, no "simply" or "just".
- No copywriting rhythm. The tells: a clipped fragment landing a paragraph ("Nothing
  leaves it."), an aphorism standing in for an explanation ("Write to Postgres; query
  Antfly."), the "not X. Y." reversal, a repeated device across pages ("Three steps get
  you there."), and a cute closer on a technical point. If a sentence would read as a
  pull quote, rewrite it as a plain statement or delete it.
- "Antfly", never "AntflyDB". "Antfly Inference" for the built-in model runtime.
  "standalone mode" for `antfly standalone`.
- Roadmap never appears as shipped, and no future-tense feature promises.
- Explain the why only for non-obvious steps. Readers are here for the commands.
- Callouts carry one fact each and only when the fact would otherwise be missed. An
  `info` callout that restates the paragraph above it is deleted.

## Frontmatter

`title`, `description`, `order`, and optionally `unlisted` and `sidebar` drive the site.
Pages that carry `prerequisites`, `difficulty`, `estimatedTime`, and `tags` keep them,
and the site renders them as a banner under the title; the estimates describe hand
execution, so keep them honest and do not invent them for a page that lacks them. A
real state requirement (credentials, a running Postgres) still goes in Before You Start
as prose with a verification command, whether or not it is also listed in
`prerequisites`.

- Guide titles are an outcome with a verb: "Build a Support Answer Agent", "Tune Hybrid
  Search". The `description` is what the reader ends with, one sentence.
- Concept pages set `sidebar: concepts` and take a noun title: "Document Engine",
  "Antfly Lite". The `description` says what the page explains.

`sidebar` picks the site section, and `order` sorts within it (unique per section; unset
sorts last, by title):

| `sidebar` | Section | Holds |
|---|---|---|
| `getting-started` | Getting Started | The Quickstart |
| omitted | Build | Outcome guides, such as the use-case walkthroughs |
| `concepts` | Concepts | How search, indexes, graphs, and Lite work |
| `ingest` | Ingest and Enrich | Getting data in: documents and OCR, media, transcription, CDC |
| `inference` | Inference | The model runtime, providers hub, and model compatibility |

Pages under `providers/` and `models/` need no `sidebar`; they nest under Inference as
Providers and Models. An unknown `sidebar` value lists the page under Build.

## Guide anatomy

Target 120 to 200 lines. Every guide uses the same six h2 headings, in this order, so
the outline on the right of the page reads the same on every guide. Only the h3 steps
under Build It vary.

1. **`<Questions>`** right after frontmatter: three to five questions a person would
   actually type into a search box.

2. **`## The Result`.** One or two sentences on what the reader has when they finish,
   in their own world, then the finished artifact: the final request and a trimmed real
   response, or the finished component. This is what lets the reader decide in ten
   seconds whether the page is for them. No framing, no category, no what-this-guide-
   covers sentence; the title already said that.

3. **`## Before You Start`.** What must already be running, as a sentence fragment
   listing the state ("Antfly running in standalone mode and Ollama with a small model
   pulled:") followed by a command that proves it. A real state requirement lives here,
   never in frontmatter.

4. **`## Build It`**, with numbered h3 steps (`### 1. Create the Help Table`). Each
   step ends in something runnable with visible output. Real commands against
   `http://127.0.0.1:8080`, real JSON, no `{{PLACEHOLDER}}` blocks. Use `<Tabs>` for CLI
   and cURL where both exist. Step headings are imperative. Reference material a step
   needs (per-provider setup, for instance) goes in an unnumbered h3 after the steps.

5. **`## Tradeoffs`.** The tuning decision, tradeoff, or failure mode the reader has to
   own because the skill cannot own it for them. Open with one plain sentence that
   names the specific decision (the heading is fixed, so the first sentence carries the
   content), then the mechanism. One section, even when it holds two decisions.

6. **`## Use Agent Skills`**, verbatim shape:

   ```md
   ## Use Agent Skills

   Everything above is also encoded in the [Antfly skill](https://github.com/antflydb/antfly-skills),
   so a coding agent can execute this guide for you:

   ```bash
   npx skills add antflydb/antfly-skills
   ```

   Then prompt it with the outcome, for example "<one concrete prompt matching this
   guide>", and use this page to judge the result.
   ```

7. **`## Next Steps`**: two or three links, each with a clause saying why you would go
   there.

Not in a guide: an "Overview" section, a "What this doesn't do" section, a
"Troubleshooting" section (fold the two errors people actually hit into the step where
they happen), an "Additional Resources" list, a feature table, any other h2.

## Concept anatomy

Target 150 to 300 lines. Concept pages answer "how does this work and what should I
decide?" They are read when a guide's Tradeoffs section was not enough. The mechanism
sections vary by subject; the bookends do not.

1. **`<Questions>`** as above.
2. **The opener**, no heading: what the thing is in one or two sentences, and the one
   decision the reader most often needs it for. Then the smallest runnable example that
   proves the thing exists, where one fits in ten lines.
3. **Sections by mechanism**, each answering one question the reader has. Headings are
   nouns or short claims, not "How It Works" or "Overview". Tables for state machines
   and option matrices; prose for reasoning.
4. **`## Use Agent Skills`** and **`## Next Steps`** as in guides, where a concrete
   prompt makes sense. A concept page whose subject an agent would never be prompted to
   "do" (model compatibility, for instance) skips the agent section.

   No closing recap. A section that restates the page as a list of rules ("Decisions",
   "Summary", "Key Takeaways") is deleted; the guidance belongs in the section that
   explains the mechanism.

## Provider anatomy

Target 30 to 130 lines, one page per provider in `providers/`. Keep the same h2
headings in this order so provider pages compare side by side:

1. The opener, no heading: what the provider is and which components it offers.
2. **`## What It Provides`**: a table with one row per component (embedder, reranker,
   reader, transcriber, speech, generator, extractor, decider, web search) and the
   inputs that component accepts (text, image, audio, video, PDF). Inputs come from the
   adapter code, not the provider's marketing; when they depend on the model, name an
   example model.
3. **`## Credentials`**: the `${secret:...}` or environment variable names the code
   reads. Never a literal key.
4. **`## Example`** (or one h2 per component when the provider has several distinct
   setups): the smallest working configuration for the main component.
5. **`## Limits`**, when there are any: request caps, rate limits, unsupported inputs.
6. **`## Related`**: two or three links.

The component and provider matrix lives in `inference-providers.mdx` and is generated
by `scripts/generate_provider_matrix.py`; update the specs, not the table.

## Model anatomy

Target 60 to 250 lines, one page per model in `models/`, for a model with its own
setup, prompts, or limits beyond a row in `supported-models.mdx`. Start with what
the model does and why to pick it, then: how to pull it (the full owner-qualified
reference, pinned to a revision when the registry does), a working request, how to
use it in an enrichment, and the user-facing limits. Benchmarks, kernel switches, and
qualification evidence belong in `docs/design/` or its `history/`, linked once at the
end.

## Facts

Every endpoint, flag, provider name, enum value, and default is verified against the
**current** Antfly source before it ships. The API surface has moved and older examples
break silently. The recurring traps:

- API bases are `/db/v1` (database), `/auth/v1` (users and keys), `/ai/v1` (inference).
  Never `/api/v1` or a bare `/v1`. The host is `http://127.0.0.1:8080`, not
  `localhost`, because standalone's default bind is the numeric loopback and
  `localhost` resolves to IPv6 first on some systems.
- The local inference provider is `antfly` (not `termite`); the CLI namespace is
  `antfly inference` and the local server command is `antfly standalone`.
- Queries use the stage keys: named `retrievers` (`text`, `semantic`,
  `graph_metric`, `traverse`), `fusion`, `rerank`, `graph`, and a `query` that only
  filters when retrievers are present. Write examples in that shape; the older
  top-level fields (`full_text_search`, `semantic_search`, `indexes`,
  `filter_query`, `exclusion_query`, `merge_config`, `reranker`, `graph_queries`)
  are deprecated v0.4 aliases and no guide should lead with them. Join
  `right_filters` and context sources take `query` too.
- Fusion is configured with `fusion: {method, weights, window_size, k}`. `method`
  is `rrf` (default) or `rsf`; `weights` are keyed by retriever name.
- A `model` rerank stage takes `provider`, `field` (or `template`), `candidate_count` (the
  scoring window, at least `offset + limit`, capped at 1,000 and at 200 on Vertex),
  and `model`, which the `antfly` provider can omit when one reranker is installed.
  The providers that execute are `antfly`, `cohere`, and `vertex`. Pruning runs
  after fusion and reranking and before `offset` and `limit`.
- The preferred models, and so the ones every guide should use: embedding
  `google/embeddinggemma-2:bf16-safetensors-bundle-v1` (text, images, audio, and video, 768
  dimensions), reranking `ggml-org/Qwen3-Reranker-0.6B-Q8_0-GGUF:gguf:Q8_0`,
  extraction `fastino/gliner2.5-base-v1` (pull the pinned
  `:safetensors@54785d51df8d86a0d8f2eb212fec15871aad2c4d` revision), OCR
  `lightonai/LightOnOCR-3-0.8B`, and generation `ggml-org/gemma-4-E4B-it-GGUF`
  (pull `:gguf:Q4_0`). The `hf:` prefix on pull refs is optional (the registry
  strips it if present). `dimension` is probed, not passed.
- Retrieval-agent generation runs via `steps.generation` and accepts providers
  `gemini`, `vertex`, `openai`, `ollama`, `antfly` only; `stream` defaults to
  `true`, so responses are SSE unless `stream: false`.
- A `semantic` retriever names exactly one `index`.
- `sync_level: "full_index"` for read-after-write vector queries.
- Model refs are owner-qualified; a bare name is rejected.

When in doubt, `antfly-skills/references/` is the verified corpus (CI-checked against
`openapi.yaml`); the implementation outranks spec prose.

A guide ships only after someone, or an agent under observation, has executed it
end-to-end against a live instance.
