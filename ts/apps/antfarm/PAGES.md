# Antfarm: pages

This document lists every page Antfarm has and what is on each one. It applies the
grammar in `@antfly/design-system`'s `DESIGN.md` and adds no rules of its own. Every page
uses only what the Antfly API already does. Section 9 lists what the API cannot do yet.

Route prefix: `T` = `/tables/{table}`. All routes are relative to the base path in the
runtime configuration.

## 1. Nouns

| Noun | Scope | Parent | Create | Change | Remove |
|---|---|---|---|---|---|
| Table | instance | | yes | schema | drop |
| Index | table | Table | yes | | drop |
| Document | table | Table | upload, add | | |
| Artifact | table | Document | | reprocess | |
| Privacy finding | table | Privacy | Scan table | | |
| Eval set | browser | | yes, import | | delete |
| Eval item | browser | Eval set | yes | | remove |
| Graph | instance | | yes | definition | drop |
| Model | instance | | | | |
| Model instance | instance | Model | Load model | | unload |
| Connection | instance | | | | |
| Node | instance | Cluster | | | |
| User | instance | | yes | password | delete |
| Permission | instance | User | yes | | remove |
| Secret | instance | | yes | value | delete |

A connection is an outside system this instance is authorized to reach. Antfarm shows the
connections the server has and does not add or remove them.

Things that exist once and have no list: Cluster (per instance), Privacy (per table),
Runtime profile (per browser and connection), Preferences (per browser).

A document has no list and no page of its own. Documents are found with Search, and a
document's artifacts are looked up by key on the Artifacts page.

Words that are not nouns here: schema (a table's settings), section (a page), playground
and explorer (workbench pages: a page of the model playground tries a model on input a
person enters, and a table's explorer tries one on that table's documents), retrieval (a
sidebar group),
generator (a model used to generate, chosen in Preferences or on the page that uses it),
reprocess job (an operation on the Reprocess table page).

Two things are graphs. A **graph** is a named definition over tables, queried with Cypher.
A **graph index** is an index of one table, explored by key. "Graph" always means the
first, and the second is always written "graph index".

## 2. Navigation

The sidebar is the only navigation, and it is scoped to the instance or to one table.

**Instance sidebar.** The header shows "Antfarm".

- Data: Tables, Graphs, Graph query, SQL
- Models: Models, Runtime profile, Connections, Inference gateway
- Model playground: Chunk text, Extract, Rerank, Knowledge graph, Embed, Read image,
  Transcribe
- Instance: Cluster, Users, Secrets

**Table sidebar.** Shown on every page under `T`. The header shows the table name and
status, the table switcher, and "All tables". The switcher keeps the current page when it
changes table, and ends with "Create table".

- Table: Overview, Indexes, Artifacts, Privacy, Settings
- Retrieval: Search, Search component, Ask, Answer pipeline, Time series, Graph index,
  Eval sets
- Explore: Embeddings, Reranking, Chunking

**Account menu** (sidebar footer): Preferences, Sign out. The menu is named for the
signed-in person and says what they may do ("Administrator", "3 permissions"). "Sign out"
is absent when sign-in is off or handled outside Antfarm: one item is not worth a menu, so
the footer then holds "Preferences" alone, as a link.

**Header.** The breadcrumb, the command palette button and the theme control.

**Breadcrumbs** name the sidebar item, the table, the page and the object, by name.

**Command palette** (⌘K). It lists the sidebar items of the instance and "Create table".
Inside a table, a group "Current table: {table}" lists the sidebar items of that table
plus "Upload documents", "Add document", "Create index" and "Reprocess table". On a page
outside any table, the same group holds the table last opened in this tab: "Open
{table}", "Search {table}", "Ask {table}", "Upload documents to {table}" and "Create
index for {table}". It also holds "Toggle theme" and matches a typed phrase to
the closest pages. Typed text matches an entry's name and the name of its sidebar group;
an entry matched by its name is listed first. Every entry is a link to a page's own route.

**Connection status.** When the server cannot be reached, the shell shows one alert under
the header, with "Retry".

Rules for the sidebar:

- A sidebar item is never disabled or hidden by role. "Graph index" on a table with no
  graph index opens the page, which says what is missing and offers "Create index". Users
  and Secrets, for a person who is not an administrator, show one notice in place of
  their content. Users, on a server with sign-in off, shows one notice saying so.
- Build flags decide which groups exist. `VITE_PRODUCTS=antfly` builds Data, Connections,
  Instance and the table sidebar. `VITE_PRODUCTS=inference` builds Models, Runtime
  profile, Inference gateway and Model playground. The default build has both.
- When sign-in is handled outside Antfarm (`authMode: "external"`), Users and Secrets
  and their routes are absent.

**Opened from Antfly Cloud.** The runtime configuration may carry two optional fields:
the instance name, and the address of that instance in Antfly Cloud. When both are
present, the instance sidebar header shows the instance name and "Back to Antfly Cloud",
which links to that address. Without them the header shows "Antfarm" alone.

## 3. Routes

### Entry and account

| Route | Type | Page |
|---|---|---|
| `/login` | Entry | Sign in |
| `/preferences` | Settings | Preferences |

### Tables

| Route | Type | Page |
|---|---|---|
| `/` | List | Tables |
| `/tables/new` | Create | Create table |
| `T` | Detail | Overview |
| `T/settings` | Settings | Table settings |
| `T/documents/upload` | Create | Upload documents |
| `T/documents/new` | Create | Add document |
| `T/artifacts` | Workbench | Artifacts |
| `T/documents/{key}/artifacts/{artifact}` | Detail | Artifact |
| `T/reprocess/new` | Create | Reprocess table |
| `T/indexes` | List | Indexes |
| `T/indexes/new` | Create | Create index |
| `T/indexes/{index}` | Detail | Index |
| `T/privacy` | Detail | Privacy |
| `T/privacy/findings` | List (records) | Privacy findings |
| `T/privacy/settings` | Settings | Privacy settings |
| `T/search` | Workbench | Search with optional per-index similarity or distance cutoffs |
| `T/search/component` | Workbench | Search component |
| `T/ask` | Workbench (conversation) | Ask |
| `T/ask/pipeline` | Workbench | Answer pipeline |
| `T/time-series` | Workbench | Time series |
| `T/graph-index` | Workbench | Graph index |
| `T/evals` | List | Eval sets |
| `T/evals/new` | Create | Create eval set |
| `T/evals/import` | Create | Import eval set |
| `T/evals/{set}` | Detail | Eval set |
| `T/evals/{set}/items` | List (records) | Items |
| `T/evals/{set}/items/new` | Create | Add eval item |
| `T/evals/{set}/run` | Workbench | Evaluate |
| `T/explore/embeddings` | Workbench | Embedding explorer |
| `T/explore/reranking` | Workbench | Reranking explorer |
| `T/explore/chunking` | Workbench | Chunking explorer |

### Instance data

| Route | Type | Page |
|---|---|---|
| `/sql` | Workbench | SQL |
| `/graphs` | List | Graphs |
| `/graphs/new` | Create | Create graph |
| `/graphs/{graph}` | Detail | Graph |
| `/graphs/{graph}/settings` | Settings | Graph settings |
| `/graph-query` | Workbench | Graph query |

### Models

| Route | Type | Page |
|---|---|---|
| `/models` | List | Models |
| `/models/{model}` | Detail | Model |
| `/runtime-profile` | Detail | Runtime profile |
| `/runtime-profile/settings` | Settings | Runtime profile settings |
| `/gateway` | Workbench | Inference gateway |
| `/playground/chunk` | Workbench | Chunk text |
| `/playground/extract` | Workbench | Extract |
| `/playground/rerank` | Workbench | Rerank |
| `/playground/knowledge-graph` | Workbench | Knowledge graph |
| `/playground/embed` | Workbench | Embed |
| `/playground/read` | Workbench | Read image |
| `/playground/transcribe` | Workbench | Transcribe |
| `/connections` | List | Connections |
| `/connections/{connection}` | Detail | Connection |

### Instance

| Route | Type | Page |
|---|---|---|
| `/cluster` | Detail | Cluster |
| `/cluster/nodes` | List (records) | Nodes |
| `/cluster/ranges` | List (records) | Ranges |
| `/users` | List | Users |
| `/users/new` | Create | Create user |
| `/users/{user}` | Detail | User |
| `/users/{user}/permissions` | List (records) | Permissions |
| `/users/{user}/permissions/new` | Create | Add permission |
| `/users/{user}/settings` | Settings | User settings |
| `/secrets` | List | Secrets |
| `/secrets/new` | Create | Add secret |
| `/secrets/{key}` | Detail | Secret |
| `/secrets/{key}/settings` | Settings | Secret settings |

### Pages by type

| Type | Pages |
|---|---|
| List | 13 |
| Detail | 12 |
| Create | 12 |
| Settings | 7 |
| Catalog | 0 |
| Entry | 1 |
| Workbench | 21 |

The 13 List pages include the 5 lists of records: Privacy findings, Items, Nodes, Ranges
and Permissions. The 21 Workbench pages include Ask, the one conversation.

### Redirects

Each old address answers with a redirect to its new route, and keeps the rest of its
query string (`index`, `model`, `connection`, `statement`).

| Old address | New route |
|---|---|
| `/create` | `/tables/new` |
| `/tables/{table}?section=overview` | `T` |
| `/tables/{table}?section=indexes` | `T/indexes` |
| `/tables/{table}?section=schema` | `T/settings` |
| `/tables/{table}?section=semantic` | `T/search` |
| `/tables/{table}?section=faceted` | `T/search/component` |
| `/tables/{table}?section=graph` | `T/graph-index` |
| `/tables/{table}?section=time-series` | `T/time-series` |
| `/tables/{table}?section=bulk` | `T/documents/upload` |
| `/tables/{table}?section=document-builder` | `T/documents/new` |
| `/tables/{table}?section=artifacts` | `T/artifacts` |
| `/tables/{table}?section=privacy` | `T/privacy` |
| `/tables/{table}?section=reprocess` | `T/reprocess/new` |
| `/data/playground/chat?table={table}` | `T/ask` |
| `/data/playground/rag?table={table}` | `T/ask/pipeline` |
| `/data/playground/evals?table={table}` | `T/evals` |
| `/data/playground/embed?table={table}` | `T/explore/embeddings` |
| `/data/playground/rerank?table={table}` | `T/explore/reranking` |
| `/data/playground/chunk?table={table}` | `T/explore/chunking` |
| `/retrieval?table={table}`, `/retrieval/search?table={table}` | `T/search` |
| `/retrieval/ask?table={table}` | `T/ask` |
| `/retrieval/evaluate?table={table}` | `T/evals` |
| `/retrieval/graph?table={table}` | `T/graph-index` |
| `/ingest?table={table}`, `/ingest/upload?table={table}` | `T/documents/upload` |
| `/ingest/manual?table={table}` | `T/documents/new` |
| `/ingest/artifacts?table={table}` | `T/artifacts` |
| `/ingest/reprocess?table={table}` | `T/reprocess/new` |
| `/inference/playground/rewrite` | `/models` |
| `/inference/models` | `/models` |
| `/inference/gateway` | `/gateway` |
| `/inference/playground/chunk` | `/playground/chunk` |
| `/inference/playground/extract` | `/playground/extract` |
| `/inference/playground/rerank` | `/playground/rerank` |
| `/inference/playground/kg` | `/playground/knowledge-graph` |
| `/inference/playground/embed` | `/playground/embed` |
| `/inference/playground/read` | `/playground/read` |
| `/inference/playground/transcribe` | `/playground/transcribe` |

An old address of a table page with no `table` in it redirects to Tables with
`?open={page}`, and Tables asks for a table and opens that page for it. An unknown
`/data/playground/*` address redirects to Tables. An unknown `section` redirects to the
table's Overview.

A table, index, secret key or user cannot be named "new" in any mix of capitals, and a
graph or eval set cannot either: addresses match without regard to case, so the page
for that name would be the Create page.

## 4. Table pages

The server asks for the Admin permission on a table to change it: to save its schema, to
drop it, and to create or drop its indexes. Creating a table needs Admin on all tables.
Adding documents and reprocessing artifacts need the Write permission on the table. A
table's privacy is read and changed with the Admin permission on the table. A control a
person may not use is shown disabled, with that reason. A person who may not
read a table sees one notice in place of each of its pages. Under a table the instance
does not have, every page says "Table not found", with the way back to Tables.

### Tables (`/`, List)

- **Columns:** Name (the description beneath), Status (Ready, Setup needed, Rebuilding,
  Empty), Documents, Indexes ("2 vector, 1 full-text"), Size. Name, Status, Documents and
  Size sort.
- **Status:** Rebuilding while a schema change is applied, with the schema versions
  beneath ("v1 to v2"). Empty with no documents. Setup needed with documents and no
  index. Ready otherwise.
- **Create:** "Create table".
- **Filter:** by name, shown when the list holds more than five tables.
- **Opened from an old address** that named a table page and no table (`?open={page}`):
  a status line above the list, "Choose a table to open its {page} page.", and each row
  opens that page of its table. Any other address drops it.
- **Empty:** "No tables yet. A table holds your documents and the indexes that search
  them."
- The list has no row actions. "Drop table" is on Table settings.

### Create table (`/tables/new`, Create)

Cancel returns to Tables. Success lands on the table's Overview.

1. **Start from.** "An empty table" or "A time-series table".
2. **Name.** Table name, of letters, numbers, dots, dashes and underscores.
3. **Time series** (time-series path only). Timestamp field, Dimension, Measurement, Raw
   retention. The generated schema and indexes are shown as a code block.
4. **Schema** (empty path). Document types, as a repeating group. Each holds its fields,
   as a repeating group (Field name, Type, Indexed as, Description, "Index this field"),
   and the fields searched together. Each document type has "Import from JSON", which
   replaces its fields with the fields of pasted documents. Default document type.
   "Detect from JSON" adds the fields found in pasted documents or a chosen file, and
   lists every field found: its document type, how many documents hold it, an example
   value, and whether it was added or the form had it. The step carries "Edit as JSON".
5. **Indexes** (empty path, optional). A repeating group of vector indexes: name, source,
   provider and model. Other kinds of index are created on Create index.
6. **Advanced.** Number of shards.

Button: "Create table". The table, its schema and its indexes are created by one request.

### Overview (`T`, Detail)

- **Header:** table name, with the copy control beside it; status. Primary action: "Upload
  documents". Action: "Settings". Menu: "Add document", "Create index", "Reprocess
  table". These pages change what the table holds, so they are actions of the table and
  not sidebar items, which are places to go. The palette lists them too.
- **Alert:** "Rebuilding from version {a} to {b}" while a migration runs.
- **Facts:** Description, Documents, Size, Shards, Schema (document types and version).
- **Related, Retrieval:** Search, Ask, Eval sets and Graph index, each a link with what it
  is for, a status (Ready, Setup needed) and what it still needs ("Needs documents",
  "Needs an index", "Needs a graph index").
- **Related, Indexes:** Name, Status, Type, Indexed. "All indexes".

### Table settings (`T/settings`, Settings)

- **Schema.** The same fields as the Schema step of Create table, and "Detect from data",
  which reads up to 50 of the table's documents, adds the fields they hold, and lists the
  fields found as "Detect from JSON" does. While it reads, the button shows that it is
  working. When the documents cannot be read, an alert says why, with "Retry". Save
  replaces the schema. The section carries "Edit as JSON". What a schema holds that the
  form has no field for is kept when the form is saved, and a schema the form cannot show
  opens as JSON. For a person who may not change the table, the section keeps its form,
  with the values shown and the controls disabled, and says who can change it beside
  "Save schema". When it is not known whether a save was applied, the section says so
  and holds "Save schema" until the person presses Retry, which reads the table again.
  A table that holds another schema than before shows it in the form; otherwise the
  form keeps the changes.
- **Danger.** "Drop table". The dialog names the table, states that its documents and
  indexes are deleted, and requires typing the table's name. When it is not known
  whether the drop was applied, the page says so in place of its sections, with no way
  to drop again, and Retry reads the table again: a table that is gone shows "Table not
  found".

### Upload documents (`T/documents/upload`, Create)

Cancel returns to Overview.

1. **File.** A newline-delimited JSON file of 32 MB at most, with that limit stated. A
   preview of the first three documents. A line that is not a JSON object is named by
   its number.
2. **Document key.** The field or template each key is made from
   (`{{category}}-{{slug}}`), starting from the key field of the table's default
   document type. The fields found in the file are offered as buttons that add them to
   the key, and the first document's key is shown.

Button: "Upload documents". The file is sent as a run of requests of 500 documents, so
the last section shows how far the upload has come. Success stays on the page with the
count inserted, a link to Search and "Upload another file". A failure says how many
documents were sent before it.

### Add document (`T/documents/new`, Create)

Cancel returns to Overview. Success stays on the page, cleared, with a toast.

1. **Document type.** One of the table's document types. The step is absent for a table
   with no document types.
2. **Document.** Key, then one field per schema property: text, a number, a checkbox, or
   JSON for an array or an object. A field left empty is left out of the document.

Button: "Add document". The form carries "Edit as JSON", and switching back with a field
the form does not have is refused. A table with no schema, and a document type that lists
no fields, show the JSON editor alone. A document of a type other than the table's
default names its type in `_type`.

### Artifacts (`T/artifacts`, Workbench)

Artifacts are reached through a document: the server lists them for one document key and
has no list of every artifact in a table. So the page asks for a key and reads the answer,
which is a workbench. Each artifact it finds has its own detail page.

- **Header:** "Artifacts". Other action: "Reprocess table".
- **Request:** Document key.
- **Run:** "Look up artifacts".
- **Address:** the key that was looked up (`key`) and the view (`view=raw`; the table
  needs none). An address that holds a key looks it up, since a look-up only reads the
  table.
- **Result:** facts Artifacts and Document. One row per artifact of that document: Name,
  Status (Ready, Merging, Failed, Unsupported), Units, Chunks, Generation. Each row opens
  the artifact, which holds its content type, route, ranges, merge, error log, manifest and
  "Reprocess artifact". "Copy artifacts" copies the list as JSON. Raw holds the request
  as one line, readable before a run, and the answer.
- **Before the first run:** "Enter a document key to see the artifacts built from that
  document."
- **Nothing returned:** the API answers a key it does not hold and a document with no
  artifacts alike, so the sentence names both.
- **Choices:** runs: on the button / steps: one run / layout: beside / first view: Table /
  views: Table, Raw / comparing: none / samples: none.

### Artifact (`T/documents/{key}/artifacts/{artifact}`, Detail)

- **Header:** artifact name; status; identity line: the document key, copyable. Action:
  "Reprocess artifact", with a confirmation that states the artifact is rebuilt.
- **Facts:** Content type, Route, Ranges, Merge.
- **Logs:** "Error log", what the server reported when the artifact could not be built,
  and "Manifest", the artifact as the API holds it. A person with the Admin permission on
  the table is given the manifest as the server keeps it, and anyone else its summary.
- The breadcrumb is Tables, the table, Artifacts, the document key, the artifact name.

### Reprocess table (`T/reprocess/new`, Create)

Cancel returns to Artifacts.

1. **Artifact.** Artifact name.
2. **Range.** From key, To key, Pass limit.
3. **Run as.** "A job", which runs until it is done, or "One bounded pass", which stops
   at the pass limit.

Button: "Start reprocessing". A job's artifact and ID join the address (`?artifact=` and
`?job=`), so leaving and returning resumes it. Progress and the result are the last
section: the status (Queued, Running, Complete, Failed, Canceled, or Partial for a pass
that stopped at its limit), Scanned, Reprocessed, Skipped, Failed, Pending shards, and the
documents that failed. While a job is open the section offers "Advance job" and "Cancel
job"; cancelling confirms. A pass that stopped at its limit says which key to continue
from. The way back reads "Back to artifacts", since the page also cancels a job.

### Indexes (`T/indexes`, List)

- **Columns:** Name, Status (Ready, Building, Partial, Failed), Type (Vector, Full-text,
  Graph, Algebraic, Relational), Provider, Model, Indexed, Size. Name, Status, Type,
  Provider, Indexed and Size sort.
- **Create:** "Create index".
- **Filters:** by name, shown when the list is long enough to need it; by type, shown
  when the table has more than one type of index. Both are kept in the address.
- **Empty:** "No indexes yet. An index makes this table searchable."

### Create index (`T/indexes/new`, Create)

Cancel returns to Indexes. Success lands on the index.

1. **Type.** Vector, Full-text or Graph.
2. **Name.** Index name, of letters, numbers, dashes and underscores.
3. **Source** (vector, full-text). Vector: Field, Template or Artifacts. Full-text:
   Document field, Whole document or Artifact streams.
4. **Model** (vector). Provider and model, from the instance's connections. Dimension.
   Chunking: on or off, model, target and overlap.
5. **Graph** (graph). Graph source, Edge type, Topology; for artifacts: JSON path, Node
   model, Edge metadata.

Button: "Create index". The form carries "Edit as JSON", on its first step. The JSON holds
the index as the API takes it, so it can make an index the form has no fields for, such
as a relational index; the JSON step says what a relational index holds. Switching back
to the form is refused once the JSON was changed.
Artifacts are offered as a source unless the server says it does not build indexes from
them.

### Index (`T/indexes/{index}`, Detail)

- **Header:** index name, with the copy control beside it; status; identity line: type.
- **Facts:** Type, Provider, Model, Dimension, Indexed, Size, Version, and the readiness
  state as the server reports it, when it reports one.
- **Logs:** "Error log", what the server reported when the index failed, and
  "Configuration", the index as the API holds it.
- An index has nothing to change, so it has no Settings page.
- **Danger:** "Drop index". The dialog names the index, states that search using it
  stops, and requires typing the index's name. The table's built-in full-text index
  cannot be dropped, and its page has no danger section. When it is not known whether
  the drop was applied, the page says so in place of the index, with no way to drop
  again, and Retry reads the index again: an index that is gone shows "Index not found".

### Privacy (`T/privacy`, Detail)

- **Header:** "Privacy"; status (Off, On, Scanning). Primary action: "Scan table",
  disabled with its reason on a table with no policy. Other action: "Settings".
- **Alert:** "Privacy is off" on a table with no policy, and a notice when the policy's
  producer sends text to a provider outside the server.
- **Facts:** Mode, Sensitivity, Replacement, Fields covered, Documents (inspected,
  pending, failed), Protected search and AI (for a policy that redacts), Last scan,
  Findings (documents with findings, and the count of each category), Policy version.
- **Related, Findings:** Document, Field, Category, Confidence. "All findings".
- **Logs:** "Scan failures", what the last scan could not inspect.
- The page reads its status again every few seconds while a scan runs.

### Privacy findings (`T/privacy/findings`, List of records)

- **Columns:** Document, Field, Category, Span, Confidence.
- **Filters:** Document, Field, Category. The server matches each one whole, and the
  filters are kept in the address.
- Fifty findings to a page. The server pages by cursor and gives no count, so the page
  control offers the next and the previous page.

### Privacy settings (`T/privacy/settings`, Settings)

- **Policy.** Fields, Category groups, Mode, Sensitivity, Replacement, Custom categories
  (JSON), Producer (JSON). "Redact before storage" is shown and cannot be chosen, since
  the server does not offer it. The section carries one preview, "Scan sample", after its
  fields and before Save. It takes a few document keys, is run by its own button, and
  shows each sampled field as stored, with what was found marked and its category written
  after it, and with the findings replaced. "Raise {category} threshold" in the preview adds that category to the custom
  categories with a higher threshold.
- A policy that redacts is saved only after a sample of it was scanned and a checkbox
  that states what redaction can do to search and AI is checked.
- A policy that was changed elsewhere while it was being edited is not overwritten:
  Save is held with the reason, and "Reload policy" takes up the saved policy.
- Saving starts a scan of the table, which the section states before the button.

### Search (`T/search`, Workbench)

- **Request:** "Describe a search" with the model that writes filters (one line naming the
  model, with "Change model", which opens the choice of a model in place), Vector indexes,
  Full-text index, Query, Fields to return, Filters, Limit, Offset, Order, Aggregations,
  and "Include a trace of how the search was run". The request carries "Edit as JSON",
  and the header "Reset request", which empties the form and the address.
- **Fields of the schema** are offered as buttons under Fields to return, and under the
  field of a condition, a sort field and an aggregation while it is empty. Each shows the
  field's type on hover.
- **Indexes:** a query with a vector index is a semantic search, and a query with none is
  a full-text search, which reads the index of the table's schema or a named full-text
  index. A table with no vector index says so, and its query is a full-text search. A
  semantic search has no offset.
- **Filters:** the conditions a document must match, should match and must not match,
  each a repeating group. A condition tests one field (Match, Match phrase, Term, Prefix,
  Wildcard, Regular expression, Fuzzy term, Number range), is a query string, matches
  every document or none, or holds conditions of its own (Group, All of, Any of). A
  condition the form has no fields for is kept as JSON.
- **Order** and **Aggregations** are repeating groups. An aggregation has a name, a kind
  (Terms, Number ranges, Date ranges, Histogram, Date histogram, or a measure) and a
  field, and a range aggregation holds its ranges as a repeating group.
- **"Describe a search"** has a model write the filters from a description, with "Write
  filters". What the model wrote is shown beside the filters the search has now (side by
  side, and one above the other at phone width), with its explanation, its confidence and
  its warnings. "Use filters and run" puts it in the form and runs the search, and "Use
  filters" puts it in the form alone. A model that could not write filters shows the
  page's sentence, what the server said as data, and a retry.
- **"Edit as JSON"** shows the request as the API takes it. Switching back is refused
  when the form would not send the same request.
- **Run:** "Run search". With no query and no filters it returns the table's documents.
  The line beside the button says what running does with the request as it is: "This
  runs a semantic search on the documents the filters match."
- **Address:** the request that was run: `q`, `index`, `text-index`, `fields`, `filter`,
  `limit`, `offset`, `order`, `aggregations` and `trace`, or `mode=json` for one written
  as JSON, whose JSON is never held; and the view (`view`). An address that holds a
  request of the form runs it, since such a request only reads the table and its indexes,
  and a semantic search embeds its query with the index's own embedder. An address with
  `mode=json` opens the JSON editor and runs nothing until "Run search". The history
  returning to a request written as JSON that was run in this visit runs it again when it
  only reads the table. A request with any other part, such as a generator, a reranker,
  an evaluation, or a model or connection of its own, is filled in and waits for "Run
  search". An older address that holds `request` opens without it.
- **Result:** the facts of the run (Documents, as "10 of 41", the model that embedded the
  query of a semantic search, and the time), then the aggregations, the documents and
  the trace, one under another. Views: List, Table, Raw (the request as it is sent and
  the response). A bucket aggregation is a chart with its values as a table, and
  measures are a table. Under the bar, "Visible fields" and "Sort results by" (Relevance
  until chosen, or As returned for a request with an order) are kept from one run to the
  next. The actions are "Copy results", "Export results as CSV" and "Export results as
  JSON", and the List view holds "Open all results". The trace section says so when a
  trace was asked for and the server returned none.
- **Values:** a short list is shown as badges and a long one opens as a list, a small
  object is shown inline and a large one opens as highlighted JSON, and a link to an
  image is a thumbnail, also in a table cell.
- A table that keeps large source fields for its artifacts returns named fields alone:
  the form says which, and a request written as JSON must name its fields.
- A refused search shows one sentence chosen by its status, and the server's own message
  as data under the alert. The result of the run before stays under it.
- **Choices:** runs: on the button / steps: one run, and "Use filters and run" accepts the
  model's filters and runs / layout: beside / first view: List (text) / views: List,
  Table, Raw / comparing: none / samples: none.

### Search component (`T/search/component`, Workbench)

- **Request:** Search mode (text or semantic); Search fields, or Vector indexes and
  Result limit; Autosuggest (source, fields, most suggestions, fewest characters); Result
  display (pages, result fields, title field, thumbnails); Facets, a repeating group of
  title and field.
- **Fields of the schema** are offered as buttons under each list of fields and under an
  empty facet field, each with its type on hover.
- **Run:** none. The component is built again after a short pause in typing, when the
  form names a field to search or a vector index. Until it does, the line in place of the run says
  what is needed, and the component built last stays. What was typed into the working
  component's query box is kept when it is built again. The header holds "Reset
  component".
- **Address:** the component built last (`component`) and the view (`view`). An address
  that holds a component builds it, since the working component only searches the table.
- **Result:** the facts of the component (Search, its fields or vector indexes, Facets).
  Views: Preview (the working component, which searches the table as a person types),
  Code (the React code), Raw (the component as it is built). "Copy code" is the action.
- **Choices:** runs: as the person types, after a short pause / steps: one run / layout:
  beside / first view: Preview (the working component) / views: Preview, Code, Raw /
  comparing: none / samples: none.

### Ask (`T/ask`, Workbench, conversation)

- **Request:** the question, then the settings a person tunes as they ask: Index,
  Generator, Result limit, Pipeline steps (classification and its reasoning, follow-up
  questions and how many, confidence) and Agentic mode (most tool rounds and the tools).
  Options holds what is set once: System prompt, Agent knowledge, Generation context.
- **Index:** a vector index of the table, which the question is searched in by meaning,
  or none, and then the model plans full-text searches. A table with no vector index has
  the second choice alone.
- **Generator:** the default generator of Preferences, or one chosen on the page. While
  neither names a generator, a sentence with "Open Preferences" stands above the request,
  which stays usable, and the run button is held.
- **Run:** "Ask question", or Enter in the question (Shift+Enter starts a new line). The
  answer is shown as it arrives.
- **Address:** the index (`index`, or `retrieval=planned` for none) and a generator chosen
  on the page (`provider`, `model`). A question is never run from the address.
- **Result:** the template draws each turn: the question, then the answer with the model
  that answered and how long it took, the classification, the confidence as two bars with
  their numbers, the steps the model took, its sources (each by its title, a link to the
  document's own address when it has one, its key and its score) and its follow-up
  questions. A follow-up question, and an answer to a question the model asks back, is
  asked when it is chosen. "Clear conversation" empties it. A canceled turn keeps what
  arrived. Choosing another index or generator keeps the conversation: a question that is
  running goes on, and the next is asked with the options on the page. Each answer names the
  model that gave it.
- **Result bar:** the questions asked, the model and the time of the last answer, "Copy
  conversation", and Raw: the request the form holds before it is sent, then the request
  that was sent and the events of its response.
- **Header:** "Reset request" empties the question and puts the options back. "Open
  answer pipeline" opens Answer pipeline with the same index and generator.
- A refused or failed question shows one sentence chosen by its status, with what the
  server said as data under it, and the question stays in the form.
- **Choices:** runs: on the button, and Enter / steps: one run, and a follow-up question
  or an answer to the model's question is asked when it is chosen / layout: conversation /
  first view: Result (the turns, as text) / views: Result, Raw / comparing: none / samples:
  none.

### Answer pipeline (`T/ask/pipeline`, Workbench)

- **Request:** one question, with the same settings beside it and the same Options as
  Ask, and the same sentence with "Open Preferences" while no generator is set.
- **Run:** "Run pipeline".
- **Address:** the index and the generator, as Ask keeps them, and the view (`view`).
- **Result:** the trace of every step that answered the question, shown as it arrives.
  Views: Answer (read from top to bottom: the classification with its strategy, mode,
  semantic query and reasoning, the answer, the confidence as two bars with their
  numbers, the agent's steps, the follow-up questions, and the retrieved documents, each
  by its title, a link to its own address when it has one, its key and its score, with
  all of them as JSON), Steps (a table of each step with its status, its time and what
  it produced, then what each step produced in full, and the agent's steps; at phone width
  the table holds the step and its status, and each step's section holds its time and what
  it produced), Diagram
  (the steps in order, each opening what it produced), and Raw (the request the form
  holds, and with the trace it was sent for, the events of the response). A follow-up
  question is put in the request when it is chosen.
- **Result bar:** the documents read, the model, the time, the status of the trace
  (Running, Done, Stopped, Failed) and the confidence in the answer as a status (High
  above 70%, Medium above 40%, Low), then "Copy answer".
- The trace stays when an option changes, and the next run uses the options on the
  page. The steps a trace lists are those of the options it was run with. "Reset
  request" stops a running request, takes the trace away and empties the form.
- **Header:** "Open Ask" opens Ask with the same index and generator.
- A refused or failed run shows one sentence chosen by its status, with what the server
  said as data under it.
- **Choices:** runs: on the button / steps: one run / layout: beside / first view: Answer
  (text) / views: Answer, Steps, Diagram, Raw / comparing: none / samples: none.

### Time series (`T/time-series`, Workbench)

- **Request:** Timestamp field, Measurement, Group by, Interval, Start, End, Dimension
  filters (a repeating group of a field and a value), "Show a missing measurement as zero"
  and "Refresh every 10 seconds". Options: Alignment origin.
- **Interval:** a length such as `30s`, `5m` or `1h`, or a calendar unit (minute, hour,
  day, week, month, quarter, year), which follows UTC. The alignment origin applies to a
  length alone.
- **Run:** "Run query". It is held until the form holds a whole request, and says what
  is missing. While "Refresh every 10 seconds" is on, the page runs what the form holds
  after a pause in typing, and the request of the address again every 10 seconds, and a
  status line says so in place of the button.
- **Address:** the request that was run: `timestamp`, `measurement`, `group`,
  `interval`, `origin`, `start`, `end`, `filter` (one for each dimension filter) and
  `fill`; and the view (`view`). An address that holds a request runs it, since the query
  only reads the table.
- **Result:** facts: Series, Time, Buckets, and while the refresh is on, Updated. Up to 20
  series, one chart per series with its unit, each with its values as a table (UTC
  bucket, Count, Average, Min, Max) that is drawn while it is open, a hundred buckets at a
  time. A series with a missing measurement breaks its line there. "Copy series" copies
  the series as JSON. Raw holds the request as JSON and as SQL, with a line saying how
  the two differ, and the answer with its query profile.
- A refresh runs the request of the address again and keeps the result in place.
- **Choices:** runs: on the button, and while "Refresh every 10 seconds" is on, as the
  person types, after a short pause, and again every 10 seconds / steps: one run /
  layout: beside / first view: Charts (one drawn chart for each series, with its values
  as a table) / views: Charts, Raw / comparing: none / samples: none.

### Graph index (`T/graph-index`, Workbench)

- **Header:** "Load sample" offers the first five documents of the table, each named by
  its title (or its key) with the key it starts from; loading one puts its key in Start
  key and does not run. "Refresh counts" reads the table's indexes again, with the edge
  counts. "View index" opens the chosen index, which shows its configuration.
- **Request:** Graph index, Mode (Neighbors, Traverse, Path), Start key, Target key
  (Path), Depth (Traverse and Path), Limit (Neighbors and Traverse), Best path (Path),
  Minimum weight, Edge types, and "Return the path to every document" (Neighbors and
  Traverse). Nothing is behind Options.
- **Graph index** says how many edges the index holds, and that a result can be
  incomplete while the index is rebuilt. Each edge type is named with its count.
- **Run:** "Run query".
- **Address:** the request that was run: `index`, `mode`, `start`, `target`, `depth`,
  `limit`, `objective`, `weight`, `type` (one for each edge type) and `paths`; and the
  view (`view`: `table` or `raw`; the graph needs none). An address that holds a request
  runs it, since the query only reads the table's graph index.
- **Result:** facts Nodes, the time, Edges and, for a path, Paths. Views: Graph (the drawn
  graph; under it what is known about the chosen document, its key, depth, path and
  document as JSON, or a sentence asking to choose one; and the first 40 edges with their
  ends, type and weight), Table (the nodes with their key, name, table, depth and path,
  and the first 200 edges), Raw (the query request as sent, readable before a run, and
  the whole answer). "Copy result" copies the result as JSON. The drawing keeps its pan
  and zoom when the query runs again, a document is chosen or the counts are refreshed.
- A table with no graph index shows one sentence and "Create index" in place of the
  request.
- **Choices:** runs: on the button / steps: one run / layout: beside / first view: Graph
  (the drawn graph with its inspector and edges) / views: Graph, Table, Raw / comparing:
  none / samples: the first five documents of the table, each named by its title or its key.

### Eval sets (`T/evals`, List)

Eval sets are kept in this browser for the person using it, and belong to no table, so
the same sets are listed under every table. The page says so in its description. When
Antfarm does not know who is signed in, the sets last as long as the page (section 7). An evaluation runs against the
table the page is under.

- **Columns:** Name, Items, Created. All three sort.
- **Create:** "Create eval set". Menu: "Import eval set", and "Add sample eval set",
  which adds a set of three questions and opens it.
- **Filter:** by name, shown when the list is long enough to need it.
- **Empty:** "No eval sets yet. An eval set is a list of questions with the answers you
  expect."

### Eval set (`T/evals/{set}`, Detail; Create, Import, Items, Add item)

The set's name is its address. A name this browser has no set with shows "Eval set not
found", with the way back to Eval sets.

- **Header:** name. Primary action: "Run evaluation", which opens Evaluate, disabled with
  its reason on a set with no items. Other action: "Export eval set", which saves the set
  as a JSON file that Import eval set reads.
- **Facts:** Items, Created, Kept in.
- **Related, Items:** Question, Expected answer. Row action: "Remove item", with a
  confirmation because the item cannot be brought back. "Add item" opens Add eval item.
  When empty the section says so in one sentence. When a set has more than ten items,
  "All items" opens Items.
- **Danger:** "Delete eval set", with a confirmation.
- **Create eval set** (`T/evals/new`): Eval set name. A name in use, and the names "new"
  and "import", are refused with the reason. Success lands on the set.
- **Import eval set** (`T/evals/import`): 1. File: a JSON file, either a set exported from
  Antfarm or a promptfoo test file (a list of entries with `vars.question` and
  `vars.reference_answer`). The step says which it found and how many items, and previews
  the first five. Entries with no question or no expected answer are left out, and the
  step says how many. 2. Name: the name the file gives, or the file's own name.
- **Items** (`T/evals/{set}/items`, List of records): the same columns and row action,
  whole. Create: "Add item".
- **Add eval item** (`T/evals/{set}/items/new`): Question; Expected answer. Cancel and
  success both return to the set: an item has no page of its own.

### Evaluate (`T/evals/{set}/run`, Workbench)

- **Request:** Eval set (a select of this browser's sets, each with its number of items;
  choosing one opens its Evaluate page with the same index and models), Index (a vector
  index of the table, or none, and then the model plans full-text searches), Answer
  model, Judge model. After the fields, the set's items: each question with its expected
  answer, the first ten and how many more, under "Items" with "Edit items", which opens
  the set's items.
- **Answer model:** the default generator of Preferences, or one chosen on the page. With
  neither, the request names no generator and the server's own default answers.
- **Judge model:** the default judge, or one chosen on the page.
- **Run:** "Run evaluation", held on a set with no items. While it runs it becomes
  "Cancel request". A canceled evaluation keeps the rows that finished.
- **Address:** the index (`index`, or `retrieval=planned` for none), a model chosen on
  the page (`provider` and `model`, `judge-provider` and `judge-model`) and the view
  (`view`). An evaluation is never run from the address.
- **Result:** the questions are asked one after another, and each row is shown as its
  item finishes. Views: Results (the average score, then one line per item with its
  status, question, score and time, which opens to the question, the expected answer,
  the answer, the judge's reasoning, and for an error its sentence and what the server
  said as data), Table (the summary as one row: Total, Passed, Failed, Errors, Average
  score, Duration; then one row per item: Question, Score, Result, Duration), and Raw
  (the request of each item the form holds, and with the result they were sent for,
  what came back for each).
- **Result bar:** the questions asked of the total, the answer model the result was run
  with, the time, and Passed, Failed and Errors as statuses with their counts, then
  "Copy results" (the evaluation as JSON).
- **Header:** "Load sample" opens the sample eval set, and adds it to this browser when
  it is not there. "Reset request" takes the result away and puts the index and the
  models back.
- A question the server refuses is a row with the result "Error", one sentence, and
  what the server said. A failure every question would meet (no answer from the server,
  a session that ended) stops the evaluation and is shown in place of the result, with
  what the server said as data.
- The result stays when the index or a model changes, and the next run uses the options
  on the page. A result is kept only while the page is open.
- **Choices:** runs: on the button / steps: one run / layout: beside, with the set's items
  after the request and "Edit items" / first view: Results (text) / views: Results,
  Table, Raw / comparing: none / samples: Sample eval set.

### Embedding explorer (`T/explore/embeddings`, Workbench)

- **Request:** Index (a vector index of the table), Query, Limit.
- **Run:** "Run search".
- **Address:** the request that was run: `q`, `index` and `limit`; and the view (`view`).
  An address that holds a request fills the form in, and runs nothing until "Run search".
- **Result bar:** Documents, Model (the index's embedding model), Time, Index; "Copy
  documents" copies each document with its score as JSON.
- **Result:** the documents nearest the query. Views: Table (Rank, Document, Score), Raw.
  A document shows its key, the text that names it and two more of its text fields. A
  score is a bar that shows it as a share of the highest, with the number beside it.
- **Controls:** "Show raw scores", under the result bar, shows each document's scores as
  the server gave them (the score, the vector distance, and what each index scored it
  where the server says), without a run.
- **Header:** "Reset request" empties the form and the address.
- A table with no vector index shows one sentence and "Create index" in place of the
  request.
- **Choices:** runs: on the button / steps: one run / layout: beside / first view: Table
  (with score bars) / views: Table, Raw / comparing: none / samples: none.

### Reranking explorer (`T/explore/reranking`, Workbench)

- **Request:** Index (a vector index, or "Full-text search"), Query, Limit, Reranking
  model, Field to rerank on.
- **Reranking model:** a select of the models the inference connection in use lists. The
  form starts with the first one. A connection that lists none says so, and the field
  takes a name.
- **Field to rerank on:** the field whose text the model reads. Left empty, the model
  reads the text fields a document holds.
- **Run:** "Search documents" shows the documents in the order the search gave. "Rerank
  results" then has the model score each of them. When the search fields change after
  the search ran, "Rerank results" asks for the search again. A failed reranking retries
  the reranking.
- **Address:** the request that was run: `q`, `index`, `model`, `field` and `limit`;
  `step=rerank` once the documents were reranked; and the view (`view`). An address
  that holds a request fills the form in, and runs neither step until the person runs it.
- **Result bar:** Documents, Model and Time (the reranking's), Search time, Index; "Copy
  documents" copies each document with both positions and both scores as JSON.
- **Result:** Orders: the search order, and beside it the reranked order, one row per
  document with a score bar and how far the model moved it, as text with a glyph that
  points its way ("▲ Up 2", "▼ Down 1", "Same").
  Table: Reranked position, Search position, Change, Rerank score, Search score,
  Document. Raw: the request and the response of both steps.
- **Header:** "Reset request".
- **Choices:** runs: on the button / steps: two steps, "Search documents", then "Rerank
  results" / layout: beside / first view: Orders (the search order beside the reranked
  order, with score bars) / views: Orders, Table, Raw / comparing: before and after
  inside one result: the search order beside the reranked order, with how far each
  document moved / samples: none.

### Chunking explorer (`T/explore/chunking`, Workbench)

- **Request:** Text to chunk: "Documents of this table" or "Typed or pasted text".
  Documents: Query, and once documents are found, "Documents to chunk" (each found
  document with a checkbox, its size, and "Edit text", which puts its text in the form as
  typed text). Options: Index (how the query finds its documents), Documents to find (five
  at most), Document key (finds that one document in place of the ones the query finds).
  Typed text: Text, with its characters and an estimate of its tokens under it. Both:
  Chunking model ("Fixed token size" or a model of the inference connection in use),
  Target tokens, Overlap tokens and Separator (fixed token size) or Threshold (a model),
  Most chunks.
- **Run:** documents: "Find documents" shows the documents found, and picks every one;
  "Chunk documents" then chunks the ones picked. When the search fields change after the
  documents were found, "Chunk documents" asks to find them again. A failed chunking
  retries the chunking. Typed text: "Chunk text". The text of a document is its text
  fields, or the whole document as JSON. Each text is chunked by one request.
- **Address:** the request that was run: `q`, `index` and `documents`, or `key`, or
  `source=text`; `model`, `target`, `overlap`, `separator`, `threshold` and `chunks`;
  `step=chunk` and a `pick` for each document once documents were chunked; and the view
  (`view`). An address that holds a request of documents fills the form in, and runs
  neither step until the person runs it. Typed text is never held: it stays in the form
  and its draft, and an address with `source=text` loads the settings and runs the text
  when asked. An older address that holds `text` opens without it.
- **Result bar:** Chunks, Model, Time, and Documents or the size of the text; "Copy
  chunks" copies the chunks of each text as JSON.
- **Result:** after "Find documents", the documents found, each with its size. After a
  chunking, the chunks of each text. Views: Text (the text with each chunk marked and
  numbered, and under it the chunks, each numbered in the tint of its band, with its
  tokens, characters and text), Table (Chunk, Tokens, Characters, Text), Configuration
  (the chunker configuration the chunks were cut with, as a code block, with copy), Raw
  (the request and the response of both steps).
- **Header:** "Reset request". "Copy chunker configuration" copies the configuration the
  form holds now, before any run.
- **Choices:** runs: on the button / steps: two steps, "Find documents", then "Chunk
  documents", which chunks the documents chosen from the ones found; typed text is one
  step, "Chunk text" / layout: beside / first view: Text (the text with each chunk
  marked, and the chunks in matching tints) / views: Text, Table, Configuration, Raw /
  comparing: none / samples: none.

A table's explorers try a model on that table's documents. The Chunking explorer also
takes typed text, to set up the chunker of an index. The pages of the model playground try
a model on input a person enters and read no table. Both run models at the inference
address in use, which Preferences sets. When the server does not run models for
the console, a run says so in its error.

## 5. Instance pages

### SQL (`/sql`, Workbench)

- **Header:** "SQL". With no transaction open: "Begin transaction". With one open:
  "Commit session" and "Roll back session", as plain buttons, so ending the transaction
  never needs a menu. Each sends its own statement, with no parameters, in the database
  and namespace of the form.
- **Request:** Database, Namespace, Statement (a tall editor), Positional parameters (a
  JSON array; a large whole number is written as quoted text so it keeps every digit).
  The run is held until the parameters are such an array.
- **Run:** "Run statement". A statement is sent once and never again by itself. A result
  holds 128 rows at most.
- **Address:** the statement that was run (`statement`), a database and a namespace that
  are not the defaults (`database`, `namespace`), and the view (`view`). A statement is
  never run from the address. Parameters and the statements of the header's actions are
  not kept in it.
- **Result:** the result bar's facts: Rows, Time, Command, Affected, and Transaction as a
  status (Open, Failed, None). "Copy rows" copies the rows as tab-separated text. Then
  what a change became, the transaction receipt and the schema change receipt, when the
  result carries them. Views: Table (a column is named with its type, and the names stay
  on a result with no rows; SQL NULL reads "NULL"), Graph (the nodes, relationships and
  paths the cells hold, offered only when there are some), Raw (the request the form
  sends, and the response as it arrived).
- An open session is an alert above the request that says to commit or roll back before
  leaving. While it is open, Database and Namespace cannot be changed.
- A refused statement shows an alert with one sentence, and the server's diagnostic
  (SQLSTATE code, message, position, transaction receipt) as data under it.
- When it is not known whether a statement was applied (it was canceled, no answer
  arrived, or the server says so), the alert has no retry, and new statements are held
  with the reason at the run button and an alert above the request. "Allow new
  statements" in the header lets them run again, once the person has checked.
- Another connection, or another signed-in person, starts with no session and no result.
- **Choices:** runs: on the button / steps: one run / layout: stacked / first view: Table
  / views: Table, Graph, Raw / comparing: none / samples: none.

### Graphs (`/graphs`, List; Create, Detail, Settings)

- **List columns:** Name, Node labels, Relationship types, Revision. Filter: name.
  Create: "Create graph". Empty: "No graphs yet. A graph names how documents in your
  tables relate, so you can query them with Cypher."
- **Create graph:** 1. Name. 2. Definition, with "Edit as JSON": Node labels, a repeating
  group (label, document table, and optionally database, namespace and a filter), and
  Relationship types, a repeating group (type, source label, target label, source graph
  index, stored edge type). A name the instance already has is refused at the field.
- **Graph (Detail):** header: name; identity line: revision. Primary action: "Query
  graph", which opens Graph query with this graph. Other actions: "Check graph" and
  "Settings". "Check graph" asks the server whether the graph can be queried now, and the
  page then carries Ready or Unavailable with one sentence. Facts: Revision, Cypher
  pattern. Related: Node labels (Label, Table, Filter), Relationship types (Type, From,
  To, Graph index, Stored edge type). The definition as a code block.
- **Graph settings:** Definition (node labels and relationship types, as repeating
  groups, with "Edit as JSON") with its revision, saved with "Save definition". A save is
  sent with the revision the form was read at. When the graph was changed elsewhere, the
  save is refused, the form is kept, and "Reload definition" reads the saved one. Danger:
  "Drop graph", with a confirmation that names the graph and states that queries against
  it stop. Dropping a graph deletes no documents.

### Graph query (`/graph-query`, Workbench)

- **Header:** "Graph query". "Load sample" offers statements made from the chosen graph:
  the nodes of its first label, and each relationship type with the nodes at both ends.
  A sample fills the statement in and does not run it. "Inspect transaction", a plain
  button, when this browser holds the record of a write. Menu: "Query with SQL", which
  opens SQL with a statement over this graph, and "Open graph index", which opens the
  Graph index of the first relationship type's table.
- **Request:** Graph, Statement (a tall editor), "Insert syntax" (the graph's labels,
  relationship types and properties, and Cypher clauses, added to the statement). Then
  the graph's definition: its labels with their tables, and its relationship types with
  their ends and graph index, with "Change definition", which opens the graph's
  settings. Options: Parameters, and whether they are written as typed values. The
  language is Cypher. The graph, the statement and the view are kept in the address. A
  statement is never run from the address.
- **Run:** "Run query", and Cmd or Ctrl+Enter. Beside it, "Explain statement", which
  opens the Plan view, and "Profile statement". A plan changes nothing, so "Explain
  statement" stays available while a write is unresolved.
- **Result:** the result bar's facts: Rows, Time, Edges explored, Changes, and Search
  seeds when the statement searched. "Copy rows" copies the rows as tab-separated text.
  Views: Table, Graph, Plan, Raw (the request the form sends, and the response as it
  arrived). A node, relationship or path in a cell opens under the result with its
  properties, and a node carries "Expand neighbors", which adds what it is related to in
  place: the result stays, and the drawing keeps its zoom and where it was moved to.
  "Expand neighbors" is held when the drawing is full. The Graph view draws at most 200
  nodes and 400 relationships and says so when the result holds more.
- A refused statement shows the server's diagnostic as data under the alert, with the
  line and column, and selects what it points at in the statement.
- The page asks the server whether a statement writes before running it. A write is
  recorded in this browser before it is sent. When its outcome is not known, the alert
  has no retry, and other statements are held with the reason at the run button until
  "Inspect transaction" has read what became of it.
- With no graphs, the page shows one sentence and "Create graph" in place of the request.
- **Choices:** runs: on the button / steps: one run, with "Explain statement" and "Profile
  statement" beside the run button / layout: stacked / first view: Table / views: Table,
  Graph, Plan, Raw / comparing: none / samples: from the chosen graph's definition.

### Models (`/models`, List)

- **Columns:** Name (the name the connection knows the model by beneath, when the model
  is shown under another), Status (Ready, Configured, Not downloaded), Type, Connection.
  All four sort.
- **Filters:** Name (which also matches the connection's name for the model), Type,
  Connection, Provider (the owner of a Hugging Face model, or else the connection's
  provider). They are kept in the address, and each type says how many models it
  holds. With one type chosen, the description says
  what a model of that type does.
- **Empty:** "No models yet. Models come from this instance's connections and from
  `antfly inference pull`."
- The header has no create button: a model is added from the command line.

### Model (`/models/{model}`, Detail)

The address names a model by its type, its connection and its name.

- **Header:** name; status; identity line: source, copyable. Primary action: "Load
  model", for a model of this server's inference server that has no instance. Menu: "Open in
  {page}" for each page that runs the model, with the model and its connection chosen
  (the playground page for its type; Knowledge graph too for an extractor that finds
  relations; the Inference gateway for a model of the gateway), "View on Hugging Face", a
  link that opens in a new tab. Where "Load model" is absent the header says why in
  one sentence: a provider loads its own models, the built-in chunking mode loads none,
  and a server without instance controls loads a model when a request first uses it.
- **Facts:** Type, Connection (a link to the connection), Capabilities, Inputs, Hardware
  targets, Architecture, and for a model Hugging Face lists, its downloads and likes
  there. A fact the connection does not report is left out.
- **Related, Instances:** ID, Status (Loading, In use, Loaded), Task, Backend, Weights.
  Row action: "Unload instance", with a confirmation, disabled with its reason when the
  instance is loading, in use or started with the server. The instances are read again
  every 5 seconds.
- **Related, Variants:** Variant, Quantization, What it is, Recommended, and the command
  that downloads that variant, with copy.
- **Download command:** the command that downloads the model, in its recommended variant
  when it has variants, as a code block with copy. It is shown for a model `antfly
  inference pull` can download.

### Runtime profile (`/runtime-profile`, Detail; Settings)

The runtime profile is kept in this browser, per connection. The connection is in the
address (`connection`), and the first connection that lists models is shown without it.

- **Header:** "Runtime profile". Action: "Settings".
- **Alert:** "Nothing recorded yet", until a device or a measurement is saved.
- **Facts:** Connection, Device, Chip, Cores, Memory, Memory bandwidth.
- **Charts:** one chart comparing the measured models, each measurement as a percentage
  of its scale, with its values as a table.
- **Related, Measurements:** the values as they were entered: Model, Quantization,
  Evaluation score, Decode, Prefill, Peak memory, Tested context, Source.
- **Related, Other connections:** the other connections that list models. Each opens its
  own profile.
- **Settings** (`/runtime-profile/settings`): Device (name, chip, cores, memory,
  bandwidth), saved with "Save device", which removes the measurements when the device
  changed, and says so before the button; Measurements, a repeating group per model
  (model, quantization, score, speeds, peak memory, context, source), saved with "Save
  measurements". Danger: "Clear measurements", with a confirmation.

### Inference gateway (`/gateway`, Workbench)

- **Request:** Model (any public ID, with the server's models offered as it is typed and
  a line on the chosen one's availability), Operation (chosen from the model's task until
  the person chooses one), the JSON request (the operation's sample until it is edited).
  `?model=` opens a model, as the Models page's "Open in Inference gateway" does. The
  address keeps the operation (`op`), the model and the sample the request came from
  (`sample`), and opening it fills the form without sending the request. The JSON request
  is never held: an edited request stays in the form and its draft, and an older address
  that holds `body` opens without it. A request can hold a provider's API key, so its
  draft is kept in memory while the page is open: it stays when the person moves between
  operations and views or leaves the page and comes back, is gone when the page is loaded
  again, and is never read from or written to the browser's storage.
- **Run:** "Run request".
- **Result:** the response as a code block, shown as it arrives, or an audio player.
  Facts: model, time, request ID, size. At most 2 MiB of text and 64 MiB of audio.
- When public inference is off, the page shows one sentence in place of the request, with
  the models installed on the server in a table.
- **Choices:** runs: on the button / steps: one run / layout: stacked / first view:
  Response (text, or an audio player) / views: Response, Raw / comparing: none / samples:
  one for each operation, named by the operation, and for a deciding model "decisions
  with an image" (when it reads images) and "decisions in a batch".

### Model playground (`/playground/{page}`, Workbench)

Seven pages, each its own sidebar item. A playground page tries a model on text, documents,
images or audio a person enters, and reads no table. A table's explorers try a model on
that table's documents. The model, the connection, the settings and a query are kept in
the address; a text, a document, a prompt, an image and audio never are. They stay in the
form and its draft, so an address opened again loads the settings and runs the request
when asked. The draft is filled back in only for the connection it was entered for, and
for the model the address names when it names one. An older address that holds a text, a document or a prompt opens without it.
Extract keeps the lowest confidence shown (`lowest`) and Embed whether the vectors are shown
(`vectors=hidden`) in the address beside the view, without a run.

| Page | Request | Run | Result |
|---|---|---|---|
| Chunk text | Model, target and overlap tokens, separator, threshold, most chunks, text | "Chunk text" | Chunks, with Chunks, Model, Time, Text and a cache hit in the result bar. Views: Text, Table |
| Extract | Mode (entities or structured data), model (one the connection lists, or any name typed in), text, labels or schema, and for structured data a threshold and the confidence and spans switches | "Extract entities" or "Extract data" | Views: Text, Table (Entity, Label, Confidence, Position; for structured data Structure, Instance, Field, Value, Confidence, Position), JSON |
| Rerank | Model, query, documents (a repeating group) | "Rerank documents" | Rank, Original position, Change, Score, Document |
| Knowledge graph | Model (one the connection lists as finding relations, or any name typed in), text (blank lines split documents), entity and relation labels, similarity threshold, three merge switches | "Build graph" | Nodes, Edges and Documents. Views: Graph, Table (nodes and edges), Raw |
| Embed | Model, query, documents (a repeating group) | "Embed documents" | Rank, Original position, Similarity (cosine, with a bar), Document, Vector (the first 60 dimensions as a sparkline, shown or hidden with "Show vectors"); Dimensions in the result bar |
| Read image | Reader (a model, or Apple Vision OCR with recognition and languages), prompt, max tokens, images | "Read images" | Views: Text, Fields, Regions |
| Transcribe | Model, language, microphone or file, voice detection, cleanup | "Transcribe audio" | Segments, with "Copy transcript" |

The choices each playground page declares. A playground page keeps what was typed and not
sent in the browser, as a draft.

- **Chunk text.** runs: on the button / steps: one run / layout: beside / first view: Text
  (the text with each chunk marked, and the chunks listed) / views: Text, Table, Raw /
  comparing: none / samples: Technical documentation, Wikipedia excerpt, Legal contract.
- **Extract.** runs: on the button, and the lowest confidence shown filters the entities
  without a run / steps: one run / layout: beside / first view: Text (the text with each
  entity marked, its legend, the count of each label and the entity table; or the values
  of each structure, marked in the text when the model gave their spans) / views: Text,
  Table, JSON, Raw / comparing: none / samples: Tech news, Scientific text, Product review
  for entities, and People and companies for structured data.
- **Rerank.** runs: on the button / steps: one run / layout: beside / first view: Table
  (with score bars) / views: Table, Raw / comparing: before and after inside one result:
  each document's original position beside its rank / samples: Photosynthesis.
- **Knowledge graph.** runs: on the button / steps: one run / layout: beside / first view:
  Graph (the drawn graph, with what a chosen node or edge holds) / views: Graph, Table,
  Raw / comparing: none / samples: Tech companies.
- **Embed.** runs: on the button / steps: one run / layout: beside / first view: Table
  (with score bars, and each vector as a sparkline that "Show vectors" shows and hides) /
  views: Table, Raw / comparing: none / samples: Photosynthesis.
- **Read image.** runs: on the button / steps: one run / layout: beside / first view: Text
  / views: Text, Fields, Regions (boxes over the image, in pixels of the image, with their
  table), Raw; Fields and Regions are offered when the reader found some, and "Image 1",
  "Image 2" select the image shown / comparing: none / samples: Sample invoice. The
  address holds the reader, its settings and how many images were read; the images are
  not kept in it, so an address opened again loads the settings and runs nothing until
  images are added.
- **Transcribe.** runs: on the button / steps: one run / layout: beside / first view: Text
  (the segments, shown as each arrives) / views: Text, Raw / comparing: before and after
  inside one result: the transcript as heard beside the transcript after cleanup /
  samples: none. The address holds the settings of a run and never the audio, which stays
  on the page: an address loads the settings and runs nothing until audio is given.

### Connections (`/connections`, List; `/connections/{connection}`, Detail)

- **List columns:** Name, Status (Connected, Configured, Error, Unsupported, and
  Disconnected for a ChatGPT account), Kind (Inference provider, Web search, External IO,
  CDC source, ChatGPT account), Provider, Endpoint. Name, Status, Kind and Provider sort.
  Filter: Kind, kept in the address. Other action: "Refresh connections", which has the
  server ask every provider again.
- **No create button.** The description says connections come from the server's
  configuration and secrets, and that a ChatGPT account is connected with
  `antfly connections login chatgpt`, and ends with how many are connected and how many
  are failing ("3 connected, 1 failing.").
- The ChatGPT accounts of the signed-in person are rows of the same list. When they
  cannot be read, the connections are shown under one alert with a retry.
- A server that does not list its connections shows one notice in place of the list.
- **Connection (Detail):** header: name; status; identity line: provider and endpoint or
  region. Facts by kind, each left out when the server does not report it. Inference
  provider: URL, Region, Location, Project, Configured as. Web search: Service, Endpoint,
  Location, Region, Language, Most results, Returns page content, Returns highlights,
  Safe search, Data store, Domains searched, Domains left out. External IO: Endpoint,
  Hosts, Buckets, Prefix. CDC source: Table, External table, Phase, Lag, Records behind,
  Slot, Publication. Every kind: Kind, Provider, Capabilities. Related, Models: Name,
  Status, Type. Each opens the model, and "All models" opens Models narrowed to the
  connection. Logs: "Error log", what the server reported when it could not reach the
  connection.
- **ChatGPT account (Detail):** an alert that says what is sent to OpenAI. Facts: Kind,
  Email, Label, Plan usage, Connection ID, with one line saying the account is connected
  and signed out from the command line. Action: "Manage usage", a link to the usage
  settings of ChatGPT that opens in a new tab.

### Cluster (`/cluster`, Detail; Nodes and Ranges, Lists of records)

- **Header:** "Cluster"; status (Healthy, Degraded, Unhealthy, Unknown). Action: "Refresh
  cluster", with the "Auto refresh" select beside it (Every 5 seconds, Every 10 seconds,
  Every 30 seconds, Every minute, Off). Every 10 seconds is the default; another choice is
  kept in the address as `refresh`.
- **Facts:** Data nodes, Tables, Ranges, Disk, Metadata leader, Metadata voters, and the
  server's message. Disk is left out when the server reports no size, the metadata facts
  on a standalone server, and the message when the server sends none.
- **Related, Nodes:** ID, Status (Healthy, Unhealthy), Address, Last seen, Shards. "All
  nodes".
- **Related, Ranges:** Table, Shard, Node, Role, State, Size. "All ranges". A range has
  one row for each node that holds a copy of it. A range no node holds has one row, whose
  node reads "Unassigned". A table the server reports by name opens that table.
- **Nodes** (`/cluster/nodes`): the same columns, whole.
- **Ranges** (`/cluster/ranges`): Table, Shard, Node, Role (Leader, Follower, Learner),
  State, Range, Voters, Size. Filters: Table, Node, kept in the address. Fifty rows to a
  page.
- A person who may not read the cluster's status sees one notice in place of each page.

### Users (`/users`, List; Create, Detail, Settings)

Present when Antfarm handles sign-in.

A person who is not an administrator sees one notice in place of each of these pages. On
a server with sign-in off the server keeps no users, and each page shows one notice saying
so and asks the server nothing.

- **List columns:** Username ("You" beneath your own), Permissions ("Administrator", the
  number of permissions, or "None"). Username sorts. Create: "Create user".
- **Filter:** by username, shown when the list is long enough to need it.
- **Create user:** Username, of letters, numbers, dots, dashes and underscores; Password,
  hidden until "Show password" is checked. Cancel returns to Users. Success lands on the
  user's page.
- **User (Detail):** header: username, with the copy control beside it, and "You" on your
  own page. Action: "Settings". Related, Permissions: Resource, Resource type, Permission.
  A permission for every resource says so in words ("All tables", "Everything"). Row
  action: "Remove permission", with a confirmation because it cuts off access. The
  confirmation names every permission that goes, since the API removes the permissions on
  one resource together. "Add permission" opens Add permission. When a user has more than
  ten permissions, "All permissions" opens Permissions.
- **Permissions** (`/users/{user}/permissions`): the same columns and row action, whole.
  Create: "Add permission".
- **Add permission:** Resource; Resource type (Table, Graph, User, All); Permission
  (Read, Write, Curator, Admin, Replicate). Cancel and success both return to the user's
  page: a permission has no page of its own.
- **User settings:** Password (replace), hidden until "Show password" is checked. A person
  who changes their own password stays signed in. Danger: "Delete user", absent on your
  own page.

### Secrets (`/secrets`, List; Create, Detail, Settings)

Present when Antfarm handles sign-in.

A person who is not an administrator sees one notice in place of each of these pages.
The API never returns a value, so no page shows one.

- **List columns:** Key, Configured in (File, Environment, Both), Source (the store whose
  value is in use: This server, Environment, or the name of an outside source),
  Environment variable, Updated. Key, Configured in, Source and Updated sort. Create: "Add
  secret". When the server has no writable secret store the button is disabled with that
  reason. Menu: "Add {provider} key" for each known provider whose key is not listed,
  opening Add secret with that provider chosen (`?provider={key}`).
- **Filter:** by key, shown when the list is long enough to need it.
- **Empty:** "No secrets yet. A secret holds an API key or credential that models and
  connections use."
- **Add secret:** 1. Provider: OpenAI, Anthropic, Gemini, Cohere, OpenRouter, TrustedRouter, or a custom
  key, which adds a Key field. A known key in `?provider=` is chosen when the page opens. 2. Value, hidden until "Show value" is checked. A warning
  when the page is served over HTTP from another machine. A key this server already
  stores is not replaced here: the page says to use the secret's settings. Cancel returns
  to Secrets. Success lands on the secret's page.
- **Secret (Detail):** header: key, with the copy control beside it. Facts: Configured
  in, Source, Environment variable, Updated. Action: "Settings", for a secret this server
  stores.
- **Secret settings:** for a secret this server stores. Value (replace). Danger: "Delete
  secret". The dialog states that a value from the environment or an outside source may
  become active again.

## 6. Entry and account pages

### Sign in (`/login`, Entry)

Shown when the server has sign-in on and Antfarm handles it. It stands outside the
sidebar, in a plain shell with the product name. A person who has not signed in is sent
here from any page, and returns to the page they asked for. With sign-in off, or for a
person who has signed in, the address passes on to the first page.

- **Title:** "Sign in to Antfly".
- **Sentence:** "Enter the username and the password of your account on this instance."
- **Form:** Username; Password, hidden until "Show password" is checked.
- **Button:** "Sign in".
- **Hint,** under the button: "On a new server the first account is admin, with the
  password set in ANTFLY_BOOTSTRAP_ADMIN_PASSWORD." A server with sign-in on has no
  default password. It starts for the first time only when that variable is set.
- A failed sign-in is an alert above the form, and the form stays as it was filled in.
  When no server answers, the alert names the address it asked, says to start Antfly
  with `./antfly standalone`, and in development says to restart Antfarm with
  `ANTFARM_API_PROXY_TARGET` set to another server's address.

### Preferences (`/preferences`, Settings)

All of it is kept in this browser. It is reached from the account menu.

- **Appearance.** Theme (System, Light, Dark), Density (Default, Compact, Comfortable).
  Save: "Save appearance". The header's theme control changes the same theme.
- **Default generator.** The model that Search, Ask, Answer pipeline and Evaluate use
  unless the page chooses its own: the server's default, or a provider and a model chosen
  here. Save: "Save generator".
- **API.** Data API URL, and Inference API URL, which is the address of the server that
  runs models, without `/ai/v1`, and is empty for this server. Save: "Save API addresses".
  "Reset API addresses" takes back what the section set. When the runtime configuration
  fixes an address, the section shows it as a fact, and when it fixes both, the section
  shows the values and says why they cannot change. "Configure" on a page that cannot
  reach its model server opens this section.

## 7. Build notes

- **Router.** Antfarm uses `react-router-dom`. The shell fills `ConsoleProvider` from
  `@antfly/design-system/console` with a `Link` built on the router's link, `navigate`
  from `useNavigate`, and `pathname` from `useLocation`. Every page is one of the
  templates from that package.
- **Data.** Each page reads through TanStack Query hooks and passes `loading` and `error`
  to its template; mutations invalidate the queries they change. Each noun has a data
  module, `src/lib/{noun}.ts`, with its types, addresses, requests and sentences, and a
  hooks file, `src/hooks/use-{noun}.ts`. A page chooses its sentence by the HTTP status of
  a refusal. Requests go through `@antfly/sdk`, whose refusals carry that status. Where
  the SDK has no method for an endpoint (secrets), or its method does not keep the status
  (users), the data module sends the request itself with `apiRequest`. A look-up a person
  can cancel passes the query's abort signal on, so "Cancel request" aborts the request
  on the network.
- **Breadcrumb.** A page built from a template publishes its own crumbs. Under a table,
  every page names the table and itself, and the navigation names "Tables" before them.
- **Workbench choices.** Every Workbench entry ends with the choices it declares, in the
  order of the grammar: how it runs, its steps, its layout, its first view, its views, what
  it compares and its samples. "Raw" is the view the template adds.
- **Address state.** Sort order, filters, the page of a list, the chosen result view and
  the identifying parts of a workbench request are kept in the address. An address that
  holds a request, opened from a link, a reload or the history, runs it when the request
  only reads the server's own tables and indexes: Search, the search component, Time
  series, Graph index and Artifacts. A request that sends what a person entered to a
  model, a generator or an inference connection, or whose address can choose the model or
  connection that receives it, fills the form in and runs only when the person runs it:
  the model playground, the gateway, the explorers, Ask, Answer pipeline, Evaluate, and a
  search with a generator, a reranker or a model of its own. Nothing that writes runs from
  the address. A page that runs as the person types or as a field changes declares which
  kind its request is (`run.onlyReadsServer`), and otherwise starts once the person
  changes something on it. A page under a table reads the table from the `{table}` route
  parameter.
- **Browser state.** Eval sets and the runtime profile stay in `localStorage`, behind the
  same query hooks. Graph query keeps the record of its last write there. Preferences are
  kept by the providers that apply them: the theme, the density, the default generator and
  the API addresses.
- **What belongs to one person.** The drafts of the workbenches, the eval sets and the
  record of a graph write are kept for one server and one person (`src/lib/drafts.ts`).
  They are kept in `localStorage` only when Antfarm knows who that is: a person signed in
  through Antfarm, or the one person of a server that asks nobody to sign in. With
  `authMode: "external"`, which does not say who is signed in, they last as long as the
  page and are neither read from nor written to `localStorage`, and what earlier versions
  kept there for every account is removed when the console starts. A draft whose field
  can hold a credential, the gateway's request body, is kept in memory for the page
  alone whoever is signed in, and a gateway draft found in `localStorage` is removed when
  the console starts. The other drafts hold plain inputs: the playground forms (texts,
  documents, a query, labels, a prompt and settings), the chunking explorer's text. A person's drafts are
  removed when they sign out or another account signs in; their eval sets stay. The
  runtime profile and the preferences describe the server and the browser, not a person,
  and are kept for everyone who uses the browser.
- **Sign-in.** Where Antfarm handles sign-in, a request made with `apiRequest` carries the
  signed-in person's `Authorization` header and none of the browser's own credentials. A
  server with sign-in on answers a refusal with a Basic challenge, and without this the
  browser would ask for a password in a prompt of its own. The client the pages share
  carries the session and sends every request the same way, the streamed requests of Ask
  and Answer pipeline included, through the `fetch` option of `@antfly/sdk`.
- **Runtime configuration.** `window.__ANTFARM_CONFIG__` holds the optional fields
  `ANTFARM.md` lists, among them the instance name and its address in Antfly Cloud
  (section 2).
- **Committed build.** The bundle in `zig/pkg/antfly/antfarm/` is rebuilt on the pinned
  toolchain with every change to Antfarm or a package it depends on, and CI checks that
  it matches the sources.
- **Tests.** Each page has unit tests beside it and a Playwright spec in `tests/` that
  runs against the built bundle.

## 8. How the pages are organised

The code follows the sidebar. Each noun of section 1 has its data module and hooks, and
its pages in one folder of `src/pages/`: the table pages under `tables`, `indexes`,
`documents`, `artifacts`, `privacy`, `search`, `ask`, `time-series`, `graph-index`,
`evals` and `explorers`; the instance data under `sql` and `graphs`; the models under
`models`, `runtime-profile`, `connections`, `gateway` and `playground`; the instance under
`cluster`, `users` and `secrets`; and Sign in and Preferences at the top of `src/pages/`. The
routes are in `src/App.tsx`, each spelled in `src/lib/routes.ts`.

## 9. What the API needs

Until each exists, the page works as described in the right-hand column.

| Need | Until then |
|---|---|
| Document counts in the table list (`GET /db/v1/tables` returns none) | Tables runs one count query per table to fill the Documents column |
| List the reprocess jobs of a table (a job can be started, read by ID, advanced and cancelled, and cannot be listed) | A reprocess job is reachable only through the address that holds its ID |
| Read one connection by ID (`GET /db/v1/connections` and `GET /db/v1/connections/chatgpt/accounts` are the only reads) | Connection loads the list and picks one |
| Read one model by name (`GET /ai/v1/models` is the only read) | Model loads the list and picks one |
| Read one secret by key (`GET /db/v1/secrets` is the only read) | Secret loads the list and picks one |
| Change one part of an index (an index can be created and dropped) | An index has no Settings page |
| Permissions in the user list (`GET /auth/v1/users` returns usernames alone) | Users asks for the permissions of each user on the page shown |
| Remove one permission (`DELETE /auth/v1/users/{user}/permissions` removes by resource and resource type) | Removing a permission removes every permission the user has on that resource, and the confirmation says so |
| Usernames decoded from the address (the server keeps the username as the address spells it) | Create user accepts letters, numbers, dots, dashes and underscores |
| Eval sets and results stored by the server | Eval sets stay in the browser, and a result is kept only while Evaluate is open |
| Tell a key the table does not hold from a document with no artifacts (`GET .../documents/{key}/artifacts` answers both with an empty list) | Artifacts names both in one sentence |
| A count of a table's privacy findings (`POST .../privacy/findings` pages by cursor) | Privacy findings offers the next and the previous page, and no page numbers |
