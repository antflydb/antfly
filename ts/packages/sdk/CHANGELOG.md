# Changelog

## Unreleased

### Refusals with their HTTP status

- `tables.list`, `tables.drop`, `tables.replaceSchema`, `indexes.list`,
  `indexes.drop` and every `tables.artifacts` method throw `AntflyHTTPError`
  with the HTTP status and response body when the server refuses the request,
  as `tables.get` and `indexes.get` do. The error messages are unchanged.
- `query`, `multiquery`, `tables.query`, `tables.multiquery`, `queryBuilderAgent`
  and the retrieval and research agent requests throw `AntflyHTTPError` with the
  HTTP status, the response body and `retryAfterSeconds` when the server refuses
  the request and no more specific error applies. `InferenceCapacityError`,
  `HierarchyCursorStaleError` and `QueryTemporarilyUnavailableError` are thrown as
  before, and the error messages are unchanged.
- The `AntflyHTTPError` thrown by `tables.list`, `tables.drop`,
  `tables.replaceSchema`, `indexes.list`, `indexes.drop`, every
  `tables.artifacts` method, `tables.create`, `tables.restore` and
  `indexes.create` sets `retryAfterSeconds` from the `Retry-After` header and
  `mutationOutcome` to `"unknown"` when the server reports that it does not know
  whether the mutation was applied. Read the object again before retrying such
  a mutation.

### Abort signals

- `tables.artifacts.list`, `tables.artifacts.get`, `tables.artifacts.listEnrichments`
  and `tables.artifacts.getReprocessJob` take an optional last argument,
  `{ signal }`, and `queryBuilderAgent` takes one as its second argument. Aborting
  the signal aborts the network request.

### Custom fetch

- `AntflyClient` takes an optional `fetch` in its configuration. The function sends
  every request of that client, streamed requests included, in place of the global
  `fetch`, so a caller can set a credentials mode or route requests in tests.

## 0.2.1

### LangChain integration foundations

- **Breaking behavioral change:** `tables.batch` and `tables.batchWithOptions`
  now throw `AntflyResponseError` when the server omits a response body. Earlier
  versions synthesized successful insert/delete counts from the request. An
  absent response does not establish whether a mutation committed: inspect
  stored data and visibility before retrying; do not automatically replay it.
- Table, index and document lookups expose `AntflyHTTPError` with HTTP status
  and response body, allowing missing records to be distinguished from other
  failures.
- Export `EmbedOptions`, including task type, dimensions, instruction,
  error policy and cancellation signal. Dense embedding and reranking calls
  propagate cancellation.

The historical 0.2.0 Git tag refers to an older failed release and remains intact.
This 0.2.1 release contains the merged SDK foundations. Validate the registry
release before releasing the LangChain and LangGraph packages.
