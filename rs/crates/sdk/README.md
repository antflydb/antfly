# antfly-sdk

Async Rust client for the Antfly API. Crate `antfly-sdk`, edition 2024.
Licensed Apache-2.0 (see [LICENSE](LICENSE)).

The client is generated at build time by [Progenitor](https://github.com/oxidecomputer/progenitor)
from the crate-local `openapi.yaml` (see `build.rs`). This bundled input is
synchronized from the root public spec by `make generate`,
and SDK CI checks that the two files match. Published crates therefore build
without a repository checkout. Before generation, `build.rs`
preprocesses the spec (stripping non-JSON media types, unifying error
response schemas, normalizing mutation success responses, and marking
OpenAPI code fences as `text` so they aren't treated as Rust doctests) and
injects client-side validation for `create_table`/`create_index` request
relationships that Progenitor can't express. The generated code lands in
`OUT_DIR/client.rs` and is pulled in via `include!` in `src/lib.rs`.

## Install

```toml
[dependencies]
antfly-sdk = "0.3.0"
```

## Managed document lookups

`lookup_key` and `lookup_namespace_table_document` keep their existing
arguments. Their `_with_filter_query` variants accept an optional final
filter. Pass raw JSON for exact terms on public fields. A nonmatch returns
HTTP 404 before decryption.

```rust
let filter: antfly_sdk::types::LookupKeyFilterQuery =
    r#"{"term":{"visits":7}}"#.parse()?;
let record = client.lookup_key_with_filter_query(
    "records", "row-1", None, None, Some(true), Some("notes"), Some(&filter),
).await?;
```

For an explicit scope, use `lookup_namespace_table_document_with_filter_query`
with a `types::LookupNamespaceTableDocumentFilterQuery`.

## Encrypted document restores

Use `restore_table` or `restore_namespace_table` with a `RestoreRequest`
containing the destination primary key policy ID and a stable idempotency key
argument. Both methods reject the all-zero policy and check that the admitted
job reports the requested backup and policy. Reconcile an uncertain response
with the original request and key. Keep key material on the server.

The [replay example](examples/restore_replay.rs) exercises this contract in
the local signed restore drill. It uses a dedicated native HTTP client with
redirects and retries disabled. Applications supplying their own reqwest
client should use the same settings.

Keep the original accepted job and poll with `client.get_restore_progress(&job).await`.
Use `antfly_sdk::verify_restore_progress(&job, &observed)` to check a separate
replay receipt. Both allow a worker change and reject changes to the
creation time, restore identity or manifest pins. Use `get_restore_job` for
historical lookup by ID.

For an independent staged portable archive, set `RestoreRequest.table_manifest_sha256`
to the trusted SHA-256 digest of the exact table manifest, encoded as
64 lowercase hexadecimal characters. Leave `destination_primary_key_policy_id`
unset. This pin excludes cluster backup cohorts and native restores. Both
table restore methods check the returned `job.table_manifest_sha256` and
job identity.

## Usage

Search currently needs raw HTTP: the generated `QueryRequest` has `Default`,
but cannot express `semantic_search` or `full_text_search`. Deserializing JSON
into that type silently discards unknown fields, so a successful compile does
not prove search intent reaches the server.

The following raw HTTP example preserves `semantic_search` in the transmitted
JSON. Add `reqwest = { version = "0.12", features = ["json"] }`, `serde_json = "1"`
and `tokio = { version = "1", features = ["macros", "rt-multi-thread"] }` to
`Cargo.toml`:

```rust
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let body = serde_json::json!({
        "table": "wikipedia",
        "semantic_search": "anatomy and physiology",
        "fields": ["title", "url"],
        "limit": 5
    });
    let response = reqwest::Client::new()
        .post("http://localhost:8080/db/v1/tables/wikipedia/query")
        .json(&body)
        .send().await?
        .error_for_status()?;
    println!("{}", response.text().await?);
    Ok(())
}
```

`Client::new(baseurl)` takes the server URL without the `/db/v1` prefix; each
generated method (e.g. `query_table`, `batch_write`) builds its own
`/db/v1/...` path itself. Mutation endpoints that can return either a
completed result or a pending commit decode into `MutationOutcome<T>`
(`Completed(T)` or `Committed(types::CommittedMutationOutcome)`).

## Bounded request admission

On native Tokio runtimes, attach a request owner to enable local admission across generated database, SQL, authentication,
inference and management methods. A default policy on an explicitly attached owner permits
100 active requests, 100 queued calls and a one-second queue wait. Cloning a
`Client` shares its owner. Admission happens before URL/request serialization.
Queued calls use FIFO semaphore admission; canceling a future removes its waiter
and reservation. A zero queue count or wait selects immediate local refusal.
Zero active capacity is invalid.

```rust
use antfly_sdk::{Client, RequestAdmission, RequestAdmissionConfig};
use std::time::Duration;

let admission = RequestAdmission::new(RequestAdmissionConfig {
    max_active: 16,
    max_queued: 32,
    max_wait: Duration::from_millis(250),
})?;
let client = Client::new("http://localhost:8080")
    .with_request_admission(admission.clone());
let other = client.clone();
```

Separate clients can explicitly share `RequestAdmission`. Assigning an owner
with `with_request_admission` changes that handle; existing clones retain their
previous owner. The attached owner’s `stats()` reports active/queued/closed
state; concurrent fields are independent observations. `client.close()` rejects
new and queued work across the shared owner. Active response bodies keep their
permit until EOF, read failure or drop, including raw responses retained by
`Error::UnexpectedResponse`. Drop or consume those responses to release capacity.
The transport body retires before its permit. Reqwest manages its connection
pool; dropping all client handles releases their pool ownership.

Use `client_capacity_error(&error)` to distinguish `Closed`, `QueueFull` and
`WaitExpired` local refusals. They are marked unsent and are not automatically
retried. SDK-created HTTP clients retain at most 100 idle connections per host
and disable automatic redirects and retries, including for mutating SQL. A
caller-supplied reqwest client keeps its caller-selected transport policy.

The queue budget is separate from reqwest's transport timeout. Wrap the entire
SDK future in the caller's original timeout/cancellation scope when it must
cover both. This is a request/body concurrency bound, not a complete bound on
caller payloads, decoded result memory or post-body CPU. Bounded admission uses the native reqwest response body. WebAssembly clients use the browser fetch transport.

## Replacing an artifact model

Use `replace_artifact_model` with the final server URL. HTTP 200 acknowledges
the binding change. HTTP 202 returns the queued reprocess job. Reconcile an
interrupted change against the artifact and job state before resubmitting.
When supplying a custom HTTP client, disable automatic redirects and
retries. Browser builds use the browser's redirect behavior.

## Used by

[`antfly-postgres`](../postgres) depends on `antfly-sdk` for its generated types
(e.g. `QueryResponses`, `QueryHit`) while keeping its own blocking HTTP
client, since Postgres extensions cannot run an async runtime.

## Optional source management

Enable the `sources` Cargo feature and use the explicit module:

```rust
use antfly_sdk::sources::{SourcesClient, types::RunInput};
let sources = SourcesClient::new("https://sources.example.com/sources/v1", &management_token)?;
let run = sources.start_run(&source_id, &submission_key,
    &RunInput { restart: None, operation: None }).await?;
```

The base URL is the Go server or Colony instance management mount, not Antfly's
database listener. Reuse a submission key after an ambiguous response. Provider
credentials, acquisition and media proxying stay in Go/Colony.
`StandaloneSourcesClient` preserves standalone-only legacy control operations.
