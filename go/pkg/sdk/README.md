# Antfly Go SDK

Go client for the Antfly HTTP API. Module `github.com/antflydb/antfly/go/pkg/sdk`,
package `sdk`. Licensed Apache-2.0 (see the [root README](../../../README.md#license)).

The base client (`oapi/client.gen.go`) is generated with
[oapi-codegen](https://github.com/oapi-codegen/oapi-codegen) from the root
`openapi.yaml`:

```go
//go:generate python3 ../../../scripts/generate_go_sdk.py --config=cfg.yaml ../../../openapi.yaml
```

`sdk.Client`/`sdk.AntflyClient` wrap the generated `oapi.Client` with typed
request/response helpers, request-size bounds, and retry/merge utilities. The
API it talks to is rooted at `/db/v1` (plus `/auth/v1` and `/ai/v1` for auth
and inference).

## Install

```bash
go get github.com/antflydb/antfly/go/pkg/sdk
```

## Require hybrid post-quantum TLS

SDK-owned HTTPS connections require TLS 1.3 and either X25519MLKEM768 or
SecP384r1MLKEM1024. This applies to the generated clients, database,
inference, admin, tenant reader and model downloads. A classical-only
endpoint fails before receiving an HTTP request. Verify every TLS terminator
before upgrading. Explicit `http://` URLs remain plaintext. A caller-supplied
HTTP client or transport controls its own TLS policy.

Use `NewHybridTLSHTTPClient` to require HTTPS even for the initial URL.
It verifies the certificate and hostname, and refuses plaintext redirects.
Pass a trusted certificate pool for a private CA or `nil` for system roots.

```go
httpClient := sdk.NewHybridTLSHTTPClient(nil)
defer httpClient.CloseIdleConnections()

client, err := sdk.NewClient(sdk.Config{
    BaseURL:    "https://db.example.com",
    HTTPClient: httpClient,
})
if err != nil {
    return err
}
defer client.Close()
```

Both database and inference requests use this transport. Any separate
inference endpoint also needs hybrid TLS support.

Use `NewMLKEM1024TLSHTTPClient` in the same configuration to require
`SecP384r1MLKEM1024` on every connection. Both constructors apply Go's
certificate and hostname verification.

With Go 1.27 or later, use
`sdk.NewMLKEM1024MLDSA87TLSHTTPClient(roots)` as `Config.HTTPClient`
to require both SecP384r1MLKEM1024 and an ML-DSA-87 server identity.
Pass the CA pool for your post-quantum PKI. The client requires an
ML-DSA-87 public key at every level of a verified chain and an
ML-DSA-87 signature on every link to the trust anchor.

Test the handshake with the TLS implementation deployed at your
endpoint. Go 1.27.4 and 1.27.5 can fail to negotiate an all-ML-DSA
chain with OpenSSL 3.5 under the default authentication policy.
For affected deployments, Go 1.27.5 and later support
`GODEBUG=tlsauth=pq`, which restricts authentication for every Go TLS
connection in the process. This setting was verified with OpenSSL 3.5
and an ML-DSA-87 chain.
[Go TLS authentication policy](https://go.dev/doc/godebug#go-128)

## Usage

Reuse one client to share its HTTP connections. Set `Config.RequestAdmission` to bound
concurrent operations across the database and inference clients. The default leaves local
admission disabled.

```go
client, err := sdk.NewClient(sdk.Config{
    BaseURL: "http://localhost:8080",
    RequestAdmission: &sdk.RequestAdmissionConfig{
        MaxConcurrentRequests: 16,
        MaxQueuedRequests: 32,
        MaxQueueWait: 250 * time.Millisecond,
    },
})
if err != nil {
    return err
}
defer client.Close()
```

Set the queue capacity or wait to zero for fail-fast behavior. Queue waiting
observes the original request context and consumes a supplied `http.Client`'s
timeout. Unsent refusals return `*sdk.ClientCapacityError`, with `Reason` and
`RequestSent == false`; context cancellation and expiry remain available through
`errors.Is`. The admission wrapper adds no application retries and preserves
SQL's no-redirect/no-replay transport contract.

The HTTP client created for bounded admission uses a 90-second operation ceiling that starts before
local queue waiting and remains in force through response body consumption.
Shorter caller deadlines win. To select a different timeout, supply an
`http.Client` with the desired `Timeout`; supplied clients retain their policy.
A deadline after transmission does not prove that a mutation had no effect.

The HTTP client created for bounded admission returns redirects without following them for all operations,
including table creation and deletion. A redirect does not establish whether
the original mutation had an effect. Supplied HTTP clients retain their redirect
policy for unrelated operations. SQL, graph, backup and restore requests
enforce separate replay protections. A returned
redirect is a response from a sent operation, not an unsent capacity refusal.

A response holds its slot until EOF, a read failure, or explicit close retires its body. Typed SDK methods own
that cleanup; callers using `sdk.BoundedHTTPClient` directly must close responses.
`Close` wakes queued callers and releases SDK-owned idle connections. A supplied
HTTP client and its pool remain caller-owned. Clients explicitly sharing a
`BoundedHTTPClient` share its admission and closing lifetime. The server enforces
its own execution limits independently of these per-client counts.

```go
package main

import (
	"context"
	"log"
	"net/http"

	antfly "github.com/antflydb/antfly/go/pkg/sdk"
	"github.com/antflydb/antfly/go/pkg/sdk/query"
)

func main() {
	ctx := context.Background()
	client, err := antfly.NewAntflyClient("http://127.0.0.1:8080", http.DefaultClient)
	if err != nil {
		log.Fatal(err)
	}

	// Batch write, then full-text query, a table.
	client.Batch(ctx, "wikipedia", antfly.BatchRequest{
		Inserts: map[string]any{"doc-1": map[string]any{"title": "Korea", "body": "..."}},
	})
	q := query.NewQueryString(`body:"Korea"`)
	results, err := client.Query(ctx, antfly.QueryRequest{
		Table: "wikipedia", FullTextSearch: &q, Fields: []string{"title", "url"}, Limit: 5,
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%+v", results)
}
```

`NewClient(Config)` builds a consolidated client exposing both `Antfly()` and
`Inference()` from one `Config.BaseURL`.
`NewAntflyClientWithToken(baseURL, httpClient, token)` takes an HTTP client and a
token directly. `NewAntflyClientWithOptions` takes `oapi.ClientOption`s; wrap
authentication helpers (which return `oapi.RequestEditorFn`) with
`oapi.WithRequestEditorFn`:

```go
// Import "github.com/antflydb/antfly/go/pkg/sdk/oapi" as well as antfly.
basic, err := antfly.NewAntflyClientWithOptions(baseURL,
    oapi.WithRequestEditorFn(antfly.WithBasicAuth("admin", "password")))
apiKey, err := antfly.NewAntflyClientWithOptions(baseURL,
    oapi.WithRequestEditorFn(antfly.WithApiKey("key-id", "key-secret")))
token, err := antfly.NewAntflyClientWithOptions(baseURL,
    oapi.WithRequestEditorFn(antfly.WithToken("encoded-key")))
// Handle err after each constructor in application code.
```

The shared gate is also available in the lightweight `admission` subpackage,
which depends only on the standard library. The top-level SDK admission types
are aliases of that implementation. `Stats()` returns coherent active/queued
counts, closed state and local policy for diagnostics.

When the SDK owns a cloned standard HTTP transport, its per-host connection
limit and idle retention follow the configured active-operation ceiling.
Unspecified idle-per-host capacity can retain a full admitted burst; total idle
retention is bounded across targets. Explicitly tighter transport settings remain
in effect, and supplied HTTP transports keep their original settings and owner.
The connection-pool policy adds no operation retry.

## Managed document lookups

`LookupKey` redacts protected fields. To request selected fields, pass the
projection and decryption opt-in together on the document client.

```go
filter := `{"term":{"visits":7}}`
doc, version, err := client.Antfly().LookupKeyWithVersionAndOptions(ctx, "records", "row-1", sdk.LookupKeyParams{
    Fields: "patient.*,-patient.notes",
    Decrypt: true,
    FilterQuery: &filter,
})
```

Use `LookupKeyWithOptions` if you do not need the version. An empty
`Fields` string requests every field your roles permit. A projected document
can omit values required for a full replacement.

Pass a pointer to raw JSON in `FilterQuery`, or leave it nil to omit the
filter. The SDK handles URL encoding. A managed
lookup can match up to 16 distinct public paths before decryption. A nonmatch
returns HTTP 404. For an explicit database and namespace, use
`LookupNamespaceTableDocument` or `LookupNamespaceTableDocumentWithVersion`
with `sdk.LookupNamespaceTableDocumentParams`.

## Portable backups and encrypted document restore

Encrypted document tables require the portable archive format.
Use separate configured connections for archive writes and recovery. For an
encrypted document table, supply the destination policy ID to restore into
a new table. Keep the key material on the server.

```go
err := client.BackupWithOptions(ctx, "docs", sdk.TableBackupOptions{
    BackupID: "nightly", Location: "gs://bucket/docs", Connection: "writer",
    Format: sdk.BackupFormatPortable,
})
if err != nil {
    // Inspect *sdk.BackupOutcomeAmbiguousError before retrying.
    return err
}
job, err := client.Restore(ctx, "recovered_docs", sdk.TableRestoreOptions{
    BackupID: "nightly", Location: "gs://bucket/docs", Connection: "reader",
    IdempotencyKey: "recover-nightly",
    DestinationPrimaryKeyPolicyID: "0123456789abcdef0123456789abcdef",
})
if err != nil {
    return err
}
fmt.Println(job.JobId, job.Phase)
```

Retain the original `job`. Poll with `client.GetRestoreProgress(ctx, job)`
or check a separately obtained receipt with `sdk.VerifyRestoreProgress(job, observed)`.
Both methods allow a worker change and reject changes to the creation time,
restore identity or manifest pins. `GetRestoreJob(ctx, jobID)` can still read a
historical job by ID alone.

For an independent staged portable archive, set
`TableRestoreOptions.TableManifestSHA256` to the trusted SHA-256 digest of
the exact table manifest, encoded as 64 lowercase hexadecimal characters.
Leave `DestinationPrimaryKeyPolicyID` empty. This pin excludes cluster
backup cohorts and native restores. The SDK checks the returned
`job.TableManifestSha256` and job identity. If admission is uncertain,
reconcile the original job before retrying.

Reuse the same idempotency key and request after a lost restore response.
For cluster backups use `ClusterBackupWithOptions` and inspect the overall
status and each table result, including any retained artifact IDs. A successful
HTTP response can report a partial, failed or ambiguous attempt.

Backup and restore requests, including listings and job operations, return
redirects without following them and ignore the supplied HTTP client's cookie
jar. Other requests can still use the original client settings. Custom HTTP
doers must implement `oapi.BackupNoReplayDoer` (`DoBackupNoReplay`) to enforce
the same restrictions and prevent replay after possible delivery. The SDK
refuses these requests before sending if that contract is missing.

## Internal cluster administration

Use `NewInternalClientWithAdmission` for explicit limits or to share an existing
`sdk.BoundedHTTPClient`; passing a second policy for an already bounded client
is rejected. Close the client when finished. Closing shared admission affects
all clients using it; a caller-supplied HTTP transport remains caller-owned.

`AddMetadataPeerContext`, `RemoveMetadataPeerContext` and
`GetMetadataStatusContext` preserve the original context through waiting,
transmission and response decoding. Their existing variants remain available.
The default owned client keeps a 90-second operation ceiling, including queue
time, and does not follow redirects. Supplied HTTP clients keep their own
timeout and redirect policies. Capacity refusals wrap `sdk.ClientCapacityError`
with `RequestSent == false`; no peer mutation is automatically retried.

Use `admin.NewStandbyClientWithAdmission` to configure or share request limits,
and close the client when finished. Standby operations use `/admin/v1/standby`
and hold their admission slot through response decoding. The client returns
redirect responses for its own HTTP transport. A caller-supplied HTTP client
keeps its redirect policy.


## Subpackages

- `query` — query DSL helpers (`query.NewQueryString`, etc.)
- `oapi` — the generated OpenAPI client and models
- `admin`, `chunking` — generated clients for the admin and chunking specs
- `modelcache` — shared model-cache helpers

See `examples/quickstart` for tables, indexes, hybrid search, reranking, and
a retrieval agent end to end.

## Replacing an artifact model

Use `ReplaceArtifactModel` to change an installed binding. A successful
call returns a queued reprocess job or `nil` if no job was created. Save the
job ID before advancing the job. Repeating a change after losing its response
can return `nil` even if the original PATCH created a job.

Supply a standard `*http.Client` to reuse its pool with redirects disabled
for this operation. Custom HTTP doers must implement
`ArtifactModelNoReplayDoer` (`DoArtifactModelNoReplay`) and avoid redirects
and retries after possible delivery.

## Graph catalog mutation outcomes

`CreateGraph` and `UpdateGraph` return `GraphCatalogMutationResult`. Inspect
`Entry` for a visible catalog definition or `Outcome` for a durable mutation
whose catalog visibility is pending. `DropGraph` returns a non-nil outcome when
deletion visibility is pending, and nil when deletion is visible. Do not replay
pending mutations; use `GetGraph` to observe the catalog. `UpdateGraph` requires
the revision returned by the last read.

Graph queries and catalog mutations never follow HTTP redirects or replay their
request bodies. This policy applies to the generated client as well as these
wrappers, without changing a shared `http.Client`. A custom transport must
implement `GraphNoReplayDoer` (`DoGraphNoReplay`) to explicitly provide the same
delivery guarantee. Retain a query's `write_request_id` and inspect its receipt
after uncertain delivery instead of resubmitting the statement.

## Model-aware media chunks

`InferenceClient.ChunkAndEmbed` accepts `oapi.InferenceChunkRequest` with an
explicit `Embedding` target. Text, PDF, images, GIF, audio and video share typed
source coordinates and descriptor/vector pairs. Build text input with
`input.FromInferenceChunkRequestInput0(text)`; use the generated media/source
union helpers for inline base64 media or version-pinned HTTP/S3 objects.

`ChunkAndEmbedStream` invokes its consumer for each chunk and returns the terminal
coverage response. Its optional start callback receives source/plan/model context
before vectors. EOF without a terminal record is an error; a consumer error
closes delivery. Retain model identity with each vector. Check `Status`, `Gaps`
and `NextContinuation` before declaring complete coverage. Resume with the same
source and policy plus `Continuation`. `Embedding.Execute = &falseValue` requests
planning without inference. See the
[shared contract](../../../docs/plans/model-aware-media-chunking.md) for the HTTP
shape, rendering policies, security, limits and database artifact integration.
