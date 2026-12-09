# Microsoft source diagnostics in search

Cloud provides `GET /db/v1/tables/{table}/source-status/{source_id}` beneath the
normal instance data-plane prefix. It accepts the existing signed-in principal or
instance API key, not Colony management credentials. The service applies current
table read grants and desired source audience independently of content leases.
This lets an allowed reader understand a withdrawn source without restoring row
access. Unknown, cross-instance/table and unauthorized sources have the same 404
response. Status is private, `no-store` metadata; writes are rejected.

`AntflyClient.sourceDiagnostic` uses the client's configured endpoint and auth,
rejects redirects, bounds the response to 16 KiB and validates source identity,
provider, timestamps and status shape. Missing or unsupported endpoints and
permission errors are errors, never a healthy status.

Cloud also provides `GET /db/v1/tables/{table}/source-status?after={visible_id}`.
Discovery scans bounded SQL batches, filters current table/source audiences before
pagination, and returns up to 50 visible IDs plus a cursor derived only from a
returned ID. Hidden source IDs never become cursors. Scanning sparse audiences is
bounded by the request deadline; there is no silent global truncation. Disabled
connections and withdrawn publications remain discoverable to allowed readers;
intentionally archived sources are excluded.

`AntflyClient.sourceDiagnosticIDs` follows all pages, validates canonical sorted
IDs and monotonic cursors, and treats a failed/malformed page as unavailable rather
than an empty healthy result. Each page and point read has its own five-second
deadline and 16 KiB success-body limit. Failed reads discard the response body.

Cloud advertises `sourceDiagnostics: true` through the existing Antfarm runtime
configuration. Unadvertised native endpoints do not trigger unsupported reads or
unrelated Microsoft warnings. Antfarm discovers all currently allowed Microsoft
sources for the table, independent of query hits, then fetches their current
status with at most four reads in flight without truncating the source set.
Warnings render above card, table, JSON and zero-hit results. They show current
source/owner/action/deadline information, poll every 30 seconds after the previous
refresh finishes, discard late old-scope responses and clear metadata as soon as
discovery removes a source. Completed warnings appear while slower reads continue.
An ordinary pause keeps access checks running and does not announce withdrawal. Failed discovery/status reads produce an explicit
status-unavailable message, never provider error prose or a healthy result.

Validation: 832 SDK tests pass (one existing skip), 22 focused result/UI tests
pass, and Antfarm typecheck/production build pass. Native Chrome inspection of the
actual zero-hit renderer with a synthetic loopback API verified withdrawn,
reconnect/owner/deadline, healthy/no-warning and failed-read states. The temporary
preview tab and servers were closed. No tenant, credential or live deployment was
used in this browser qualification.

Native standalone diagnostic transport, matching hosted releases/deployment and
the live incident/reliability matrix remain open. This is not an M2 milestone exit.

## Portable resync observation

The trusted runtime can set `CollaborationConnector.OnMicrosoftResync` to a cheap,
non-blocking, concurrency-safe observer. It receives the bounded `MicrosoftResyncReason` values
`cursor_expired` or `topology_limit` when an accepted incremental graph falls back
to the trusted full-root baseline. The callback survives per-acquisition cloning.
It runs before the replacement request, so it measures attempts even if that
baseline fails. Initial baselines, forced restarts and ordinary incremental
success do not generate an event. No cursor, path, file identity or provider
error prose is passed to the observer.

Runner regressions cover ordinary sync suppression, cursor-expiry fallback,
cloning, and a failed replacement baseline that leaves the committed graph and
receipt unchanged. This callback does not publish a cursor or change authority.
Colony's eventual counter integration requires publishing the reviewed sources
module and updating its independent `go.mod` and Antfly gitlink first. The current
published Colony dependency does not expose this new field; no active hosted
resync counter or deployment is established by the local callback implementation.
