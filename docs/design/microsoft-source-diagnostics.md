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

Antfarm reads current diagnostics for distinct Microsoft source references in
query hits and displays source/owner/action/deadline warnings above card, table
and JSON result views. It polls every 30 seconds after the prior refresh finishes,
limits concurrent status reads to four without truncating the source set, aborts
on scope changes and discards late results from an old connection/table. A failed
read produces an explicit status-unavailable message and never renders provider
error prose. Document metadata supplies only the reference used for the live
read; it cannot claim an incident or current authority.

The renderer does not yet discover all affected sources in a table when a query
returns no hits. Table-wide diagnostic discovery is the next implementation
step. Native standalone diagnostic transport, matching Cloud/native deployment,
rendered-browser and live incident qualification also remain open. This change is
not completion of the M2 banner or reliability-matrix requirements.
