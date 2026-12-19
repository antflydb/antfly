# Releasing a corpus snapshot

A release is a reviewed export of sealed inventories. Each record carries
its own version and extraction generation. The export reads records over
time and does not provide a cross-table transaction. Freeze changes during
export if a common cut is required. Use fresh output directories for new
cuts. Retain the private approval bundle for audit and retries.

The publisher separates private source locators from public metadata. Only
approved originals are copied into a separate private release bucket, under
content-addressed names shared across releases. Access requires both catalog
membership and an original marker in that release. A per-release approval
digest prevents mixing uploads on retry. A conditional catalog update makes
a release visible after all copies and files succeed. Concurrent publishers
must recheck the previous release before retrying.

The data origin serves only allowlisted paths. Cloud CDN can cache stable
files for ten minutes. Catalog and live audit responses are uncached. During
withdrawal remove catalog membership first and invalidate the release path.
Check other releases independently for shared files. Purging caches cannot
recall copies already downloaded.

Report inventory files, prepared files, publication records and extracted
units separately. A PDF can span several records. An unverified record is
unknown and must remain visible in the denominator. Index readiness measures
the bound generation and cannot establish extraction accuracy. Snapshot
coverage and the dated live audit have independent approval and publication
cycles. See the [operator workflow](../../../examples/grepstein/SURFACES.md#release-operations).
