# CLI Packaging

Antfly has separate packages for SDKs and CLI installation:

- Python SDK: `antfly-sdk`
- TypeScript SDK: `@antfly/sdk`
- Embedded bindings: Go `github.com/antflydb/antfly/go/pkg/embedded`, Python
  `antfly-embedded`, Rust `antfly-embedded`, and TypeScript `@antfly/embedded`
- Python CLI installer: `antfly-cli`
- npm CLI installer: `@antfly/cli`

The CLI packages do not build Antfly from source. They repack the native Zig
runtime archives produced by the main release workflow.

`antfly` is the public database and inference CLI. It exposes `lite` file commands,
`inference` model commands and serving, and database server commands.
Remote client commands support [CLI agent mode](cli-agent-mode.md) for compact
results, display budgets, explicit completeness, and structured diagnostics.

`libantfly` is the embedding library; the embedded language packages install
no CLI commands. All first-party products use Apache-2.0.

The native Zig runtime archives are also the distribution vehicle for Antfly
Lite's C ABI. Each archive contains:

```text
antfly
share/
lib/
include/antfly.h
README.md
LICENSE
```

`lib/` contains the platform-specific `libantfly` shared library. Language
bindings that embed Lite, including the Go, Python, Rust, and TypeScript Lite
bindings, link against
that library and include `include/antfly.h`.

When built with `-Dapple-providers=true`, macOS archives also include
`lib/libantfly-apple.dylib`. This optional, ad-hoc-signed Swift bridge is loaded
on demand on macOS 26+; it is not a launch dependency of the CLI or `libantfly`.
The archive builder accepts `--apple-providers true` and checks that the sidecar
is present. Default release builds keep the option disabled. Python/npm copies
and Homebrew installs preserve the complete `lib/` directory, including the
sidecar. Sign it along with the other native binaries when applying a
production signing identity.

CLI discovery supports both the archive-root executable and the installed
`bin/antfly` layout. Lite resolves the sidecar relative to the loaded `libantfly`
image, independently of the embedding application's location. Keep the two
libraries together when moving an installation; a custom host may explicitly
set the absolute `ANTFLY_APPLE_BRIDGE_PATH` before launch.

The Python, npm, and Homebrew CLI installer packages preserve the same Lite C
ABI files from the native archive. Consumers that need embedded Lite can install
one of those packages or unpack the native runtime archive, then point their
language binding at the packaged `libantfly` library. The Go `embedded`
module carries a matching header copy for standalone builds, but the release
packages and archives also keep `include/antfly.h` available for direct C
consumers.

The shell installer uses `/usr/local` for root installs and `$HOME/.local` for
user installs. It places the executable in `bin/antfly`, the native libraries
and adjusted pkg-config metadata in `lib/antfly`, the C header in
`include/antfly.h`, and dashboard assets in `share/antfly/antfarm`. All of these
participate in the same install/rollback transaction. Updating the dashboard
replaces only its owned `antfarm` directory, preserving sibling runtime versions
or other data under `share/antfly`.

For a user install, compile a C consumer with:

```sh
export PKG_CONFIG_PATH="$HOME/.local/lib/antfly/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
cc example.c -o example $(pkg-config --cflags --libs libantfly)
```

The installed pkg-config file describes this layout; archive metadata retains
the archive's own prefix-relative `lib` and `include` paths.

## Connecting to the Antfly API

Set `ANTFLY_TLS_KEY_EXCHANGE` for native CLI requests to your Antfly server.
The setting applies to remote client commands such as `sql` and `internal
store-root enroll`, as well as `lite promote`, online `storage migrate`, and
remote `standby` administration.

| Value | Connection policy |
| --- | --- |
| `hybrid_on_tls` (default) | Allows explicit HTTP. HTTPS requires TLS 1.3 with X25519MLKEM768 or SecP384r1MLKEM1024. |
| `prefer_hybrid` | Allows explicit HTTP. HTTPS requires TLS 1.3, offers the hybrid groups first and accepts a classical group. |
| `compatible` | Permits HTTP, classical TLS key exchange, and TLS 1.2. |
| `require_hybrid` | Requires HTTPS and TLS 1.3 with X25519MLKEM768 or SecP384r1MLKEM1024. |
| `require_mlkem1024` | Requires HTTPS and TLS 1.3 with SecP384r1MLKEM1024. |
| `require_mlkem1024_mldsa87` | Also requires ML-DSA-87 server authentication. Install the directly issuing ML-DSA-87 CA in the local trust bundle. |

This command requires SecP384r1MLKEM1024 for a SQL request.

```sh
ANTFLY_TLS_KEY_EXCHANGE=require_mlkem1024 ANTFLY_URL=https://db.example.org antfly sql --statement 'SELECT 1'
```

Set `ANTFLY_TLS_CA_FILE` to the absolute path to a PEM bundle to replace
the client's system trust roots for these commands. Use it for a private
issuing CA or an isolated recovery environment.

The client rejects redirects from HTTPS to HTTP.
A strict client fails if the endpoint cannot negotiate the required group.
An empty or unrecognized setting fails client initialization.

### Mutual TLS between a relay and the database sidecar

For a deployment using the repository's HAProxy configurations, set
`ANTFLY_PQ_CLIENT_CA` on the sidecar (`devops/haproxy/antfly-pq.cfg`) to a
dedicated ML-DSA-87 client CA bundle. Both HTTP and direct TLS pgwire then
require a trusted client certificate and an ML-DSA-87 client signature.
Use `ANTFLY_PQ_TLS_GROUP=SecP384r1MLKEM1024` with the strict relay.

On the relay (`devops/haproxy/antfly-pq-relay.cfg`), set
`ANTFLY_PQ_UPSTREAM_CLIENT_PEM` to the protected PEM file containing the
relay's ML-DSA-87 client certificate and private key. Keep the upstream
server CA and hostname checks enabled. Without the sidecar CA setting,
the sidecar does not request a client certificate. The relay authenticates
as a service on this leg. Database users still need their own credentials.

To qualify this leg with `python3 -m scripts.recovery.transport`, add
`mutual_tls` to each applicable plan hop with a single field,
`client_spki_sha256`, containing the lowercase SHA-256 hex digest of the
client leaf's DER SubjectPublicKeyInfo. Supply the following fields in
the corresponding observation's `mutual_tls` object.

| Field | Required evidence |
| --- | --- |
| `client_spki_sha256` | The matching key fingerprint observed by the server |
| `client_signature` | `ML-DSA-87` on the accepted handshake |
| `client_verified`, `client_chain_mldsa87` | Both true after independent chain verification |
| `missing_certificate_rejected`, `classical_client_signature_rejected` | Both true after rejection tests on the same listener |

Use the oldest observation time across all controls. The offline verifier
compares operator-supplied evidence. A hop with no client pin or observations
makes no mutual TLS claim.

## Release Flow

1. Push a stable or RC Antfly tag, or manually dispatch the `Nightly request`
   workflow on the default branch. Both entry points emit only an untrusted
   request. A `workflow_run` controller loaded from the default branch validates
   that request and calls the same read-only reusable artifact build at its
   exact controller commit.
2. The reusable CLI packaging workflow consumes the native GitHub Actions
   artifacts from that same build and builds all npm tarballs and Python wheels
   once.
3. The workflow records their hashes, source commit, npm version, and PEP 440
   Python version in `cli-snapshot.json`. The tag and manual-request workflows
   have read-only permissions and stop after uploading their request; the
   default-branch build controller uploads the runtime archives, CLI snapshot,
   and release identity as Actions artifacts.
4. GitHub Release assets and versioned object-storage objects are immutable:
   the default-branch promotion workflow combines the build outputs into a
   schema-versioned `artifacts.json` ledger whose entries belong to explicit
   `runtime`, `cli`, or `support` scopes, verifies it, and attests every exact
   payload file. Retries accept an existing object only when its digest matches.
   Object storage also retains content-addressed objects under
   `sha256/<digest>/`.
5. GitHub starts that promotion through `workflow_run`, so the privileged code
   is always loaded from the default branch. The controller verifies the
   source commit's declared build-contract schema and consumes its immutable
   `ReleaseSpec`, which records the source commit and the default-branch
   controller that built the artifacts. Promotion records a second, distinct
   `promotion_controller_commit`; every privileged job checks out that one
   workflow revision. The controller then verifies the
   complete release bundle before promoting its CLI scope to policy-selected
   package registries, its
   GNU runtime scope to the single container image, and stable archives to
   Homebrew. The controller first performs a read-only channel precedence
   preflight. Container images are built under run-scoped staging tags,
   resolved to OCI digests, bound once to permanent ledger-addressed records,
   and retained by ledger aliases in GAR and GHCR. A single read-only gate then
   checks all immutable PyPI, npm, and OCI destinations and requires a
   successfully prepared Homebrew input before the complete digest-bound
   identity is reserved in the channel journal. Semantic
   version tags are create-or-verify and cannot move to another digest; only
   channel tags are mutable. Every copy reads from a digest-pinned source and
   is verified afterward.
   The channel resolver alone interprets release syntax and emits exact npm,
   Python, and container registry versions. The promotion controller binds them
   to the digest-verified ledger, and every downstream check and publisher
   consumes those sealed projections, including legacy recovery, rather than
   parsing the release tag again.
   npm `latest` or `next` when enabled, plus the channel's container and R2
   aliases and policy-selected GitHub visibility, are committed through
   compare-and-swap channel transactions. npm, PyPI, and Homebrew are omitted for
   nightlies. Immediately before committing the journal, the controller reads
   back every configured projection: all npm dist-tags, the exact PyPI file set
   when enabled, Homebrew when enabled, the R2 alias, GitHub publication mode,
   and all GAR/GHCR version and channel tags. Any missing or divergent
   projection leaves the transaction pending for exact retry.
   R2 channels do not mirror a mutable copy of the release payload. They own an
   exact metadata pointer; stable additionally owns a small controller-defined
   bootstrap at `latest/install.sh` that resolves the pointer and delegates to
   the immutable, versioned installer. Legacy alias objects are removed before
   the metadata pointer moves.
   When enabled, npm additionally verifies the requested dist-tag, so retries cannot conceal
   content or channel drift. Recovery restores the permanently recorded digest
   from either retention registry and fails if both copies are gone. It never
   rebuilds a permanently recorded container identity.
   Container assembly uses promotion-controller-owned Docker and
   Cloud Build inputs plus the verified GNU archives; it never executes release
   tooling from `source_commit`.
   Native archives remain available under
   `https://releases.antfly.io/antfly/<version>/` for direct installation.

Registry publication is selected by `scripts/release/channels.json`, not by
the presence of built packages or a GitHub Release. The current policy publishes
stable CLI releases to npm and Homebrew, but disables PyPI publication for every
channel. RC/alpha/beta (`next`) releases publish GitHub prerelease assets,
versioned object-storage payloads, and container images without publishing to
npm or PyPI. Nightlies build and ledger-verify the same CLI packages, but publish
only the object-storage payload and container image. Old npm `next` tags and
previous PyPI versions therefore do not identify the current prerelease.

The release workflow retains conditional npm/PyPI publishing and verification
steps for channels that enable them. Changing registry destinations requires a
reviewed channel-policy change; a successful promotion with those jobs skipped
is expected when the policy disables them.

Release-object retention is journal-aware. Stable releases are permanent;
nightlies are retained for 30 days or for the newest 10 snapshots, whichever
keeps more; and RC/alpha/beta artifacts remain until 90 days after the matching
stable release's immutable completion receipt. Merely uploading stable bytes or
creating a draft does not start that clock. Pending cleanup releases do not
consume newest-nightly retention slots unless they are channel-protected.
Channel `current` and `pending` identities always override those windows.
`Release object retention` emits a read-only plan every Monday. A manual dispatch with `apply=true`, protected by the
`release-promotion` environment, completes before the short release/GC lock is
acquired. The apply phase recomputes the plan, verifies that no channel still
reaches an expired container digest, removes its GAR and GHCR images, checks
that channel journals and aliases did not change, and only then removes version
objects, unshared content-addressed objects, and their R2 container-identity
record. Compact completion receipts remain as permanent audit history.

A release prefix without `artifacts.json` is retained and reported as
`missing-artifact-manifest`. It does not stop retention of other version
prefixes. Because its shared artifact and container references are unknown,
shared-object and container sweeping remains disabled until the manifest is
repaired or the prefix is explicitly removed. Expired releases retain their
`artifacts.json` commit markers while this cleanup is blocked, so later runs can
still discover and collect their shared artifacts and container identities;
other expired version-prefix objects can be removed immediately. Before any R2
deletion, apply persists a pending-cleanup record under `antfly/gc-pending/` for
every expired manifested release, bound to its manifest digest, including when
shared sweeping is enabled. Ordinary scheduled GC honors that expiration even
if it was originally selected with the explicit dev-cleanup flag. Current and pending
channel identities still take precedence. Cleanup records are removed after
version manifests, so an interrupted deletion preserves the decision for a
retry. Malformed
existing manifests and missing manifests bound to a channel journal’s ledger
digest still stop
planning. Legacy aliases without a ledger digest protect their version prefixes
even when the manifest is absent.

For an explicit cleanup of dev releases, dispatch `Release object retention`
with `delete_dev_releases=true`. This selects only unprotected dev prereleases,
including legacy tags such as `v0.0.0-dev22`, and leaves other release tags out
of the deletion set. Channel current and pending identities remain protected.
Use `apply=false` to inspect the plan first; `apply=true` uses the same protected
approval, fresh-plan comparison, and release-storage lock as ordinary retention.
The CLI equivalent for planning is `release_gc.py --delete-dev-releases` with
the usual endpoint and output arguments.

For recovery, send the same repository dispatch with an existing release tag
and the SHA-256 of its `artifacts.json` asset:

```sh
gh api --method POST repos/antflydb/antfly/dispatches \
  -f event_type=promote-cli-release \
  -f 'client_payload[version]=v0.2.0' \
  -f 'client_payload[ledger_sha256]=<64-character-sha256>'
```

Recovery tries the channel's policy-ordered immutable mirrors (GitHub Release,
then R2 for stable and next; R2 for nightly) and accepts one only after the
supplied ledger digest and exact ledger-member set verify. It then verifies every
GitHub attestation against the expected release-workflow signer, tag ref,
repository, and source-commit digest and promotes those exact bytes. It never
checks out operator-selected source to rebuild or publish registry artifacts.
When R2 supplies a stable or next payload, recovery restores missing or corrupt
GitHub assets and removes unledgered assets only after the supplied ledger,
complete payload, and provenance attestations verify. Recovery may also repair
object-storage, PyPI, and container version aliases for a saved release, but npm `latest`/`next` and
stable Homebrew, container, object-storage,
and GitHub `latest` channels move only forward. An interrupted promotion leaves
a journaled pending identity and only that exact tag, source commit,
release-ledger digest, and container digest may resume it. A published GitHub
release is never changed back to draft.

The cancelled v0.2.4 stable promotion is a one-time exception because its
reservation succeeded before any publication job ran. The manually dispatched
`Abort unpublished v0.2.4 promotion` workflow checks the cancelled run, draft
GitHub release, absent npm and PyPI versions, and unchanged stable projections.
It also requires every other release-promotion run to be complete.
Its apply job repeats those checks under the release storage lock after
`release-promotion` environment approval, then conditionally clears only the
exact v0.2.4 reservation. The journal retains an abort record that prevents
v0.2.4 from being reserved again. Never use this workflow for a partially
published release.

Nightly recovery uses the general channel event because nightlies deliberately
have no GitHub Release. Supply its exact source commit and ledger digest; the
controller restores the immutable versioned payload from R2 before running the
same attestation and ledger checks:

```sh
gh api --method POST repos/antflydb/antfly/dispatches \
  -f event_type=promote-release-channel \
  -f 'client_payload[channel]=nightly' \
  -f 'client_payload[version]=v0.0.0-dev.<run-id>' \
  -f 'client_payload[commit]=<40-character-source-commit>' \
  -f 'client_payload[ledger_sha256]=<64-character-sha256>'
```

The channel contract is centralized in `scripts/release/channels.json` rather
than encoded as version-string tests throughout the workflows. The same policy
owns each channel's publication destinations and object-retention rule.
`scripts/release/test.sh` is the canonical local and CI suite for packaging,
installer, registry, recovery, and release-workflow contracts; it discovers all
`test_*.py` modules under both `scripts/packaging` and `scripts/release`.
`make release-scripting-test` is a convenience wrapper for the same script.
The reusable `.github/workflows/cli-package.yml` workflow only builds the
original snapshot and cannot be dispatched directly; both trusted publication
jobs remain in the top-level release workflow. The `pypi` and `npm` GitHub
environments admit the CLI promotion only from the `main` branch, which is the
ref used by `repository_dispatch` runs. Typed `v*` tag rules preserve releases
made before this transition, and separate typed tag rules preserve the existing
Python and TypeScript SDK publishers. None of those tag patterns admits a
similarly named branch. Both environments require approval from a repository
administrator and prevent the triggering administrator from approving their
own deployment.

Promotion uses no workflow-wide concurrency lock. Immutable R2 sealing and the
journal reservation share a short job-level lock with retention; protected
environment waits do not hold it. The R2 journal is the durable per-channel
transaction boundary after reservation, so an interrupted npm or PyPI approval
wait preserves one exact resumable identity while unrelated channels and GC
continue. The container approval is completed during preflight, and container,
object-storage, GitHub, and completion jobs do not wait on another environment
after the journal is reserved.

Container staging writes only digest-addressed candidates and therefore runs
before approval without selecting a public alias. `release-promotion` is used
exactly once, by the preflight job, as the main-only human gate before the
transaction is reserved. The separate `container-publish` environment remains
tag-only for legacy runtime publishers. Their required reviewers and
allowed refs are declared in `scripts/release/github-environments.json`. Both
release preflight and GC planning compare the live environments with that
contract. Apply an intentional configuration change with `python3
scripts/release/github_environment.py apply --repository antflydb/antfly` using
a repository-administrator GitHub token.

Release retention plans are approval artifacts, not advisory previews. Their
canonical SHA-256 covers policy, retained and expired identities, R2 keys,
pending-cleanup record writes, container digests, and per-ledger container
records. Apply recomputes under the
release-storage lock and aborts unless that contract is unchanged. Container
records are collected independently from their shared OCI digest, while a new
release missing its required record is retained for repair.

Linux releases have two libc variants. The unsuffixed archive is the portable,
CPU-only musl build used by musl hosts and direct portable downloads. The
`_gnu` archive is the glibc build used for glibc hosts and runtime-loaded
integrations:

| Consumer | Linux archive | Reason |
| --- | --- | --- |
| `scripts/install.sh` | auto-detected | `_gnu` on glibc 2.28+; musl on older glibc, musl, or unknown Linux |
| Direct portable archive downloads | musl (unsuffixed) | Portable standalone CLI |
| Python `manylinux` wheels | `_gnu` | glibc-compatible executable and C ABI library |
| npm Linux platform packages | `_gnu` | The supported Node.js 24 runtime and npm packages use glibc 2.28+ |
| Homebrew on Linux | `_gnu` | Linuxbrew runs on glibc and installs `libantfly.so` |
| Container images | `_gnu` | CUDA, PJRT/XLA, and other host plugins use the glibc ABI |

The release workflow publishes these native archives:

```text
antfly_<version>_Darwin_arm64.tar.gz
antfly_<version>_Linux_arm64.tar.gz
antfly_<version>_Linux_arm64_gnu.tar.gz
antfly_<version>_Linux_x86_64.tar.gz
antfly_<version>_Linux_x86_64_gnu.tar.gz
```

The packaging script consumes the Darwin archive and GNU archive for each Linux
architecture. Python wheels and npm packages both use the GNU archives. The
portable musl archives remain release assets for direct downloads and the shell
installer, but are not repackaged for Python or npm. The GNU targets pin glibc
2.28 to match the wheel platform tag and supported Node.js runtime, keeping that
compatibility floor stable across Zig upgrades. All archives include
`include/antfly.h` and the platform library under `lib/`;
`scripts/packaging/build_zig_release_archive.sh` builds the runtime and then the
`capi` target into the same archive prefix. GNU Linux archives compile in the
CUDA and PJRT/XLA backends, which discover their driver or plugin at runtime and
remain usable on CPU-only glibc hosts. PJRT/XLA use still requires a compatible
plugin supplied by the runtime environment.

The shell installer reads the glibc version with `getconf` and selects the GNU
archive only when the host meets its 2.28 compatibility floor. Older glibc,
musl, and unknown Linux libc environments use the portable musl archive. Set
`ANTFLY_LIBC=gnu` or `ANTFLY_LIBC=musl` to override selection, for example when
preparing an installation for a different host. In automatic mode it also
falls back to musl when an older release does not provide a GNU archive.

Prerelease npm package artifacts use the release version directly. Python
wheels use PEP 440 equivalents, for example `v<version>-rc.1` becomes `<version>rc1`.
Registry publication and npm dist-tags follow the channel policy described in
[Release Flow](#release-flow); a built artifact's version does not imply that
the package was published.

It creates:

```text
dist/cli-packages/python/antfly_cli-<version>-py3-none-macosx_11_0_arm64.whl
dist/cli-packages/python/antfly_cli-<version>-py3-none-manylinux_2_28_aarch64.whl
dist/cli-packages/python/antfly_cli-<version>-py3-none-manylinux_2_28_x86_64.whl
```

and populates npm platform packages:

```text
@antfly/cli-darwin-arm64
@antfly/cli-linux-arm64
@antfly/cli-linux-x64
```

The existing unsuffixed Linux package names now contain the GNU builds and
declare `libc: glibc`; no additional npm packages need to be bootstrapped. This
is an explicit compatibility change from versions that placed musl builds in
those packages. Alpine and other musl users should install via `install.sh`.
The top-level `@antfly/cli` package exposes the `antfly` bin and selects the
package matching the host OS and CPU, while rejecting musl with that migration
guidance.

The main release workflow is the sole npm trusted publisher. Platform packages
publish first and the top-level selector publishes last. Each publish skips an
exact version only when the registry integrity matches the local tarball,
allowing a partially completed release to be retried safely without hiding
content drift or creating a selector whose platform package is absent.
