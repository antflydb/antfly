# Release Design

This repo releases the native Zig runtime, CLI installer packages, container
image, and SDKs from tags. The intended long-term shape is that each supported
OS, architecture, and libc ABI is built once and every downstream channel
consumes those same archives.

## Main-line package versions

`main` prepares the 0.4 release line. First-party TypeScript packages, Python
distributions, Rust crates, and the Zig runtime/embedded/inference package
manifests use `0.4.0`, including their workspace dependency requirements,
lockfile entries, Python runtime versions, and browser-runtime compatibility
metadata. Keep patch fixes and 0.3 package releases on `v0.3.x`.

These source versions do not publish anything on merge. SDK and JavaScript
library tags remain independent release triggers. Go modules carry their
versions in tags rather than a package manifest. Native CLI and embedded
packaging still stamps the selected server release version into its package
snapshots, so RC, nightly, and maintenance artifacts retain their exact release
identity. `grepaf` keeps its independent release/version mechanism.

## SDK releases

The core SDKs use independent tags: `go/pkg/sdk/vX.Y.Z`,
`ts/antfly/sdk/vX.Y.Z`, `py/antfly/sdk/vX.Y.Z`, and `rs/antfly/sdk/vX.Y.Z`.
Before tagging, update the TypeScript, Python, and Rust package versions and
their lockfiles and workspace consumers. Python's public `__version__` must
match its distribution version. Go releases need only the module tag.
The TypeScript and Python tags trigger their existing registry workflows.

After pushing a Rust SDK tag, dispatch its dedicated publisher from `main`:

```sh
gh workflow run rust-sdk-release.yml --ref main -f tag_name=rs/antfly/sdk/v0.4.0
```

The controller checks the tag's package version and ancestry on its configured
release-line branch (`v0.3.x` for 0.3 SDK patches; `main` for 0.4). Its read-only
job tests and packages the SDK, verifies the bundled OpenAPI spec, and seals the
crate with source commit, size, and digest. The protected `crates-io` job uploads
those exact bytes without running Cargo or source build scripts with credentials.
Re-run failed jobs on the same run to reuse the sealed crate. Existing registry
versions are skipped only when their checksums match; conflicts fail closed.
Configure `antfly-sdk`'s crates.io trusted publisher for `antflydb/antfly`,
workflow `rust-sdk-release.yml`, environment `crates-io` before publication.

## Independent grepaf releases

`grepaf` uses its own tags, versions and GitHub Releases:
`grepaf/vX.Y.Z` for stable versions and
`grepaf/vX.Y.Z-{alpha,beta,rc}.N` for prereleases. These tags publish the
standalone CLI independently of the Antfly server and embedded library.
The runtime archives exclude both `grepaf` and its former name `antfly-grep`,
including their standalone completions, manuals and schemas.
Previously published prereleases keep their original tags and archive names.

To request a release after these workflows have merged to `main`:

```sh
git fetch origin main
git tag -a grepaf/v0.1.0-rc.1 origin/main -m 'grepaf 0.1.0-rc.1'
git push origin refs/tags/grepaf/v0.1.0-rc.1
```

The read-only `grep-release-request.yml` workflow emits a tag request. The
`grep-release.yml` controller runs from the default branch, validates the actual
tag event and source ancestry on `main`, and pins all release tools to its own
commit. Archive builds have only repository read permission and the existing
bucket-scoped dependency reader; they fetch verified Zig sources from GCS.
Only the final publication job has repository write permission, behind the
existing `release-promotion` environment approval.

Each release builds five standalone archives, named
`grepaf_<version>_<OS>_<arch>[_gnu].tar.gz`: Linux x86-64/ARM64 in portable
musl and glibc 2.28+ variants, plus macOS 15+ ARM64. Every archive is installed
and executed on its native architecture before publication. Qualification checks
its independent version, help output, a matching search, a nonmatching search's
exit status, and installed manpage/completion/schema files. GNU builds support
optional dynamically loaded local inference; portable musl builds do not.

A complete release contains those five archives, `grepaf-release.json` (source,
controller, build identity and per-platform digests), and `SHA256SUMS`. Publication
requires the exact platform set and verified checksums. Existing release assets
are verified and never overwritten. Publication reconciles server state after
upload errors and retries transient failures up to three times, uploading only
missing files. Only empty, unfinished `starter` assets on a validated draft are
removed before retry; uploaded assets and published releases are never deleted.
Permission failures and conflicting digests fail immediately. After retry
exhaustion, use Re-run failed jobs on the same workflow run. A moved tag, changed
control policy or different release bytes fail closed. Grep releases explicitly disable GitHub's repository-wide Latest marker,
so Antfly's existing stable install channel is unaffected. Grep publication does
not publish Antfly npm/PyPI packages, containers, Homebrew formulas or docs.

Users download from the corresponding namespaced GitHub Release, verify their
archive's matching entry in `SHA256SUMS` with `sha256sum --check` (or
`shasum -a 256 --check`; see the grep README for a single-archive example), extract their
platform archive, and run `./install.sh --prefix "$HOME/.local"`. The installer
copies only grep and its supporting assets; no Antfly server or libantfly is
required. Add the selected prefix's `bin` directory to `PATH`.

### Native Apple providers in Mac archives

Source build contract 7 enables Vision OCR, speech transcription, and generation
as one default macOS capability. The ARM64 Swift bridge and its metadata are
committed under `zig/lib/apple_native/prebuilt/arm64`. Existing Linux cross-build
jobs verify its source hash, binary hash, architecture and ABI, then include it
in both server and embedded archives. No Mac CI builder is needed. `make generate` rebuilds the
bridge on Apple Silicon Macs; `make apple-bridge-generate` runs only that step.
Commit the binary
and metadata together (commands in the Apple provider guide).
Older source contracts keep their previous packaging behavior.

The CLI and library retain their macOS 15 deployment target. The bridge is lazy
loaded only on macOS 26+, and actual model/locale/Apple Intelligence readiness
remains independent of build inclusion. `-Dapple-providers=false` disables OCR,
transcription and generation together; `-Dapple-ocr` is no longer a separate knob.
See the [Apple provider guide](docs/guides/providers/apple.mdx).

## Independent dictation app releases

The macOS dictation app has independent `dictation/vX.Y.Z` and
`dictation/vX.Y.Z-{beta,rc}.N` tags. Its default-branch controller builds a
Apple Silicon app with a pinned, released ARM64 Antfly runtime, without
compiling the server or exposing credentials, then uses a protected `dictation-release`
environment for Developer ID signing, notarization, and signed Sparkle updates.
Publication consumes the exact signed artifact and advances stable/beta feeds
on `releases.antfly.io/antfly-dictation` after immutable R2 downloads exist.
App updates replace the bundled runtime but do not update user-selected external
servers, model weights, or the repository-wide Latest release. See
[dictation updates and release setup](examples/dictation/UPDATES.md).


## Release Artifacts

The archive workflow retains a separate `release-symbols-<platform artifact name>`
Actions artifact for each server build. Current releases compile both server
and embedded library with `-Dstrip=true`. The server's final link produces
a private `antfly.map` containing live function ranges. The archive builder rejects
`--strip false`. Only controller replays of historical sources without map
support retain the original unstripped server and strip the shipping copy.

Verify the extracted server against `antfly.sha256` before resolving addresses.
On macOS also match `uuid.txt` to the image UUID in the crash report.
Subtract the image slide from the runtime PC to get the link-time PC.
For a fixed-address ELF executable use the reported PC directly. From
the repository root, run the following with the link-time PC in hex.

```sh
python3 zig/tools/server_link_map.py /path/to/antfly.map 0x1008c376c
```

The map uses hexadecimal start and exclusive end addresses followed by the
function or section name. Lookup reports the name and byte offset. Optimized
or inlined functions can share code, and some code has no named range.
The map cannot recover source lines or inlined frames.

The retention window is 90 days for stable builds and 14 days otherwise.
The symbol files stay outside package archives and release assets.

The canonical Zig runtime artifacts are tarballs named:

- `antfly_<version>_Darwin_arm64.tar.gz`
- `antfly_<version>_Linux_arm64.tar.gz`
- `antfly_<version>_Linux_arm64_gnu.tar.gz`
- `antfly_<version>_Linux_x86_64.tar.gz`
- `antfly_<version>_Linux_x86_64_gnu.tar.gz`

Each server archive has this root layout:

```text
antfly
completions/
share/
lib/
include/antfly.h
README.md
LICENSE
THIRD_PARTY_NOTICES.md
```

For each platform, the Apache runtime is distributed as
`antfly-embedded_<version>_<OS>_<arch>[_gnu].tar.gz`. It contains `libantfly`, `include/antfly.h`, pkg-config metadata, runtime files
and notices, with no CLI or worker. The `antfly` archive provides the public
CLI, including `antfly lite`, `antfly inference`, and database serving. All
first-party code is Apache-2.0; third-party components retain their notices.

Build contract schema 6 declares `server` and `embedded`, uses Apache licensing
for both, and makes the embedded archive library-only. Schema 5 retains its
combined CLI/library archive layout and pkg-config metadata. Schema 3 retains
the original combined archive/package contract. Schema 1 retains the
historical server-only layout; schema 2 retains separate Lite and inference
archives. The controller follows the immutable source contract and full-profile promotion
requires every declared runtime archive for each supported platform.

Schemas 5 and 6 both require the independently fetchable Apache Zig source
artifact. The controller resolves `embedded_zig_source` from the validated
source contract in `validate_source_contract.py`; artifact building, promotion
download, and payload assembly use that capability so their requirements stay
consistent. The provenance and artifact-ledger schemas are separate from the
source build-contract schema and do not change when its artifact layout evolves.

`.github/workflows/embedded-package.yml` assembles Python wheels and npm packages
from the embedded archives, bundling only the native library. Prebuilt language
packages cover Linux x86-64/ARM64 (glibc 2.28+) and macOS ARM64; the native
archive matrix is separate. Go/Rust/C use `lib/pkgconfig/libantfly.pc`.
Embedded package assembly runs the source commit's packaging script in a detached
worktree at `dist/embedded-package-source`, preserving the active workspace's
manifests and frozen pnpm lockfile. This also preserves older source commits'
packaging-script contract. Binding checks use the staged native library and the
workflow copies their TypeScript build into the staged wrapper before packing.
The Homebrew C smoke test checks the installed library against
`ANTFLY_ABI_VERSION` and the open-options layout in its installed header.
`.github/workflows/embedded-release-publish.yml` automatically publishes embedded
packages to npm, PyPI, and crates.io after a successful registry-enabled stable
build, including maintenance stable channels such as `v0-3`. Snapshot retention
and publication share the policy-derived `publish_embedded` capability;
prereleases and nightlies do not retain registry publication inputs.
The build-completion event validates source identity and dispatches the publisher
on `main`; registry credentials are issued only to the dispatched run, since
crates.io rejects `workflow_run` tokens.
Nightlies retain artifacts without registry publication. Manual dispatch with
the immutable tag and successful build run is the retry path. Rust crates are
packaged from that source commit, stamped with the release version, verified,
and published sys-first with an exact dependency. Existing versions must match
the sealed package checksums before they can be skipped on retry. Go and Rust link
`libantfly` from an embedded archive or local build. See
[licensing maintenance](docs/reference/licensing.md) for trusted publisher setup.
Registry ownership and all three trusted-publisher configurations are described
in [registry publishing setup](docs/reference/registry-publishing.md).

### Recovering an omitted embedded package snapshot

A failed publisher cannot recover a snapshot that its successful native build
never uploaded. After the controller fix has merged, start a fresh dispatch on
`main`; rerunning an older failed workflow keeps its original workflow code.
For example, recover the v0.3.4 package snapshot from its successful build:

```sh
gh workflow run embedded-release-publish.yml --ref main \
  -f tag_name=v0.3.4 -f build_run_id=45557564757 \
  -f rebuild_snapshot=true
```

Recovery is explicit and defaults off. The read-only admission job authenticates
the original successful controller, immutable release request, tag, source
commit, and release-line ancestry. A packaging job with only read access to
repository contents and Actions artifacts downloads
that build's existing native archives, checks out its pinned source, rebuilds
only wheels/npm packages, qualifies the bindings, and uploads a new sealed
snapshot in the recovery run. It does not rebuild native archives or move tags.
The verification job checks snapshot hashes, licenses, native-archive equivalence,
and registry preflight before any registry publisher starts. All registry
approval gates remain in place; existing versions must still match their sealed
checksums. Normal retries continue to consume the original retained snapshot.

### Prerelease build profile

New alpha, beta, and RC builds use the explicit `prerelease` build profile.
They build Antfly executable and libantfly native library archives for GNU
Linux x86-64 and ARM64 (glibc 2.28+) and macOS ARM64: six native archives across
three targets. The Linux Antfly archives feed the two-architecture container
image; libantfly archives remain available for embedded-consumer qualification.
Prereleases skip portable musl targets, embedded Zig source assembly, CLI npm
snapshots, and embedded registry package assembly.

Stable releases (including maintenance patches) and nightlies use `full`: all
five native targets, the source-declared runtime products, and their existing
package qualification. Stable qualification must complete for that full set at
the final stable source commit, even when an RC at the same commit passed.

The build controller records the profile and selected platform inventory in
`release-spec.json`, metadata, and the immutable ledger. Recovery uses that
sealed inventory rather than recalculating it from the current platform policy. Payload assembly and verification require the exact
profile archive set and reject missing GNU/Mac archives or unexpected package
snapshots. Promotion and recovery omit the CLI scope only for a recorded
`prerelease` profile. Historical specs and ledgers without a profile keep their
original full-build behavior; they are never reinterpreted from their tag.
The installer checks the published checksum list before selecting a download
or musl fallback, so GNU-only releases give an explicit compatibility error on
unsupported Linux systems without requesting absent musl archives.

The active build and promotion controllers run from `main`, including for
`v0.3.x` RCs. Merge the main controller PR before relying on the maintenance
backport; the backport keeps source-side tooling and installers consistent.

Linux has an explicit two-ABI contract:

- Unsuffixed archives are portable musl builds. They remain CPU-only and are
  used on musl, glibc older than 2.28, and unknown Linux libc environments.
- `_gnu` archives target glibc 2.28 and include the runtime-loaded CUDA and
  PJRT/XLA integrations. Containers, Linux Homebrew, and Python manylinux wheels
  consume these archives.

The npm CLI publishes only GNU Linux packages under the existing unsuffixed npm
package names. Its supported Node.js 24 runtime has the same glibc 2.28 floor as
the GNU archive. The standalone shell installer still checks the glibc version
and falls back to the portable musl archive when the GNU compatibility floor is
not met.

Zig source consumers receive `antfly-embedded-source_<version>.tar.gz`, its
`.zig-hash`, and `embedded-zig-source.json`. The package has a public
`build.zig.zon` and bundles the Apache build/dependency closure, source
manifest, and notices; it excludes server implementations. The artifact builder
packages the immutable source commit and computes its Zig hash with the pinned
compiler. Promotion requires matching commit/version provenance and digests;
development packages made with `--working-tree` cannot be promoted. The source
archive is included in the checksum ledger and runtime publication scope.
Schema 4 retains the native pkg-config shape without this source artifact.

All release targets use `fast` optimization. Linux amd64 and GNU arm64 build on their
native Linux architectures; portable musl arm64 and macOS arm64 cross-compile
from the amd64 Linux runner. The macOS build uses the pinned cross-compilation
SDK and enables Metal and Accelerate.

Release archive jobs prepare pinned Zig source dependencies from the private
GCS mirror using the controller's authenticated preparation action. Preparation
and the server/embedded builds share `.zig-cache/release-dependencies/global`;
release preparation requires the mirror and never falls back to upstream. Every
package is verified against the source inventory's Zig content hash. The
short-lived, bucket-scoped reader token is limited to preparation and is not
passed to the compiler.

## Pipeline Ownership

Release is split into an untrusted request plane, a default-branch artifact
plane, and a default-branch promotion plane. Code loaded from a tag or manually
selected workflow ref never controls a builder or receives publication
credentials.

1. `.github/workflows/antfly-release-build.yml` and
   `.github/workflows/antfly-nightly.yml` emit only an untrusted JSON request.
   They never call a builder. `.github/workflows/antfly-release-build-controller.yml`
   is loaded through `workflow_run` from the default branch. It requires tag
   requests to match the pushed tag and commit and to belong to the
   controller-selected release branch. Nightly requests must have been
   dispatched on the default branch. Before resolving either request, the
   controller also requires its release-line policy bundle to match one atomic
   snapshot of the current default branch.
2. The build controller pins its exact commit and calls
   `.github/workflows/antfly-artifact-build.yml`, the sole reusable artifact
   builder, from that same commit. The requested source commit supplies only
   the versioned builder inputs.
   The controller first requires that source to declare the supported
   `scripts/release/build-contract.json` schema and all required build paths.
   With read-only repository permission and keyless source-mirror read access
   limited to archive jobs, it builds the canonical Zig archives,
   calls `.github/workflows/cli-package.yml`, extracts `install.sh` and
   `openapi.yaml` directly from the selected Git commit, and uploads the native
   archives, CLI snapshot, commit-bound source snapshot, and
   canonical `ReleaseSpec` (source commit, trusted source branch and observed
   branch head, build-controller commit, channel, build contract, and all
   registry versions) as an Actions artifact. The
   workflow graph, nested reusable workflows, and controller-owned scripts all
   share that recorded build-controller identity.
3. Completion of the build controller triggers
   `.github/workflows/antfly-release.yml` through `workflow_run`. GitHub loads
   this privileged promotion workflow from the default branch. It checks the
   channel identity and source commit, combines the build outputs into one
   schema-versioned artifact ledger, verifies it, attests
   every payload file, and stores the exact bytes under immutable,
   content-addressed object-storage keys. Stable and next additionally stage
   those bytes on a draft GitHub Release; nightly deliberately does not create
   a GitHub Release.
4. The promotion controller separates the complete payload into
   ledger, runtime, and CLI scopes, and verifies source ancestry, attestations,
   exact scope membership, and every digest.
5. Policy-selected package registries, the Homebrew formula, and the single
   multi-architecture container image consume those verified scopes. Stable
   releases publish npm packages; RCs skip registry package assembly and
   publication. CLI PyPI publication is paused. Nightly
   builds verify the same package snapshot but publish it only to R2 and the container registries. The
   container publisher is callable
   only by this controller, checks out the recorded controller commit, and
   consumes the GNU runtime archives built from the source commit in step 2.
   Its Dockerfile, Cloud Build configuration, platform policy, and registry
   code are therefore controller-owned rather than source-provided. The
   controller read-only preflights channel precedence before building, resolves
   the multi-platform OCI digest, and atomically creates a permanent
   `antfly/container-identities/<ledger>.json` record before copying
   ledger-addressed retention aliases to GAR and GHCR. Recovery resolves that
   per-release record independently of the channel's current version, restores
   its digest from either registry, and fails if both copies are gone; it never
   rebuilds a recorded OCI identity. Semantic version tags are create-or-verify
   identities, while only channel tags are mutable aliases.
6. Mutable install channels are transactions. After the build, a single
   read-only gate verifies the configured PyPI file set, npm package versions
   and dist-tag, and every OCI version and architecture tag; it also requires
   the Homebrew input to be prepared successfully. The compare-and-swap
   transaction then reserves the complete ledger-and-container identity before
   any PyPI, npm, Homebrew, or public container-tag write, so a known precedence or
   immutable-identity collision cannot be discovered after publishing a
   registry version. `scripts/release/channels.json`
   is the canonical policy for global and maintenance channels: tag class,
   ordering rule, journal, package-registry eligibility, mutable aliases,
   GitHub visibility, and recovery source. Compare-and-swap journals in R2
   record each channel's `pending` and `current` release identity (tag, source
   commit, release-ledger digest, and OCI image digest). Build and preflight
   failures never create a pending transaction. After the commit boundary, a
   failed run must resume the same complete pending identity, and recovery
   cannot move a channel backward. Immediately before journal commit, the
   controller reads every policy-selected channel projection again and requires
   the enabled npm, PyPI, Homebrew, R2, GitHub release, GAR, and GHCR state to agree with the
   reserved identity. The journal is therefore a record of observed convergence,
   not merely an assertion that the publication steps ran.

The authenticated channel resolver is the only component that interprets
release-version syntax. It projects the accepted release identity into exact
npm, Python, and container registry versions. The controller requires those
projections to match the digest-verified release ledger, then exports the sealed
values. Preflight, publication, and final verification consume them verbatim;
they do not independently reinterpret canonical or legacy version spellings.

Channel bootstrap is fail-closed and happens exactly once. Before creating a
journal, the discovery controller reconciles every policy-selected,
version-bearing projection: all four npm packages when enabled, the R2 object alias, stable
GitHub `latest`, and the stable Homebrew formula. Missing projections may be
initialized, but present projections must name one identical release. After a
journal exists it is the channel authority and every present completed
projection must equal its `current` identity; a missing projection remains
repairable. While a transaction is pending, each projection may be missing,
`current`, or `pending`, which permits exact resumption without
accepting an unrelated or newer alias. Mutable mirrors are never used to
reconstruct history or silently override the journal. Only an explicit missing
release, package, dist-tag, object, or formula is empty state. Authentication,
rate-limit, malformed-response, and network failures stop promotion.
Container and npm operations use the typed adapters under
`scripts/release/registry/`. Registry lookups return only present or explicitly
missing; failures are a separate error path and can never authorize creation.
Container tags are copied only from digest-pinned sources and then
digest-verified through the same interface. Version tags reject an existing
different digest; channel tags may move only inside the channel transaction.
The permanent ledger-addressed record and OCI digest form the immutable
container identity. Final convergence is stricter than bootstrap: a missing
configured projection is a failed promotion, not empty state.

When enabled, npm platform packages publish before the top-level selector. Existing npm or
PyPI files are skipped only when their registry digest matches, and PyPI must
contain exactly the ledger-defined filename-to-digest set before channel
promotion can continue, so a partial publication is safe to retry without
hiding content drift or accepting untracked distributions. An existing npm
version is resumable only if its requested dist-tag also points to that exact
version; trusted-publishing recovery otherwise stops with an explicit dist-tag
repair requirement. Existing GitHub release assets are likewise accepted only
when byte-identical on the normal path. Recovery may replace a corrupt asset
only after the operator-supplied ledger digest, complete payload, and
provenance attestations all verify against the immutable R2 copy. GitHub
release visibility is also one-way: a retry may repair assets on a published
release but never returns it to draft state.

If a draft asset upload times out, the controller checks the full GitHub asset
listing for a completed upload with the expected SHA-256. If it cannot confirm
the upload, wait ten minutes and use **Re-run failed jobs** on the promotion.
The retry can remove a [GitHub `starter` placeholder](https://docs.github.com/en/rest/releases/assets#upload-a-release-asset)
only after rechecking the same unpublished draft, tag, commit and asset ID.
The placeholder must have no digest and be unchanged for at least ten minutes.
GitHub sometimes reports the requested archive size even for an unfinished
upload. The controller verifies all expected digests again before continuing.

Release promotion does not hold a workflow-wide GitHub concurrency lock.
Immutable R2 sealing and the journal `begin` operation each use the same short
job-level lock as retention, while the compare-and-swapped R2 journal is the
durable per-channel transaction coordinator between jobs. The
digest-addressed container candidate is staged without a deployment gate because
it cannot change a public alias. The single `release-promotion` preflight
approval happens after staging and before `begin`; the only waits
afterward are the npm and PyPI trusted-publisher environments required by those
registries. A wait or interrupted job leaves the exact pending identity
protected and resumable, without blocking retention or promotions for other
channels. Container aliases, object aliases, GitHub visibility, final
verification, and journal completion do not introduce additional approval
gates after the transaction starts.

Normal registry promotion is triggered by `workflow_run`; the explicit
`promote-release-channel` `repository_dispatch` event is the general recovery
path (`promote-cli-release` remains as a compatible stable/next event name).
Both entry points load the promotion workflow from the default branch rather
than an operator-selected ref. The `pypi` and `npm` environments admit this CLI
promotion from `main`; typed tag rules preserve pre-transition `v*` releases
and the existing SDK publishers without allowing similarly named branches.
Both environments require review with self-approval disabled. Recovery
requests include the exact `artifacts.json` SHA-256; the promotion verifies
that digest, its attestation, tag and source commit before granting either
registry job access. Stable and next recovery try the GitHub Release and then
the immutable R2 version prefix. Each source must independently contain exactly
the supplied ledger and every byte it names before it is accepted. If R2
repairs a missing or corrupt GitHub payload, the controller restores the
verified bytes and removes unledgered assets before publishing the release.
Nightly uses R2 as its only policy-selected source.

The deployment environments follow the versioned contract in
`scripts/release/github-environments.json`. `release-promotion` accepts only the
default `main` branch and protects release preflight plus retention approval;
`container-publish` accepts only the legacy runtime release tag pattern.
`crates-io` accepts only `main` for embedded Rust publication.
All three copy the required-reviewer set from the `npm` environment and prevent
self-review. Release preflight and retention planning audit the live GitHub
configuration before any mutable or destructive operation. An administrator
applies intentional contract changes with:

```bash
python3 scripts/release/github_environment.py apply \
  --repository antflydb/antfly
```

`.github/workflows/antfly-container.yml` has only a `workflow_call` entry point.
It accepts only the default-branch promotion controller's normal `workflow_run`
or recovery dispatch events, rechecks source ancestry and the release-ledger
digest, and consumes the verified GNU archives. Cloud Build uses an immutable
source-commit-and-ledger-addressed artifact URI and has no mutable or
ABI-ambiguous default input.

Temporary run-scoped container tags are build staging only. A
`release-ledger-<ledger digest>` tag in both GAR and GHCR retains the digest
bound by the permanent per-release record; either copy can repair the other by
digest. If both are lost, recovery fails explicitly instead of trying to
reproduce bytes from mutable package repositories or build tools. Version tags
are immutable after their first publication, while channel tags remain
transaction-controlled aliases. Registry retention may remove
run-scoped staging tags after the release. There is deliberately no automatic
rollback entry point for mutable channels. A
rollback requires a separately reviewed administrative change to the channel
journal and aliases, rather than disguising an old-release recovery as a new
promotion.

The canonical ABI, archive, package, wheel, backend, and consumer matrix lives
in `scripts/release/platforms.json`; channel behavior lives in
`scripts/release/channels.json`. Release jobs, CLI packaging, Homebrew, and
promotion and retention read those policies instead of maintaining independent
conditionals or platform tables. PyPI publication of the native CLI installer
is temporarily paused: `publish_pypi` is false for stable and next. The separate
`embedded-release-publish.yml` workflow publishes embedded npm, PyPI and crates.io
packages only for stable releases. Prereleases are authenticated but skip the
publication dispatch, registry preparation and all credential-bearing publish jobs.
CLI wheels are still built and verified as release artifacts. Restore those
policy flags to resume CLI PyPI publication.
To finish a partially published CLI release under
the updated policy, use the exact-ledger recovery dispatch from `main`; rerunning
an old workflow retains its original policy. Python
dependencies used by the release control plane are exact and hash-locked in
`scripts/release/requirements.lock`; Node and npm versions are exact as well.
Every workflow declares an explicit `GITHUB_TOKEN` permission baseline, and all
external GitHub Actions are pinned to full commit SHAs. CI enforces both rules
repository-wide, and reviewed Dependabot pull requests advance those pins. When
this policy lands, the repository-level default workflow permission must be set
to `read` and kept there; explicit job-level grants are the only supported way
to obtain write access.

Release metadata and object-storage publishing are implemented as explicit
scripts under `scripts/release/`. `scripts/release/test.sh` is the portable,
single CI entry point for release packaging, installer, recovery, registry, and
workflow contract tests; its test discovery intentionally picks up new
`test_*.py` files. `make release-scripting-test` delegates to the same script as
a local convenience.

- `stage_release_source.py` extracts release support files from the exact Git
  commit and records their digests in `source-snapshot.json`.
- `build_release_payload.py` verifies that source snapshot before combining it
  with release archives and CLI packages, writes `antfly_zig_checksums.txt`,
  and generates `metadata.json` and `artifacts.json`.
- `create_github_release.py` creates or updates the draft GitHub Release,
  generates release notes through the GitHub API, and accepts existing assets
  only when their digest matches the local payload.
- `release_channels.py` validates and resolves the canonical channel policy and
  derives the npm, Python, and container identities from one accepted version.
  Stable and next use version precedence; nightly uses its monotonically
  increasing workflow-run sequence.
- `release_channel_state.py` compare-and-swaps each channel journal, prevents
  backward promotion, provides a read-only preflight, and makes an interrupted
  commit resumable only by the same complete release identity. A completed
  transaction records its timestamp in the journal and writes an immutable,
  ledger-addressed receipt under `antfly/release-history/`; retries repair a
  missing receipt without inventing a new completion time.
- `release_container_state.py` create-once binds each release ledger to its OCI
  digest independently of mutable channel history, so later recovery can find
  the original container without rebuilding it.
- `registryctl.py` is the workflow-facing command for the typed npm and
  container adapters. Provider behavior is tested with injected responses for
  missing objects, content drift, authentication and network failures, and
  post-copy verification.
- `prepare_npm_promotion.py` read-only verifies every ledger-defined npm
  package and required channel tag against the authenticated npm registry
  version as part of the global publication gate.
- `recover_release_payload.py` restores an exact ledger from the channel's
  ordered immutable mirrors and accepts a mirror only after the ledger digest,
  tag, commit, exact member set, sizes, and hashes all verify. GitHub release and
  asset listings are fully paginated, including draft releases.
- `download_objectstorage.py` provides the authenticated R2 reader and exact,
  hash-verified ledger-member restoration used by bootstrap and recovery. Its
  standalone mode requires the expected tag, commit, and ledger digest.
- `publish_objectstorage.py` first writes content-addressed and versioned keys
  with compare-or-fail semantics and seals the version prefix only when it
  contains exactly the ledger-defined files. Channel namespaces are exact,
  policy-defined pointer sets: `next` and `nightly` contain only
  `metadata.json`, while `latest` also contains the controller-owned,
  release-independent installer bootstrap. Promotion prunes legacy files before
  atomically replacing metadata, so interrupted releases cannot expose a mixed
  channel payload. The release workflow
  currently uses the S3-compatible path for Cloudflare R2, but the script also
  has GCS and local modes for future storage backends and dry-run smoke tests.
- `release_gc.py` plans retention from immutable ledgers plus channel journals.
  It fails closed on malformed state, permanently marks stable and channel
  `current`/`pending` releases, retains nightlies for 30 days or the newest 10,
  and retains prereleases until 90 days after their matching stable release's
  immutable completion receipt. Unschematized ledgers from the previous release
  pipeline have an explicit legacy decoder. Its sweep removes only expired
  version objects and content-addressed objects not shared by a retained ledger.
- `release_registry_gc.py` consumes that exact plan, verifies that no mutable
  container channel or unplanned registry tag still reaches a selected digest,
  and removes the expired manifest list and architecture images from GAR and
  GHCR.
  Only after registry cleanup succeeds does the workflow remove the R2
  container-identity record and release objects.

## Release qualification before tagging

For build contract 7, qualification and release use the archive builder and
verifier from the pinned controller. The source checkout supplies the code,
build helpers, Apple bridge, assets, licenses and commit timestamp. Older
contracts keep their versioned builders. The Darwin server and embedded
archives each require a `libantfly.dylib` strictly smaller than 104 MiB.
Check the uploaded linker maps before changing that budget.

If a build fails before the release ledger is sealed and the fix affects
only controller packaging, merge the fix on `main` and re-run the original
**Release request** for the unchanged tag. Its completion triggers a new
**Release build** using the current controller and rebuilds every target.
Retrying a job in the old build keeps the old controller. Once a ledger
exists, use the exact-ledger recovery procedure.

Select `ci:linux-release` and/or `ci:darwin-release` on a PR, then use the
normal `/ci run <sha>` approval. The trusted controller and suite wiring must
exist on `main` before a newly introduced label can be used. The suites share
`qualify-release-archives.yml`, select targets from `platforms.json`, and build
every product declared by `build-contract.json` through the production archive
script with the pinned Nix Zig. Linux includes x86-64 and ARM64, GNU and musl;
Darwin cross-compiles on the Linux x86-64 release runner with the pinned SDK.
The macOS SDK is pinned to 26.1 (including Metal 4 declarations), while the
Darwin deployment target remains macOS 15.0. Optional newer Metal paths retain
runtime OS and device availability checks.
Both entry workflows can also be dispatched on `main` without publishing.
Embedded package snapshots record their source policy's wheel platform tags;
verification preserves historical schema-1 snapshots and does not reinterpret
new snapshots through a later controller's platform policy.

Archive checks verify product contents and native target identities. Compiler
logs, memory summaries, and linker maps are uploaded on failure as separate
diagnostic artifacts, without compiler caches. macOS cross builds resolve the
versioned LLVM linker directory and check linker/nm availability before compiling.

The immutable 0.3, 0.4 and nightly build runs the released v0.3.0 writer and
`scripts/ci/qualify-v03-server-upgrade.py` against the newly built Darwin server
archive. The v0.4 upgrade floor is v0.3.x. The gate checks in-place reopen,
updates and deletes, crash recovery and portable and native backup restores.
It downloads the writer using a pinned SHA-256 and retains its fixtures and
logs as release artifacts. The [server upgrade guide](docs/reference/v03-server-upgrade.md)
covers additional patch releases, standby seed activation and managed indexes.

The bounded runner uses `ANTFLY_ZIG_MAX_RSS` when set. The release pools
set a 36 GiB scheduling budget on 48 GiB runners. Elsewhere the default
is 80% of the detected memory limit. Zig also checks each compiler's peak
against its individual reservation. Zig 0.17 can print `failure` and
`exceeding the declared upper bound` even when the compiler succeeds.
Check the final build summary and exit status before restarting a release.
Investigate overruns even on a green build because the scheduler can admit
too many compilers. See [compiler memory](zig/COMPILATION.md) for the
measurements and overlap tests.

For an individual compiler overrun before sealing, check that the tagged
source supports `-Dmemory-overrides` via `zig/build_support/compile_memory.zig`.
The schema 7 controller can pass a reviewed `--memory-overrides` list
to `scripts/packaging/build_zig_release_archive.sh`. Scope the change to
the affected version, target and product in the pinned controller on
`main`, then rerun the original **Release request**. Keep the same tag.
Older tags without that build option require a source fix and a new RC.
Update the source defaults for subsequent releases.

Project objects share the checkout's `.zig-cache/release` across server, embedded,
and standalone inference builds. Product install/staging directories are still
reset before assembly; the shared cache is retained and Zig invalidates entries
when source, compiler, target, or compile options change. This enables reuse
within a checkout, including local rebuilds, without sharing writable project
objects between independent CI jobs. `make gc` cleans this cache with the rest
of the checkout's Zig caches.

## Version Behavior

Stable tags use `vX.Y.Z`; prerelease tags use the canonical
`vX.Y.Z-alpha.N`, `vX.Y.Z-beta.N`, or `vX.Y.Z-rc.N` spellings. Nightly snapshots use
`v0.0.0-dev.<GitHub run ID>`. A nightly is a channel, not a cadence: the
workflow is manual today, and a schedule or default-branch trigger can be added
later without changing the artifact or promotion model.

Release identity is deliberately narrower than generic SemVer: the core always
contains three components and build metadata is rejected because it cannot be
represented by every publication target (notably container tags). Historical
spellings such as `rc2`, `pre.2`, and `preview2` can be read from existing
journals during recovery, but cannot create a new release candidate.

## Release Lines

`scripts/release/release-lines.json` is the default-branch controller's map
from a tag's `X.Y` version line to its trusted source branch. It maps `0.2` to
`v0.2.x`, `0.3` to `v0.3.x`, and `0.4` to `main`. The 0.3 maintenance
branch starts at `v0.3.2` (`4f7d20a1b2c40dd64995c35c4ab1c08f94c1c3d4`). Release tags are
still created and pushed manually. A non-nightly tag is accepted when its
commit belongs to the selected branch when the controller validates it. This
keeps a tag request replayable after the branch advances. The request cannot
nominate its own source branch.

The selected branch and observed branch head are recorded in schema-v5 release
provenance and carried through artifact build, promotion, ledger verification,
and recovery. Each line also retains an explicit history of trusted source
branches. This allows an older release built from `main` to remain verifiable
after ownership of that line moves to its maintenance branch, without allowing
a new tag to select a historical branch.

For the active release lines:

- Backport later 0.2 fixes through PRs into `v0.2.x`, and create canonical
  `v0.2.*` tags only from commits in that branch. Do not merge 0.3-era `main`
  back into the maintenance branch.
- Backport later 0.3 fixes through PRs into `v0.3.x`, and create canonical
  `v0.3.*` tags only from commits in that branch. Do not merge 0.4-era `main`
  back into the maintenance branch.
- Develop 0.4 on `main` and create canonical `v0.4.*` tags from its commits.
- Keep both `refs/heads/main` and `refs/heads/v0.3.x` in the 0.3 line's
  `trusted_source_refs` so releases through v0.3.2 remain verifiable.
- Keep both `refs/heads/main` and `refs/heads/v0.2.x` in the 0.2 line's
  `trusted_source_refs` so releases built before the handoff remain verifiable.

### Maintaining v0.3

`v0.3.x` remains active for patch releases. Backport fixes through reviewed PRs,
then create and push annotated tags such as `v0.3.3` from the maintenance branch.
The existing tag request workflow invokes the controller on `main`; no workflow
copy or release-policy backport is required.

Stable `v0.3.*` tags automatically select the dedicated `v0-3` channel from
`scripts/release/channels.json`, including before v0.4.0 ships. This channel has
its own monotonic promotion journal and permanently retained release artifacts.
It publishes regular GitHub Releases with Latest explicitly disabled, versioned
container tags plus the `v0-3` alias, CLI npm versions with dist-tag `v0-3`, and
the R2 metadata pointer `antfly/v0-3/metadata.json`. Embedded npm publication uses
the same series dist-tag. Existing embedded PyPI/Cargo publication behavior is
preserved; CLI PyPI publication remains paused.

Maintenance releases do not change global `latest` aliases, the default
installer bootstrap, or the unversioned Homebrew formula. Default installs stay
on v0.3.2 until the next global stable release. Install a maintenance version
explicitly with the installer (for example, `sh install.sh v0.3.3`), use
`@antfly/cli@v0-3` with npm, or select the `v0-3` container tag. Existing v0.3
releases retain their recorded `stable` or `next` channel during recovery; pass
that recorded channel explicitly when recovering a release from before the handoff.
Maintenance prereleases such as `v0.3.3-rc.1` automatically select `v0-3-next`,
with a separate promotion journal, container alias and R2 metadata pointer.
They publish GitHub prereleases and follow the existing prerelease policy of no
npm/PyPI publication. Global `next` remains available for v0.4 prereleases;
advancing it cannot block v0.3 release candidates. Maintenance prereleases use
the same retention grace period after their matching stable release as global
prereleases.

Protect `v0.3.x` with the same review requirements and app-bound checks as
`main`: `PR CI` and `Apache license boundary`, an up-to-date branch, one review,
code-owner review, dismissal of stale approvals, approval of the latest push,
and resolved conversations. Disable force pushes and branch deletion. These
settings are applied in GitHub, independently of this PR's versioned policy.

When `main` begins a later minor line, first create that outgoing line's
maintenance branch at its intended final shared commit. Then, in a reviewed
change on `main`, move the outgoing line's `source_ref` to its maintenance
branch, append that ref to `trusted_source_refs` without removing historical
refs, and add the new active line sourced from `refs/heads/main`. Every minor
line needs an explicit map entry; future lines do not inherit ownership
automatically.

Privileged build and promotion policy always remains on `main`; only versioned
release source comes from the mapped maintenance branch. Repository branch/tag
protection is an independent administrative control and is not enforced by
this file.

Run a snapshot for the current default-branch head with
`gh workflow run antfly-nightly.yml`. To reproduce a snapshot from a specific
default-branch commit, add `-f source_commit=<40-character-commit>`.

CLI PyPI publication is paused in `scripts/release/channels.json`. New CLI
snapshots contain npm packages only; legacy wheel snapshots remain verifiable.

Stable releases publish:

- GitHub Release artifacts
- R2 release artifacts
- the `latest` R2 metadata pointer and stable installer bootstrap
- Zig Homebrew formula `antfly`
- npm CLI packages with dist-tag `latest`
- container tags `<version>` and `latest`

RC releases publish:

- GitHub Release artifacts marked prerelease
- R2 release artifacts
- the `next` R2 metadata pointer
- container tags `<version>` and `next`

CLI npm and embedded npm/PyPI/crates.io publication is stable-only. RCs and other
prereleases retain their built package snapshots and native archives as release
artifacts, without uploading package versions to those registries. They do not
update the `latest` R2 channel, Homebrew stable formula, or container `latest` tag.
Promotion verifies the complete payload for every channel, but only uploads a
separate CLI snapshot for registry jobs when npm or PyPI publishing is enabled.
Registry preflight uses the same policy to skip that snapshot download for RCs
and nightlies, including exact-ledger recovery runs.

Nightly snapshots publish:

- immutable R2 release artifacts and the `nightly` R2 metadata pointer
- container tags `<version>` and `nightly`

Nightlies do not publish to npm, PyPI, or Homebrew and do not create GitHub
Releases. Their immutable recovery source is R2. npm tarballs and Python wheels
are still produced and ledger-verified by the common build, but are retained as
release artifacts rather than published package-registry versions.

## Homebrew Publishing Credentials

The stable formula publisher uses the organization-owned Homebrew publisher
GitHub App. Install the App only on `antflydb/homebrew-taps` with repository
Contents read/write access. Share the organization Actions variable
`HOMEBREW_APP_CLIENT_ID` with `antfly` and `antfly-cloud`. Restrict the organization
secret `HOMEBREW_APP_PRIVATE_KEY` (the full PEM) to `antfly`; Cloud keeps its copy
in the protected `antfly-cloud-cli-release` environment so it requires release
approval. The Antfly release workflow creates a short-lived token restricted to
the tap immediately before checkout and revokes it when the job ends.

Rotate the App key by generating a replacement, updating Antfly's organization
secret and Cloud's protected environment secret, and verifying publishing access
before deleting the old App key. Remove legacy PAT secrets after publishing is
verified.

## Object Retention

Stable R2 releases are retained forever. A nightly remains recoverable for at
least 30 days and the newest 10 nightlies are retained regardless of age.
Prereleases remain until a matching stable completion receipt exists and has
aged 90 days. An uploaded or draft stable payload does not start this clock.
The current and pending identities in every channel journal, plus each mutable
R2 metadata alias, are always protected.

`.github/workflows/antfly-release-gc.yml` computes and archives a plan weekly
without deleting anything. To inspect a plan immediately, dispatch `Release
object retention` with its default `apply=false`. To apply retention, dispatch
it with `apply=true`. The protected `release-promotion` approval job finishes
before the apply job enters the short release-storage concurrency section.
Each archived plan carries a SHA-256 approval contract over its policy,
retained identities, deletion sets, and container records. Inside the lock,
application recomputes the plan and proceeds only when that complete contract
still matches; a newly published or newly expired release therefore requires a
new plan and approval. Fresh journal and alias ETags protect the actual sweep.

Registry cleanup removes only container digests with no retained or channel
references. Per-ledger container identity records have an independent
lifecycle: every expired record is removed after registry validation even when
its image digest is shared with a retained release. Conversely, a release using
the controller-provenance ledger schemas (v4 or v5) but missing its immutable
container record is retained for repair rather than partially collected. R2
payloads and identity records are deleted only
after registry cleanup succeeds. The GC never deletes stable releases, shared
content-addressed objects, or npm/PyPI versions. Immutable completion receipts
remain as compact audit history after payload deletion. Existing `termite/`
objects are deliberately outside this Antfly release policy and are retained
until that retired namespace receives an explicit migration or bucket
lifecycle decision.

Package registries are immutable. If an RC publish reaches npm or PyPI, the same
version cannot be republished after recreating the tag; cut the next RC instead.


## CI transfer storage

R2 remains the durable Antfly release store and channel journal. Promotion jobs
restore the exact ledger-selected runtime, CLI, or full payload directly from
its sealed R2 version prefix. They do not upload another full promotion payload,
runtime subset, or CLI snapshot to Actions. The small ledger and Homebrew formula
remain Actions handoffs. Restores verify the ledger digest, tag, source commit,
mirror member set, and each selected file's digest and size. If recovery uses
GitHub Releases, prepare repairs the immutable R2 mirror from the fully verified
payload before releasing downstream jobs. Existing conflicting objects fail
closed; repair never advances a channel alias.

Temporary CLI and Zig-source snapshots and VOPR data use the private
`antfly-image-artifacts-ci-artifacts` GCS exchange when repository variable
`CI_ARTIFACT_GCS=true`. GitHub retains a small receipt with producer repository,
run ID, artifact name, and exact file digests. Consumers validate that identity,
reject path traversal/collisions, and verify downloaded bytes. Identical files
share create-only SHA-256 objects within a fourteen-day namespace window.
Separate release/VOPR service accounts can only read/create their own object
prefix; neither receives R2 or registry authority. PR VOPR access still requires
the existing default-branch admission controller. The existing Cloud Build/GAR
builder federation must also be restricted to trusted publishers before enabling
source-job OIDC, so staging tokens cannot switch providers to gain publish
access. Apply and verify that companion IAM change before merging these
workflows: declaring OIDC permission takes effect even while GCS uploads are
disabled. GitHub cache writes remain
restricted by `cache-mode: read` in approved PR runs.

Receipts and ordinary intermediate artifacts expire after fourteen days. Existing
VOPR replay windows stay at ninety days. GCS short objects expire at thirty days,
and all objects expire within 120 days, including paths outside known tiers.
Both tiers include headroom for reuse near the end of
a fourteen-day namespace window. Native release archives remain Actions handoffs because embedded registry
preflight deliberately has no OIDC permission: fourteen days for RC/nightly,
ninety for stable registry retries. Small release identity/ledger records also
retain ninety days. Embedded publishers verify and consume the original package snapshot
without uploading another verified copy. Stable embedded registry snapshots
retain their ninety-day publication/retry window. RC/nightly packaging checks
still run but do not upload an unused embedded registry snapshot. Historical
Actions-only inputs remain readable. Published release retention and R2 GC policy are unchanged.

The exchange is provisioned by Colony's `colony-infra-ci` stack. Apply its reviewed
bucket/WIF/IAM preview before enabling `CI_ARTIFACT_GCS`. Until enabled, upload
steps retain their original bytes in Actions with explicit retention. Enable the
variable when no build or VOPR matrix is active; a mixed legacy/receipt matrix
fails closed. Keep the exchange provisioned while receipts remain live, including
when disabling new GCS uploads. Approval delays beyond the intermediate retention
window require rebuilding unpublished inputs or using exact-ledger R2 recovery
for sealed releases. Never delete active producer inputs during cleanup.


After infrastructure approval/apply and enabling the variable during an idle
window, verify actual federation and object exchange with small probes before
starting release builds:

```sh
gh workflow run ci-artifact-exchange-check.yml --ref main
gh workflow run zig-vopr-soak.yml --ref main -f artifact_probe=true
```

These probes upload the same small fixture twice and restore it through its
receipt. They do not compile Antfly, run a campaign, publish a release, or write
to R2. Both probes must succeed before using the enabled exchange normally.
