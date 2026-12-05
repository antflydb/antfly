# Post-quantum cryptography in Antfly

## Outbound TLS

The native S3 client reads `ANTFLY_S3_TLS_KEY_EXCHANGE` when it opens a client. Set this on every Antfly process that can access the endpoint. A running client keeps its policy and its connection pool. Test the endpoint first, then restart the clients with the required policy.

| Value | Protocol and groups |
| --- | --- |
| `compatible` (default) | Offers X25519MLKEM768 and SecP384r1MLKEM1024 first. Also accepts classical key exchange and TLS 1.2. Existing HTTP development endpoints remain usable. |
| `require_hybrid` | Requires HTTPS and TLS 1.3 with X25519MLKEM768 or SecP384r1MLKEM1024. |
| `require_mlkem1024` | Requires HTTPS and TLS 1.3 with SecP384r1MLKEM1024. |

The native CLI accepts the same values in `ANTFLY_TLS_KEY_EXCHANGE` for its remote API connections. [CLI transport configuration](cli-packaging.md)

An unrecognized value fails S3 client initialization. An endpoint that cannot negotiate a required group fails the request. The Zig HTTP API exposes the same policies through `ClientConfig.tls_key_exchange`. A `tls_handshake_observer` callback receives the hostname, TLS version, and negotiated group after each successful handshake. Debug builds also log those values under `httpx_tls`. Certificate-chain and hostname verification remain necessary with both hybrid groups.

## Inbound HTTPS and PostgreSQL

The deployment's TLS terminator controls the public HTTP and pgwire handshakes. Configure TLS 1.3 and a hybrid group supported by both the terminator and its clients. Check every TLS hop, including proxy-to-backend links that terminate separately. Keep cleartext backend listeners on the intended private transport.

For example, with OpenSSL 3.5 or newer, set `host` to the certificate's DNS name and use the deployment's CA bundle where needed. These probes complete a certificate-verified handshake with only the requested group enabled.

```sh
openssl s_client -brief -connect "${host}:443" -servername "${host}" \
    -verify_hostname "${host}" -verify_return_error \
    -tls1_3 -groups X25519MLKEM768 </dev/null

openssl s_client -brief -starttls postgres -connect "${host}:5432" -servername "${host}" \
    -verify_hostname "${host}" -verify_return_error \
    -tls1_3 -groups SecP384r1MLKEM1024 </dev/null
```

Use the PostgreSQL probe for proxies that accept PostgreSQL SSLRequest negotiation. For a direct-TLS PostgreSQL proxy, use its documented direct-TLS/ALPN settings. At a hybrid-only endpoint, repeat with `-groups P-256` and confirm the handshake fails. Inspect the leaf and issuer signature algorithms independently. A successful hybrid handshake establishes the key exchange used by that connection. Certificate authentication, peers outside the probe, and the rest of a CNSA 2.0 deployment require separate verification.

## Store-root enrollment and retirement

Each physical replica root has its own signing checkpoint. During migration, preserve both `root_signing_identity.checkpoint` and `root_signing_identity.v2.checkpoint` in root backups. The second checkpoint is created with an independent random seed. Preparing it is a local operation. Enrollment requires the existing cluster administrator's grant.

1. Confirm the physical root already has an approved Ed25519 enrollment. For a new root, use the existing `proof` and `enroll` commands first. Upgrade the metadata voters and participating stores. The metadata cluster must activate topology protocol 267 before it can accept the ML-DSA-87 enrollment. Verify that the deployment can restore a pre-upgrade snapshot with the upgraded binary.
2. On the host that owns the replica root, prepare a proof for the precise cluster, node, and store. The output contains public information and signatures from both keys.
3. Check the physical root incarnation, cluster identity, node, store, and new key identifier against the intended deployment. Submit the proof using the cluster administrator's authenticated CLI context, then query its status. Use the status operation to resolve an interrupted enrollment.

```sh
antfly internal store-root prepare-pq-enrollment \
    --replica-root-dir "${root_dir}" --metadata-incarnation "${cluster_incarnation}" \
    --node-id "${node_id}" --store-id "${store_id}" > pq-enrollment.json
antfly internal store-root enroll --file pq-enrollment.json
antfly internal store-root status --file pq-enrollment.json
```

The enrollment proof binds the new ML-DSA-87 verifier to the registered Ed25519 identity. Once enrolled, the metadata service requires both signatures for initial foreign-key retirement work pages and acknowledgments from that root. A metadata snapshot taken after cutover carries the verifier. Installing an older snapshot over an enrolled root fails if it would remove the pin. Back up the enrolled metadata and both private checkpoints as one recovery set. An empty replacement cluster needs a trusted post-cutover metadata snapshot to recover the pin. A fresh seed produces a different verifier, and the enrollment operation rejects replacing the pin on the same physical root. The database also has distinct signed formats for schema validation, logical replication initialization, and physical index audit checkpoints. Track these formats independently when assessing deployments that require post-quantum protection for every attestation.

## SELinux approval signatures

On Linux, the pgwire SELinux approval verifier can transition to ML-DSA-87 once the metadata voters support topology protocol 266. Rotate directly from the enrolled epoch using a fresh seed file. The catalog persists the minimum signing algorithm across withdrawal and restart. [Signer provisioning and rotation](../../zig/pkg/antfly/src/pgwire/README.md#selinux-approval-signer)

## Signature sizes and cost

The enrollment API hex-encodes the ML-DSA-87 verifier and possession proof. Together these two fields add 14,438 characters before JSON framing and the key identifier. A CLI fixture with one-digit node and store IDs and root incarnation 17 grew from 344 to 14,904 JSON bytes. Both signatures in that request verified independently with OpenSSL 3.5.9. Account for the larger proofs in request limits, Raft records and snapshots.

| Algorithm | Public key bytes | Signature bytes | Sign (µs) | Verify (µs) |
| --- | ---: | ---: | ---: | ---: |
| Ed25519 | 32 | 64 | 22 | 29 |
| ECDSA P-384 / SHA-384 | 97 (uncompressed) | 96 (raw) | 218 | 239 |
| ML-DSA-87 | 2,592 | 4,627 | 217 | 42 |

Timings are local means for 256 distinct 32-byte messages with Zig 0.17.0 in ReleaseFast on arm64 macOS. Key generation, serialization, networking and storage I/O are excluded. Measure end-to-end retirement throughput on deployment hardware before choosing rollout concurrency.

## External signing dependencies

| Use | Producer and verifier | Migration owner and acceptance check |
| --- | --- | --- |
| Release container images | The Antfly release workflow uses keyless Cosign to sign the GAR and GHCR image digests. Deployment admission policies and consumers verify those signatures. | Release engineering owns the workflow, Sigstore operates the public signing infrastructure, and deployers own admission policies. Inspect a real bundle for the leaf key, issuer chain, timestamp, and transparency-log signatures. Require successful verification by each supported consumer before making a new signature mandatory. |
| Release archive provenance | GitHub Actions issues build provenance. Release recovery runs `gh attestation verify` with repository and signer-workflow constraints. | Release engineering and GitHub. Exercise recovery of both historical and newly issued attestations with the intended verifier and preserve the repository/workflow constraints. |
| ChatGPT connector identity tokens | The configured OpenAI issuer publishes its signing keys through JWKS. Antfly verifies RS256 tokens and checks issuer, audience, nonce, and expiration. | The issuer controls which signatures it produces. Add support only after the issuer documents the algorithm and key encoding. Pin both and test issuer rollover, an unrelated key, and algorithm substitution. |
| Microsoft work or school account enrollment | The Go sources connector uses tenant-specific OpenID Connect discovery and permits RS256 for ID tokens. | Microsoft controls token issuance. The connector owner must qualify a new algorithm with tenant and audience binding, nonce verification, and the existing membership check. |
| HTTPS certificates used by SDKs, proxies, and external services | The endpoint presents the chain. The peer's TLS implementation and trust store verify it. | Deployment PKI owners, SDK runtime vendors, and external service providers. Inventory the leaf and CA keys separately from negotiated key exchange. Exercise rotation with every supported client. |

The December 2026 NSA advisory identifies ML-KEM-1024 and ML-DSA-87 for the corresponding CNSA 2.0 uses. RFC 10024 specifies the TLS hybrid groups. [NSA advisory](https://www.nsa.gov/Press-Room/Press-Releases-Statements/Press-Release-View/Article/4662430/nsa-advises-immediate-transition-to-post-quantum-cryptography-to-protect-nation/) · [RFC 10024](https://www.rfc-editor.org/rfc/rfc10024.html) · [Sigstore cryptographic policy](https://github.com/sigstore/sigstore/blob/main/POLICY.md)
