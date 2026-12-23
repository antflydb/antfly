# Antfly identity service

This optional Go binary handles one identity provider and one SCIM directory per deployment. Applications connect directly to Antfly. An OAuth provider that issues compatible access tokens can skip this service and use the [server configuration](../../../docs/reference/auth.md#direct-oauth-access-tokens).

## Run a single instance

Build with `go install ./cmd/antfly-identity`. Terminate HTTPS at a local reverse proxy, preserve the public host and Origin, and forward requests to the loopback listener. Limit device starts and polls at the edge. Keep login query strings, request bodies, tokens and cookies out of logs. Protect the directory and signing key with permissions limited to the service account.

Use an RSA PKCS#8 PEM private key (2048, 3072 or 4096 bits). Configure file references in `identity.json`.

```json
{
  "Issuer": "https://login.example.com",
  "Audience": "antfly-production",
  "DirectoryFile": "/var/lib/antfly-identity/directory.json",
  "SigningKeyFile": "/run/secrets/identity-signing.pem",
  "SAMLMetadataFile": "/etc/antfly-identity/idp.xml"
}
```

Supply a random directory-specific bearer credential of at least 32 bytes through `ANTFLY_SCIM_TOKEN`. Then run `antfly-identity serve --config identity.json`.

* For SAML, install trusted IdP metadata, import `https://login.example.com/metadata` into the IdP, use HTTP Redirect for sign-in and HTTP POST to `/acs`. Require signed assertions with persistent NameID. Login starts at the service. Unsolicited responses have no pending request.
* For OIDC, replace `SAMLMetadataFile` with `OIDCIssuer` and `ClientID`, set `ANTFLY_OIDC_CLIENT_SECRET` and register `https://login.example.com/callback`. The service uses authorization code with PKCE and verifies nonce and issuer.
* Treat a provider change as a new directory. An existing file records its upstream identity namespace. Preserve that file and the signing key across restarts. Only one writer can open the file. Pending device authorizations expire in ten minutes and are lost at restart.
* Fetch the public `/jwks` over authenticated HTTPS and install it at the configured database JWKS path. For rotation, publish the old and new verification keys together before switching issuers to the new signing key, then retire the old key after outstanding tokens expire.

## Provision users and groups

Configure SCIM at `https://login.example.com/scim/v2` with the dedicated bearer credential. The service supports Users, Groups, ServiceProviderConfig, Schemas and ResourceTypes, equality filters and 1-based pagination up to 200 entries. Mutations use POST, PUT, PATCH and DELETE. User deletion deactivates the record. Group membership uses the returned SCIM user ID.

1. POST a user with `{"userName":"alice","externalId":"immutable-idp-subject","active":true,"region":"west"}`. Map the exact persistent SAML NameID or OIDC subject to externalId. Email changes do not relink identities.
2. POST a group with `{"displayName":"Readers","externalId":"engineering","members":[{"value":"returned-user-id"}]}`. Use the immutable group externalId in Antfly role mappings.
3. Run `antfly-identity token --issuer https://login.example.com` for a bearer token, or `antfly-identity psql --issuer https://login.example.com --host db.example.com` for a TLS-protected PostgreSQL endpoint. The CLI uses database `default`. Enter the code in the browser and sign in. The client must repeat device authorization after expiry.
4. PATCH the user with `{"Operations":[{"op":"replace","path":"active","value":false}]}`. Deactivation clears memberships. Reactivation needs an explicit active update and a new roster assignment. Login cannot create, adopt or reactivate a directory entry.

## Assignment sources

SCIM controls account activation. By default all groups come from SCIM. To grant independent access, add an optional mapping to the service configuration and restart it.

```json
{
  "Assignments": {
    "Manual": {"returned-user-id": ["support"]},
    "GroupClaim": "groups",
    "SSO": {"immutable-idp-group-id": "oncall"}
  }
}
```

Map `manual:support` and `sso:oncall` to database roles separately. The service reserves these prefixes. Manual entries use local immutable IDs. SSO entries match exact group values in a verified OIDC ID token or the named SAML attribute. Both require an active, explicitly provisioned account. Group removal leaves other assignment sources intact. Deactivation discards SCIM memberships and invalidates approved device codes. Explicit reactivation allows independent assignments again on a new login. Review manual configuration and upstream groups before reactivation. The service never links by email or imports an existing local database account.

## Integration and expiry

Applications embedding the module can use `NewWithAdapters` to supply a directory and SCIM handler, an atomic session store, a token issuer and an audit logger. Scope each adapter to one upstream identity namespace. A custom issuer owns key overlap and publication and must issue the configured audience.

Each exchange checks the directory again and emits a five-minute RS256 access token. Previously issued tokens remain usable until expiry at the database. This file store targets small single-process deployments. It rewrites an atomic snapshot on each mutation. Run `go test -race ./...` for local signed SAML, OIDC, device login, SCIM and credential tests.
