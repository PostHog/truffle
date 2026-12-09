# Hoglake connector

The Hoglake connector supports legacy access to a fixed catalog.
An explicit default-off mode supports shared metadata discovery.
Shared mode does not support data execution.
Hoglake namespaces appear as Trino schemas.

(hoglake-shared-session)=
## Shared metadata mode

The [approved M2c-A specification](https://github.com/PostHog/hogtower/blob/main/docs/trufflehog-shared-session-http.md)
defines this boundary.
Current M1b tokens supply metadata authority only.
Full M2c, M3, and M4 remain open.
This implementation authorizes no deployment or activation.

### Shared configuration

Set `hoglake.multi-tenant=true` explicitly to select the separate HTTP-only connector.
The default is `false`.
The property accepts only the exact strings `true` and `false`.
Omitting `hoglake.catalog` does not enable shared mode.
Legacy mode keeps its existing behavior.

| Property | Type | Default | Requirement |
| --- | --- | --- | --- |
| `hoglake.multi-tenant` | Boolean | `false` | Set `true` for shared mode. |
| `hoglake.uri` | URI | None | Required HTTP or HTTPS base URI. |
| `hoglake.shared.jwks-file` | File | None | Required mounted public JWKS file. |
| `hoglake.shared.issuer` | String | None | Required exact accepted issuer. |
| `hoglake.shared.backend-bindings` | JSON string | None | Required canonical backend UUID mapping to `postgres` or `hoglite`. |
| `hoglake.client.request-timeout` | Duration | `120s` | Optional; minimum `1ms`. |
| `hoglake.shared.clock-skew` | Duration | `60s` | Optional; range `0s` through `600s`. |
| `hoglake.shared.namespace-point-lookup-enabled` | Boolean | `false` | Use the namespace detail request for schema existence checks. |
| `hoglake.shared.scoped-max-lifetime` | Duration | `900s` | Optional; range `1s` through `900s`. |
| `hoglake.shared.remote-read` | Boolean | `false` | Read tables of remote team schemas. See [](hoglake-shared-remote-read). |

The base URI accepts no user information, query, or fragment.
The connection timeout is `10s`.
The public-key reload interval is `30s`.
A reload failure retains the last good public keys.
This checkpoint adds no stale-key TTL.

The following example uses synthetic values.
It illustrates configuration only.
It does not authorize catalog creation or deployment.

```properties
connector.name=hoglake
hoglake.multi-tenant=true
hoglake.uri=https://hoglake.example.invalid
hoglake.shared.jwks-file=/etc/hoglake/public-jwks.json
hoglake.shared.issuer=https://issuer.example.invalid
hoglake.shared.backend-bindings={"00000000-0000-4000-8000-000000000001":"postgres"}
```

Shared mode rejects unused legacy configuration.
This includes a fixed catalog, fixed tokens, token files, issuer client secrets, and legacy filesystem properties.
Without `hoglake.shared.remote-read`, the shared connector loads no filesystem module, AWS SDK provider, or legacy authentication provider.
Missing session authority never selects a legacy fallback.

### Session authority

Coordinators and workers verify authority independently through mounted public JWKS.
Verification uses the managed ES256 profile.
Verification makes no issuer call.
Token-selected key URLs provide no authority.
This mode adds no token cache or session-authority cache.

The physical HTTP catalog comes only from the sole exact authorized raw `cat` map key.
The `org` claim supplies no catalog authority.
Each request forwards the exact verified JWT bytes.
The request context retains the caller binding, scopes, predicates, and placement.

Recognized Hoglake grants in `scope` must exactly match `cat`.
Foreign-only OAuth scopes, such as `openid`, grant no Hoglake authority.
They retain the generic metadata behavior.

The `usr` claim must equal `Principal.getName()`.
Approved user mapping can change the effective user.
The mapping must preserve the qualified database prefix.
Both core connector projections remove only `internal$hoglake_session_jwt`, `internal$caller_token`, `internal$caller_token_type`, and `internal$caller_token_catalogs` when the original user differs from the effective user.
A connector session also holds `internal$caller_token` and `internal$caller_token_type` only for a catalog named in `http-server.authentication.forward-token.catalogs`, and never `internal$caller_token_catalogs`.
They preserve other credentials.

### Supported metadata routes

Shared mode permits only these GET routes:

- `/v1/catalogs/{catalog}/namespaces`
- `/v1/catalogs/{catalog}/namespaces/{namespace}/tables`
- `/v1/catalogs/{catalog}/namespaces/{namespace}/tables/{table}`

The optional namespace lookup adds `GET /v1/catalogs/{catalog}/namespaces/{namespace}` for schema existence checks.
`USE` uses this check.
The lookup does not change namespace listings.
It does not fall back to a list if the detail request fails.

Requests use the current catalog head.
Table detail requests set `totals=false`.
Each request requires verified READ authority.
Broad JDBC discovery uses these metadata reads.

Without `hoglake.shared.remote-read`, the connector denies data execution at `getTableHandle`.
This denial precedes COUNT optimizations, `WHERE false`, `LIMIT 0`, and cache shortcuts.
DESCRIBE and exact-table metadata filters remain unsupported.
An exact JDBC column filter can return no rows without HTTP.
That result does not prove that the table is absent.
This checkpoint changes no engine behavior for those filters.

Supported discovery verifies authority before metadata access.
Data paths verify authority before I/O or cache access.
Unsupported pure DDL can return `NOT_SUPPORTED` without authentication first.

### Resource limits

| Resource | Ceiling |
| --- | --- |
| Compact JWT | `64KiB` |
| Decoded JOSE header | `8KiB` |
| Mounted verification file | `1MiB` |
| Usable signing keys | `32` |
| Metadata HTTP response | `16MiB` |

Without `hoglake.shared.remote-read`, shared mode refuses object-storage operations.
It provides no scans, footer reads, deletion-vector reads, writes, `add_files`, or cleanup.
Ambient roles, SDK defaults, IMDS, and web identity provide no fallback.

(hoglake-shared-remote-read)=
### Remote team schema reads

The [M2c-B specification](https://github.com/PostHog/hogtower/blob/main/docs/truffle-gigahog-read-slice.md)
defines this read path.
It is for development pools only.
This implementation authorizes no deployment or activation.

Set `hoglake.shared.remote-read=true` to read tables of remote team schemas.
The default is `false`, and the property accepts only the exact strings `true` and `false`.
With the default, shared mode behaves exactly as described above, and refuses every token that carries a profile.

The read path accepts one token shape besides the metadata token: the `storage-session` profile at `version` 1 with `purpose` `user-session`.
The token must also satisfy all of the following:

- `primary_catalog` equals the token's sole `cat` key.
- `scope` and `cat` grant `read` only, and `prd` holds no write predicate.
- `remote_schemas` is exactly `{"team": ["read"]}`.
- `aws` holds exactly `access_key_id`, `secret_access_key`, `session_token`, `region`, and `expires_at`.
- `aws.region` equals the catalog's `s3.region`.
- `exp` is not later than `aws.expires_at`.
- `sid`, `generation`, `session_deadline`, and `grants` are absent.

Any other profile, version, or field is refused, unless the catalog accepts dedicated read sessions (see [](hoglake-shared-read-sessions)).
A metadata token without a profile still discovers metadata and reads no table.

A table handle exists only for a schema that meets all of the following:

- Its name is the canonical `team_<id>`.
- The token's `prd.team_id` read values hold that id or `*`.
- The server answers the namespace as `remote`.

The name and the token decide before any request is sent.
Every other schema, including a local namespace named like a team, is refused with `NOT_SUPPORTED`.
All writes, DDL, procedures, and table functions remain refused.

A read sends only these GET routes, each with the caller's exact verified JWT:

- `/v1/catalogs/{catalog}/namespaces/team_<id>`
- `/v1/catalogs/{catalog}/namespaces/team_<id>/tables/{table}`
- `/v1/catalogs/{catalog}/namespaces/team_<id>/tables/{table}/scan`

The connector never requests the catalog head for a remote table.
The first read of a table names no snapshot, and every later read in the transaction uses the table's `read_snapshot_id`, as described in [](hoglake-remote-schemas).

Files are read from S3 with the token's `aws` session and nothing else.
Coordinators and workers verify the token again before making a file system.
The catalog must set `s3.region`, and can set `s3.endpoint` and `s3.path-style-access`.
Catalog creation fails for any other `s3.`, `fs.`, `hoglake.s3.`, `gcs.`, `azure.`, `hive.`, or `local.` property.
This rules out static keys, IAM roles, security mapping, other file systems, and the file system cache.
The Parquet footer cache is off.
The connector does not refresh a token or session: a query that outlives them fails.
When S3 refuses to open a file, the query fails with `PERMISSION_DENIED` and a message that names no object.

The read session properties `max_split_size`, `variant_path_assembly_enabled`, `variant_lazy_residual_enabled`, and `statistics_enabled` are available at their defaults.
Table reads use the per-catalog HTTP client behind the route allowlist above.
The `16MiB` metadata response ceiling does not apply to them, and their error messages can include the request URI and the response body.

(hoglake-shared-read-sessions)=
### Dedicated read sessions on a remote team schema

The Phase 2.7 section of the [caller storage read specification](https://github.com/PostHog/hogtower/blob/main/docs/hoglite-caller-storage-read.md)
defines this path.
It is for development pools only.
This implementation authorizes no deployment or activation.

A shared catalog with remote reads can also accept the token of a dedicated read session.
Set both of these properties, or neither:

| Property | Description |
| --- | --- |
| `hoglake.shared.read-session-profile` | The exact token profile of dedicated read sessions. |
| `hoglake.shared.read-session-remote-targets` | The two remote storage grant target names. |

Both require `hoglake.shared.remote-read=true`.
Without them, the catalog refuses a dedicated read session, as before.

The token's audiences select the verifier.
A token that names any of `trino-session`, `hoglake-session`, or `hoglite-session` is judged only by the dedicated read session verifier, with the same claim rules as a dedicated catalog.
The verifier uses the shared catalog's issuer, key file, clock skew, and maximum lifetime.
The token's `rtg` must name a `hoglite` backend from `hoglake.shared.backend-bindings`.
Every other token is judged only by the shared verifier, unchanged.
A token that mixes the audiences is refused by both.

A read session reads only its own team schema: the canonical `team_<id>` of the single team in its `prd`.
The catalog lists that schema and no other to it.
The server must answer the namespace and each table as `remote`.
A read sends only these GET routes, each with the caller's exact verified JWT:

- `/v1/catalogs/{catalog}/namespaces/team_<id>`
- `/v1/catalogs/{catalog}/namespaces/team_<id>/tables`
- `/v1/catalogs/{catalog}/namespaces/team_<id>/tables/{table}`
- `/v1/catalogs/{catalog}/namespaces/team_<id>/tables/{table}/scan?snapshot=<n>&table_uuid=<uuid>`

No route carries any other query.
The local-only routes are never used on this path.

The namespace must answer as `remote` before the connector asks for any table of it.
`DESCRIBE` and `information_schema.columns` list the columns of the team schema's tables, each from the table's pinned answer.
When the namespace, table list, table, or scan request fails, the query fails with the same error code and a fixed message that names no request and no response body.
The `16MiB` metadata response ceiling does not apply to these requests.

Every data file and deletion vector of a scan must be inside a grant of one of the two remote targets.
The coordinator checks every path before it emits a split, and refuses the whole scan when one is outside.
Each worker checks the paths of its split again, and the file system checks every file it opens.
The token's grant for its primary catalog allows no file on this path.
A count is always read from the Parquet files of a checked scan.
The connector uses no row count from the table or from a scan answer, and reports no table statistics.
Files are read with the token's `aws` session and nothing else.

### Compatibility and activation

Reviewed PostgreSQL handlers read metadata without object-storage calls.
That review proves no storage-free startup or background work.
Hoglite and Remote Schema paths require separate compatibility evidence.

Current M1b tokens contain `ten=scoped` and predicate authority.
The generic Hoglite contract rejects that authority.
Tenant/operator fixtures do not prove a valid M1b-to-Hoglite flow.
M3 requires an owned scoping contract.
Never remove predicates or substitute a broader token.

The [canonical milestones](https://github.com/PostHog/hogtower/blob/main/docs/jwt-aws-session-design.md#10-implementation-milestones)
track the remaining implementation gates.
Existing issuance shutdown, token drain, retention, capacity, egress, and authentication gates remain mandatory.
Full storage execution requires separate M4 approval.
Production activation requires separate approval.

## Configuration

This section describes legacy mode.
The remaining sections describe legacy mode unless they explicitly reference shared mode.
Legacy mode supports direct object-storage access.
Its authentication providers do not apply to shared mode.

Create `etc/catalog/hoglake.properties`:

```properties
connector.name=hoglake
hoglake.uri=http://localhost:8080
hoglake.catalog=lake
s3.region=us-east-1
```

`hoglake.uri` is the REST base URI, without a `/v1` suffix. The endpoint must be
reachable from Trino. Every worker needs access to the object storage containing
the catalog's files.

| Property | Description | Default |
| --- | --- | --- |
| `hoglake.uri` | Hoglake REST base URI; required. | None |
| `hoglake.catalog` | Hoglake catalog to expose. | `hoglake` |
| `hoglake.auth.token-uri` | OAuth 2.0 token endpoint that mints Hoglake access tokens with the client-credentials grant. Unset means no token is sent. See [](hoglake-authentication). | None |
| `hoglake.auth.client-id` | Client id for the token endpoint; required with `hoglake.auth.token-uri`. | None |
| `hoglake.auth.client-secret` | Client secret for the token endpoint; required with `hoglake.auth.token-uri`. Use Trino's [secrets support](/security/secrets). | None |
| `hoglake.auth.audience` | Audience requested from the token endpoint or the token exchange endpoint. | `hoglake` |
| `hoglake.auth.token` | A bearer token to send as-is, for a Hoglake server with no token endpoint (one that signs its own tokens). Mutually exclusive with `hoglake.auth.token-uri` and `hoglake.auth.token-file`. Use Trino's [secrets support](/security/secrets). | None |
| `hoglake.auth.token-file` | Path of a file holding one bearer token, re-read whenever the file changes, so the token is rotated by rewriting the file. Mutually exclusive with `hoglake.auth.token-uri` and `hoglake.auth.token`. | None |
| `hoglake.auth.caller-exchange-uri` | OAuth 2.0 token exchange endpoint (RFC 8693) that trades the query user's forwarded token for a Hoglake token: `https`, or `http` to a loopback host, with no user information, query or fragment. Mutually exclusive with the other authentication properties. See [](hoglake-caller-exchange). | None |
| `hoglake.auth.caller-exchange-allow-insecure-http` | In caller-exchange mode, allow an `http` `hoglake.auth.caller-exchange-uri` or `hoglake.uri` beyond a loopback host, which sends users' tokens or their exchanged Hoglake tokens in cleartext; only for endpoints on a trusted, encrypted network. Refused when neither URI needs it. See [](hoglake-caller-exchange). | `false` |
| `hoglake.auth.caller-exchange-max-concurrent` | In caller-exchange mode, the most token exchanges the catalog runs at once, across all users. A request that cannot start one within its exchange timeout fails with `HOGLAKE_CATALOG_UNAVAILABLE`. Must be at least `1`. See [](hoglake-caller-exchange). | `64` |
| `hoglake.client.request-timeout` | Positive request timeout, with `ms`, `s`, `m`, `h`, or `d` suffix. | `2m` |
| `hoglake.max-split-size` | Largest byte range of one Parquet file assigned to a single split; at least `1MB`. See [](hoglake-split-planning). Use the `max_split_size` catalog session property to change it for a session. | `256MB` |
| `hoglake.parquet-footer-cache.max-size` | Serialized size of the parsed Parquet footers each worker keeps for the catalog; `0B` disables the cache. See [](hoglake-split-planning). | `64MB` |
| `hoglake.variant-path-assembly-enabled` | Build pushed-down `VARIANT` subscripts from the requested keys of each value, instead of from the whole value. See [](hoglake-variant). Use the `variant_path_assembly_enabled` catalog session property to change it for a session. | `true` |
| `hoglake.variant-lazy-residual-enabled` | With `hoglake.variant-path-assembly-enabled`, read the top-level `metadata` and `value` columns of a shredded `VARIANT` only for the batches of rows that need them. See [](hoglake-variant). Use the `variant_lazy_residual_enabled` catalog session property to change it for a session. | `true` |
| `hoglake.table-statistics-enabled` | Give the [cost-based optimizer](/optimizer/cost-based-optimizations) each table's row count. See [](hoglake-table-statistics). Use the `statistics_enabled` catalog session property to change it for a session. | `true` |
| `fs.s3.enabled` | Enable the native S3 filesystem. | `true` |
| `s3.endpoint` | Optional S3-compatible endpoint. | AWS endpoint resolution |
| `s3.region` | S3 region. | `us-east-1` |
| `s3.aws-access-key` | Optional S3 access key. | AWS default credential provider chain |
| `s3.aws-secret-key` | Optional S3 secret key. | AWS default credential provider chain |
| `s3.path-style-access` | Enable S3 path-style access. | `false` |
| `fs.cache.enabled` | Enable filesystem data caching. | `false` |

The connector uses Trino's shared [S3 filesystem configuration](/object-storage/file-system-s3).
Use Trino's [secrets support](/security/secrets) for explicit credentials. Workers use the
configured credentials or the AWS default credential provider chain. Hoglake authorizes
catalog metadata only and never vends storage credentials; the connector reads and writes
S3 with the catalog's own filesystem credentials.

(hoglake-authentication)=
### Authentication

A Hoglake server verifies bearer JWTs from the issuer it is configured to trust
when its `HOGLAKE_AUTH_MODE` is `warn` or `enforce`, and accepts unauthenticated
requests when it is `off`. The connector obtains its token from the issuer, not
from the Hoglake server: with `hoglake.auth.token-uri`, `hoglake.auth.client-id`
and `hoglake.auth.client-secret` set, it performs an OAuth 2.0 client-credentials
grant against that endpoint (`grant_type=client_credentials`, `audience` from
`hoglake.auth.audience`), caches the token for the catalog, refreshes it before
expiry, and retries a request once with a fresh token after a `401`. All three
properties must be set together, or none. The scopes the token carries are decided
by the issuer; the request carries none. Every query on the catalog presents the
same token, so the Hoglake server sees the catalog's identity, not the Trino user's.

A Hoglake server can also sign its own tokens (`HOGLAKE_AUTH_MODE=local`), in which
case there is no token endpoint: the operator mints a token and gives it to the
catalog. `hoglake.auth.token` holds the token itself; `hoglake.auth.token-file` names
a file that holds it and is re-read when its modification time changes, so a
rotation is a rewrite of the file, not a catalog restart. A `401` drops the cached
file content and the one retry re-reads it, so a rotation that kept the
modification time is picked up too. A fixed token is never refreshed: when it
expires, the catalog fails until the token is replaced. The three ways of getting a
token, and the caller exchange below, are mutually exclusive, and with none of them
configured no `Authorization` header is sent, which is what a server with `HOGLAKE_AUTH_MODE=off` expects.

```text
connector.name=hoglake
hoglake.uri=http://hoglake:8080
hoglake.catalog=lake
hoglake.auth.token-file=/etc/trino/hoglake.token
```

with the file written from the server's own key, for example
`hoglake-server token mint --catalog lake --scope write --ttl 720h > /etc/trino/hoglake.token`.

(hoglake-caller-exchange)=
#### Acting as the query's user

With `hoglake.auth.caller-exchange-uri` set, the catalog has no credential of
its own. Each query presents a Hoglake token issued for the Trino user who runs
it, so the issuer decides what that user may read.

The coordinator must forward the token the user authenticated with:
`http-server.authentication.oauth2.forward-access-token=true` for
{doc}`OAuth 2.0 </security/oauth2>`, `http-server.authentication.jwt.forward-token=true`
for {doc}`JWT </security/jwt>`, or both, and must name the catalog in
`http-server.authentication.forward-token.catalogs`, with
`catalog.management=static`. The token travels in the session's
`internal$caller_token` extra credential, with its type in
`internal$caller_token_type`; see [](security-forward-caller-token).

The exchange carries the user's own token, so `hoglake.auth.caller-exchange-uri`
must be an `https` URL, or an `http` URL only to a loopback host, and must not
contain user information, a query or a fragment. Messages name it only as `scheme://host[:port]/path`.
`hoglake.uri` then carries the user's exchanged Hoglake token, so the same rule
applies to it in this mode, and it must not contain user information either.
To use `http` elsewhere, such as in-cluster services on a network that encrypts
pod traffic, set `hoglake.auth.caller-exchange-allow-insecure-http=true`; the
tokens then cross that network in cleartext. The property is refused when
neither URI needs it.

An exchange answer larger than 64 KiB is refused before it is parsed.

A catalog file is trusted like the coordinator's own configuration: an
allowlisted catalog's exchange endpoint and `hoglake.uri` are part of the
coordinator's deployment, which users cannot change. Restrict who can edit
catalog files as tightly as `http-server.authentication.forward-token.catalogs`.

For each query, the connector posts an RFC 8693 token exchange to the
endpoint, without client authentication:

| Field | Value |
| --- | --- |
| `grant_type` | `urn:ietf:params:oauth:grant-type:token-exchange` |
| `subject_token` | The forwarded token. |
| `subject_token_type` | `urn:ietf:params:oauth:token-type:access_token` for OAuth 2.0, `urn:ietf:params:oauth:token-type:jwt` for JWT. |
| `audience` | `hoglake.auth.audience` |

The answer must hold `access_token`, a positive `expires_in`, and a
`token_type` of `Bearer` (in any case); an `issued_token_type`, when present,
must be `urn:ietf:params:oauth:token-type:access_token`. The connector
keeps each exchanged token in memory, keyed by a SHA-256 hash of the forwarded
token, for up to 1,000 tokens, and reuses it for later queries of the same
token until 60 seconds before it expires, or a fifth of its lifetime before
that for a token shorter than five minutes: a 60-second token is reused for 48
seconds. It is never reused past the forwarded token's own `exp`, when that
token is a JWT. A `401` from Hoglake drops the token, unless a newer one has already replaced
it, and the request is sent once more with a newly exchanged one. Concurrent
requests of one token share one exchange, and each waits for it no longer than
its own request timeout. When that exchange fails for any reason but the
endpoint's refusal, a waiting request with time left tries again itself.

At most `hoglake.auth.caller-exchange-max-concurrent` exchanges, 64 by default,
are in flight at once for the catalog, however many distinct tokens ask. A
request that would start one waits for a free slot within the time it has for
its exchange, at most 10 seconds, and otherwise fails with
`HOGLAKE_CATALOG_UNAVAILABLE`. A request of the same token waiting on it then
waits for a slot itself, within its own time, and fails only once that has run
out. This is not remembered as a refusal: the token's next request exchanges it
again.

The connector fails closed. A query whose session carries no forwarded token,
because the user authenticated another way, the coordinator does not forward
tokens, or the session user is not the authenticated user, fails with
`HOGLAKE_CALLER_TOKEN_MISSING` before any request is sent. A view over this
catalog, `SECURITY DEFINER` or `SECURITY INVOKER`, reads Hoglake with the
token of the query's user, the invoker, because the catalog's client is the
query's, set when the query first touches the catalog. This grants nothing
beyond the invoker's own access; the view's owner has no forwarded token, so
the issuer decides as for the invoker, and an invoker without a token fails
closed. Listings are the
exception: to a session without a forwarded token the catalog lists no schemas,
tables or columns, rather than failing, so listings across every catalog, such
as `system.jdbc` or a JDBC client's `getTables`, keep working. Naming a schema or
table of the catalog directly still fails closed. A user with a forwarded token
sees the catalog's schemas and tables in `SHOW SCHEMAS`, `SHOW TABLES`,
`information_schema` and `system.jdbc`.

A transaction belongs to the first user whose query touches this catalog in it,
by user name and principal: a query of another user that joins it by its
transaction id fails with `PERMISSION_DENIED`, while the same user with a
refreshed token continues. The check is the connector's own; the engine does not
tie a transaction to a user. Two queries running at the same time in one
explicit transaction are not supported.

A `400`, `401`, or `403` from the exchange endpoint whose answer carries a
standard OAuth error code is remembered for the token for 5 seconds, so a
refused user's queries do not each ask again. A transaction is bound to its
first user only in a catalog that acts as the query's user.
A `400`, `401`, or `403` from the exchange endpoint fails the query with
`HOGLAKE_CALLER_TOKEN_REFUSED`, which reports the `error` code of the answer
when it is a standard OAuth error code (RFC 6749, RFC 8693), and nothing else
of it. Other failures of the endpoint are `HOGLAKE_CATALOG_UNAVAILABLE`. No
error or log message contains a token.

Every request of a query, including those that read a view's tables, uses the
token of the query's user. The catalog is fully read-only: only the coordinator
holds the forwarded token and table writes run in worker tasks, so every write
and every DDL statement, including `CREATE TABLE AS`, `INSERT`, `UPDATE`,
`DELETE`, `MERGE`, `TRUNCATE`, `add_files`, `CREATE` and `DROP SCHEMA`,
`CREATE`, `DROP` and `ALTER TABLE`, and `COMMENT`, fails on the coordinator with
`NOT_SUPPORTED` before anything is prepared or changed on the server. Reads,
listings and statistics act as the query's user. The connector exchanges a token
whenever its cached one runs out, including late in a long query; set the
authenticator's `min-remaining-lifetime` so that the forwarded token outlives
the query's last exchange.

The coordinator gives the forwarded token only to the catalogs it names, which
keeps it from connectors that read the credentials they are given. It is not a
boundary against a malicious plugin running in the same coordinator process.

```text
connector.name=hoglake
hoglake.uri=https://<hoglake-host>
hoglake.catalog=lake
hoglake.auth.caller-exchange-uri=https://<issuer-host>/oauth/token-exchange
hoglake.auth.audience=hoglake
```

Existing catalogs can continue using these aliases:

| Existing property | Standard property |
| --- | --- |
| `hoglake.s3.endpoint` | `s3.endpoint` |
| `hoglake.s3.region` | `s3.region` |
| `hoglake.s3.access-key` | `s3.aws-access-key` |
| `hoglake.s3.secret-key` | `s3.aws-secret-key` |
| `hoglake.s3.path-style` | `s3.path-style-access` |

Equivalent settings under both names are accepted; conflicting settings fail catalog
initialization. Blank legacy endpoint and credential values retain their default
behavior. Unrecognized properties and invalid configuration now fail catalog
initialization, including properties that older versions silently ignored.

### Request ids and busy answers

Every request to Hoglake, in legacy and shared mode, carries an `X-Request-Id`
header: the Trino query id, a dot, and a random suffix, such as
`20261119_160000_00001_abcde.k3x9q2m1`, so Hoglake's request log can be joined to
the query. A request made outside a query, such as the commit of an explicit
transaction, carries a random id. A retried request keeps its id.

A read, a scan plan, and the upload claim, renewal, and abandonment of a write are
sent again when Hoglake answers `429` or `503`, at most three times. The waits
follow the commit recovery backoff below, or the answer's `Retry-After` when it is
longer, and all attempts and waits share one `hoglake.client.request-timeout`: a
wait that would end past it is not started, and the busy answer fails the query.
Other answers, and other writes, are not retried. Shared-mode discovery requests
are not retried.

(hoglake-filesystem-caching)=
## Filesystem caching

Set `fs.cache.enabled=true` in the catalog to cache Parquet reads through Trino's
shared [filesystem cache](/object-storage/file-system-cache). Omitted or `false`
leaves data caching disabled.

Every node, including the coordinator, must load a cache manager capable of caching
table data. Configure the `alluxio` manager through `cache-manager.config-files`
in each node's `etc/config.properties`, following the filesystem cache documentation.
Cache directories must exist and be writable on every node, with capacity limits
configured. Directory, capacity, page-size, and TTL properties belong in the cache
manager properties file, not the Hoglake catalog. The default `memory` manager alone
is insufficient; enabling data caching without a suitable manager fails catalog
initialization.

The engine manages cache resources and scopes entries by Trino catalog and cache
usage. Registered data-file keys include the Hoglake endpoint and catalog, location,
data-file ID, and size. Registered files are immutable, so cached reads with
catalog-wide credentials do not fetch S3 modification times. When S3 security
mapping is enabled or a session supplies extra credentials, registered reads still
fetch metadata before using the shared cache to check storage access with the
current credentials. Re-registering a path assigns a new ID and cache entry.
Files without a positive ID and deletion vectors retain default filesystem validation.
Keys are not per-user partitions; overwriting a registered object violates the contract.

This caches filesystem data only, not Hoglake REST metadata. When caching is
enabled, each split carries the filesystem's scheduling affinity key for its file
and byte range, so with the default `node-scheduler.optimized-local-scheduling=true`
the same range of the same file tends to be read by the same worker across queries,
which is the worker whose cache holds it. Without caching, splits carry no affinity
key and are scheduled without that constraint. Per-catalog cache metrics and tracing
are provided by the shared cache infrastructure.

## Types

| Hoglake | Trino |
| --- | --- |
| `boolean` | `BOOLEAN` |
| `int`, `long` | `INTEGER`, `BIGINT` |
| `float`, `double` | `REAL`, `DOUBLE` |
| `string`, `binary` | `VARCHAR`, `VARBINARY` |
| `date`, `time` | `DATE`, `TIME(6)` |
| `timestamp`, `timestamptz` | `TIMESTAMP(6)`, `TIMESTAMP(6) WITH TIME ZONE` |
| `uuid` | `UUID` |
| `decimal(p,s)` | `DECIMAL(p,s)` |

(hoglake-variant)=
### VARIANT

A `variant` column is read as `VARIANT`, from shredded or unshredded Parquet
VARIANT groups, at the top level or inside a `struct`, `list` or `map`. DuckDB
writes a SQL NULL as a variant null, so a top-level variant null in its files is
read as NULL.

A data file with names that differ only by case inside a `struct`, `list` or
`map` column cannot be read, and `add_files` refuses it, as it refuses a file whose
shredded layout cannot be read at any depth. The values of a shredded `VARIANT`
inside a `struct`, `list` or `map` are built for a whole page of the reader at
once, so such a page can be larger than the reader planned for the stored columns.

Subscripts with constant keys and indexes on a top-level `VARIANT` column, such as
`CAST(v['$browser'] AS varchar)`, are pushed into the table scan. Of the shredded
columns, the scan reads only those of the paths, besides the top-level `metadata`
and `value` columns. It builds each value from the requested keys only: a shredded
key is read from its column, and another key is found in the unshredded part of the
object without decoding the rest. A subscript that reads an object or an array whole
copies it as the data file holds it. For a data file that follows the
specification, the subscripts return the same results and errors as for the whole
value. For one that does not, they can differ: the scan does not check the columns
that the subscripts do not need, such as the top-level `value` of a row whose
`typed_value` holds the requested keys, and it finds keys in objects whose fields
are not in name order, as DuckDB 1.5.5 writes them, where a subscript of the whole
value can miss them. The `hoglake.variant-path-assembly-enabled` configuration property,
`true` by default, and the `variant_path_assembly_enabled` session property turn
off this assembly; the scan then builds whole values from the same columns.
A `VARIANT` inside a `struct`, `list` or `map` is always read whole, and
subscripts on it are evaluated after the scan.

The scan also reads the top-level `metadata` and `value` columns of a shredded
`VARIANT` only for the batches of rows that need them: a row that is not an
object, a key that is not shredded, an object or array that a subscript reads
whole, or a key below a shredded key whose value in the row has another type than
the shredded one, so that the data file holds it in the `value` column of that key.
A query whose subscripts read only shredded keys whose values have their shredded
types reads neither column. The `hoglake.variant-lazy-residual-enabled` configuration property, `true`
by default, and the `variant_lazy_residual_enabled` session property turn this off.

## Row-level deletes

Hoglake pairs a data file with its live deletion vector at the snapshot being
read. When a file has one, the connector reads the vector and drops the rows it
marks deleted, so deleted rows contribute to no result, aggregate, filter, or
join. The vector a query applies is the one the scan reported for the query's
pinned snapshot, never a newer vector fetched during execution.

Deletion vectors are puffin containers holding a single uncompressed
`deletion-vector-v1` blob, the encoding Hoglake records as `puffin-dv`. The
positions in the vector are file-relative row numbers, so the mask stays correct
across projected columns, page and batch boundaries, and pruned row groups.
Vectors are read through the same filesystem configuration, authentication, and
caching as Parquet data.

The encoding mixes byte order the way Iceberg's `deletion-vector-v1` does: the
blob's declared length and checksum are big-endian, while the roaring bitmap's
own fields are little-endian. Hoglake's server reader, its writer, and its DuckDB
client all use this layout, and the connector reads it.

An unfiltered `count(*)` answers from catalog metadata: a file's visible rows
are its record count minus its deletion vector's delete count. The vector is
read and validated in that path too, so a count cannot silently ignore deletes.
Such a count is planned as one whole-file split per file (see
[](hoglake-split-planning)). Should a file be counted through several byte-range
splits, the range starting at offset 0 reports the whole file's count and the
file's other ranges report no rows, so no split reads the Parquet footer or any
data, and the vector is read once per file.
Counts with a filter or of a column, and every other aggregation, read the data
and apply the vector. Every split of a file with a deletion vector that reads
data reads the whole vector.

A deletion vector that is missing, corrupt, truncated, unsupported, or
inconsistent with the catalog fails the query; it is never treated as "no
deleted rows". Validated conditions include the container and blob structure,
the blob checksum, the blob's declared length, the vector's bitmap encoding, the
blob's `referenced-data-file` when the writer set one, that the catalog's delete
count equals the vector's cardinality, and that every deleted position lies
inside the row-count bound. Scans use the Parquet footer's physical row count;
metadata-only counts use the catalog's record count and do not independently
read the Parquet footer.

Deletion vectors larger than 256 MiB, compressed puffin footers, and bucket
counts larger than the vector that declares them can hold are refused. Footer
JSON is limited to 64 KiB and 16 levels of nesting. The streaming footer parser
has a separate 1 MiB memory reservation.

The connector checks bitmap headers and payload lengths before deserialization
and reserves the input, decoded objects, backing arrays, and temporary decoder
arrays against query memory before allocating them. There is no fixed ratio
between serialized and decoded size. Retained bitmap memory remains charged
until the split closes; a metadata-only count releases it before returning.

(hoglake-split-planning)=
## Split planning

A file no larger than `hoglake.max-split-size` is read by one split. A larger file
is divided into consecutive byte ranges, each read by its own split, so several
workers or threads read a large file in parallel. A split reads the row groups that
start inside its range; the ranges of a file together read every row group exactly
once. Splits are planned from the file sizes in the catalog's scan response, without
opening any file, so planning costs the same single REST call however large the
files are.

The connector requests the catalog's row-group start offsets on every read scan
(`include=split_offsets`). When the scan response lists a file's offsets in
`split_offsets`, ranges are cut on those offsets: consecutive row groups are packed
into one range while they fit within `hoglake.max-split-size`, and a row group larger
than that is a range of its own. Without usable offsets, a file is cut into equal ranges of
`hoglake.max-split-size`, the last one shorter; a range that holds no row-group start
reads only the footer and returns no rows. The catalog's `footer_size`, when known,
lets each split fetch the Parquet footer in a single request. A catalog too old to
serve row-group offsets or per-file column bounds is detected, and planning proceeds
without them.

Every range of a file that reads data needs the file's whole Parquet footer, which for a file with
many row groups is megabytes of metadata that is costly to decode. Each worker keeps
the decoded footers of the files it has recently read, so the ranges of a file read
by one worker decode its footer once between them, and later queries reading the
same file on that worker do not read or decode it again. Footers are keyed by file
location, registered data-file ID, and length.
`hoglake.parquet-footer-cache.max-size` bounds the cache by the footers' serialized
size; decoded footers occupy more heap memory than that,
and a footer larger than the whole bound is not cached. To keep a hot table's footers
cached, size the bound to at least the sum of the `footer_size` of its data files.
This cache is separate from
[filesystem caching](hoglake-filesystem-caching), which caches bytes and so still
leaves every range to decode the footer. The cache's request, load, hit-rate and
miss-rate statistics are exported over JMX as
`io.trino.plugin.hoglake:type=HoglakeParquetFooterCache,name=<catalog>`, and
each split reports whether it hit the cache (`footerCacheHits`,
`footerCacheMisses`) and how many row groups it read after pruning
(`rowGroupsRead`, `rangeWithNoRowGroups`) as connector metrics, which
`EXPLAIN ANALYZE VERBOSE` shows summed over the query.

Because of the footer cache, an extra split costs little more than a cache hit
and reader setup, so the default of `256MB` favors balance over fewer splits.
Hoglake's row groups average around 150 MiB, so a 256 MB range holds about two
of them. A large file is then read as many short splits, which threads pick up
as they become free, rather than a few long ones that the query must wait for.
If a table's row groups are much larger than that, raise
`hoglake.max-split-size`, since a range smaller than a row group often holds no
row-group start and returns no rows.

Splits are weighted by the share of `hoglake.max-split-size` they cover, so the
scheduler assigns more short ranges than full ones to each worker.

A query that reads no column and has no pushed-down predicate, such as
`SELECT count(*) FROM t`, is answered from the catalog's record counts without
opening any data file, so it is planned as one whole-file split per file
regardless of `hoglake.max-split-size`. A count with a predicate, or of a
column, reads the files and keeps byte-range splits and file pruning.

Files are also pruned at planning from the catalog's per-file column bounds. When
a query's pushed-down predicate constrains columns of a supported type, the scan
request asks the catalog for those columns' statistics only, and a file whose
bounds cannot satisfy the predicate gets no splits, so it is neither opened nor
scheduled. The supported types are `BOOLEAN`, `INTEGER`, `BIGINT`, `REAL`,
`DOUBLE`, `DATE`, `VARCHAR`, `TIMESTAMP(6)` and `TIMESTAMP(6) WITH TIME ZONE`;
`REAL` and `DOUBLE` columns prune only when the catalog reports that the file
holds no NaN values. A file is always read when the catalog has no statistics
for it (its stats are pending or failed), when a constrained column has no
recorded bounds in it, or when a bound cannot be decoded. A column that holds
only nulls in a file prunes that file for any predicate that rejects nulls.
Pruning never changes results: the engine still evaluates every predicate on
the rows it reads.

(hoglake-table-statistics)=
## Table statistics

The connector gives the [cost-based optimizer](/optimizer/cost-based-optimizations)
each table's row count, which `SHOW STATS` shows. It is the total Hoglake returns
when the connector resolves the table at the snapshot the query reads, so it
describes that snapshot and costs no extra request. Like Hoglake's total, it
counts the rows that deletion vectors mask. In a transaction, the rows the
transaction has written to the table are added.

The row count is unknown when Hoglake returns no exact total for that snapshot:
the first read of a remote table in a transaction (see [](hoglake-remote-schemas)),
or a server that does not send them. The connector reports no column
statistics, such as data sizes, null fractions, value ranges or distinct value
counts, and `ANALYZE` is not supported.

## Read consistency and limitations

Each table handle pins the catalog snapshot and resolved columns during planning.
File planning reads that snapshot. If it expires during a query, the query fails
with `HOGLAKE_SNAPSHOT_EXPIRED`; retry the query to plan against a retained snapshot.

Parquet columns bind by field ID. Fields without IDs fall back to column names.
Columns absent from older files produce nulls.

Query predicates are used to prune Parquet row groups using compatible statistics.
For `timestamp(6) with time zone`, value pruning supports UTC-adjusted Parquet
`INT64 TIMESTAMP(MICROS, true)` columns. Bounds are compared as UTC instants,
independent of their displayed offsets. Other timestamp precisions and encodings
retain value predicates as residuals.
Trino retains the residual filters to evaluate matching rows. Missing or unusable
statistics do not exclude data. UUID bounds are not used because their ordering
differs from Parquet's binary ordering.

Catalog file pruning is not available:
the Hoglake scan API exposes statistics state but no per-file column bounds.
The connector does not support time-travel SQL.
Only Hoglake's `puffin-dv` deletion-vector format is read; any other format
fails the query. Equality deletes and any other row-level delete representation
are not read. SQL `DELETE`, `UPDATE` and `MERGE` write compatible vectors.

(hoglake-remote-schemas)=
## Remote schemas

A catalog can hold remote schemas, which another Hoglake serves through the
catalog's server. The server marks them with `"remote": true`. The connector asks
the server for each schema it reads, once per transaction. It also asks for a
schema that the namespace listing leaves out, so a caller can open a remote schema
that its listing does not show.

- A remote table's snapshots belong to the catalog that holds it. The first read of
  the table in a transaction names no snapshot. The snapshot that read resolved
  pins the table, and every later read of the table in the transaction uses it.
  This catalog's snapshot is never sent to a remote schema. Each table is
  consistent at its own snapshot; tables of different catalogs are not read at
  one common point in time.
- Remote schemas are read-only. Writes, DDL and `add_files` on a remote table,
  `CREATE TABLE` in a remote schema, and `DROP SCHEMA` of one fail with
  `NOT_SUPPORTED` before any file is written or any change is sent.
- A remote table has a row count only when it was read at its pin, so the first
  reference to it in a transaction has none.

## Writing tables

The connector supports `CREATE TABLE`, `INSERT INTO`, and `CREATE TABLE AS SELECT`
(CTAS) in an existing Hoglake namespace:

```sql
CREATE TABLE hoglake.analytics.measurements (id bigint, value double, label varchar);
INSERT INTO hoglake.analytics.measurements VALUES (1, 12.5, 'sample');
CREATE TABLE hoglake.analytics.measurement_copy AS
SELECT * FROM hoglake.analytics.measurements;
```

Writes use the catalog's `data_path` and the connector's filesystem credentials.
Bucket roots such as `s3://example-bucket` and paths with or without a trailing
slash are supported.
These credentials need permission to create objects and remove aborted uploads.
No separate write configuration is required. Files use Snappy-compressed Parquet
with catalog field IDs, a target size of 128 MiB, and deferred catalog statistics.
The Hoglake hydrator can populate these statistics later; rows are readable immediately.

The scalar types listed above, `TINYINT`, `SMALLINT`, `TIMESTAMP(9)`, native
`VARIANT`, and recursive `ARRAY`, `MAP`, and named `ROW` types are writable.
New type support requires `recursive-write-schema-v1`: deploy the server to all
replicas before updating the connector. Bounded `VARCHAR` becomes unbounded;
`TIME` and zoned timestamps normalize to precision six, and unzoned timestamps
normalize to six or nine without rounding. Precision above nine for unzoned
timestamps, precision above six for time/zoned timestamps, and `CHAR` are rejected.
Nanosecond timestamps must fit signed int64 nanoseconds (approximately 1677–2262);
out-of-range values fail before file registration.

Every nested catalog node retains its field ID and nullability. Map keys are
required. Omitted nullable columns receive nulls; required nested values are
checked only when their parent exists. Reads bind nested row fields by ID after
external renames, and missing fields produce nulls. A historical row with none
of its fields remaining is refused because its null-versus-present state cannot
be recovered by this reader. SQL nested field evolution remains separate from
whole-column type changes.

Existing Hoglake columns also support these lossless SQL mappings:

| Hoglake type | SQL type | Write constraint |
| --- | --- | --- |
| `uint8` | `SMALLINT` | 0 through 255 |
| `uint16` | `INTEGER` | 0 through 65535 |
| `uint32` | `BIGINT` | 0 through 4294967295 |
| `uint64` | `DECIMAL(20,0)` | 0 through 18446744073709551615 |
| `json` | `VARCHAR` | Valid JSON text, preserved without reserialization |
| `timestamp_s` | `TIMESTAMP(6)` | Whole seconds |
| `timestamp_ms` | `TIMESTAMP(6)` | Whole milliseconds |

SQL creation uses the canonical signed/string/microsecond mappings; it does not
infer unsigned or JSON catalog types from values. Unsigned 64-bit data requires
block conversion between decimal values and physical unsigned INT64, including
inside containers; this adds CPU and allocation cost. Unsigned predicates remain
residuals. Statistics remain field-ID keyed and are populated by the existing
server hydrator. VARIANT columns are written unshredded unless they declare a
shredded layout, see [](hoglake-shredded-variant).

Every `VARIANT` value is written with the fields of each object in field name
order, and with a `sorted_strings` flag only on a dictionary that is sorted, at
any depth and whether or not the column declares a layout. Some writers, such as
DuckDB, write values without both, and reads copy values as they are, so an
`INSERT ... SELECT` from such files repairs them. A value whose encoding is
invalid, such as a truncated value or an object with two fields of the same
name, fails the write with `CONSTRAINT_VIOLATION`, and the message names the
column. A repair rebuilds a value it changes recursively, so such a value fails
the write if it nests more than 1000 levels deep; values without defects are
written at any depth. A SQL NULL and a variant null, such as
`CAST(JSON 'null' AS VARIANT)`, are written as they are in every position: the
first as a NULL, the second as a non-NULL value that is a variant null. A
`NOT NULL` column refuses a SQL NULL and accepts a variant null.

An insert registers all its files in one catalog commit. Its table UUID and read
snapshot guard against concurrent table replacement or schema changes. Concurrent
appends are allowed. Empty inserts do not create files or commits. A schema
change after the insert read the table, such as a new `VARIANT` layout, fails
the insert with `TRANSACTION_CONFLICT` and a message that contains
`ddl_since_read_snapshot`. No file is registered, and the insert must run again
so that it writes the new layout.

CREATE and CTAS require a server advertising `atomic-table-creation-v1`.
The connector prepares an unpublished operation, writes its files, then publishes
the table and all initial files in one atomic catalog transaction. The target must
still be absent at publication. No temporary table or rename is used.

Preparation returns stable field IDs and an operation-specific write path. A lost
publication response is resolved through the durable operation receipt, with one
identical retry if the operation is still prepared. If recovery remains unavailable,
the error includes the operation ID for inspection. Rollback aborts the operation;
it never drops a table. A committed operation remains committed even after later
renames or drops. The server retains terminal receipts and expires unpublished
operations after 24 hours, so longer-running creations must be retried as new queries.
There is no fallback to the old staging-table protocol on older servers.

INSERT, UPDATE and MERGE
support partitioned and sorted tables. DELETE and delete-only MERGE support both layouts. TASK and QUERY execution retries require `claimed-uploads-v1`, `idempotent-append-v1`, and `atomic-table-creation-v1`. The writer applies the live sort specification to each new file.

Servers advertising `idempotent-append-v1` support recovery of one INSERT
operation. The connector creates one operation ID in `beginInsert` and sends it as
`idempotency_key` with a deterministic commit payload through `/commit/prepared`,
which requires the key and prevents older replicas from silently ignoring it.
After a timeout, connection loss, or invalid success response, it checks `/commit/receipts/{operation}` and
allows at most two identical commit retries, followed by a final receipt check.
Recovery uses exponential backoff with jitter (100–200 ms, 200–400 ms, then
400–800 ms) and honors `Retry-After` on HTTP 429 and 5xx responses. After the
initial request, all recovery waits and requests share one
`hoglake.client.request-timeout` budget (two minutes by default). A hint that
exceeds the remaining budget ends recovery without sending another request.
A missing receipt does not
mean the original request stopped. If recovery remains unresolved, the error
reports an unknown outcome and the operation ID. The receipt remains valid after
later writes, rename, drop, or snapshot expiry; server receipts do not expire.

Deploy the supporting server before the connector. Servers without the capability
retain single-attempt INSERT behavior. Receipt lookup requires the same token
as the catalog API: a Hoglake server whose auth mode is on verifies it like any
other request, and one whose mode is `off` relies on its network boundary. Recovery covers publication of one operation only:
manual SQL reruns create a new operation and can duplicate rows. Query and task
retries remain unsupported. Files handed to the coordinator are not
deleted on an ambiguous commit failure, to avoid removing committed data. Failed
writes can therefore leave unregistered objects for operator cleanup.

## Table lifecycle

`DROP TABLE`, same-schema `ALTER TABLE ... RENAME TO ...`, and `TRUNCATE TABLE`
require the server capability `guarded-table-lifecycle-v1`. Deploy the supporting
Hoglake server before the connector. Cross-schema moves are unsupported.

These operations send the table UUID captured during planning. A reused name
cannot redirect a stale statement to a replacement table. Rename preserves the
UUID, schema, files and retained history. Truncate atomically clears live data
files and deletion vectors while preserving the UUID, schema, partition/sort
specifications, properties and row-id allocation. DROP and TRUNCATE do not
physically remove storage objects; normal retention and cleanup still apply.

The server records an author and a message for `DROP TABLE`, `TRUNCATE TABLE`,
`DROP SCHEMA`, and a `CREATE OR REPLACE TABLE` that replaces an existing table,
and refuses them without both. The connector sends the session user as the
author, and a message that names the statement and the query ID, such as
`Trino DROP TABLE, query 20261026_120000_00001_abcde`. It never sends the query
text. The server does not authenticate the author.

INSERT and TRUNCATE serialize at catalog publication. Inserts committed before
truncate are cleared; inserts planned before truncate and committed afterward
conflict. Fresh inserts can proceed. Truncate does not use drop/recreate.

Lifecycle requests have no durable operation receipt and are not automatically
retried by the connector. A timeout, malformed response or server failure may
leave the outcome unknown. Inspect table identity and snapshot history before
issuing a new statement: retrying TRUNCATE can erase intervening inserts.
Append receipt recovery, when supported by the connector, does not make
lifecycle requests idempotent. A server replay of an already committed INSERT
returns its original receipt after rename, truncate or drop, without adding data.

## Development

The connector builds and ships with this Trino fork, using the same SPI, Parquet,
and filesystem versions as the engine. Do not install a plugin built for a different
Trino version.

Build from the repository root:

```shell
./mvnw -pl plugin/trino-hoglake -am package -DskipTests
```

The plugin ZIP is produced under `plugin/trino-hoglake/target/` and is included in
the server distribution as `plugin/hoglake`. Standalone connector regression tests
live in this module. `TestHoglakeLiveWrites` is an opt-in integration test against
an isolated Hoglake server and S3-compatible bucket. Enable it with
`-Dhoglake.test.uri=<local-server-uri>` and
`-Dhoglake.test.s3-endpoint=<local-object-store-uri>`. It uses synthetic test
credentials and creates a unique test catalog. The default bucket is
`trino-write-test`; override its URI with `hoglake.test.data-path`. Set
`hoglake.test.root-path` to a separate empty bucket URI without a trailing slash
to also run the bucket-root regression. `TestHoglakeLiveWriteFailures` uses the
same server settings to verify ambiguous responses and concurrent DDL against
the real catalog through a fault-injecting local proxy.
The normal test run uses synthetic HTTP fixtures and does not require Docker.

### Atomic table replacement

`CREATE OR REPLACE TABLE` and `CREATE OR REPLACE TABLE AS SELECT` require the
server capability `atomic-table-replacement-v1`. Deploy the server first.
Replacement supports the same definitions and types as ordinary creation,
including CTAS reading the old target. The old table stays visible until one
atomic publication replaces its definition and data with a new table UUID.

The connector guards the target identity and snapshot observed during planning.
Concurrent target changes, including INSERT, rename, drop, truncate, replacement,
and compaction, reject publication. Absent targets use normal creation semantics.
Failed preparation, writes, or publication do not remove the old table. Lost
publication responses use the existing durable creation receipt; unresolved
outcomes do not authorize deleting uploaded files.

Existing retained snapshots remain readable through Hoglake's snapshot API;
Trino time-travel syntax remains unsupported. Changefeed windows crossing a
replacement require full-snapshot reconciliation against the new incarnation.

## Schema evolution

`CREATE SCHEMA`, empty `DROP SCHEMA`, and top-level `ALTER TABLE ... ADD COLUMN`,
`RENAME COLUMN`, and `DROP COLUMN` require `guarded-schema-evolution-v1`.
Deploy the supporting Hoglake server to all replicas before the connector.
Schema properties, custom owners, and `DROP SCHEMA ... CASCADE` are unsupported.
A namespace containing tables or views cannot be dropped. Deletion sends the
namespace identity returned by the server, so concurrent name reuse conflicts.

ADD COLUMN appends a nullable top-level column of any writable type.
Column positions, defaults, column properties other than `shredding`, and
nested-field changes are unsupported. Rename preserves the field ID. Drop retires the field ID; a later
column with the same name receives a new ID. Existing Parquet files remain
readable by field ID, with nulls for columns absent from the file. ADD and RENAME
are refused while live files lack field IDs or have pending or failed hydration; hydrate, rewrite,
or retire those files first. This prevents name binding from exposing a dropped
column's old values as a newly added column. The last column and partition/sort
source columns cannot be dropped.

Column changes carry the planned table UUID and read snapshot. Concurrent DDL,
name reuse, or replacement causes a conflict; unrelated table changes and ordinary
appends do not invalidate the DDL basis. Expired conflict history is rejected.
INSERT plans made before evolution conflict at publication; plan a new statement
against the evolved schema. A prepared replacement also conflicts if column
alteration commits first; if replacement commits first, the old UUID rejects the
alteration. These operations are serialized by the existing catalog commit lock.

SQL column type changes (`ALTER COLUMN ... SET DATA TYPE`) use the same
UUID, snapshot, and capability guards. The supported compatibility matrix is:

| Existing SQL type | Target SQL type |
| --- | --- |
| `TINYINT` | `SMALLINT`, `INTEGER`, `BIGINT` |
| `SMALLINT` | `INTEGER`, `BIGINT` |
| `INTEGER` | `BIGINT` |
| `REAL` | `DOUBLE` |

All other changes, including narrowing, decimal precision or scale changes,
temporal precision changes, same-type requests, and container changes, are
rejected. Promotions preserve field IDs and nullability. Historical Parquet
files retain their physical types and are widened by the reader; new files use
the promoted type. Predicates on widened historical physical columns remain
residuals to avoid interpreting Bloom filters with the wrong physical width;
these files can require more scanning. The server re-encodes statistics in the
same transaction.
Unsigned catalog types are not promoted through their signed SQL aliases.
Nested field evolution is a separate operation and is not enabled by this matrix.

Schema mutations have no durable receipt and are sent once. A lost response may
leave the outcome unknown; inspect the catalog before issuing another statement.
INSERT receipt recovery does not make schema mutations safe to replay.

### Row-level DELETE

`DELETE FROM table WHERE predicate` evaluates the predicate in Trino. Selected rows
carry the immutable catalog data-file ID and original Parquet file position, including
row-group offsets after pruning. Existing deleted positions are preserved. Workers
return compressed position sets, which the coordinator unions per file and publishes
as one atomic snapshot. Counts report newly deleted rows, including zero for repeated
or no-match deletes. Data files and prior deletion vectors remain available to retained
snapshots; DELETE does not change the table UUID.

### UPDATE and MERGE

`UPDATE` writes replacement rows and deletes the original physical positions.
`MERGE` supports matched UPDATE/DELETE and unmatched INSERT actions. Trino rejects
multiple source rows matching the same target row. Upserts provide SQL MERGE
semantics; they do not enforce unique keys. Unchanged columns, existing deletions
and historical snapshots are preserved. Affected-row counts count each update
once. Insert-only, delete-only, mixed and zero-row executions are supported.

Deploy the Hoglake server with `idempotent-mutation-v1` to **all replicas first**.
The connector requires that capability for DELETE, UPDATE and MERGE and uses
`/commit/mutations/prepared`. It publishes all appended files and vectors in one
snapshot, requiring a read snapshot, table UUID and operation ID. Empty delete
groups guard insert-only and zero-row statements. An older replica cannot silently
accept this contract. Any intervening target-table change conflicts, including
INSERT, DELETE, compaction, schema changes, truncate, drop/name reuse and replacement.
Unrelated tables may change. Rerun conflicting SQL from a fresh snapshot.
Replacement rows honor the live partition and sort specifications.

Publication recovery uses the same bounded receipt lookup and identical-request replay
as INSERT, with a full-payload mixed-mutation server contract. A missing receipt is not proof that
publication failed. After submission, the connector retains appended files and uploaded vectors even if
recovery or cancellation leaves the outcome unknown; the error reports the operation ID.
Before submission, failures leave the table unchanged. Worker abort cleans files
until fragment handoff; coordinator failure cleans newly uploaded vectors. Files
already handed off are preserved until publication or explicit upload reclamation
(see upload cleanup below). Legacy servers do not track these orphaned files.

Mutation sinks limit compressed position sets to 64 MiB per worker sink. The coordinator
separately limits aggregate fragment payloads and vector-construction working memory
to 64 MiB each. Retained fragments, decoded vectors, and encoding workspace are also
charged to query memory; either limit can reject a statement before publication.
Final vector construction runs on the coordinator;
explicit DML transactions stage the resulting vectors until commit.

### Partitioned writes

Use `WITH (partitioning = ARRAY['region', 'bucket(id, 16)', 'day(created_at)'])`
on CREATE TABLE or CTAS. Identity may also be written `identity(region)`.
Supported transforms are identity, bucket, year, month, day and hour. Sources may
be scalar columns or struct leaves using dotted paths; arrays, maps and VARIANT
cannot be sources. Truncate and hour on DATE are refused because the server's
cross-client transform contract does not define them. Bucket accepts the server's
explicit allowlist; unsigned 32/64-bit, alternate timestamp precisions, booleans,
floating-point and JSON sources are not bucketable.

Partitioned CREATE/CTAS and CREATE OR REPLACE require server capability
`atomic-partitioned-table-creation-v1`. Preparation uses a dedicated endpoint so an
old replica cannot silently ignore the spec. Publish installs the spec and all
initial files in one snapshot. Existing partitioned tables need no new server
contract for INSERT, UPDATE or MERGE. Updated rows route to their new partitions
and publish atomically with deletion of their old positions. Concurrent target
DDL conflicts with the write's pinned snapshot.

Partition strings match the Python writer: null remains JSON null, temporal
transforms floor before the epoch, timestamp identity retains six fractional
digits when nonzero, and nanosecond timestamp identity uses epoch nanoseconds.
Identity DATE and microsecond timestamps require years 1–9999 for cross-client
string compatibility. Timestamps with time zone use UTC. Partition expressions
use simple, case-sensitive column paths; quoted or punctuation-bearing names are
not supported in these expressions.

The writer groups each incoming page by partition and keeps one file open. This
bounds writer memory independently of partition cardinality. Interleaved
partitions can create smaller files; grouping input by partition keys improves
file sizes. Partitioning does not add scan pruning in this change.

### Sorted writes

Use `WITH (sorted_by = ARRAY['event_time DESC NULLS LAST', 'id ASC NULLS FIRST'])`
on CREATE TABLE or CTAS. The default is `ASC NULLS LAST`. Scalar columns and
struct-leaf paths use the same simple, case-sensitive names as partitioning.
Sort fields must be distinct, orderable scalar sources; repeated children and
VARIANT are refused. Combine `sorted_by` and `partitioning` on the same table.

Sorted creation requires server capability `atomic-sorted-table-creation-v1` and
uses a dedicated preparation endpoint that older replicas refuse. Sort and
partition specs publish atomically with initial data, including replacement.
INSERT, UPDATE and MERGE apply existing native sort specs without a new server
capability. Comparison follows Hoglake ordering on logical values, including
unsigned values exposed as wider signed or decimal types. Floating-point sort keys
order negative zero before positive zero and NaN after positive infinity, matching
Hoglake compaction; original floating-point values remain unchanged.

Sorting applies within each output file, not across files or existing data.
The writer buffers one partition at a time, flushing at an estimated 32 MiB
including auxiliary keys and sort-position overhead (plus an incoming page).
Each sorted batch closes its files so later batches cannot break file ordering.
This costs CPU and memory and may produce smaller files than unsorted writes.

### Comments and custom properties

Table and column comments are persisted with snapshot history, including CREATE,
CTAS/replacement, `COMMENT ON`, and `ADD COLUMN ... COMMENT`. Custom annotations
use `WITH (extra_properties = MAP(ARRAY['owner.team'], ARRAY['analytics']))`.
`ALTER TABLE t SET PROPERTIES extra_properties = ...` replaces that map;
`extra_properties = DEFAULT` clears it. Keys are lowercase ASCII, at most 128
characters; `hoglake.`/`trino.` prefixes and storage-setting names are reserved.
At most 100 entries, values at most 4096 UTF-16 code units; comments at most 16384.
NUL is rejected. These annotations do not configure storage. Requires the server's
`versioned-table-metadata-v1` capability and additive V11 migration. Upgrade all server replicas before metadata
use: old DDL writers cannot preserve new versioned metadata. Old replicas
refuse metadata operations, and existing metadata-free operations remain compatible.


(hoglake-shredded-variant)=
### Shredded VARIANT columns

A top-level `VARIANT` column can declare a shredded layout with the `shredding`
column property, when `CREATE TABLE` or `ALTER TABLE ... ADD COLUMN` creates the
column. Writes then store the declared object fields and array elements in
Parquet columns of their own, following the Parquet Variant shredding
specification, and reads of a declared field can skip the columns of the others:

```sql
CREATE TABLE events (
    id BIGINT,
    properties VARIANT WITH (shredding = '{"type": "object", "fields": [
        {"name": "$browser", "type": "string"},
        {"name": "$screen_width", "type": "int64"},
        {"name": "price", "type": "double"},
        {"name": "tags", "type": "array", "element": {"type": "string"}}]}'));
```

The value is a JSON declaration, which the catalog stores in the column's
`type_params.shredding`. Each node has a `type`:

- `object` lists its `fields`, at least one. Each field has a `name`, a variant
  key in its original case; no two fields of an object can differ only by case,
  and a name cannot contain a NUL character or an unpaired surrogate.
- `array` has an `element`.
- `variant` stores a field in a value column of its own, without a type.
- `boolean`, `int8`, `int16`, `int32`, `int64`, `float`, `double`, `date`,
  `time`, `timestamp`, `timestamp_ns`, `timestamptz`, `timestamptz_ns`,
  `binary`, `string` and `uuid` are the Variant primitive types. `decimal4`,
  `decimal8` and `decimal16` also take an integer `precision`, at most 9, 18 and
  38, and an integer `scale`.

Objects and arrays nest at most 16 deep. A declaration has at most 1000 fields
and arrays, counted together, and the names on the way to a field are at most
1024 bytes of UTF-8. Each field and array adds columns to every data file, and
the file's footer repeats the names of each column, so these limits keep the
footer within what readers accept. A value that does not match the type
of its field stays in the value column, so reads always return the original
values. Integers go into a declared integer field of any width that holds them,
and decimals into a decimal field of the same scale whose precision holds them.
When JSON is cast to `VARIANT`, numbers with a fraction become `DOUBLE` values,
integers become `INTEGER` or `BIGINT` values, and only integers outside `BIGINT`
become decimals. So a `double` field holds the fractions of JSON-sourced
numbers, and a decimal field holds values cast from SQL `DECIMAL`, for example
in a `ROW`.

The connector refuses an invalid declaration with `INVALID_COLUMN_PROPERTY`
before it calls the server. The server checks declarations too; one it refuses
reaches the client as `INVALID_ARGUMENTS`. `SHOW CREATE TABLE` shows the
declaration as the catalog stores it, and `CREATE TABLE ... (LIKE ...)` copies
it. `CREATE TABLE ... AS SELECT` cannot declare a layout, so a replacement with
`CREATE OR REPLACE TABLE ... AS SELECT` creates its `VARIANT` columns without
one; to keep a layout, create the table with its columns, then insert. A
declaration cannot change after the column is created: no `ALTER` statement
changes it, and a different layout needs a new column. Files written before
keep their layout, because reads use the layout of each file.

A `VARIANT` field of a `struct`, `list` or `map` column can have a layout too,
which the catalog stores in that field's `type_params.shredding`; SQL column
properties apply only to top-level columns, so the server declares it. Writes
store each such field shredded at its position in the container. An invalid
declaration of a field fails writes with `HOGLAKE_INVALID_VARIANT_SHREDDING`,
naming the field's path, such as `payload.element.v`, with `element` for the
element of a list and `value` for the value of a map; the key of a map cannot
declare a layout. An invalid value of such a field fails the write with
`CONSTRAINT_VIOLATION`, naming the same path. The limits on fields and
names apply to each declaration, so the footer also repeats the names of the
containers above the field.

### Abandoned upload cleanup

Servers advertising `claimed-uploads-v1` provide durable ownership before each
Parquet or deletion-vector upload. Trino renews 24-hour leases during writes and
settles ownership atomically with publication. Unknown commit responses never
permit worker deletion. An operator can explicitly schedule expired claims with
`POST /v1/catalogs/{catalog}/uploads/schedule-expired`; the existing cleanup drain
checks retained references before deletion. No new background job is enabled.
Unclaimed older or foreign files are outside this cleanup mechanism. Permanent
fences prevent late commits and allow later sweeps to reclaim late-finishing PUTs.
This costs a claim request and durable row per file. Upgrade all server replicas
and apply V12 before use; old servers continue legacy writes without claim cleanup.
Writers idle past 24 hours can be fenced by an explicit reclamation and must retry
with new paths.

### Execution retries

With the required capabilities above, both `retry_policy = 'TASK'` and
`retry_policy = 'QUERY'` support CTAS, replacement, INSERT, UPDATE, DELETE and
MERGE. Trino retains the planned statement handle and operation ID while retrying
execution. Each worker attempt writes fresh claimed object paths, and Trino
selects the successful fragments. Only those fragments enter the atomic commit;
losing attempts remain invisible and can be reclaimed through the upload ledger.
Commit response recovery continues to use the same durable receipt.

Retries retain the original snapshot and table identity. They do not rebase a
conflicting mutation or revive an expired snapshot. Trino's retry policy still
determines which failures are recoverable: a coordinator process loss is not a
QUERY execution retry. Resubmitting SQL creates a new operation and can apply the
write again. Inspect the durable receipt when publication has an unknown outcome.
All server replicas must support claimed uploads before enabling write retries;
there is no fallback to unclaimed publication.

### Registering existing Parquet files

`ALTER TABLE ... EXECUTE add_files` registers Parquet files that a writer
outside Trino already put in the catalog's storage, such as a bulk export. It
can end the table's old data files in the same snapshot, so readers see the
old rows or the new rows, never a mix.

```sql
ALTER TABLE example.team_2.events EXECUTE add_files(
    location => 's3://bucket/warehouses/org/data/team_2/_backfill/events/day=2026-11-09/',
    file_prefix => 'run_17_',
    import_id => 'run_17',
    allow_missing => true,
    delete_on_failure => true,
    replace_range_column => 'timestamp',
    replace_range_start => '2026-11-09 00:00:00.000000 UTC',
    replace_range_end => '2026-11-10 00:00:00.000000 UTC');
```

The procedure returns the metrics `added_data_files` and `ended_data_files`.
It runs on the coordinator, and uses the filesystem and the catalog's
credentials. It needs the permission to insert into the table, and to delete
from it when it replaces data or sets `delete_on_failure`. The name and
properties match the DuckLake connector's procedure.

| Property | Meaning |
| --- | --- |
| `location` | A directory to list recursively. Files whose names end in `.parquet`, and start with `file_prefix` when it is set, are registered. It must lie in the catalog's data path. |
| `files` | An explicit list of files, instead of `location`. Exactly one of the two is required. |
| `file_prefix` | Registers only the files of `location` whose names start with it. |
| `import_id` | Required. A stable identifier of the import, 1 to 128 letters, digits, underscores or hyphens. |
| `expected_rows` | Refuses the statement unless the files to register hold exactly this many rows, counting files with no rows as zero. It is checked before any commit is sent, so `delete_on_failure` applies. `0` with no files is valid and ends the replaced days. Pass the row count of the export, so that a retry that finds the files already deleted fails instead of silently replacing the days with nothing. |
| `allow_missing` | Allows a table column that a file lacks, when the column is nullable. Default `false`. |
| `delete_on_failure` | With `location` only, restricted to a subdirectory inside the target table's namespace data path. Deletes unreferenced listed files when validation refuses any of them, before a commit is sent; files already registered in the catalog or under another table's write path are never deleted. Requires `DELETE` permission on the table. Default `false`. |
| `replace` | Ends every data file of the table in the same snapshot. |
| `replace_range_column`, `replace_range_start`, `replace_range_end` | Ends the data files of the days in `[start, end)`. All three are required together, and exclusive with `replace`. |

The statement is idempotent. The commit uses a key derived from the table's UUID and
`import_id`, so a repeat after `CREATE OR REPLACE TABLE` is not mistaken for the
earlier import, and a repeat that finds the commit already applied lists and reads
nothing and returns zero for both metrics. A lost response is resolved from
the server's receipt, as for INSERT. When only a receipt confirms a
replacement, whether the connector recovered it or the server replayed it, the
number of ended files is not known, and `ended_data_files` is `-1`. A failed commit never deletes files: a conflict is the server's answer,
and the same statement can be repeated.

Each file's footer is read, with bounded concurrency, and the file is refused
unless:

- it is a Parquet file. Files with no rows are skipped.
- every file column is a table column, bound by field ID and then by name.
  A table column that the file lacks is refused, unless `allow_missing` is set
  and the column is nullable.
- each column can be read as the table column's type. Physical types and
  logical annotations must match what the connector writes for the type, with
  these exceptions: a timestamp's UTC adjustment is ignored but its unit must
  match, and strings may lack the `STRING` annotation. Other differences,
  such as a wider integer, are refused. A table column that is not nullable
  needs a required file column, or statistics that prove it holds no nulls.
  Lists and maps need the standard three-level layout.

The table must be unpartitioned, or partitioned by one `day` field on a
top-level date or timestamp column. For a partitioned table each file must
hold one day: the smallest and largest value in the column's statistics must
fall in the same day, the column must hold no nulls, and the file must have
statistics. The partition value is registered with the file. A file that spans
two days is refused.

A range replacement needs the table partitioned by `day` of `replace_range_column`
on a date, timestamp or timestamp with time zone column. Both bounds must be
on UTC day boundaries, at most 3660 days apart, and every registered file must
fall in the range. A range that matches no data files is allowed, and with no
files only ends the days. A `location` with no matching file and no replacement
does nothing. An empty `files` list is accepted only with a replacement.

Registration without replacement requires the server capability
`idempotent-append-v1`, and replacement requires `atomic-partition-replacement-v1`;
deploy the server first. The replacement commit is one request that ends files
and appends files, guarded by the table UUID and the snapshot the statement
planned against. Concurrent changes to the table reject it, and the statement
can be repeated. Ended files are retired by the server's normal retention and
cleanup, not at commit. The procedure is not available in explicit transactions.

### Multi-statement DML transactions

Servers advertising `atomic-dml-transactions-v1` and `claimed-uploads-v1` support
explicit transactions containing INSERT, UPDATE, DELETE and MERGE on existing
tables. The first table lookup pins one catalog snapshot for the transaction.
Subsequent statements read that snapshot plus their own staged inserts and
vectors, including updates or deletes of rows inserted earlier in the transaction.
Other sessions see none of those changes until commit. Commit publishes all
written tables in one catalog snapshot; rollback publishes nothing.

The connector provides repeatable reads with snapshot isolation. Concurrent data,
schema, compaction or identity changes to any written table reject the entire
commit. Read-only tables are not validated at commit, so write skew is possible;
SERIALIZABLE is rejected. READ COMMITTED and READ UNCOMMITTED receive the stronger
repeatable-read behavior. Metadata listing surfaces still list the current head.
Trino enforces the single write-catalog boundary; there is no distributed commit
across catalogs. CREATE/CTAS/replacement, ALTER, COMMENT, DROP, RENAME, TRUNCATE and
schema DDL require autocommit and are rejected inside explicit transactions before
catalog mutation.

Staging metadata is held on the coordinator, bounded to 64 MiB and 10000 staged
uploads per transaction (including superseded vectors). Files remain in object
storage under leased upload claims. Staged files have private negative IDs only
inside the connector; permanent positive file and row IDs are allocated at commit.
The transaction endpoint resolves vectors for staged files by the path of exactly
one same-table append in that commit. No physical rewrite is required to delete
newly inserted rows, and ordinary numeric file references retain their snapshot
checks. All other consumers read the usual committed files and vectors.

Commit uses one stable operation ID and durable receipt for the complete payload.
A lost response is recovered with that receipt; an unresolved outcome reports the
operation ID and preserves every object. A coordinator loss before publication
leaves no partial catalog changes, but its in-memory transaction cannot be resumed.
A loss during publication requires checking the receipt; SQL resubmission is a
new transaction. Rollback abandons known staged objects only before publication.
Losing attempts and superseded vectors remain eligible for explicit upload cleanup.
No permanent snapshot pin is created: retention can expire the read snapshot and
cause the transaction to fail. Long idle transactions are also subject to upload
lease expiry. Upgrade every server replica before enabling these writes.
