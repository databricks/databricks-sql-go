# Connection parameters reference

This is a reference for every connection parameter accepted by the driver — as a
**DSN parameter** (`?param=value`) and/or as a **connector option**
(`dbsql.WithX(...)`) — and whether each is supported on the **Thrift** (default)
backend and the **SEA / kernel** backend (`useKernel=true` / `WithUseKernel(true)`).

It is a companion to the [Connection properties](./README.md#connection-properties)
and [Choosing a backend](./README.md#choosing-a-backend-thrift-vs-seakernel)
sections of the README, laid out as one comparison matrix per concern.

## Legend

| Symbol | Meaning |
|:---:|---|
| ✅ | Supported and honored. |
| ❌ | Not supported — **rejected** at connect/execute (wraps `dbsqlerr.ErrNotSupportedByKernel` or `dbsqlerr.ErrRequiresKernelBackend`), never silently ignored. |
| ⚠️ | Accepted but not fully honored — either inert ("silently ignored") or only partially/conditionally honored. |
| — | Not applicable. |

For fixed-value constraints such as the kernel's port and scheme, ⚠️ means the
supported value is accepted but any other value is hard-rejected; it does not mean
an unsupported value is silently ignored.

**Backend selection.** Both backends are selected once per connection via
`useKernel` / `WithUseKernel(true)`. If the binary was **not** built with the
`databricks_kernel` tag, selecting the kernel backend fails at connect
(wraps `dbsqlerr.ErrKernelNotCompiled`) — it never silently falls back to Thrift.
See [Building](./README.md#building).

Any parameter not listed below (e.g. `ansi_mode`) is passed through as a
**session parameter**. Both backends forward server-bound session confs; the kernel
preserves their names and values unchanged. The kernel's reserved client-result
keys are the exception: it consumes them locally and strips them before the SEA
wire. They are listed under [Kernel client-result confs](#kernel-client-result-confs).

## Endpoint & routing

| DSN parameter | Connector option | Thrift | Kernel | Default | Notes |
|---|---|:---:|:---:|---|---|
| *(host)* | `WithServerHostname` | ✅ | ✅ | *(required)* | Workspace hostname. |
| *(path)* | `WithHTTPPath` | ✅ | ✅ | required on Thrift except localhost; required on kernel unless `warehouseId` is set | Warehouse/endpoint HTTP path. On the kernel path, a bare warehouse id can be used instead. |
| *(port)* | `WithPort` | ✅ | ✅ | `443` for connector options; required in a DSN | The port is passed to the kernel as is, and the kernel validates it at connect. `0` leaves the host unchanged, and any other port connects to `host:port`. An IPv6 host needs brackets (`[::1]`, not `::1`), so the port becomes `[::1]:8443`. A non-default port already in the host (`host:8443`) wins over `WithPort` and the kernel logs a warning; a default port in the host (`host:443`) counts as no port, so `WithPort` applies. An invalid port (outside `0..65535`) or host (credentials, a path, query or fragment, an empty host, or an unbracketed IPv6 address) is rejected at connect with `InvalidArgument`. A non-default port's rejection wraps both `ErrInvalidKernelConfig` and `ErrNotSupportedByKernel`. Errors never include the host. With OAuth the kernel uses the same `host:port` for its OAuth endpoints; Thrift keeps OAuth on the bare host. |
| *(scheme)* | *(via `WithServerHostname`)* | ✅ | ⚠️ | `https` | Kernel accepts `https` only and rejects `http`. A bare `localhost` passed to `WithServerHostname` selects `http`; a scheme-less DSN, including localhost, is prefixed with `https`. |
| `warehouseId` | `WithWarehouseID` | ⚠️ | ✅ | | Bare warehouse id. The kernel normally prefers it over the HTTP path; a canonical path carrying `?o=` takes precedence so workspace-org routing is preserved. The Thrift backend **silently ignores** it. |
| `catalog` | `WithInitialNamespace` | ✅ | ✅ | | Initial catalog. Kernel applies it post-connect via `USE CATALOG`. |
| `schema` | `WithInitialNamespace` | ✅ | ✅ | | Initial schema. Kernel applies it post-connect via `USE SCHEMA`. |
| `useKernel` | `WithUseKernel` | ✅ | ✅ | `false` | Select the SEA/kernel backend. Requires a `databricks_kernel` build. |

## Authentication

| Method | DSN | Connector option | Thrift | Kernel |
|---|---|---|:---:|:---:|
| Personal access token (PAT) | `token:<t>@…`, or `accessToken=` / `authType=Pat` | `WithAccessToken` | ✅ | ✅ |
| OAuth machine-to-machine (M2M) | `clientID=` (or `clientId=`) + `clientSecret=` / `authType=OauthM2M` | `WithClientCredentials` | ✅ | ✅ |
| OAuth user-to-machine (U2M) | `authType=OauthU2M` | `WithAuthenticator` (u2m) | ✅ | ✅ |
| Custom / external / static token provider | — | `WithTokenProvider`, `WithExternalToken`, `WithStaticToken` | ✅ | ✅ |
| Custom authenticator | — | `WithAuthenticator(custom)` | ✅ | ✅ |
| Federated token provider | — | `WithFederatedTokenProvider`, `WithFederatedTokenProviderAndClientID` | ✅ | ✅ |

Notes for the SEA/kernel backend:

- A custom authenticator, token provider or federated token provider runs on every kernel request
  to the workspace (presigned CloudFetch downloads don't call it), as on Thrift: `Authenticate`
  gets a fresh `POST` request for the Thrift endpoint URL, not the kernel request's own method
  and path (the same method and URL a Thrift authenticator sees), and the `Authorization` and
  extra headers it sets are sent.
  `User-Agent`, `Content-Type`, `Content-Length`, `Host`, `Transfer-Encoding`,
  `Connection`, `Accept-Encoding`, `x-databricks-org-id`,
  `x-databricks-metadata-operation-type`, `x-databricks-sea-can-run-fully-sync` and
  `x-databricks-require-thrift-native-metadata` are ignored. A value with CR, LF or NUL
  fails the request. The caller's context and deadline reach the provider during execution;
  cancel requests retain context values but detach cancellation. Result fetches likewise
  retain the query's values and detach cancellation after execution, as does statement close
  after a query, matching Thrift. A result provider call already in flight at that transition
  can still observe caller cancellation; if an inline prefetch fails, the error surfaces during
  row iteration without an auth retry.
  Kernel-initiated or late callbacks may use a background context. A provider that ignores
  its context cannot be interrupted by the driver.
- On the kernel backend, the kernel exchanges foreign-issuer JWTs with the JWT-bearer grant
  using its own TLS and proxy settings. It caches an exchanged token until 40 seconds before
  expiry; a token valid for 40 seconds or less is used once, not reused. A failed exchange falls
  back to the source token for up to 60 seconds. On Thrift, the driver's wrapper performs the
  exchange; it does not apply `WithSkipTLSHostVerify`.
- An authenticator error fails the request at once; Thrift retries it under `WithRetries`.
  The driver preserves the error identity when its message matches exactly, but a concurrent
  or earlier failure with the same text can be mistaken for it. The connection and its session
  stay usable. The kernel also calls the authenticator once before its first request at connect.
- **U2M** is interactive: on a cache miss, connecting launches the browser to complete the
  login. Use PAT or M2M for headless connects (they need no browser).
- On the kernel path U2M always uses the in-house `databricks-sql-connector` OAuth app and
  fixed `sql` + `offline_access` scopes, **uniformly across clouds** — it does not forward a
  custom client id or custom scopes. This matches Thrift on AWS/GCP; on **Azure** it
  deliberately differs (Thrift uses the Entra-direct app id / `user_impersonation` scope,
  while the kernel drives a single in-house workspace-federated flow).
- The **connect-context deadline is not honored mid-connect** on the kernel path for *any*
  auth (not just U2M): the context is checked only at entry to session-open, then the
  kernel's blocking session-open runs uninterruptibly, so a slow warehouse cold-start or a
  connect-time network partition can block past the deadline. U2M's browser login is the
  most visible case, but PAT/M2M are equally uninterruptible mid-connect — this is a kernel
  C ABI limitation, not U2M-specific.
- OAuth **U2M** on-disk token caching is controlled by `WithTokenCache` / the `tokenCache`
  DSN param — see the table just below. In-session token *refresh* is always owned by the
  kernel regardless of this flag.

### OAuth U2M token cache

| DSN parameter | Connector option | Thrift | Kernel | Default | Notes |
|---|---|:---:|:---:|---|---|
| `tokenCache` | — | ⚠️ | ✅ | `false` (disabled) | **Kernel U2M-only.** Persists the U2M refresh token to an encrypted on-disk cache in the kernel's OS config directory, so a later process skips the browser login. `tokenCache=true` requires `useKernel=true` and is rejected on Thrift with `ErrRequiresKernelBackend`; `tokenCache=false` is a harmless no-op there. No effect on PAT/M2M; enable-flag only (no passphrase surface). |
| — | `WithTokenCache(bool)` | ❌ | ✅ | `false` (disabled) | Either value allocates kernel-only configuration, so even `WithTokenCache(false)` is rejected on Thrift unless paired with `WithUseKernel(true)`. |

## Query execution

| DSN parameter | Connector option | Thrift | Kernel | Default | Notes |
|---|---|:---:|:---:|---|---|
| `maxRows` | `WithMaxRows` | ✅ | ⚠️ | `100000` | Max rows per fetch. On the kernel path the kernel manages paging, so this is accepted but has no effect. |
| `timeout` | `WithTimeout` | ✅ | ❌ | no timeout | Server-side query timeout, in seconds. On the kernel path use the `STATEMENT_TIMEOUT` session parameter instead. |
| — | `WithClientQueryTimeout` | ❌ | ✅ | legacy 600s ceiling | Client-side execution deadline through terminal-state mapping. Zero or the maximum `time.Duration` is unlimited. Connector-only; no DSN spelling. |
| `userAgentEntry` | `WithUserAgentEntry` | ✅ | ✅ | | Identifies your application (partners/ISVs), format `<isv-name+product-name>`. |
| *(session param)* | `WithSessionParams` | ✅ | ✅ | | Arbitrary server session confs (e.g. `ansi_mode`, `STATEMENT_TIMEOUT`, `QUERY_TAGS`) are forwarded unchanged. |
| *(via session param)* | `WithQueryTags` | ✅ | ✅ | | Session-level query tags (serialized into `QUERY_TAGS`). |
| `timezone` | `WithSessionParams(timezone=…)` | ✅ | ✅ | | Session time zone (e.g. `America/Los_Angeles`). |
| `enableMetricViewMetadata` | `WithEnableMetricViewMetadata` | ✅ | ⚠️ | `false` | Enables metric-view metadata (sets `spark.sql.thriftserver.metadata.metricview.enabled=true`). Both paths forward the identical conf. Whether it takes effect on the SEA/kernel path depends on server-side SEA support (PECOBLR-4142). |
| `reportUnknownRowsAffected` | `WithReportUnknownRowsAffected` | ✅ | ✅ | `false` | `RowsAffected()` returns `(0, errors.ErrRowsAffectedUnknown)` for an absent count; reported counts (including 0) and `LastInsertId()` are unchanged. Client-side only. |

### Kernel session confs

The kernel forwards server-bound `WithSessionParams` entries unchanged and lets the
server validate them. An unsupported key may therefore fail session creation or a later
statement instead of being dropped client-side.

Notes:

- Boolean-valued keys should use the exact strings `"true"` / `"false"` — the kernel does
  not pre-validate values and forwards them as-is.
- `WithCloudFetch(false)` fetches complete results through the SQL connection
  without cloud-storage downloads. On the kernel backend, this option takes
  precedence over conflicting session parameters. Servers without paged inline
  support return a configuration error at session creation or statement execution;
  the driver does not fall back to storage downloads.

### Kernel client-result confs

These reserved keys may be supplied as DSN parameters or through
`WithSessionParams`. The kernel consumes them locally and strips them before the SEA
wire. Thrift does not interpret them as client settings: it forwards them as ordinary
server session confs, where they may be rejected or have no effect. Use the dedicated
Thrift options where available.

| DSN / session-conf key | Dedicated connector option | Thrift | Kernel | Default | Notes |
|---|---|:---:|:---:|---|---|
| `cloudfetch_enabled` | `WithCloudFetch` | ⚠️ | ✅ | `true` | Set `false` to fetch complete results without cloud-storage downloads. Use `WithCloudFetch` for the standard option on either backend. |
| `cloudfetch_link_prefetch_window` | *(none; use `WithSessionParams`)* | ⚠️ | ✅ | `10` | Number of presigned Cloud Fetch links prefetched ahead of the consumer. |
| `cloudfetch_max_chunks_in_memory` | `WithKernelMaxChunksInMemory` | ⚠️ | ✅ | `maxDownloadThreads` when set; otherwise `16` | Downloading and queued chunks ahead of consumption; excludes consumer buffers. Values above 256 are clamped with a warning. |
| `inline_max_chunks_in_memory` | *(none; use `WithSessionParams`)* | ⚠️ | ✅ | `4` | Inline-Arrow prefetch window; `1` disables prefetching. |
| `complex_types_as_json` | *(none; use `WithSessionParams`)* | ⚠️ | ✅ | `false` | Render ARRAY / MAP / STRUCT / VARIANT / GEOMETRY / GEOGRAPHY as JSON text. |
| `intervals_as_string` | *(none; use `WithSessionParams`)* | ⚠️ | ✅ | `false` | Render INTERVAL / DURATION values as canonical Databricks text. |

Client-result key matching is case-insensitive. Boolean values are `true` or `false`
(case-insensitive, with surrounding whitespace ignored); window values must be
positive integers. Invalid values supplied through the mixed session-conf map are
ignored with a warning and still stripped from the SEA wire.

## HTTP client / retry

| Connector option | Thrift | Kernel | Default | Notes |
|---|:---:|:---:|---|---|
| `WithRetries(retryMax, waitMin, waitMax)` | ✅ | ✅ | `4`, `1s`, `30s` | Retry attempts and exponential-backoff bounds. `retryMax < 0` disables retries. |
| `WithKernelRetryOverallTimeout(d)` | ❌ | ✅ | kernel default (900s) | Cumulative retry budget across all attempts. No Thrift equivalent. |
| `WithKernelMaxConnections(n)` | ❌ | ✅ | kernel default (100) | Maximum idle HTTP connections retained per host, not a hard concurrency cap. `n` must be positive. |

## Result rendering

| DSN parameter | Connector option | Thrift | Kernel | Default | Notes |
|---|---|:---:|:---:|---|---|
| `useArrowNativeDecimal` | `WithArrowNativeDecimal` | ✅ | ⚠️ | `false` | Thrift: return DECIMAL as native Arrow `decimal128` (lossless string when scanned via `database/sql`). The kernel path already renders DECIMAL as the exact string regardless, so the flag is inert there. |
| | `WithKernelDecimalAsFloat(b)` | ❌ | ✅ | `false` | Scan top-level DECIMAL as lossy `float64` instead of the exact string. |
| `enableGeoSpatialSupport` | `WithEnableGeoSpatialSupport(b)` | ❌ | ✅ | `false` | `true`: return top-level GEOMETRY / GEOGRAPHY as EWKB `[]byte` with the per-row SRID embedded and a `sql.RawBytes` scan type; `GetArrowBatches` retains the full `{srid,wkb}` struct with OGC WKB. `false`: return WKT / EWKT strings with a `string` scan type. Both modes report the server SQL name including its declared SRID, such as `GEOMETRY(0)`, `GEOGRAPHY(4326)` or `GEOMETRY(ANY)`, rather than the bare names previously reported in enabled mode. |

Match the family before `(` when selecting a geospatial decoder. Thrift also
reports the full server SQL name, falling back to `STRING` without a readable
Arrow schema; its value representation is unaffected by this kernel-only option.

Apart from the geospatial representation selected above, results render **byte-for-byte
identically** on both backends (scalars,
DECIMAL as exact string, TIMESTAMP rendered in the session time zone,
TIMESTAMP_NTZ with wall-clock fields preserved in a `time.Time` with a UTC location,
INTERVAL, nested ARRAY / MAP / STRUCT and VARIANT as JSON, and BINARY as
`sql.RawBytes`). The default `enableGeoSpatialSupport=false` on the kernel path
matches the Thrift path's WKT / EWKT geospatial values.

On Thrift, TIMESTAMP_NTZ handling requires native timestamp fields in the
server-supplied Arrow schema. Without that schema, NTZ still reports `TIMESTAMP`
and uses session-location handling. String timestamps (`UseArrowNativeTimestamp=false`,
an internal setting) and non-Arrow values also retain legacy session-location parsing.

## Cloud Fetch

| DSN parameter | Connector option | Thrift | Kernel | Default | Notes |
|---|---|:---:|:---:|---|---|
| `useCloudFetch` | `WithCloudFetch` | ✅ | ✅ | `true` | Set false to fetch complete results through the SQL connection without direct cloud-storage access. |
| `maxDownloadThreads` | `WithMaxDownloadThreads` | ✅ | ✅ | Thrift `10`; kernel `16` | CloudFetch download window. On the kernel, bounds downloading and queued chunks ahead of consumption, excluding consumer buffers. Not a byte limit. An explicit value <= 0 warns and uses 10. |
| | `WithKernelMaxChunksInMemory(n)` | ❌ | ✅ | `maxDownloadThreads` when set; otherwise `16` | Positive values override the standard setting and raw chunk session parameters. |

The kernel snapshots these options when connecting. A positive
`WithKernelMaxChunksInMemory` wins over a case-insensitive
`cloudfetch_max_chunks_in_memory` session parameter, which wins over
`WithMaxDownloadThreads`. Values above 256 are clamped. Invalid raw chunk
parameters warn and retain the kernel default of 16. These settings count
chunks, not bytes, and do not include consumer or application buffers.

## TLS

| Connector option | Thrift | Kernel | Notes |
|---|:---:|:---:|---|
| `WithSkipTLSHostVerify()` | ✅ | ✅ | Disable TLS chain + hostname verification. **Use only for internal private-link hostnames** — susceptible to machine-in-the-middle attacks. On the kernel path it maps to the kernel's "accept self-signed" + hostname-skip (relaxes both chain and hostname, matching Thrift). |
| `WithTransport(http.RoundTripper)` | ✅ | ✅ | Supply a custom HTTP transport (custom CA, mTLS, proxy, request signing, tracing). On the kernel path it carries every request; see [Custom transport on the kernel path](#custom-transport-on-the-kernel-path). |
| `WithKernelTrustedCerts(pem)` | ❌ | ✅ | Add a PEM CA bundle on top of the system roots (for a re-signing proxy / on-prem CA). Needed because the kernel's rustls stack does not read `SSL_CERT_FILE`. Rejected on Thrift (use `WithTransport` there). |
| `WithKernelClientCertificate(certPEM, keyPEM)` | ❌ | ✅ | Client-certificate **mTLS** identity: a paired PEM certificate + unencrypted private key. Both must be non-empty (an empty pair wraps `ErrInvalidKernelConfig`); the certificate may include intermediates, and a PKCS#8 key is recommended across kernel TLS backends. Server chain/hostname verification stay strict and independently configurable. Rejected on Thrift (`ErrRequiresKernelBackend`) — use `WithTransport` with `tls.Config.Certificates` there. Requires a kernel build pinning [databricks-sql-kernel#289](https://github.com/databricks/databricks-sql-kernel/pull/289) (see `KERNEL_REV`). |
| `WithKernelSkipHostnameVerify()` | ❌ | ✅ | Skip **only** the hostname check while keeping chain validation (finer-grained than `WithSkipTLSHostVerify`). Rejected on Thrift. |

### Custom transport on the kernel path

With `WithTransport`, the kernel sends every HTTP request of the session through the
transport: SQL Statement API calls, OAuth token and OIDC discovery requests, CloudFetch
downloads, telemetry and feature flags. The kernel still adds authentication and other
headers, retries failed requests and passes each request's deadline (the driver's
`ClientTimeout`, 900s by default) as the request's context deadline. The transport owns TLS, proxying, connection pooling and compression,
and the driver follows redirects with `http.Client` rules, as on the Thrift path.

- `WithKernelTrustedCerts`, `WithKernelClientCertificate`, `WithKernelSkipHostnameVerify`
  and `WithKernelProxy` cannot be combined with `WithTransport`: connecting fails with an
  error wrapping `ErrInvalidKernelConfig` that names the option. Configure them on the
  transport instead.
- As on the Thrift path, the `HTTP(S)_PROXY` / `NO_PROXY` environment and
  `WithSkipTLSHostVerify` are not applied; `WithKernelMaxConnections` has no effect.
- Unlike the Thrift path, OAuth token and OIDC requests also go through the transport.
- Errors are retried by kind: connection failures for every request, timeouts and other
  errors for idempotent requests only. TLS and certificate errors, a host name that does
  not exist and a proxy that rejects its credentials are never retried.
- A redirect from `https` to `http` is refused. The Thrift path follows it.
- Limits: Volume `PUT` / `GET` / `REMOVE` are already rejected on the kernel path, and
  Azure service-principal tenant discovery is not supported with a transport. If the
  kernel cancels a request already inside the transport, the Go call keeps running until
  its own request timeout expires; its result is discarded. Each response body,
  CloudFetch chunks included, is read in full and copied once more than without
  a transport.

Without `WithTransport`, the dedicated kernel TLS knobs cover the common reasons for a
custom transport:

| Reason for a custom `WithTransport` | Kernel option |
|---|---|
| Custom CA bundle (re-signing proxy / on-prem CA) | `WithKernelTrustedCerts(pem)` |
| Client-certificate mTLS | `WithKernelClientCertificate(certPEM, keyPEM)` |
| Skip hostname check (private-link host) | `WithKernelSkipHostnameVerify()` (hostname only) or `WithSkipTLSHostVerify()` (blanket) |
| HTTP proxy | `WithKernelProxy(...)` / `HTTP(S)_PROXY` env (see [Proxy](#proxy)) |

## Proxy

Both backends honor the standard `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY` environment
variables, including `socks5://` and `socks5h://` proxy URLs. Credentials go in the URL userinfo
(`socks5h://user:pass@proxy:1080`, RFC 1929 for SOCKS5). On both paths the variables are read
once per process and `ALL_PROXY` is ignored. Set them before the process starts: changing them
while it runs is not supported. For example, an unparsable value that is set and cleared again
between the first Thrift request and the first kernel connection is not detected, and the kernel
path then connects directly.

On the kernel path, Go decides the proxy for every destination exactly as on the Thrift path.
For each destination (scheme, host and port) the kernel connects to, whether the warehouse,
CloudFetch storage, an OAuth or identity provider host, telemetry, feature flags or a redirect
target, it asks the driver, which answers with `http.ProxyFromEnvironment` for that URL. The
kernel asks once per destination per session and uses that answer for every connection and request
to it. The warehouse host is decided as written in the DSN, as on the Thrift path, so `LOCALHOST`
is proxied while `localhost` is not. Ports compare as numbers, so a port written `0443` is `443`.
A destination the driver refuses fails the connection at once, without another dial. The
precedence is:

1. `WithTransport`: the transport owns proxying, and the environment is not used.
2. `WithKernelProxy`: that proxy and bypass list, used verbatim for every destination.
3. Otherwise the environment, decided by Go per destination, even when no proxy variable is set.

A `socks5://` proxy is used as `socks5h://`, so the proxy resolves host names, as with
`net/http`. An `https://` proxy's TLS connection uses the kernel's TLS settings.

Where the kernel path differs from the Thrift path, it fails closed: the request fails and
nothing connects directly. When the warehouse is affected, connect fails with
`ErrInvalidKernelConfig`.

- A `socks4://` or `socks4a://` proxy fails each destination that selects it. The Thrift path
  fails at the proxy handshake.
- A proxy URL with a scheme other than `http`, `https`, `socks5` or `socks5h` fails each
  destination that selects it. The Thrift path sends an HTTP `CONNECT` to it.
- A redirect from a plain-`http` destination to another scheme on the same host and port is not
  followed, so a proxy credential is never sent on a different route. The Thrift path follows it.
- A plain-`http` request that is redirected to a plain-`http` host behind a proxy with credentials
  reaches that proxy without them and fails with the proxy's 407. The Thrift path sends them.
- A set `HTTPS_PROXY` (or `HTTP_PROXY`) that Go cannot parse, such as one with an unescaped `%`
  in the password, fails every destination of that scheme, including `NO_PROXY` hosts. This
  holds for the rest of the process once such a value was set at startup or at the first kernel
  connection, even if it is fixed later. The Thrift path ignores the variable and connects directly.

One difference does not fail closed. Hosts the server hands out (a CloudFetch link, an OAuth or
identity provider host, a redirect target) are matched case-insensitively on the kernel path, so
an upper-case `LOCALHOST` there connects directly. The Thrift path proxies it when
`HTTPS_PROXY` (or `HTTP_PROXY`) is set, because Go's `localhost` exemption is case-sensitive.

What changes for existing kernel-path users of these variables (nothing changes without them):

- `.example.com` and `*.example.com` no longer bypass `example.com` itself.
- A `host:port` entry applies only to that port, for every host.
- `NO_PROXY` entries are no longer dropped to keep a proxied warehouse proxied.
- `ALL_PROXY` is no longer used.
- Names under `localhost`, other than `localhost` itself, are proxied unless listed.
- Non-ASCII `NO_PROXY` entries match their punycode host.
- A `socks4://` or `socks4a://` proxy now fails every destination that selects it, including
  CloudFetch storage when `NO_PROXY` bypasses the warehouse.

| Connector option | Thrift | Kernel | Notes |
|---|:---:|:---:|---|
| *(environment)* | ✅ | ✅ | `HTTP(S)_PROXY` / `NO_PROXY`, decided by Go per destination on both paths. |
| `WithKernelProxy(KernelProxy{URL, Username, Password, BypassHosts})` | ❌ | ✅ | Explicit proxy with out-of-band credentials (basic auth, or RFC 1929 for SOCKS5) and a structured bypass list — the "advanced" fields the env-var path can't express. Overrides the environment proxy; a malformed URL is rejected at connect. The URL is passed to the kernel verbatim: `http`, `https`, `socks4`, `socks4a`, `socks5` and `socks5h` are accepted, and `socks4` / `socks5` resolve host names locally while `socks4a` / `socks5h` resolve them at the proxy. The bypass list uses the kernel's matching rules. |

## Telemetry

Go wrapper telemetry applies to the default Thrift backend. When `enableTelemetry` is
left unset (the default), a server-side feature flag decides whether wrapper telemetry is
active; setting it explicitly overrides the flag. On the kernel backend, the Go wrapper
skips its telemetry interceptor so it does not duplicate kernel-owned telemetry for the
same connection and statements, and forwards the kernel-owned telemetry knobs into the
kernel config.

| DSN parameter | Thrift | Kernel | Default | Notes |
|---|:---:|:---:|---|---|
| `enableTelemetry` | ✅ | ✅ | unset (server flag decides) | Force telemetry on/off, overriding the server feature flag. On the kernel path, an unset value remains unspecified so the kernel-owned feature flag decides. |
| `telemetry_batch_size` | ✅ | ✅ | `200` wrapper default; kernel default when unset | Events per batch. Forwarded to the kernel only when explicitly set. |
| `telemetry_flush_interval` | ✅ | ✅ | `30s` wrapper default; kernel default when unset | Flush interval. Forwarded to the kernel only when explicitly set. |
| `telemetry_retry_count` | ⚠️ | ⚠️ | — | **Deprecated and ignored** (retries are owned by the HTTP client + circuit breaker); logs a one-time warning. |
| `telemetry_retry_delay` | ⚠️ | ⚠️ | — | **Deprecated and ignored** (see above). |

These telemetry knobs are **DSN-only** — there are no `WithX` connector options for them.
An app assembled with `NewConnector(...)` options rather than a DSN cannot tune telemetry:
wrapper telemetry falls back to the server feature flag (since `enableTelemetry` is
unset), kernel telemetry follows its server feature flag, and `telemetry_batch_size` /
`telemetry_flush_interval` use their backend defaults.

The Go wrapper telemetry interceptor is skipped on the kernel path so it does not
duplicate kernel-owned telemetry for the same connection and statements. See
[`telemetry/DESIGN.md`](./telemetry/DESIGN.md).
