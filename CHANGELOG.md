# Release History

## Unreleased

- Raise the minimum supported Go version from 1.26.11 to 1.26.12 for the December `net/http` and `mime/multipart` security fixes (GO-2026-7037, GO-2026-7039, GO-2026-7049, GO-2026-7051, GO-2026-7052). Go 1.27 users need 1.27.5 or newer for the same fixes.
- Update `github.com/goccy/go-json`, used by Apache Arrow, from 0.11.0 to 0.12.0 to clear CVE-2026-158876.
- Honor `WithLz4Compression` and `useLz4Compression` on the kernel backend. Omission preserves its enabled default; an explicit value overrides the raw session setting.
- Move `databricks_kernel.h` into `internal/backend/kernel/` so kernel-enabled builds succeed after `go mod vendor` (databricks/databricks-sql-go#635).
- Add the opt-in `WithLz4Compression` connector option and `useLz4Compression` DSN parameter for Thrift result compression. CloudFetch files and inline Arrow batches follow the server's compression metadata, including uncompressed responses.
- **Behavior change:** The kernel backend now calls custom authenticators and token providers on workspace requests, including after automatic Reyden recovery. Federated tokens refresh and are exchanged using the kernel's TLS and proxy settings.
- **Behavior change:** On Thrift, configuring `WithFederatedTokenProvider` before `WithServerHostname` now exchanges eligible tokens against the configured host instead of attempting an empty host and falling back to the raw token.
- **Behavior change:** On the kernel backend, `Rows.Close` now waits for the server to close the statement and returns any close error, as on Thrift.
- **Behavior change:** The kernel backend now runs Volume PUT, GET and REMOVE instead of rejecting them with `ErrNotSupportedByKernel`. With the staging context, the kernel transfers the file during execution, and local paths, with symlinks resolved, must be within the staging folders.

## v2.1.0 (2026-12-09)

### Driver changes

- Lower the minimum supported Go version from 1.27.3 to 1.26.11. Go 1.27 users need 1.27.4 or newer for the emSign certificate distrust and November security fixes. The `go.mod` minimum accepts every Go 1.27 patch, including 1.27.0 through 1.27.3.
- Read buffered kernel result batches without a runtime hop, falling back to a blocking fetch when needed.
- Honor `WithPort` and the DSN port on the kernel backend, including after automatic backend recovery, instead of rejecting a non-default port. IPv6 hosts need brackets, and a port the kernel rejects returns an error wrapping both `ErrInvalidKernelConfig` and `ErrNotSupportedByKernel`.
- **Behavior change:** Nested `DATE` and `TIMESTAMP_NTZ` text changes in every session time zone, UTC included, with no option to restore the old text. This covers `ARRAY` elements, `MAP` values and keys, and `STRUCT` fields (databricks/databricks-sql-go#604).
  - `DATE`: previously Arrow midnight shifted into the session zone, rendered with `time.Time.String()` layout `2006-01-02 15:04:05.999999999 -0700 MST`, e.g. `"2020-12-31 00:00:00 +0000 UTC"` (UTC) or `"2020-12-30 16:00:00 -0800 PST"` (America/Los_Angeles). Now `2006-01-02`, e.g. `"2020-12-31"`: the time (`00:00:00` in UTC) and zone are dropped, and the date is no longer shifted into the session zone.
  - `TIMESTAMP_NTZ`: previously `2006-01-02 15:04:05.999999999 -0700 MST` with `+0000 UTC`, e.g. `"2024-06-15 09:15:00.123456 +0000 UTC"`. Now `2006-01-02 15:04:05.999999999`, e.g. `"2024-06-15 09:15:00.123456"`.
- Render Thrift ARRAY, MAP and STRUCT values in linear time (databricks/databricks-sql-go#596).
- Add the opt-in `WithReportUnknownRowsAffected` option (DSN `reportUnknownRowsAffected`): `RowsAffected()` then returns `ErrRowsAffectedUnknown` when the server reports no count (databricks/databricks-sql-go#588).
- **Behavior change:** Bound each whole-transfer Thrift CloudFetch download attempt, including `WithTransport`, by the existing 900s `ClientTimeout`, and omit the link's presigned query string from download errors (databricks/databricks-sql-go#475).
- **Behavior change:** Without direct results, `ArrowIPCStreamIterator.SchemaBytes()` and `ArrowBatchIterator.Schema()` now retrieve result metadata without fetching data and return the result schema, including for empty results, and can return request or schema-conversion errors. Schemas inferred from Thrift metadata may differ from CloudFetch file schemas when server ArrowSchema is absent (databricks/databricks-sql-go#312).
- Evict kernel connections when SEA reports a missing or invalid session, and reject later requests locally without replaying the failed statement.
- Reduce Thrift row-scan CPU by binding scalar readers and null/type handling once per Arrow record (databricks/databricks-sql-go#602).
- **Behavior change:** Closed Thrift Arrow row scanners return an explicit error without logging an ERROR instead of stale values; a destination whose column count differs from the Arrow holders now errors instead of filling leading columns or NULL-padding missing columns. Column-value setup failures now stop scanning and are retained for subsequent scans instead of only being logged and ignored (databricks/databricks-sql-go#602).
- Support SOCKS proxies on the kernel backend; see [Proxy](CONNECTION_PARAMETERS.md#proxy).
- **Behavior change:** On the kernel backend, `NO_PROXY` now also applies to CloudFetch storage and OAuth hosts, with the differences from the Thrift path listed in [Proxy](CONNECTION_PARAMETERS.md#proxy).

### SQL kernel v1.7.0

Upgrade the kernel bindings to [v1.7.0](https://github.com/databricks/databricks-sql-kernel/blob/v1.7.0/CHANGELOG.md) with these changes for the kernel backend:

- Prevent a TLS write after a peer reset from terminating a Go process with SIGPIPE; report the connection error instead.
- Redact proxy credentials from kernel errors and logs.
- **Behavior change:** TLS connections on the kernel backend offer the post-quantum key exchange `X25519MLKEM768` first. Set `DATABRICKS_KERNEL_DISABLE_PQC=1` to offer only classical groups.

## v2.0.0 (2026-11-23)

### Breaking changes

- The module path is now `github.com/databricks/databricks-sql-go/v2`. Add `/v2` to driver and subpackage imports.
- Upgrade Apache Arrow Go from v12 to v18.8.0 (`github.com/apache/arrow-go/v18`). The public `rows.ArrowBatchIterator` now uses v18 `arrow.RecordBatch` and `*arrow.Schema`; update Arrow imports and code that uses batches.

### Driver changes

- Fix HTTP connection leaks after failed requests or exhausted retries. Remove the MPL-2.0 `go-retryablehttp` and `go-cleanhttp` dependencies (databricks/databricks-sql-go#177).
- Cap OAuth M2M token requests at 60 seconds and retry failures according to `WithRetries`, preventing indefinite hangs (databricks/databricks-sql-go#475).
- Top-level GEOMETRY and GEOGRAPHY type names now include SRIDs, such as `GEOMETRY(0)`, `GEOGRAPHY(4326)` or `GEOMETRY(ANY)`, in both string mode and `WithEnableGeoSpatialSupport(true)` mode. Match the family before `(` when choosing a decoder. Values and scan types are unchanged; Thrift still reports `STRING` without a readable Arrow schema (databricks/databricks-sql-go#474).
- Render non-finite FLOAT / DOUBLE values and MAP keys inside ARRAY / MAP / STRUCT results as JSON strings `"NaN"`, `"Infinity"` and `"-Infinity"` on both backends. This fixes Thrift row-iteration errors and changes kernel MAP keys from `"+Inf"` / `"-Inf"`. SQL NULL remains `null`; top-level floats remain numeric (databricks/databricks-sql-go#573).
- Report declared DECIMAL precision and scale through `sql.ColumnType.DecimalSize()` on both backends, including empty results (databricks/databricks-sql-go#500).
- Return Arrow TIME values as UTC `time.Time` on `0001-01-01`, preserving precision and using clock-only nested JSON. Both backends now report `TIME`/`time.Time` with no length, including empty and NULL-only results, replacing Thrift's `STRING`/`string` and SEA's empty type name/`*interface{}` (databricks/databricks-sql-go#505).
- Top-level VARIANT columns now report `VARIANT` instead of `STRING` from `sql.ColumnType.DatabaseTypeName()`. Values remain JSON text with scan type `string` and unchanged length. Thrift still reports `STRING` without a server-supplied Arrow schema (databricks/databricks-sql-go#576).
- Explicit `WithMaxDownloadThreads` / `maxDownloadThreads` settings now also control kernel buffering, affecting memory use and throughput. Unset defaults remain 10 for Thrift and 16 for the kernel; explicit kernel chunk settings take precedence. Zero or negative values warn and use 10, fixing CloudFetch EOF errors (databricks/databricks-sql-go#439).
- Retry Thrift `ExecuteStatement` according to `WithRetries` only when a connection to the server or proxy cannot be opened, before the statement is sent. Failures after connecting are still not retried. With default settings, a refused connection now fails after about 15 seconds (databricks/databricks-sql-go#423).
- After `Close`, raw `driver.Conn` calls to `Prepare`, `PrepareContext`, `ExecContext` and `QueryContext` now immediately return `driver.ErrBadConn` ("connection is closed"). `database/sql` users are unaffected (databricks/databricks-sql-go#521).
- Reject DSN `timeout` values outside ±9223372036 seconds instead of silently overflowing `time.Duration`. Negative values within range remain valid (databricks/databricks-sql-go#490).
- Avoid redundant Thrift result fetches when direct results specify `hasMoreRows=false` (databricks/databricks-sql-go#539).
- Add `statement_type=SQL` and the result delivery format (`INLINE_ARROW`, `EXTERNAL_LINKS` or `COLUMNAR_INLINE`, when known) to Thrift statement telemetry (databricks/databricks-sql-go#454).
- Fix the module-root package conflict when building, linting or running Gazelle with the `tools` build tag (databricks/databricks-sql-go#162).

### SQL kernel v1.5.0

Upgrade the kernel bindings to [v1.5.0](https://github.com/databricks/databricks-sql-kernel/blob/v1.5.0/CHANGELOG.md) with these changes for the kernel backend:

- Fix CloudFetch prefetching across result pages, share in-flight page requests, honor cancellation and return cached final chunks before EOF.
- Fetch all inline result pages with `WithCloudFetch(false)` / `useCloudFetch=false`. This option overrides conflicting session settings and survives automatic backend recovery. Servers without paged inline support return a configuration error instead of downloading from cloud storage.
- Release transport, HTTP client and runtime resources on session close, including resources retained by OAuth providers.
- Authenticate once before resolving feature flags; fail session open immediately if OAuth token retrieval fails.
- Fail TLS certificate verification errors after one attempt and report the underlying cause, including CloudFetch downloads.
- Omit signed URL query strings and signatures from CloudFetch errors and debug logs.
- Avoid redundant telemetry flush tasks during event bursts.
- Update Rust Arrow to 59.3.2 and QUIC dependencies for security fixes.

## v1.19.0 (2026-11-04)
- Upgrade the SQL kernel bindings to v1.4.0.
- Upgrade go-oidc to v3.21.0 (go-jose v4.1.6) and x/oauth2 to v0.36.0 to address go-jose/v3 security findings (databricks/databricks-sql-go#526).
- Reduce kernel-backend JSON rendering allocations for nested Boolean and signed-integer values.
- Render most nested ARRAY / MAP / STRUCT scalars (numbers, booleans, and strings that need no escaping) without `encoding/json` on both backends, avoiding the per-value overhead of Go 1.27's json/v2-backed `encoding/json` (databricks/databricks-sql-go#527).
- **Behavior change:** Native Arrow TIMESTAMP_NTZ results now preserve their wall-clock fields and report `TIMESTAMP_NTZ` on both backends. Returned `time.Time` values use UTC instead of the session location; their represented instant and `.UTC()` value are unchanged (databricks/databricks-sql-go#506). On Thrift, this requires a server-supplied Arrow schema with native timestamps; without it, NTZ still reports `TIMESTAMP` and uses session-location handling. String timestamps (`UseArrowNativeTimestamp=false`, internal) and non-Arrow values also retain legacy parsing.

## v1.18.0 (2026-10-24)
- Upgrade the SQL kernel bindings to v1.3.0 to address security findings.
- Require Go 1.27.3 or newer to include the emSign certificate distrust fix (CVE-2026-111943).
- Upgrade klauspost/compress to v1.18.7 to address security findings.

## v1.17.0 (2026-10-20)
- Upgrade the SQL kernel bindings to v1.2.0.
- Add opt-in GEOMETRY / GEOGRAPHY support on the kernel backend with `WithEnableGeoSpatialSupport` or `enableGeoSpatialSupport=true`. Enabled mode returns EWKB bytes with per-row SRIDs and geo column metadata; the default remains WKT / EWKT strings. Arrow batches retain the `{srid,wkb}` struct in enabled mode.
- **Behavior change:** `m2m.NewAuthenticatorWithScopes` now requests exactly the supplied scopes, and the kernel backend supports custom M2M scopes. Empty scopes still default to `all-apis`; callers that relied on it being appended must include it explicitly.
- Share feature flag caching across backends, honor the server TTL, and keep concurrent readers responsive during refresh.
- Let the server feature flag control kernel telemetry when `enableTelemetry` is unset; explicit settings continue to override it.

## v1.16.0 (2026-09-24)
- Upgrade the kernel bindings to v1.1.0; the kernel dependency is now stable.
- Expand the kernel backend with client query timeouts, configurable idle HTTP connections, and per-statement query tags.
- Transparently recover Reyden/Real-Time warehouse connections from Thrift to the kernel backend.
- Parse explicit HTTP(S) server schemes case-insensitively.
- Upgrade Apache Thrift to v0.24.0 for dependency security findings.

## v1.15.1 (2026-09-01)
- Pin the seven per-platform kernel bindings modules to v1.0.0.
- Disable kernel telemetry by default when `enableTelemetry` is unset; explicit `true` and `false` values are unchanged (databricks/databricks-sql-go#464).
- Bump `golang.org/x/crypto` to v0.55.0 for security scanning (databricks/databricks-sql-go#464).

## v1.15.0 (2026-08-28)
- **New experimental SEA/kernel backend (opt-in).** Set `WithUseKernel(true)` (or `useKernel=true` in the DSN) to route execution through the Statement Execution API instead of Thrift, backed by the Rust `databricks-sql-kernel` over cgo. It requires a build with `-tags databricks_kernel` and `CGO_ENABLED=1`; the default Thrift build is unchanged and returns a clear error if the kernel backend is selected without the tag. The prebuilt kernel binaries ship as per-platform Go modules, so `go get` pulls the one for your platform automatically — **no Rust toolchain or build step** — across 7 platforms (linux amd64/arm64/arm, darwin amd64/arm64, windows amd64/arm64). Kernel-backend features in this release: mTLS client certificates (`WithKernelClientCertificate`), identity federation (`WithFederatedTokenProvider*`), U2M on-disk token cache (`WithTokenCache`), configurable request timeout, opt-in lossy float64 decimals (`WithKernelDecimalAsFloat`), `GetArrowBatches` on the public `Rows` interface, kernel logs routed through the driver logger, cause-categorized telemetry errors, and an Azure U2M OAuth fix (databricks/databricks-sql-go#393, #399, #412, #440).
- Bump `golang.org/x/mod` to v0.40.0 to clear CVE-2026-56864 / CVE-2026-56865 (databricks/databricks-sql-go#460)

## v1.14.0 (2026-07-13)
- **Minimum Go version is now 1.25.0** (previously 1.20): the `go` directive was raised to 1.25.0 while clearing OSV-Scanner findings and updating dependencies. Consumers building with an older toolchain will need to upgrade Go (databricks/databricks-sql-go#368)
- Fix panic in `InitThriftClient` when the endpoint URL is malformed: the thrift transport was type-asserted to `*thrift.THttpClient` before the error from `NewTHttpClientWithOptions` was checked, so a URL that fails to parse (nil transport) caused `interface conversion: thrift.TTransport is nil, not *thrift.THttpClient`; the error is now returned instead (databricks/databricks-sql-go#394)
- Stop using `html/template` in the U2M OAuth callback page. Reachable use of `html/template` disabled the Go linker's dead-code elimination for the entire binary of any application importing this driver; the page is now rendered with plain string building and explicit HTML escaping, restoring full DCE (databricks/databricks-sql-go#343)
- Fix DECIMAL precision loss inside complex types: DECIMAL values nested in STRUCT, ARRAY, and MAP columns are now rendered losslessly with their exact scale (e.g. `19.99` instead of `19.990000000000002`), matching the behavior of top-level DECIMAL columns (databricks/databricks-sql-go#253)

## v1.13.1 (2026-07-07)
- Expose native Arrow decimal handling: add the `WithArrowNativeDecimal` connector option and the `useArrowNativeDecimal` DSN parameter so DECIMAL columns can be returned as native Arrow `decimal128` (via `GetArrowBatches`) instead of strings. When scanned through `database/sql`, native DECIMAL values are returned as lossless, scale-applied strings (databricks/databricks-sql-go#274)

## v1.13.0 (2026-06-04)
- Add SPOG (unified) host support: extract the org-id from the cluster HTTP path for non-Thrift requests, and fix U2M/M2M OAuth on unified AWS hosts (databricks/databricks-sql-go#367, #374)
- Cap CloudFetch Arrow batches to the server-declared row count to avoid over-reading (databricks/databricks-sql-go#372)
- Detach result streaming from `QueryContext` cancellation so in-flight results aren't dropped when the query context is cancelled (databricks/databricks-sql-go#373)

## v1.12.0 (2026-05-25)
- Retry transient S3 errors in CloudFetch downloads and staging PUT/GET/REMOVE operations (databricks/databricks-sql-go#355, #361)
- Telemetry: normalize host key for per-host client + breaker registries; stop retrying into 429s, honour Retry-After, fix userAgent (databricks/databricks-sql-go#354, #364)
- Bump dependencies to clear Go-1.20-compatible CVEs: golang-jwt, x/net, protobuf, go-jose v3.0.5 (CVE-2026-34986) (databricks/databricks-sql-go#360, #363)

## v1.11.1 (2026-05-20)
- Fix CloudFetch goroutine leak that retained Arrow buffers after Close (databricks/databricks-sql-go#357)

## v1.11.0 (2026-04-16)
- Enable telemetry by default with DSN-controlled priority (databricks/databricks-sql-go#320, #321, #322, #349)
- Add SPOG (Custom URL) routing support via `x-databricks-org-id` header (databricks/databricks-sql-go#347)
- Add statement-level query tag support (databricks/databricks-sql-go#341)
- Add AI coding agent detection to User-Agent header (databricks/databricks-sql-go#326)
- Fix CloudFetch returning stale column names from cached results (databricks/databricks-sql-go#351)
- Fix resource leak: close staging Rows in execStagingOperation (databricks/databricks-sql-go#325)

## v1.10.0 (2026-02-19)
- Add token federation / token provider support for OAuth (databricks/databricks-sql-go#290, #291, #292)
- Internal: add foundational telemetry infrastructure, disabled by default (databricks/databricks-sql-go#297, #304, #305, #311, #319)
- Fix type inference for int64/uint64 (BIGINT) and float64 (DOUBLE) (databricks/databricks-sql-go#316)
- Fix context loss in polling and connection close operations (databricks/databricks-sql-go#295)
- CloudFetch: allow configuration of HTTP client (databricks/databricks-sql-go#308)
- Add metric view metadata support (databricks/databricks-sql-go#286)

## v1.9.0 (2025-09-17)
- Added support for query tags
- Passing session params in open session request instead of SET commands (databricks/databricks-sql-go#283)

## v1.8.0 (2025-07-24)
- Add Arrow IPC Iterator

## v1.7.1 (2025-05-20)

- Add schema to ArrowBatchIterator (databricks/databricks-sql-go#267)
- Update thrift client library after cleaning up unused fields and structs (databricks/databricks-sql-go#268)
- Add nil handling for isStagingOperation to handle older DBR versions (databricks/databricks-sql-go#266)
- Security: Fix CVE-2024-45337 - Update golang.org/x/crypto (databricks/databricks-sql-go#264)

## v1.7.0 (2025-04-09)

- Enable cloud fetch mode by default (databricks/databricks-sql-go#260)
- Handle thrift protocol version for conditional feature support (direct results, LZ4 compression, Arrow support, parameterized queries) (databricks/databricks-sql-go#261)

## v1.6.2 (2025-03-18)

- Support positional query parameters (databricks/databricks-sql-go#247)
- Add custom auth headers into cloud fetch request (databricks/databricks-sql-go#249)
- Security: GO-2024-2947 - Update go-retryablehttp (databricks/databricks-sql-go#251)
- Security: CVE-2025-27144 - Resolve vulnerability in go-jose (databricks/databricks-sql-go#258)
- Bugfix: Handle incorrect EOF in fetchResultPage when TFetchResults call fails with an error (databricks/databricks-sql-go#255)

## v1.6.1 (2024-08-27)

- Fix CloudFetch "row number N is not contained in any arrow batch" error (databricks/databricks-sql-go#234)

## v1.6.0 (2024-07-31)

- Security: Resolve HIGH vulnerability in x/net (CVE-2023-39325) (databricks/databricks-sql-go#233 by @anthonycrobinson)
- Expose `dbsql.ConnOption` type (databricks/databricks-sql-go#202 by @shelldandy)
- Fix a connection leak in PingContext (databricks/databricks-sql-go#240 by @jackyhu-db)

## v1.5.7 (2024-06-05)

- Reverted dependencies upgrade because of compatibility issues (databricks/databricks-sql-go#228)
- Add more debug logging (databricks/databricks-sql-go#227)

## v1.5.6 (2024-05-28)

- Added connection option `WithSkipTLSHostVerify` (databricks/databricks-sql-go#225 by @jackyhu-db)

## v1.5.5 (2024-04-16)

- Fix: handle `nil` values passed as query parameter (databricks/databricks-sql-go#199 by @esdrasbeleza)
- Fix: provide content length on staging file put (databricks/databricks-sql-go#217 by @candiduslynx)
- Fix formatting of *float64 parameters (databricks/databricks-sql-go#215 by @esdrasbeleza)
- Fix: use correct tenant ID for different Azure domains (databricks/databricks-sql-go#210 by @tubiskasaroos)

## v1.5.4 (2024-04-10)

- Added OAuth support for GCP (databricks/databricks-sql-go#189 by @rcypher-databricks)
- Staging operations: stream files instead of loading into memory (databricks/databricks-sql-go#197 by @mdibaiee)
- Staging operations: don't panic on REMOVE (databricks/databricks-sql-go#205 by @candiduslynx)
- Fix formatting of Date/Time query parameters (databricks/databricks-sql-go#207 by @candiduslynx)

## v1.5.3 (2024-01-17)
- Bug fix for ArrowBatchIterator.HasNext(). Incorrectly returned true for result sets with zero rows.

## v1.5.2 (2023-11-17)
- Added .us domain to inference list for AWS OAuth
- Bug fix for OAuth m2m scopes, updated m2m authenticator to use "all-apis" scope.

## v1.5.1 (2023-10-17)
- Logging improvements
- Added handling for staging remove

## v1.5.0 (2023-10-02)
- Named parameter support
- Better handling of bad connection errors and specifying server protocol
- OAuth implementation
- Expose Arrow batches to users
- Add support for staging operations

## v1.4.0 (2023-08-09)
- Improve error information when query terminates in unexpected state
- Do not override global logger time format
- Enable Transport configuration for http client
- fix: update arrow to v12
- Updated doc.go for retrieving query id and connection id
- Bug fix issue 147: BUG with reading table that contains copied map
- Allow WithServerHostname to specify protocol

## v1.3.1 (2023-06-23)

- bug fix for panic when executing non record producing statements using DB.Query()/DB.QueryExec()

## v1.3.0 (2023-06-07)

- allow client provided authenticator
- more robust retry behaviour
- bug fix for null values in complex types

## v1.2.0 (2023-04-20)

- Improved error types and info

## v1.1.0 (2023-03-06)

- Feat: Support ability to retry on specific failures
- Fetch results in arrow format 
- Improve error message and retry behaviour

## v1.0.1 (2023-01-05)

Fixing cancel race condition 

## v1.0.0 (2022-12-20)

- Package doc (doc.go)
- Handle FLOAT values as float32
- Fix for result.AffectedRows
- Use new ctx when closing operation after cancel 
- Set default port to 443 

## v1.0.0-rc.1 (2022-12-19)

- Package doc (doc.go)
- Handle FLOAT values as float32
- Fix for result.AffectedRows
- Add or edit documentation above methods
- Tweaks to readme 
- Use new ctx when closing operation after cancel

## 0.2.2 (2022-12-12)

- Handle parsing negative years in dates
- fix thread safety issue 

## 0.2.1 (2022-12-05)

- Don't ignore error in InitThriftClient 
- Close optimization for Rows 
- Close operation after executing statement
- Minor change to examples
- P&R improvements 

## 0.1.x (Unreleased)

- Fix thread safety issue in connector

## 0.2.0 (2022-11-18)

- Support for DirectResults
- Support for context cancellation and timeout
- Session parameters (e.g.: timezone)
- Thrift Protocol update
- Several logging improvements
- Added better examples. See [workflow](https://github.com/databricks/databricks-sql-go/blob/main/examples/workflow/main.go)
- Added dbsql.NewConnector() function to help initialize DB
- Many other small improvements and bug fixes
- Removed support for client-side query parameterization
- Removed need to start DSN with "databricks://"

## 0.1.4 (2022-07-30)

- Fix: Could not fetch rowsets greater than the value of `maxRows` (#18)
- Updated default user agent
- Updated README and CONTRIBUTING

## 0.1.3 (2022-06-16)

- Add escaping of string parameters.

## 0.1.2 (2022-06-10)

- Fix timeout units to be milliseconds instead of nanos.

## 0.1.1 (2022-05-19)

- Fix module name

## 0.1.0 (2022-05-19)

- Initial release
