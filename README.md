# Databricks SQL Driver for Go

![http://www.apache.org/licenses/LICENSE-2.0.txt](http://img.shields.io/:license-Apache%202-brightgreen.svg)

A [database/sql](https://golang.org/pkg/database/sql) driver for Databricks SQL. It
connects to Databricks SQL Warehouses and clusters and runs queries through Go's
standard `database/sql` interface.

## Contents

- [Quick start](#quick-start)
- [Migrating from v1](#migrating-from-v1)
- [Cloning the repository](#cloning-the-repository)
- [Choosing a backend (Thrift vs SEA/kernel)](#choosing-a-backend-thrift-vs-seakernel)
- [Building](#building)
- [Connecting](#connecting)
  - [DSN (Data Source Name)](#dsn-data-source-name)
  - [Connector object](#connector-object)
- [Connection properties](#connection-properties)
- [Authentication](#authentication)
- [Cloud Fetch](#cloud-fetch)
- [TLS](#tls)
- [Proxy](#proxy)
- [Data types](#data-types)
- [Telemetry](#telemetry)
- [Examples](#examples)
- [Develop](#develop)

## Quick start

```go
import (
  "context"
  "database/sql"
  _ "github.com/databricks/databricks-sql-go/v2"
)

db, err := sql.Open("databricks", "token:********@********.databricks.com:443/sql/1.0/endpoints/********")
if err != nil {
  panic(err)
}
defer db.Close()

rows, err := db.QueryContext(context.Background(), "SELECT 1")
defer rows.Close()
```

See [`doc.go`](./doc.go) for full package documentation or the Databricks documentation
for the [SQL Driver for Go](https://docs.databricks.com/dev-tools/go-sql-driver.html).

> **Using the driver in your own project?** Add it with `go get
> github.com/databricks/databricks-sql-go/v2` and `go build` — you never clone this repo.
> A default Thrift build pulls **no** kernel binaries. The "Cloning" section below is
> only for contributors working in this repo directly.

## Migrating from v1

Install v2 with `go get github.com/databricks/databricks-sql-go/v2@v2.0.0` and
add `/v2` to all driver import paths, including subpackages such as `auth` and
`rows`.

If you use the Arrow batch API, migrate Arrow imports from
`github.com/apache/arrow/go/v12` to `github.com/apache/arrow-go/v18`.
`rows.ArrowBatchIterator` now returns v18 `arrow.RecordBatch` values and
`*arrow.Schema` metadata.

## Cloning the repository

This repo is **small**: for the SEA/kernel backend it commits only the C header
(`internal/backend/kernel/include/databricks_kernel.h`). The **prebuilt kernel archives**
(per-platform `libdatabricks_sql_kernel.a`, ~60–95 MB each) live in a separate repo,
[`databricks-sql-kernel-bindings`](https://github.com/databricks/databricks-sql-kernel-bindings),
one Go module per platform. The driver `require`s them, so `go get` pulls only your
platform's archive — no build step (see [Building](#building)).

A plain `git clone` of *this* repo is cheap. Sparse-clone the **bindings** repo instead
if its committed archives make a full clone heavy:

```bash
git clone --filter=blob:none --sparse https://github.com/databricks/databricks-sql-kernel-bindings
cd databricks-sql-kernel-bindings
git sparse-checkout set --no-cone '/*' '!/lib' 'lib/darwin_arm64'   # keep only your platform
```

## Choosing a backend (Thrift vs SEA/kernel)

The driver has **two execution backends**, selected once per connection:

| Backend | Transport | Default? | Build requirement |
|---|---|---|---|
| **Thrift / HiveServer2** | Thrift RPC over HTTP | ✅ yes | pure Go, `CGO_ENABLED=0`, cross-compilable |
| **SEA / kernel** *(experimental)* | Statement Execution API (REST) via the Rust [`databricks-sql-kernel`](https://github.com/databricks/databricks-sql-kernel), over a cgo C ABI | no (opt-in) | `-tags databricks_kernel` **and** `CGO_ENABLED=1`; links the kernel static library |

Thrift is the default and needs no special setup. Select the SEA/kernel backend per
connection either way:

- **Connector option:** `dbsql.WithUseKernel(true)`
- **DSN parameter:** `useKernel=true`

If the binary was **not** built with the `databricks_kernel` tag, selecting the kernel
backend returns an error wrapping `dbsqlerr.ErrKernelNotCompiled` at connect — it never
silently falls back to Thrift.

**Parameter parity.** Parameters are intended to behave identically on both backends.
Where a backend can't honor an option it is **rejected** at connect or execute (wrapping
`dbsqlerr.ErrNotSupportedByKernel`), not silently ignored. The
[Connection properties](#connection-properties) **Protocol** column records, per
parameter, whether it applies to **Both**, **Thrift-only**, or **SEA-only**.

## Building

Requires Go 1.26.11 or newer. On Go 1.27, use 1.27.4 or newer for the corresponding security fixes.

The two backends differ **at build time**, not just at connect.

### Thrift (default) — pure Go, no extra step

Pure Go, `CGO_ENABLED=0`, `go get`-able, cross-compilable to any `GOOS`/`GOARCH`. No C,
no Rust, no linked native library.

```bash
go build ./...
go test  ./...

# Repo Makefile equivalents (both CGO_ENABLED=0):
make build      # multi-arch pure-Go binaries (linux + darwin)
make test       # pure-Go unit tests
```

Cross-compiling is free, e.g. `GOOS=windows GOARCH=amd64 go build ./...`.

### SEA/kernel — cgo, no Rust

The kernel backend compiles in **only** under the `databricks_kernel` build tag with
`CGO_ENABLED=1`. The prebuilt `libdatabricks_sql_kernel.a` for your platform is pulled
automatically as a Go module dependency and linked — **no Rust toolchain, no build
step**. You need only a C toolchain (cgo) on a supported platform: linux
`amd64`/`arm64`/`arm`, darwin `amd64`/`arm64`, windows `amd64`/`arm64`.

```bash
CGO_ENABLED=1 go build -tags databricks_kernel ./...
```

Carry **both** flags — dropping either produces a pure-Go binary where
`WithUseKernel(true)` fails at connect. Then select the backend per connection with
`WithUseKernel(true)` (or `useKernel=true` in the DSN).

#### Static Linux binary (musl)

The default Linux archives link against glibc, so the program needs glibc 2.28 or newer
where it runs. Add the `databricks_kernel_musl` tag to link the musl archive instead and
build one static binary that runs on any Linux with the same CPU type, including Alpine.
It covers linux `amd64`, `arm64` and `arm` (armv7) and needs a musl 1.2 or newer C
toolchain:

```bash
# On Alpine, with gcc and musl-dev installed
CGO_ENABLED=1 go build -tags databricks_kernel,databricks_kernel_musl \
  -ldflags '-linkmode external -extldflags -static' ./...

# With zig, on any host (arm64 here; x86_64-linux-musl for amd64,
# arm-linux-musleabihf with GOARCH=arm GOARM=7 for armv7)
CGO_ENABLED=1 GOARCH=arm64 CC="zig cc -target aarch64-linux-musl" CGO_LDFLAGS=-lunwind \
  go build -tags databricks_kernel,databricks_kernel_musl \
  -ldflags '-linkmode external -extldflags -static' ./...
```

With zig, `CGO_LDFLAGS=-lunwind` links zig's unwinder, which the kernel needs. Ubuntu's
`musl-gcc` (`musl-tools`) can't link the kernel statically, because it reuses the glibc
`libgcc_eh`. Building with the musl tag and a glibc C compiler, or with a musl C compiler
and no musl tag, stops at compile time with a message that names the fix.

#### Build from source (contributors)

To build the archive from the pinned kernel revision instead of using the prebuilt
module — for kernel development or an unsupported platform — you need a Rust toolchain
(`cargo`, pinned in [`rust-toolchain.toml`](./rust-toolchain.toml)) and network access to
clone `databricks-sql-kernel` at [`KERNEL_REV`](./KERNEL_REV):

```bash
make kernel-lib     # clone + cargo-build the pinned archive into the cgo link dir
make build-kernel   # == CGO_ENABLED=1 go build -tags databricks_kernel ./...
make test-kernel    # build KERNEL_REV and run kernel-tagged unit tests against it
```

Stage a prebuilt archive without Rust via
`make kernel-lib KERNEL_LOCAL_A=/path/to/libdatabricks_sql_kernel.a`.

For the musl archive, add `KERNEL_MUSL=1` with `CC` set to a musl C compiler. The `musl`
lane of the kernel job in [`.github/workflows/go.yml`](./.github/workflows/go.yml) shows a
zig setup.

### Build differences at a glance

| | Thrift (default) | SEA/kernel |
|---|---|---|
| Build tag | none | `-tags databricks_kernel` |
| cgo | `CGO_ENABLED=0` | `CGO_ENABLED=1` |
| Native lib | none | prebuilt `libdatabricks_sql_kernel.a`, auto-linked via Go module |
| Extra toolchain | none | C toolchain (cgo) — **no Rust** |
| Prep step | none | none (prebuilt); `make kernel-lib` only for a source build |
| One-shot build | `go build ./...` | `CGO_ENABLED=1 go build -tags databricks_kernel ./...` |
| Platforms | any `GOOS`/`GOARCH` | linux amd64/arm64/arm · darwin amd64/arm64 · windows amd64/arm64 |

## Connecting

### DSN (Data Source Name)

```
token:[your token]@[Workspace hostname]:[Port number][Endpoint HTTP Path]?param=value&param=value
```

The `token:[your token]@` prefix authenticates with a personal access token (PAT). For
other authentication types, omit the prefix and use the `authType`,
`clientID`/`clientSecret`, or `accessToken` parameters — see
[Authentication](#authentication).

```go
db, err := sql.Open("databricks",
  "token:<pat>@<host>:443/sql/1.0/warehouses/<id>?timeout=1000&maxRows=1000")
```

To use the SEA/kernel backend, append `useKernel=true` (and, optionally,
`warehouseId=<id>`):

```
token:<pat>@<host>:443/sql/1.0/warehouses/<id>?useKernel=true
```

### Connector object

You can also connect with a connector object built from functional options:

```go
import (
  "database/sql"
  dbsql "github.com/databricks/databricks-sql-go/v2"
)

connector, err := dbsql.NewConnector(
  dbsql.WithServerHostname(<host>),
  dbsql.WithPort(<port>),
  dbsql.WithHTTPPath(<http path>),
  dbsql.WithAccessToken(<your token>),
  // dbsql.WithUseKernel(true), // opt into the SEA/kernel backend
)
if err != nil {
  log.Fatal(err)
}
db := sql.OpenDB(connector)
defer db.Close()
```

See [`doc.go`](./doc.go) or [`connector.go`](./connector.go) for the full set of
functional options.

## Connection properties

See [CONNECTION_PARAMETERS.md](CONNECTION_PARAMETERS.md) for every connection,
session, and per-statement parameter the driver accepts, and whether each one
applies to the Thrift backend (default), the SEA/kernel backend, or both. The
sections below cover the same parameters inline.

Optional DSN parameters are appended as `?param=value&param=value`; the equivalent
connector options are listed alongside. The **Protocol** column shows applicability:

- **Both** — honored identically on Thrift and SEA/kernel.
- **Thrift only** — honored on Thrift; **rejected** at connect on the kernel path
  (wraps `ErrNotSupportedByKernel`) unless noted "inert" (accepted, no effect).
- **SEA only** — kernel path only. The experimental `WithKernel*` options are
  **rejected** on Thrift when set without `WithUseKernel(true)` (wraps
  `ErrRequiresKernelBackend`); `warehouseId` is the exception — Thrift silently ignores
  it (see its row).

Any parameter not recognized below (e.g. `ansi_mode`, `timezone`) is passed through as a
session parameter on both backends.

### Endpoint & routing

| DSN parameter | Connector option | Protocol | Default | Description |
|---|---|---|---|---|
| *(host)* | `WithServerHostname` | Both | *(required)* | Workspace hostname. |
| *(path)* | `WithHTTPPath` | Both | *(required)* | Warehouse/endpoint HTTP path. |
| *(port)* | `WithPort` | Both | `443` | The port is passed to the kernel as is, and the kernel validates it at connect. `0` leaves the host unchanged, and any other port connects to `host:port`. An IPv6 host needs brackets (`[::1]`, not `::1`), so the port becomes `[::1]:8443`. A non-default port already in the host (`host:8443`) wins over `WithPort` and the kernel logs a warning; a default port in the host (`host:443`) counts as no port, so `WithPort` applies. An invalid port (outside `0..65535`) or host (credentials, a path, query or fragment, an empty host, or an unbracketed IPv6 address) is rejected at connect with `InvalidArgument`. A non-default port's rejection wraps both `ErrInvalidKernelConfig` and `ErrNotSupportedByKernel`. Errors never include the host. With OAuth the kernel uses the same `host:port` for its OAuth endpoints; Thrift keeps OAuth on the bare host. |
| `warehouseId` | `WithWarehouseID` | SEA only | | Bare warehouse id; the kernel routes by it (preferred over the HTTP path). **The Thrift backend ignores it.** |
| `catalog` | `WithInitialNamespace` | Both | | Initial catalog. Kernel applies it post-connect via `USE CATALOG`. |
| `schema` | `WithInitialNamespace` | Both | | Initial schema. Kernel applies it post-connect via `USE SCHEMA`. |
| `useKernel` | `WithUseKernel` | Both | `false` | Select the SEA/kernel backend. Requires a `databricks_kernel` build. |

### Query execution

| DSN parameter | Connector option | Protocol | Default | Description |
|---|---|---|---|---|
| `maxRows` | `WithMaxRows` | Thrift only (inert on kernel) | `100000` | Max rows per fetch. On the kernel path the kernel manages paging, so this is accepted but has no effect. |
| `timeout` | `WithTimeout` | Thrift only | no timeout | Server-side query timeout, in seconds. On the kernel path use the `STATEMENT_TIMEOUT` session parameter instead. |
| — | `WithClientQueryTimeout` | SEA only | legacy 600s ceiling | Client-side execution deadline. Zero or the maximum `time.Duration` is unlimited. Connector-only; no DSN spelling. |
| `userAgentEntry` | `WithUserAgentEntry` | Both | | Identifies your application (partners/ISVs), format `<isv-name+product-name>`. |
| *(session param)* | `WithSessionParams` | Both | | Arbitrary session confs (e.g. `ansi_mode`, `STATEMENT_TIMEOUT`, `QUERY_TAGS`). |
| *(via session param)* | `WithQueryTags` | Both | | Session-level query tags (serialized into `QUERY_TAGS`). |
| `timezone` | `WithSessionParams(timezone=…)` | Both | | Session time zone (e.g. `America/Los_Angeles`). |
| `enableMetricViewMetadata` | `WithEnableMetricViewMetadata` | Both | `false` | Enables metric-view metadata (`spark.sql.thriftserver.metadata.metricview.enabled=true`). |
| `reportUnknownRowsAffected` | `WithReportUnknownRowsAffected` | Both | `false` | `RowsAffected()` returns `(0, errors.ErrRowsAffectedUnknown)` when no count is reported; reported counts (including 0) and `LastInsertId()` are unchanged. |

### Retry / backoff

| Connector option | Protocol | Default | Description |
|---|---|---|---|
| `WithRetries(retryMax, waitMin, waitMax)` | Both | `4`, `1s`, `30s` | Retry attempts and exponential-backoff bounds. `retryMax < 0` disables retries. |
| `WithKernelRetryOverallTimeout(d)` | SEA only | kernel default (900s) | Cumulative retry budget across all attempts. No Thrift equivalent. |

### Result rendering

| DSN parameter | Connector option | Protocol | Default | Description |
|---|---|---|---|---|
| `useArrowNativeDecimal` | `WithArrowNativeDecimal` | Thrift only (inert on kernel) | `false` | Thrift: return DECIMAL as native Arrow `decimal128` (lossless string when scanned via `database/sql`). The kernel path already renders DECIMAL as the exact string regardless. |
| | `WithKernelDecimalAsFloat(b)` | SEA only | `false` | Scan top-level DECIMAL as lossy `float64` instead of the exact string. |
| `enableGeoSpatialSupport` | `WithEnableGeoSpatialSupport(b)` | SEA only | `false` | `true`: return top-level GEOMETRY / GEOGRAPHY as EWKB `[]byte` with the per-row SRID embedded and a `sql.RawBytes` scan type; `GetArrowBatches` retains the full `{srid,wkb}` struct with OGC WKB. `false`: return WKT / EWKT strings with a `string` scan type. Both modes report the server SQL name including its declared SRID, such as `GEOMETRY(0)`, `GEOGRAPHY(4326)` or `GEOMETRY(ANY)`, rather than the bare names previously reported in enabled mode. |

See [Cloud Fetch](#cloud-fetch), [TLS](#tls), and [Proxy](#proxy) for the remaining
groups. Telemetry parameters are covered under [Telemetry](#telemetry).

## Authentication

| Method | DSN | Connector option | Protocol |
|---|---|---|---|
| Personal access token (PAT) | `token:<t>@…`, or `accessToken=` / `authType=Pat` | `WithAccessToken` | Both |
| OAuth machine-to-machine (M2M) | `clientID=`+`clientSecret=` / `authType=OauthM2M` | `WithClientCredentials` | Both |
| OAuth user-to-machine (U2M) | `authType=OauthU2M` | `WithAuthenticator` (u2m) | Both |
| Custom / external / static token provider | — | `WithTokenProvider`, `WithExternalToken`, `WithStaticToken` | Both |
| Custom authenticator | — | `WithAuthenticator(custom)` | Both |
| Federated token provider | — | `WithFederatedTokenProvider*` | Both |

**PAT** (default): supply `token:<pat>@…` in the DSN, or `WithAccessToken`.

**OAuth M2M**: leave the `token:...@` prefix off and pass the service principal's
`clientID` and `clientSecret`:

```
[host]:443[path]?authType=OauthM2M&clientID=<id>&clientSecret=<secret>
```

`authType=OauthM2M` is optional — supplying `clientID` + `clientSecret` selects M2M.
M2M requests the `all-apis` scope by default. For a secret limited to other scopes
(e.g. `sql`), use
`WithAuthenticator(m2m.NewAuthenticatorWithScopes(id, secret, host, []string{"sql"}))`.

**OAuth U2M** (interactive browser login):

```
[host]:443[path]?authType=OauthU2M
```

Notes for the SEA/kernel backend:

- Custom authenticators and token providers run on every kernel request to the workspace, as on
  Thrift. For federated providers, the base provider runs per request and the kernel performs and
  caches the token exchange; see [CONNECTION_PARAMETERS.md](CONNECTION_PARAMETERS.md#authentication).
- **U2M** is interactive: on a cache miss, connecting launches the browser and a
  connect-context **deadline is not honored** during the login window. U2M scopes are at
  parity with Thrift. Use PAT or M2M for headless/deadline-bound connects.
- OAuth token caching/refresh is owned by the kernel on the kernel path (no driver
  config).

## Cloud Fetch

Cloud Fetch increases performance of extracting large results by fetching data in
parallel via cloud storage
([more info](https://www.databricks.com/blog/2021/08/11/how-we-achieved-high-bandwidth-connectivity-with-bi-tools.html)).

| DSN parameter | Connector option | Protocol | Default | Description |
|---|---|---|---|---|
| `useCloudFetch` | `WithCloudFetch` | Both | `true` | Enable Cloud Fetch. Set to false to fetch results through the SQL connection without direct cloud-storage access. |
| `maxDownloadThreads` | `WithMaxDownloadThreads` | Both | Thrift `10`; kernel `16` | CloudFetch download window. On the kernel, bounds downloading and queued chunks ahead of consumption, excluding consumer buffers. Not a byte limit. An explicit value <= 0 warns and uses 10. |
| | `WithKernelMaxChunksInMemory(n)` | SEA only | `maxDownloadThreads` when set; otherwise `16` | Positive values override the standard setting and raw chunk session parameters. |

The kernel snapshots these options when connecting. A positive
`WithKernelMaxChunksInMemory` wins over a case-insensitive
`cloudfetch_max_chunks_in_memory` session parameter, which wins over
`WithMaxDownloadThreads`. Values above 256 are clamped. Invalid raw chunk
parameters warn and retain the kernel default of 16. These settings count
chunks, not bytes, and do not include consumer or application buffers.

On the Thrift backend:

```
token:<pat>@<host>:443[path]?useCloudFetch=true&maxDownloadThreads=3
# or disable it entirely:
token:<pat>@<host>:443[path]?useCloudFetch=false
```

## TLS

| Connector option | Protocol | Description |
|---|---|---|
| `WithSkipTLSHostVerify()` | Both | Disable TLS chain + hostname verification. **Use only for internal private-link hostnames** — this is susceptible to machine-in-the-middle attacks. |
| `WithTransport(http.RoundTripper)` | Thrift only | Supply a custom HTTP transport (e.g. a custom CA, mTLS, or proxy). **Rejected** on the kernel path (wraps `ErrNotSupportedByKernel`) — the kernel uses its own HTTP stack; use `WithKernelTrustedCerts` / `WithKernelProxy` there. |
| `WithKernelTrustedCerts(pem)` | SEA only | Add a PEM CA bundle on top of the system roots (for a re-signing proxy / on-prem CA). Needed because the kernel's TLS stack does not read `SSL_CERT_FILE`. |
| `WithKernelClientCertificate(certPEM, keyPEM)` | SEA only | Configure a paired mTLS client certificate and unencrypted private key. Both must be non-empty; PKCS#8 keys are recommended. |
| `WithKernelSkipHostnameVerify()` | SEA only | Skip **only** the hostname check while keeping chain validation (finer-grained than `WithSkipTLSHostVerify`). |

## Proxy

The Thrift and kernel backends both honor the standard `HTTP_PROXY` / `HTTPS_PROXY` /
`NO_PROXY` environment variables.

| Connector option | Protocol | Description |
|---|---|---|
| *(environment)* | Both | `HTTP(S)_PROXY` / `NO_PROXY`. |
| `WithKernelProxy(KernelProxy{URL, Username, Password, BypassHosts})` | SEA only | Explicit proxy with out-of-band basic-auth credentials and a structured bypass list — the "advanced" fields the env-var path can't express. Overrides the environment proxy; a malformed URL is rejected at connect. |

## Data types

Apart from the configurable geospatial representation, results render **byte-for-byte
identically** on both backends. Scalars, DECIMAL (exact string), TIMESTAMP
(rendered in the session time zone), TIMESTAMP_NTZ (wall-clock fields preserved
in a `time.Time` with a UTC location), INTERVAL, and nested ARRAY / MAP /
STRUCT and VARIANT (as JSON) are supported. BINARY is returned as `sql.RawBytes`.
Both backends return GEOMETRY / GEOGRAPHY as WKT / EWKT by default.
Set `enableGeoSpatialSupport=true` on the kernel path to opt into EWKB.
In both modes, `ColumnType.DatabaseTypeName()` reports the server SQL name with
its declared SRID for top-level columns. With `WithEnableGeoSpatialSupport(true)`,
previously bare `GEOMETRY` / `GEOGRAPHY` names now include that SRID; match the
family before `(` when selecting a decoder. Thrift retains `STRING` when no
readable Arrow schema is available.

In ARRAY / MAP / STRUCT JSON, non-finite FLOAT and DOUBLE values render as the
strings `"NaN"`, `"Infinity"`, and `"-Infinity"`, distinct from SQL NULL (`null`).
Finite values remain JSON numbers. Use `any` or a custom decoder for fields that
can contain special values; `encoding/json` does not unmarshal these strings into
plain `float32` or `float64` fields. Top-level FLOAT / DOUBLE values remain numeric.
Non-finite floating-point MAP keys use the same `"NaN"`, `"Infinity"`, and
`"-Infinity"` spellings.

| SQL type | Go value | NULL detection |
|---|---|---|
| `TIME` | `time.Time` on `0001-01-01` UTC | `sql.NullTime.Valid` or a nil `*time.Time`, never `IsZero()`; midnight is the zero time and JSON `omitzero` omits it. |

SQL TIME values in Arrow results scan into `time.Time` (or `any`) on the reference date
`0001-01-01` in UTC, preserving the Arrow second/millisecond/microsecond/nanosecond
precision. The date and location are carriers only; session time zones do not
shift the clock. Scanning into `string` uses `database/sql`'s RFC3339Nano format
(for example, `0001-01-01T09:15:00.123456Z`). NULL scans into `any` as `nil`;
use `sql.NullTime` or `*time.Time` for nullable typed values. Non-NULL midnight equals `time.Time{}`
and has `IsZero() == true`, so detect NULL with `sql.NullTime.Valid`, not `IsZero()`;
JSON fields tagged `omitzero` omit midnight. Do not call `.In(location)` on this
date-less value: it shifts the clock and may introduce historical timezone offsets.
To bind TIME in `CAST(? AS TIME)`, pass `value.Format("15:04:05.999999")`, not the
`time.Time`: `time.Time` binds as `TIMESTAMP` and can shift the clock in non-UTC sessions.
Column metadata reports `TIME` and `time.Time` with no length, even for empty or
NULL-only results. Nested TIME values in ARRAY / MAP / STRUCT JSON use clock-only
strings with trailing fractional zeros omitted, such as `"09:15:00.5"` rather than
`"09:15:00.500000"`; their text can differ from server-rendered TIME(p) values.
Nested DATE uses the unshifted Arrow calendar date (`"2006-01-02"`), and nested TIMESTAMP_NTZ uses `"2006-01-02 15:04:05.999999999"`, both without a time zone; top-level values remain `time.Time`.
On Thrift, TIME column metadata requires a server-supplied Arrow schema;
without it, the legacy Thrift column metadata is retained.
On SEA, UTF-8 fields tagged TIME describe empty manifest schemas; non-empty TIME
is assumed to arrive as Arrow time32/time64, not UTF-8.

Live TIME tests require the `e2e` build tag: `go test -tags e2e -run '^TestE2ETimeResults$' .`
or `go test -tags databricks_kernel,e2e -run '^TestKernelE2ETimeResults$' .`.
They require the `DATABRICKS_PECOTESTING_*` credentials and a workspace with the TIME
beta enabled; missing credentials or unavailable TIME support fail the tests.

On Thrift, TIMESTAMP_NTZ handling requires native timestamp fields in the
server-supplied Arrow schema. Without that schema, NTZ still reports `TIMESTAMP`
and uses session-location handling. String timestamps (`UseArrowNativeTimestamp=false`,
an internal setting) and non-Arrow values also retain legacy session-location parsing.

Top-level VARIANT columns report `VARIANT` in `sql.ColumnType.DatabaseTypeName()` on
both backends. Values stay JSON text, and the scan type (`string`) and length match a
STRING column. Nested VARIANT (inside ARRAY, MAP or STRUCT) is not reported by name. On
Thrift, detection reads the server-supplied Arrow schema; without it, VARIANT reports
`STRING`.

Metadata is reached through SQL (`SHOW`, `DESCRIBE`, `information_schema`) on both
backends — the driver exposes no `GetCatalogs`/`GetSchemas`/`GetTables`/`GetColumns` API
(a `database/sql` limitation, not backend-specific).

## Telemetry

The driver includes optional telemetry to help improve performance and reliability.
Go wrapper telemetry applies to the default Thrift backend. When `enableTelemetry` is
left unset (the default), a **server-side feature flag** decides whether wrapper
telemetry is active — so it may be enabled without an explicit opt-in. Setting
`enableTelemetry` explicitly overrides the flag. On the kernel backend, the Go wrapper
skips its telemetry interceptor entirely so it does not duplicate kernel-owned
telemetry; `enableTelemetry` and `telemetry_batch_size` are forwarded into the kernel
telemetry config instead.

```
# force on (regardless of the server flag):
token:<pat>@<host>:443[path]?enableTelemetry=true
# force off:
token:<pat>@<host>:443[path]?enableTelemetry=false
```

| DSN parameter | Default | Description |
|---|---|---|
| `enableTelemetry` | unset (server flag decides) | Force telemetry on/off, overriding the server feature flag. |
| `telemetry_batch_size` | `200` | Events per batch. |
| `telemetry_flush_interval` | `30s` | Flush interval. |
| `telemetry_retry_count` | — | **Deprecated and ignored** (retries are owned by the HTTP client + circuit breaker); logs a one-time warning. |
| `telemetry_retry_delay` | — | **Deprecated and ignored** (see above). |

**Collected:** query latency/performance, error codes (not messages), feature usage,
driver version/environment. **Not collected:** SQL text, query results/values,
table/column names, user identities or credentials. Telemetry has < 1% overhead and is
protected by a circuit breaker. The kernel path additionally emits a connection-config
telemetry event at connect (mode, auth mechanism/flow, proxy, arrow, query tags,
metric-view); the Thrift path's telemetry is unchanged. See
[`telemetry/DESIGN.md`](./telemetry/DESIGN.md).

## Examples

Runnable examples live in [`examples/`](./examples). Notable ones:

- [`examples/workflow`](./examples/workflow) — end-to-end connector setup, logging, query.
- [`examples/oauth`](./examples/oauth) — OAuth U2M and M2M.
- [`examples/parameters`](./examples/parameters) — bound query parameters.
- [`examples/cloudfetch`](./examples/cloudfetch) — large results via Cloud Fetch.
- [`examples/kernel`](./examples/kernel) — the SEA/kernel backend (requires a
  `-tags databricks_kernel`, `CGO_ENABLED=1` build; see [Building](#building)).

## Develop

`make tools` builds the development tools. The test runner is declared by the
`tool` directive in `go.mod`, with its version pinned by the matching `require`
line; it can also be run with `go tool gotestsum`.
`golangci-lint` is installed separately at the version pinned in the Makefile and CI.

### Lint

We use `golangci-lint`. In VS Code:

```json
{
  "go.lintTool": "golangci-lint",
  "go.lintFlags": ["--fast"]
}
```

### Unit tests

```bash
go test           # default (Thrift) backend, pure Go
make test-kernel  # kernel-tagged unit tests against the source-built KERNEL_REV
```

## Issues

If you find any issues, feel free to create an issue or send a pull request directly.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache 2.0](https://github.com/databricks/databricks-sql-go/blob/main/LICENSE)
