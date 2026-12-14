/*
 * Copyright (c) 2026 Databricks, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Databricks SQL Kernel — C ABI (v0).
 *
 * Hand-written header for the kernel's custom C ABI (cbindgen
 * integration is a v0.1 concern). The bodies live in `src/c_abi/` in the
 * `databricks-sql-kernel` crate, compiled as a `cdylib` / `staticlib`.
 *
 * This is the surface ODBC / Go consumers link against. It is NOT ADBC:
 * the kernel exposes a Databricks-native session / statement / result /
 * metadata model. Result data crosses the boundary via the Arrow C Data
 * Interface (`FFI_ArrowArray` / `FFI_ArrowSchema`), one array per
 * `kernel_result_stream_next_batch` call (a pull model).
 *
 * ## Error reporting
 *
 * Every fallible entry point returns a `KernelStatusCode`. On any
 * non-`Success` return, call `kernel_get_last_error` to fetch the typed
 * detail for the current thread. The thread-local error buffer is reset
 * at the start of every kernel call, and the `char*` fields it hands
 * back are valid only until the next kernel call on the same thread —
 * copy them out before calling again.
 *
 * ## ABI versioning
 *
 * There is no ABI promise through v0.x: struct layouts and the function
 * set may change freely; ABI stability is committed at v1.0. All handle
 * types below are *opaque* (incomplete) to C — you only ever hold
 * pointers to them, never read their fields — so their Rust-side layout
 * is irrelevant. The one caller-*readable* struct, `KernelError`, is laid
 * out exactly as declared here; copy its fields out before the next
 * `kernel_*` call on the thread.
 *
 * ## Lifecycle & threading notes
 *
 * - **Re-execution invalidates prior handles.** `kernel_statement_execute`
 *   auto-cancels and closes any `kernel_executed_statement_t` previously
 *   returned by the same statement; calls on the stale handle then return
 *   `KernelStatusCode_InvalidStatementHandle`. Don't hold two live
 *   executed handles from one statement.
 * - **A result stream borrows its executed handle.** Closing the executed
 *   handle invalidates any stream obtained from it: subsequent stream
 *   calls return `InvalidStatementHandle` (a defined error, not UB).
 * - **Close is awaited.** `kernel_session_close` waits for the server-side
 *   delete to complete and flushes close-session telemetry before returning.
 *   If close fails, the kernel still schedules best-effort cleanup when the
 *   consumed session handle is dropped, but the status code reports the
 *   awaited close failure to the caller.
 * - **Close the session LAST.** Because close initiates the server-side
 *   delete, any handle still open against that session — a statement /
 *   executed handle, or a metadata result stream (which holds its own
 *   session reference and remains drivable) — must be drained and closed
 *   BEFORE `kernel_session_close`. Driving such a handle afterwards issues
 *   RPCs against a session whose delete has already been initiated and
 *   will surface server errors. Order teardown: result streams → executed
 *   handles → statements → session. (Statement cancellers are not in this
 *   chain — freeing one drives no RPC; see the next bullet.)
 * - **Free statement cancellers too.** A `kernel_statement_canceller_t`
 *   holds its own session reference, so a leaked canceller pins the
 *   client-side session (and its connection pool) past
 *   `kernel_session_close`. Freeing one drives no RPC, so its order is
 *   independent of the chain above: free it once its execute has returned,
 *   regardless of statement/session close.
 */

#ifndef DATABRICKS_KERNEL_H
#define DATABRICKS_KERNEL_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* Largest finite value accepted by kernel_statement_execute_with_timeout_ms. */
#define DATABRICKS_KERNEL_MAX_CLIENT_QUERY_TIMEOUT_MS UINT64_C(9223372036854)

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Arrow C Data Interface ──────────────────────────────────────────
 *
 * Mirrors the canonical `ArrowArray` / `ArrowSchema` from the Arrow C
 * Data Interface (https://arrow.apache.org/docs/format/CDataInterface.html).
 * The kernel populates these via the `arrow-array` crate's `ffi` module.
 * If the consuming project already declares these (e.g. via Arrow's
 * `abi.h`), define `DATABRICKS_KERNEL_NO_ARROW_CDATA` before including
 * this header to suppress the duplicate definitions.
 */
#ifndef DATABRICKS_KERNEL_NO_ARROW_CDATA

struct ArrowSchema {
  const char* format;
  const char* name;
  const char* metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema** children;
  struct ArrowSchema* dictionary;
  void (*release)(struct ArrowSchema*);
  void* private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void** buffers;
  struct ArrowArray** children;
  struct ArrowArray* dictionary;
  void (*release)(struct ArrowArray*);
  void* private_data;
};

#endif /* DATABRICKS_KERNEL_NO_ARROW_CDATA */

/* ─── Status + error ──────────────────────────────────────────────────
 *
 * Discriminants match `crate::c_abi::KernelStatusCode`. Keep this enum in
 * lockstep with that Rust enum (the Rust side enforces a 1:1 mapping
 * against `ErrorCode` with an exhaustive match).
 */
typedef enum KernelStatusCode {
  KernelStatusCode_Success = 0,
  KernelStatusCode_InvalidArgument = 1,
  KernelStatusCode_Unauthenticated = 2,
  KernelStatusCode_PermissionDenied = 3,
  KernelStatusCode_NotFound = 4,
  KernelStatusCode_ResourceExhausted = 5,
  KernelStatusCode_Unavailable = 6,
  KernelStatusCode_Timeout = 7,
  KernelStatusCode_Cancelled = 8,
  KernelStatusCode_DataLoss = 9,
  KernelStatusCode_Internal = 10,
  KernelStatusCode_InvalidStatementHandle = 11,
  KernelStatusCode_NetworkError = 12,
  KernelStatusCode_SqlError = 13,
} KernelStatusCode;

/* Server-side async execution status (mirror of
 * `KernelStatementStatusKind`). Reserved for the async submit path,
 * which is not exposed over the v0 C ABI. */
typedef enum KernelStatementStatusKind {
  KernelStatementStatusKind_Pending = 0,
  KernelStatementStatusKind_Running = 1,
  KernelStatementStatusKind_Succeeded = 2,
  KernelStatementStatusKind_Failed = 3,
  KernelStatementStatusKind_Cancelled = 4,
  KernelStatementStatusKind_Closed = 5,
} KernelStatementStatusKind;

/*
 * Typed last-error detail. Populated by `kernel_get_last_error`. The
 * `char*` fields point into the calling thread's last-error buffer and
 * are valid only until the next kernel call on that thread; a NULL
 * pointer means the field was absent. `vendor_code` / `http_status` are
 * `0` when absent.
 */
typedef struct KernelError {
  /* Discriminant value of `KernelStatusCode`. */
  int32_t code;
  const char* message;
  /* 5 ASCII chars + NUL, or NULL if absent. */
  const char* sql_state;
  int32_t vendor_code;
  uint16_t http_status;
  bool retryable;
  const char* query_id;
} KernelError;

/*
 * Fetch the last error recorded on the calling thread. Returns `false`
 * (leaving `*out` untouched) if no error has been recorded since the
 * last kernel call cleared the buffer.
 */
bool kernel_get_last_error(KernelError* out);

/*
 * Details of the last error recorded on the calling thread. Strings are NULL
 * when absent and valid until the next kernel call on that thread.
 * - `_code`: string code such as `VOLUME_PATH_NOT_ALLOWED`.
 * - `_local_os_error`: OS error number behind a local file error (errno, or
 *   a Windows error code on Windows), or 0.
 * - `_local_path`: local path of a local file error.
 */
const char* kernel_get_last_error_code(void);
int32_t kernel_get_last_error_local_os_error(void);
const char* kernel_get_last_error_local_path(void);

/* ─── Opaque handles ──────────────────────────────────────────────────
 *
 * All handles are owned heap allocations on the Rust side; the C side
 * holds them by pointer and releases each via its matching `*_close` /
 * `*_free`.
 */
typedef struct kernel_session_config_t KernelSessionConfig;
typedef struct kernel_session_t kernel_session_t;
typedef struct kernel_statement_t kernel_statement_t;
typedef struct kernel_executed_statement_t kernel_executed_statement_t;
/* Async-consumption executed handle returned by kernel_statement_submit. */
typedef struct kernel_executed_async_statement_t kernel_executed_async_statement_t;
/* Execution-scoped canceller detached from an async executed handle. */
typedef struct kernel_executed_async_statement_canceller_t
    kernel_executed_async_statement_canceller_t;
typedef struct kernel_result_stream_t kernel_result_stream_t;
/* Detached canceller for a sync-executing statement, returned by
 * kernel_statement_canceller_new. The returned handle is safe to use from
 * another thread concurrently with the blocking kernel_statement_execute on the
 * originating statement (the _new call itself is NOT — see its doc).
 * Statement-scoped, not execution-scoped: it tracks whichever query is currently
 * in flight on its statement, so a canceller retained across a re-execute
 * cancels the LATER query. Use one per execute (new before execute, free after
 * it returns). */
typedef struct kernel_statement_canceller_t kernel_statement_canceller_t;
/* Detached canceller for a result stream, returned by
 * kernel_result_stream_canceller_new. Firing it interrupts an in-flight
 * kernel_result_stream_next_batch so it returns KernelStatusCode_Cancelled
 * promptly instead of blocking until the (possibly slow / CloudFetch-link)
 * batch fetch finishes. Unlike the statement canceller it holds ONLY a shared
 * client-side cancellation token (no server RPC, no borrow of the stream's
 * mutable state), so — see its doc — it is safe to obtain and to fire
 * concurrently with a next_batch/close on the owning thread. Once fired, the
 * stream is permanently aborted (every later next_batch returns Cancelled). */
typedef struct kernel_result_stream_canceller_t kernel_result_stream_canceller_t;

/* ─── Session config ──────────────────────────────────────────────────
 *
 * Build a config, set exactly one connection form and exactly one auth
 * form, then hand it to `kernel_session_open` (which consumes it). Only
 * PAT, OAuth M2M, OAuth U2M (interactive browser flow) and a host
 * credentials callback are exposed over the C ABI.
 */
KernelStatusCode kernel_session_config_new(KernelSessionConfig** out);
void kernel_session_config_free(KernelSessionConfig* config);

/* Connection identity — call exactly one; the last one wins. */
KernelStatusCode kernel_session_config_set_warehouse(KernelSessionConfig* config,
                                                     const char* host,
                                                     const char* warehouse_id);
KernelStatusCode kernel_session_config_set_http_path(KernelSessionConfig* config,
                                                     const char* host,
                                                     const char* http_path);

/* Connection port — optional, may be set before or after the host; last call
 * wins. `port` is a signed 64-bit integer so callers pass their own integer
 * type as is; a value outside 0..65535 returns KernelStatusCode_InvalidArgument.
 * `0` (the default) means unset. The scheme default (443 for https, 80 for
 * http) is accepted and changes nothing. Any other port is folded into the
 * host at kernel_session_open, so the kernel connects to host:port.
 *
 * The host must not carry userinfo (`user:pw@host`), a path, a query or a
 * fragment, and must be a valid host (an IPv6 address needs brackets). A
 * non-default port already in the host (`host:N` or `[v6]:N`) is kept and wins
 * over this one, and the kernel logs a warning when they differ; a default
 * port written in the host (`host:443`) counts as none. Validation is eager: a
 * bad combination returns KernelStatusCode_InvalidArgument from whichever of
 * this call or the host setter came second, and leaves the config unchanged.
 * Error text never repeats the host. */
KernelStatusCode kernel_session_config_set_port(KernelSessionConfig* config,
                                                int64_t port);

/* Authentication — call exactly one; the last one wins. */
KernelStatusCode kernel_session_config_set_auth_pat(KernelSessionConfig* config,
                                                    const char* token);
KernelStatusCode kernel_session_config_set_auth_m2m(KernelSessionConfig* config,
                                                    const char* client_id,
                                                    const char* client_secret);
/* OAuth M2M via a JWT private-key client assertion (RFC 7523): the kernel signs
 * a short-lived JWT with the private key and sends it as the client_assertion
 * instead of a client secret. `client_id`, `jwt_key_file` (PEM/PKCS#8 private
 * key path), and `jwt_kid` (key id in the JWT header) are required. Optional
 * (pass NULL to omit): `jwt_passphrase` (encrypted PKCS#8 key), `jwt_algorithm`
 * (RS256/384/512, PS256/384/512, ES256, ES384; NULL → RS256), `scopes`
 * (comma-separated; NULL → kernel default `all-apis`), and `token_url` (explicit
 * token endpoint; NULL → discover via OIDC). */
KernelStatusCode kernel_session_config_set_auth_m2m_jwt(KernelSessionConfig* config,
                                                        const char* client_id,
                                                        const char* jwt_key_file,
                                                        const char* jwt_kid,
                                                        const char* jwt_passphrase,
                                                        const char* jwt_algorithm,
                                                        const char* scopes,
                                                        const char* token_url);
/* OAuth U2M (user-to-machine: authorization code + PKCE, browser flow).
 * All args optional: `client_id` NULL → `databricks-sql-connector` client;
 * `redirect_port` 0 → kernel default (8030); `scopes` (comma-separated)
 * NULL → kernel default (`sql`,`offline_access`; `offline_access`
 * yields a cached, auto-refreshed refresh token). INTERACTIVE: opening the
 * session starts a localhost listener and opens the user's browser. */
KernelStatusCode kernel_session_config_set_auth_u2m(KernelSessionConfig* config,
                                                    const char* client_id,
                                                    uint16_t redirect_port,
                                                    const char* scopes);
/* Azure Entra service-principal M2M. The kernel owns Azure resolution: it
 * builds the Entra token endpoint + `{app}/.default` scope and auto-discovers
 * the tenant from the workspace `/aad/auth` redirect when `azure_tenant_id` is
 * NULL. `azure_client_id` and `azure_client_secret` (Entra app-registration
 * credentials) are required. Optional (pass NULL to omit): `azure_tenant_id`,
 * and `azure_workspace_resource_id` (workspace ARM resource id; when set, the
 * kernel also sends the Azure SP management token +
 * `X-Databricks-Azure-Workspace-Resource-Id` header, so a service principal
 * with an Azure RBAC role but no workspace membership can authenticate; NULL →
 * the data token authenticates alone). Azure AD U2M has no separate setter —
 * use kernel_session_config_set_auth_u2m (the kernel's workspace-federated
 * browser flow works against Azure Databricks workspaces). */
KernelStatusCode kernel_session_config_set_auth_azure_sp(KernelSessionConfig* config,
                                                         const char* azure_client_id,
                                                         const char* azure_client_secret,
                                                         const char* azure_tenant_id,
                                                         const char* azure_workspace_resource_id);

/* Set an opaque ID for kernel calls on this OS thread that can authenticate or
 * start result work, including kernel_result_stream_try_next_batch; it persists
 * until changed. Only callbacks registered with
 * kernel_session_config_set_auth_external_with_context receive the ID.
 * Zero means no caller. Set the ID, perform the call and reset to
 * zero on the same OS thread; runtimes that migrate callers (such as Go) must
 * pin the thread or perform all three steps in one native call. IDs must not
 * be reused while callbacks can still be pending: a callback may outlive a
 * timed-out call. */
void kernel_set_call_context(uint64_t id);

/* Host credentials callback. The kernel calls `callback` once per
 * authenticated request (retries included, no kernel cache). The callback adds
 * headers with kernel_auth_headers_add (usually `Authorization` plus any extra
 * headers), which replace custom headers of the same name, and returns 0. Any
 * other return fails that request with
 * KernelStatusCode_Unauthenticated and no retry; call
 * kernel_auth_headers_set_error first to give the reason (no credentials). The
 * kernel copies every string before the callback returns. Values with CR, LF or
 * NUL fail the request; User-Agent, Content-Type, Content-Length, Host,
 * Transfer-Encoding, Connection, Accept-Encoding, x-databricks-org-id and the
 * per-request x-databricks-metadata-operation-type,
 * x-databricks-sea-can-run-fully-sync and
 * x-databricks-require-thrift-native-metadata are ignored. The
 * kernel's token-federation exchange does not run unless explicitly enabled by
 * kernel_session_config_set_auth_external_federation. The separate
 * set_identity_federation_client_id setter does not apply to external auth.
 *
 * The context-aware callback receives the call's context ID, or zero for calls
 * without an ID, kernel-owned closes, cleanup and other background work.
 * kernel_session_close and kernel_executed_async_statement_close keep the
 * caller's ID. The automatic close after a drain carries the ID of the call
 * that reached the end of the stream. kernel_executed_statement_close_wait sends
 * the DELETE with the caller's ID, or waits for that automatic close, and returns
 * after the DELETE completes. If it fails, freeing the handle retries the close
 * once in the background with ID zero. kernel_executed_statement_close on a
 * statement that was not drained, and the drop fallback, use zero. Result-stream
 * work the kernel spawns
 * (prefetch, link fetch and refresh) carries the ID active when it was spawned,
 * and may outlive the call or the stream. Keep IDs registered for the life of
 * a result stream and handle expired IDs safely, including after stream close
 * or a timed-out call.
 * The callback runs on kernel threads, possibly concurrently, and must not call
 * kernel entry points other than kernel_auth_headers_*. `release` (may be NULL)
 * is called exactly once with `user_data` when the kernel no longer needs it:
 * after the session is closed and dropped, when the config is freed without
 * opening, or when a later set_auth_* call replaces this one. */
typedef struct KernelAuthHeaders KernelAuthHeaders;
typedef int32_t (*KernelAuthHeadersCallback)(void* user_data, KernelAuthHeaders* headers);
typedef int32_t (*KernelAuthHeadersContextCallback)(void* user_data, uint64_t call_context,
                                                     KernelAuthHeaders* headers);
typedef void (*KernelAuthReleaseCallback)(void* user_data);
KernelStatusCode kernel_session_config_set_auth_external(KernelSessionConfig* config,
                                                         KernelAuthHeadersCallback callback,
                                                         KernelAuthReleaseCallback release,
                                                         void* user_data);
KernelStatusCode kernel_session_config_set_auth_external_with_context(
    KernelSessionConfig* config, KernelAuthHeadersContextCallback callback,
    KernelAuthReleaseCallback release, void* user_data);
/* Enable native JWT-bearer federation for a previously registered external
 * callback. The optional client ID selects SP-wide federation; NULL or empty
 * selects account-wide federation. Foreign bearer JWTs are exchanged through
 * the session HTTP client; successes are cached until 40 seconds before expiry,
 * and failures use the original token for up to 60 seconds. An exchanged token
 * with a lifetime of 40 seconds or less is used once but not reused. The cache
 * holds at most 1024 source tokens and evicts the oldest when full, so an evicted
 * source may be exchanged again sooner. Other headers pass through. Returns
 * InvalidArgument if external auth has not been registered. Calling
 * kernel_session_config_set_auth_external or
 * kernel_session_config_set_auth_external_with_context again replaces the
 * registration and turns federation off; call this setter again afterwards. */
KernelStatusCode kernel_session_config_set_auth_external_federation(
    KernelSessionConfig* config, const char* identity_federation_client_id);
KernelStatusCode kernel_auth_headers_add(KernelAuthHeaders* headers, const char* name,
                                         const char* value);
KernelStatusCode kernel_auth_headers_set_error(KernelAuthHeaders* headers, const char* message);

/* Host HTTP callback (a custom transport). When set, every HTTP request of the
 * session goes to `callback` instead of the kernel's own client: SQL API,
 * OAuth (discovery, token, refresh), CloudFetch downloads, telemetry and
 * feature flags. The kernel still builds each request (retries and backoff,
 * auth, custom and x-databricks-org-id headers, the effective User-Agent,
 * per-request deadlines) and calls `callback` once per attempt. The host owns
 * TLS, proxying, connection pooling, redirects and compression, so the
 * kernel's TLS (including revocation and the client certificate) and proxy
 * settings are neither applied nor validated while a callback is set. Volume file
 * transfers (PUT/GET/REMOVE) and Azure tenant discovery fail with
 * KernelStatusCode_InvalidArgument while a callback is set. Cancelling a
 * statement does not abort a request already inside the callback; it ends at
 * its deadline. The callback must return by that deadline: a few seconds
 * after it the kernel stops waiting and fails the attempt as a timeout, while
 * the callback itself keeps running until it returns. A retry of that attempt
 * calls the callback again, so a host that never returns holds one kernel
 * thread per attempt until it does.
 *
 * The callback reads the request with kernel_http_request_* (method, full URL,
 * headers, body, and a deadline in milliseconds that covers the whole request),
 * performs it, fills `response` with kernel_http_response_* and returns 0. It
 * must set a status in 100-599 and write the whole, decoded body (one or more
 * write_body calls); a Content-Encoding other than identity, or a header with
 * CR, LF or NUL, fails the request without a retry. Retryable statuses are
 * retried as for the kernel's own client. Any non-zero return fails the
 * attempt; call kernel_http_response_set_error first with a kind:
 * KernelHttpErrorKind_Connect is retried for every request,
 * KernelHttpErrorKind_Timeout and KernelHttpErrorKind_Other only for idempotent
 * ones, and KernelHttpErrorKind_Tls and KernelHttpErrorKind_Permanent never.
 * Use Permanent for a failure another attempt cannot fix, such as a host name
 * that does not exist. A non-zero return without set_error is
 * KernelHttpErrorKind_Other.
 *
 * Request and response pointers are valid only while the callback runs; the
 * kernel copies everything the callback sets before it returns. The callback
 * runs on kernel threads, possibly concurrently, off the kernel's async
 * workers, and must not call kernel entry points other than kernel_http_*.
 * `release` (may be NULL) is called exactly once with `user_data` when the
 * kernel no longer needs it: after the session is closed and dropped (which can
 * be after kernel_session_close returns, once background clean-up requests
 * finish), when the config is freed without opening, or when a later
 * set_http_callback call replaces this one. `release` may run on any thread,
 * including a kernel worker, so it must not block. A rejected call (NULL config or
 * callback) returns KernelStatusCode_InvalidArgument and does not release. */
typedef struct KernelHttpRequest KernelHttpRequest;
typedef struct KernelHttpResponse KernelHttpResponse;
typedef enum KernelHttpErrorKind {
  KernelHttpErrorKind_Other = 0,
  KernelHttpErrorKind_Connect = 1,
  KernelHttpErrorKind_Timeout = 2,
  KernelHttpErrorKind_Tls = 3,
  KernelHttpErrorKind_Permanent = 4,
} KernelHttpErrorKind;
typedef int32_t (*KernelHttpCallback)(void* user_data, const KernelHttpRequest* request,
                                      KernelHttpResponse* response);
typedef void (*KernelHttpReleaseCallback)(void* user_data);
KernelStatusCode kernel_session_config_set_http_callback(KernelSessionConfig* config,
                                                         KernelHttpCallback callback,
                                                         KernelHttpReleaseCallback release,
                                                         void* user_data);
/* Request accessors. Strings are NUL-terminated; a NULL request or an
 * out-of-range header index returns NULL (or 0). The body accessor writes the
 * length to `*len` and returns NULL for an empty body. */
const char* kernel_http_request_method(const KernelHttpRequest* request);
const char* kernel_http_request_url(const KernelHttpRequest* request);
size_t kernel_http_request_header_count(const KernelHttpRequest* request);
const char* kernel_http_request_header_name(const KernelHttpRequest* request, size_t index);
const char* kernel_http_request_header_value(const KernelHttpRequest* request, size_t index);
const uint8_t* kernel_http_request_body(const KernelHttpRequest* request, size_t* len);
uint64_t kernel_http_request_timeout_ms(const KernelHttpRequest* request);
/* Response setters. Each copies its input. An invalid status or header returns
 * KernelStatusCode_InvalidArgument and also fails the request, as do a NULL
 * header name or value and NULL `data` with a non-zero `len`. `data` may be
 * NULL when `len` is 0. `kind` is a KernelHttpErrorKind; `message` (may be
 * NULL) must not contain credentials. The kernel removes the user info, query
 * and fragment of URLs in it. */
KernelStatusCode kernel_http_response_set_status(KernelHttpResponse* response, int32_t status);
KernelStatusCode kernel_http_response_add_header(KernelHttpResponse* response, const char* name,
                                                 const char* value);
KernelStatusCode kernel_http_response_write_body(KernelHttpResponse* response,
                                                 const uint8_t* data, size_t len);
KernelStatusCode kernel_http_response_set_error(KernelHttpResponse* response, int32_t kind,
                                                const char* message);

/* Host proxy resolver. When set, the host decides the proxy for every
 * connection of the session: SQL API, OAuth (discovery, token, refresh),
 * CloudFetch downloads, telemetry, feature flags, Volume file transfers, Azure
 * tenant discovery and each redirect hop. The kernel calls `callback` with the
 * destination as `scheme://host[:port]/` (host lower-cased, a trailing dot
 * kept; the port only when the URL has one) the first time the session
 * connects to that scheme, host and port. The kernel keeps that answer (direct,
 * proxy or refusal) and uses it for every later connection and request to the
 * same scheme, host and port for the life of the session; concurrent first
 * requests wait for the one call. The answer for a destination must not change
 * during a session: a host whose answer changes gets its first answer. The
 * proxy environment variables are not read while a resolver is set.
 *
 * The callback calls exactly one of the kernel_proxy_answer_* setters and
 * returns 0: set_direct connects to the destination, set_proxy connects only
 * to that proxy (http, https, socks4, socks4a, socks5 or socks5h; credentials
 * as URL userinfo; CONNECT for https destinations), set_refusal refuses it.
 * A redirect from a plain-http destination to another scheme on the same host
 * and port is not followed. A plain-http request redirected to a plain-http
 * destination whose proxy needs credentials is sent to that proxy without
 * them (the proxy answers 407); https destinations are not affected.
 * The request fails closed, with no connection and no lookup of the
 * destination, when the answer is a refusal, a proxy URL the kernel cannot
 * use, missing, set more than once or rejected by a setter, or when the
 * callback returns non-zero. Such a failure is the destination's cached
 * decision and is not retried; its error names the destination's origin and
 * the reason of that decision (never the proxy URL), so the reason must not
 * contain credentials. Of a reason longer than 1024 bytes the error carries
 * the first 1024 bytes (fewer when that would split a UTF-8 character)
 * followed by "...", so up to 1027 bytes.
 *
 * The callback runs on the kernel's async workers, possibly concurrently, on
 * the connect path: it must be fast, must not block and must not call kernel
 * entry points other than kernel_proxy_answer_*. The setters copy their input;
 * the answer pointer is valid only while the callback runs and a setter
 * rejects NULL and strings with CR or LF (InvalidArgument). Opening fails with
 * KernelStatusCode_InvalidArgument when kernel_session_config_set_proxy or
 * kernel_session_config_set_http_callback is also set. `release` (may be NULL)
 * is called exactly once with `user_data` when the kernel no longer needs it:
 * after the session is closed and dropped (which can be after
 * kernel_session_close returns, once background clean-up requests finish), when
 * the open fails, when the config is freed without opening, or when a later
 * set_proxy_resolver call replaces this one. A rejected call (NULL config or
 * callback) returns KernelStatusCode_InvalidArgument and does not release. */
typedef struct KernelProxyAnswer KernelProxyAnswer;
typedef int32_t (*KernelProxyResolverCallback)(void* user_data, const char* url,
                                               KernelProxyAnswer* answer);
typedef void (*KernelProxyResolverReleaseCallback)(void* user_data);
KernelStatusCode kernel_session_config_set_proxy_resolver(KernelSessionConfig* config,
                                                          KernelProxyResolverCallback callback,
                                                          KernelProxyResolverReleaseCallback release,
                                                          void* user_data);
KernelStatusCode kernel_proxy_answer_set_direct(KernelProxyAnswer* answer);
KernelStatusCode kernel_proxy_answer_set_proxy(KernelProxyAnswer* answer, const char* proxy_url);
KernelStatusCode kernel_proxy_answer_set_refusal(KernelProxyAnswer* answer, const char* reason);

/* Optional SP-wide Workload Identity Federation client id used by mandatory
 * token exchange. Unset selects BYOT / account-wide WIF. */
KernelStatusCode
kernel_session_config_set_identity_federation_client_id(KernelSessionConfig* config,
                                                        const char* client_id);

/* Optional OAuth token-endpoint override, applied to whichever OAuth mode
 * (M2M, M2M-JWT, or U2M) is selected. Points the token exchange at a non-workspace
 * endpoint — e.g. the Azure/Entra token endpoint
 * `https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token` for an Azure
 * service principal. Unset → OIDC discovery against the workspace host.
 * No effect on PAT auth.
 *
 * The override replaces the token endpoint ONLY. For U2M the authorization
 * endpoint always comes from OIDC discovery against the workspace host — it is
 * never derived from this override — so no particular suffix is required and no
 * value is rejected at session open. M2M / M2M-JWT likewise only have their
 * token endpoint replaced. */
KernelStatusCode
kernel_session_config_set_oauth_token_endpoint(KernelSessionConfig* config,
                                               const char* token_endpoint);

/* Optional OAuth scopes (comma-separated), applied to whichever OAuth mode
 * (M2M, M2M-JWT, or U2M) is selected — e.g.
 * `2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default` for an Azure service
 * principal (M2M), or `sql,offline_access` (U2M). Mirrors the single
 * `oauth_scopes` the pyo3 / napi bindings expose across both flows. Unset →
 * kernel per-mode default (`all-apis` for M2M; `sql offline_access` for U2M).
 * For U2M and M2M-JWT it takes precedence over any scopes passed positionally
 * to kernel_session_config_set_auth_u2m / kernel_session_config_set_auth_m2m_jwt. */
KernelStatusCode
kernel_session_config_set_oauth_scopes(KernelSessionConfig* config,
                                       const char* scopes);

/* Add (or overwrite) one session-conf entry. Keys are normally server SET
 * parameters forwarded unchanged on the SEA wire. A small set of
 * reserved keys are instead CLIENT-ONLY: they tune the kernel locally, are
 * consumed before session creation, and NEVER reach the wire. Client-only keys
 * (matched case-insensitively):
 *
 *   cloudfetch_max_chunks_in_memory  — positive integer; how many decompressed
 *       CloudFetch chunks the kernel holds in memory at once (bounds peak RSS on
 *       large result sets; default 16). A value above the kernel ceiling (256) is
 *       clamped; a non-numeric / non-positive value is ignored (default kept) with
 *       a warning — a bad tuning value never fails session open. */
KernelStatusCode kernel_session_config_set_session_conf(KernelSessionConfig* config,
                                                        const char* key,
                                                        const char* value);

/* Select whether GEOMETRY / GEOGRAPHY results use their native Arrow
 * representation. `enabled = true` requests Arrow
 * `struct<srid: int32, wkb: binary>` values; `false` requests WKT / EWKT in
 * Arrow UTF-8 values. Omitting this setter uses the enabled kernel default.
 * The kernel normalizes both standard-warehouse text and Reyden native Arrow
 * results locally; this setting is never sent to SEA. A raw
 * `EnableGeoSpatialSupport` entry set through
 * kernel_session_config_set_session_conf remains server-bound and is forwarded
 * unchanged. */
KernelStatusCode kernel_session_config_set_enable_geospatial_support(
    KernelSessionConfig* config, bool enabled);

/* Append one HTTP header sent on every request. Call once per header
 * (order preserved); `name` and `value` are both required. */
KernelStatusCode kernel_session_config_set_custom_header(KernelSessionConfig* config,
                                                         const char* name, const char* value);

/* Configure whether authenticated SEA responses may use HTTP compression.
 * Disabled by default. */
KernelStatusCode kernel_session_config_set_sea_response_compression_enabled(
    KernelSessionConfig* config, bool enabled);

/* Configure the total timeout for one HTTP request, from connection start
 * through response-body completion. A separate 30s connection timeout also
 * applies, so connection establishment is bounded by the shorter limit.
 * `request_timeout_ms == 0` keeps the kernel default (120s). For Volume file
 * transfers it is an idle limit: a transfer fails after this long without
 * progress. */
KernelStatusCode kernel_session_config_set_request_timeout(KernelSessionConfig* config,
                                                           uint64_t request_timeout_ms);

/* Configure the maximum number of idle HTTP connections retained per host.
 * `max_connections` must be greater than zero. Omitting this setter keeps the
 * kernel default (100). */
KernelStatusCode kernel_session_config_set_max_connections(KernelSessionConfig* config,
                                                            size_t max_connections);

/* Initialize kernel logging, process-wide and ONCE (first non-OFF call wins;
 * later calls are no-ops). `level` is OFF/ERROR/WARN/INFO/DEBUG/TRACE
 * (NULL → RUST_LOG, default warn); `file_path` NULL → stderr. Not tied to
 * a session — lets a host route kernel logs into its own log file. OFF returns
 * Success without installing a subscriber or consuming the once-only slot, so
 * a later non-OFF initializer can still win.
 *
 * A non-UTF-8 `file_path` returns InvalidArgument. OFF behaves as described
 * above. For a non-OFF call, the result reflects the first non-OFF call's
 * outcome (a later call's level/file have no effect and are not described by
 * its return): Success when logging was installed against the request; Internal
 * (with a stored last-error) when that install did not fully honour the request
 * — the file could not be opened (falls back to stderr), a callback sink from
 * an earlier kernel_init_logging_callback already won (this file/stderr
 * request had no effect), or another component already owns the global
 * subscriber (no kernel subscriber installed). */
KernelStatusCode kernel_init_logging(const char* level, const char* file_path);

/* One callback-delivered kernel log record. `message` contains the rendered
 * event text and fields recorded directly on that event; fields attached only
 * to enclosing spans are not included. Delivery is synchronous on the thread
 * that emitted the record: the callback must return promptly, or it will delay
 * that kernel operation. Hosts that need asynchronous logging can copy the
 * record into their own bounded queue and return. Strings are valid only during
 * the callback. Calls may be concurrent; copy retained strings and synchronize
 * the destination. `user_data` is the pointer supplied at initialization.
 * Kernel threads run with SIGPIPE blocked; callbacks must not unblock it. */
typedef void (*KernelLogCallback)(const char* level, const char* target,
                                  const char* message, void* user_data);

/* Initialize kernel logging through a host callback. The level and process-wide
 * first-non-OFF-call-wins behavior match kernel_init_logging. OFF returns
 * Success without installing a subscriber or consuming the once-only slot, so
 * a later non-OFF initializer can still win. The callback must remain valid for
 * the process lifetime, return promptly, must not unwind, and must not re-enter
 * the kernel C ABI. A NULL callback returns InvalidArgument. Returns Internal
 * (with a stored last-error) when the callback was NOT installed because a
 * file/stderr sink from an earlier
 * kernel_init_logging already won, a different callback from an earlier
 * kernel_init_logging_callback already won, or another component owns the global
 * subscriber; Success means level OFF was requested (which installs nothing and
 * does not consume the initialization slot) or this exact callback + user_data
 * is the installed sink (a later call with the identical callback and user_data
 * also succeeds). */
KernelStatusCode kernel_init_logging_callback(const char* level,
                                              KernelLogCallback callback,
                                              void* user_data);

/* ─── Proxy / TLS (optional) ──────────────────────────────────────────
 *
 * All optional; defaults are: no explicit proxy (reqwest honours
 * HTTP(S)_PROXY / NO_PROXY env vars) and strict TLS (system trust store,
 * valid chain, hostname verified). Any setter below is a relaxation or
 * override.
 */

/* Route traffic through an HTTP/HTTPS or SOCKS proxy. `url` is required
 * (e.g. "http://proxy.corp:8080" or "socks5h://proxy.corp:1080"; schemes
 * http, https, socks4, socks4a, socks5, socks5h); `username` / `password` /
 * `bypass_hosts` (comma-separated) are optional — pass NULL to omit. */
KernelStatusCode kernel_session_config_set_proxy(KernelSessionConfig* config, const char* url,
                                                 const char* username, const char* password,
                                                 const char* bypass_hosts);

/* Add a PEM-encoded CA-certificate bundle (`pem`/`len` bytes) to the TLS
 * trust store on top of the system roots (corporate re-signing proxy /
 * on-prem CA). */
KernelStatusCode kernel_session_config_set_tls_trusted_certs(KernelSessionConfig* config,
                                                             const uint8_t* pem, size_t len);

/* Accept self-signed / invalid server certs (disables chain validation).
 * Development / on-prem only. */
KernelStatusCode kernel_session_config_set_tls_allow_self_signed(KernelSessionConfig* config,
                                                                 bool allow);

/* Skip the certificate hostname-vs-SNI check. Development / lab only. */
KernelStatusCode kernel_session_config_set_tls_skip_hostname_verification(KernelSessionConfig* config,
                                                                         bool skip);

/* Configure a client certificate and private key for mutual TLS (mTLS).
 * Both values are required and configured atomically. `cert_pem` contains
 * the PEM leaf certificate followed by any intermediate certificates;
 * `key_pem` contains the matching unencrypted PEM private key. PKCS#8 is
 * recommended for portability across the kernel's TLS backends.
 *
 * A null pointer or zero length for either value returns InvalidArgument.
 * The input buffers are copied before this function returns. */
KernelStatusCode kernel_session_config_set_tls_client_certificate(
    KernelSessionConfig* config, const uint8_t* cert_pem, size_t cert_len,
    const uint8_t* key_pem, size_t key_len);

/* Enable or disable TLS certificate-revocation checking (default: off).
 *
 * Supported only on Windows with the tls-rustls backend, where Windows CryptoAPI
 * checks the revocation of the chain it builds for the server certificate, after
 * webpki has verified the chain. A revoked certificate is always rejected.
 * `accept_undetermined` governs a status that cannot be determined (a fetch
 * failure or timeout, an offline status, a partial chain): false rejects it
 * (strict), true accepts it. `check_revocation` false disables the check whatever
 * `accept_undetermined` says. Revocation is also skipped when the self-signed
 * setter is set.
 *
 * CRL and OCSP retrieval uses Windows networking and proxy settings, not the
 * kernel's proxy configuration, and Windows caches the results. The check is
 * synchronous: it blocks the calling thread's TLS handshake until CryptoAPI
 * returns, so a connect or operation timeout can be exceeded by up to the
 * revocation budget (about 10 s for CRL and OCSP retrieval in total, shared by a
 * handshake's one or two chain builds; AIA and other chain-building fetches are
 * bounded per URL, not in total). Session
 * resumption is disabled while checking is on.
 *
 * Requesting it on any other platform, or on tls-native, makes opening a session
 * fail with InvalidArgument, and the error names the unsupported platform or
 * backend. So does requesting it for a host that is not https. */
KernelStatusCode kernel_session_config_set_tls_certificate_revocation(
    KernelSessionConfig* config, bool check_revocation, bool accept_undetermined);

/* Configure the HTTP retry / backoff policy. `min_wait_ms` / `max_wait_ms`
 * are the backoff-wait bounds between attempts (the wait is exponential
 * with jitter, clamped to this range); `max_retries` is the number of
 * retries AFTER the initial attempt (so at most `max_retries + 1` total
 * attempts, and `0` disables retries); `overall_timeout_ms` is the cumulative
 * retry budget across all attempts (`0` keeps the kernel default — pass
 * non-zero to override it). Lets a host's RetryWaitMin / RetryWaitMax /
 * RetryMax / retry-timeout surface override the kernel's built-in policy
 * (default 5 retries, 1s..60s, 900s budget) when this setter is not called.
 *
 * The retry budget is ALWAYS bounded — there is no "unlimited" value. A large
 * `max_retries` is still capped by the (default or overridden) budget: if the
 * exponential backoff sums past `overall_timeout_ms` the remaining attempts do
 * not run, so raise `overall_timeout_ms` alongside a large `max_retries` if you
 * want them all to fire. A non-zero `overall_timeout_ms` smaller than
 * `min_wait_ms` guarantees ZERO retries (the first backoff already exceeds the
 * budget); it is accepted but the kernel logs a warning.
 *
 * `min_wait_ms == 0` or `max_wait_ms < min_wait_ms` returns InvalidArgument.
 * Benefits ODBC too. */
KernelStatusCode kernel_session_config_set_retry_config(KernelSessionConfig* config,
                                                        uint64_t min_wait_ms, uint64_t max_wait_ms,
                                                        uint32_t max_retries,
                                                        uint64_t overall_timeout_ms);

/* Configure telemetry collection/export. Telemetry is disabled by default.
 * `batch_size`, `flush_interval_ms`, and `close_flush_timeout_ms` must be > 0.
 * `max_retries == 0` disables telemetry export retries; `retry_delay_ms == 0`
 * means immediate retry. Telemetry failures are fail-open and never change user
 * operation results. */
KernelStatusCode kernel_session_config_set_telemetry_config(KernelSessionConfig* config,
                                                            bool enabled, size_t batch_size,
                                                            uint64_t flush_interval_ms,
                                                            uint32_t max_retries,
                                                            uint64_t retry_delay_ms,
                                                            uint64_t close_flush_timeout_ms);

/* Optional telemetry configuration for hosts that must distinguish an omitted
 * enablement setting from an explicit false. Passing `telemetry_config == NULL`
 * leaves the kernel telemetry configuration unchanged. Otherwise the tuning
 * fields are applied and `has_enabled` controls whether `enabled` overrides the
 * workspace feature flag. The original positional setter above remains ABI
 * compatible and is equivalent to this function with `has_enabled = true`. */
typedef struct KernelTelemetryConfig {
  bool has_enabled;
  bool enabled;
  size_t batch_size;
  uint64_t flush_interval_ms;
  uint32_t max_retries;
  uint64_t retry_delay_ms;
  uint64_t close_flush_timeout_ms;
} KernelTelemetryConfig;

KernelStatusCode kernel_session_config_set_telemetry_config_v2(
    KernelSessionConfig* config, const KernelTelemetryConfig* telemetry_config);

/* Configure telemetry circuit-breaker behavior. `threshold` and `timeout_ms`
 * must be > 0 when circuit breaking is enabled. If this setter is not called,
 * the kernel keeps its default circuit-breaker policy. */
KernelStatusCode kernel_session_config_set_telemetry_circuit_breaker_config(
    KernelSessionConfig* config, bool enabled, uint32_t threshold, uint64_t timeout_ms);

/* Configure driver/runtime/system identity supplied by the binding layer.
 * Every string argument is optional: pass NULL for values the binding does not
 * know. The kernel fills any missing fields it can derive before emitting
 * telemetry. Non-NULL strings must be UTF-8. */
KernelStatusCode kernel_session_config_set_driver_system_configuration(
    KernelSessionConfig* config, const char* driver_name, const char* driver_version,
    const char* runtime_name, const char* runtime_version, const char* runtime_vendor,
    const char* os_name, const char* os_version, const char* os_arch,
    const char* client_app_name, const char* locale_name, const char* char_set_encoding,
    const char* process_name);

/* Whether transaction control is ignored (no-oped). `ignore = true` (the
 * default) gives IgnoreTransactions=1 semantics: commit / rollback /
 * autocommit-off become silent no-ops. `ignore = false` enables real
 * multi-statement transactions (Private Preview; requires catalog-managed
 * tables server-side). Shared by all drivers (ODBC / Python / Go / Node). */
KernelStatusCode kernel_session_config_set_ignore_transactions(KernelSessionConfig* config,
                                                               bool ignore);

/* Configure the on-disk OAuth token cache for U2M (browser) auth. Mirrors
 * the EnableTokenCache / TokenCachePassPhrase pair exposed by the reference
 * ODBC driver and JDBC.
 *
 * `enabled = true` (the default) persists the refresh token under
 * ~/.config/databricks-sql-kernel/oauth/ so the user is not sent through
 * the browser on every connection. The file is ALWAYS encrypted
 * (AES-256-CBC, PBKDF2-HMAC-SHA256) — there is no plaintext mode. A
 * non-NULL `passphrase` keys it; NULL or blank falls back to a
 * machine-local derived key, matching the reference driver, which caches
 * with an empty TokenCachePassPhrase. Supplying a passphrase is stronger:
 * the derived key defends against the cache file being read elsewhere (a
 * backup, an image layer, a support bundle), not against an attacker who
 * can already run code as this user.
 *
 * `enabled = false` disables DISK PERSISTENCE ONLY; tokens are still
 * reused and refreshed in memory for the session's lifetime, so this does
 * not re-trigger the browser flow on every refresh. Use it when the
 * process must not write credentials to disk at all. `passphrase` is
 * ignored in that case.
 *
 * Only U2M auth touches the cache; PAT and M2M ignore this setting.
 *
 * The on-disk format is wire-compatible with the JDBC driver's
 * EncryptedFileTokenCache (given the same passphrase). */
KernelStatusCode kernel_session_config_set_u2m_token_cache_config(KernelSessionConfig* config,
                                                                  bool enabled,
                                                                  const char* passphrase);

/* Set one CLIENT-SIDE result knob by name (key = value).
 *
 * Counterpart to kernel_session_config_set_session_conf: that one carries
 * SERVER session confs (ANSI_MODE, TIMEZONE, ...) to the SEA wire; this one
 * configures how the kernel requests, fetches, buffers, and post-processes
 * results. These keys are kept out of the server session configuration.
 *
 * Key/value (rather than one typed setter per knob) so the signature never
 * changes as new result knobs are added, and so a host that already has DSN
 * / connection-string attributes can forward them in a loop. Unknown keys
 * and unparseable values are REJECTED (InvalidArgument + stored error), not
 * silently ignored.
 *
 * Recognised keys (case-insensitive):
 * - "cloudfetch_enabled" = "true"|"false" — false serves every result
 *   through paged inline delivery without cloud-storage downloads.
 * - "lz4_compression_enabled" = "true"|"false", for LZ4 compression
 *   for Arrow results. Sets the session default; defaults to "true".
 *   The C ABI has no per-statement compression setter.
 * - "cloudfetch_link_prefetch_window" = positive integer.
 * - "cloudfetch_max_chunks_in_memory" = positive integer (bounds peak RSS;
 *   values above the kernel ceiling of 256 are clamped with a warning).
 * - "inline_max_chunks_in_memory" = positive integer (inline-Arrow prefetch
 *   window for paged inline results).
 * - "complex_types_as_json" = "true"|"false" — render ARRAY / MAP / STRUCT /
 *   VARIANT / GEOMETRY / GEOGRAPHY as JSON text (PySQL
 *   _use_arrow_native_complex_types=False, JDBC complexDatatypeSupport=false).
 * - "intervals_as_string" = "true"|"false" — render INTERVAL / DURATION as
 *   canonical Databricks text (for pyarrow-Python bindings).
 *
 * A server session-conf key passed here (e.g. "ANSI_MODE") is rejected —
 * use kernel_session_config_set_session_conf for those. */
KernelStatusCode kernel_session_config_set_client_conf(KernelSessionConfig* config,
                                                       const char* key, const char* value);

/* ─── Session lifecycle ───────────────────────────────────────────────*/

/*
 * Open a session. CONSUMES `config` on both success and failure — do not
 * use or free `config` afterwards. On success, `*out` holds a session
 * handle released with `kernel_session_close`.
 */
KernelStatusCode kernel_session_open(KernelSessionConfig* config, kernel_session_t** out);
KernelStatusCode kernel_session_close(kernel_session_t* session);

/* Report whether a session is still OPEN (its delete has not been
 * initiated). Writes true/false to `*out`. LOCAL check only — no server
 * round-trip, so it does NOT detect a server idle-timeout or dropped
 * link; it reports only whether the handle has been closed/superseded.
 * A host backing SQL_ATTR_CONNECTION_DEAD should read `true` as
 * "not known-dead", not a positive liveness guarantee. No ownership. */
KernelStatusCode kernel_session_is_open(const kernel_session_t* session, bool* out);

/* Actively validate the session against the server by round-tripping a
 * lightweight `SELECT 1` test query (result discarded). This is the
 * I/O-performing complement of kernel_session_is_open: it reaches the
 * server, so it DOES detect a server idle-timeout, a killed warehouse, or
 * a dropped link. Returns Success when the round-trip completes (session
 * alive); on failure returns the mapped status (a transport/availability
 * failure surfaces as Unavailable / NetworkError / Timeout — treat as
 * "connection dead" when backing SQL_ATTR_CONNECTION_DEAD; the full error
 * is in kernel_get_last_error).
 *
 * `timeout_secs` bounds the WHOLE probe (every retry and HTTP round-trip
 * included) to that many seconds; 0 means no per-call deadline (the probe
 * runs on the session's own retry/timeout budget — the historical
 * behaviour). This is the per-call deadline a host backs
 * `ConnectionTestTimeout` with: with 0 the configured value has no effect.
 * When the probe exceeds the deadline the call returns Timeout (typed error
 * in kernel_get_last_error). The bound is scoped to this probe and cannot
 * alter the timeout of later requests on the session.
 *
 * Runs SQL, so it MUST be called from a native (non-async-runtime) thread.
 * No ownership. */
KernelStatusCode kernel_session_test(const kernel_session_t* session, uint64_t timeout_secs);

/* Construct a new mutable statement bound to this session. */
KernelStatusCode kernel_session_new_statement(kernel_session_t* session,
                                              kernel_statement_t** out);

/* ─── Transaction control ─────────────────────────────────────────────
 *
 * Transaction control is expressed as session-scoped SQL and shared by all
 * drivers. When the session was opened with ignore_transactions = true (the
 * default), these are silent no-ops returning Success. When false (opt-in),
 * they issue SET AUTOCOMMIT / COMMIT / ROLLBACK on the session; real
 * multi-statement transactions require catalog-managed tables server-side.
 * The three mutating calls run SQL and MUST be invoked from a native
 * (non-async-runtime) thread. */

/* Set autocommit mode. false begins an explicit transaction; true returns to
 * auto-commit. Issues `SET AUTOCOMMIT = TRUE|FALSE`. No-op when transactions
 * are ignored. */
KernelStatusCode kernel_session_set_autocommit(kernel_session_t* session, bool enabled);

/* Read the current autocommit mode into `*out`. Local read — no round-trip. */
KernelStatusCode kernel_session_get_autocommit(const kernel_session_t* session, bool* out);

/* Commit the current transaction (issues `COMMIT`). No-op when ignored. */
KernelStatusCode kernel_session_commit(kernel_session_t* session);

/* Roll back the current transaction (issues `ROLLBACK`). No-op when ignored. */
KernelStatusCode kernel_session_rollback(kernel_session_t* session);

/* ─── Statement ───────────────────────────────────────────────────────*/

/* Set the statement's SQL text, replacing any previously set SQL. Also clears
 * every previously-bound parameter (raw, typed, and native parameter sets),
 * so a reused statement handle starts each query with a fresh parameter set. */
KernelStatusCode kernel_statement_set_sql(kernel_statement_t* stmt, const char* sql);

/* Snapshot current scalar bindings as the next ordered native parameter set,
 * then clear the scalar bindings. Repeat bind + add_parameter_set for each set,
 * then use kernel_statement_execute to submit the entire batch in one request.
 * The caller selects eligible SQL; the server validates the parameter sets.
 * Scalar bindings and batch sets cannot be submitted together.
 * kernel_statement_set_sql clears all snapshots. Execute retains them.
 * num_modified_rows reports the aggregate affected count, or -1 if unavailable.
 *
 * Errors reading the batch's affected-row count are non-retryable because
 * the rows may already be committed. */
KernelStatusCode kernel_statement_add_parameter_set(kernel_statement_t* stmt);

/* Typed positional parameter binding (1-based ordinal); the kernel infers the
 * SEA wire type from the C type. These are the "typed params" the
 * kernel_statement_bind_parameter contract refers to: within one parameter set they
 * cannot be combined with kernel_statement_bind_parameter (raw binds) — pick one
 * binding style. The conflict is reported at kernel_statement_execute, not here. */
KernelStatusCode kernel_statement_bind_null(kernel_statement_t* stmt, size_t ordinal);
KernelStatusCode kernel_statement_bind_int64(kernel_statement_t* stmt, size_t ordinal,
                                             int64_t value);
KernelStatusCode kernel_statement_bind_double(kernel_statement_t* stmt, size_t ordinal,
                                              double value);
KernelStatusCode kernel_statement_bind_bool(kernel_statement_t* stmt, size_t ordinal, bool value);
KernelStatusCode kernel_statement_bind_string(kernel_statement_t* stmt, size_t ordinal,
                                              const char* value);

/* Bind a pre-marshalled parameter: host-supplied Databricks type name +
 * stringified value, positional or named. For a host that already stringifies
 * values and knows the SQL type (e.g. the Go driver). name NULL/empty ->
 * positional (ordinal assigned at execute in push order); non-empty -> named.
 * value NULL -> SQL NULL (pass sql_type "VOID"); sql_type must be non-NULL and
 * non-empty (an empty type is rejected here with InvalidArgument).
 *
 * Lifecycle: raw binds ACCUMULATE (each call appends a marker in push order);
 * they carry no ordinal to overwrite by. kernel_statement_add_parameter_set
 * snapshots and clears current binds. kernel_statement_set_sql clears ALL
 * scalar binds and parameter sets. kernel_statement_execute does NOT clear
 * them, so a host reusing one statement handle across queries must call
 * set_sql before re-binding, or the prior query's markers persist and the
 * server sees the wrong parameter count.
 *
 * Two mutual-exclusion rules hold within each scalar parameter set, enforced at
 * kernel_statement_execute (this call always returns Success on a valid
 * arg — the conflict surfaces later as InvalidArgument from execute):
 *   - positional and named raw params cannot be mixed;
 *   - raw params cannot be mixed with the typed positional binders
 *     (kernel_statement_bind_null/int64/double/bool/string above). */
KernelStatusCode kernel_statement_bind_parameter(kernel_statement_t* stmt,
                                                 const char* name,
                                                 const char* sql_type,
                                                 const char* value);

/*
 * Set per-statement query tags — key/value annotations sent with this
 * statement's execution for cost attribution and tracking. `query_tags` is the
 * serialized wire form: comma-separated `key:value` pairs, with a bare `key`
 * (no colon) for a valueless tag, e.g. "team:eng,job:etl,production"; backslash
 * escapes the separators in a value ("\:", "\,", "\\"). This is the same string
 * a host already builds for the Thrift `confOverlay` path (Go/Node connectors),
 * so it is passed through unchanged and re-parsed into the native SEA query_tags
 * array at execute time. A non-empty value replaces the statement's tags; an
 * empty string clears any previously-set tags (they otherwise persist across
 * kernel_statement_set_sql, so pass "" to reset a reused statement handle).
 * `query_tags` must be a NUL-terminated UTF-8 string.
 */
KernelStatusCode kernel_statement_set_query_tags(kernel_statement_t* stmt,
                                                 const char* query_tags);

/*
 * Set the local directories Volume transfers of `stmt` may use. With them,
 * executing a Volume PUT, GET or REMOVE also runs its file transfer, and the
 * execution fails if the transfer does. `allowed_paths_json`: JSON array of
 * local directories a transfer may use; the local path, with symlinks
 * resolved, must be inside one of them. NULL clears them, so a Volume
 * statement returns its instruction row without transferring. The setting
 * survives kernel_statement_set_sql. This API takes no upload bytes, so
 * `PUT '__input_stream__'` fails.
 */
KernelStatusCode kernel_statement_set_volume_allowed_paths(kernel_statement_t* stmt,
                                                           const char* allowed_paths_json);

/*
 * Wait-for-result execution without an overall client polling deadline.
 * On success, release `*out` with
 * `kernel_executed_statement_close`.
 */
KernelStatusCode kernel_statement_execute(kernel_statement_t* stmt,
                                          kernel_executed_statement_t** out);

/*
 * Wait-for-result execution with a client-side deadline in milliseconds.
 * Zero selects unlimited execution; values above
 * DATABRICKS_KERNEL_MAX_CLIENT_QUERY_TIMEOUT_MS return InvalidArgument. A finite
 * deadline starts on entry and covers execution through terminal-state mapping,
 * and excludes result materialisation and fetching. A status request already in
 * flight at the deadline may finish within a fixed five-second grace period; no
 * new status request starts after the deadline. The deadline is never sent to
 * the server.
 *
 * Timeout returns KernelStatusCode_Timeout with SQLSTATE HYT00 and leaves
 * `*out` NULL. Cleanup is best effort and asynchronous; `stmt` remains reusable.
 *
 * This function has the same handle invalidation and panic contract as
 * kernel_statement_execute.
 */
KernelStatusCode kernel_statement_execute_with_timeout_ms(
    kernel_statement_t* stmt, uint64_t timeout_ms,
    kernel_executed_statement_t** out);

/* Submit-and-return. On success, *out owns an async executed handle. */
KernelStatusCode kernel_statement_submit(kernel_statement_t* stmt,
                                         kernel_executed_async_statement_t** out);

/* Submit-and-return with a client-side execution deadline in milliseconds.
 * Zero selects unlimited execution; values above
 * DATABRICKS_KERNEL_MAX_CLIENT_QUERY_TIMEOUT_MS return InvalidArgument. The
 * deadline starts on entry and is retained by the returned async handle across
 * status polls. If it expires before a terminal status is observed, status
 * returns Timeout with SQLSTATE HYT00 and the kernel schedules best-effort
 * cancel/close cleanup. One exception: if the deadline fires DURING the initial
 * submit round-trip (before the server returns a statement id), no id is known
 * yet, so no cancel/close can be scheduled; a statement the server may have
 * created is left for session-close to reclaim. This window is small because
 * submit uses wait_timeout=0s. Result fetching is outside this deadline. */
KernelStatusCode kernel_statement_submit_with_timeout_ms(
    kernel_statement_t* stmt, uint64_t timeout_ms,
    kernel_executed_async_statement_t** out);

/*
 * Free the statement lifecycle owner. Does NOT free executed-handle
 * boxes — each executed handle is a separate allocation that you must
 * release with `kernel_executed_statement_close`.
 *
 * ORDERING: close the statement LAST. Executed handles produced by this
 * statement (and any result stream borrowed from them) share a validity
 * flag with the statement; closing the statement invalidates them, after
 * which `kernel_executed_statement_get_result_stream`,
 * `kernel_executed_statement_num_modified_rows`, and
 * `kernel_result_stream_next_batch` on those handles return
 * `KernelStatusCode_InvalidStatementHandle` (a defined error, never UB).
 * Drain / close the result stream, then the executed handle(s), then the
 * statement. The statement must outlive every handle it produced.
 */
KernelStatusCode kernel_statement_close(kernel_statement_t* stmt);

/* ─── Sync-execute cancellation (detached canceller) ──────────────────*/

/*
 * Create a detached canceller for `stmt`. Obtain it BEFORE
 * `kernel_statement_execute`, which blocks the calling thread for the
 * whole query — the statement cannot be cancelled through its own handle
 * mid-execute (that would alias the mutable borrow).
 *
 * UNDEFINED BEHAVIOR: this call itself borrows `stmt` mutably. Calling it
 * while a `kernel_statement_execute` on the same `stmt` is in flight on
 * another thread aliases that execute's own mutable borrow — undefined
 * behavior (memory corruption), not a returned error. Create the canceller on
 * the same thread that owns `stmt`, before dispatching execute. The natural
 * "spawn the blocking execute, then lazily create a canceller when the host
 * decides to cancel" pattern is exactly this misuse — do not do it; create the
 * canceller first, hand it to the cancelling thread, then dispatch execute.
 * Only the RETURNED handle is concurrency-safe: it holds only cloned Arcs, so
 * once you have it, cancelling from another thread while execute runs is fine.
 *
 * The canceller holds its own session reference, so it must be freed
 * regardless of whether the statement or session is closed. On success `*out`
 * holds a canceller released with `kernel_statement_canceller_free`.
 */
KernelStatusCode kernel_statement_canceller_new(
    kernel_statement_t* stmt, kernel_statement_canceller_t** out);

/*
 * Cancel the originating statement, server-side. Statement-scoped: targets
 * the server statement id currently observed for this statement. Idempotent
 * and safe to call concurrently with `kernel_statement_execute`.
 *
 * On Success, `*dispatched` reports whether a cancel RPC was POSTed:
 * true if a server statement id had been observed and the RPC was sent for it,
 * false if no id has been observed yet — nothing has executed, or the query is
 * still in its initial round-trip before the server issued an id. Both cases
 * return Success; `*dispatched` is how a host tells a dispatched cancel from a
 * no-op. `*dispatched` is written on every non-NULL path (false before the RPC,
 * then the RPC outcome on Success), so it holds a defined value once this
 * returns; a NULL `dispatched` is ignored.
 *
 * `dispatched == true` means only that a cancel was POSTed for the currently
 * observed statement id — NOT that a running query was interrupted. The id slot
 * retains the last observed id after a query finishes, so a cancel fired
 * post-terminal (or, in the narrow re-execute handoff, against a superseded id)
 * still POSTs and still reports true; the server treats a cancel of an
 * already-finished statement as its own no-op.
 *
 * This call blocks on the cancel RPC, which on a retryable server error retries
 * with backoff and can run far longer than one round-trip — bounded by the SEA
 * retry budget (the overall_timeout / max_retries defaults in the kernel's retry
 * config), which can reach minutes during a partial server outage. There is no
 * cancel-of-cancel or timeout parameter, so a host wiring this into a Ctrl-C /
 * query-timeout handler should call it from an abandonable/joinable thread rather
 * than the app's main thread.
 */
KernelStatusCode kernel_statement_canceller_cancel(
    kernel_statement_canceller_t* canceller, bool* dispatched);

/*
 * Free a canceller handle. Does not touch the originating statement. The
 * canceller is single-owner: freeing it while another thread is inside
 * kernel_statement_canceller_cancel on this handle is UNDEFINED BEHAVIOR
 * (use-after-free), not merely wasteful. That call blocks on the cancel RPC,
 * which on a retryable server error retries with backoff and can stay in flight
 * far longer than one round-trip (see _cancel), so join or otherwise quiesce any
 * cancelling thread BEFORE freeing.
 */
KernelStatusCode kernel_statement_canceller_free(
    kernel_statement_canceller_t* canceller);

/* ─── Executed statement (sync) ───────────────────────────────────────*/

/*
 * Obtain a result-stream handle that BORROWS `exec`. The stream is valid
 * only as long as `exec` is: close the stream
 * (`kernel_result_stream_close`) before closing `exec`, and keep the
 * parent statement open until the stream is drained/closed (see
 * `kernel_statement_close`). At most one stream per executed handle; a
 * second call returns `KernelStatusCode_InvalidArgument`. Returns
 * `KernelStatusCode_InvalidStatementHandle` if the parent statement was
 * re-executed or closed.
 */
KernelStatusCode kernel_executed_statement_get_result_stream(kernel_executed_statement_t* exec,
                                                             kernel_result_stream_t** out);

/*
 * Rows modified by a DML statement, or -1 if not applicable / unknown.
 * A -1 with NO stored last error means "not applicable"; a -1 after a
 * stored `InvalidStatementHandle` means the parent statement was
 * re-executed or closed (call `kernel_get_last_error` to distinguish).
 */
int64_t kernel_executed_statement_num_modified_rows(const kernel_executed_statement_t* exec);

/* Whether the server marked the statement as a Volume PUT, GET or REMOVE. */
KernelStatusCode kernel_executed_statement_is_volume_operation(
    const kernel_executed_statement_t* exec, bool* out);

/*
 * Server statement (query) id of a successfully executed statement, as a
 * NUL-terminated C string — the success-path counterpart to the query id on
 * KernelError. Used by a host driver for EXECUTE_STATEMENT telemetry and
 * query-history correlation. The pointer is BORROWED from the executed handle,
 * valid until kernel_executed_statement_close; do NOT free it, and copy it out
 * to outlive the handle. Returns NULL on a null / invalidated handle (with a
 * stored last error); a live handle from a successful execute never returns NULL.
 */
const char* kernel_executed_statement_query_id(const kernel_executed_statement_t* exec);

KernelStatusCode kernel_executed_statement_close(kernel_executed_statement_t* exec);
/* Wait for the server-side close and free exec, even on failure. If the parent
 * invalidated an undrained handle, returns InvalidStatementHandle instead of
 * claiming that its detached cleanup has completed. If an automatic close
 * fails after the handle is dropped without waiting, it is logged but not
 * retried. */
KernelStatusCode kernel_executed_statement_close_wait(kernel_executed_statement_t* exec);

/* ─── Executed statement (caller-driven async) ─────────────────── */

/* Perform at most one status request. Pending, Running, Succeeded, and Closed
 * return Success. Failed returns SqlError; Cancelled returns Cancelled. On
 * either non-success terminal outcome, *out is still set and the calling
 * thread can retrieve the error information with kernel_get_last_error. */
KernelStatusCode kernel_executed_async_statement_status(
    kernel_executed_async_statement_t* exec, KernelStatementStatusKind* out);

/* Materialise a successful terminal result as the existing owned result-stream
 * handle. This is NON-BLOCKING: the caller must first poll
 * kernel_executed_async_statement_status until it reports Succeeded (or Closed)
 * before calling this. Invoking it before the statement reaches a terminal
 * state returns KernelStatusCode_InvalidArgument rather than blocking (v0
 * collapses invalid-state into that code). This is single-consumption:
 * a second successful take is rejected. Close the stream with
 * kernel_result_stream_close. For a statement the server marks as a Volume
 * PUT, GET or REMOVE, it runs the file transfer before returning. */
KernelStatusCode kernel_executed_async_statement_get_result_stream(
    kernel_executed_async_statement_t* exec, kernel_result_stream_t** out);

/* Whether the last status poll reported success for a statement the server
 * marks as a Volume PUT, GET or REMOVE. False before that poll and once the
 * result stream is taken. Returns KernelStatusCode_InvalidStatementHandle
 * after the parent statement is re-executed or closed. */
KernelStatusCode kernel_executed_async_statement_is_volume_operation(
    const kernel_executed_async_statement_t* exec, bool* out);

/* Most recently observed DML count, or -1 when unavailable. */
int64_t kernel_executed_async_statement_num_modified_rows(
    const kernel_executed_async_statement_t* exec);

/* Borrowed NUL-terminated server statement id, valid until async close. */
const char* kernel_executed_async_statement_query_id(
    const kernel_executed_async_statement_t* exec);

/* Create an execution-scoped canceller. The returned handle owns no borrow of
 * exec and may cancel concurrently with status or result work. Join any
 * in-flight cancel before freeing this handle. */
KernelStatusCode kernel_executed_async_statement_canceller_new(
    const kernel_executed_async_statement_t* exec,
    kernel_executed_async_statement_canceller_t** out);
KernelStatusCode kernel_executed_async_statement_canceller_cancel(
    kernel_executed_async_statement_canceller_t* canceller);
KernelStatusCode kernel_executed_async_statement_canceller_free(
    kernel_executed_async_statement_canceller_t* canceller);

/* Close the server operation and consume the async handle. The handle is
 * consumed even when close returns an error. */
KernelStatusCode kernel_executed_async_statement_close(
    kernel_executed_async_statement_t* exec);

/* ─── Result stream ───────────────────────────────────────────────────
 *
 * The schema is exported once; each `next_batch` call exports one Arrow
 * array. End-of-stream is signalled by a RELEASED array (its `release`
 * callback is NULL) returned with `KernelStatusCode_Success`.
 */
KernelStatusCode kernel_result_stream_get_schema(kernel_result_stream_t* stream,
                                                 struct ArrowSchema* out);
KernelStatusCode kernel_result_stream_next_batch(kernel_result_stream_t* stream,
                                                 struct ArrowArray* out_array,
                                                 struct ArrowSchema* out_schema);
/* Fetch one batch without waiting. Success with ready=false means provider
 * work is still pending and leaves the Arrow outputs untouched. Success with
 * ready=true transfers a batch, or an empty array at end-of-stream. */
KernelStatusCode kernel_result_stream_try_next_batch(
    kernel_result_stream_t* stream, bool* ready, struct ArrowArray* out_array,
    struct ArrowSchema* out_schema);
KernelStatusCode kernel_result_stream_close(kernel_result_stream_t* stream);

/* ─── Result-stream cancellation (detached canceller) ─────────────────
 *
 * Interrupt an in-flight `kernel_result_stream_next_batch` (odbc#355-B). A
 * host that fetches on a background thread and wants a bounded teardown
 * (SQLCancel / SQLCloseCursor / statement or connection close) fires this to
 * make a parked `next_batch` return promptly instead of waiting for the
 * batch's own (possibly slow, CloudFetch-link) request to finish.
 *
 * `kernel_result_stream_canceller_new` clones the stream's cancellation token
 * into a detached handle. Unlike the statement canceller, this borrows none of
 * the stream's mutable state and issues no server RPC, so it may be obtained
 * WHILE a `next_batch` is already in flight on another thread, and
 * `kernel_result_stream_canceller_cancel` may be called concurrently with a
 * `next_batch`/`kernel_result_stream_close` on the owning thread. `_cancel` is
 * non-blocking and idempotent; it returns Success once the signal is delivered
 * (it is the interrupted `next_batch` that returns
 * `KernelStatusCode_Cancelled`). After a cancel the stream is permanently
 * aborted: every later `next_batch` returns `Cancelled`, so the host must not
 * expect to resume it — close it.
 *
 * The canceller shares the token's lifetime independently of the stream, so
 * its free order is unconstrained: firing it after `kernel_result_stream_close`
 * is a harmless no-op. Free it with `kernel_result_stream_canceller_free`
 * (drives no RPC — drops the box). Do not free it while another thread is
 * inside `_cancel` on the same handle.
 */
KernelStatusCode kernel_result_stream_canceller_new(kernel_result_stream_t* stream,
                                                    kernel_result_stream_canceller_t** out);
KernelStatusCode kernel_result_stream_canceller_cancel(
    kernel_result_stream_canceller_t* canceller);
KernelStatusCode kernel_result_stream_canceller_free(
    kernel_result_stream_canceller_t* canceller);

/* Whether the server marked this result as a Volume PUT, GET or REMOVE. */
KernelStatusCode kernel_result_stream_is_volume_operation(const kernel_result_stream_t* stream,
                                                          bool* out);

/* ─── Metadata ────────────────────────────────────────────────────────
 *
 * Each returns a self-contained result stream (released via
 * `kernel_result_stream_close`) carrying the server-shaped
 * (JDBC-canonical) columns. Pattern args accept SQL LIKE wildcards;
 * identifier args are exact.
 *
 * NULL string args mean "unfiltered" for the list_* calls (catalogs /
 * schemas / tables / columns). The key/constraint calls differ:
 * `kernel_metadata_primary_keys` requires a non-NULL catalog, schema, AND
 * table (Databricks SHOW KEYS must target a fully-qualified table), while
 * `kernel_metadata_foreign_keys` keys off the foreign (referencing) table
 * — a NULL foreign_table returns an empty result (0 rows, no wire call),
 * not an error. Passing NULL for a required identifier returns
 * `KernelStatusCode_InvalidArgument` with an explanatory last error (see
 * each function's comment).
 */
KernelStatusCode kernel_metadata_list_catalogs(kernel_session_t* session,
                                               kernel_result_stream_t** out);
KernelStatusCode kernel_metadata_list_schemas(kernel_session_t* session, const char* catalog,
                                              const char* schema_pattern,
                                              kernel_result_stream_t** out);
KernelStatusCode kernel_metadata_list_tables(kernel_session_t* session, const char* catalog,
                                             const char* schema_pattern, const char* table_pattern,
                                             const char* table_types_csv,
                                             kernel_result_stream_t** out);
KernelStatusCode kernel_metadata_list_columns(kernel_session_t* session, const char* catalog,
                                              const char* schema_pattern, const char* table_pattern,
                                              const char* column_pattern,
                                              kernel_result_stream_t** out);
/* `catalog`, `schema`, and `table` are all REQUIRED (non-NULL): the
 * underlying SHOW KEYS targets a fully-qualified table. NULL for any of
 * them returns `KernelStatusCode_InvalidArgument`. */
KernelStatusCode kernel_metadata_primary_keys(kernel_session_t* session, const char* catalog,
                                              const char* schema, const char* table,
                                              kernel_result_stream_t** out);
/* Keys off the foreign (referencing) table. A NULL foreign_table means
 * "nothing to look up" and returns an empty result (0 rows, no wire
 * call) — this is the ODBC "primary-keys only" SQLForeignKeys form. When
 * a foreign_table IS given, foreign_catalog and foreign_schema are then
 * required (they scope SHOW FOREIGN KEYS) and a NULL there returns
 * `KernelStatusCode_InvalidArgument`. The parent_* (referenced) triple
 * is optional and filters the referenced side. */
KernelStatusCode kernel_metadata_foreign_keys(kernel_session_t* session, const char* parent_catalog,
                                              const char* parent_schema, const char* parent_table,
                                              const char* foreign_catalog,
                                              const char* foreign_schema, const char* foreign_table,
                                              kernel_result_stream_t** out);
/* List the supported table types (`TABLE`, `VIEW`, `SYSTEM TABLE`, …).
 * No filters and no wire call — the set is derived from the session's
 * transport. Backs ODBC `SQLTables(table_type = SQL_ALL_TABLE_TYPES)`.
 * The stream carries a single `TABLE_TYPE` column (JDBC getTableTypes). */
KernelStatusCode kernel_metadata_list_table_types(kernel_session_t* session,
                                                  kernel_result_stream_t** out);
/* List stored procedures. `catalog` is an exact identifier (NULL →
 * cross-catalog via system.information_schema); `schema_pattern` and
 * `procedure_pattern` are SQL LIKE patterns (NULL → unfiltered). Backs
 * ODBC `SQLProcedures` / JDBC `getProcedures`; the stream carries the
 * JDBC getProcedures columns. */
KernelStatusCode kernel_metadata_procedures(kernel_session_t* session, const char* catalog,
                                            const char* schema_pattern,
                                            const char* procedure_pattern,
                                            kernel_result_stream_t** out);
/* List functions. Same argument semantics as
 * `kernel_metadata_procedures`. Backs JDBC `getFunctions`; the stream
 * carries the JDBC getFunctions columns. */
KernelStatusCode kernel_metadata_functions(kernel_session_t* session, const char* catalog,
                                           const char* schema_pattern,
                                           const char* function_pattern,
                                           kernel_result_stream_t** out);
/* List stored-procedure parameter / return columns (procedures only —
 * function arguments are excluded). `catalog` is an exact identifier
 * (NULL → cross-catalog); `schema_pattern` / `procedure_pattern` /
 * `column_pattern` are SQL LIKE patterns (NULL → unfiltered). Backs ODBC
 * `SQLProcedureColumns` / JDBC `getProcedureColumns`; the stream carries
 * the JDBC getProcedureColumns columns. */
KernelStatusCode kernel_metadata_procedure_columns(kernel_session_t* session, const char* catalog,
                                                   const char* schema_pattern,
                                                   const char* procedure_pattern,
                                                   const char* column_pattern,
                                                   kernel_result_stream_t** out);

#ifdef __cplusplus
}  /* extern "C" */
#endif

#endif /* DATABRICKS_KERNEL_H */
