package kernel

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	dbsqlerrint "github.com/databricks/databricks-sql-go/v2/internal/errors"
)

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag.
// It holds the kernel error type + the connection-classification logic that
// enforces two safety-critical guarantees — a statement-path error must never
// become driver.ErrBadConn, so database/sql cannot silently re-run a possibly-
// committed statement, and a permanent auth failure is not retried. Keeping
// it pure Go lets its tests run in the default CGO_ENABLED=0 build; a future edit
// that reintroduced the duplicate-write bug (or the auth-retry storm) would then
// fail CI instead of shipping green. The cgo file (cgo.go) populates KernelError
// from the C struct and asserts these status constants stay in lockstep with the
// C enum at compile time (see the compile-time assertion block in cgo.go).

// Status codes mirrored from the kernel C enum (KernelStatusCode in
// databricks_kernel.h) as plain Go ints, so this non-cgo file can classify errors
// without the C import. cgo.go asserts each equals its C.KernelStatusCode_* value
// at compile time, so drift from the header is a build error, not a latent bug.
const (
	statusInvalidArgument   = 1
	statusUnauthenticated   = 2
	statusPermissionDenied  = 3
	statusNotFound          = 4
	statusResourceExhausted = 5
	statusUnavailable       = 6
	statusTimeout           = 7
	statusCancelled         = 8
	statusDataLoss          = 9
	statusInternal          = 10
	statusInvalidStmtHandle = 11
	statusNetworkError      = 12
	statusSqlError          = 13
)

// KernelError is the Go-side structured error mapped from the kernel's KernelError
// struct. It carries the sqlstate so the backend's ExecutionError can attach it,
// matching the Thrift error surface.
type KernelError struct {
	Code       int
	Message    string
	SQLState   string
	VendorCode int32
	HTTPStatus uint16
	Retryable  bool
	QueryID    string
	// ErrorCode is the kernel's string code, such as VOLUME_PATH_NOT_ALLOWED.
	ErrorCode string
	cause     error
}

// Unwrap returns the *fs.PathError behind a local file error, so errors.Is
// matches fs.ErrNotExist and the other fs errors.
func (e *KernelError) Unwrap() error { return e.cause }

func (e *KernelError) Error() string {
	// Append the server query id when present — it is the one correlation handle
	// to server-side query history, and on the execute-error path (no exec handle)
	// the error itself is where kernelOp.StatementID() reads it from.
	q := ""
	if e.QueryID != "" {
		q = fmt.Sprintf(", queryId=%s", e.QueryID)
	}
	if e.SQLState != "" {
		return fmt.Sprintf("kernel: %s (sqlstate=%s, code=%d%s)", e.Message, e.SQLState, e.Code, q)
	}
	return fmt.Sprintf("kernel: %s (code=%d%s)", e.Message, e.Code, q)
}

// codeToCategory maps the kernel status code to a telemetry ErrorCategory. This is
// the Go analog of the Python driver's _CODE_TO_EXCEPTION and Node's
// mapKernelErrorToJsError: the kernel already hands us an authoritative code, so
// telemetry keys off it instead of re-guessing from the message text. Every kernel
// status code is mapped (Internal to the generic bucket, matching how Python/Node
// bucket it) so a *KernelError never depends on the message-substring fallback.
var codeToCategory = map[int]dbsqlerrint.ErrorCategory{
	statusInvalidArgument:   dbsqlerrint.CategoryInvalidRequest,
	statusUnauthenticated:   dbsqlerrint.CategoryAuthError,
	statusPermissionDenied:  dbsqlerrint.CategoryPermissionError,
	statusNotFound:          dbsqlerrint.CategoryNotFound,
	statusResourceExhausted: dbsqlerrint.CategoryRateLimitExceeded,
	statusUnavailable:       dbsqlerrint.CategoryConnectionError,
	statusTimeout:           dbsqlerrint.CategoryTimeout,
	// Cancelled is generic (caller cancel, dropped future, or server-side cancel)
	// and classifyError also runs for session-lifecycle ops, so use the neutral
	// cancelled category rather than the statement-specific one.
	statusCancelled: dbsqlerrint.CategoryCancelled,
	statusDataLoss:  dbsqlerrint.CategoryResultSet,
	statusInternal:  dbsqlerrint.CategoryGeneric,
	// A closed/invalid statement handle is a use-after-close on the result path.
	statusInvalidStmtHandle: dbsqlerrint.CategoryStatementClosed,
	statusNetworkError:      dbsqlerrint.CategoryConnectionError,
	statusSqlError:          dbsqlerrint.CategoryExecuteStatement,
}

// Category satisfies the telemetry categorizer interface (read via
// CategoryFromError), so a kernel failure reports its code-derived category rather
// than one inferred from the message. Every kernel code is mapped; a value outside
// the enum returns "" and only then does classifyError fall back to the message.
func (e *KernelError) Category() dbsqlerrint.ErrorCategory {
	return codeToCategory[e.Code]
}

// statementIDFromError returns the server query id carried on a KernelError, or ""
// for a nil / non-KernelError error or one with no id. The execute-error path uses
// it to set kernelOp.statementID (there is no exec handle to read it from), so the
// conn's StatementID()-gated failure telemetry fires as it does on the Thrift path.
func statementIDFromError(err error) string {
	var ke *KernelError
	if errors.As(err, &ke) {
		return ke.QueryID
	}
	return ""
}

// isBadConnection reports whether a status code is a *transient* connection
// failure — one where retrying on a fresh connection could succeed. On the
// session-lifecycle path this is wrapped as driver.ErrBadConn so database/sql
// retries connect. Unauthenticated is deliberately excluded: a wrong/expired PAT
// is permanent, so retrying it just burns connect attempts (and can worsen
// server-side auth rate-limiting) and fails identically — matching Thrift, which
// only treats an invalid session handle (a liveness signal), not a 401, as
// bad-conn. (Auth failure still marks the session dead for pool eviction — see
// isSessionFatal.)
func isBadConnection(code int) bool {
	switch code {
	case statusUnavailable, statusNetworkError:
		return true
	default:
		return false
	}
}

// isSessionFatal reports whether the connection must be evicted. Missing or
// invalid session handles are fatal; other missing resources or invalid
// arguments leave the session usable. A custom credentials provider failure is
// not fatal: it is raised locally before the request is sent, so the server
// session is intact and only that operation fails, as on Thrift.
func isSessionFatal(ke *KernelError) bool {
	// A Volume storage request goes to cloud storage, so its failure says nothing
	// about the session.
	if strings.HasPrefix(ke.ErrorCode, "VOLUME_STORAGE_") {
		return false
	}
	switch ke.Code {
	case statusUnauthenticated:
		return !isLocalProviderFailure(ke)
	case statusUnavailable, statusNetworkError:
		return true
	case statusNotFound:
		return strings.Contains(strings.ToLower(ke.Message), "session does not exist")
	case statusInvalidArgument:
		return strings.Contains(strings.ToLower(ke.Message), "invalid sessionhandle")
	default:
		return false
	}
}

// isLocalProviderFailure reports whether the kernel's custom provider bridge
// failed before receiving an HTTP response. The text match depends on the kernel's
// "Custom credentials provider failed: ...", "Custom credentials provider returned
// an invalid header name ...", and "Custom credentials provider returned an invalid
// value for header ..." messages (src/auth/external.rs). The exact failed-message
// format is also used by wrapProviderFailure. TestKernelCustomProviderFailureKeepsPooledSession
// guards the eviction coupling when the kernel pin changes.
func isLocalProviderFailure(ke *KernelError) bool {
	return ke.HTTPStatus == 0 && strings.Contains(strings.ToLower(ke.Message), "custom credentials provider")
}

type providerFailure struct{ kernel, provider error }

func (e *providerFailure) Error() string { return e.kernel.Error() }
func (e *providerFailure) Unwrap() []error {
	return []error{e.kernel, &providerCause{e.provider}}
}

// A provider must not trigger database/sql's automatic statement replay by
// returning or wrapping ErrBadConn. Preserve its other Is/As identities.
type providerCause struct{ err error }

func (e *providerCause) Error() string { return e.err.Error() }
func (e *providerCause) Is(target error) bool {
	return target != driver.ErrBadConn && errors.Is(e.err, target)
}
func (e *providerCause) As(target any) bool { return errors.As(e.err, target) }

// wrapProviderFailure restores the original error only for the exact callback
// failure message emitted by the kernel. The message is the only link between the
// two: the C callback carries a call-context ID but the kernel does not return it,
// so two failures with identical text can attach to each other's kernel errors.
func wrapProviderFailure(err, providerErr error) error {
	var ke *KernelError
	if providerErr == nil || !errors.As(err, &ke) || ke.Code != statusUnauthenticated || !isLocalProviderFailure(ke) {
		return err
	}
	const prefix = "Custom credentials provider failed: "
	message := providerErr.Error()
	if message == "" || ke.Message != prefix+message {
		return err
	}
	return &providerFailure{kernel: err, provider: providerErr}
}

// maxRecordedProviderFailures bounds providerFailureLog. Entries are removed when a
// kernel error claims them, so the cap only applies when failures go unreported.
const maxRecordedProviderFailures = 16

// providerFailureLog keeps authenticator failures until the kernel error that
// reports them is handled. Several calls can fail at once, so a single slot would
// let a later failure hide an earlier one.
type providerFailureLog struct {
	mu       sync.Mutex
	failures []error // oldest first
}

func (l *providerFailureLog) record(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures = append(l.failures, err)
	if len(l.failures) > maxRecordedProviderFailures {
		l.failures = l.failures[1:]
	}
}

// wrap attaches the newest recorded failure that err reports and removes it, so
// one failure explains only one kernel error.
func (l *providerFailureLog) wrap(err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := len(l.failures) - 1; i >= 0; i-- {
		wrapped := wrapProviderFailure(err, l.failures[i])
		if _, ok := wrapped.(*providerFailure); ok {
			l.failures = append(l.failures[:i], l.failures[i+1:]...)
			return wrapped
		}
	}
	return err
}

// isUserFault reports whether a status code is a user/query fault (a bad SQL
// statement or a bad argument) rather than an infrastructure problem. Used to
// pick the log level for a kernel-call failure: user faults are routine — a
// fat-fingered query should not raise the driver's WARN rate and page on-call —
// so they log at Debug, while infra codes (Unavailable / NetworkError / Timeout /
// Unauthenticated) stay at Warn. Mirrors the Thrift path, which keeps user SQL
// errors out of operational-noise logging.
func isUserFault(code int) bool {
	switch code {
	case statusSqlError, statusInvalidArgument:
		return true
	default:
		return false
	}
}

// toConnError classifies a kernel error on a SESSION-lifecycle path (open/close/
// config, where nothing has executed): a status that means the session is unusable
// is wrapped as a bad-connection error, which identifies as driver.ErrBadConn so
// database/sql evicts the conn from the pool. Safe here because no statement ran,
// so there is nothing for database/sql to unsafely re-run. Other kernel errors —
// and plain (non-KernelError) errors — are returned unchanged, carrying sqlstate.
func toConnError(err error) error {
	if err == nil {
		return nil
	}
	ke, ok := err.(*KernelError)
	if !ok {
		return err
	}
	if isBadConnection(ke.Code) {
		return dbsqlerrint.NewBadConnectionError(ke)
	}
	return ke
}

// proxyRefusalText is how the kernel's error for a destination the proxy
// resolver refused starts (databricks-sql-kernel src/client/proxy_resolver.rs,
// Display for Refused).
const proxyRefusalText = "the proxy resolver refused "

// toSessionOpenError classifies a kernel_session_open failure. Two kinds of
// NetworkError the kernel marks not retryable are failures another dial cannot
// fix, and are returned without the bad-connection wrap so database/sql does not
// dial again: with a host HTTP callback (hostHTTP, WithTransport), a TLS failure
// or a response the kernel cannot accept; with a proxy resolver, a destination
// the resolver refused (the answer is cached, so a new dial gets it again).
// Every other failure goes through toConnError, so database/sql can reconnect.
func toSessionOpenError(err error, hostHTTP, proxyResolver bool) error {
	if ke, ok := err.(*KernelError); ok && ke.Code == statusNetworkError && !ke.Retryable {
		if hostHTTP || (proxyResolver && strings.Contains(ke.Message, proxyRefusalText)) {
			return ke
		}
	}
	return toConnError(err)
}

// toStatementError classifies a kernel error on the STATEMENT path (execute and
// result read). It NEVER returns driver.ErrBadConn: once a statement has been
// sent, a network/unavailable failure surfaced afterward may have committed
// server-side, and driver.ErrBadConn would make database/sql transparently
// re-run the statement — a silent duplicate write for a non-idempotent
// INSERT/UPDATE/MERGE. This mirrors the kernel's own retry contract
// (ExecuteStatement is NonIdempotent, retried only on connect-phase failures) and
// the Thrift backend (ExecuteStatement is non-retryable), and honors Go's
// driver.ErrBadConn rule ("never return ErrBadConn if the server might have
// performed the operation"). The kernel has already exhausted its safe internal
// retries by the time we see the error. Returns the KernelError (or plain error)
// unchanged, carrying sqlstate.
func toStatementError(err error) error {
	if err == nil {
		return nil
	}
	if ke, ok := err.(*KernelError); ok {
		return ke
	}
	return err
}

// kernelDefaultPort is the https default. The kernel accepts it and changes nothing.
const kernelDefaultPort = 443

// portRejection applies the WithPort error contract to a kernel_session_config_set_port
// rejection. The kernel validates the port (range and host pair) and returns InvalidArgument
// for anything it rejects, so that is the kernel's verdict on the port. A non-default port
// wraps both ErrInvalidKernelConfig and ErrNotSupportedByKernel, so a caller can fall back to
// the default backend with errors.Is. The kernel accepts the default port without validation;
// were it rejected, only ErrInvalidKernelConfig is wrapped. Port 0 (unset), other codes and
// non-kernel errors pass through unchanged. Host setter errors are not passed here: they
// run before the port is set. The kernel's message is already redacted, so the wrapper
// adds no host text.
func portRejection(port int, err error) error {
	if err == nil || port == 0 {
		return err
	}
	var ke *KernelError
	if !errors.As(err, &ke) || ke.Code != statusInvalidArgument {
		return err
	}
	if port == kernelDefaultPort {
		return fmt.Errorf("%w: %w", err, dbsqlerr.ErrInvalidKernelConfig)
	}
	return fmt.Errorf("%w: %w: %w", err, dbsqlerr.ErrInvalidKernelConfig, dbsqlerr.ErrNotSupportedByKernel)
}
