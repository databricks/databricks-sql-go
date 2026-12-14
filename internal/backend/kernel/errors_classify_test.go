package kernel

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	dbsqlerrint "github.com/databricks/databricks-sql-go/v2/internal/errors"
	"github.com/stretchr/testify/assert"
)

// These guard the safety contract (which errors may trigger database/sql's
// transparent statement replay, and which permanent failures must not be retried).
// They live in an untagged file so they run under CGO_ENABLED=0 — a future edit
// reintroducing the duplicate-write bug or the auth-retry storm fails CI here,
// rather than shipping green because the tagged tests never ran.

// isBadConnection is the TRANSIENT-failure set (retrying a fresh connect could
// succeed) — used to produce driver.ErrBadConn on the session-lifecycle path.
// Unauthenticated is excluded: a wrong/expired PAT is permanent, not retryable.
func TestIsBadConnection(t *testing.T) {
	transient := []int{statusUnavailable, statusNetworkError}
	for _, code := range transient {
		if !isBadConnection(code) {
			t.Errorf("code %d should be a (transient) bad connection", code)
		}
	}
	// Unauthenticated is session-fatal but NOT retryable, so it is not bad-conn.
	notBad := []int{statusUnauthenticated, statusInvalidArgument, statusSqlError, statusTimeout}
	for _, code := range notBad {
		if isBadConnection(code) {
			t.Errorf("code %d should not be a bad connection", code)
		}
	}
}

// isSessionFatal is the broader "session is dead, evict the conn" set — it adds
// Unauthenticated (an expired token kills the session) on top of the transient set.
func TestIsSessionFatal(t *testing.T) {
	fatal := []int{statusUnauthenticated, statusUnavailable, statusNetworkError}
	for _, code := range fatal {
		if !isSessionFatal(&KernelError{Code: code}) {
			t.Errorf("code %d should be session-fatal", code)
		}
	}
	notFatal := []int{statusInvalidArgument, statusSqlError, statusTimeout, statusNotFound}
	for _, code := range notFatal {
		if isSessionFatal(&KernelError{Code: code}) {
			t.Errorf("code %d should not be session-fatal", code)
		}
	}
	for _, ke := range []*KernelError{
		{Code: statusUnauthenticated, ErrorCode: "VOLUME_STORAGE_HTTP_ERROR"},
		{Code: statusNetworkError, ErrorCode: "VOLUME_STORAGE_NETWORK_ERROR"},
	} {
		if isSessionFatal(ke) {
			t.Errorf("Volume storage error %s should not be session-fatal", ke.ErrorCode)
		}
	}
}

func expiredSessionError() *KernelError {
	return &KernelError{
		Code:       statusNotFound,
		Message:    "HTTP 404: Session does not exist: test-session; error_code=NOT_FOUND",
		HTTPStatus: 404,
	}
}

func invalidSessionHandleError() *KernelError {
	return &KernelError{
		Code:       statusInvalidArgument,
		Message:    "HTTP 400: Invalid SessionHandle: test-session; error_code=BAD_REQUEST",
		HTTPStatus: 400,
	}
}

func TestIsSessionFatalInvalidSessionHandle(t *testing.T) {
	cases := []struct {
		name string
		err  *KernelError
		want bool
	}{
		{"invalid session handle", invalidSessionHandleError(), true},
		{"case insensitive", &KernelError{Code: statusInvalidArgument, Message: "HTTP 400: invalid sessionhandle: test-session"}, true},
		{"invalid argument", &KernelError{Code: statusInvalidArgument, Message: "invalid parameter value"}, false},
		{"no detail", &KernelError{Code: statusInvalidArgument}, false},
		{"SQL error echoes message", &KernelError{Code: statusSqlError, Message: "Invalid SessionHandle"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSessionFatal(tc.err); got != tc.want {
				t.Errorf("isSessionFatal(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// A custom credentials provider failure is local (nothing was sent), so the
// session survives; a server-side 401 still evicts.
func TestIsSessionFatalCustomProviderFailure(t *testing.T) {
	cases := []struct {
		name string
		err  *KernelError
		want bool
	}{
		{"provider failed", &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider failed: ddf-broken"}, false},
		{"provider returned invalid value", &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider returned an invalid value for header \"Authorization\""}, false},
		{"server 401", &KernelError{Code: statusUnauthenticated, Message: "HTTP 401: Credential was not sent", HTTPStatus: 401}, true},
		{"server echoes provider text", &KernelError{Code: statusUnauthenticated, Message: "HTTP 401: custom credentials provider token expired", HTTPStatus: 401}, true},
		{"provider text on another code", &KernelError{Code: statusNetworkError, Message: "Custom credentials provider failed"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSessionFatal(tc.err); got != tc.want {
				t.Errorf("isSessionFatal(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestWrapProviderFailure(t *testing.T) {
	tests := []struct {
		name, stored, message string
		code                  int
		httpStatus            uint16
		want                  bool
	}{
		{"exact", "token expired", "Custom credentials provider failed: token expired", statusUnauthenticated, 0, true},
		{"substring", "token", "Custom credentials provider failed: token expired", statusUnauthenticated, 0, false},
		{"empty", "", "Custom credentials provider failed: ", statusUnauthenticated, 0, false},
		{"extra context", "token", "Custom credentials provider failed: token (extra context)", statusUnauthenticated, 0, false},
		{"wrong prefix", "token", "other: Custom credentials provider failed: token", statusUnauthenticated, 0, false},
		{"HTTP response", "token", "Custom credentials provider failed: token", statusUnauthenticated, 401, false},
		{"wrong code", "token", "Custom credentials provider failed: token", statusNetworkError, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			original := errors.New(tc.stored)
			ke := &KernelError{Code: tc.code, Message: tc.message, HTTPStatus: tc.httpStatus}
			got := wrapProviderFailure(ke, original)
			if errors.Is(got, original) != tc.want {
				t.Fatalf("errors.Is(%v, original) = %v, want %v", got, !tc.want, tc.want)
			}
			if !errors.Is(got, ke) {
				t.Fatalf("lost kernel error: %v", got)
			}
			var gotKernel *KernelError
			if !errors.As(got, &gotKernel) || gotKernel != ke {
				t.Fatalf("errors.As lost kernel error: %v", got)
			}
			if tc.want && strings.Count(got.Error(), tc.stored) != 1 {
				t.Errorf("provider message should appear once: %v", got)
			}
		})
	}
}

type testProviderError struct{}

func (*testProviderError) Error() string { return "typed provider failure" }

func TestWrapProviderFailurePreservesProviderAs(t *testing.T) {
	provider := &testProviderError{}
	ke := &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider failed: " + provider.Error()}
	got := wrapProviderFailure(ke, provider)
	var typed *testProviderError
	if !errors.As(got, &typed) || typed != provider {
		t.Fatalf("lost typed provider error: %v", got)
	}
	if !errors.Is(got, provider) {
		t.Fatalf("lost provider identity: %v", got)
	}
}

func TestWrapProviderFailureDoesNotExposeProviderBadConn(t *testing.T) {
	for _, provider := range []error{driver.ErrBadConn, fmt.Errorf("provider: %w", driver.ErrBadConn)} {
		ke := &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider failed: " + provider.Error()}
		got := wrapProviderFailure(ke, provider)
		if errors.Is(got, driver.ErrBadConn) {
			t.Fatalf("provider error must not trigger statement replay: %v", got)
		}
		if !errors.Is(got, ke) {
			t.Fatalf("lost kernel error: %v", got)
		}
		if provider != driver.ErrBadConn && !errors.Is(got, provider) {
			t.Fatalf("lost provider identity: %v", got)
		}
	}
}

func TestProviderFailureLogKeepsConcurrentFailures(t *testing.T) {
	first := errors.New("token A expired")
	second := errors.New("token B expired")
	kernelErr := func(provider error) *KernelError {
		return &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider failed: " + provider.Error()}
	}

	var log providerFailureLog
	log.record(first)
	log.record(second)

	// The later failure must not hide the earlier one.
	gotSecond := log.wrap(kernelErr(second))
	if !errors.Is(gotSecond, second) {
		t.Fatalf("second kernel error lost its provider failure: %v", gotSecond)
	}
	gotFirst := log.wrap(kernelErr(first))
	if !errors.Is(gotFirst, first) {
		t.Fatalf("first kernel error lost its provider failure: %v", gotFirst)
	}

	// Each recorded failure explains only one kernel error, so a later error with
	// the same text is not wrapped with a stale failure.
	stale := kernelErr(first)
	if got := log.wrap(stale); errors.Is(got, first) {
		t.Fatalf("consumed provider failure was attached again: %v", got)
	}
}

func TestProviderFailureLogPrefersNewestMatchingFailure(t *testing.T) {
	first := errors.New("token expired")
	second := errors.New("token expired")
	var log providerFailureLog
	log.record(first)
	log.record(second)

	ke := &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider failed: token expired"}
	got := log.wrap(ke)
	if !errors.Is(got, second) || errors.Is(got, first) {
		t.Fatalf("expected newest matching provider failure, got %v", got)
	}
}

func TestProviderFailureLogIsBounded(t *testing.T) {
	var log providerFailureLog
	oldest := errors.New("failure 0")
	log.record(oldest)
	for i := 1; i <= maxRecordedProviderFailures; i++ {
		log.record(fmt.Errorf("failure %d", i))
	}
	if n := len(log.failures); n != maxRecordedProviderFailures {
		t.Fatalf("log holds %d failures, want %d", n, maxRecordedProviderFailures)
	}
	ke := &KernelError{Code: statusUnauthenticated, Message: "Custom credentials provider failed: " + oldest.Error()}
	if got := log.wrap(ke); errors.Is(got, oldest) {
		t.Fatalf("evicted failure should not be attached: %v", got)
	}
}

func TestIsSessionFatalNotFound(t *testing.T) {
	cases := []struct {
		name string
		err  *KernelError
		want bool
	}{
		{"expired session", expiredSessionError(), true},
		{"case insensitive", &KernelError{Code: statusNotFound, Message: "HTTP 404: session does not exist: test-session"}, true},
		{"missing statement", &KernelError{Code: statusNotFound, Message: "HTTP 404: Statement does not exist: test-statement; error_code=NOT_FOUND"}, false},
		{"missing table", &KernelError{Code: statusNotFound, Message: "[TABLE_OR_VIEW_NOT_FOUND] The table or view cannot be found.", SQLState: "42P01"}, false},
		{"missing volume path", &KernelError{Code: statusNotFound, Message: "volume path does not exist"}, false},
		{"no detail", &KernelError{Code: statusNotFound}, false},
		{"SQL error echoes message", &KernelError{Code: statusSqlError, Message: "Session does not exist"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSessionFatal(tc.err); got != tc.want {
				t.Errorf("isSessionFatal(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestExpiredSessionDoesNotTriggerReplay(t *testing.T) {
	for _, ke := range []*KernelError{expiredSessionError(), invalidSessionHandleError()} {
		t.Run(fmt.Sprintf("status=%d", ke.HTTPStatus), func(t *testing.T) {
			for name, err := range map[string]error{
				"statement":  toStatementError(ke),
				"connection": toConnError(ke),
			} {
				t.Run(name, func(t *testing.T) {
					if err != ke {
						t.Errorf("got %v, want the original kernel error", err)
					}
					if errors.Is(err, driver.ErrBadConn) {
						t.Error("an expired-session error must not trigger automatic replay")
					}
				})
			}
		})
	}
}

// isUserFault picks the log level for a kernel-call failure: user/query faults
// (bad SQL, bad argument) log at Debug so they don't inflate the WARN rate;
// infra codes stay at Warn.
func TestIsUserFault(t *testing.T) {
	faults := []int{statusSqlError, statusInvalidArgument}
	for _, code := range faults {
		if !isUserFault(code) {
			t.Errorf("code %d should be a user fault (log at Debug)", code)
		}
	}
	infra := []int{statusUnavailable, statusNetworkError, statusTimeout, statusUnauthenticated}
	for _, code := range infra {
		if isUserFault(code) {
			t.Errorf("code %d is infra-side and should NOT be a user fault (stays Warn)", code)
		}
	}
}

// toConnError (session-lifecycle path) wraps a session-unusable KernelError as
// driver.ErrBadConn so database/sql evicts the conn, and leaves other errors and
// their sqlstate intact.
func TestToConnError(t *testing.T) {
	if toConnError(nil) != nil {
		t.Fatal("nil should map to nil")
	}

	badConn := &KernelError{Code: statusUnavailable, Message: "gone"}
	if !errors.Is(toConnError(badConn), driver.ErrBadConn) {
		t.Errorf("unavailable kernel error on the session path should identify as driver.ErrBadConn")
	}

	sqlErr := &KernelError{Code: statusSqlError, Message: "boom", SQLState: "42703"}
	ke, ok := toConnError(sqlErr).(*KernelError)
	if !ok {
		t.Fatalf("sql error should remain a *KernelError, got %T", toConnError(sqlErr))
	}
	if ke.SQLState != "42703" {
		t.Errorf("sqlstate lost: got %q", ke.SQLState)
	}
}

// codex:R8: with a host HTTP callback, a NetworkError the kernel marks not
// retryable (callback TLS failure, invalid callback response) is permanent and
// must not become driver.ErrBadConn at session open; transient failures, and
// every failure without a callback, keep toConnError's classification.
func TestToSessionOpenError(t *testing.T) {
	permanent := &KernelError{Code: statusNetworkError, Message: "HTTP request failed after 1 attempts: TLS", Retryable: false}
	transient := &KernelError{Code: statusNetworkError, Message: "HTTP request failed after 4 attempts: refused", Retryable: true}
	unavailable := &KernelError{Code: statusUnavailable, Message: "gone"}

	got := toSessionOpenError(permanent, true, false)
	assert.False(t, errors.Is(got, driver.ErrBadConn), "a permanent callback failure is not a bad connection")
	assert.Same(t, permanent, got)

	assert.True(t, errors.Is(toSessionOpenError(transient, true, false), driver.ErrBadConn), "a transient callback failure still reconnects")
	assert.True(t, errors.Is(toSessionOpenError(unavailable, true, false), driver.ErrBadConn))
	assert.True(t, errors.Is(toSessionOpenError(permanent, false, false), driver.ErrBadConn), "no callback: unchanged")
	assert.Nil(t, toSessionOpenError(nil, true, false))
	plain := errors.New("plain")
	assert.Same(t, plain, toSessionOpenError(plain, true, false))

	// With a proxy resolver only a refused destination is permanent: the answer
	// is cached, so another dial gets the same refusal. Every other failure the
	// kernel marks not retryable keeps the bad-connection wrap.
	refused := &KernelError{Code: statusNetworkError, Message: "HTTP request failed: the proxy resolver refused https://idp.example.test/: no route", Retryable: false}
	assert.Same(t, refused, toSessionOpenError(refused, false, true))
	assert.True(t, errors.Is(toSessionOpenError(refused, false, false), driver.ErrBadConn), "no resolver: unchanged")
	assert.True(t, errors.Is(toSessionOpenError(permanent, false, true), driver.ErrBadConn), "another non-retryable failure still reconnects")
	assert.True(t, errors.Is(toSessionOpenError(transient, false, true), driver.ErrBadConn))
}

// toStatementError (execute/read path) must NEVER return driver.ErrBadConn — even
// for a network/unavailable status — so database/sql cannot transparently re-run a
// statement that may have already executed server-side (silent duplicate write).
func TestToStatementErrorNeverBadConn(t *testing.T) {
	if toStatementError(nil) != nil {
		t.Fatal("nil should map to nil")
	}

	for _, code := range []int{statusUnavailable, statusNetworkError, statusUnauthenticated} {
		err := toStatementError(&KernelError{Code: code, Message: "post-execute failure"})
		if errors.Is(err, driver.ErrBadConn) {
			t.Errorf("statement-path error (code=%d) must NOT identify as driver.ErrBadConn "+
				"(would let database/sql re-run a possibly-committed statement)", code)
		}
	}

	// sqlstate still preserved.
	sqlErr := &KernelError{Code: statusSqlError, Message: "boom", SQLState: "42703"}
	ke, ok := toStatementError(sqlErr).(*KernelError)
	if !ok {
		t.Fatalf("sql error should remain a *KernelError, got %T", toStatementError(sqlErr))
	}
	if ke.SQLState != "42703" {
		t.Errorf("sqlstate lost: got %q", ke.SQLState)
	}
}

// KernelError.Error() includes sqlstate and the server queryId when present.
func TestKernelErrorString(t *testing.T) {
	withState := (&KernelError{Code: statusSqlError, Message: "boom", SQLState: "42703", QueryID: "q-1"}).Error()
	for _, want := range []string{"boom", "sqlstate=42703", "code=13", "queryId=q-1"} {
		if !contains(withState, want) {
			t.Errorf("Error() = %q, missing %q", withState, want)
		}
	}
	noState := (&KernelError{Code: statusUnavailable, Message: "gone"}).Error()
	if contains(noState, "sqlstate=") || contains(noState, "queryId=") {
		t.Errorf("Error() = %q, should omit empty sqlstate/queryId", noState)
	}
}

// statementIDFromError feeds the execute-error telemetry gate: it must pull the
// query id off a KernelError (even when wrapped) and return "" otherwise.
func TestStatementIDFromError(t *testing.T) {
	if got := statementIDFromError(&KernelError{QueryID: "q-1"}); got != "q-1" {
		t.Errorf("KernelError: got %q, want q-1", got)
	}
	wrapped := fmt.Errorf("kernel: execute: %w", &KernelError{QueryID: "q-2"})
	if got := statementIDFromError(wrapped); got != "q-2" {
		t.Errorf("wrapped KernelError: got %q, want q-2", got)
	}
	if got := statementIDFromError(errors.New("plain")); got != "" {
		t.Errorf("non-KernelError: got %q, want \"\"", got)
	}
	if got := statementIDFromError(nil); got != "" {
		t.Errorf("nil: got %q, want \"\"", got)
	}
}

// Category maps the kernel code to a telemetry category (read via
// CategoryFromError), so a kernel failure reports its authoritative code instead of
// a message-inferred guess. An unmapped code returns "" to keep the message fallback.
func TestKernelErrorCategory(t *testing.T) {
	cases := []struct {
		code int
		want dbsqlerrint.ErrorCategory
	}{
		{statusInvalidArgument, dbsqlerrint.CategoryInvalidRequest},
		{statusUnauthenticated, dbsqlerrint.CategoryAuthError},
		{statusPermissionDenied, dbsqlerrint.CategoryPermissionError},
		{statusNotFound, dbsqlerrint.CategoryNotFound},
		{statusResourceExhausted, dbsqlerrint.CategoryRateLimitExceeded},
		{statusUnavailable, dbsqlerrint.CategoryConnectionError},
		{statusTimeout, dbsqlerrint.CategoryTimeout},
		{statusCancelled, dbsqlerrint.CategoryCancelled},
		{statusDataLoss, dbsqlerrint.CategoryResultSet},
		{statusInternal, dbsqlerrint.CategoryGeneric},
		{statusInvalidStmtHandle, dbsqlerrint.CategoryStatementClosed},
		{statusNetworkError, dbsqlerrint.CategoryConnectionError},
		{statusSqlError, dbsqlerrint.CategoryExecuteStatement},
		{9999, ""}, // outside the enum → "" so classifyError falls back to the message
	}
	for _, c := range cases {
		if got := (&KernelError{Code: c.code}).Category(); got != c.want {
			t.Errorf("code %d: Category() = %q, want %q", c.code, got, c.want)
		}
	}
}

// allKernelStatusCodes is the full C enum (KernelStatusCode 1..13). It is the
// tripwire for the "every code is mapped" invariant: adding a status constant here
// makes TestKernelErrorCategoryExhaustive fail until codeToCategory maps it, so a
// new code can't silently fall through to the message classifier.
var allKernelStatusCodes = []int{
	statusInvalidArgument, statusUnauthenticated, statusPermissionDenied,
	statusNotFound, statusResourceExhausted, statusUnavailable, statusTimeout,
	statusCancelled, statusDataLoss, statusInternal, statusInvalidStmtHandle,
	statusNetworkError, statusSqlError,
}

// Every kernel status code resolves to a non-empty category, and the map holds
// exactly those codes — so a code added without a mapping (or a stray extra entry)
// fails here rather than silently regressing to message matching.
func TestKernelErrorCategoryExhaustive(t *testing.T) {
	for _, code := range allKernelStatusCodes {
		if (&KernelError{Code: code}).Category() == "" {
			t.Errorf("code %d has no category — add it to codeToCategory", code)
		}
	}
	if len(codeToCategory) != len(allKernelStatusCodes) {
		t.Errorf("codeToCategory has %d entries, want %d (map and status-code list drifted)",
			len(codeToCategory), len(allKernelStatusCodes))
	}
}

// The category must survive the fmt.Errorf("%w") wrapping the execute/read paths
// apply, since CategoryFromError walks the chain to reach the *KernelError. This is
// the property the telemetry classifier depends on end to end.
func TestKernelErrorCategoryThroughWrap(t *testing.T) {
	wrapped := fmt.Errorf("kernel: execute: %w", &KernelError{Code: statusSqlError, Message: "boom"})
	if got := dbsqlerrint.CategoryFromError(wrapped); got != dbsqlerrint.CategoryExecuteStatement {
		t.Errorf("wrapped kernel error: CategoryFromError = %q, want %q", got, dbsqlerrint.CategoryExecuteStatement)
	}
}

// portRejection is the WithPort error contract for a kernel rejection. A non-default port wraps
// both ErrInvalidKernelConfig and ErrNotSupportedByKernel, the default port only
// ErrInvalidKernelConfig, and port 0 or another code passes through untouched. The kernel's own
// message is kept as is and nothing is added to it, so no host text is introduced here.
func TestPortRejection(t *testing.T) {
	const kernelMsg = "kernel: host is not valid for the port"
	invalid := &KernelError{Code: statusInvalidArgument, Message: kernelMsg}

	t.Run("non-default port wraps both sentinels", func(t *testing.T) {
		for _, port := range []int{1, 8443, 65535, 70000} {
			err := portRejection(port, invalid)
			if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) || !errors.Is(err, dbsqlerr.ErrNotSupportedByKernel) {
				t.Errorf("port %d: err = %v, want both sentinels", port, err)
			}
			var ke *KernelError
			if !errors.As(err, &ke) || ke.Message != kernelMsg {
				t.Errorf("port %d: kernel error not preserved: %v", port, err)
			}
		}
	})

	t.Run("default port wraps only ErrInvalidKernelConfig", func(t *testing.T) {
		err := portRejection(kernelDefaultPort, invalid)
		if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
			t.Errorf("err = %v, want ErrInvalidKernelConfig", err)
		}
		if errors.Is(err, dbsqlerr.ErrNotSupportedByKernel) {
			t.Errorf("default-port rejection must not wrap ErrNotSupportedByKernel: %v", err)
		}
	})

	t.Run("unset port and other codes pass through unchanged", func(t *testing.T) {
		if err := portRejection(0, invalid); err != invalid {
			t.Errorf("port 0: err = %v, want the input unchanged", err)
		}
		unavailable := &KernelError{Code: statusUnavailable, Message: "gone"}
		if err := portRejection(8443, unavailable); err != unavailable {
			t.Errorf("non-InvalidArgument: err = %v, want the input unchanged", err)
		}
		if err := portRejection(8443, nil); err != nil {
			t.Errorf("nil: err = %v, want nil", err)
		}
	})
}

func contains(s, sub string) bool { return len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0) }

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
