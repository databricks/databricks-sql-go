//go:build cgo && databricks_kernel

package kernel

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These run the bridge behind the real kernel: OpenSession registers the
// caller's transport as the kernel's host HTTP callback, and the kernel sends
// CreateSession through it. The test server's certificate is trusted only by the
// transport (server.Client()), never by the kernel, so a request that bypassed
// the transport would fail TLS.

// newCallbackTestServer serves CreateSession / DeleteSession. sessionStatus
// overrides the CreateSession status when non-zero.
func newCallbackTestServer(t *testing.T, sessionStatus int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var creates atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := strings.TrimSuffix(r.URL.Path, "/")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/sessions"):
			creates.Add(1)
			if sessionStatus != 0 {
				w.WriteHeader(sessionStatus)
				_, _ = io.WriteString(w, `{"error_code":"PERMISSION_DENIED","message":"hermetic rejection"}`)
				return
			}
			_, _ = io.WriteString(w, `{"session_id":"callback-session"}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	t.Cleanup(server.Close)
	return server, &creates
}

func callbackTestBackend(server *httptest.Server, transport http.RoundTripper, requestTimeout time.Duration) *KernelBackend {
	disabled := false
	return New(Config{
		Host: server.URL, HTTPPath: "/sql/1.0/warehouses/callback", Auth: Auth{Mode: AuthPAT, Token: "callback-test-token"},
		Retry:          &RetryConfig{MinWait: time.Millisecond, MaxWait: time.Millisecond, MaxRetries: 3},
		RequestTimeout: requestTimeout, Telemetry: &TelemetryConfig{Enabled: &disabled},
		HTTPTransport: transport,
	})
}

// sessionTransport sends every request to the test server's own client
// transport and lets a test replace the CreateSession round trip.
type sessionTransport struct {
	base    http.RoundTripper
	calls   atomic.Int32
	session func(call int32, r *http.Request) (*http.Response, error)
}

func (s *sessionTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost && strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/sessions") {
		call := s.calls.Add(1)
		if s.session != nil {
			return s.session(call, r)
		}
	}
	return s.base.RoundTrip(r)
}

func waitForLiveBridges(t *testing.T, want int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for liveHTTPBridges.Load() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	require.Equal(t, want, liveHTTPBridges.Load(), "every cgo.Handle must be released by the kernel")
}

func TestKernelHTTPCallbackReleasesHandle(t *testing.T) {
	t.Run("after the session is closed", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, 0)
		before := liveHTTPBridges.Load()
		be := callbackTestBackend(server, &sessionTransport{base: server.Client().Transport}, 5*time.Second)
		require.NoError(t, be.OpenSession(context.Background()))
		require.Equal(t, int32(1), creates.Load())
		require.Equal(t, before+1, liveHTTPBridges.Load())
		require.NoError(t, be.CloseSession(context.Background()))
		waitForLiveBridges(t, before)
	})

	t.Run("after a failed open", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, http.StatusForbidden)
		before := liveHTTPBridges.Load()
		be := callbackTestBackend(server, &sessionTransport{base: server.Client().Transport}, 5*time.Second)
		err := be.OpenSession(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "hermetic rejection", "the server's answer must come back through the transport")
		assert.Equal(t, int32(1), creates.Load())
		waitForLiveBridges(t, before)
	})
}

func TestKernelHTTPCallbackPanicIsAnError(t *testing.T) {
	server, creates := newCallbackTestServer(t, 0)
	before := liveHTTPBridges.Load()
	transport := &sessionTransport{base: server.Client().Transport, session: func(_ int32, r *http.Request) (*http.Response, error) {
		panic("transport exploded on " + r.URL.String() + "?X-Amz-Signature=fake-panic-signature")
	}}
	err := callbackTestBackend(server, transport, 5*time.Second).OpenSession(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "panicked (panic value of type string)")
	// codex:R1: the panic value is arbitrary text and never crosses the C ABI.
	assert.NotContains(t, err.Error(), "exploded")
	assert.NotContains(t, err.Error(), "fake-panic-signature")
	// A recovered panic is kind other; CreateSession is idempotent to the kernel,
	// so it is retried MaxRetries (3) times.
	assert.Equal(t, int32(4), transport.calls.Load())
	assert.Equal(t, int32(0), creates.Load())
	waitForLiveBridges(t, before)
}

func TestKernelHTTPCallbackDeadline(t *testing.T) {
	server, _ := newCallbackTestServer(t, 0)
	var remaining atomic.Int64
	transport := &sessionTransport{base: server.Client().Transport, session: func(_ int32, r *http.Request) (*http.Response, error) {
		if deadline, ok := r.Context().Deadline(); ok {
			remaining.Store(int64(time.Until(deadline)))
		}
		<-r.Context().Done() // a slow transport: ends only at the kernel's deadline
		return nil, r.Context().Err()
	}}
	be := callbackTestBackend(server, transport, 300*time.Millisecond)
	be.cfg.Retry.MaxRetries = 0
	start := time.Now()
	err := be.OpenSession(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timeout")
	assert.Less(t, time.Since(start), 5*time.Second)
	got := time.Duration(remaining.Load())
	assert.Greater(t, got, time.Duration(0), "the request context must carry the kernel's deadline")
	assert.LessOrEqual(t, got, 300*time.Millisecond)
	assert.Equal(t, int32(1), transport.calls.Load())
}

func TestKernelHTTPCallbackErrorKinds(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantCalls int32
		wantOpen  bool
		contains  string
	}{
		// CreateSession is idempotent to the kernel: connect, timeout and other are
		// retried; tls never is (the kernel's own retry matrix covers ExecuteStatement).
		{"connect is retried", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, 2, true, ""},
		{"timeout is retried", &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}, 2, true, ""},
		{"other is retried", errors.New("probe: erroring transport"), 2, true, ""},
		{"tls is not retried", x509.UnknownAuthorityError{}, 1, false, "TLS"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, _ := newCallbackTestServer(t, 0)
			transport := &sessionTransport{base: server.Client().Transport}
			transport.session = func(call int32, r *http.Request) (*http.Response, error) {
				if call == 1 {
					return nil, tc.err
				}
				return transport.base.RoundTrip(r)
			}
			be := callbackTestBackend(server, transport, 5*time.Second)
			err := be.OpenSession(context.Background())
			if tc.wantOpen {
				require.NoError(t, err)
				require.NoError(t, be.CloseSession(context.Background()))
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.contains)
			}
			assert.Equal(t, tc.wantCalls, transport.calls.Load())
		})
	}
}

// codex:R1, end to end: error text a transport builds from a presigned URL loses
// the query before the kernel logs and returns it.
func TestKernelHTTPCallbackErrorTextRedacted(t *testing.T) {
	server, _ := newCallbackTestServer(t, 0)
	transport := &sessionTransport{base: server.Client().Transport, session: func(_ int32, r *http.Request) (*http.Response, error) {
		return nil, errors.New("proxy refused https://storage.invalid/chunk/0?X-Amz-Signature=fake-error-signature")
	}}
	be := callbackTestBackend(server, transport, 5*time.Second)
	be.cfg.Retry.MaxRetries = 0
	err := be.OpenSession(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "proxy refused https://storage.invalid/chunk/0")
	assert.NotContains(t, err.Error(), "fake-error-signature")
}

// codex:R1 (repair 3), end to end: the transport fails on a redirect hop and
// prints only that hop's query and signature; neither reaches the kernel's error.
func TestKernelHTTPCallbackRedirectHopErrorRedacted(t *testing.T) {
	server, _ := newCallbackTestServer(t, 0)
	const hop = "https://storage.invalid/hop/sessions?X-Amz-Signature=fake-hop-signature&X-Amz-Credential=fake-hop-credential"
	transport := &sessionTransport{base: server.Client().Transport, session: func(call int32, r *http.Request) (*http.Response, error) {
		if call == 1 {
			return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {hop}},
				Body: http.NoBody, Request: r}, nil
		}
		return nil, errors.New("hop refused: " + r.URL.RawQuery + " sig " + r.URL.Query().Get("X-Amz-Signature"))
	}}
	be := callbackTestBackend(server, transport, 5*time.Second)
	be.cfg.Retry.MaxRetries = 0
	err := be.OpenSession(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "hop refused")
	assert.NotContains(t, err.Error(), "fake-hop")
	assert.Equal(t, int32(2), transport.calls.Load(), "the redirect was followed once")
}

const (
	redactionLogHelperEnv = "DBSQL_KERNEL_REDACTION_LOG_HELPER"
	redactionTokenEnv     = "DBSQL_KERNEL_REDACTION_FAKE_TOKEN" //nolint:gosec // an environment variable name, not a credential
)

// codex:R9, end to end: transport middleware whose error repeats the request's
// headers. The bearer token reaches neither the error OpenSession returns nor
// the driver's log output, where the kernel's retry warning (which repeats the
// callback's error text) lands. A subprocess, because the kernel's log
// subscriber is process-wide and installed once (see log_callback_test.go).
func TestKernelHTTPCallbackCredentialsRedacted(t *testing.T) {
	if os.Getenv(redactionLogHelperEnv) == "1" {
		token := os.Getenv(redactionTokenEnv)
		require.NotEmpty(t, token)
		path := os.Getenv(logFilePathEnv)
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // Parent supplies its temp path.
		require.NoError(t, err)
		require.NoError(t, logger.SetLogLevel("warn"))
		logger.SetLogOutput(file)

		server, _ := newCallbackTestServer(t, 0)
		transport := &sessionTransport{base: server.Client().Transport, session: func(_ int32, r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("middleware rejected request with headers %v", r.Header)
		}}
		be := callbackTestBackend(server, transport, 5*time.Second)
		be.cfg.Auth.Token = token
		be.cfg.Retry.MaxRetries = 1 // one retry, so the kernel logs its retry warning
		err = be.OpenSession(context.Background())
		require.Error(t, err)
		require.Contains(t, err.Error(), "middleware rejected request with headers")
		require.NotContains(t, err.Error(), token)
		require.Equal(t, int32(2), transport.calls.Load())
		_, _ = fmt.Fprintf(file, "returned error: %s\n", err.Error())
		waitForLogProbe(t, path, "error (attempt")

		logger.SetLogOutput(os.Stderr)
		require.NoError(t, file.Sync())
		require.NoError(t, file.Close())
		return
	}

	// codex:R9 (repair 6): a token shorter than minSecretLen is redacted too.
	for name, token := range map[string]string{ //nolint:gosec // fake tokens the test must redact
		"long token":  "dapi-fake-bearer-for-redaction-test",
		"short token": "Qz7k",
	} {
		t.Run(name, func(t *testing.T) {
			logPath := filepath.Join(t.TempDir(), "credential-redaction.log")
			cmd := exec.Command(os.Args[0], "-test.run=^TestKernelHTTPCallbackCredentialsRedacted$") //nolint:gosec // Re-executes this test binary only.
			cmd.Env = append(os.Environ(), redactionLogHelperEnv+"=1", logFilePathEnv+"="+logPath, redactionTokenEnv+"="+token)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "credential redaction helper failed:\n%s", output)
			contents, err := os.ReadFile(logPath) //nolint:gosec // Test-owned temporary path.
			require.NoError(t, err)
			got := string(contents)
			assert.Contains(t, got, "error (attempt", "the kernel's retry warning was captured")
			assert.Contains(t, got, "middleware rejected request with headers")
			assert.Contains(t, got, "returned error: ")
			assert.NotContains(t, got, token, "the bearer token must not reach the driver's logs")
			assert.NotContains(t, string(output), token)
		})
	}
}

// codex:R5: a malformed response header fails the request as an invalid
// response, once, even though CreateSession is idempotent and retries are
// enabled. Repair 3: also when the body is gzip, whose decoding would otherwise
// drop the malformed Content-Length before the kernel could validate it.
func TestKernelHTTPCallbackNULHeaderIsInvalidResponse(t *testing.T) {
	cases := []struct {
		name     string
		header   http.Header
		body     []byte
		contains string
	}{
		{"NUL in a header", http.Header{"X-Bad": {"a\x00b"}}, []byte(`{"session_id":"x"}`), "x-bad"},
		{"gzip with a NUL in Content-Length", http.Header{"Content-Encoding": {"gzip"}, "Content-Length": {"1\x002"}},
			gzipBytes(t, `{"session_id":"x"}`), "content-length"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, creates := newCallbackTestServer(t, 0)
			transport := &sessionTransport{base: server.Client().Transport, session: func(_ int32, r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Header: tc.header.Clone(),
					Body: io.NopCloser(bytes.NewReader(tc.body)), Request: r}, nil
			}}
			be := callbackTestBackend(server, transport, 5*time.Second)
			require.Equal(t, uint32(3), be.cfg.Retry.MaxRetries, "retries are enabled")
			err := be.OpenSession(context.Background())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "invalid response")
			assert.Contains(t, err.Error(), tc.contains)
			assert.Equal(t, int32(1), transport.calls.Load(), "an invalid response header fails without a retry")
			assert.Equal(t, int32(0), creates.Load())
		})
	}
}

func TestKernelHTTPCallbackContentEncoding(t *testing.T) {
	server, _ := newCallbackTestServer(t, 0)
	transport := &sessionTransport{base: server.Client().Transport, session: func(_ int32, r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Encoding": {"br"}},
			Body: io.NopCloser(strings.NewReader(`{"session_id":"x"}`)), Request: r}, nil
	}}
	err := callbackTestBackend(server, transport, 5*time.Second).OpenSession(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Content-Encoding")
	assert.Equal(t, int32(1), transport.calls.Load(), "an encoded body fails without a retry")
}
