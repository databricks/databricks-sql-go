//go:build cgo && databricks_kernel

package dbsql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenprovider"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestKernelClosedConnRejectsStatementsWithoutRequests is the hermetic SEA leg
// of SESSION-021: a fake SEA endpoint counts CreateSession / ExecuteStatement
// while a closed kernel-backed conn rejects Prepare, PrepareContext and direct
// execution, then a new conn from the same connector opens its own session.
func TestKernelClosedConnRejectsStatementsWithoutRequests(t *testing.T) {
	ca, caKey, caPEM := makeMTLSTestCA(t)
	serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))

	var creates, deletes, statements atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/sessions"):
			creates.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"session_id":"session-021"}`)
		case r.Method == http.MethodDelete && strings.HasSuffix(path, "/sessions/session-021"):
			deletes.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{}`)
		case strings.Contains(path, "/statements"):
			statements.Add(1)
			http.Error(w, "unexpected statement request", http.StatusInternalServerError)
		default: // feature flags
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	connector, err := NewConnector(
		WithServerHostname(srv.Listener.Addr().String()),
		WithHTTPPath("/sql/1.0/warehouses/hermetic"),
		WithAccessToken("dapi-hermetic-placeholder"),
		WithUseKernel(true),
		WithRetries(-1, 0, 0),
		WithKernelTrustedCerts(caPEM),
	)
	require.NoError(t, err)
	ctx := context.Background()

	a, err := connector.Connect(ctx)
	require.NoError(t, err)
	require.NoError(t, a.Close())
	require.Equal(t, int32(1), creates.Load())
	require.Equal(t, int32(1), deletes.Load())

	requireClosed := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, driver.ErrBadConn)
		require.ErrorContains(t, err, "connection is closed")
	}
	_, err = a.Prepare("SELECT 1")
	requireClosed(err)
	_, err = a.(driver.ConnPrepareContext).PrepareContext(ctx, "SELECT 1")
	requireClosed(err)
	_, err = a.(driver.QueryerContext).QueryContext(ctx, "SELECT 1", nil)
	requireClosed(err)
	_, err = a.(driver.ExecerContext).ExecContext(ctx, "SELECT 1", nil)
	requireClosed(err)
	assert.Equal(t, int32(1), creates.Load(), "rejected calls must not open a session")
	assert.Equal(t, int32(0), statements.Load(), "rejected calls must not execute a statement")

	b, err := connector.Connect(ctx)
	require.NoError(t, err)
	assert.Equal(t, int32(2), creates.Load(), "a later conn must open its own session")
	s, err := b.Prepare("SELECT 1")
	require.NoError(t, err)
	require.NoError(t, s.Close())
	require.NoError(t, b.Close())
	assert.Equal(t, int32(0), statements.Load())
}

// AC-4: a transient custom-provider failure fails only that statement. The pooled
// conn stays valid, so the next statement reuses it and its server session.
func TestKernelCustomProviderFailureKeepsPooledSession(t *testing.T) {
	ca, caKey, caPEM := makeMTLSTestCA(t)
	serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
	var creates, statements atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/sessions"):
			creates.Add(1)
			_, _ = io.WriteString(w, `{"session_id":"provider-session"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/statements"):
			statements.Add(1)
			_, _ = io.WriteString(w, `{"statement_id":"s","status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_STREAM","total_chunk_count":0,"total_row_count":0,"schema":{"column_count":1,"columns":[{"name":"x","type_name":"INT","type_text":"INT","position":0}]}}}`)
		case r.Method == http.MethodDelete:
			_, _ = io.WriteString(w, `{}`)
		default: // feature flags
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	var fail atomic.Bool
	connector, err := NewConnector(
		WithServerHostname(srv.Listener.Addr().String()),
		WithHTTPPath("/sql/1.0/warehouses/hermetic"),
		WithAuthenticator(tokenprovider.NewAuthenticator(tokenprovider.NewExternalTokenProvider(func() (string, error) {
			if fail.Load() {
				return "", errors.New("ddf-transient-provider-failure")
			}
			return "dapi-hermetic-placeholder", nil
		}))),
		WithUseKernel(true),
		WithRetries(-1, 0, 0),
		WithKernelTrustedCerts(caPEM),
	)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	ctx := context.Background()

	_, err = db.ExecContext(ctx, "SELECT 1")
	require.NoError(t, err)
	fail.Store(true)
	_, err = db.ExecContext(ctx, "SELECT 1")
	require.ErrorContains(t, err, "ddf-transient-provider-failure")
	fail.Store(false)
	_, err = db.ExecContext(ctx, "SELECT 1")
	require.NoError(t, err)
	assert.Equal(t, int32(1), creates.Load(), "the pooled conn and its session survive the provider failure")
	assert.Equal(t, int32(2), statements.Load(), "nothing sent for the failed statement")
}

type kernelContextAuthenticator func(*http.Request) error

func (f kernelContextAuthenticator) Authenticate(r *http.Request) error { return f(r) }

func TestKernelQueryContextReachesAuthenticator(t *testing.T) {
	for _, mode := range []string{"value", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			ca, caKey, caPEM := makeMTLSTestCA(t)
			serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
					_, _ = io.WriteString(w, `{"session_id":"context-session"}`)
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
					_, _ = io.WriteString(w, `{"statement_id":"s","status":{"state":"SUCCEEDED"},"manifest":{"format":"ARROW_STREAM","total_chunk_count":0,"total_row_count":0,"schema":{"column_count":1,"columns":[{"name":"x","type_name":"INT","type_text":"INT","position":0}]}}}`)
				case r.Method == http.MethodDelete:
					_, _ = io.WriteString(w, `{}`)
				default:
					http.NotFound(w, r)
				}
			}))
			srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
			srv.StartTLS()
			t.Cleanup(srv.Close)
			type key struct{}
			seen := make(chan string, 8)
			provider := kernelContextAuthenticator(func(r *http.Request) error {
				if value, ok := r.Context().Value(key{}).(string); ok {
					select {
					case seen <- value:
					default:
					}
					if mode == "deadline" {
						<-r.Context().Done()
						return r.Context().Err()
					}
				}
				r.Header.Set("Authorization", "Bearer test")
				return nil
			})
			connector, err := NewConnector(WithServerHostname(srv.Listener.Addr().String()),
				WithHTTPPath("/sql/1.0/warehouses/hermetic"), WithAuthenticator(provider),
				WithUseKernel(true), WithRetries(-1, 0, 0), WithKernelTrustedCerts(caPEM),
				func(c *config.Config) { c.ClientTimeout = 3 * time.Second })
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			defer db.Close()
			conn, err := db.Conn(context.Background())
			require.NoError(t, err)
			defer conn.Close()
			ctx := context.WithValue(context.Background(), key{}, "query-value")
			if mode == "deadline" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 150*time.Millisecond)
				defer cancel()
			}
			start := time.Now()
			rows, err := conn.QueryContext(ctx, "SELECT 1")
			if mode == "deadline" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Less(t, time.Since(start), 2*time.Second)
			} else {
				require.NoError(t, err)
				require.NoError(t, rows.Close())
			}
			select {
			case value := <-seen:
				require.Equal(t, "query-value", value)
			case <-time.After(time.Second):
				t.Fatal("authenticator did not see the query context")
			}
		})
	}
}

func TestKernelQueryCancellationClosesStatement(t *testing.T) {
	ca, caKey, caPEM := makeMTLSTestCA(t)
	serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
	cancelled := make(chan struct{})
	closed := make(chan struct{})
	pollStarted := make(chan struct{})
	var cancelOnce, closeOnce, pollOnce sync.Once
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			_, _ = io.WriteString(w, `{"session_id":"cancel-session"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
			_, _ = io.WriteString(w, `{"statement_id":"s","status":{"state":"RUNNING"}}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements/s/cancel"):
			cancelOnce.Do(func() { close(cancelled) })
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/statements/s"):
			pollOnce.Do(func() { close(pollStarted) })
			select {
			case <-cancelled:
				_, _ = io.WriteString(w, `{"statement_id":"s","status":{"state":"CANCELED"}}`)
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				_, _ = io.WriteString(w, `{"statement_id":"s","status":{"state":"RUNNING"}}`)
			}
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/statements/s"):
			closeOnce.Do(func() { close(closed) })
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodDelete:
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	defer srv.Close()
	provider := kernelContextAuthenticator(func(r *http.Request) error {
		if err := r.Context().Err(); err != nil {
			return err
		}
		r.Header.Set("Authorization", "Bearer test")
		return nil
	})
	connector, err := NewConnector(WithServerHostname(srv.Listener.Addr().String()),
		WithHTTPPath("/sql/1.0/warehouses/hermetic"), WithAuthenticator(provider),
		WithUseKernel(true), WithRetries(-1, 0, 0), WithKernelTrustedCerts(caPEM))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	defer db.Close()
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, queryErr := conn.QueryContext(ctx, "SELECT SLOW")
		result <- queryErr
	}()
	select {
	case <-pollStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("poll did not start")
	}
	start := time.Now()
	cancel()
	select {
	case queryErr := <-result:
		require.ErrorIs(t, queryErr, context.Canceled)
	case <-time.After(4 * time.Second):
		t.Fatal("cancel did not unblock the poll")
	}
	require.Less(t, time.Since(start), 2*time.Second)
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("cancel request did not reach the server")
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("statement close did not reach the server")
	}
}

func TestKernelProviderBadConnDoesNotReplaySubmittedStatement(t *testing.T) {
	ca, caKey, caPEM := makeMTLSTestCA(t)
	serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
	var fail atomic.Bool
	var statements, sessions atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			sessions.Add(1)
			_, _ = io.WriteString(w, `{"session_id":"badconn-session"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
			if statements.Add(1) == 1 {
				fail.Store(true)
			}
			_, _ = io.WriteString(w, `{"statement_id":"s","status":{"state":"RUNNING"}}`)
		case r.Method == http.MethodDelete:
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	defer srv.Close()
	provider := kernelContextAuthenticator(func(r *http.Request) error {
		if fail.CompareAndSwap(true, false) {
			return driver.ErrBadConn
		}
		r.Header.Set("Authorization", "Bearer test")
		return nil
	})
	connector, err := NewConnector(WithServerHostname(srv.Listener.Addr().String()),
		WithHTTPPath("/sql/1.0/warehouses/hermetic"), WithAuthenticator(provider),
		WithUseKernel(true), WithRetries(-1, 0, 0), WithKernelTrustedCerts(caPEM))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	defer db.Close()
	_, err = db.ExecContext(context.Background(), "UPDATE t SET x = x + 1")
	require.Error(t, err)
	assert.Equal(t, int32(1), statements.Load(), "submitted statement must not be replayed")
	assert.Equal(t, int32(1), sessions.Load(), "replay must not open a new session")
	require.NotErrorIs(t, err, driver.ErrBadConn)
	fail.Store(false)
}

func TestKernelDeadSessionRejectsPinnedConnWithoutRequests(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		message string
	}{
		{"timed out session", http.StatusBadRequest, `{"error_code":"BAD_REQUEST","message":"Invalid SessionHandle: test-session"}`, "Invalid SessionHandle"},
		{"missing session", http.StatusNotFound, `{"error_code":"NOT_FOUND","message":"Session does not exist: test-session"}`, "Session does not exist"},
	}
	for _, tc := range cases {
		for _, nextCall := range []string{"exec", "query"} {
			t.Run(tc.name+"/"+nextCall, func(t *testing.T) {
				ca, caKey, caPEM := makeMTLSTestCA(t)
				serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
				var statements atomic.Int32
				srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					path := strings.TrimSuffix(r.URL.Path, "/")
					w.Header().Set("Content-Type", "application/json")
					switch {
					case r.Method == http.MethodPost && strings.HasSuffix(path, "/sessions"):
						_, _ = io.WriteString(w, `{"session_id":"test-session"}`)
					case r.Method == http.MethodDelete && strings.HasSuffix(path, "/sessions/test-session"):
						_, _ = io.WriteString(w, `{}`)
					case strings.Contains(path, "/statements"):
						statements.Add(1)
						w.WriteHeader(tc.status)
						_, _ = io.WriteString(w, tc.body)
					default:
						http.NotFound(w, r)
					}
				}))
				srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
				srv.StartTLS()
				t.Cleanup(srv.Close)

				connector, err := NewConnector(
					WithServerHostname(srv.Listener.Addr().String()),
					WithHTTPPath("/sql/1.0/warehouses/hermetic"),
					WithAccessToken("dapi-hermetic-placeholder"),
					WithUseKernel(true),
					WithRetries(-1, 0, 0),
					WithKernelTrustedCerts(caPEM),
				)
				require.NoError(t, err)
				db := sql.OpenDB(connector)
				t.Cleanup(func() { _ = db.Close() })
				ctx := context.Background()
				pinned, err := db.Conn(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { _ = pinned.Close() })

				_, err = pinned.ExecContext(ctx, "UPDATE test SET value = value + 1")
				require.ErrorContains(t, err, tc.message)
				require.NotErrorIs(t, err, driver.ErrBadConn)
				require.Equal(t, int32(1), statements.Load(), "the failed statement must not be replayed")
				require.NoError(t, pinned.Raw(func(dc any) error {
					require.False(t, dc.(driver.Validator).IsValid())
					return nil
				}))

				if nextCall == "exec" {
					_, err = pinned.ExecContext(ctx, "SELECT 1")
				} else {
					var rows *sql.Rows
					rows, err = pinned.QueryContext(ctx, "SELECT 1")
					if rows != nil {
						_ = rows.Close()
					}
				}
				require.ErrorIs(t, err, driver.ErrBadConn)
				require.Equal(t, int32(1), statements.Load(), "the invalid connection must reject requests locally")
				_, err = pinned.ExecContext(ctx, "SELECT 1")
				require.ErrorIs(t, err, sql.ErrConnDone)
			})
		}
	}
}
