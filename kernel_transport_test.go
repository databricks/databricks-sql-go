//go:build cgo && databricks_kernel

package dbsql

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
	"github.com/databricks/databricks-sql-go/v2/internal/client"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/databricks/databricks-sql-go/v2/internal/warehouse_cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// WithTransport on the kernel path, end to end: Go → cgo → kernel → host HTTP
// callback → the caller's RoundTripper. Both test servers use httptest's
// certificate, which only the transport trusts (the kernel gets no CA and no
// skip-verify), so any request the kernel sent with its own client would fail.

const transportTestRowsPerChunk = 5

func transportTestChunk(t *testing.T, first int64) []byte {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	builder := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer builder.Release()
	for i := int64(0); i < transportTestRowsPerChunk; i++ {
		builder.Field(0).(*array.Int64Builder).Append(first + i)
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	return buf.Bytes()
}

// countingTestTransport counts requests per server-visible class and marks each
// one with a header, so the servers can prove every request they saw went
// through it.
type countingTestTransport struct {
	base      http.RoundTripper
	warehouse string // host:port
	mu        sync.Mutex
	byClass   map[string]int
	fail      func(*http.Request) error
}

func (c *countingTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	class := "warehouse:" + r.Method + " " + transportRequestClass(r.URL.Path)
	if r.URL.Host != c.warehouse {
		class = "download"
	}
	c.mu.Lock()
	c.byClass[class]++
	c.mu.Unlock()
	if c.fail != nil {
		if err := c.fail(r); err != nil {
			return nil, err
		}
	}
	r = r.Clone(r.Context())
	r.Header.Set("X-Test-Transport", "counting")
	return c.base.RoundTrip(r)
}

func (c *countingTestTransport) count(class string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byClass[class]
}

func (c *countingTestTransport) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.byClass {
		n += v
	}
	return n
}

func transportRequestClass(path string) string {
	path = strings.TrimSuffix(path, "/")
	switch {
	case strings.HasSuffix(path, "/sessions"):
		return "sessions"
	case strings.Contains(path, "/sessions/"):
		return "session"
	case strings.HasSuffix(path, "/statements"):
		return "statements"
	case strings.Contains(path, "/statements/"):
		return "statement"
	default:
		return "other"
	}
}

type transportTestServers struct {
	warehouse, storage *httptest.Server
	unmarked           atomic.Int32 // requests that did not come through the transport
	warehouseRequests  atomic.Int32
	downloads          atomic.Int32
	sawAuthOnDownload  atomic.Bool
}

func newTransportTestServers(t *testing.T, chunks int) *transportTestServers {
	t.Helper()
	s := &transportTestServers{}
	payloads := make([][]byte, chunks)
	for i := range payloads {
		payloads[i] = transportTestChunk(t, int64(i*transportTestRowsPerChunk))
	}
	s.storage = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Transport") != "counting" {
			s.unmarked.Add(1)
		}
		if r.Header.Get("Authorization") != "" {
			s.sawAuthOnDownload.Store(true)
		}
		chunk, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/chunk/"))
		if err != nil || chunk < 0 || chunk >= chunks {
			http.NotFound(w, r)
			return
		}
		s.downloads.Add(1)
		w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
		_, _ = w.Write(payloads[chunk])
	}))
	t.Cleanup(s.storage.Close)
	s.warehouse = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.warehouseRequests.Add(1)
		if r.Header.Get("X-Test-Transport") != "counting" {
			s.unmarked.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		path := strings.TrimSuffix(r.URL.Path, "/")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/sessions"):
			_, _ = io.WriteString(w, `{"session_id":"transport-session"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/statements"):
			links := make([]map[string]any, chunks)
			for i := range links {
				links[i] = map[string]any{
					"chunk_index": i, "row_offset": i * transportTestRowsPerChunk, "row_count": transportTestRowsPerChunk,
					"byte_count": len(payloads[i]), "expiration": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
					// A presigned-style query, as on real storage.
					"external_link": fmt.Sprintf("%s/chunk/%d?X-Amz-Signature=fake-signature", s.storage.URL, i),
				}
				if i+1 < chunks {
					links[i]["next_chunk_index"] = i + 1
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"statement_id": "transport-statement", "status": map[string]any{"state": "SUCCEEDED"},
				"manifest": map[string]any{
					"format": "ARROW_STREAM", "total_chunk_count": chunks, "total_row_count": chunks * transportTestRowsPerChunk,
					"schema": map[string]any{"column_count": 1, "columns": []map[string]any{
						{"name": "id", "type_name": "LONG", "type_text": "BIGINT", "position": 0},
					}},
				},
				"result": map[string]any{"external_links": links},
			})
		default: // DeleteSession, CloseStatement, feature flags, telemetry
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	t.Cleanup(s.warehouse.Close)
	return s
}

func (s *transportTestServers) transport() *countingTestTransport {
	return &countingTestTransport{
		base:      s.warehouse.Client().Transport,
		warehouse: strings.TrimPrefix(s.warehouse.URL, "https://"),
		byClass:   map[string]int{},
	}
}

func transportTestConnector(t *testing.T, s *transportTestServers, transport http.RoundTripper, options ...ConnOption) *connector {
	t.Helper()
	base := []ConnOption{
		WithServerHostname(strings.TrimPrefix(s.warehouse.URL, "https://")),
		WithHTTPPath("/sql/1.0/warehouses/transport"),
		WithAccessToken("dapi-hermetic-placeholder"),
		WithTransport(transport),
		WithRetries(-1, 0, 0),
	}
	c, err := NewConnector(append(base, options...)...)
	require.NoError(t, err)
	return c.(*connector)
}

func TestKernelTransportCarriesRequests(t *testing.T) {
	const chunks = 3
	s := newTransportTestServers(t, chunks)
	transport := s.transport()
	db := sql.OpenDB(transportTestConnector(t, s, transport, WithUseKernel(true)))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, "SELECT id FROM range(15)")
	require.NoError(t, err)
	var ids []int64
	for rows.Next() {
		var id int64
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.NoError(t, db.Close())

	require.Len(t, ids, chunks*transportTestRowsPerChunk)
	for i, id := range ids {
		require.Equal(t, int64(i), id)
	}
	assert.Equal(t, 1, transport.count("warehouse:POST sessions"), "CreateSession")
	assert.Equal(t, 1, transport.count("warehouse:POST statements"), "ExecuteStatement")
	assert.Equal(t, chunks, transport.count("download"), "every CloudFetch download goes through the transport")
	assert.Equal(t, int32(chunks), s.downloads.Load())
	assert.Equal(t, int32(0), s.unmarked.Load(), "no request may reach a server without the transport")
	assert.False(t, s.sawAuthOnDownload.Load(), "presigned downloads carry no Authorization header")
	assert.GreaterOrEqual(t, transport.total(), int(s.warehouseRequests.Load()+s.downloads.Load()))
}

func TestKernelTransportErrorFailsConnect(t *testing.T) {
	s := newTransportTestServers(t, 1)
	transport := s.transport()
	transport.fail = func(*http.Request) error { return errors.New("probe: erroring transport always fails") }
	c := transportTestConnector(t, s, transport, WithUseKernel(true))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// One connect, as the Thrift baseline: exactly one CreateSession attempt, with
	// the transport's error and no kernel retry around it (codex:R2).
	conn, err := c.Connect(ctx)
	if conn != nil {
		_ = conn.Close()
	}
	require.Error(t, err)
	assert.Contains(t, err.Error(), "probe: erroring transport always fails", "the transport's own error is reported")
	assert.Contains(t, err.Error(), "failed after 1 attempts")
	assert.NotErrorIs(t, err, dbsqlerr.ErrNotSupportedByKernel)
	assert.Equal(t, 1, transport.count("warehouse:POST sessions"), "exactly one CreateSession attempt per connect")

	// Through database/sql the same error is reported. A kernel NetworkError at
	// session open is driver.ErrBadConn (toConnError, unchanged here), so the pool
	// may dial again; each dial is again one attempt through the transport.
	db := sql.OpenDB(c)
	defer db.Close() //nolint:errcheck
	err = db.PingContext(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "probe: erroring transport always fails")
	assert.NotErrorIs(t, err, dbsqlerr.ErrNotSupportedByKernel)
	assert.Equal(t, int32(0), s.warehouseRequests.Load(), "nothing reaches the warehouse around the transport")
	assert.Equal(t, int32(0), s.unmarked.Load())
}

func TestKernelTransportFailingDownloadsFailQuery(t *testing.T) {
	s := newTransportTestServers(t, 2)
	transport := s.transport()
	transport.fail = func(r *http.Request) error {
		if r.URL.Host != transport.warehouse {
			return errors.New("probe: downloads rejected")
		}
		return nil
	}
	db := sql.OpenDB(transportTestConnector(t, s, transport, WithUseKernel(true)))
	defer db.Close() //nolint:errcheck
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rows, err := db.QueryContext(ctx, "SELECT id FROM range(10)")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		_ = rows.Close()
	}
	require.Error(t, err, "a transport that rejects downloads must fail the CloudFetch result")
	assert.Contains(t, err.Error(), "probe: downloads rejected")
	assert.NotContains(t, err.Error(), "fake-signature", "the presigned query must not reach error text")
	assert.Equal(t, int32(0), s.downloads.Load(), "no download may bypass the transport")
	assert.GreaterOrEqual(t, transport.count("download"), 1)
}

// statementRedirectTransport sends ExecuteStatement to a redirecting server and
// counts requests to any other host (the redirect target).
type statementRedirectTransport struct {
	base                  http.RoundTripper
	warehouse, redirector string
	redirectedRequests    atomic.Int32
}

func (x *statementRedirectTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	switch {
	case r.URL.Host == x.warehouse && r.Method == http.MethodPost && transportRequestClass(r.URL.Path) == "statements":
		r = r.Clone(r.Context())
		r.URL.Host, r.Host = x.redirector, ""
	case r.URL.Host != x.warehouse:
		x.redirectedRequests.Add(1)
	}
	return x.base.RoundTrip(r)
}

// codex:R7: a server receives the ExecuteStatement POST and redirects it (307),
// and the redirected hop fails to dial. The original POST was received, so even
// with retries enabled the kernel must not send it again.
func TestKernelTransportRedirectDialFailureNotReplayed(t *testing.T) {
	s := newTransportTestServers(t, 1)
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedURL := "https://" + closed.Addr().String() + "/redirected/statements"
	require.NoError(t, closed.Close())
	var executePosts atomic.Int32
	redirector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		executePosts.Add(1)
		w.Header().Set("Location", closedURL)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirector.Close)

	transport := s.transport()
	redirect := &statementRedirectTransport{base: transport.base, warehouse: transport.warehouse,
		redirector: strings.TrimPrefix(redirector.URL, "https://")}
	transport.base = redirect
	db := sql.OpenDB(transportTestConnector(t, s, transport, WithUseKernel(true), WithRetries(3, time.Millisecond, time.Millisecond)))
	defer db.Close() //nolint:errcheck
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = db.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed after 1 attempts")
	assert.Equal(t, int32(1), executePosts.Load(), "the redirected ExecuteStatement is not sent again")
	assert.Equal(t, int32(1), redirect.redirectedRequests.Load(), "one dial attempt to the redirect target")
	assert.Equal(t, 1, transport.count("warehouse:POST sessions"))
}

// permanentOpenFailureTransport fails every CreateSession with respond.
type permanentOpenFailureTransport struct {
	base     http.RoundTripper
	respond  func(*http.Request) (*http.Response, error)
	sessions atomic.Int32
}

func (p *permanentOpenFailureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost && transportRequestClass(r.URL.Path) == "sessions" {
		p.sessions.Add(1)
		return p.respond(r)
	}
	return p.base.RoundTrip(r)
}

// codex:R8: through database/sql, a permanent callback failure at session open
// (TLS, or a response the kernel cannot accept) is one CreateSession attempt:
// the kernel does not retry it, and it is not driver.ErrBadConn, so the pool
// does not dial again.
func TestKernelTransportPermanentOpenFailureNotRedialed(t *testing.T) {
	// codex:R10: a loopback mTLS server the client trusts, reached without a
	// client certificate, rejects the CreateSession with a TLS alert.
	var mtlsServed atomic.Int32
	mtls := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { mtlsServed.Add(1) }))
	mtls.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS12}
	mtls.StartTLS()
	t.Cleanup(mtls.Close)
	toMTLS := func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.URL.Host = strings.TrimPrefix(mtls.URL, "https://")
		r.Host = ""
		return mtls.Client().Transport.RoundTrip(r)
	}

	cases := []struct {
		name     string
		respond  func(*http.Request) (*http.Response, error)
		contains string
	}{
		{"TLS failure", func(*http.Request) (*http.Response, error) { return nil, x509.UnknownAuthorityError{} }, "TLS"},
		{"malformed response", func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"X-Bad": {"a\x00b"}},
				Body: io.NopCloser(strings.NewReader(`{"session_id":"x"}`)), Request: r}, nil
		}, "invalid response"},
		{"peer TLS alert (mTLS server, no client certificate)", toMTLS, "remote error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTransportTestServers(t, 1)
			transport := &permanentOpenFailureTransport{base: s.warehouse.Client().Transport, respond: tc.respond}
			db := sql.OpenDB(transportTestConnector(t, s, transport, WithUseKernel(true), WithRetries(3, time.Millisecond, time.Millisecond)))
			defer db.Close() //nolint:errcheck
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			err := db.PingContext(ctx)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.contains)
			assert.NotErrorIs(t, err, driver.ErrBadConn)
			assert.Equal(t, int32(1), transport.sessions.Load(), "one CreateSession attempt: no kernel retry, no pool redial")
		})
	}
	assert.Equal(t, int32(0), mtlsServed.Load(), "the mTLS server served no request")
}

// TestKernelTransportReydenRecovery: on the default path a Reyden warehouse
// rejects Thrift (KP001); automatic recovery opens the kernel backend with the
// same transport instead of rejecting it.
func TestKernelTransportReydenRecovery(t *testing.T) {
	defer warehouse_cache.ClearCache()
	s := newTransportTestServers(t, 1)
	transport := s.transport()
	c := transportTestConnector(t, s, transport)
	var thriftAttempts atomic.Int32
	c.thriftBackendFactory = func(context.Context, *config.Config, *http.Client) (backend.Backend, error) {
		thriftAttempts.Add(1)
		sqlState := "KP001"
		return &fakeThriftBackend{openSessionErr: client.CheckOpenSessionStatus(&cli_service.TOpenSessionResp{
			Status: &cli_service.TStatus{StatusCode: cli_service.TStatusCode_ERROR_STATUS, SqlState: &sqlState},
		})}, nil
	}
	db := sql.OpenDB(c)
	defer db.Close() //nolint:errcheck
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	require.NoError(t, db.PingContext(ctx))
	assert.Equal(t, int32(1), thriftAttempts.Load())
	assert.Equal(t, 1, transport.count("warehouse:POST sessions"), "the recovered kernel session opens through the transport")
	assert.Equal(t, int32(0), s.unmarked.Load())
}
