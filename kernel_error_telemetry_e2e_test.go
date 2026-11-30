//go:build cgo && databricks_kernel

package dbsql

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"sync"
	"testing"
	"time"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/databricks/databricks-sql-go/v2/telemetry"
)

// kernelTelemetryCapture is a CONNECT proxy that re-signs TLS with a test CA,
// records /telemetry-ext export bodies, and forwards every request to the real
// host. On the kernel path the kernel sends telemetry from its own HTTP client,
// so a Go http.RoundTripper never sees it.
type kernelTelemetryCapture struct {
	URL   string
	CAPEM []byte

	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey

	mu   sync.Mutex
	logs []*telemetry.TelemetryEvent
}

func startKernelTelemetryCapture(t *testing.T) *kernelTelemetryCapture {
	t.Helper()
	c := &kernelTelemetryCapture{}
	c.caCert, c.caKey, c.CAPEM = makeMTLSTestCA(t)

	tunnels := &tunnelListener{conns: make(chan net.Conn), done: make(chan struct{})}
	upstream := http.DefaultTransport.(*http.Transport).Clone()
	forward := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "https"
			pr.Out.URL.Host = pr.In.Host
		},
		Transport: upstream,
	}
	inner := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/telemetry-ext" {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
					return
				}
				c.record(body)
				r.Body = io.NopCloser(bytes.NewReader(body))
			}
			forward.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 30 * time.Second,
	}
	go func() { _ = inner.Serve(tunnels) }()

	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		leaf, err := c.leafFor(r.URL.Hostname())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		conn, brw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		if _, err := conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
			_ = conn.Close()
			return
		}
		tunnels.push(tls.Server(&bufferedConn{Conn: conn, r: brw.Reader}, &tls.Config{
			Certificates: []tls.Certificate{leaf},
			NextProtos:   []string{"http/1.1"},
			MinVersion:   tls.VersionTLS12,
		}))
	}))
	t.Cleanup(func() {
		front.Close()
		_ = inner.Close()
		_ = tunnels.Close()
		upstream.CloseIdleConnections()
	})
	c.URL = front.URL
	return c
}

// leafFor issues a server certificate for a CONNECT target. It runs on the proxy
// goroutine, so it returns errors instead of failing the test.
func (c *kernelTelemetryCapture) leafFor(host string) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: host},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.caCert, &key.PublicKey, c.caKey)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

func (c *kernelTelemetryCapture) record(body []byte) {
	var r telemetry.TelemetryRequest
	if json.Unmarshal(body, &r) != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pl := range r.ProtoLogs {
		var fl telemetry.TelemetryFrontendLog
		if json.Unmarshal([]byte(pl), &fl) == nil && fl.Entry != nil && fl.Entry.SQLDriverLog != nil {
			c.logs = append(c.logs, fl.Entry.SQLDriverLog)
		}
	}
}

func (c *kernelTelemetryCapture) events() []*telemetry.TelemetryEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*telemetry.TelemetryEvent(nil), c.logs...)
}

// tunnelListener hands TLS connections from CONNECT tunnels to an http.Server.
type tunnelListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *tunnelListener) push(c net.Conn) {
	select {
	case l.conns <- c:
	case <-l.done:
		_ = c.Close()
	}
}

func (l *tunnelListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *tunnelListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *tunnelListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

// bufferedConn keeps bytes the CONNECT handler's reader may already hold.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(b []byte) (int, error) { return c.r.Read(b) }

// TestKernelE2EErrorTelemetryCategory checks the telemetry a failed kernel execute
// exports. The kernel owns telemetry on this path (shouldSkipDriverTelemetry), so
// the event is read from the kernel's own /telemetry-ext export. A server-side SQL
// failure must carry the kernel's code-derived error_name (ErrorCode::SqlError ->
// "SqlError"), the SQLSTATE in stack_trace, and the failed statement's id.
func TestKernelE2EErrorTelemetryCategory(t *testing.T) {
	capture := startKernelTelemetryCapture(t)
	db := kernelTestDBWith(t,
		WithKernelProxy(KernelProxy{URL: capture.URL}),
		WithKernelTrustedCerts(capture.CAPEM),
		func(cfg *config.Config) {
			cfg.EnableTelemetry = config.NewConfigValue(true)
			cfg.TelemetryBatchSize = 1
		},
	)
	defer db.Close() //nolint:errcheck // closed and checked below; this covers early failures

	// A missing-table SELECT fails with 42P01 on both warehouse legs; Reyden rejects
	// INSERT INTO before resolving the table (0A000).
	_, qErr := db.ExecContext(context.Background(), "SELECT * FROM does_not_exist_xxxxxxxx")
	var execErr dbsqlerr.DBExecutionError
	if !errors.As(qErr, &execErr) {
		t.Fatalf("expected a DBExecutionError for the bad-table statement, got %v", qErr)
	}
	if execErr.QueryId() == "" || execErr.SqlState() != "42P01" {
		t.Fatalf("queryId=%q sqlState=%q, want a server query id and 42P01 (err: %v)",
			execErr.QueryId(), execErr.SqlState(), qErr)
	}

	// Closing the host's last kernel session flushes the kernel's pending
	// telemetry (bounded by its close-flush timeout) before Close returns.
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	events := capture.events()
	var stmt *telemetry.TelemetryEvent
	for _, ev := range events {
		if ev.SQLStatementID == execErr.QueryId() && ev.SQLOperation != nil &&
			ev.SQLOperation.OperationDetail != nil &&
			ev.SQLOperation.OperationDetail.OperationType == "EXECUTE_STATEMENT" {
			stmt = ev
			break
		}
	}
	if stmt == nil {
		ops := make([]string, 0, len(events))
		for _, ev := range events {
			if ev.SQLOperation != nil && ev.SQLOperation.OperationDetail != nil {
				ops = append(ops, ev.SQLOperation.OperationDetail.OperationType)
			}
		}
		// The kernel shares one telemetry client per host, created by the first
		// open session; an unrelated open session would export without this proxy.
		t.Fatalf("no EXECUTE_STATEMENT telemetry for statement %s; captured operations=%v",
			execErr.QueryId(), ops)
	}
	if stmt.ErrorInfo == nil {
		t.Fatal("EXECUTE_STATEMENT telemetry for the failed statement has no error_info")
	}
	if stmt.ErrorInfo.ErrorName != "SqlError" {
		t.Errorf("error_name = %q, want %q", stmt.ErrorInfo.ErrorName, "SqlError")
	}
	if stmt.ErrorInfo.StackTrace != execErr.SqlState() {
		t.Errorf("stack_trace = %q, want the SQLSTATE %q", stmt.ErrorInfo.StackTrace, execErr.SqlState())
	}
}
