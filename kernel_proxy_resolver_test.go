//go:build cgo && databricks_kernel

package dbsql

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
)

// TestKernelProxyResolverConnect opens a kernel session through the connector
// (WithUseKernel) and checks which setter decided the route, end to end through
// cgo and the kernel: the resolver with Go's environment decision, an explicit
// WithKernelProxy, or WithTransport. Each case runs in a child process with its
// own proxy environment (Go reads it once per process). Proxies are loopback
// recorders that answer 403; the warehouse is a reserved .test name, so nothing
// leaves the host.
func TestKernelProxyResolverConnect(t *testing.T) {
	const marker = "KERNEL_CONNECT_RESULT"
	yes, no := true, false
	if os.Getenv("DBSQL_TEST_KERNEL_CONNECT_CHILD") != "" {
		kernelProxyConnectChild(marker)
		return
	}
	cases := []struct {
		name string
		// env and explicit may use {P} (the environment recorder) and {E} (the
		// explicit-proxy recorder).
		env       map[string]string
		explicit  string
		transport bool
		// direct: the warehouse is a loopback recorder ({D}) instead of w.dbx.test,
		// so a direct connection would be recorded; none may be.
		direct bool
		// host: with direct, the warehouse's host name on the direct recorder's
		// port (default 127.0.0.1); the proxy then sees CONNECT <host, lower-cased>:<port>.
		host       string
		wantDirect bool // the direct recorder sees a connection
		wantEnv    bool // the environment recorder sees CONNECT w.dbx.test:443
		wantExpl   bool // the explicit recorder sees it
		invalidCfg bool
		// thriftProxied: the Thrift path's decision (http.ProxyFromEnvironment) for
		// the warehouse as written, checked when set.
		thriftProxied *bool
	}{
		{name: "HTTPS_PROXY routes the warehouse through the proxy", env: map[string]string{"HTTPS_PROXY": "http://{P}"}, wantEnv: true},
		{name: "NO_PROXY warehouse connects directly", env: map[string]string{"HTTPS_PROXY": "http://{P}", "NO_PROXY": "w.dbx.test"}},
		{name: "ALL_PROXY alone is not used (R26)", env: map[string]string{"ALL_PROXY": "http://{P}"}},
		{name: "WithKernelProxy wins over the environment", env: map[string]string{"HTTPS_PROXY": "http://{P}"}, explicit: "http://{E}", wantExpl: true},
		{name: "WithTransport owns proxying", env: map[string]string{"HTTPS_PROXY": "http://{P}"}, transport: true},
		{name: "socks4 the warehouse selects fails at connect (R29)", env: map[string]string{"HTTPS_PROXY": "socks4://{P}"}, invalidCfg: true},
		// Go drops an unparsable HTTPS_PROXY (here an unescaped % in the password)
		// and would connect directly; the kernel path fails closed and connects
		// nowhere.
		{name: "unparsable HTTPS_PROXY fails closed with no connection", env: map[string]string{"HTTPS_PROXY": "http://user:p%zz@{P}"}, direct: true, invalidCfg: true},
		// Decisions D7: Go exempts only the literal lower-case localhost from the
		// proxy. The kernel asks about localhost in lower case, but the warehouse is
		// decided as written, so LOCALHOST is proxied on both paths.
		{name: "upper-case LOCALHOST warehouse uses HTTPS_PROXY as on Thrift", env: map[string]string{"HTTPS_PROXY": "http://{P}"}, direct: true, host: "LOCALHOST", wantEnv: true, thriftProxied: &yes},
		{name: "lower-case localhost warehouse connects directly as on Thrift", env: map[string]string{"HTTPS_PROXY": "http://{P}"}, direct: true, host: "localhost", wantDirect: true, thriftProxied: &no},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			envRec, explRec, directRec := newConnectRecorder(t), newConnectRecorder(t), newConnectRecorder(t)
			sub := func(s string) string {
				return strings.NewReplacer("{P}", envRec.addr, "{E}", explRec.addr).Replace(s)
			}
			env := map[string]string{}
			for k, v := range tc.env {
				env[k] = sub(v)
			}
			extra := []string{"DBSQL_TEST_KERNEL_CONNECT_CHILD=1", "DBSQL_TEST_KERNEL_CONNECT_EXPLICIT=" + sub(tc.explicit)}
			if tc.transport {
				extra = append(extra, "DBSQL_TEST_KERNEL_CONNECT_TRANSPORT=1")
			}
			wantTarget := "CONNECT w.dbx.test:443"
			if tc.direct {
				warehouse := directRec.addr
				if tc.host != "" {
					_, port, _ := net.SplitHostPort(warehouse)
					warehouse = net.JoinHostPort(tc.host, port)
					wantTarget = "CONNECT " + strings.ToLower(warehouse)
				}
				extra = append(extra, "DBSQL_TEST_KERNEL_CONNECT_WAREHOUSE="+warehouse)
			}
			var res kernelConnectResult
			raw := runProxyEnvChild(t, "TestKernelProxyResolverConnect", marker, env, extra...)
			if err := json.Unmarshal([]byte(raw), &res); err != nil {
				t.Fatalf("bad child result %q: %v", raw, err)
			}
			if res.Err == "" {
				t.Fatal("connect unexpectedly succeeded")
			}
			if res.InvalidCfg != tc.invalidCfg {
				t.Errorf("ErrInvalidKernelConfig = %v, want %v (err %q)", res.InvalidCfg, tc.invalidCfg, res.Err)
			}
			if strings.Contains(res.Err, envRec.addr) || strings.Contains(res.Err, explRec.addr) || strings.Contains(res.Err, "p%zz") {
				t.Errorf("error names a proxy address: %q", res.Err)
			}
			if seen := directRec.seen(); tc.wantDirect != (len(seen) != 0) {
				t.Errorf("the warehouse saw direct connections %v, want them: %v", seen, tc.wantDirect)
			}
			if tc.thriftProxied != nil && res.ThriftProxied != *tc.thriftProxied {
				t.Errorf("Thrift decision proxied = %v, want %v", res.ThriftProxied, *tc.thriftProxied)
			}
			for _, rec := range []struct {
				name string
				r    *connectRecorder
				want bool
			}{{"environment", envRec, tc.wantEnv}, {"explicit", explRec, tc.wantExpl}} {
				seen := rec.r.seen()
				if !rec.want {
					if len(seen) != 0 {
						t.Errorf("%s recorder saw %v, want nothing", rec.name, seen)
					}
					continue
				}
				if len(seen) == 0 {
					t.Errorf("%s recorder saw nothing, want %s", rec.name, wantTarget)
				}
				for _, s := range seen {
					if s != wantTarget {
						t.Errorf("%s recorder saw %q, want only %s", rec.name, s, wantTarget)
					}
				}
			}
			if tc.transport != (res.TransportCalls > 0) {
				t.Errorf("transport calls = %d, want calls only with WithTransport", res.TransportCalls)
			}
			t.Logf("child error: %s", res.Err)
		})
	}
}

type kernelConnectResult struct {
	Err            string `json:"err"`
	InvalidCfg     bool   `json:"invalid_cfg"`
	TransportCalls int32  `json:"transport_calls"`
	ThriftProxied  bool   `json:"thrift_proxied"`
}

type failingTransport struct{ calls atomic.Int32 }

func (f *failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	f.calls.Add(1)
	return nil, errors.New("test transport refuses every request")
}

func kernelProxyConnectChild(marker string) {
	host, port := "w.dbx.test", 443
	if w := os.Getenv("DBSQL_TEST_KERNEL_CONNECT_WAREHOUSE"); w != "" {
		h, p, err := net.SplitHostPort(w)
		if err == nil {
			host = h
			port, err = strconv.Atoi(p)
		}
		if err != nil {
			panic(err)
		}
	}
	opts := []ConnOption{
		// An explicit https:// scheme: a bare "localhost" would select http, which
		// the kernel rejects.
		WithServerHostname("https://" + host), WithPort(port), WithHTTPPath("/sql/1.0/warehouses/abc"),
		WithAccessToken("dapi-fake-token"), WithUseKernel(true), WithRetries(-1, 0, 0),
	}
	if explicit := os.Getenv("DBSQL_TEST_KERNEL_CONNECT_EXPLICIT"); explicit != "" {
		opts = append(opts, WithKernelProxy(KernelProxy{URL: explicit}))
	}
	transport := &failingTransport{}
	if os.Getenv("DBSQL_TEST_KERNEL_CONNECT_TRANSPORT") != "" {
		opts = append(opts, WithTransport(transport))
	}
	var res kernelConnectResult
	// The Thrift path's decision for the same warehouse, as written.
	if u, err := url.Parse("https://" + net.JoinHostPort(host, strconv.Itoa(port)) + "/"); err == nil {
		p, _ := http.ProxyFromEnvironment(&http.Request{URL: u, Header: http.Header{}})
		res.ThriftProxied = p != nil
	}
	c, err := NewConnector(opts...)
	if err == nil {
		db := sql.OpenDB(c)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err = db.PingContext(ctx)
		cancel()
		_ = db.Close()
	}
	if err != nil {
		res.Err = err.Error()
		res.InvalidCfg = errors.Is(err, dbsqlerr.ErrInvalidKernelConfig)
	}
	res.TransportCalls = transport.calls.Load()
	out, _ := json.Marshal(res)
	_, _ = os.Stdout.WriteString(marker + " " + string(out) + "\n")
}

// connectRecorder is a loopback HTTP proxy that records each request line's
// method and target, then answers 403 without connecting anywhere.
type connectRecorder struct {
	addr string
	mu   sync.Mutex
	log  []string
}

func newConnectRecorder(t *testing.T) *connectRecorder {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	r := &connectRecorder{addr: ln.Addr().String()}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				req, err := http.ReadRequest(bufio.NewReader(c))
				r.mu.Lock()
				if err != nil {
					r.log = append(r.log, "unreadable request")
				} else {
					r.log = append(r.log, req.Method+" "+req.Host)
				}
				r.mu.Unlock()
				_, _ = c.Write([]byte("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			}()
		}
	}()
	return r
}

func (r *connectRecorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.log...)
}
