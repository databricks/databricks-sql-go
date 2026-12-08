//go:build cgo && databricks_kernel

package kernel

import (
	"bufio"
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These run the Go resolver behind the real kernel: OpenSession registers it with
// kernel_session_config_set_proxy_resolver and the kernel asks it the first time
// the session connects to each destination. The warehouse is a loopback TLS server (newCallbackTestServer).

// recordingProxy is a loopback HTTP proxy that records each request's target and
// Proxy-Authorization header, then answers 403 without connecting anywhere.
type recordingProxy struct {
	addr    string
	mu      sync.Mutex
	targets []string
	auth    []string
}

func newRecordingProxy(t *testing.T) *recordingProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	p := &recordingProxy{addr: ln.Addr().String()}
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
				if err != nil {
					return
				}
				p.mu.Lock()
				p.targets = append(p.targets, req.Method+" "+req.Host)
				p.auth = append(p.auth, req.Header.Get("Proxy-Authorization"))
				p.mu.Unlock()
				_, _ = c.Write([]byte("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			}()
		}
	}()
	return p
}

func (p *recordingProxy) seen() ([]string, []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.targets...), append([]string(nil), p.auth...)
}

// countingResolver records each destination it is asked about.
type countingResolver struct {
	mu     sync.Mutex
	dests  []string
	answer func(string) ProxyAnswer
}

func (r *countingResolver) resolve(destination string) ProxyAnswer {
	r.mu.Lock()
	r.dests = append(r.dests, destination)
	r.mu.Unlock()
	return r.answer(destination)
}

func (r *countingResolver) asked() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.dests...)
}

func resolverTestBackend(server *httptest.Server, resolver ProxyResolver) *KernelBackend {
	disabled := false
	return New(Config{
		Host: server.URL, HTTPPath: "/sql/1.0/warehouses/resolver", Auth: Auth{Mode: AuthPAT, Token: "resolver-test-token"},
		Retry:          &RetryConfig{MinWait: time.Millisecond, MaxWait: time.Millisecond, MaxRetries: 3},
		RequestTimeout: 5 * time.Second, Telemetry: &TelemetryConfig{Enabled: &disabled},
		TLSSkipVerify: true, ProxyResolver: resolver,
	})
}

func serverOrigin(server *httptest.Server) string { return server.URL + "/" }

func waitForLiveResolvers(t *testing.T, want int64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for liveProxyResolvers.Load() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	require.Equal(t, want, liveProxyResolvers.Load(), "every resolver cgo.Handle must be released by the kernel")
}

func TestKernelProxyResolverTrampoline(t *testing.T) {
	t.Run("direct answer connects to the warehouse", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, 0)
		r := &countingResolver{answer: func(string) ProxyAnswer { return ProxyAnswer{Route: ProxyDirect} }}
		be := resolverTestBackend(server, r.resolve)
		require.NoError(t, be.OpenSession(context.Background()))
		assert.Equal(t, int32(1), creates.Load())
		asked := r.asked()
		require.NotEmpty(t, asked)
		for _, d := range asked {
			assert.Equal(t, serverOrigin(server), d, "the kernel asks with scheme://host:port/")
		}
		require.NoError(t, be.CloseSession(context.Background()))
	})

	t.Run("refusal fails without connecting or retrying", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, 0)
		r := &countingResolver{answer: func(string) ProxyAnswer {
			return ProxyAnswer{Route: ProxyRefused, Reason: "test refusal\r\nreason"}
		}}
		err := resolverTestBackend(server, r.resolve).OpenSession(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "the proxy resolver refused "+strings.TrimSuffix(server.URL, "/"))
		assert.Contains(t, err.Error(), "test refusal  reason", "the reason reaches the error, CR/LF replaced")
		assert.Equal(t, int32(0), creates.Load(), "nothing reaches the warehouse")
		assert.Len(t, r.asked(), 1, "a refusal is not retried (MaxRetries 3)")
	})

	t.Run("proxy answer with credentials goes only to the proxy", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, 0)
		proxy := newRecordingProxy(t)
		r := &countingResolver{answer: func(string) ProxyAnswer {
			return ProxyAnswer{Route: ProxyVia, URL: "http://user:fake-pass@" + proxy.addr} //nolint:gosec // G101: test literal
		}}
		err := resolverTestBackend(server, r.resolve).OpenSession(context.Background())
		require.Error(t, err, "the recording proxy answers 403")
		assert.NotContains(t, err.Error(), "fake-pass")
		assert.Equal(t, int32(0), creates.Load())
		targets, auth := proxy.seen()
		require.NotEmpty(t, targets)
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:fake-pass"))
		for i, target := range targets {
			assert.Equal(t, "CONNECT "+strings.TrimPrefix(server.URL, "https://"), target)
			assert.Equal(t, want, auth[i], "credentials from the answer are sent on CONNECT")
		}
	})

	t.Run("unusable proxy answer is refused", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, 0)
		proxy := newRecordingProxy(t)
		r := &countingResolver{answer: func(string) ProxyAnswer {
			return ProxyAnswer{Route: ProxyVia, URL: "ftp://" + proxy.addr}
		}}
		err := resolverTestBackend(server, r.resolve).OpenSession(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "the proxy resolver refused")
		assert.Equal(t, int32(0), creates.Load())
		targets, _ := proxy.seen()
		assert.Empty(t, targets)
	})

	t.Run("concurrent callbacks from several sessions", func(t *testing.T) {
		server, creates := newCallbackTestServer(t, 0)
		var calls atomic.Int32
		resolver := func(string) ProxyAnswer { calls.Add(1); return ProxyAnswer{Route: ProxyDirect} }
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				be := resolverTestBackend(server, resolver)
				if err := be.OpenSession(context.Background()); err != nil {
					errs <- err
					return
				}
				errs <- be.CloseSession(context.Background())
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			assert.NoError(t, err)
		}
		assert.Equal(t, int32(4), creates.Load())
		assert.GreaterOrEqual(t, calls.Load(), int32(4))
	})
}

func TestKernelProxyResolverPanicRefuses(t *testing.T) {
	server, creates := newCallbackTestServer(t, 0)
	var calls atomic.Int32
	err := resolverTestBackend(server, func(string) ProxyAnswer {
		calls.Add(1)
		panic("resolver exploded with http://user:fake-pass@proxy.internal")
	}).OpenSession(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "panicked (panic value of type string)")
	assert.NotContains(t, err.Error(), "exploded")
	assert.NotContains(t, err.Error(), "fake-pass")
	assert.Equal(t, int32(0), creates.Load())
	assert.Equal(t, int32(1), calls.Load(), "a refusal is not retried")
}

func TestKernelProxyResolverReleaseOnce(t *testing.T) {
	direct := func(string) ProxyAnswer { return ProxyAnswer{Route: ProxyDirect} }

	t.Run("after the session is closed", func(t *testing.T) {
		server, _ := newCallbackTestServer(t, 0)
		before := liveProxyResolvers.Load()
		be := resolverTestBackend(server, direct)
		require.NoError(t, be.OpenSession(context.Background()))
		require.Equal(t, before+1, liveProxyResolvers.Load())
		require.NoError(t, be.CloseSession(context.Background()))
		waitForLiveResolvers(t, before)
	})

	t.Run("after a failed open", func(t *testing.T) {
		server, _ := newCallbackTestServer(t, 0)
		before := liveProxyResolvers.Load()
		err := resolverTestBackend(server, func(string) ProxyAnswer { return ProxyAnswer{Route: ProxyRefused} }).
			OpenSession(context.Background())
		require.Error(t, err)
		waitForLiveResolvers(t, before)
	})

	t.Run("config freed without opening", func(t *testing.T) {
		before := liveProxyResolvers.Load()
		require.NoError(t, trySetProxy(Config{ProxyResolver: direct}))
		waitForLiveResolvers(t, before)
	})

	t.Run("each session gets its own handle", func(t *testing.T) {
		server, _ := newCallbackTestServer(t, 0)
		before := liveProxyResolvers.Load()
		a, b := resolverTestBackend(server, direct), resolverTestBackend(server, direct)
		require.NoError(t, a.OpenSession(context.Background()))
		require.NoError(t, b.OpenSession(context.Background()))
		require.Equal(t, before+2, liveProxyResolvers.Load())
		require.NoError(t, a.CloseSession(context.Background()))
		waitForLiveResolvers(t, before+1)
		require.NoError(t, b.CloseSession(context.Background()))
		waitForLiveResolvers(t, before)
	})
}
