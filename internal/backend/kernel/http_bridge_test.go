package kernel

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These cover the pure-Go half of the WithTransport bridge under CGO_ENABLED=0;
// http_callback_test.go (kernel-tagged) runs the same bridge behind the kernel.

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func header(resp hostResponse, name string) []string {
	var values []string
	for _, h := range resp.Header {
		if strings.EqualFold(h[0], name) {
			values = append(values, h[1])
		}
	}
	return values
}

func TestHTTPBridgeForwardsRequestAndResponse(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotBody, gotHost string
	var gotHeader http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath, gotQuery, gotHost = r.Method, r.URL.Path, r.URL.RawQuery, r.Host
		gotHeader = r.Header.Clone()
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		w.Header().Add("X-Repeated", "a")
		w.Header().Add("X-Repeated", "b")
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error_code":"TEMPORARILY_UNAVAILABLE"}`)
	}))
	defer server.Close()

	var sawDeadline atomic.Bool
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		sawDeadline.Store(ok && time.Until(deadline) <= 30*time.Second)
		return http.DefaultTransport.RoundTrip(r)
	})
	resp, herr := newHTTPBridge(transport).do(hostRequest{
		Method:  http.MethodPost,
		URL:     server.URL + "/api/2.0/sql/statements?x=1",
		Header:  [][2]string{{"Authorization", "Bearer fake"}, {"User-Agent", "probe/1"}, {"X-Multi", "1"}, {"X-Multi", "2"}, {"Host", "override.example"}},
		Body:    []byte(`{"statement":"SELECT 1"}`),
		Timeout: 30 * time.Second,
	})
	require.Nil(t, herr)
	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "/api/2.0/sql/statements", gotPath)
	assert.Equal(t, "x=1", gotQuery)
	assert.Equal(t, "override.example", gotHost, "a Host header sets the request host")
	assert.Equal(t, `{"statement":"SELECT 1"}`, gotBody)
	assert.Equal(t, "Bearer fake", gotHeader.Get("Authorization"))
	assert.Equal(t, "probe/1", gotHeader.Get("User-Agent"))
	assert.Equal(t, []string{"1", "2"}, gotHeader.Values("X-Multi"))
	assert.True(t, sawDeadline.Load(), "the kernel's timeout must be the request context deadline")

	assert.Equal(t, http.StatusTooManyRequests, resp.Status)
	assert.Equal(t, []string{"a", "b"}, header(resp, "X-Repeated"))
	assert.Equal(t, []string{"7"}, header(resp, "Retry-After"))
	assert.Equal(t, `{"error_code":"TEMPORARILY_UNAVAILABLE"}`, string(resp.Body))
}

func TestHTTPBridgeDeadline(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	defer close(release)

	start := time.Now()
	_, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodGet, URL: server.URL, Timeout: 100 * time.Millisecond})
	require.NotNil(t, herr)
	assert.Equal(t, hostErrorTimeout, herr.Kind, herr.Message)
	assert.Less(t, time.Since(start), 5*time.Second, "the request must end at the kernel's deadline")
}

func TestHTTPBridgeRedirects(t *testing.T) {
	t.Run("307 resends the body", func(t *testing.T) {
		var final atomic.Value
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/start" {
				http.Redirect(w, r, "/final", http.StatusTemporaryRedirect)
				return
			}
			body, _ := io.ReadAll(r.Body)
			final.Store(r.Method + " " + string(body))
		}))
		defer server.Close()
		resp, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodPost, URL: server.URL + "/start", Body: []byte("payload"), Timeout: 10 * time.Second})
		require.Nil(t, herr)
		assert.Equal(t, http.StatusOK, resp.Status)
		assert.Equal(t, "POST payload", final.Load())
	})

	t.Run("cross-host redirect drops Authorization", func(t *testing.T) {
		var gotAuth atomic.Value
		other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth.Store(r.Header.Get("Authorization"))
		}))
		defer other.Close()
		// "localhost" and "127.0.0.1" are different hosts to http.Client.
		otherURL := strings.Replace(other.URL, "127.0.0.1", "localhost", 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, otherURL, http.StatusFound)
		}))
		defer server.Close()
		_, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodGet, URL: server.URL, Header: [][2]string{{"Authorization", "Bearer fake"}}, Timeout: 10 * time.Second})
		require.Nil(t, herr)
		assert.Equal(t, "", gotAuth.Load(), "http.Client must not forward Authorization to another host")
	})
}

func TestHTTPBridgeRedirectLimit(t *testing.T) {
	loop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/again", http.StatusFound)
	}))
	defer loop.Close()
	_, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodGet, URL: loop.URL, Timeout: 10 * time.Second})
	require.NotNil(t, herr)
	assert.Equal(t, "GET "+redactURL(loop.URL)+": request failed", herr.Message)
}

type failingReader struct{ err error }

func (f *failingReader) Read([]byte) (int, error) { return 0, f.err }

func gzipBytes(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write([]byte(s))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func TestHTTPBridgeContentEncoding(t *testing.T) {
	t.Run("net/http decodes gzip it negotiated", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "gzip", r.Header.Get("Accept-Encoding"), "net/http asks for gzip when the kernel does not")
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(gzipBytes(t, `{"ok":true}`))
		}))
		defer server.Close()
		resp, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodGet, URL: server.URL, Timeout: 10 * time.Second})
		require.Nil(t, herr)
		assert.Equal(t, `{"ok":true}`, string(resp.Body))
		assert.Empty(t, header(resp, "Content-Encoding"))
	})

	t.Run("gzip body from a transport is decoded", func(t *testing.T) {
		body := gzipBytes(t, `{"ok":true}`)
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{
				"Content-Encoding": {"gzip"}, "Content-Length": {"99"}, "Content-Type": {"application/json"},
			}, Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
		})
		resp, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: "https://warehouse.invalid/x", Timeout: 10 * time.Second})
		require.Nil(t, herr)
		assert.Equal(t, `{"ok":true}`, string(resp.Body))
		assert.Empty(t, header(resp, "Content-Encoding"))
		assert.Empty(t, header(resp, "Content-Length"), "the encoded length no longer applies")
		assert.Equal(t, []string{"application/json"}, header(resp, "Content-Type"))
	})

	t.Run("corrupt gzip is an error", func(t *testing.T) {
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Encoding": {"gzip"}},
				Body: io.NopCloser(strings.NewReader("not gzip")), Request: r}, nil
		})
		_, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: "https://warehouse.invalid/x", Timeout: 10 * time.Second})
		require.NotNil(t, herr)
		assert.Equal(t, hostErrorOther, herr.Kind)
		assert.Equal(t, "GET https://warehouse.invalid/x: request failed", herr.Message)
	})

	// codex:R5 (repair 3): decoding must not discard a malformed Content-Length;
	// it reaches the kernel (NUL as DEL), which rejects the response.
	t.Run("gzip keeps a malformed Content-Length for the kernel to reject", func(t *testing.T) {
		body := gzipBytes(t, `{"ok":true}`)
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{
				"Content-Encoding": {"gzip"}, "Content-Length": {"1\x002", "99"},
			}, Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
		})
		resp, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: "https://warehouse.invalid/x", Timeout: 10 * time.Second})
		require.Nil(t, herr)
		assert.Equal(t, `{"ok":true}`, string(resp.Body))
		assert.Empty(t, header(resp, "Content-Encoding"))
		assert.Equal(t, []string{"1\x7f2"}, header(resp, "Content-Length"), "only the valid, obsolete length is dropped")
		assert.False(t, validHeaderValue("1\x7f2"))
		assert.False(t, validHeaderValue("a\r\nb"))
		assert.True(t, validHeaderValue("a\tb c"))
	})

	t.Run("other encodings are passed to the kernel, which rejects them", func(t *testing.T) {
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Encoding": {"br"}},
				Body: io.NopCloser(strings.NewReader("raw")), Request: r}, nil
		})
		resp, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: "https://warehouse.invalid/x", Timeout: 10 * time.Second})
		require.Nil(t, herr)
		assert.Equal(t, []string{"br"}, header(resp, "Content-Encoding"))
		assert.Equal(t, "raw", string(resp.Body))
	})
}

func TestHTTPBridgeErrorKinds(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedURL := "http://" + closed.Addr().String() + "/refused"
	require.NoError(t, closed.Close())

	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer tlsServer.Close()

	presigned := "https://storage.invalid/chunk/0?X-Amz-Signature=secret-signature&X-Amz-Credential=secret"
	cases := []struct {
		name       string
		transport  http.RoundTripper
		url        string
		kind       hostErrorKind
		diagnostic string
	}{
		{"connection refused", http.DefaultTransport, closedURL, hostErrorConnect, "connection failed"},
		{"dial timeout", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: timeoutError{}}
		}), presigned, hostErrorConnect, "timeout"},
		{"unknown host is permanent", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.DNSError{Err: "no such host", Name: "storage.invalid", IsNotFound: true}
		}), presigned, hostErrorPermanent, "host not found"},
		{"temporary DNS failure is connect", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.DNSError{Err: "server misbehaving", Name: "storage.invalid", IsTemporary: true}
		}), presigned, hostErrorConnect, "DNS lookup failed"},
		{"proxy rejecting credentials is permanent", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("Proxy Authentication Required")}
		}), presigned, hostErrorPermanent, "proxy rejected credentials"},
		{"proxy cannot be reached is connect", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("connection refused")}
		}), presigned, hostErrorConnect, "proxy connection failed"},
		{"unknown CA is TLS", http.DefaultTransport, tlsServer.URL, hostErrorTLS, "TLS failure"},
		{"read timeout is timeout", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}
		}), presigned, hostErrorTimeout, "timeout"},
		{"plain error is other", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("probe: always fails")
		}), presigned, hostErrorOther, "request failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, herr := newHTTPBridge(tc.transport).do(hostRequest{Method: http.MethodGet, URL: tc.url, Timeout: 10 * time.Second})
			require.NotNil(t, herr)
			assert.Equal(t, tc.kind, herr.Kind)
			assert.Equal(t, "GET "+redactURL(tc.url)+": "+tc.diagnostic, herr.Message)
		})
	}
}

// A response with Content-Encoding: gzip and no body (a 204, or Content-Length:
// 0) has nothing to decode; Thrift reads it as an empty body too.
func TestHTTPBridgeEmptyGzipBody(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNoContent, Request: r, Body: http.NoBody,
			Header: http.Header{"Content-Encoding": {"gzip"}, "Content-Length": {"0"}, "X-Kept": {"yes"}}}, nil
	})
	resp, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodDelete, URL: "https://warehouse.invalid/x", Timeout: 10 * time.Second})
	require.Nil(t, herr)
	assert.Equal(t, http.StatusNoContent, resp.Status)
	assert.Empty(t, resp.Body)
	assert.Equal(t, [][2]string{{"X-Kept", "yes"}}, resp.Header, "the encoding headers are dropped, others kept")
}

// A redirect that leaves HTTPS is refused: net/http would keep the
// Authorization header on a same-host redirect to plain HTTP.
func TestHTTPBridgeRefusesHTTPSDowngrade(t *testing.T) {
	var plainRequests atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { plainRequests.Add(1) }))
	defer plain.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/downgraded", http.StatusFound)
	}))
	defer secure.Close()

	_, herr := newHTTPBridge(secure.Client().Transport).do(hostRequest{Method: http.MethodGet, URL: secure.URL + "/start",
		Header: [][2]string{{"Authorization", "Bearer secret-token"}}, Timeout: 10 * time.Second})
	require.NotNil(t, herr)
	assert.Equal(t, hostErrorOther, herr.Kind, herr.Message)
	assert.Equal(t, "GET "+redactURL(secure.URL+"/start")+": request failed", herr.Message)
	assert.Equal(t, int32(0), plainRequests.Load(), "the plain-HTTP server must not be contacted")

	// HTTPS to HTTPS and HTTP to HTTP redirects are still followed.
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer target.Close()
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/next", http.StatusFound)
	}))
	defer first.Close()
	resp, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodGet, URL: first.URL, Timeout: 10 * time.Second})
	require.Nil(t, herr)
	assert.Equal(t, "ok", string(resp.Body))
}

// codex:R7: connect means the original request never reached a server, and the
// kernel retries it even for a non-idempotent ExecuteStatement. Once a redirect
// hop answered the request, or its body was being read, a connection failure is
// other, which the kernel retries only for idempotent requests.
func TestHTTPBridgeConnectOnlyBeforeSend(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedURL := "http://" + closed.Addr().String() + "/redirected/statements"
	require.NoError(t, closed.Close())

	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		assert.Equal(t, http.MethodPost, r.Method)
		http.Redirect(w, r, closedURL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	execute := hostRequest{Method: http.MethodPost, URL: server.URL + "/api/2.0/sql/statements",
		Body: []byte(`{"statement":"INSERT INTO t VALUES (1)"}`), Timeout: 10 * time.Second}

	t.Run("dial failure on a redirect hop", func(t *testing.T) {
		posts.Store(0)
		_, herr := newHTTPBridge(http.DefaultTransport).do(execute)
		require.NotNil(t, herr)
		assert.Equal(t, hostErrorOther, herr.Kind, herr.Message)
		assert.Contains(t, herr.Message, "connection failed")
		assert.Equal(t, int32(1), posts.Load(), "the first hop received the POST")
	})

	t.Run("DNS failure on a redirect hop", func(t *testing.T) {
		posts.Store(0)
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/redirected/statements" {
				return nil, &net.DNSError{Err: "no such host", Name: "storage.invalid", IsNotFound: true}
			}
			return http.DefaultTransport.RoundTrip(r)
		})
		_, herr := newHTTPBridge(transport).do(execute)
		require.NotNil(t, herr)
		// Not connect, so the kernel does not resend the POST; an unknown host is
		// not retried at all.
		assert.Equal(t, hostErrorPermanent, herr.Kind, herr.Message)
		assert.Equal(t, int32(1), posts.Load())
	})

	t.Run("dial error while reading the body", func(t *testing.T) {
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r,
				Body: io.NopCloser(&failingReader{err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}})}, nil
		})
		_, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodPost, URL: "https://warehouse.invalid/api/2.0/sql/statements", Timeout: 10 * time.Second})
		require.NotNil(t, herr)
		assert.Equal(t, hostErrorOther, herr.Kind, herr.Message)
	})

	t.Run("dial failure before any response stays connect", func(t *testing.T) {
		_, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodPost, URL: closedURL, Timeout: 10 * time.Second})
		require.NotNil(t, herr)
		assert.Equal(t, hostErrorConnect, herr.Kind, herr.Message)
	})
}

func TestHTTPBridgeDoesNotForwardTransportErrorText(t *testing.T) {
	//nolint:gosec // fake credentials used to verify fixed error messages
	const (
		bearer    = "dapi-fake-bearer-token-0001"
		basic     = "Basic cHJveHktdXNlcjpwYXNzd29yZA=="
		signature = "fake-presigned-signature-0002"
	)
	requestURL := "https://storage.invalid/chunk/0?X-Amz-Signature=" + signature
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("request failed for %s with %s and %s",
			r.URL, r.Header.Get("Authorization"), r.Header.Get("Proxy-Authorization"))
	})
	_, herr := newHTTPBridge(transport).do(hostRequest{
		Method: http.MethodGet,
		URL:    requestURL,
		Header: [][2]string{
			{"Authorization", "Bearer " + bearer},
			{"Proxy-Authorization", basic},
		},
		Timeout: 10 * time.Second,
	})
	require.NotNil(t, herr)
	assert.Equal(t, "GET https://storage.invalid/chunk/0: request failed", herr.Message)
	for _, secret := range []string{bearer, basic, signature, "X-Amz-Signature", "Bearer", "Basic"} {
		assert.NotContains(t, herr.Message, secret)
	}
}

// codex:R10: a TLS alert from the server (an mTLS server rejecting a client
// without a certificate) is tls, which the kernel never retries, under TLS 1.2
// (alert during the handshake) and TLS 1.3 (alert after the client's Finished,
// on the first read). The client trusts the server; only the client
// certificate is missing.
func TestHTTPBridgePeerTLSAlertIsTLS(t *testing.T) {
	for name, maxVersion := range map[string]uint16{"TLS 1.2": tls.VersionTLS12, "TLS 1.3": tls.VersionTLS13} {
		t.Run(name, func(t *testing.T) {
			var served atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served.Add(1) }))
			server.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, MaxVersion: maxVersion, MinVersion: tls.VersionTLS12}
			server.StartTLS()
			defer server.Close()

			_, herr := newHTTPBridge(server.Client().Transport).do(hostRequest{Method: http.MethodPost,
				URL: server.URL + "/api/2.0/sql/sessions", Body: []byte(`{}`), Timeout: 10 * time.Second})
			require.NotNil(t, herr)
			assert.Equal(t, hostErrorTLS, herr.Kind, herr.Message)
			assert.Contains(t, herr.Message, "TLS failure")
			assert.Equal(t, int32(0), served.Load())
		})
	}

	// Ordinary socket errors are not TLS errors.
	for name, err := range map[string]error{
		"connection reset":                    &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET},
		"remote error without a TLS alert":    &net.OpError{Op: "remote error", Net: "tcp", Err: errors.New("peer said no")},
		"wrapped reset after the handshake":   fmt.Errorf("net/http: HTTP/1.x transport connection broken: %w", &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}),
		"TLS alert text in a non-alert error": errors.New("remote error: tls: certificate required"),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, hostErrorOther, transportErrorKind(err))
		})
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

type panicBody struct{}

func (panicBody) Read([]byte) (int, error) { panic("body exploded") }
func (panicBody) Close() error             { return nil }

func TestHTTPBridgeRecoversPanics(t *testing.T) {
	presigned := "https://storage.invalid/chunk/0?sig=secret-signature"
	for name, transport := range map[string]http.RoundTripper{
		"RoundTrip": roundTripFunc(func(*http.Request) (*http.Response, error) { panic("transport exploded") }),
		"body Read": roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: panicBody{}, Request: r}, nil
		}),
		// codex:R1: the panic value is arbitrary; here it holds the presigned URL.
		"payload with the URL": roundTripFunc(func(r *http.Request) (*http.Response, error) {
			panic(fmt.Sprintf("transport exploded on %s (sig %s)", r.URL, r.URL.Query().Get("sig")))
		}),
		"error payload": roundTripFunc(func(r *http.Request) (*http.Response, error) {
			panic(fmt.Errorf("transport exploded: %s", r.URL.RawQuery))
		}),
	} {
		t.Run(name, func(t *testing.T) {
			_, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: presigned, Timeout: time.Second})
			require.NotNil(t, herr)
			assert.Equal(t, hostErrorOther, herr.Kind)
			assert.Contains(t, herr.Message, "panicked (panic value of type")
			assert.NotContains(t, herr.Message, "exploded", "the panic value is not printed")
			assert.NotContains(t, herr.Message, "secret")
		})
	}
}

// codex:R5: a NUL cannot cross the C ABI; it reaches the kernel as DEL, which
// the kernel rejects as an invalid response (no retry). The bridge itself does
// not fail the attempt, which would make it retryable.
func TestHTTPBridgeNULHeaderBecomesInvalidHeader(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"X-Bad": {"a\x00b"}, "X-N\x00me": {"v"}},
			Body: http.NoBody, Request: r}, nil
	})
	resp, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: "https://warehouse.invalid/x", Timeout: time.Second})
	require.Nil(t, herr)
	assert.Equal(t, []string{"a\x7fb"}, header(resp, "X-Bad"))
	assert.Equal(t, []string{"v"}, header(resp, "X-N\x7fme"))
	for _, h := range resp.Header {
		assert.NotContains(t, h[0]+h[1], "\x00")
	}
}

func TestRedactURL(t *testing.T) {
	assert.Equal(t, "https://storage.example/bucket/chunk", redactURL("https://user:pw@storage.example/bucket/chunk?sig=secret#frag"))
	assert.Equal(t, "<invalid URL>", redactURL("https://bad host/%zz"))
}
