package kernel

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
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

// codex:R1 (repair 3): the transport fails on a redirect hop to a presigned URL
// and its error names only that hop's query or signature, never the original
// URL's. The recorded hop URL is redaction context, so neither leaks.
func TestHTTPBridgeRedirectHopErrorRedacted(t *testing.T) {
	const hop = "https://signed.invalid/chunk/0?X-Amz-Signature=hop-signature-123&X-Amz-Credential=hop-credential"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, hop, http.StatusFound)
	}))
	defer server.Close()

	for name, fail := range map[string]func(*http.Request) error{
		"query only": func(r *http.Request) error { return fmt.Errorf("rejected %s", r.URL.RawQuery) },
		"signature only": func(r *http.Request) error {
			return fmt.Errorf("bad signature %s", r.URL.Query().Get("X-Amz-Signature"))
		},
		"credential only": func(r *http.Request) error {
			return fmt.Errorf("bad credential %s", r.URL.Query().Get("X-Amz-Credential"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			var hops atomic.Int32
			transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "signed.invalid" {
					hops.Add(1)
					return nil, fail(r)
				}
				return http.DefaultTransport.RoundTrip(r)
			})
			_, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: server.URL + "/start?page=1", Timeout: 10 * time.Second})
			require.NotNil(t, herr)
			assert.Equal(t, int32(1), hops.Load(), "the redirect reached the signed hop")
			assert.Contains(t, herr.Message, redactedText)
			assert.NotContains(t, herr.Message, "hop-signature")
			assert.NotContains(t, herr.Message, "hop-credential")
		})
	}

	t.Run("body read error on the redirected response", func(t *testing.T) {
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "signed.invalid" {
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r,
					Body: io.NopCloser(&failingReader{err: fmt.Errorf("reset reading %s", r.URL.Query().Get("X-Amz-Signature"))})}, nil
			}
			return http.DefaultTransport.RoundTrip(r)
		})
		_, herr := newHTTPBridge(transport).do(hostRequest{Method: http.MethodGet, URL: server.URL + "/start", Timeout: 10 * time.Second})
		require.NotNil(t, herr)
		assert.Contains(t, herr.Message, "reset reading "+redactedText)
		assert.NotContains(t, herr.Message, "hop-signature")
	})

	t.Run("default redirect limit is kept", func(t *testing.T) {
		loop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/again", http.StatusFound)
		}))
		defer loop.Close()
		_, herr := newHTTPBridge(http.DefaultTransport).do(hostRequest{Method: http.MethodGet, URL: loop.URL, Timeout: 10 * time.Second})
		require.NotNil(t, herr)
		assert.Contains(t, herr.Message, "stopped after 10 redirects")
	})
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
		assert.Contains(t, herr.Message, "gzip")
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
		name      string
		transport http.RoundTripper
		url       string
		kind      hostErrorKind
		contains  string
	}{
		{"connection refused is connect", http.DefaultTransport, closedURL, hostErrorConnect, "refused"},
		{"dial timeout is connect", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: timeoutError{}}
		}), presigned, hostErrorConnect, "dial"},
		{"unknown host is permanent", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.DNSError{Err: "no such host", Name: "storage.invalid", IsNotFound: true}
		}), presigned, hostErrorPermanent, "no such host"},
		{"temporary DNS failure is connect", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.DNSError{Err: "server misbehaving", Name: "storage.invalid", IsTemporary: true}
		}), presigned, hostErrorConnect, "server misbehaving"},
		{"proxy rejecting the credentials is permanent", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("Proxy Authentication Required")}
		}), presigned, hostErrorPermanent, "Proxy Authentication Required"},
		{"proxy that cannot be reached is connect", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("connection refused")}
		}), presigned, hostErrorConnect, "connection refused"},
		{"unknown CA is tls", http.DefaultTransport, tlsServer.URL, hostErrorTLS, "certificate"},
		{"read timeout is timeout", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}
		}), presigned, hostErrorTimeout, "read"},
		{"plain error is other", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("probe: always fails")
		}), presigned, hostErrorOther, "probe: always fails"},
		// codex:R1: a transport's own error text that repeats the presigned URL, its
		// query or a signature alone must not carry them across the C ABI.
		{"wrapped error with the full URL", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("proxy refused %s: %w", r.URL, errors.New("403"))
		}), presigned, hostErrorOther, "proxy refused https://storage.invalid/chunk/0"},
		{"url.Error inside url.Error", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, &url.Error{Op: "Get", URL: r.URL.String(), Err: errors.New("upstream reset")}
		}), presigned, hostErrorOther, "upstream reset"},
		{"query only", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("rejected query %s", r.URL.RawQuery)
		}), presigned, hostErrorOther, "rejected query <redacted>"},
		{"signature value alone, decoded", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("bad signature %q", r.URL.Query().Get("X-Amz-Signature"))
		}), presigned, hostErrorOther, "bad signature"},
		{"another URL in the text", roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("redirected to https://user:secret-pw@other.invalid/x?token=secret-token#secret")
		}), presigned, hostErrorOther, "redirected to https://other.invalid/x"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, herr := newHTTPBridge(tc.transport).do(hostRequest{Method: http.MethodGet, URL: tc.url, Timeout: 10 * time.Second})
			require.NotNil(t, herr)
			assert.Equal(t, tc.kind, herr.Kind, herr.Message)
			assert.Contains(t, herr.Message, tc.contains)
			assert.NotContains(t, herr.Message, "secret", "the URL query must not reach error text")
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
	assert.Contains(t, herr.Message, "refused a redirect from https to http")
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
		assert.Contains(t, herr.Message, "refused")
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

// codex:R9: transport middleware that repeats the request in its error must not
// carry the request's credentials across the C ABI: auth headers (bearer token,
// Basic credentials), cookies, token-named headers and OAuth form values.
func TestHTTPBridgeRedactsRequestCredentials(t *testing.T) {
	//nolint:gosec // fake credentials the test must redact
	const (
		bearer        = "dapi-fake-bearer-token-0001"
		clientSecret  = "fake-oauth-client-secret-0002"
		refreshToken  = "fake/refresh+token=0003"
		basicPassword = "fake-basic-password-0004"
		cookieValue   = "fake-session-cookie-0005"
		spToken       = "fake-sp-management-token-0006"
	)
	basic := base64.StdEncoding.EncodeToString([]byte("proxy-user:" + basicPassword))
	body := url.Values{
		"grant_type": {"refresh_token"}, "client_id": {"app"},
		"client_secret": {clientSecret}, "refresh_token": {refreshToken},
	}.Encode()
	req := hostRequest{Method: http.MethodPost, URL: "https://idp.invalid/oidc/v1/token", Body: []byte(body), Timeout: 10 * time.Second,
		Header: [][2]string{
			{"Authorization", "Bearer " + bearer},
			{"Proxy-Authorization", "Basic " + basic},
			{"Cookie", "a=1; session=" + cookieValue},
			{"X-Databricks-Azure-SP-Management-Token", spToken},
			{"Content-Type", "application/x-www-form-urlencoded"},
		}}
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(sent))
		return nil, fmt.Errorf("middleware rejected headers %v body %s secret %s refresh %s basic %s",
			r.Header, sent, form.Get("client_secret"), form.Get("refresh_token"), basicPassword)
	})
	_, herr := newHTTPBridge(transport).do(req)
	require.NotNil(t, herr)
	assert.Equal(t, hostErrorOther, herr.Kind)
	assert.Contains(t, herr.Message, "middleware rejected headers")
	assert.Contains(t, herr.Message, redactedText)
	for _, secret := range []string{bearer, clientSecret, refreshToken, url.QueryEscape(refreshToken), basicPassword, basic, cookieValue, spToken} {
		assert.NotContains(t, herr.Message, secret)
	}

	// Without a form Content-Type the body (SQL statement JSON) is left alone;
	// the headers are still scrubbed.
	plain := hostRequest{Method: http.MethodPost, URL: "https://warehouse.invalid/api/2.0/sql/statements",
		Body: []byte(`{"statement":"SELECT 'visible-statement-text'"}`), Timeout: 10 * time.Second,
		Header: [][2]string{{"Authorization", "Bearer " + bearer}, {"Content-Type", "application/json"}}}
	_, herr = newHTTPBridge(transport).do(plain)
	require.NotNil(t, herr)
	assert.Contains(t, herr.Message, "visible-statement-text")
	assert.NotContains(t, herr.Message, bearer)
}

// codex:R9 (repair 6): known credentials shorter than minSecretLen are redacted
// too; only ambiguous values (query values, non-credential form fields) keep
// the length rule. A short cookie value does not garble the words around it.
func TestHTTPBridgeRedactsShortCredentials(t *testing.T) {
	//nolint:gosec // fake credentials the test must redact
	const (
		bearer        = "Qz7k"
		basicPassword = "pw9"
		clientSecret  = "s3c"
		refreshToken  = "r+t"
		verifier      = "v7f"
		cookieValue   = "c0k"
		spToken       = "sp1"
		urlPassword   = "u2p"
	)
	basic := base64.StdEncoding.EncodeToString([]byte("proxy-user:" + basicPassword))
	body := url.Values{
		"grant_type": {"refresh_token"}, "client_id": {"app"},
		"client_secret": {clientSecret}, "refresh_token": {refreshToken}, "code_verifier": {verifier},
	}.Encode()
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(sent))
		password, _ := r.URL.User.Password()
		return nil, fmt.Errorf("middleware rejected headers %v body %s; client_secret=%s refresh=%q verifier [%s] bearer %s basic %s cookie %s sp %s url-password %s",
			r.Header, sent, form.Get("client_secret"), form.Get("refresh_token"), form.Get("code_verifier"),
			bearer, basicPassword, cookieValue, spToken, password)
	})
	req := hostRequest{Method: http.MethodPost, URL: "https://user:" + urlPassword + "@idp.invalid/oidc/v1/token",
		Body: []byte(body), Timeout: 10 * time.Second,
		Header: [][2]string{
			{"Authorization", "Bearer " + bearer},
			{"Proxy-Authorization", "Basic " + basic},
			{"Cookie", "lang=en; session=" + cookieValue},
			{"X-Databricks-Azure-SP-Management-Token", spToken},
			{"Content-Type", "application/x-www-form-urlencoded"},
		}}
	_, herr := newHTTPBridge(transport).do(req)
	require.NotNil(t, herr)
	assert.Equal(t, hostErrorOther, herr.Kind)
	for _, secret := range []string{bearer, basicPassword, clientSecret, refreshToken, url.QueryEscape(refreshToken),
		verifier, cookieValue, spToken, urlPassword} {
		assert.NotContains(t, herr.Message, secret)
	}
	// Readable text survives: the cookie value "en" is replaced only where it
	// stands alone, and the short, non-credential client_id stays.
	assert.Contains(t, herr.Message, "middleware rejected headers")
	assert.Contains(t, herr.Message, "client_id=app")
	assert.Contains(t, herr.Message, "bearer "+redactedText+" basic "+redactedText)
}

func TestRedactSecretsShortKnownStandalone(t *testing.T) {
	s := secrets{known: []string{"ab"}, ambiguous: []string{"cd"}}
	assert.Equal(t, "tab cab <redacted> [<redacted>] k=<redacted>; cd", redactSecrets("tab cab ab [ab] k=ab; cd", s))
	assert.Equal(t, "<redacted> <redacted>", redactSecrets("abcdefgh12 abcdefgh", secrets{known: []string{"abcdefgh", "abcdefgh12"}}),
		"longest first, so a shorter secret does not split a longer one")
	assert.Equal(t, "<redacted> <redacted>", redactSecrets("abcdefgh red", secrets{known: []string{"abcdefgh", "red"}}),
		"a short secret does not match inside an earlier replacement")
	assert.Equal(t, "x <redacted>", redactSecrets("x ab", secrets{known: []string{"", "ab"}}), "an empty secret is ignored")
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
			assert.Contains(t, herr.Message, "remote error")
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

func TestSanitizeDiagnostic(t *testing.T) {
	const req = "https://user:pass-word-1@storage.invalid/chunk?X-Amz-Signature=abc%2Fdef123456&X-Amz-Expires=3600&page=1" //nolint:gosec // fake credentials the test must redact
	got := sanitizeDiagnostic(
		"GET https://storage.invalid/chunk?X-Amz-Signature=abc%2Fdef123456 failed; query X-Amz-Signature=abc%2Fdef123456&X-Amz-Expires=3600&page=1; "+
			"sig abc%2Fdef123456 / abc/def123456; pw pass-word-1; dial tcp 10.0.0.1:443; other http://h.invalid/p?k=v#f", req)
	for _, secret := range []string{"abc%2Fdef123456", "abc/def123456", "pass-word-1", "k=v", "#f"} {
		assert.NotContains(t, got, secret)
	}
	assert.Contains(t, got, "GET https://storage.invalid/chunk failed")
	assert.Contains(t, got, "dial tcp 10.0.0.1:443", "short values such as page=1 are not treated as secrets")
	assert.Contains(t, got, "other http://h.invalid/p")
	assert.Equal(t, "plain text", sanitizeDiagnostic("plain text", ""))
	// Every URL given is redaction context (the request and its redirect hops).
	assert.Equal(t, "a <redacted> b <redacted>",
		sanitizeDiagnostic("a first-secret-1 b hop-secret-2", "https://h.invalid/?s=first-secret-1", "https://hop.invalid/?s=hop-secret-2"))
}

func TestRedactURL(t *testing.T) {
	assert.Equal(t, "https://storage.example/bucket/chunk", redactURL("https://user:pw@storage.example/bucket/chunk?sig=secret#frag"))
	assert.Equal(t, "<invalid URL>", redactURL("https://bad host/%zz"))
}
