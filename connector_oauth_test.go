package dbsql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth"
	"github.com/databricks/databricks-sql-go/v2/auth/oauth/m2m"
	"github.com/databricks/databricks-sql-go/v2/auth/oauth/u2m"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWithTransportAppliesToOAuthM2M checks that OAuth discovery and token requests
// use the connector's WithTransport, so a custom CA applies to them.
func TestWithTransportAppliesToOAuthM2M(t *testing.T) {
	const host = "test.cloud.databricks.com"
	const tokenURL = "https://" + host + "/oidc/v1/token"

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/databricks-config":
			_, _ = fmt.Fprintf(w, `{"oidc_endpoint":"https://%s/oidc"}`, host)
		case "/oidc/.well-known/openid-configuration":
			_, _ = fmt.Fprintf(w, `{"issuer":"https://%s/oidc","token_endpoint":%q}`, host, tokenURL)
		case "/oidc/v1/token":
			_, _ = fmt.Fprint(w, `{"access_token":"m2m-token","token_type":"Bearer","expires_in":3600}`)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.StartTLS()
	t.Cleanup(srv.Close)

	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}
	defaultTransport := &http.Transport{
		DialContext:     dial,
		TLSClientConfig: &tls.Config{ServerName: "example.com", MinVersion: tls.VersionTLS12},
	}
	originalDefault := http.DefaultTransport
	http.DefaultTransport = defaultTransport
	t.Cleanup(func() {
		http.DefaultTransport = originalDefault
		defaultTransport.CloseIdleConnections()
	})

	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	caller := &http.Transport{
		DialContext:     dial,
		TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS12}, //nolint:gosec // test server certificate
	}
	t.Cleanup(caller.CloseIdleConnections)

	c, err := NewConnector(WithServerHostname(host), WithHTTPPath("/query"),
		WithClientCredentials("client-id", "client-secret"), WithTransport(caller))
	require.NoError(t, err)

	request, err := http.NewRequest(http.MethodGet, "https://"+host+"/query", nil)
	require.NoError(t, err)
	require.NoError(t, c.(*connector).cfg.Authenticator.Authenticate(request))
	assert.Equal(t, "Bearer m2m-token", request.Header.Get("Authorization"))
}

type oauthTestTransport func(*http.Request) (*http.Response, error)

func (f oauthTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOAuthM2MWithoutTransportKeepsDefaultClient(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []ConnOption
	}{
		{name: "defaults"},
		{name: "skip TLS host verification", opts: []ConnOption{WithSkipTLSHostVerify()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := []ConnOption{WithServerHostname("test.cloud.databricks.com"), WithClientCredentials("id", "secret")}
			c, err := NewConnector(append(opts, tc.opts...)...)
			require.NoError(t, err)
			// The M2M implementation is private; inspect the client without exporting it.
			v := reflect.ValueOf(c.(*connector).cfg.Authenticator).Elem().FieldByName("httpClient")
			require.True(t, v.IsValid())
			assert.True(t, v.IsNil(), "OAuth must use the default client without WithTransport")
		})
	}
}

func TestConnectorsShareOAuthM2MState(t *testing.T) {
	const host = "test.cloud.databricks.com"
	var metadata, discovery, token, secondTransport atomic.Int32
	first := oauthTestTransport(func(r *http.Request) (*http.Response, error) {
		var body string
		switch r.URL.Path {
		case "/.well-known/databricks-config":
			metadata.Add(1)
			body = `{"oidc_endpoint":"https://` + host + `/oidc"}`
		case "/oidc/.well-known/openid-configuration":
			discovery.Add(1)
			body = `{"issuer":"https://` + host + `/oidc","token_endpoint":"https://` + host + `/oidc/v1/token"}`
		case "/oidc/v1/token":
			token.Add(1)
			body = `{"access_token":"shared-token","token_type":"Bearer","expires_in":3600}`
		default:
			return nil, fmt.Errorf("unexpected request: %s", r.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	})
	second := oauthTestTransport(func(r *http.Request) (*http.Response, error) {
		secondTransport.Add(1)
		return nil, fmt.Errorf("second transport must not be used")
	})
	authr := m2m.NewAuthenticator("id", "secret", host)
	c1, err := NewConnector(WithServerHostname(host), WithAuthenticator(authr), WithTransport(first))
	require.NoError(t, err)
	c2, err := NewConnector(WithServerHostname(host), WithAuthenticator(authr), WithTransport(second))
	require.NoError(t, err)
	require.Same(t, authr, c1.(*connector).cfg.Authenticator)
	require.Same(t, authr, c2.(*connector).cfg.Authenticator)
	for _, c := range []driver.Connector{c1, c2} {
		req, err := http.NewRequest(http.MethodGet, "https://"+host+"/query", nil)
		require.NoError(t, err)
		require.NoError(t, c.(*connector).cfg.Authenticator.Authenticate(req))
		assert.Equal(t, "Bearer shared-token", req.Header.Get("Authorization"))
	}
	assert.EqualValues(t, 1, metadata.Load())
	assert.EqualValues(t, 1, discovery.Load())
	assert.EqualValues(t, 1, token.Load())
	assert.Zero(t, secondTransport.Load())
}

func TestConnectorsShareOAuthU2MState(t *testing.T) {
	const host = "test.cloud.databricks.com"
	var firstHits, secondHits atomic.Int32
	first := oauthTestTransport(func(r *http.Request) (*http.Response, error) {
		firstHits.Add(1)
		return nil, fmt.Errorf("discovery unavailable")
	})
	second := oauthTestTransport(func(r *http.Request) (*http.Response, error) {
		secondHits.Add(1)
		return nil, fmt.Errorf("second transport must not be used")
	})
	authr, err := u2m.NewAuthenticator(host, 0)
	require.NoError(t, err)
	c1, err := NewConnector(WithServerHostname(host), WithAuthenticator(authr), WithTransport(first))
	require.NoError(t, err)
	c2, err := NewConnector(WithServerHostname(host), WithAuthenticator(authr), WithTransport(second))
	require.NoError(t, err)
	require.Same(t, authr, c1.(*connector).cfg.Authenticator)
	require.Same(t, authr, c2.(*connector).cfg.Authenticator)
	for _, c := range []driver.Connector{c1, c2} {
		req, err := http.NewRequest(http.MethodGet, "https://"+host+"/query", nil)
		require.NoError(t, err)
		assert.ErrorContains(t, c.(*connector).cfg.Authenticator.Authenticate(req), "discovery unavailable")
	}
	assert.Positive(t, firstHits.Load())
	assert.Zero(t, secondHits.Load())
}

func TestOAuthAuthenticatorsRemainCompatibleWithKernel(t *testing.T) {
	const host = "test.cloud.databricks.com"
	u, err := u2m.NewAuthenticator(host, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		auth auth.Authenticator
		mode kernel.AuthMode
	}{
		{"m2m", m2m.NewAuthenticator("id", "secret", host), kernel.AuthM2M},
		{"u2m", u, kernel.AuthU2M},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewConnector(WithServerHostname(host), WithHTTPPath("/sql/1.0/warehouses/test"), WithUseKernel(true), WithAuthenticator(tc.auth))
			require.NoError(t, err)
			a, err := validateKernelConfig(c.(*connector).cfg)
			require.NoError(t, err)
			assert.Equal(t, tc.mode, a.Mode)
			if tc.mode == kernel.AuthM2M {
				assert.Equal(t, "id", a.ClientID)
				assert.Equal(t, "secret", a.ClientSecret)
			}
			_, err = NewConnector(WithServerHostname(host), WithUseKernel(true), WithAuthenticator(tc.auth), WithTransport(http.DefaultTransport))
			require.NoError(t, err)
			v := reflect.ValueOf(tc.auth).Elem().FieldByName("httpClient")
			require.True(t, v.IsValid())
			assert.True(t, v.IsNil(), "kernel must not configure the Go OAuth client")
		})
	}
}

func TestOAuthWithHTTPClientReturnsDuringDiscovery(t *testing.T) {
	const host = "test.cloud.databricks.com"
	u, err := u2m.NewAuthenticator(host, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		auth auth.Authenticator
	}{
		{"m2m", m2m.NewAuthenticator("id", "secret", host)},
		{"u2m", u},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			tr := oauthTestTransport(func(*http.Request) (*http.Response, error) {
				once.Do(func() { close(started) })
				<-release
				return nil, fmt.Errorf("discovery unavailable")
			})
			configurable := tc.auth.(interface {
				WithHTTPClient(*http.Client) auth.Authenticator
			})
			configurable.WithHTTPClient(&http.Client{Transport: tr})
			req, err := http.NewRequest(http.MethodGet, "https://"+host+"/query", nil)
			require.NoError(t, err)
			authDone := make(chan struct{})
			go func() {
				_ = tc.auth.Authenticate(req)
				close(authDone)
			}()
			var configured <-chan struct{}
			t.Cleanup(func() {
				close(release)
				<-authDone
				if configured != nil {
					<-configured
				}
			})
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("discovery did not start")
			}
			done := make(chan struct{})
			configured = done
			go func() {
				configurable.WithHTTPClient(&http.Client{})
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("WithHTTPClient blocked while discovery was in progress")
			}
		})
	}
}

func TestOAuthSharedAuthenticatorConcurrentConfiguration(t *testing.T) {
	const host = "test.cloud.databricks.com"
	u, err := u2m.NewAuthenticator(host, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		auth auth.Authenticator
	}{
		{"m2m", m2m.NewAuthenticator("id", "secret", host)},
		{"u2m", u},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := oauthTestTransport(func(*http.Request) (*http.Response, error) {
				return nil, fmt.Errorf("discovery unavailable")
			})
			configurable := tc.auth.(interface {
				WithHTTPClient(*http.Client) auth.Authenticator
			})
			// Ensure discovery cannot reach the network whichever goroutine wins.
			configurable.WithHTTPClient(&http.Client{Transport: tr})
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(2)
				go func() {
					defer wg.Done()
					configurable.WithHTTPClient(&http.Client{Transport: tr})
				}()
				go func() {
					defer wg.Done()
					req, _ := http.NewRequest(http.MethodGet, "https://"+host+"/query", nil)
					_ = tc.auth.Authenticate(req)
				}()
			}
			wg.Wait()
		})
	}
}
