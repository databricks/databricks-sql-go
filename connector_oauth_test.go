package dbsql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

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
			fmt.Fprintf(w, `{"oidc_endpoint":"https://%s/oidc"}`, host)
		case "/oidc/.well-known/openid-configuration":
			fmt.Fprintf(w, `{"issuer":"https://%s/oidc","token_endpoint":%q}`, host, tokenURL)
		case "/oidc/v1/token":
			fmt.Fprint(w, `{"access_token":"m2m-token","token_type":"Bearer","expires_in":3600}`)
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
