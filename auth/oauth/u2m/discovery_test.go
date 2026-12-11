package u2m

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"golang.org/x/oauth2"
)

// TestAuthenticatorDiscoveryUsesWithHTTPClient checks that U2M discovery runs with
// the client supplied by WithHTTPClient. NewAuthenticator must not contact the host,
// because the caller's client is only known after the connector options are applied.
func TestAuthenticatorDiscoveryUsesWithHTTPClient(t *testing.T) {
	const host = "test.cloud.databricks.com"
	const tokenURL = "https://" + host + "/oidc/v1/token"

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/databricks-config":
			_, _ = fmt.Fprintf(w, `{"oidc_endpoint":"https://%s/oidc"}`, host)
		case "/oidc/.well-known/openid-configuration":
			_, _ = fmt.Fprintf(w, `{"issuer":"https://%s/oidc","authorization_endpoint":"https://%s/oidc/v1/authorize","token_endpoint":%q}`,
				host, host, tokenURL)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.StartTLS()
	t.Cleanup(srv.Close)

	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	}
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	caller := &http.Transport{
		DialContext:     dial,
		TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "example.com", MinVersion: tls.VersionTLS12}, //nolint:gosec // test server certificate
	}
	t.Cleanup(caller.CloseIdleConnections)

	authr, err := NewAuthenticator(host, 0)
	if err != nil {
		t.Fatalf("NewAuthenticator performed discovery eagerly: %v", err)
	}
	client := &http.Client{Transport: caller}
	configured := authr.(*u2mAuthenticator).WithHTTPClient(client).(*u2mAuthenticator)

	tsp, err := configured.newTokenSourceProvider()
	if err != nil {
		t.Fatalf("discovery with WithHTTPClient: %v", err)
	}
	if got := tsp.ctx.Value(oauth2.HTTPClient); got != client {
		t.Fatalf("token context HTTP client = %v, want supplied client", got)
	}
	if got := tsp.config.Endpoint.TokenURL; got != tokenURL {
		t.Fatalf("TokenURL = %q, want %q", got, tokenURL)
	}
}

func TestWithHTTPClientPreservesExistingU2MState(t *testing.T) {
	authr, err := NewAuthenticator("test.cloud.databricks.com", 0)
	if err != nil {
		t.Fatal(err)
	}
	c := authr.(*u2mAuthenticator)
	first := &http.Client{}
	second := &http.Client{}
	if got := c.WithHTTPClient(first); got != c {
		t.Fatal("WithHTTPClient returned a different authenticator")
	}
	c.discoveryStarted = true
	c.tsp = &tokenSourceProvider{}
	c.tokenSource = oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "existing-token", TokenType: "Bearer"})
	if got := c.WithHTTPClient(second); got != c {
		t.Fatal("WithHTTPClient discarded shared state")
	}
	if c.httpClient != first || c.tsp == nil {
		t.Fatal("WithHTTPClient replaced the client or token source provider")
	}
	for i := 0; i < 2; i++ {
		req, err := http.NewRequest(http.MethodGet, "https://test.cloud.databricks.com/query", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Authenticate(req); err != nil {
			t.Fatal(err)
		}
		if got := req.Header.Get("Authorization"); got != "Bearer existing-token" {
			t.Fatalf("Authorization = %q", got)
		}
	}

	// An authenticator already used with the default client cannot switch clients.
	used := &u2mAuthenticator{discoveryStarted: true}
	used.WithHTTPClient(first)
	if used.httpClient != nil {
		t.Fatal("configured a client after discovery started")
	}
}
