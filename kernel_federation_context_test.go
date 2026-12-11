//go:build cgo && databricks_kernel

package dbsql

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenprovider"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/databricks/databricks-sql-go/v2/internal/warehouse_cache"
	"github.com/stretchr/testify/require"
)

type federationObservation struct {
	assertionOK     bool
	grantOK         bool
	accountOK       bool
	clientID        string
	unauthenticated bool
}

type workspaceObservation struct {
	exchanged   bool
	replacement bool
}

func federationFixture(t *testing.T) (*httptest.Server, []byte, string, <-chan federationObservation, <-chan workspaceObservation) {
	t.Helper()
	// Synthetic, unsigned JWT fixture. Never print credential values in assertions.
	part := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	source := part(`{"alg":"none"}`) + "." + part(`{"iss":"https://external.invalid"}`) + ".signature"
	const exchanged = "synthetic-workspace-token"
	ca, caKey, caPEM := makeMTLSTestCA(t)
	cert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
	exchanges := make(chan federationObservation, 8)
	workspace := make(chan workspaceObservation, 8)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/oidc/v1/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			exchanges <- federationObservation{
				assertionOK:     r.Form.Get("assertion") == source,
				grantOK:         r.Form.Get("grant_type") == "urn:ietf:params:oauth:grant-type:jwt-bearer" && r.Form.Get("scope") == "sql",
				accountOK:       r.Form.Get("return_original_token_if_authenticated") == "true",
				clientID:        r.Form.Get("identity_federation_client_id"),
				unauthenticated: r.Header.Get("Authorization") == "",
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": exchanged, "token_type": "Bearer", "expires_in": 3600})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			workspace <- workspaceObservation{exchanged: r.Header.Get("Authorization") == "Bearer "+exchanged, replacement: r.Header.Get("Authorization") == "Bearer synthetic-replacement"}
			_, _ = io.WriteString(w, `{"session_id":"federation-session"}`)
		case r.Method == http.MethodDelete:
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert.tlsCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, caPEM, source, exchanges, workspace
}

func requireExchange(t *testing.T, exchanges <-chan federationObservation, workspace <-chan workspaceObservation, clientID string) {
	t.Helper()
	select {
	case got := <-exchanges:
		require.True(t, got.assertionOK, "base provider must supply the exchange assertion")
		require.True(t, got.grantOK)
		require.True(t, got.unauthenticated)
		require.Equal(t, clientID, got.clientID)
		require.Equal(t, clientID == "", got.accountOK)
	case <-time.After(3 * time.Second):
		t.Fatal("kernel federation exchange did not arrive")
	}
	select {
	case matched := <-workspace:
		require.True(t, matched.exchanged, "workspace must receive the exchanged token")
	case <-time.After(3 * time.Second):
		t.Fatal("workspace session request did not arrive")
	}
}

func TestKernelFederationWiring(t *testing.T) {
	for _, tc := range []struct {
		name            string
		clientID        string
		federationFirst bool
		replacement     string
	}{
		{name: "account federation first", federationFirst: true},
		{name: "SP host first", clientID: "test-client"},
		{name: "later token provider wins", replacement: "token"},
		{name: "later authenticator wins", replacement: "auth"},
		{name: "federation wins last", federationFirst: true, replacement: "before"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, ca, source, exchanges, workspace := federationFixture(t)
			provider := &countingFederationProvider{token: source}
			var fed ConnOption
			if tc.clientID == "" {
				fed = WithFederatedTokenProvider(provider)
			} else {
				fed = WithFederatedTokenProviderAndClientID(provider, tc.clientID)
			}
			host := WithServerHostname(srv.Listener.Addr().String())
			opts := []ConnOption{WithHTTPPath("/sql/1.0/warehouses/hermetic"), WithUseKernel(true), WithRetries(-1, 0, 0), WithKernelTrustedCerts(ca)}
			if tc.replacement == "before" {
				opts = append(opts, WithStaticToken("synthetic-replacement"))
			}
			if tc.federationFirst {
				opts = append(opts, fed, host)
			} else {
				opts = append(opts, host, fed)
			}
			if tc.replacement == "token" {
				opts = append(opts, WithTokenProvider(tokenprovider.NewStaticTokenProvider("synthetic-replacement")))
			} else if tc.replacement == "auth" {
				opts = append(opts, WithAuthenticator(kernelContextAuthenticator(func(r *http.Request) error {
					r.Header.Set("Authorization", "Bearer synthetic-replacement")
					return nil
				})))
			}
			c, err := NewConnector(opts...)
			require.NoError(t, err)
			require.Zero(t, provider.calls.Load(), "constructing the connector must not fetch a token")
			conn, err := c.Connect(context.Background())
			require.NoError(t, err)
			defer conn.Close()
			if tc.replacement == "token" || tc.replacement == "auth" {
				require.Zero(t, provider.calls.Load())
				select {
				case <-exchanges:
					t.Fatal("replaced federation must not exchange")
				default:
				}
				select {
				case got := <-workspace:
					require.True(t, got.replacement, "workspace must receive the later authenticator's token")
				case <-time.After(3 * time.Second):
					t.Fatal("workspace session request did not arrive")
				}
			} else {
				require.Positive(t, provider.calls.Load())
				requireExchange(t, exchanges, workspace, tc.clientID)
			}
		})
	}
}

func TestKernelFederationRecovery(t *testing.T) {
	defer warehouse_cache.ClearCache()
	srv, _, source, exchanges, workspace := federationFixture(t)
	provider := &countingFederationProvider{token: source}
	c, err := NewConnector(WithServerHostname(srv.Listener.Addr().String()),
		WithHTTPPath("/sql/1.0/warehouses/federation-recovery"), WithSkipTLSHostVerify(),
		WithFederatedTokenProviderAndClientID(provider, "test-client"), WithRetries(-1, 0, 0))
	require.NoError(t, err)
	cc := c.(*connector)
	cc.thriftBackendFactory = func(context.Context, *config.Config, *http.Client) (backend.Backend, error) {
		return &fakeThriftBackend{openSessionErr: dbsqlerr.ErrReydenThriftUnsupported}, nil
	}
	conn, err := c.Connect(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	requireExchange(t, exchanges, workspace, "test-client")
}
