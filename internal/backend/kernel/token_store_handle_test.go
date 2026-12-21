//go:build cgo && databricks_kernel

package kernel

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenstore"
)

// handleTestStore returns one seeded token and discards saves.
type handleTestStore struct{ seed *oauth2.Token }

func (s handleTestStore) Load(context.Context, tokenstore.TokenKey) (*oauth2.Token, error) {
	return s.seed, nil
}

func (s handleTestStore) Save(context.Context, tokenstore.TokenKey, *oauth2.Token) error {
	return nil
}

// newTokenStoreOIDCServer serves discovery, a refresh grant and session creation.
func newTokenStoreOIDCServer(t *testing.T) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/oidc/.well-known/oauth-authorization-server":
			_, _ = fmt.Fprintf(w, `{"authorization_endpoint":%q,"token_endpoint":%q}`,
				srv.URL+"/oidc/v1/authorize", srv.URL+"/oidc/v1/token")
		case r.URL.Path == "/oidc/v1/token":
			_, _ = fmt.Fprint(w, `{"access_token":"new-access","token_type":"Bearer","expires_in":3600,"refresh_token":"new-refresh"}`)
		case strings.HasSuffix(r.URL.Path, "/sessions"):
			_, _ = fmt.Fprint(w, `{"session_id":"handle-session"}`)
		default:
			_, _ = fmt.Fprint(w, `{}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func tokenStoreBackend(host string, store tokenstore.TokenStore) *KernelBackend {
	enabled := false
	return New(Config{
		Host: host, HTTPPath: "/sql/1.0/warehouses/auth",
		Auth: Auth{Mode: AuthU2M, ClientID: "databricks-sql-connector",
			Scopes: []string{"offline_access", "sql"}},
		TLSSkipVerify: true, RequestTimeout: 5 * time.Second,
		Retry:      &RetryConfig{MinWait: time.Millisecond, MaxWait: time.Millisecond, MaxRetries: 0},
		Telemetry:  &TelemetryConfig{Enabled: &enabled},
		TokenStore: store,
	})
}

func expiredSeed() *oauth2.Token {
	return &oauth2.Token{AccessToken: "old", TokenType: "Bearer", RefreshToken: "old-refresh",
		Expiry: time.Now().Add(-time.Hour)}
}

// The store handle is freed exactly once, when the session is closed and dropped.
func TestTokenStoreHandleIsReleasedAfterClose(t *testing.T) {
	srv := newTokenStoreOIDCServer(t)
	before := tokenStoreHandles.Load()

	k := tokenStoreBackend(srv.URL, handleTestStore{seed: expiredSeed()})
	require.NoError(t, k.OpenSession(context.Background()))
	require.Equal(t, before+1, tokenStoreHandles.Load(), "one handle while the session is open")
	require.NoError(t, k.CloseSession(context.Background()))
	require.Eventually(t, func() bool { return tokenStoreHandles.Load() == before },
		5*time.Second, 10*time.Millisecond, "handle released after close")
}

// A failed open still consumes the config, so the handle is freed too.
func TestTokenStoreHandleIsReleasedAfterOpenFailure(t *testing.T) {
	before := tokenStoreHandles.Load()
	// Nothing listens on port 1, so OIDC discovery fails and the open fails.
	k := tokenStoreBackend("https://127.0.0.1:1", handleTestStore{seed: expiredSeed()})
	require.Error(t, k.OpenSession(context.Background()))
	require.Eventually(t, func() bool { return tokenStoreHandles.Load() == before },
		5*time.Second, 10*time.Millisecond, "handle released after a failed open")
}
