//go:build cgo && databricks_kernel

package dbsql

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenstore"
)

// These tests open a real kernel session through the public connector with
// WithTokenStore. The kernel's U2M refresh runs against an httptest OIDC and
// token endpoint, so no browser opens. The stored token is expired and carries a
// refresh token, so the kernel refreshes it and saves the result back.

// oidcSEAServer serves OIDC discovery, the refresh grant for "old-refresh", and
// SEA session creation. Every other request gets an empty JSON object.
type oidcSEAServer struct {
	*httptest.Server
	mu        sync.Mutex
	refreshes int
}

func newOIDCSEAServer(t *testing.T) *oidcSEAServer {
	t.Helper()
	s := &oidcSEAServer{}
	s.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/oidc/.well-known/oauth-authorization-server":
			_, _ = fmt.Fprintf(w, `{"authorization_endpoint":%q,"token_endpoint":%q}`,
				s.URL+"/oidc/v1/authorize", s.URL+"/oidc/v1/token")
		case r.URL.Path == "/oidc/v1/token":
			_ = r.ParseForm()
			if r.PostForm.Get("grant_type") != "refresh_token" || r.PostForm.Get("refresh_token") != "old-refresh" {
				http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			s.refreshes++
			s.mu.Unlock()
			_, _ = fmt.Fprint(w, `{"access_token":"new-access","token_type":"Bearer","expires_in":3600,"refresh_token":"new-refresh"}`)
		case strings.HasSuffix(r.URL.Path, "/sessions"):
			_, _ = fmt.Fprint(w, `{"session_id":"u2m-session","warehouse_id":"test_wh"}`)
		default:
			_, _ = fmt.Fprint(w, `{}`)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *oidcSEAServer) refreshCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refreshes
}

// memTokenStore is an in-memory tokenstore.TokenStore that records every call.
// Its failure switches exercise the store-error paths the kernel must survive.
type memTokenStore struct {
	mu        sync.Mutex
	seed      *oauth2.Token
	loadKeys  []tokenstore.TokenKey
	saveKeys  []tokenstore.TokenKey
	saved     []*oauth2.Token
	saveErr   error
	savePanic bool
}

func (m *memTokenStore) Load(_ context.Context, key tokenstore.TokenKey) (*oauth2.Token, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loadKeys = append(m.loadKeys, key)
	return m.seed, nil
}

func loads(m *memTokenStore) []tokenstore.TokenKey { k, _ := m.calls(); return k }

func saves(m *memTokenStore) []*oauth2.Token { _, t := m.calls(); return t }

// calls returns copies of the recorded loads and saves. The kernel calls the
// store on its own threads, so reads take the lock too.
func (m *memTokenStore) calls() ([]tokenstore.TokenKey, []*oauth2.Token) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]tokenstore.TokenKey(nil), m.loadKeys...), append([]*oauth2.Token(nil), m.saved...)
}

func (m *memTokenStore) Save(_ context.Context, key tokenstore.TokenKey, tok *oauth2.Token) error {
	m.mu.Lock()
	m.saveKeys = append(m.saveKeys, key)
	m.saved = append(m.saved, tok)
	m.mu.Unlock()
	if m.savePanic {
		panic("store exploded")
	}
	return m.saveErr
}

// expiredStoredToken is the token a previous session would have saved: its access
// token has lapsed, and its refresh token is still good.
func expiredStoredToken() *oauth2.Token {
	return &oauth2.Token{
		AccessToken:  "old-access",
		TokenType:    "Bearer",
		RefreshToken: "old-refresh",
		Expiry:       time.Now().Add(-time.Hour),
	}
}

// connectKernelU2M opens a kernel-backed U2M session against srv using store.
func connectKernelU2M(t *testing.T, srv *oidcSEAServer, store tokenstore.TokenStore) error {
	t.Helper()
	host, portText, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("split server address: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse server port: %v", err)
	}
	connector, err := NewConnector(
		WithUseKernel(true),
		WithServerHostname(host),
		WithPort(port),
		WithHTTPPath("/sql/1.0/warehouses/test_wh"),
		WithSkipTLSHostVerify(),
		WithAuthenticator(fakeU2MAuth{id: u2mKernelClientID}),
		WithTokenStore(store),
	)
	if err != nil {
		t.Fatalf("NewConnector: %v", err)
	}
	// Connect opens the kernel session, which is where the U2M refresh and the save
	// happen. Ping would also run a query, which these mocks do not answer.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := connector.Connect(ctx)
	if err != nil {
		return err
	}
	return conn.Close()
}

// The kernel loads the expired token, refreshes it through the token endpoint, and
// saves the refreshed token through the Go store. No browser is involved.
func TestKernelU2MTokenStoreRefreshesAndSavesThroughGoStore(t *testing.T) {
	srv := newOIDCSEAServer(t)
	store := &memTokenStore{seed: expiredStoredToken()}

	if err := connectKernelU2M(t, srv, store); err != nil {
		t.Fatalf("connect with an expired stored token: %v", err)
	}

	if got := srv.refreshCount(); got != 1 {
		t.Errorf("refresh grants = %d, want 1", got)
	}
	if len(loads(store)) == 0 {
		t.Fatal("the kernel never loaded from the store")
	}
	wantScopes := []string{"offline_access", "sql"}
	for _, key := range loads(store) {
		// Host is the kernel's normalised workspace URL, as documented on TokenKey.
		if key.Host != srv.URL || key.ClientID != u2mKernelClientID || strings.Join(key.Scopes, " ") != strings.Join(wantScopes, " ") {
			t.Errorf("load key = %+v, want host %q client %q scopes %v", key, srv.URL, u2mKernelClientID, wantScopes)
		}
	}
	if len(saves(store)) != 1 {
		t.Fatalf("saves = %d, want 1 (after the refresh)", len(saves(store)))
	}
	saved := saves(store)[0]
	if saved.AccessToken != "new-access" || saved.RefreshToken != "new-refresh" {
		t.Errorf("saved token = access %q refresh %q, want the refreshed pair", saved.AccessToken, saved.RefreshToken)
	}
	if !saved.Expiry.After(time.Now()) {
		t.Errorf("saved Expiry = %v, want a time in the future", saved.Expiry)
	}
}

// A failing Save is logged and ignored: the refreshed token still connects.
func TestKernelU2MTokenStoreSaveErrorDoesNotFailConnect(t *testing.T) {
	srv := newOIDCSEAServer(t)
	store := &memTokenStore{seed: expiredStoredToken(), saveErr: errors.New("store is read-only")}

	if err := connectKernelU2M(t, srv, store); err != nil {
		t.Fatalf("connect with a failing save: %v", err)
	}
	if len(saves(store)) != 1 {
		t.Errorf("saves attempted = %d, want 1", len(saves(store)))
	}
}

// A panic in the store is recovered at the C boundary, so it cannot crash the
// process, and the connection still succeeds.
func TestKernelU2MTokenStoreSavePanicDoesNotCrash(t *testing.T) {
	srv := newOIDCSEAServer(t)
	store := &memTokenStore{seed: expiredStoredToken(), savePanic: true}

	if err := connectKernelU2M(t, srv, store); err != nil {
		t.Fatalf("connect with a panicking save: %v", err)
	}
	if len(saves(store)) != 1 {
		t.Errorf("saves attempted = %d, want 1", len(saves(store)))
	}
}

// A stored token that has not expired is used as it is: the kernel neither
// refreshes it nor saves anything back.
func TestKernelU2MTokenStoreUsesANonExpiredTokenWithoutRefresh(t *testing.T) {
	srv := newOIDCSEAServer(t)
	fresh := expiredStoredToken()
	fresh.Expiry = time.Now().Add(time.Hour)
	store := &memTokenStore{seed: fresh}

	if err := connectKernelU2M(t, srv, store); err != nil {
		t.Fatalf("connect with a fresh stored token: %v", err)
	}
	if got := srv.refreshCount(); got != 0 {
		t.Errorf("refresh grants = %d, want 0", got)
	}
	if len(saves(store)) != 0 {
		t.Errorf("saves = %d, want 0 for an unchanged token", len(saves(store)))
	}
}
