package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenstore"
)

// fnStore is a TokenStore whose methods are the test's functions.
type fnStore struct {
	load func() (*oauth2.Token, error)
	save func() error
}

func (f fnStore) Load(context.Context, tokenstore.TokenKey) (*oauth2.Token, error) {
	return f.load()
}

func (f fnStore) Save(context.Context, tokenstore.TokenKey, *oauth2.Token) error {
	return f.save()
}

func TestSafeLoadReturnsTheStoreError(t *testing.T) {
	boom := errors.New("keychain locked")
	store := fnStore{load: func() (*oauth2.Token, error) { return nil, boom }}
	if _, err := safeLoad(context.Background(), store, tokenstore.TokenKey{}); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the store's error", err)
	}
}

func TestSafeLoadConvertsAPanicToAnError(t *testing.T) {
	store := fnStore{load: func() (*oauth2.Token, error) { panic("refresh-token-secret") }}
	tok, err := safeLoad(context.Background(), store, tokenstore.TokenKey{})
	if err == nil || tok != nil {
		t.Fatalf("tok=%v err=%v, want a nil token and an error", tok, err)
	}
	// The message names the panic's type only, since the kernel logs it.
	if strings.Contains(err.Error(), "refresh-token-secret") {
		t.Errorf("panic value leaked into the error: %v", err)
	}
}

func TestSafeSaveConvertsAPanicToAnError(t *testing.T) {
	store := fnStore{save: func() error { panic("boom") }}
	if err := safeSave(context.Background(), store, tokenstore.TokenKey{}, &oauth2.Token{}); err == nil {
		t.Fatal("a panicking Save should be an error")
	}
}

// A token that has not expired goes to the kernel with its expiry intact, so the
// kernel uses it without a refresh.
func TestTokenToStoreJSONKeepsAFutureExpiry(t *testing.T) {
	expiry := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	js, err := tokenToStoreJSON(&oauth2.Token{AccessToken: "a", RefreshToken: "r", Expiry: expiry}, []string{"sql"})
	if err != nil {
		t.Fatalf("tokenToStoreJSON: %v", err)
	}
	back, err := tokenFromStoreJSON(js)
	if err != nil {
		t.Fatalf("tokenFromStoreJSON: %v", err)
	}
	if !back.Expiry.Equal(expiry) || back.Expiry.Before(time.Now()) {
		t.Errorf("Expiry = %v, want %v in the future", back.Expiry, expiry)
	}
}

// The JSON below is the kernel's OAuthToken serialization (token_to_store_json),
// which carries fields the driver does not map, such as stale_threshold_seconds.
func TestTokenFromStoreJSONMapsKernelToken(t *testing.T) {
	tok, err := tokenFromStoreJSON(`{"access_token":"a","token_type":"Bearer","refresh_token":"r",` +
		`"expires_at":"2030-01-02T03:04:05Z","scopes":["sql"],"stale_threshold_seconds":600}`)
	if err != nil {
		t.Fatalf("tokenFromStoreJSON: %v", err)
	}
	if tok.AccessToken != "a" || tok.TokenType != "Bearer" || tok.RefreshToken != "r" {
		t.Errorf("token = %+v", tok)
	}
	if want := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC); !tok.Expiry.Equal(want) {
		t.Errorf("Expiry = %v, want %v", tok.Expiry, want)
	}
}

func TestTokenFromStoreJSONWithoutExpiryLeavesExpiryZero(t *testing.T) {
	// The kernel takes the expiry from the JWT exp claim, or treats the token as
	// expired, so a zero Expiry here is the signal it needs.
	tok, err := tokenFromStoreJSON(`{"access_token":"a","refresh_token":"r"}`)
	if err != nil {
		t.Fatalf("tokenFromStoreJSON: %v", err)
	}
	if !tok.Expiry.IsZero() {
		t.Errorf("Expiry = %v, want zero", tok.Expiry)
	}
}

func TestTokenFromStoreJSONRejectsMalformedJSON(t *testing.T) {
	if _, err := tokenFromStoreJSON(`{"access_token":`); err == nil {
		t.Fatal("malformed token JSON should be an error")
	}
}

func TestTokenToStoreJSONRoundTripsAndRecordsKeyScopes(t *testing.T) {
	expiry := time.Date(2031, 6, 7, 8, 9, 10, 0, time.UTC)
	in := &oauth2.Token{AccessToken: "a", TokenType: "Bearer", RefreshToken: "r", Expiry: expiry}
	scopes := []string{"sql", "offline_access"}

	js, err := tokenToStoreJSON(in, scopes)
	if err != nil {
		t.Fatalf("tokenToStoreJSON: %v", err)
	}
	var wire struct {
		Scopes []string `json:"scopes"`
	}
	if err := json.Unmarshal([]byte(js), &wire); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if strings.Join(wire.Scopes, " ") != "sql offline_access" {
		t.Errorf("scopes = %v, want the key's scopes", wire.Scopes)
	}

	out, err := tokenFromStoreJSON(js)
	if err != nil {
		t.Fatalf("tokenFromStoreJSON(tokenToStoreJSON(...)): %v", err)
	}
	if out.AccessToken != in.AccessToken || out.RefreshToken != in.RefreshToken || !out.Expiry.Equal(expiry) {
		t.Errorf("round trip lost data: in=%+v out=%+v", in, out)
	}
}

func TestTokenToStoreJSONOmitsExpiryWhenUnknown(t *testing.T) {
	js, err := tokenToStoreJSON(&oauth2.Token{AccessToken: "a", RefreshToken: "r"}, nil)
	if err != nil {
		t.Fatalf("tokenToStoreJSON: %v", err)
	}
	if strings.Contains(js, "expires_at") {
		t.Errorf("expires_at should be omitted for a zero Expiry: %s", js)
	}
}
