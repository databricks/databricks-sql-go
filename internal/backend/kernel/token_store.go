package kernel

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// the token JSON conversion is pure Go, so it is unit-tested in the default build.
// The C bridge that calls it is in token_store_callback.go.

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"golang.org/x/oauth2"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenstore"
)

// storedToken is the token JSON the kernel exchanges with a token store: the
// kernel's OAuthToken serialization. Only the fields the driver maps are listed.
// expires_at is omitted when the token has no expiry, so the kernel recovers it
// from the access token's JWT exp claim or treats the token as expired.
type storedToken struct {
	AccessToken  string     `json:"access_token"`
	TokenType    string     `json:"token_type,omitempty"`
	RefreshToken string     `json:"refresh_token,omitempty"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
	Scopes       []string   `json:"scopes,omitempty"`
}

// tokenFromStoreJSON parses the token JSON the kernel sends on save.
func tokenFromStoreJSON(data string) (*oauth2.Token, error) {
	var s storedToken
	if err := json.Unmarshal([]byte(data), &s); err != nil {
		return nil, fmt.Errorf("malformed token JSON from the kernel: %w", err)
	}
	tok := &oauth2.Token{
		AccessToken:  s.AccessToken,
		TokenType:    s.TokenType,
		RefreshToken: s.RefreshToken,
	}
	if s.ExpiresAt != nil {
		tok.Expiry = *s.ExpiresAt
	}
	return tok, nil
}

// tokenToStoreJSON renders a store's token as the JSON the kernel loads. The
// key's scopes are recorded on the token, as the kernel's own token carries them.
func tokenToStoreJSON(tok *oauth2.Token, scopes []string) (string, error) {
	s := storedToken{
		AccessToken:  tok.AccessToken,
		TokenType:    tok.TokenType,
		RefreshToken: tok.RefreshToken,
		Scopes:       scopes,
	}
	if !tok.Expiry.IsZero() {
		expiry := tok.Expiry
		s.ExpiresAt = &expiry
	}
	// The token is marshaled on purpose: the kernel must receive it to authenticate.
	b, err := json.Marshal(s) //nolint:gosec // G117: the store's token is the payload, not a leak
	if err != nil {
		return "", fmt.Errorf("marshal token for the kernel: %w", err)
	}
	return string(b), nil
}

// safeLoad calls store.Load. A panic becomes an error, so a faulty store cannot
// unwind into the kernel's C callback. The message names only the panic's type:
// the kernel logs it, and the panic value may carry credentials.
func safeLoad(ctx context.Context, store tokenstore.TokenStore, key tokenstore.TokenKey) (tok *oauth2.Token, err error) {
	defer func() {
		if r := recover(); r != nil {
			tok, err = nil, fmt.Errorf("token store Load panicked (%T)", r)
		}
	}()
	return store.Load(ctx, key)
}

// safeSave calls store.Save with the same panic handling as safeLoad.
func safeSave(ctx context.Context, store tokenstore.TokenStore, key tokenstore.TokenKey, tok *oauth2.Token) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("token store Save panicked (%T)", r)
		}
	}()
	return store.Save(ctx, key, tok)
}
