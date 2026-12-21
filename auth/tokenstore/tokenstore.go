// Package tokenstore lets an application keep OAuth U2M tokens in its own store,
// such as an OS keychain or a database, instead of the kernel's built-in disk cache.
package tokenstore

import (
	"context"

	"golang.org/x/oauth2"
)

// TokenKey identifies one stored token. A session passes the same key to every
// Load and Save, so sessions that share a store reuse each other's refreshed tokens.
type TokenKey struct {
	// Host is the workspace URL as the kernel normalises it, for example
	// "https://host" or "https://host:port". It is not the bare hostname.
	Host     string
	ClientID string
	Scopes   []string
}

// TokenStore loads and saves U2M tokens for the kernel backend.
//
// Load returns (nil, nil) on a miss, and the kernel then starts the browser login.
// The kernel calls Load before any login and before each refresh, and Save after
// each login and refresh. Errors never fail a connection: a Load error is treated
// as a miss, and a Save error is logged and ignored.
//
// Load and Save may be called concurrently from several goroutines, for example by
// sessions that share a store or by background refresh. Save can also run after the
// connection that triggered it has been closed. Implementations must be safe for
// concurrent use.
//
// The kernel does not pass a request context and does not cancel a call it has
// stopped waiting for, so Load and Save run with context.Background(). An
// implementation should bound its own latency.
//
// Errors and panics are logged by the kernel at WARN level. Do not put token values,
// refresh tokens or other credentials in them.
type TokenStore interface {
	Load(ctx context.Context, key TokenKey) (*oauth2.Token, error)
	Save(ctx context.Context, key TokenKey, token *oauth2.Token) error
}
