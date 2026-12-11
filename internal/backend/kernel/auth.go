package kernel

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// the Auth descriptor and the credential-provider interfaces are plain Go with no
// cgo, so they compile in the default build too. validateKernelConfig (untagged)
// resolves an Auth from the config; OpenSession (tagged) maps it to the kernel's
// set_auth_* C setters.

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/databricks/databricks-sql-go/v2/auth"
)

// AuthMode selects which kernel auth form OpenSession applies.
type AuthMode int

const (
	AuthPAT      AuthMode = iota // personal access token
	AuthM2M                      // OAuth client-credentials (client id + secret)
	AuthU2M                      // OAuth user-to-machine (browser/PKCE; kernel-owned flow)
	AuthExternal                 // driver authenticator, called on every kernel request
)

// Auth is the resolved auth descriptor for a kernel connection. Only the fields
// for Mode are populated. The connector fills it from the driver config (see
// validateKernelConfig); OpenSession maps it to exactly one
// kernel_session_config_set_auth_* call.
// For M2M, setAuth forwards Scopes via set_oauth_scopes. For U2M, Scopes and
// RedirectPort map to the optional args of set_auth_u2m and are wired through to
// it by setAuth; resolveKernelAuth populates ClientID/Scopes
// with the fixed in-house databricks-sql-connector client and offline_access + sql
// on every cloud (NOT the cloud-inferred Thrift values), because the kernel runs one
// in-house workspace-federated flow with no Azure branching. RedirectPort stays zero
// (no user option, kernel default 8030) but is kept so kernel.Auth models the full
// set_auth_u2m surface — a future WithOAuthRedirectPort becomes populating it, not
// re-plumbing the setter. TestSetAuthByMode's "U2M full" case pins the marshalling
// of both.
type Auth struct {
	Mode         AuthMode
	Token        string   // PAT
	ClientID     string   // M2M + U2M (U2M: fixed in-house client, cloud-agnostic)
	ClientSecret string   // M2M
	Scopes       []string // M2M — the authenticator's scopes; U2M — fixed offline_access + sql (cloud-agnostic); nil → kernel default
	RedirectPort uint16   // U2M — no user option today; 0 → kernel default port (8030)
	// External: the authenticator and the URL of the throwaway request it
	// authenticates once per kernel request (the C callback carries no URL).
	Authenticator      auth.Authenticator
	RequestURL         string
	ExternalFederation bool
	FederationClientID string
}

// externalHeaders runs authr on a throwaway POST to url, as the Thrift transport
// does for each HTTP request, and returns every header it set. A NUL byte is
// rejected here because C strings would silently truncate at it.
func externalHeaders(ctx context.Context, authr auth.Authenticator, url string) ([][2]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	if err := authr.Authenticate(req); err != nil {
		return nil, err
	}
	var headers [][2]string
	for name, values := range req.Header {
		for _, value := range values {
			if strings.ContainsRune(name, 0) || strings.ContainsRune(value, 0) {
				return nil, fmt.Errorf("databricks: the authenticator set header %q with a NUL byte", name)
			}
			headers = append(headers, [2]string{name, value})
		}
	}
	return headers, nil
}

// M2MCredentialsProvider is implemented by the OAuth M2M authenticator to expose
// its raw client-credentials. The kernel backend reads these to drive the kernel's
// own M2M flow (the kernel owns the token exchange), rather than using the
// authenticator's Authenticate method. So cfg.Authenticator stays the single source
// of truth for auth on both backends — the kernel selects M2M by asserting this
// interface, so the last WithX option applied wins, exactly as on Thrift.
//
// It lives in this internal package (not the public auth package) so the
// secret-reading capability is never exposed on the driver's public API; the
// unexported concrete m2m authenticator satisfies it structurally.
type M2MCredentialsProvider interface {
	// M2MCredentials returns the client id and client secret.
	M2MCredentials() (clientID, clientSecret string)
	// M2MScopes returns the configured OAuth scopes, forwarded to the kernel via
	// set_oauth_scopes.
	M2MScopes() []string
}

// U2MCredentialsProvider is implemented by the OAuth U2M authenticator. The kernel
// backend asserts this interface only to DETECT that the interactive U2M flow is
// selected — it does NOT forward the returned (cloud-inferred) client id. The kernel
// runs a single in-house workspace-federated flow on every cloud, so resolveKernelAuth
// uses the fixed built-in databricks-sql-connector client and offline_access + sql
// scopes instead. Internal for the same reason as M2MCredentialsProvider; satisfied
// structurally by the unexported u2m authenticator.
type U2MCredentialsProvider interface {
	// U2MClientID returns the OAuth client id for the U2M browser flow. Used by the
	// kernel path only as a presence marker (see the interface doc above).
	U2MClientID() string
}
