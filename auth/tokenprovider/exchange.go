package tokenprovider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/databricks/databricks-sql-go/v2/logger"
	"github.com/golang-jwt/jwt/v5"
)

const (
	federationRefreshThreshold = 5 * time.Minute
	// fallbackRetryInterval is how long to wait before re-attempting an
	// exchange the server rejected.
	fallbackRetryInterval = 5 * time.Minute
	// transientRetryInterval is how long to wait before re-attempting an
	// exchange that failed for a transient reason (429, 5xx, a network error).
	transientRetryInterval = 30 * time.Second
	// federationExpiryMargin is how close to its expiry an exchanged token is
	// still served after its refresh failed.
	federationExpiryMargin   = 30 * time.Second
	defaultExchangedTokenTTL = time.Hour
)

type federationCache struct {
	subject       string
	token         *Token
	fallback      bool
	retryAt       time.Time
	subjectExpiry time.Time
	expiresAt     time.Time
	// refreshRetryAt is set when a refresh of this exchanged token failed: the
	// token is served until then (or until it expires) without a new attempt.
	refreshRetryAt time.Time
}

// errExchangeTransport marks an exchange that failed before a response arrived.
var errExchangeTransport = errors.New("request failed")

// exchangeStatusError is a non-200 response from the token endpoint.
type exchangeStatusError struct {
	status int
	body   string
}

func (e *exchangeStatusError) Error() string {
	return fmt.Sprintf("exchange failed with status %d: %s", e.status, e.body)
}

// exchangeRetryInterval is how long to wait before re-attempting a failed
// exchange: transient failures are retried soon, rejections are not.
func exchangeRetryInterval(err error) time.Duration {
	var status *exchangeStatusError
	if errors.As(err, &status) && (status.status == http.StatusTooManyRequests || status.status >= 500) {
		return transientRetryInterval
	}
	if errors.Is(err, errExchangeTransport) {
		return transientRetryInterval
	}
	return fallbackRetryInterval
}

type exchangeFlight struct {
	done      chan struct{}
	token     *Token
	fallback  bool
	cancelled bool
}

type exchangeResult struct {
	token     *Token
	expiresAt time.Time
}

// FederationProvider wraps another token provider and automatically handles token exchange
type FederationProvider struct {
	baseProvider   TokenProvider
	databricksHost string
	clientID       string // For SP-wide federation
	httpClient     *http.Client
	// Settings for token exchange
	returnOriginalTokenIfAuthenticated bool

	mu             sync.Mutex
	currentSubject string
	cache          *federationCache
	flights        map[string]*exchangeFlight
	activeFlight   *exchangeFlight
	now            func() time.Time
}

// NewFederationProvider creates a federation provider that wraps another provider
// It automatically detects when token exchange is needed and falls back gracefully
func NewFederationProvider(baseProvider TokenProvider, databricksHost string) *FederationProvider {
	return &FederationProvider{
		baseProvider:                       baseProvider,
		databricksHost:                     databricksHost,
		httpClient:                         &http.Client{Timeout: 30 * time.Second},
		returnOriginalTokenIfAuthenticated: true,
		now:                                time.Now,
	}
}

// NewFederationProviderWithClientID creates a provider for SP-wide federation (M2M)
func NewFederationProviderWithClientID(baseProvider TokenProvider, databricksHost, clientID string) *FederationProvider {
	return &FederationProvider{
		baseProvider:                       baseProvider,
		databricksHost:                     databricksHost,
		clientID:                           clientID,
		httpClient:                         &http.Client{Timeout: 30 * time.Second},
		returnOriginalTokenIfAuthenticated: true,
		now:                                time.Now,
	}
}

// GetToken gets token from base provider and exchanges if needed
func (p *FederationProvider) GetToken(ctx context.Context) (*Token, error) {
retry:
	// Check if context is already cancelled
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("federation provider: context cancelled: %w", err)
	}

	// Get token from base provider
	baseToken, err := p.baseProvider.GetToken(ctx)
	if err != nil {
		return nil, fmt.Errorf("federation provider: failed to get base token: %w", err)
	}

	subject := baseToken.AccessToken
	needsExchange := p.needsTokenExchange(subject)
	p.mu.Lock()
	if p.currentSubject != subject {
		p.currentSubject = subject
		p.cache = nil
		p.activeFlight = nil
	}
	if !needsExchange {
		p.mu.Unlock()
		return baseToken, nil
	}
	if p.cache != nil && p.cache.subject == subject && p.cacheValid(baseToken) {
		cached := p.cache
		if cached.fallback {
			p.mu.Unlock()
			return baseToken, nil
		}
		token := cloneFederationToken(cached.token)
		p.mu.Unlock()
		return token, nil
	}
	if p.flights == nil {
		p.flights = make(map[string]*exchangeFlight)
	}
	if flight := p.flights[subject]; flight != nil {
		p.activeFlight = flight
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("federation provider: context cancelled: %w", ctx.Err())
		case <-flight.done:
			if flight.cancelled {
				// The leader's cancellation must not make other callers fall back.
				// Re-fetch the subject as it may have changed while we waited.
				goto retry
			}
			if flight.fallback {
				return baseToken, nil
			}
			return cloneFederationToken(flight.token), nil
		}
	}
	flight := &exchangeFlight{done: make(chan struct{})}
	p.flights[subject] = flight
	p.activeFlight = flight
	p.mu.Unlock()

	logger.Debug().Msgf("federation provider: attempting token exchange for %s", p.baseProvider.Name())
	result, err := p.tryTokenExchange(ctx, subject)
	fallback := err != nil
	var token *Token
	var expiresAt time.Time
	if !fallback {
		token, expiresAt = result.token, result.expiresAt
		logger.Debug().Msg("federation provider: token exchange successful")
	}

	p.mu.Lock()
	current := p.activeFlight == flight && p.currentSubject == subject
	cancelled := fallback && ctx.Err() != nil
	keptExchange := false
	if fallback && current && !cancelled {
		// A failed refresh must not discard an exchanged token that still works:
		// keep serving it and re-attempt the refresh later.
		if c := p.cache; c != nil && !c.fallback && c.subject == subject && p.now().Before(c.expiresAt.Add(-federationExpiryMargin)) {
			c.refreshRetryAt = p.now().Add(exchangeRetryInterval(err))
			token, fallback, keptExchange = cloneFederationToken(c.token), false, true
		}
	}
	if keptExchange {
		logger.Warn().Err(err).Msg("federation provider: token refresh failed, keeping the current exchanged token")
	} else if fallback {
		logger.Warn().Err(err).Msg("federation provider: token exchange failed, using original token")
	}
	flight.token, flight.fallback = cloneFederationToken(token), fallback
	flight.cancelled = cancelled
	if current {
		p.activeFlight = nil
		// A caller's cancellation should not suppress another caller's exchange.
		if ctx.Err() == nil && !keptExchange {
			entry := &federationCache{subject: subject, token: cloneFederationToken(token), fallback: fallback, expiresAt: expiresAt}
			if fallback {
				entry.retryAt = p.now().Add(exchangeRetryInterval(err))
				entry.subjectExpiry = subjectExpiry(baseToken)
			}
			p.cache = entry
		}
	}
	if p.flights[subject] == flight {
		delete(p.flights, subject)
	}
	close(flight.done)
	p.mu.Unlock()
	if fallback {
		return baseToken, nil
	}
	return token, nil
}

// cacheValid is called with p.mu held. Fallbacks are bounded by both the retry
// interval and the subject's expiry; successful exchanges use their own expiry,
// and after a failed refresh are served until the refresh is due again.
func (p *FederationProvider) cacheValid(subject *Token) bool {
	now := p.now()
	if p.cache.fallback {
		if !now.Before(p.cache.retryAt) {
			return false
		}
		expiry := p.cache.subjectExpiry
		if current := subjectExpiry(subject); !current.IsZero() && (expiry.IsZero() || current.Before(expiry)) {
			expiry = current
		}
		return expiry.IsZero() || now.Before(expiry.Add(-federationRefreshThreshold))
	}
	if now.Before(p.cache.expiresAt.Add(-federationRefreshThreshold)) {
		return true
	}
	return now.Before(p.cache.refreshRetryAt) && now.Before(p.cache.expiresAt.Add(-federationExpiryMargin))
}

func cloneFederationToken(token *Token) *Token {
	if token == nil {
		return nil
	}
	copy := *token
	copy.Scopes = append([]string(nil), token.Scopes...)
	return &copy
}

// JWT claims are parsed without signature verification only to select a cache
// lifetime. The server remains responsible for token validation.
func jwtExpiry(tokenString string) time.Time {
	token, _, err := new(jwt.Parser).ParseUnverified(tokenString, jwt.MapClaims{})
	if err != nil {
		return time.Time{}
	}
	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return time.Time{}
	}
	expiry, err := claims.GetExpirationTime()
	if err != nil || expiry == nil {
		return time.Time{}
	}
	return expiry.Time
}

func subjectExpiry(token *Token) time.Time {
	expiry := token.ExpiresAt
	if jwtTime := jwtExpiry(token.AccessToken); !jwtTime.IsZero() && (expiry.IsZero() || jwtTime.Before(expiry)) {
		return jwtTime
	}
	return expiry
}

// needsTokenExchange determines if a token needs exchange by checking if it's from a different issuer
func (p *FederationProvider) needsTokenExchange(tokenString string) bool {
	// Try to parse as JWT without verification
	// We use ParseUnverified because:
	// 1. We only need to inspect claims (issuer), not validate the signature
	// 2. We don't have the public key for external identity providers
	// 3. Token validation will be done by Databricks during exchange
	token, _, err := new(jwt.Parser).ParseUnverified(tokenString, jwt.MapClaims{})
	if err != nil {
		logger.Debug().Err(err).Msg("federation provider: not a JWT token, skipping exchange")
		return false
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return false
	}

	issuer, ok := claims["iss"].(string)
	if !ok {
		return false
	}

	// Check if issuer is different from Databricks host
	return !p.isSameHost(issuer, p.databricksHost)
}

// tryTokenExchange attempts to exchange the token with Databricks
func (p *FederationProvider) tryTokenExchange(ctx context.Context, subjectToken string) (*exchangeResult, error) {
	// Build exchange URL - add scheme if not present
	exchangeURL := p.databricksHost
	if !strings.HasPrefix(exchangeURL, "http://") && !strings.HasPrefix(exchangeURL, "https://") {
		// Default to HTTPS for security
		exchangeURL = "https://" + exchangeURL
	} else if strings.HasPrefix(exchangeURL, "http://") {
		// Warn if using insecure HTTP for token exchange
		logger.Warn().Msgf("federation provider: using insecure HTTP for token exchange: %s", exchangeURL)
	}
	if !strings.HasSuffix(exchangeURL, "/") {
		exchangeURL += "/"
	}
	exchangeURL += "oidc/v1/token"

	// Prepare form data for token exchange
	data := url.Values{}
	data.Set("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange")
	data.Set("scope", "sql")
	data.Set("subject_token_type", "urn:ietf:params:oauth:token-type:jwt")
	data.Set("subject_token", subjectToken)

	if p.returnOriginalTokenIfAuthenticated {
		data.Set("return_original_token_if_authenticated", "true")
	}

	// Add client_id for SP-wide federation
	if p.clientID != "" {
		data.Set("client_id", p.clientID)
	}

	// Create request
	req, err := http.NewRequestWithContext(ctx, "POST", exchangeURL, strings.NewReader(data.Encode())) //nolint:gosec // URL is from trusted config
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "*/*")

	// Make request
	resp, err := p.httpClient.Do(req) //nolint:gosec // G704: URL is from trusted configuration
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errExchangeTransport, err)
	}
	defer resp.Body.Close() //nolint:errcheck

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to read response: %w", errExchangeTransport, err)
	}

	if resp.StatusCode != http.StatusOK {
		return nil, &exchangeStatusError{status: resp.StatusCode, body: string(body)}
	}

	// Parse response
	var tokenResp struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   *int   `json:"expires_in"`
		Scope       string `json:"scope"`
	}

	if err := json.Unmarshal(body, &tokenResp); err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}

	// Validate token response
	if tokenResp.AccessToken == "" {
		return nil, fmt.Errorf("token exchange returned empty access token")
	}
	if tokenResp.TokenType == "" {
		logger.Debug().Msg("token exchange: token_type not specified, defaulting to Bearer")
		tokenResp.TokenType = "Bearer"
	}
	if tokenResp.ExpiresIn != nil && *tokenResp.ExpiresIn < 0 {
		return nil, fmt.Errorf("token exchange returned invalid expires_in: %d", *tokenResp.ExpiresIn)
	}

	token := &Token{
		AccessToken: tokenResp.AccessToken,
		TokenType:   tokenResp.TokenType,
		Scopes:      strings.Fields(tokenResp.Scope),
	}

	// Preserve the public Token's existing expiry semantics. The inferred JWT
	// and default lifetimes are used only to decide when to refresh the cache.
	var expiresAt time.Time
	if tokenResp.ExpiresIn != nil {
		expiresAt = p.now().Add(time.Duration(*tokenResp.ExpiresIn) * time.Second)
		if *tokenResp.ExpiresIn > 0 {
			token.ExpiresAt = expiresAt
		}
	} else if expiry := jwtExpiry(tokenResp.AccessToken); !expiry.IsZero() {
		expiresAt = expiry
	} else {
		expiresAt = p.now().Add(defaultExchangedTokenTTL)
	}

	return &exchangeResult{token: token, expiresAt: expiresAt}, nil
}

// isSameHost compares two URLs to see if they have the same host
func (p *FederationProvider) isSameHost(url1, url2 string) bool {
	// Add scheme to url2 if it doesn't have one (databricksHost may not have scheme)
	parsedURL2 := url2
	if !strings.HasPrefix(url2, "http://") && !strings.HasPrefix(url2, "https://") {
		parsedURL2 = "https://" + url2
	}

	u1, err1 := url.Parse(url1)
	u2, err2 := url.Parse(parsedURL2)

	if err1 != nil || err2 != nil {
		logger.Debug().Msgf("federation provider: failed to parse URLs for comparison: url1=%s err1=%v, url2=%s err2=%v",
			url1, err1, parsedURL2, err2)
		return false
	}

	// Use Hostname() instead of Host to ignore port differences
	// This handles cases like "host.com:443" == "host.com" for HTTPS
	isSame := u1.Hostname() == u2.Hostname()
	logger.Debug().Msgf("federation provider: host comparison: %s vs %s = %v", u1.Hostname(), u2.Hostname(), isSame)
	return isSame
}

// Name returns the provider name
func (p *FederationProvider) Name() string {
	baseName := p.baseProvider.Name()
	if p.clientID != "" {
		clientIDDisplay := p.clientID
		if len(p.clientID) > 8 {
			clientIDDisplay = p.clientID[:8]
		}
		return fmt.Sprintf("federation[%s,sp:%s]", baseName, clientIDDisplay) // Truncate client ID for readability
	}
	return fmt.Sprintf("federation[%s]", baseName)
}
