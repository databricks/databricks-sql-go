package tokenprovider

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/databricks/databricks-sql-go/v2/logger"
)

// CachedTokenProvider wraps another provider and caches tokens
type CachedTokenProvider struct {
	provider TokenProvider
	cache    *Token
	mutex    sync.RWMutex
	flight   *tokenRefresh
	// RefreshThreshold determines when to refresh (default 5 minutes before expiry)
	RefreshThreshold time.Duration
}

// NewCachedTokenProvider creates a caching wrapper around any token provider
func NewCachedTokenProvider(provider TokenProvider) *CachedTokenProvider {
	return &CachedTokenProvider{
		provider:         provider,
		RefreshThreshold: 5 * time.Minute,
	}
}

// tokenRefresh shares a refresh result with concurrent callers. Closing done
// publishes the result to waiters without holding the cache mutex.
type tokenRefresh struct {
	done      chan struct{}
	token     *Token
	err       error
	cancelled bool
}

// GetToken retrieves a token, using cache if available and valid
func (p *CachedTokenProvider) GetToken(ctx context.Context) (*Token, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("cached token provider: context cancelled: %w", err)
		}

		// Keep the read-mostly cache hit path concurrent.
		p.mutex.RLock()
		cached := p.cache
		valid := !p.shouldRefresh(cached)
		p.mutex.RUnlock()
		if valid {
			logger.Debug().Msgf("cached token provider: using cached token for provider %s", p.provider.Name())
			return copyToken(cached), nil
		}

		p.mutex.Lock()
		// A refresh may have completed while upgrading to the write lock.
		if cached := p.cache; !p.shouldRefresh(cached) {
			p.mutex.Unlock()
			logger.Debug().Msgf("cached token provider: using cached token for provider %s", p.provider.Name())
			return copyToken(cached), nil
		}
		if flight := p.flight; flight != nil {
			p.mutex.Unlock()
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("cached token provider: context cancelled: %w", ctx.Err())
			case <-flight.done:
				if err := ctx.Err(); err != nil {
					return nil, fmt.Errorf("cached token provider: context cancelled: %w", err)
				}
				// A cancelled leader must not fail callers whose own contexts
				// are still valid. Let one of them perform the next refresh.
				if flight.cancelled {
					continue
				}
				return copyToken(flight.token), flight.err
			}
		}

		flight := &tokenRefresh{done: make(chan struct{})}
		p.flight = flight
		p.mutex.Unlock()

		logger.Debug().Msgf("cached token provider: fetching new token from provider %s", p.provider.Name())
		token, err := p.provider.GetToken(ctx)

		p.mutex.Lock()
		if err != nil {
			flight.err = fmt.Errorf("cached token provider: failed to get token: %w", err)
			flight.cancelled = ctx.Err() != nil
		} else {
			flight.token = copyToken(token)
			p.cache = flight.token
		}
		p.flight = nil
		close(flight.done)
		p.mutex.Unlock()
		return copyToken(flight.token), flight.err
	}
}

// copyToken creates a copy of a token to avoid concurrent modification issues
func copyToken(t *Token) *Token {
	if t == nil {
		return nil
	}

	scopesCopy := make([]string, len(t.Scopes))
	copy(scopesCopy, t.Scopes)

	return &Token{
		AccessToken: t.AccessToken,
		TokenType:   t.TokenType,
		ExpiresAt:   t.ExpiresAt,
		Scopes:      scopesCopy,
	}
}

// shouldRefresh determines if a token should be refreshed based on expiry time.
// Returns true if:
//   - token is nil
//   - token has expired
//   - token will expire within RefreshThreshold (default 5 minutes)
//
// Returns false if:
//   - token has no expiry time (never expires)
//   - token is still valid and not close to expiry
func (p *CachedTokenProvider) shouldRefresh(token *Token) bool {
	if token == nil {
		return true
	}

	// If no expiry time, assume token doesn't expire
	if token.ExpiresAt.IsZero() {
		return false
	}

	// Refresh if within threshold of expiry
	refreshAt := token.ExpiresAt.Add(-p.RefreshThreshold)
	return time.Now().After(refreshAt)
}

// Name returns the provider name
func (p *CachedTokenProvider) Name() string {
	return fmt.Sprintf("cached[%s]", p.provider.Name())
}

// ClearCache clears the cached token
func (p *CachedTokenProvider) ClearCache() {
	p.mutex.Lock()
	p.cache = nil
	p.mutex.Unlock()
}
