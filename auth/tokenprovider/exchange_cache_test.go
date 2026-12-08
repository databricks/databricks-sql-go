package tokenprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

type federationTestProvider struct {
	mu    sync.Mutex
	token *Token
}

func (p *federationTestProvider) GetToken(context.Context) (*Token, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return cloneFederationToken(p.token), nil
}
func (p *federationTestProvider) Name() string { return "test" }
func (p *federationTestProvider) set(token *Token) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.token = token
}

// notifiedContext signals when a waiter reaches its cancellation select.
type notifiedContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *notifiedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func federationJWT(t *testing.T, subject string, expiry time.Time) string {
	t.Helper()
	claims := jwt.MapClaims{"iss": "https://foreign.example", "sub": subject, "exp": expiry.Unix()}
	s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("test-key"))
	require.NoError(t, err)
	return s
}

func getFederationToken(t *testing.T, p *FederationProvider) *Token {
	t.Helper()
	token, err := p.GetToken(context.Background())
	require.NoError(t, err)
	return token
}

func TestFederationCacheSubjectAndExpiry(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		_, _ = fmt.Fprintf(w, `{"access_token":"exchange-%d","expires_in":3600}`, n)
	}))
	defer server.Close()
	a := federationJWT(t, "a", now.Add(3*time.Hour))
	b := federationJWT(t, "b", now.Add(3*time.Hour))
	base := &federationTestProvider{token: &Token{AccessToken: a}}
	p := NewFederationProvider(base, server.URL)
	p.now = func() time.Time { return now }
	first := getFederationToken(t, p)
	require.Equal(t, "exchange-1", first.AccessToken)
	first.AccessToken = "mutated"
	require.Equal(t, "exchange-1", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 1, calls.Load())
	base.set(&Token{AccessToken: b})
	require.Equal(t, "exchange-2", getFederationToken(t, p).AccessToken)
	now = now.Add(55 * time.Minute)
	require.Equal(t, "exchange-3", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 3, calls.Load())
}

func TestFederationCacheExpirySources(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	exchangedJWT := federationJWT(t, "exchanged", now.Add(2*time.Hour))
	cases := []struct {
		name   string
		body   map[string]any
		expiry time.Time
	}{
		{"expires_in takes precedence", map[string]any{"access_token": exchangedJWT, "expires_in": 1800}, now.Add(30 * time.Minute)},
		{"zero expires_in", map[string]any{"access_token": exchangedJWT, "expires_in": 0}, now},
		{"jwt expiry", map[string]any{"access_token": exchangedJWT}, now.Add(2 * time.Hour)},
		{"default expiry", map[string]any{"access_token": "opaque"}, now.Add(time.Hour)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_ = json.NewEncoder(w).Encode(tc.body)
			}))
			defer server.Close()
			subject := federationJWT(t, "subject", now.Add(3*time.Hour))
			p := NewFederationProvider(NewStaticTokenProvider(subject), server.URL)
			clock := now
			p.now = func() time.Time { return clock }
			first := getFederationToken(t, p)
			if tc.name == "expires_in takes precedence" {
				require.True(t, tc.expiry.Equal(first.ExpiresAt))
			} else {
				require.True(t, first.ExpiresAt.IsZero(), "inferred cache expiry must not change public token metadata")
			}
			if tc.expiry.After(now) {
				clock = tc.expiry.Add(-federationRefreshThreshold - time.Second)
				getFederationToken(t, p)
				require.EqualValues(t, 1, calls.Load())
				clock = tc.expiry.Add(-federationRefreshThreshold)
			}
			getFederationToken(t, p)
			require.EqualValues(t, 2, calls.Load())
		})
	}
}

func TestFederationCacheFallbackAndRetry(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprint(w, `{"access_token":"success","expires_in":3600}`)
	}))
	defer server.Close()
	subject := federationJWT(t, "a", now.Add(3*time.Hour))
	p := NewFederationProvider(NewStaticTokenProvider(subject), server.URL)
	p.now = func() time.Time { return now }
	require.Equal(t, subject, getFederationToken(t, p).AccessToken)
	now = now.Add(fallbackRetryInterval - time.Second)
	require.Equal(t, subject, getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 1, calls.Load())
	now = now.Add(time.Second)
	require.Equal(t, "success", getFederationToken(t, p).AccessToken)
	require.Equal(t, "success", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 2, calls.Load())
}

func TestFederationCacheTransientFailureRetriesSooner(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprint(w, `{"access_token":"success","expires_in":3600}`)
	}))
	defer server.Close()
	subject := federationJWT(t, "a", now.Add(3*time.Hour))
	p := NewFederationProvider(NewStaticTokenProvider(subject), server.URL)
	p.now = func() time.Time { return now }
	require.Equal(t, subject, getFederationToken(t, p).AccessToken)
	now = now.Add(transientRetryInterval - time.Second)
	require.Equal(t, subject, getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 1, calls.Load())
	now = now.Add(time.Second)
	require.Equal(t, "success", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 2, calls.Load())
}

func TestFederationCacheRetryIntervals(t *testing.T) {
	require.Equal(t, transientRetryInterval, exchangeRetryInterval(&exchangeStatusError{status: http.StatusTooManyRequests}))
	require.Equal(t, transientRetryInterval, exchangeRetryInterval(&exchangeStatusError{status: http.StatusBadGateway}))
	require.Equal(t, transientRetryInterval, exchangeRetryInterval(fmt.Errorf("%w: dial failed", errExchangeTransport)))
	require.Equal(t, fallbackRetryInterval, exchangeRetryInterval(&exchangeStatusError{status: http.StatusBadRequest}))
	require.Equal(t, fallbackRetryInterval, exchangeRetryInterval(fmt.Errorf("failed to parse response")))
}

func TestFederationCacheFailedRefreshKeepsExchangedToken(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 2 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprintf(w, `{"access_token":"exchange-%d","expires_in":600}`, n)
	}))
	defer server.Close()
	subject := federationJWT(t, "a", now.Add(3*time.Hour))
	p := NewFederationProvider(NewStaticTokenProvider(subject), server.URL)
	p.now = func() time.Time { return now }
	require.Equal(t, "exchange-1", getFederationToken(t, p).AccessToken)
	// Inside the refresh threshold the refresh is attempted and fails. The
	// exchanged token has 4 minutes left, so it is served, not the subject.
	now = now.Add(6 * time.Minute)
	kept := getFederationToken(t, p)
	require.Equal(t, "exchange-1", kept.AccessToken)
	require.EqualValues(t, 2, calls.Load())
	kept.AccessToken = "mutated"
	// The failed refresh is not re-attempted on every call.
	now = now.Add(3 * time.Minute)
	require.Equal(t, "exchange-1", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 2, calls.Load())
	// Once the exchanged token is about to expire, the exchange runs again.
	now = now.Add(time.Minute)
	require.Equal(t, "exchange-3", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 3, calls.Load())
}

func TestFederationCacheCancelledExchangeIsNotCached(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
			return
		}
		_, _ = fmt.Fprint(w, `{"access_token":"success","expires_in":3600}`)
	}))
	defer server.Close()
	defer close(release)
	subject := federationJWT(t, "a", now.Add(time.Hour))
	p := NewFederationProvider(NewStaticTokenProvider(subject), server.URL)
	p.now = func() time.Time { return now }
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan *Token, 1)
	go func() { token, _ := p.GetToken(ctx); result <- token }()
	<-started
	waiterCtx := &notifiedContext{Context: context.Background(), waiting: make(chan struct{})}
	waiterResult := make(chan *Token, 1)
	go func() { token, _ := p.GetToken(waiterCtx); waiterResult <- token }()
	<-waiterCtx.waiting
	cancel()
	require.Equal(t, subject, (<-result).AccessToken)
	require.Equal(t, "success", (<-waiterResult).AccessToken)
	require.Equal(t, "success", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 2, calls.Load())
}

func TestFederationCacheFallbackNearSubjectExpiry(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	subject := federationJWT(t, "a", now.Add(6*time.Minute))
	p := NewFederationProvider(NewStaticTokenProvider(subject), server.URL)
	p.now = func() time.Time { return now }
	getFederationToken(t, p)
	now = now.Add(time.Minute)
	getFederationToken(t, p)
	require.EqualValues(t, 2, calls.Load())
}

func TestFederationCacheConcurrentCoalescing(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		_, _ = fmt.Fprint(w, `{"access_token":"success","expires_in":3600}`)
	}))
	defer server.Close()
	p := NewFederationProvider(NewStaticTokenProvider(federationJWT(t, "a", now.Add(time.Hour))), server.URL)
	p.now = func() time.Time { return now }
	const n = 30
	results := make(chan string, n)
	for i := 0; i < n; i++ {
		go func() {
			token, err := p.GetToken(context.Background())
			if err != nil {
				results <- err.Error()
				return
			}
			value := token.AccessToken
			token.AccessToken = "mutated"
			results <- value
		}()
	}
	<-started
	// One caller is known to have joined the in-flight exchange before it
	// completes, so the shared result and its copy are always exercised.
	waiterCtx := &notifiedContext{Context: context.Background(), waiting: make(chan struct{})}
	waiter := make(chan *Token, 1)
	go func() { token, _ := p.GetToken(waiterCtx); waiter <- token }()
	<-waiterCtx.waiting
	close(release)
	joined := <-waiter
	require.Equal(t, "success", joined.AccessToken)
	joined.AccessToken = "mutated"
	for i := 0; i < n; i++ {
		require.Equal(t, "success", <-results)
	}
	require.Equal(t, "success", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 1, calls.Load())
}

func TestFederationCacheOverlappingSubjects(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	a := federationJWT(t, "a", now.Add(time.Hour))
	b := federationJWT(t, "b", now.Add(time.Hour))
	startedA, startedB := make(chan struct{}), make(chan struct{})
	releaseA, releaseB := make(chan struct{}), make(chan struct{})
	var callsA, callsB atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.FormValue("subject_token") == a {
			callsA.Add(1)
			close(startedA)
			<-releaseA
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if callsB.Add(1) == 1 {
			close(startedB)
		}
		<-releaseB
		_, _ = fmt.Fprint(w, `{"access_token":"exchange-b","expires_in":3600}`)
	}))
	defer server.Close()
	defer func() {
		select {
		case <-releaseA:
		default:
			close(releaseA)
		}
		select {
		case <-releaseB:
		default:
			close(releaseB)
		}
	}()
	base := &federationTestProvider{token: &Token{AccessToken: a}}
	p := NewFederationProvider(base, server.URL)
	p.now = func() time.Time { return now }
	resultA := make(chan *Token, 1)
	go func() { token, _ := p.GetToken(context.Background()); resultA <- token }()
	<-startedA
	base.set(&Token{AccessToken: b})
	resultB := make(chan *Token, 2)
	go func() { token, _ := p.GetToken(context.Background()); resultB <- token }()
	<-startedB
	close(releaseA)
	require.Equal(t, a, (<-resultA).AccessToken)
	p.mu.Lock()
	activeB := p.activeFlight == p.flights[b] && p.activeFlight != nil
	p.mu.Unlock()
	require.True(t, activeB, "the older failure must not clear B's in-flight exchange")
	go func() { token, _ := p.GetToken(context.Background()); resultB <- token }()
	close(releaseB)
	require.Equal(t, "exchange-b", (<-resultB).AccessToken)
	require.Equal(t, "exchange-b", (<-resultB).AccessToken)
	require.Equal(t, "exchange-b", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 1, callsA.Load())
	require.EqualValues(t, 1, callsB.Load())
}

func TestFederationCacheSupersededSuccessDoesNotOverwrite(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	a := federationJWT(t, "a", now.Add(time.Hour))
	b := federationJWT(t, "b", now.Add(time.Hour))
	startedA, releaseA := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = r.ParseForm()
		if r.FormValue("subject_token") == a {
			close(startedA)
			<-releaseA
			_, _ = fmt.Fprint(w, `{"access_token":"exchange-a","expires_in":3600}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"access_token":"exchange-b","expires_in":3600}`)
	}))
	defer server.Close()
	defer func() {
		select {
		case <-releaseA:
		default:
			close(releaseA)
		}
	}()
	base := &federationTestProvider{token: &Token{AccessToken: a}}
	p := NewFederationProvider(base, server.URL)
	p.now = func() time.Time { return now }
	resultA := make(chan *Token, 1)
	go func() { token, _ := p.GetToken(context.Background()); resultA <- token }()
	<-startedA
	base.set(&Token{AccessToken: b})
	require.Equal(t, "exchange-b", getFederationToken(t, p).AccessToken)
	close(releaseA)
	require.Equal(t, "exchange-a", (<-resultA).AccessToken)
	require.Equal(t, "exchange-b", getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 2, calls.Load())
}

func TestFederationCacheFallbackSubjectChange(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	a := federationJWT(t, "a", now.Add(time.Hour))
	b := federationJWT(t, "b", now.Add(time.Hour))
	base := &federationTestProvider{token: &Token{AccessToken: a}}
	p := NewFederationProvider(base, server.URL)
	p.now = func() time.Time { return now }
	require.Equal(t, a, getFederationToken(t, p).AccessToken)
	require.Equal(t, a, getFederationToken(t, p).AccessToken)
	base.set(&Token{AccessToken: b})
	require.Equal(t, b, getFederationToken(t, p).AccessToken)
	require.EqualValues(t, 2, calls.Load())
}
