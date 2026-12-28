package tokenprovider

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type blockedRefreshProvider struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
	fail    atomic.Bool
}

func (p *blockedRefreshProvider) Name() string { return "blocked-refresh-test" }

func (p *blockedRefreshProvider) GetToken(ctx context.Context) (*Token, error) {
	if p.calls.Add(1) == 1 {
		close(p.started)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.release:
	}
	if p.fail.Load() {
		return nil, errors.New("refresh failed")
	}
	return &Token{AccessToken: "test-token", ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"read"}}, nil
}

func TestCachedTokenProviderConcurrentRefresh(t *testing.T) {
	const callers = 32
	for _, expired := range []bool{false, true} {
		name := "cold"
		if expired {
			name = "expired"
		}
		t.Run(name, func(t *testing.T) {
			source := &blockedRefreshProvider{started: make(chan struct{}), release: make(chan struct{})}
			p := NewCachedTokenProvider(source)
			if expired {
				p.cache = &Token{AccessToken: "expired", ExpiresAt: time.Now().Add(-time.Minute)}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			type result struct {
				token *Token
				err   error
			}
			results := make(chan result, callers)
			var ready sync.WaitGroup
			ready.Add(callers - 1)
			go func() { token, err := p.GetToken(ctx); results <- result{token, err} }()
			<-source.started
			for i := 1; i < callers; i++ {
				go func() { ready.Done(); token, err := p.GetToken(ctx); results <- result{token, err} }()
			}
			ready.Wait()
			// Hold the source longer than the previous implementation's 50 ms sleep.
			time.Sleep(200 * time.Millisecond)
			close(source.release)
			for i := 0; i < callers; i++ {
				r := <-results
				require.NoError(t, r.err)
				require.Equal(t, "test-token", r.token.AccessToken)
				r.token.Scopes[0] = "caller-mutated"
			}
			require.Equal(t, int32(1), source.calls.Load(), "underlying refresh calls for %d callers", callers)
			cached, err := p.GetToken(ctx)
			require.NoError(t, err)
			require.Equal(t, []string{"read"}, cached.Scopes)
		})
	}
}

func TestCachedTokenProviderCancelledWaiter(t *testing.T) {
	source := &blockedRefreshProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := NewCachedTokenProvider(source)
	leaderCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leader := make(chan error, 1)
	go func() { _, err := p.GetToken(leaderCtx); leader <- err }()
	<-source.started
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer stop()
	_, err := p.GetToken(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, int32(1), source.calls.Load(), "cancelled waiter must not start a second refresh")
	close(source.release)
	require.NoError(t, <-leader)
}

// observedWaitContext signals when a waiting caller evaluates Done.
type observedWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *observedWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestCachedTokenProviderSharesFailureAndRecovers(t *testing.T) {
	source := &blockedRefreshProvider{started: make(chan struct{}), release: make(chan struct{})}
	source.fail.Store(true)
	p := NewCachedTokenProvider(source)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leader := make(chan error, 1)
	go func() { _, err := p.GetToken(ctx); leader <- err }()
	<-source.started
	waiterCtx := &observedWaitContext{Context: ctx, waiting: make(chan struct{})}
	waiter := make(chan error, 1)
	go func() { _, err := p.GetToken(waiterCtx); waiter <- err }()
	select {
	case <-waiterCtx.waiting:
	case <-ctx.Done():
		t.Fatal("waiter did not wait for refresh")
	}
	close(source.release)
	require.ErrorContains(t, <-leader, "refresh failed")
	require.ErrorContains(t, <-waiter, "refresh failed")
	require.Equal(t, int32(1), source.calls.Load())

	// A new request can recover after a failed refresh.
	source.fail.Store(false)
	token, err := p.GetToken(ctx)
	require.NoError(t, err)
	require.Equal(t, "test-token", token.AccessToken)
	require.Equal(t, int32(2), source.calls.Load())
}

func TestCachedTokenProviderCancelledLeaderDoesNotPoisonWaiter(t *testing.T) {
	source := &blockedRefreshProvider{started: make(chan struct{}), release: make(chan struct{})}
	p := NewCachedTokenProvider(source)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	leaderCtx, stop := context.WithCancel(ctx)
	defer stop()
	leader := make(chan error, 1)
	go func() { _, err := p.GetToken(leaderCtx); leader <- err }()
	<-source.started
	waiterCtx := &observedWaitContext{Context: ctx, waiting: make(chan struct{})}
	waiter := make(chan error, 1)
	go func() { _, err := p.GetToken(waiterCtx); waiter <- err }()
	select {
	case <-waiterCtx.waiting:
	case <-ctx.Done():
		t.Fatal("waiter did not wait for refresh")
	}
	stop()
	require.ErrorIs(t, <-leader, context.Canceled)
	close(source.release)
	require.NoError(t, <-waiter)
	require.Equal(t, int32(2), source.calls.Load())
}
