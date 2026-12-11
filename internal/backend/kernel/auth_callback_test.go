//go:build cgo && databricks_kernel

package kernel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenprovider"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	"github.com/stretchr/testify/require"
)

// authSeen is one request the fake SEA server received.
type authSeen struct{ method, path, authorization, probe, userAgent string }

// authServer is a minimal SEA endpoint that records the auth headers of every
// request. A statement whose SQL contains SLOW stays RUNNING until cancelled.
type authServer struct {
	*httptest.Server
	mu          sync.Mutex
	seen        []authSeen
	cancelled   atomic.Bool
	pollWait    chan struct{}
	pollStarted chan struct{}
	pollOnce    sync.Once
	cancelOnce  sync.Once
}

func (s *authServer) requests() []authSeen {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]authSeen(nil), s.seen...)
}

func newAuthServer(t *testing.T) *authServer {
	t.Helper()
	payload := batchTestIPC(t, 1)
	s := &authServer{}
	s.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.seen = append(s.seen, authSeen{r.Method, r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("X-Ddf-Probe"), r.Header.Get("User-Agent")})
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			_, _ = io.WriteString(w, `{"session_id":"auth-session"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements") && strings.Contains(string(body), "SLOW"):
			_, _ = io.WriteString(w, `{"statement_id":"slow","status":{"state":"RUNNING"}}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"statement_id": "fast", "status": map[string]any{"state": "SUCCEEDED"},
				"manifest": map[string]any{
					"format": "ARROW_STREAM", "total_chunk_count": 1, "total_row_count": 3,
					"schema": map[string]any{"column_count": 3, "columns": []map[string]any{
						{"name": "boolean", "type_name": "BOOLEAN", "type_text": "BOOLEAN", "position": 0},
						{"name": "float", "type_name": "FLOAT", "type_text": "FLOAT", "position": 1},
						{"name": "double", "type_name": "DOUBLE", "type_text": "DOUBLE", "position": 2},
					}},
				},
				"result": map[string]any{"chunk_index": 0, "row_offset": 0, "row_count": 3, "attachment": base64.StdEncoding.EncodeToString(payload)},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements/slow/cancel"):
			s.cancelled.Store(true)
			if s.pollWait != nil {
				s.cancelOnce.Do(func() { close(s.pollWait) })
			}
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/statements/slow"):
			if s.pollStarted != nil {
				s.pollOnce.Do(func() { close(s.pollStarted) })
			}
			if s.pollWait != nil {
				select {
				case <-s.pollWait:
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
				}
			}
			state := "RUNNING"
			if s.cancelled.Load() {
				state = "CANCELED"
			}
			_, _ = fmt.Fprintf(w, `{"statement_id":"slow","status":{"state":%q}}`, state)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *authServer) backend(authr authenticatorFunc) *KernelBackend {
	enabled := false
	return New(Config{
		Host: s.URL, HTTPPath: "/sql/1.0/warehouses/auth",
		Auth:          Auth{Mode: AuthExternal, Authenticator: authr, RequestURL: s.URL + "/sql/1.0/warehouses/auth"},
		UserAgent:     "ddf-driver-ua",
		TLSSkipVerify: true, RequestTimeout: 5 * time.Second,
		Retry:     &RetryConfig{MinWait: time.Millisecond, MaxWait: time.Millisecond, MaxRetries: 0},
		Telemetry: &TelemetryConfig{Enabled: &enabled},
	})
}

// waitForCloses waits until n statement-close DELETEs arrived: the kernel sends
// them fire-and-forget, so they can otherwise race the assertions.
func (s *authServer) waitForCloses(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		got := 0
		for _, r := range s.requests() {
			if r.method == http.MethodDelete && strings.HasSuffix(r.path, "/statements/fast") {
				got++
			}
		}
		return got >= n
	}, 5*time.Second, 5*time.Millisecond)
}

func runStatement(t *testing.T, k *KernelBackend, ctx context.Context, sql string) error {
	t.Helper()
	op, err := k.Execute(ctx, backend.ExecRequest{Query: sql})
	if err != nil {
		return err
	}
	_, closeErr := op.Close(context.Background())
	return closeErr
}

// AC-2 / AC-3: the authenticator runs on every kernel request with a fresh value,
// extra headers reach the wire, and driver-managed headers cannot be overridden.
// With DriverSystemConfiguration set, as kernel_config.go does in production, the
// kernel's feature-flag GET (cold cache) is the first authenticated request.
func TestExternalAuthPerRequestHeaders(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dsc       *DriverSystemConfiguration
		firstPath string
		want      int
	}{
		{name: "no driver system configuration", firstPath: "/sessions", want: 8},
		{
			name:      "feature-flag GET consumes the pre-flight value",
			dsc:       &DriverSystemConfiguration{DriverName: "databricks-sql-go", DriverVersion: "ddf-auth-ff"},
			firstPath: "/connector-service/feature-flags/GOLANG/ddf-auth-ff",
			want:      9,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newAuthServer(t)
			var calls atomic.Int32
			k := s.backend(func(r *http.Request) error {
				n := calls.Add(1)
				r.Header.Set("Authorization", fmt.Sprintf("Bearer tok-%d", n))
				r.Header.Set("X-Ddf-Probe", "probe")
				r.Header.Set("User-Agent", "provider-override")
				return nil
			})
			k.cfg.DriverSystemConfiguration = tc.dsc
			// A per-test org id keeps the kernel's process-wide flag cache cold.
			k.cfg.HTTPPath += fmt.Sprintf("?o=%d", time.Now().UnixNano())
			require.NoError(t, k.OpenSession(context.Background()))
			for i := 0; i < 3; i++ {
				require.NoError(t, runStatement(t, k, context.Background(), "SELECT 1"))
			}
			s.waitForCloses(t, 3)
			require.NoError(t, k.CloseSession(context.Background()))

			// The kernel's pre-flight at open (session.rs) calls the authenticator
			// once and hands that value to the first request, so there is exactly
			// one call per request: the first request (the feature-flag GET when
			// configured, else session open) carries tok-1 and every request a
			// distinct value.
			seen := s.requests()
			require.Len(t, seen, tc.want, "[feature-flag GET,] session, 3x (statement + close), session close")
			require.Equal(t, int(calls.Load()), len(seen), "one authenticator call per request, no kernel cache")
			require.True(t, strings.HasSuffix(seen[0].path, tc.firstPath), "first request %s %s", seen[0].method, seen[0].path)
			require.Equal(t, "Bearer tok-1", seen[0].authorization, "the first request reuses the pre-flight value")
			tokens := map[string]bool{}
			for i, r := range seen {
				require.False(t, tokens[r.authorization], "request %d reused %s", i, r.authorization)
				tokens[r.authorization] = true
				require.Equal(t, "probe", r.probe)
				require.Contains(t, r.userAgent, "ddf-driver-ua", "provider must not override User-Agent")
			}
		})
	}
}

// AC-P1: the bridge adds no requests: the same workload sends exactly the
// requests the kernel PAT path sends.
func TestExternalAuthNoExtraRequests(t *testing.T) {
	workload := func(s *authServer, k *KernelBackend) []string {
		require.NoError(t, k.OpenSession(context.Background()))
		for i := 0; i < 3; i++ {
			require.NoError(t, runStatement(t, k, context.Background(), "SELECT 1"))
		}
		s.waitForCloses(t, 3)
		require.NoError(t, k.CloseSession(context.Background()))
		var out []string
		for _, r := range s.requests() {
			out = append(out, r.method+" "+r.path)
		}
		sort.Strings(out) // statement closes are fire-and-forget, so order varies
		return out
	}
	patServer := newAuthServer(t)
	pat := patServer.backend(nil)
	pat.cfg.Auth = Auth{Mode: AuthPAT, Token: "dapi-ddf"}
	external := newAuthServer(t)
	got := workload(external, external.backend(func(r *http.Request) error {
		r.Header.Set("Authorization", "Bearer dapi-ddf")
		return nil
	}))
	require.Equal(t, workload(patServer, pat), got)
}

// AC-4: an authenticator error fails open fast with its message and nothing is sent.
func TestExternalAuthErrorAtOpen(t *testing.T) {
	s := newAuthServer(t)
	var calls atomic.Int32
	sentinel := errors.New("ddf-authenticator-broken")
	k := s.backend(func(*http.Request) error {
		calls.Add(1)
		return sentinel
	})
	k.cfg.Retry = nil // the kernel's default retry policy: a provider error is still not retried
	err := k.OpenSession(context.Background())
	require.ErrorContains(t, err, "ddf-authenticator-broken")
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, int32(1), calls.Load(), "fail fast: one call, no retry (Thrift retried 3x)")
	require.Empty(t, s.requests(), "nothing sent without a credential")
}

// AC-4: a failure after a successful open fails only that operation, without a
// retry of the authenticator. The session stays valid (conn.IsValid, so
// database/sql keeps the pooled conn) and the next operation reuses it.
func TestExternalAuthErrorMidSession(t *testing.T) {
	s := newAuthServer(t)
	var calls atomic.Int32
	var fail atomic.Bool
	sentinel := errors.New("ddf-mid-session-failure")
	k := s.backend(func(r *http.Request) error {
		calls.Add(1)
		if fail.Load() {
			return sentinel
		}
		r.Header.Set("Authorization", "Bearer ok")
		return nil
	})
	k.cfg.Retry = nil // the kernel's default retry policy: a provider error is still not retried
	require.NoError(t, k.OpenSession(context.Background()))
	require.NoError(t, runStatement(t, k, context.Background(), "SELECT 1"))
	s.waitForCloses(t, 1)
	fail.Store(true)
	before, sent := calls.Load(), len(s.requests())
	err := runStatement(t, k, context.Background(), "SELECT 1")
	require.ErrorContains(t, err, "ddf-mid-session-failure")
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, before+1, calls.Load(), "fail fast: one call, no retry loop")
	require.Equal(t, sent, len(s.requests()), "nothing sent with a missing credential")
	require.True(t, k.SessionValid(), "a local provider failure must not evict the session")
	fail.Store(false)
	require.NoError(t, runStatement(t, k, context.Background(), "SELECT 1"))
	s.waitForCloses(t, 2)
	require.NoError(t, k.CloseSession(context.Background()))
	opens := 0
	for _, r := range s.requests() {
		if r.method == http.MethodPost && strings.HasSuffix(r.path, "/sessions") {
			opens++
		}
	}
	require.Equal(t, 1, opens, "recovery reuses the same server session")
}

// AC-3: header values the kernel cannot send fail the request and are never echoed.
func TestExternalAuthRejectsInvalidValues(t *testing.T) {
	for _, value := range []string{"Bearer secret\r\nX-Evil: 1", "Bearer secret\x00tail"} {
		t.Run(fmt.Sprintf("%q", value[len(value)-5:]), func(t *testing.T) {
			s := newAuthServer(t)
			k := s.backend(func(r *http.Request) error {
				r.Header["Authorization"] = []string{value}
				return nil
			})
			err := k.OpenSession(context.Background())
			require.Error(t, err)
			require.NotContains(t, err.Error(), "secret")
			for _, r := range s.requests() {
				require.NotContains(t, r.authorization, "secret")
			}
		})
	}
}

// AC-6: the driver's own federation wrapper runs inside the bridge: an RFC 8693
// exchange per request (Go's Thrift cadence), the exchanged token on the wire,
// client_id forwarded, fallback to the original token on refusal, and no second
// exchange by the kernel.
func TestExternalAuthFederation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		refuse   bool
		clientID string
	}{
		{name: "exchange success"},
		{name: "exchange success with client id", clientID: "ddf-client"},
		{name: "refused exchange falls back", refuse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var exchanges atomic.Int32
			var badExchange atomic.Value
			oidc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := exchanges.Add(1)
				_ = r.ParseForm()
				if r.URL.Path != "/oidc/v1/token" || r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" ||
					!strings.HasPrefix(r.Form.Get("subject_token"), "eyJ") || r.Form.Get("client_id") != tc.clientID {
					badExchange.Store(fmt.Sprintf("%s grant=%s client_id=%q", r.URL.Path, r.Form.Get("grant_type"), r.Form.Get("client_id")))
				}
				if tc.refuse {
					http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
					return
				}
				_, _ = fmt.Fprintf(w, `{"access_token":"exchanged-%d","token_type":"Bearer","expires_in":3600}`, n)
			}))
			defer oidc.Close()

			var subjects atomic.Int32
			base := tokenprovider.NewExternalTokenProvider(func() (string, error) {
				return foreignJWT(int(subjects.Add(1))), nil
			})
			var provider tokenprovider.TokenProvider = tokenprovider.NewFederationProvider(base, oidc.URL)
			if tc.clientID != "" {
				provider = tokenprovider.NewFederationProviderWithClientID(base, oidc.URL, tc.clientID)
			}
			authr := tokenprovider.NewAuthenticator(provider)

			s := newAuthServer(t)
			k := s.backend(authr.Authenticate)
			require.NoError(t, k.OpenSession(context.Background()))
			require.NoError(t, runStatement(t, k, context.Background(), "SELECT 1"))
			s.waitForCloses(t, 1)
			require.NoError(t, k.CloseSession(context.Background()))

			// The pre-flight value serves session open (see
			// TestExternalAuthPerRequestHeaders), so one exchange per request.
			require.Nil(t, badExchange.Load(), "unexpected exchange request")
			seen := s.requests()
			require.Len(t, seen, 4, "session, statement, statement close, session close")
			require.Equal(t, int(exchanges.Load()), len(seen), "one driver exchange per request, none by the kernel")
			require.Equal(t, int(subjects.Load()), len(seen), "base token fetched per request (no cache, as on Thrift)")
			want := map[string]bool{}
			for n := 1; n <= len(seen); n++ {
				if tc.refuse {
					want["Bearer "+foreignJWT(n)] = true
				} else {
					want[fmt.Sprintf("Bearer exchanged-%d", n)] = true
				}
			}
			for i, r := range seen {
				require.True(t, want[r.authorization], "request %d %s carried %.40s", i, r.path, r.authorization)
				delete(want, r.authorization)
			}
		})
	}
}

// foreignJWT is an unsigned JWT from an issuer other than the workspace, which
// the federation wrapper exchanges. n makes each token distinct.
func foreignJWT(n int) string {
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		enc([]byte(fmt.Sprintf(`{"iss":"https://idp.example","sub":"ddf-subject","jti":"%d","exp":4102444800}`, n))) + "."
}

// AC-8: parallel connections share one authenticator through cgo handles without
// deadlock, and cancelling a running statement sends a cancel that carries the
// provider credential.
func TestExternalAuthConcurrencyAndCancel(t *testing.T) {
	s := newAuthServer(t)
	s.pollWait = make(chan struct{})
	s.pollStarted = make(chan struct{})
	var calls atomic.Int32
	authr := authenticatorFunc(func(r *http.Request) error {
		if err := r.Context().Err(); err != nil {
			return err
		}
		r.Header.Set("Authorization", fmt.Sprintf("Bearer tok-%d", calls.Add(1)))
		return nil
	})
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			k := s.backend(authr)
			if err := k.OpenSession(context.Background()); err != nil {
				errs <- err
				return
			}
			errs <- runStatement(t, k, context.Background(), "SELECT 1")
			errs <- k.CloseSession(context.Background())
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("parallel connections deadlocked")
	}
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	k := s.backend(authr)
	require.NoError(t, k.OpenSession(context.Background()))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- runStatement(t, k, ctx, "SELECT SLOW") }()
	select {
	case <-s.pollStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("poll did not start")
	}
	start := time.Now()
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(4 * time.Second):
		t.Fatal("cancel did not unblock the poll")
	}
	require.Less(t, time.Since(start), 2*time.Second)
	require.NoError(t, k.CloseSession(context.Background()))
	var cancelAuth string
	for _, r := range s.requests() {
		if strings.HasSuffix(r.path, "/statements/slow/cancel") {
			cancelAuth = r.authorization
		}
	}
	require.True(t, strings.HasPrefix(cancelAuth, "Bearer tok-"), "cancel request carries the provider credential, got %q", cancelAuth)
}

// A detached cancel can overlap the next execute on the same connection.
func TestExternalAuthOverlappingCancelKeepsCallContexts(t *testing.T) {
	type key struct{}
	s := newAuthServer(t)
	s.pollWait = make(chan struct{})
	oldBase := context.WithValue(context.Background(), key{}, "old")
	var oldCtx context.Context
	cancelEntered := make(chan struct{})
	releaseCancel := make(chan struct{})
	var entered sync.Once
	newSeen := make(chan string, 1)
	k := s.backend(func(r *http.Request) error {
		value, _ := r.Context().Value(key{}).(string)
		if value == "old" && oldCtx.Err() != nil && r.Context().Err() == nil {
			entered.Do(func() { close(cancelEntered) })
			select {
			case <-releaseCancel:
			case <-r.Context().Done():
				return r.Context().Err()
			}
		}
		if value == "new" {
			select {
			case newSeen <- value:
			default:
			}
		}
		r.Header.Set("Authorization", "Bearer ok")
		return nil
	})
	queryTimeout := 1200 * time.Millisecond
	k.cfg.ClientQueryTimeout = &queryTimeout
	require.NoError(t, k.OpenSession(context.Background()))
	var cancel context.CancelFunc
	oldCtx, cancel = context.WithTimeout(oldBase, 300*time.Millisecond)
	defer cancel()
	defer func() {
		select {
		case <-releaseCancel:
		default:
			close(releaseCancel)
		}
		_ = k.CloseSession(context.Background())
	}()
	oldDone := make(chan error, 1)
	go func() { oldDone <- runStatement(t, k, oldCtx, "SELECT SLOW") }()
	select {
	case <-cancelEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("cancel provider was not entered")
	}
	select {
	case err := <-oldDone:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(8 * time.Second):
		t.Fatal("first execute did not return while cancel was blocked")
	}
	newCtx := context.WithValue(context.Background(), key{}, "new")
	require.NoError(t, runStatement(t, k, newCtx, "SELECT 1"))
	select {
	case value := <-newSeen:
		require.Equal(t, "new", value)
	case <-time.After(2 * time.Second):
		t.Fatal("second execute did not receive its own context")
	}
	close(releaseCancel)
	require.Eventually(t, s.cancelled.Load, 4*time.Second, 10*time.Millisecond)
}

func TestQueryCallContextLifetime(t *testing.T) {
	type key struct{}
	s := newAuthServer(t)
	var fail atomic.Bool
	k := s.backend(func(r *http.Request) error {
		if fail.Load() {
			return errors.New("provider failed")
		}
		r.Header.Set("Authorization", "Bearer test")
		return nil
	})
	require.NoError(t, k.OpenSession(context.Background()))
	defer k.CloseSession(context.Background())

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, "query"))
	op, err := k.Execute(ctx, backend.ExecRequest{Query: "SELECT 1"})
	require.NoError(t, err)
	ko := op.(*kernelOp)
	id := ko.callContextID
	require.NotZero(t, id)
	cancel()
	require.NoError(t, lookupCallContext(id).Err())
	require.Equal(t, "query", lookupCallContext(id).Value(key{}))
	rows, err := op.Results(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, rows.Close())
	require.ErrorIs(t, ko.resultsCtx.Err(), context.Canceled)
	require.Equal(t, context.Background(), lookupCallContext(id))
	_, err = op.Close(context.Background())
	require.NoError(t, err)

	op, err = k.Execute(context.WithValue(context.Background(), key{}, "operation-close"), backend.ExecRequest{Query: "SELECT 1"})
	require.NoError(t, err)
	ko = op.(*kernelOp)
	id = ko.callContextID
	require.NotZero(t, id)
	_, err = op.Close(context.Background())
	require.NoError(t, err)
	require.Equal(t, context.Background(), lookupCallContext(id))

	fail.Store(true)
	_, err = k.Execute(context.WithValue(context.Background(), key{}, "failed-execute"), backend.ExecRequest{Query: "SELECT 1"})
	require.Error(t, err)
	fail.Store(false)
	callContexts.Range(func(_, value any) bool {
		require.NotEqual(t, "failed-execute", value.(context.Context).Value(key{}), "failed execute leaked its context")
		return true
	})
}

func TestExternalAuthRequestContextTimeout(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		e := &externalAuth{timeout: timeout}
		ctx, cancel := e.requestContext(0)
		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline)
		cancel()
	}
	e := &externalAuth{timeout: 40 * time.Millisecond}
	ctx, cancel := e.requestContext(0)
	defer cancel()
	select {
	case <-ctx.Done():
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("client timeout did not reach provider context")
	}
}

// The production setter on an unopened config: freeing the config runs the
// kernel's release callback, which deletes the handle.
func TestSetAuthExternal(t *testing.T) {
	authr := authenticatorFunc(func(*http.Request) error { return nil })
	require.NoError(t, trySetAuth(Auth{Mode: AuthExternal, Authenticator: authr, RequestURL: "https://h.example:443/p"}))
}

func TestSetAuthExternalFederationFailure(t *testing.T) {
	err := trySetFederationWithoutExternal()
	require.Error(t, err)
	require.ErrorContains(t, err, "set_auth_external_federation")
}
