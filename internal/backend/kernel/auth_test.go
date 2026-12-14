package kernel

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

type authenticatorFunc func(*http.Request) error

func (f authenticatorFunc) Authenticate(r *http.Request) error { return f(r) }

func TestExternalHeaders(t *testing.T) {
	const url = "https://h.example:443/sql/1.0/warehouses/abc"
	providerErr := errors.New("provider failed")
	cases := []struct {
		name    string
		set     func(*http.Request) error
		want    [][2]string
		wantErr string
		is      error
	}{
		{
			name: "authorization and extra headers",
			set: func(r *http.Request) error {
				r.Header.Set("Authorization", "Bearer tok-1")
				r.Header.Set("X-Ddf-Probe", "probe")
				r.Header.Add("X-Multi", "a")
				r.Header.Add("X-Multi", "b")
				return nil
			},
			want: [][2]string{{"Authorization", "Bearer tok-1"}, {"X-Ddf-Probe", "probe"}, {"X-Multi", "a"}, {"X-Multi", "b"}},
		},
		{name: "no headers", set: func(*http.Request) error { return nil }},
		{name: "authenticator error is returned unchanged", set: func(*http.Request) error { return providerErr }, is: providerErr},
		{
			name:    "NUL in a value is rejected without echoing it",
			set:     func(r *http.Request) error { r.Header["Authorization"] = []string{"Bearer secret\x00tail"}; return nil },
			wantErr: `header "Authorization" with a NUL byte`,
		},
		{
			name:    "NUL in a name is rejected",
			set:     func(r *http.Request) error { r.Header["X-Bad\x00"] = []string{"v"}; return nil },
			wantErr: "with a NUL byte",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var seen *http.Request
			got, err := externalHeaders(context.Background(), authenticatorFunc(func(r *http.Request) error {
				seen = r
				return tc.set(r)
			}), url)
			require.NotNil(t, seen, "authenticator must be called")
			require.Equal(t, http.MethodPost, seen.Method)
			require.Equal(t, url, seen.URL.String())
			switch {
			case tc.is != nil:
				require.ErrorIs(t, err, tc.is)
			case tc.wantErr != "":
				require.ErrorContains(t, err, tc.wantErr)
				require.NotContains(t, err.Error(), "secret")
			default:
				require.NoError(t, err)
				sort.Slice(got, func(i, j int) bool { return got[i][0] < got[j][0] })
				require.Equal(t, tc.want, got)
			}
		})
	}
}

func TestExternalHeadersFreshRequestPerCall(t *testing.T) {
	calls := 0
	authr := authenticatorFunc(func(r *http.Request) error {
		calls++
		require.Empty(t, r.Header, "each call starts from a fresh request")
		r.Header.Set("Authorization", "Bearer tok")
		return nil
	})
	for i := 0; i < 3; i++ {
		_, err := externalHeaders(context.Background(), authr, "https://h.example:443/p")
		require.NoError(t, err)
	}
	require.Equal(t, 3, calls)
}
