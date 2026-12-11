package dbsql

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenprovider"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/stretchr/testify/require"
)

type countingFederationProvider struct {
	token string
	calls atomic.Int32
}

func (p *countingFederationProvider) GetToken(context.Context) (*tokenprovider.Token, error) {
	p.calls.Add(1)
	return &tokenprovider.Token{AccessToken: p.token}, nil
}

func (p *countingFederationProvider) Name() string { return "test-provider" }

func TestKernelFederationConfig(t *testing.T) {
	for _, clientID := range []string{"", "test-client"} {
		for _, option := range []struct {
			name  string
			apply ConnOption
		}{
			{"custom CA", WithKernelTrustedCerts([]byte("test-ca"))},
			{"proxy", WithKernelProxy(KernelProxy{URL: "http://localhost:3128"})},
			{"client certificate", WithKernelClientCertificate([]byte("cert"), []byte("key"))},
			{"hostname skip", WithKernelSkipHostnameVerify()},
		} {
			t.Run(clientID+"/"+option.name, func(t *testing.T) {
				p := &countingFederationProvider{token: "synthetic"}
				c := baseKernelConfig()
				WithFederatedTokenProviderAndClientID(p, clientID)(c)
				option.apply(c)
				a, err := validateKernelConfig(c)
				require.NoError(t, err)
				require.Equal(t, kernel.AuthExternal, a.Mode)
				require.True(t, a.ExternalFederation)
				require.Equal(t, clientID, a.FederationClientID)
				require.Zero(t, p.calls.Load(), "validation must not fetch a token")
				r, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
				require.NoError(t, err)
				require.NoError(t, a.Authenticator.Authenticate(r))
				require.EqualValues(t, 1, p.calls.Load())
				require.True(t, r.Header.Get("Authorization") == "Bearer synthetic")
			})
		}
	}
	p := &countingFederationProvider{token: "synthetic"}
	c := baseKernelConfig()
	WithFederatedTokenProvider(p)(c)
	WithAuthenticator(nonPATAuth{})(c)
	a, err := validateKernelConfig(c)
	require.NoError(t, err)
	require.False(t, a.ExternalFederation)
	require.Equal(t, nonPATAuth{}, a.Authenticator)
	require.Zero(t, p.calls.Load())
}
