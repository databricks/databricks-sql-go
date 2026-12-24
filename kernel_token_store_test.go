package dbsql

// Untagged (no cgo): the WithTokenStore wiring and its validation run in the
// default CGO_ENABLED=0 build. The cgo bridge is tested under the kernel tags.

import (
	"context"
	"errors"
	"testing"

	"golang.org/x/oauth2"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenstore"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
)

// stubTokenStore is a comparable TokenStore, so tests can check which store was forwarded.
type stubTokenStore struct{}

func (stubTokenStore) Load(context.Context, tokenstore.TokenKey) (*oauth2.Token, error) {
	return nil, nil
}

func (stubTokenStore) Save(context.Context, tokenstore.TokenKey, *oauth2.Token) error {
	return nil
}

func TestValidateKernelConfigTokenStore(t *testing.T) {
	t.Run("U2M accepts a token store", func(t *testing.T) {
		c := baseKernelConfig()
		c.AccessToken = ""
		c.Authenticator = fakeU2MAuth{id: "ignored"}
		c.KernelExperimental = &config.KernelExperimentalConfig{TokenStore: stubTokenStore{}}
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("U2M with a token store should validate, got %v", err)
		}
		if a.Mode != kernel.AuthU2M {
			t.Errorf("auth mode = %v, want U2M", a.Mode)
		}
	})

	for _, tc := range []struct {
		name string
		auth func(c *config.Config)
	}{
		{"PAT", func(c *config.Config) {}},
		{"M2M", func(c *config.Config) {
			c.AccessToken = ""
			c.Authenticator = fakeM2MAuth{id: "client", secret: "secret"}
		}},
		{"external authenticator", func(c *config.Config) {
			c.AccessToken = ""
			c.Authenticator = nonPATAuth{}
		}},
	} {
		t.Run(tc.name+" rejects a token store", func(t *testing.T) {
			c := baseKernelConfig()
			tc.auth(c)
			c.KernelExperimental = &config.KernelExperimentalConfig{TokenStore: stubTokenStore{}}
			_, err := validateKernelConfig(c)
			if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
				t.Fatalf("err = %v, want ErrInvalidKernelConfig", err)
			}
		})
	}
}

func TestBuildKernelConfigForwardsTokenStore(t *testing.T) {
	c := baseKernelConfig()
	c.KernelExperimental = &config.KernelExperimentalConfig{TokenStore: stubTokenStore{}}
	kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthU2M, ClientID: u2mKernelClientID})
	if kc.TokenStore != (stubTokenStore{}) {
		t.Errorf("kernel.Config.TokenStore = %v, want the configured store", kc.TokenStore)
	}
}

func TestKernelExperimentalDeepCopyKeepsTokenStore(t *testing.T) {
	orig := &config.KernelExperimentalConfig{TokenStore: stubTokenStore{}}
	if cp := orig.DeepCopy(); cp.TokenStore != (stubTokenStore{}) {
		t.Errorf("DeepCopy lost TokenStore: %v", cp.TokenStore)
	}
}

// A nil store must not opt the connection into the kernel-only options, or the
// Thrift path would reject a connection that asked for no store at all.
func TestWithTokenStoreNilIsANoOp(t *testing.T) {
	c := config.WithDefaults()
	WithTokenStore(nil)(c)
	if c.KernelExperimental != nil {
		t.Errorf("WithTokenStore(nil) allocated KernelExperimental: %+v", c.KernelExperimental)
	}
}
