package dbsql

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth/pat"
	"github.com/databricks/databricks-sql-go/v2/auth/tokenprovider"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/databricks/databricks-sql-go/v2/internal/client"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
)

// nonPATAuth stands in for any non-PAT, non-OAuth authenticator (token-provider /
// external / static) — the kernel backend routes it through the External bridge. It
// implements neither kernel.M2MCredentialsProvider nor kernel.U2MCredentialsProvider.
type nonPATAuth struct{}

func (nonPATAuth) Authenticate(*http.Request) error { return nil }

// fakeM2MAuth / fakeU2MAuth implement the credential-provider interfaces the kernel
// backend asserts on. Used instead of the real m2m/u2m authenticators in unit tests
// because the real u2m.NewAuthenticator does live OIDC discovery at construction
// (needs a resolvable host); the kernel only needs the interface, so a fake is both
// sufficient and hermetic. The real authenticators' method implementations are
// trivial field returns (verified in auth/oauth/{m2m,u2m}).
type fakeM2MAuth struct {
	id, secret string
	scopes     []string
}

func (fakeM2MAuth) Authenticate(*http.Request) error   { return nil }
func (f fakeM2MAuth) M2MCredentials() (string, string) { return f.id, f.secret }
func (f fakeM2MAuth) M2MScopes() []string              { return f.scopes }

type fakeU2MAuth struct{ id string }

func (fakeU2MAuth) Authenticate(*http.Request) error { return nil }
func (f fakeU2MAuth) U2MClientID() string            { return f.id }

func baseKernelConfig() *config.Config {
	c := config.WithDefaults()
	c.Host = "h.databricks.com"
	c.Port = 443
	c.HTTPPath = "/sql/1.0/warehouses/abc"
	c.AccessToken = "dapi-x"
	return c
}

// validateKernelConfig enforces the kernel backend's "nothing silently ignored"
// contract: unsupported options are rejected loudly and the PAT is resolved. This
// is pure Go (no cgo), so these run in the default CGO_ENABLED=0 build.
func TestValidateKernelConfig(t *testing.T) {
	t.Run("supported config ok", func(t *testing.T) {
		c := baseKernelConfig()
		c.SessionParams = map[string]string{"QUERY_TAGS": "a:1"}
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("a supported config should validate, got %v", err)
		}
	})

	t.Run("catalog accepted (applied post-connect via USE CATALOG)", func(t *testing.T) {
		c := baseKernelConfig()
		c.Catalog = "main"
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("initial catalog is now forwarded (USE CATALOG post-connect), want no error, got %v", err)
		}
	})

	t.Run("schema accepted (applied post-connect via USE SCHEMA)", func(t *testing.T) {
		c := baseKernelConfig()
		c.Schema = "sys"
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("initial schema is now forwarded (USE SCHEMA post-connect), want no error, got %v", err)
		}
	})

	t.Run("metric view accepted (folded into session conf)", func(t *testing.T) {
		c := baseKernelConfig()
		c.EnableMetricViewMetadata = true
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("metric-view metadata is now forwarded backend-neutrally, want no error, got %v", err)
		}
	})

	t.Run("client query timeout accepted and kept separate from server timeout", func(t *testing.T) {
		c := baseKernelConfig()
		timeout := 2 * time.Second
		c.ClientQueryTimeout = &timeout
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("client query timeout should validate on the kernel path, got %v", err)
		}
	})

	t.Run("PAT resolves to a PAT auth descriptor", func(t *testing.T) {
		c := baseKernelConfig() // AccessToken = "dapi-x"
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("PAT should validate, got %v", err)
		}
		if a.Mode != kernel.AuthPAT || a.Token != "dapi-x" {
			t.Errorf("auth = %+v, want mode=PAT token=dapi-x", a)
		}
	})

	// The still-unsupported options must (a) error and (b) wrap ErrNotSupportedByKernel,
	// since that sentinel is the documented programmatic fallback-detection contract —
	// asserting only err != nil would let a dropped or malformed %w wrap ship green.
	// Table-driven so a new rejection is covered by adding one row. (Catalog/schema/
	// metric-view moved to forwarded above; a non-PAT authenticator is also
	// sentinel-wrapped but needs its own AccessToken="" setup, so it's asserted separately below.)
	rejections := []struct {
		name string
		mut  func(*config.Config)
	}{
		{"query timeout", func(c *config.Config) { c.QueryTimeout = 30 * time.Second }},
		{"non-https protocol", func(c *config.Config) { c.Protocol = "http" }},
	}
	for _, tc := range rejections {
		t.Run(tc.name+" rejected", func(t *testing.T) {
			c := baseKernelConfig()
			tc.mut(c)
			_, err := validateKernelConfig(c)
			if err == nil {
				t.Fatalf("expected an error when %s is set", tc.name)
			}
			if !errors.Is(err, dbsqlerr.ErrNotSupportedByKernel) {
				t.Errorf("%s rejection should wrap ErrNotSupportedByKernel, got %v", tc.name, err)
			}
		})
	}

	t.Run("PAT via WithAuthenticator resolves the token", func(t *testing.T) {
		c := baseKernelConfig()
		c.AccessToken = ""
		c.Authenticator = &pat.PATAuth{AccessToken: "dapi-y"}
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("PAT via WithAuthenticator should validate, got %v", err)
		}
		if a.Mode != kernel.AuthPAT || a.Token != "dapi-y" {
			t.Errorf("auth = %+v, want mode=PAT token=dapi-y (sourced from the authenticator)", a)
		}
	})

	t.Run("OAuth M2M resolves to an M2M descriptor", func(t *testing.T) {
		c := baseKernelConfig()
		c.AccessToken = ""
		// An M2M authenticator is the single source of truth; resolveKernelAuth reads
		// the creds off it via the auth.M2MCredentialsProvider interface.
		c.Authenticator = fakeM2MAuth{id: "cid", secret: "sec", scopes: []string{"all-apis"}}
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("M2M should validate, got %v", err)
		}
		if a.Mode != kernel.AuthM2M || a.ClientID != "cid" || a.ClientSecret != "sec" {
			t.Errorf("auth = %+v, want mode=M2M clientID=cid clientSecret=sec", a)
		}
	})

	t.Run("OAuth M2M forwards custom scopes", func(t *testing.T) {
		c := baseKernelConfig()
		c.AccessToken = ""
		c.Authenticator = fakeM2MAuth{id: "cid", secret: "sec", scopes: []string{"sql", "custom-scope"}}
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("M2M with custom scopes should validate, got %v", err)
		}
		if want := []string{"sql", "custom-scope"}; !reflect.DeepEqual(a.Scopes, want) {
			t.Errorf("M2M scopes = %v, want %v", a.Scopes, want)
		}
	})

	t.Run("OAuth U2M resolves to a U2M descriptor", func(t *testing.T) {
		c := baseKernelConfig()
		c.AccessToken = ""
		// A U2M authenticator selects the U2M path via the kernel.U2MCredentialsProvider
		// interface. On the kernel path the descriptor is CLOUD-AGNOSTIC: resolveKernelAuth
		// forwards the in-house app + scopes uniformly (it deliberately does NOT read the
		// authenticator's cloud-inferred client id), so an Azure host would resolve to the
		// same values — see the U2M case in resolveKernelAuth. The fake's id here is
		// intentionally NOT what the descriptor carries.
		c.Authenticator = fakeU2MAuth{id: "ignored-cloud-inferred-id"}
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("U2M should validate, got %v", err)
		}
		if a.Mode != kernel.AuthU2M || a.ClientID != u2mKernelClientID {
			t.Errorf("auth = %+v, want mode=U2M clientID=%s (in-house, cloud-agnostic)", a, u2mKernelClientID)
		}
		// The kernel path forwards the fixed in-house scopes for every cloud, not the
		// cloud-specific oauth.GetScopes set (which on Azure would add user_impersonation
		// and derail the kernel's in-house flow to AAD).
		if want := []string{"offline_access", "sql"}; !reflect.DeepEqual(a.Scopes, want) {
			t.Errorf("U2M scopes = %v, want %v (in-house, cloud-agnostic)", a.Scopes, want)
		}
	})

	t.Run("provider APIs resolve to the per-request External bridge", func(t *testing.T) {
		// Each provider API routes through External without a connect-time token snapshot.
		// Federation supplies the base provider and enables the kernel exchange.
		for _, tc := range []struct {
			name  string
			apply func(c *config.Config, getToken func() (string, error))
		}{
			{"WithAuthenticator(custom)", func(c *config.Config, getToken func() (string, error)) {
				WithAuthenticator(tokenprovider.NewAuthenticator(tokenprovider.NewExternalTokenProvider(getToken)))(c)
			}},
			{"WithTokenProvider", func(c *config.Config, getToken func() (string, error)) {
				WithTokenProvider(tokenprovider.NewExternalTokenProvider(getToken))(c)
			}},
			{"WithExternalToken", func(c *config.Config, getToken func() (string, error)) { WithExternalToken(getToken)(c) }},
			{"WithFederatedTokenProvider", func(c *config.Config, getToken func() (string, error)) {
				WithFederatedTokenProvider(tokenprovider.NewExternalTokenProvider(getToken))(c)
			}},
			{"WithFederatedTokenProviderAndClientID", func(c *config.Config, getToken func() (string, error)) {
				WithFederatedTokenProviderAndClientID(tokenprovider.NewExternalTokenProvider(getToken), "federation-client")(c)
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := baseKernelConfig()
				c.AccessToken = ""
				calls := 0
				tc.apply(c, func() (string, error) {
					calls++
					return fmt.Sprintf("tok-%d", calls), nil
				})
				a, err := validateKernelConfig(c)
				if err != nil {
					t.Fatalf("provider API should validate on the kernel path, got %v", err)
				}
				fed, federated := c.Authenticator.(*federatedAuthenticator)
				if a.Mode != kernel.AuthExternal || a.ExternalFederation != federated {
					t.Fatal("incorrect external auth mode or federation setting")
				}
				if federated {
					if a.FederationClientID != fed.clientID {
						t.Fatal("federation client ID was not forwarded")
					}
				} else if a.Authenticator != c.Authenticator {
					t.Fatal("non-federated authenticator was not forwarded")
				}
				if want := "https://h.databricks.com:443/sql/1.0/warehouses/abc"; a.RequestURL != want {
					t.Errorf("RequestURL = %q, want %q", a.RequestURL, want)
				}
				if calls != 0 {
					t.Errorf("validateKernelConfig called the provider %d times, want 0 (no connect-time snapshot)", calls)
				}
				// The authenticator the kernel calls yields a fresh token each time
				// (non-JWT tokens are never exchanged by the federation wrapper).
				for want := 1; want <= 2; want++ {
					req, _ := http.NewRequest(http.MethodPost, a.RequestURL, nil)
					if err := a.Authenticator.Authenticate(req); err != nil {
						t.Fatalf("Authenticate: %v", err)
					}
					if req.Header.Get("Authorization") != fmt.Sprintf("Bearer tok-%d", want) {
						t.Error("provider did not supply the expected authorization header")
					}
				}
			})
		}
	})

	t.Run("external authenticator RequestURL keeps a port written in the host", func(t *testing.T) {
		for _, tc := range []struct {
			host string
			port int
			want string
		}{
			{"::1", 8443, "https://[::1]:8443/sql/1.0/warehouses/abc"},
			{"[::1]", 8443, "https://[::1]:8443/sql/1.0/warehouses/abc"},
			{"127.0.0.1:43337", 443, "https://127.0.0.1:43337/sql/1.0/warehouses/abc"},
			{"h.databricks.com:443", 443, "https://h.databricks.com:443/sql/1.0/warehouses/abc"},
			{"h.databricks.com:443", 8443, "https://h.databricks.com:8443/sql/1.0/warehouses/abc"},
			{"[::1]:443", 443, "https://[::1]:443/sql/1.0/warehouses/abc"},
			{"[::1]:443", 8443, "https://[::1]:8443/sql/1.0/warehouses/abc"},
			{"[::1]:8443", 443, "https://[::1]:8443/sql/1.0/warehouses/abc"},
			// Port 0 is unset to the kernel, which dials 443.
			{"h.databricks.com", 0, "https://h.databricks.com:443/sql/1.0/warehouses/abc"},
			{"h.databricks.com:443", 0, "https://h.databricks.com:443/sql/1.0/warehouses/abc"},
		} {
			c := baseKernelConfig()
			c.AccessToken = ""
			c.Host = tc.host
			c.Port = tc.port
			WithExternalToken(func() (string, error) { return "tok", nil })(c)
			a, err := validateKernelConfig(c)
			if err != nil {
				t.Fatalf("host %q: %v", tc.host, err)
			}
			if a.RequestURL != tc.want {
				t.Errorf("host %q: RequestURL = %q, want %q", tc.host, a.RequestURL, tc.want)
			}
			if _, err := url.Parse(a.RequestURL); err != nil {
				t.Errorf("host %q: RequestURL does not parse: %v", tc.host, err)
			}
		}
	})

	t.Run("last-applied auth wins: M2M then PAT resolves to PAT", func(t *testing.T) {
		// Regression for the auth-mode divergence: cfg.Authenticator is the single
		// source of truth, so setting an M2M authenticator and then a PAT (a later
		// WithAccessToken) must resolve to PAT on the kernel path — matching Thrift's
		// last-writer-wins on cfg.Authenticator. (Previously a parallel OAuth carrier
		// field could keep the kernel on M2M while Thrift used PAT.)
		c := baseKernelConfig()
		c.Authenticator = fakeM2MAuth{id: "cid", secret: "sec"} // earlier
		c.Authenticator = &pat.PATAuth{AccessToken: "dapi-z"}   // later wins
		c.AccessToken = "dapi-z"
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("PAT (last applied) should validate, got %v", err)
		}
		if a.Mode != kernel.AuthPAT || a.Token != "dapi-z" {
			t.Errorf("auth = %+v, want mode=PAT token=dapi-z (last-applied wins)", a)
		}
	})

	t.Run("empty token rejected", func(t *testing.T) {
		// Missing-required-config, NOT an unsupported-feature rejection, so this is
		// intentionally NOT expected to wrap ErrNotSupportedByKernel.
		c := baseKernelConfig()
		c.AccessToken = ""
		c.Authenticator = &pat.PATAuth{AccessToken: ""}
		if _, err := validateKernelConfig(c); err == nil {
			t.Error("expected an error when the resolved PAT is empty")
		}
	})

	t.Run("non-PAT/non-OAuth authenticator resolves to External", func(t *testing.T) {
		c := baseKernelConfig()
		c.AccessToken = ""
		c.Authenticator = nonPATAuth{}
		a, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("a custom authenticator should validate, got %v", err)
		}
		if a.Mode != kernel.AuthExternal || a.Authenticator != c.Authenticator {
			t.Errorf("auth = %+v, want External carrying the custom authenticator", a)
		}
	})

	t.Run("positive retry tuning + maxrows accepted", func(t *testing.T) {
		c := baseKernelConfig()
		c.RetryMax = 8
		c.MaxRows = 5000
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("positive retry/maxrows tuning should validate, got %v", err)
		}
	})

	t.Run("disable retries (WithRetries(-1)) accepted", func(t *testing.T) {
		// The disable form (RetryMax < 0) maps to zero kernel retries via the
		// retry-config setter, so it validates rather than erroring.
		c := baseKernelConfig()
		c.RetryMax = -1
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("WithRetries(-1) (disable) should validate, got %v", err)
		}
	})

	t.Run("default https/443 accepted", func(t *testing.T) {
		c := baseKernelConfig() // WithDefaults sets Protocol=https, Port=443
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("the default https/443 endpoint should validate, got %v", err)
		}
	})

	t.Run("mixed-case HTTP scheme with mTLS rejected before kernel", func(t *testing.T) {
		for _, host := range []string{"http://example.com", "HTTP://example.com", "HtTp://example.com"} {
			t.Run(host, func(t *testing.T) {
				c := baseKernelConfig()
				WithServerHostname(host)(c)
				WithKernelClientCertificate([]byte("cert"), []byte("key"))(c)

				_, err := validateKernelConfig(c)
				if !errors.Is(err, dbsqlerr.ErrNotSupportedByKernel) {
					t.Errorf("mTLS over %q should reject before entering the kernel, got %v", host, err)
				}
			})
		}
	})

	t.Run("mixed-case HTTPS scheme with mTLS accepted", func(t *testing.T) {
		c := baseKernelConfig()
		WithServerHostname("HtTpS://example.com")(c)
		WithKernelClientCertificate([]byte("cert"), []byte("key"))(c)

		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("mTLS over mixed-case HTTPS should validate, got %v", err)
		}
	})

	t.Run("valid WithKernelProxy URL accepted", func(t *testing.T) {
		c := baseKernelConfig()
		WithKernelProxy(KernelProxy{URL: "http://proxy.internal:3128", Username: "u", Password: "p", BypassHosts: "*.internal"})(c)
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("a well-formed proxy URL should validate, got %v", err)
		}
	})

	t.Run("valid WithKernelClientCertificate pair accepted", func(t *testing.T) {
		c := baseKernelConfig()
		WithKernelClientCertificate([]byte("cert"), []byte("key"))(c)
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("a complete mTLS identity should validate, got %v", err)
		}
	})

	t.Run("incomplete WithKernelClientCertificate rejected as ErrInvalidKernelConfig", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cert []byte
			key  []byte
		}{
			{"both empty", nil, nil},
			{"certificate empty", nil, []byte("key")},
			{"key empty", []byte("cert"), nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := baseKernelConfig()
				WithKernelClientCertificate(tc.cert, tc.key)(c)
				_, err := validateKernelConfig(c)
				if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
					t.Errorf("incomplete mTLS identity should be ErrInvalidKernelConfig, got %v", err)
				}
			})
		}
	})

	t.Run("malformed WithKernelProxy URL rejected as ErrInvalidKernelConfig", func(t *testing.T) {
		// A malformed URL must be caught in the Go layer with an errors.Is-able
		// config error, not surface as an opaque "kernel: set_proxy: …" wrap at
		// connect (or, worse, a URL missing a scheme/host that the C ABI can't use).
		for _, tc := range []struct {
			name, proxyURL string
		}{
			{"control chars", "http://a\x7f:3128"}, // url.Parse returns an error
			{"no scheme or host", "proxy:3128"},    // parses, but unusable shape
			{"scheme only", "http://"},             // parses, empty host
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := baseKernelConfig()
				WithKernelProxy(KernelProxy{URL: tc.proxyURL})(c)
				_, err := validateKernelConfig(c)
				if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
					t.Errorf("proxy URL %q should be rejected as ErrInvalidKernelConfig, got %v", tc.proxyURL, err)
				}
			})
		}
	})

	t.Run("non-positive WithKernelMaxConnections rejected as ErrInvalidKernelConfig", func(t *testing.T) {
		for _, value := range []int{0, -1} {
			c := baseKernelConfig()
			WithKernelMaxConnections(value)(c)
			_, err := validateKernelConfig(c)
			if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
				t.Errorf("WithKernelMaxConnections(%d) should be ErrInvalidKernelConfig, got %v", value, err)
			}
		}
	})
}

// kernelConfigFieldDisposition records, for every UserConfig field, how the kernel
// backend treats it. UserConfig is the user-facing option surface ("Only
// UserConfig are currently exposed to users"). Adding a field to config.UserConfig
// without classifying it here fails TestKernelConfigFieldsClassified — forcing a
// deliberate decision (forward it, reject it loudly, or accept it as inert) rather
// than silently dropping it on the kernel path. (TLSConfig and ArrowConfig live on
// the outer config.Config, not
// UserConfig; newKernelBackend reads TLSConfig.InsecureSkipVerify explicitly, and
// the kernel renders decimals exactly regardless of ArrowConfig.)
var kernelConfigFieldDisposition = map[string]string{
	// Forwarded to kernel.Config (see newKernelBackend).
	"Host":          "forwarded",
	"HTTPPath":      "forwarded",
	"WarehouseID":   "forwarded",
	"AccessToken":   "forwarded", // as the resolved PAT (kc.Auth.Token)
	"Authenticator": "forwarded", // resolved to the auth descriptor (PAT/M2M/U2M)
	"Location":      "forwarded",
	"SessionParams": "forwarded",
	"UseKernel":     "forwarded", // the routing flag itself
	// Folded into SessionConf by config.EffectiveSessionParams (metric-view conf),
	// sent identically on both backends.
	"EnableMetricViewMetadata": "forwarded",
	// Applied by shared conn.ExecContext, not native kernel.Config.
	"ReportUnknownRowsAffected": "forwarded",
	// Applied post-connect via USE CATALOG / USE SCHEMA (no kernel config setter).
	"Catalog": "forwarded",
	"Schema":  "forwarded",

	// Rejected loudly by validateKernelConfig.
	"QueryTimeout": "rejected",  // when > 0 (WithTimeout)
	"Protocol":     "rejected",  // kernel is https-only; non-default rejected
	"Port":         "forwarded", // passed to the kernel (set_port), which range-checks and validates it
	"Transport":    "forwarded", // the kernel's host HTTP callback (kernel_session_config_set_http_callback)

	// Forwarded to the kernel's HTTP retry config via kernelRetryConfig →
	// set_retry_config (WithRetries: backoff bounds + max attempts, incl. disable).
	"RetryMax":     "forwarded",
	"RetryWaitMin": "forwarded",
	"RetryWaitMax": "forwarded",

	// Accepted but intentionally inert on the kernel path (documented in doc.go):
	// the kernel manages these internally, below the C ABI, with no user knob.
	"MaxRows":           "inert",
	"UseLz4Compression": "inert", // kernel negotiates compression internally

	// Rides in the forwarded User-Agent header (set_custom_header).
	"UserAgentEntry": "forwarded",

	// Forwarded to kernel-owned telemetry. The Go wrapper interceptor is disabled
	// on the kernel path, but the kernel still needs these knobs for its own
	// telemetry runtime.
	"EnableTelemetry":    "forwarded",
	"TelemetryBatchSize": "forwarded",
	// Forwarded to the kernel's telemetry scheduler on the kernel path.
	"TelemetryFlushInterval":     "forwarded",
	"UseArrowNativeDecimalDSN":   "inert", // DSN carrier; kernel renders decimals exactly regardless
	"TokenCacheEnabledDSN":       "inert", // DSN carrier; forwarded to KernelExperimental.TokenCacheEnabled
	"EnableGeoSpatialSupportDSN": "inert", // DSN carrier; forwarded to KernelExperimental.EnableGeoSpatialSupport

	// Fields promoted from the embedded CloudFetchConfig. The kernel does
	// CloudFetch internally (below the C ABI); each option is
	// classified individually so a new CloudFetch option can't slip the guard.
	"UseCloudFetch":                "forwarded",
	"MaxDownloadThreads":           "forwarded",
	"MaxDownloadThreadsSet":        "forwarded",
	"MaxFilesInMemory":             "inert",
	"MinTimeToExpiry":              "inert",
	"CloudFetchSpeedThresholdMbps": "inert",
	"HTTPClient":                   "inert",
}

// kernelConfigClassifiedNames returns every UserConfig field name the kernel gate
// must account for, flattening anonymous embedded structs (e.g. CloudFetchConfig)
// into their promoted fields — reflect's NumField reports an embed as one field,
// which would hide new sub-fields from the drop guard below.
func kernelConfigClassifiedNames(t reflect.Type) []string {
	var names []string
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Anonymous && f.Type.Kind() == reflect.Struct {
			names = append(names, kernelConfigClassifiedNames(f.Type)...)
			continue
		}
		names = append(names, f.Name)
	}
	return names
}

func TestKernelConfigFieldsClassified(t *testing.T) {
	names := kernelConfigClassifiedNames(reflect.TypeOf(config.UserConfig{}))
	classified := make(map[string]bool, len(names))
	for _, name := range names {
		classified[name] = true
		if _, ok := kernelConfigFieldDisposition[name]; !ok {
			t.Errorf("config.UserConfig field %q (incl. promoted embed fields) is not classified "+
				"for the kernel backend. Add it to kernelConfigFieldDisposition as "+
				"forwarded/rejected/inert (and wire it in validateKernelConfig / newKernelBackend if "+
				"it must be honored) so it isn't silently dropped on the kernel path.", name)
		}
	}
	// Guard the reverse too: a disposition entry for a field that no longer exists
	// is stale.
	for name := range kernelConfigFieldDisposition {
		if !classified[name] {
			t.Errorf("kernelConfigFieldDisposition has %q but config.UserConfig (incl. embeds) no longer does; remove it", name)
		}
	}
}

// buildKernelConfig is the pure config-assembly half of newKernelBackend. The
// experimental KernelExperimental TLS knobs (WithKernelTrustedCerts /
// WithKernelSkipHostnameVerify) are forwarded into kernel.Config ONLY here, and a
// dropped forwarding line would otherwise pass every other test (the reflective
// TestKernelExperimentalFieldsClassified only asserts the disposition map, not the
// runtime copy). These run in the default CGO_ENABLED=0 build.
func TestBuildKernelConfig(t *testing.T) {
	t.Run("client query timeout presence and value forwarded without aliasing", func(t *testing.T) {
		c := baseKernelConfig()
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.ClientQueryTimeout != nil {
			t.Fatalf("omitted ClientQueryTimeout forwarded as %v, want nil", *kc.ClientQueryTimeout)
		}

		timeout := time.Duration(0)
		c.ClientQueryTimeout = &timeout
		kc = buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.ClientQueryTimeout == nil || *kc.ClientQueryTimeout != 0 {
			t.Fatalf("explicit zero ClientQueryTimeout = %v, want pointer to zero", kc.ClientQueryTimeout)
		}
		if kc.ClientQueryTimeout == c.ClientQueryTimeout {
			t.Fatal("buildKernelConfig aliased the driver ClientQueryTimeout pointer")
		}
		timeout = 5 * time.Second
		if *kc.ClientQueryTimeout != 0 {
			t.Errorf("kernel ClientQueryTimeout changed after source mutation: got %v, want 0", *kc.ClientQueryTimeout)
		}
	})

	t.Run("max connections forwarded", func(t *testing.T) {
		c := baseKernelConfig()
		WithKernelMaxConnections(37)(c)
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.MaxConnections != 37 {
			t.Errorf("MaxConnections = %d, want 37", kc.MaxConnections)
		}
	})

	t.Run("geospatial support defaults false and preserves explicit values", func(t *testing.T) {
		c := baseKernelConfig()
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.EnableGeoSpatialSupport {
			t.Fatal("omitted EnableGeoSpatialSupport = true, want default false")
		}

		WithEnableGeoSpatialSupport(false)(c)
		kc = buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.EnableGeoSpatialSupport {
			t.Fatal("explicit EnableGeoSpatialSupport=false was not preserved")
		}

		WithEnableGeoSpatialSupport(true)(c)
		kc = buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if !kc.EnableGeoSpatialSupport {
			t.Fatal("explicit EnableGeoSpatialSupport=true was not preserved")
		}
	})

	t.Run("experimental TLS fields forwarded", func(t *testing.T) {
		c := baseKernelConfig()
		c.KernelExperimental = &config.KernelExperimentalConfig{
			TLSTrustedCertsPEM:      []byte("ca-bundle"),
			TLSClientCertPEM:        []byte("client-cert"),
			TLSClientKeyPEM:         []byte("client-key"),
			TLSClientCertConfigured: true,
			TLSSkipHostnameVerify:   true,
		}
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if got := string(kc.TLSTrustedCertsPEM); got != "ca-bundle" {
			t.Errorf("TLSTrustedCertsPEM = %q, want %q (WithKernelTrustedCerts not forwarded)", got, "ca-bundle")
		}
		if !kc.TLSSkipHostnameVerify {
			t.Error("TLSSkipHostnameVerify = false, want true (WithKernelSkipHostnameVerify not forwarded)")
		}
		if got := string(kc.TLSClientCertPEM); got != "client-cert" {
			t.Errorf("TLSClientCertPEM = %q, want client-cert", got)
		}
		if got := string(kc.TLSClientKeyPEM); got != "client-key" {
			t.Errorf("TLSClientKeyPEM = %q, want client-key", got)
		}
	})

	t.Run("nil KernelExperimental leaves TLS fields zero", func(t *testing.T) {
		c := baseKernelConfig() // KernelExperimental nil
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.TLSTrustedCertsPEM != nil || kc.TLSClientCertPEM != nil ||
			kc.TLSClientKeyPEM != nil || kc.TLSSkipHostnameVerify {
			t.Errorf("expected zero experimental TLS fields with nil KernelExperimental, got %+v", kc)
		}
	})

	t.Run("InsecureSkipVerify maps to blanket TLSSkipVerify", func(t *testing.T) {
		c := baseKernelConfig()
		c.TLSConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // test asserts the mapping, not a real connection
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if !kc.TLSSkipVerify {
			t.Error("TLSSkipVerify = false, want true (TLSConfig.InsecureSkipVerify not mapped)")
		}
	})

	t.Run("core fields + auth forwarded", func(t *testing.T) {
		c := baseKernelConfig()
		c.DriverVersion = "9.8.7-test"
		c.Catalog = "main"
		c.Schema = "sys"
		kauth := kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"}
		kc := buildKernelConfig(c, kauth)
		if kc.Host != c.Host || kc.HTTPPath != c.HTTPPath {
			t.Errorf("host/httpPath not forwarded: got host=%q httpPath=%q", kc.Host, kc.HTTPPath)
		}
		if kc.Catalog != "main" || kc.Schema != "sys" {
			t.Errorf("catalog/schema not forwarded: got catalog=%q schema=%q", kc.Catalog, kc.Schema)
		}
		if kc.Auth.Mode != kauth.Mode || kc.Auth.Token != kauth.Token {
			t.Errorf("auth not forwarded: got %+v, want %+v", kc.Auth, kauth)
		}
		if kc.RequestTimeout != c.ClientTimeout {
			t.Errorf("RequestTimeout = %v, want ClientTimeout %v", kc.RequestTimeout, c.ClientTimeout)
		}
		// UserAgent must be the driver's composed UA, non-empty — else query
		// history mis-attributes SEA-path queries to the kernel's built-in UA.
		if want := client.BuildUserAgent(c); kc.UserAgent == "" || kc.UserAgent != want {
			t.Errorf("UserAgent not forwarded: got %q, want %q", kc.UserAgent, want)
		}
		if kc.DriverSystemConfiguration == nil {
			t.Fatal("DriverSystemConfiguration not forwarded")
		}
		if kc.DriverSystemConfiguration.DriverName != "databricks-sql-go" {
			t.Errorf("DriverSystemConfiguration.DriverName = %q, want databricks-sql-go",
				kc.DriverSystemConfiguration.DriverName)
		}
		if kc.DriverSystemConfiguration.DriverVersion != "9.8.7-test" {
			t.Errorf("DriverSystemConfiguration.DriverVersion = %q, want 9.8.7-test",
				kc.DriverSystemConfiguration.DriverVersion)
		}
		if kc.DriverSystemConfiguration.RuntimeName != "go" {
			t.Errorf("DriverSystemConfiguration.RuntimeName = %q, want go",
				kc.DriverSystemConfiguration.RuntimeName)
		}
	})

	t.Run("kernel telemetry config defaults disabled and omits unset batch size", func(t *testing.T) {
		c := baseKernelConfig()
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.Telemetry == nil {
			t.Fatal("Telemetry not forwarded")
		}
		if kc.Telemetry.Enabled != nil {
			t.Errorf("Telemetry.Enabled = %v, want nil when enableTelemetry is unset", *kc.Telemetry.Enabled)
		}
		if kc.Telemetry.BatchSize != 0 {
			t.Errorf("Telemetry.BatchSize = %d, want 0 when telemetry_batch_size is unset", kc.Telemetry.BatchSize)
		}
	})

	t.Run("kernel telemetry config follows explicit enableTelemetry and batch size", func(t *testing.T) {
		c := baseKernelConfig()
		c.EnableTelemetry = config.NewConfigValue(false)
		c.TelemetryBatchSize = 17
		c.TelemetryFlushInterval = 9 * time.Second
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.Telemetry == nil {
			t.Fatal("Telemetry not forwarded")
		}
		if kc.Telemetry.Enabled == nil || *kc.Telemetry.Enabled {
			t.Errorf("Telemetry.Enabled = %v, want explicit false", kc.Telemetry.Enabled)
		}
		if kc.Telemetry.BatchSize != 17 {
			t.Errorf("Telemetry.BatchSize = %d, want 17", kc.Telemetry.BatchSize)
		}
		if kc.Telemetry.FlushInterval != 9*time.Second {
			t.Errorf("Telemetry.FlushInterval = %v, want 9s", kc.Telemetry.FlushInterval)
		}

		c.EnableTelemetry = config.NewConfigValue(true)
		kc = buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.Telemetry.Enabled == nil || !*kc.Telemetry.Enabled {
			t.Errorf("Telemetry.Enabled = %v, want explicit true", kc.Telemetry.Enabled)
		}
	})

	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("CloudFetch enabled=%v", enabled), func(t *testing.T) {
			c := baseKernelConfig()
			c.UseCloudFetch = enabled
			c.SessionParams = map[string]string{"can_cloud_download": "true", "CLOUDFETCH_ENABLED": "true", "TIMEZONE": "UTC"}
			original := map[string]string{"can_cloud_download": "true", "CLOUDFETCH_ENABLED": "true", "TIMEZONE": "UTC"}
			kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
			if enabled {
				if kc.CloudFetchEnabled != nil {
					t.Fatal("enabled mode must keep the kernel default")
				}
			} else if kc.CloudFetchEnabled == nil || *kc.CloudFetchEnabled {
				t.Fatal("disabled mode must forward the client option")
			}
			if !reflect.DeepEqual(kc.SessionConf, original) || !reflect.DeepEqual(c.SessionParams, original) {
				t.Fatal("session parameters must be preserved for the kernel to interpret")
			}
		})
	}

	t.Run("MaxChunksInMemory injected into kernel SessionConf", func(t *testing.T) {
		c := baseKernelConfig()
		c.KernelExperimental = &config.KernelExperimentalConfig{MaxChunksInMemory: 4}
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if got := kc.SessionConf[config.KernelMaxChunksInMemoryConfKey]; got != "4" {
			t.Errorf("SessionConf[%q] = %q, want %q", config.KernelMaxChunksInMemoryConfKey, got, "4")
		}
	})

	t.Run("unset download window keeps the kernel default", func(t *testing.T) {
		c := baseKernelConfig()
		for _, explicit := range []int{0, -1} {
			c.KernelExperimental = &config.KernelExperimentalConfig{MaxChunksInMemory: explicit}
			kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
			if _, ok := kc.SessionConf[config.KernelMaxChunksInMemoryConfKey]; ok {
				t.Fatal("unset download window must leave the native default in effect")
			}
		}
	})

	for _, tc := range []struct {
		name          string
		threads       int
		rawKey        string
		explicit      int
		wantKey, want string
	}{
		{"explicit ten", 10, "", 0, config.KernelMaxChunksInMemoryConfKey, "10"},
		{"single", 1, "", 0, config.KernelMaxChunksInMemoryConfKey, "1"},
		{"parallel", 4, "", 0, config.KernelMaxChunksInMemoryConfKey, "4"},
		{"above ceiling", 1000, "", 0, config.KernelMaxChunksInMemoryConfKey, "1000"},
		{"raw override", 4, config.KernelMaxChunksInMemoryConfKey, 0, config.KernelMaxChunksInMemoryConfKey, "2"},
		{"uppercase override", 4, "CLOUDFETCH_MAX_CHUNKS_IN_MEMORY", 0, "CLOUDFETCH_MAX_CHUNKS_IN_MEMORY", "2"},
		{"explicit override", 4, "CLOUDFETCH_MAX_CHUNKS_IN_MEMORY", 3, config.KernelMaxChunksInMemoryConfKey, "3"},
	} {
		t.Run("download window "+tc.name, func(t *testing.T) {
			c := baseKernelConfig()
			WithMaxDownloadThreads(tc.threads)(c)
			if tc.rawKey != "" {
				c.SessionParams = map[string]string{tc.rawKey: "2"}
			}
			if tc.explicit > 0 {
				c.KernelExperimental = &config.KernelExperimentalConfig{MaxChunksInMemory: tc.explicit}
			}
			kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
			if got := kc.SessionConf[tc.wantKey]; got != tc.want {
				t.Errorf("window=%q, want %q", got, tc.want)
			}
			if tc.rawKey != "" && c.SessionParams[tc.rawKey] != "2" {
				t.Fatal("mutated caller session parameters")
			}
			if tc.rawKey == "CLOUDFETCH_MAX_CHUNKS_IN_MEMORY" && tc.explicit == 0 {
				if _, ok := kc.SessionConf[config.KernelMaxChunksInMemoryConfKey]; ok {
					t.Fatal("default shadows uppercase override")
				}
			}
		})
	}

	t.Run("MaxChunksInMemory is not leaked to the shared server params", func(t *testing.T) {
		// The knob is kernel-only: it must NOT appear in EffectiveSessionParams
		// (which the Thrift path also sends to the server).
		c := baseKernelConfig()
		c.KernelExperimental = &config.KernelExperimentalConfig{MaxChunksInMemory: 4}
		if _, ok := c.EffectiveSessionParams()[config.KernelMaxChunksInMemoryConfKey]; ok {
			t.Errorf("%q must not be in EffectiveSessionParams (kernel-only, not a server param)", config.KernelMaxChunksInMemoryConfKey)
		}
	})

	t.Run("MaxChunksInMemory conf key matches the kernel's cross-repo contract", func(t *testing.T) {
		// Unlike the sibling retry knob (a typed C setter whose signature drift is a
		// link/compile error), this knob rides a stringly-typed session-conf key whose
		// only consumer is the kernel's apply_client_result_overrides
		// (CLIENT_CONF_CLOUDFETCH_MAX_CHUNKS in databricks-sql-kernel src/session.rs).
		// There is no build-time coupling, so pin the exact literal here: an accidental
		// edit to the Go constant fails in CGO_ENABLED=0 PR CI (not just the
		// warehouse-gated nightly), and this test is the greppable anchor a kernel-side
		// rename must update in lockstep.
		const wantKey = "cloudfetch_max_chunks_in_memory"
		if config.KernelMaxChunksInMemoryConfKey != wantKey {
			t.Errorf("KernelMaxChunksInMemoryConfKey = %q, want %q — the kernel's "+
				"apply_client_result_overrides reads this exact key; a mismatch silently "+
				"no-ops the knob or leaks it to the server",
				config.KernelMaxChunksInMemoryConfKey, wantKey)
		}
	})

	t.Run("TokenCacheEnabled forwarded from KernelExperimental to kernel.Config", func(t *testing.T) {
		c := baseKernelConfig()
		c.KernelExperimental = &config.KernelExperimentalConfig{TokenCacheEnabled: true}
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if !kc.TokenCacheEnabled {
			t.Error("TokenCacheEnabled = false, want true (WithTokenCache not forwarded)")
		}
	})

	t.Run("TokenCacheEnabled false by default (disable on-disk persistence)", func(t *testing.T) {
		c := baseKernelConfig() // KernelExperimental nil or TokenCacheEnabled = false
		kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.TokenCacheEnabled {
			t.Error("TokenCacheEnabled = true by default, want false (in-memory only by default)")
		}
	})
}

// TestKernelRetryConfig covers the pure resolution of the driver's WithRetries
// policy into the kernel retry descriptor: the defaults forward the connector's
// positive backoff bounds + max attempts; the disable form maps to zero retries;
// WithRetries(n, 0, 0) still forwards the caller's attempt count (with placeholder
// waits) rather than silently dropping to the kernel default; a fully zero-value
// range (a Config without WithDefaults and no attempt count) returns nil so a stray
// zero can't fail the connect; and the kernel-only overall-timeout knob is read from
// KernelExperimental. Runs in the default CGO_ENABLED=0 build.
func TestKernelRetryConfig(t *testing.T) {
	t.Run("defaults forward backoff + max attempts, no overall budget", func(t *testing.T) {
		c := baseKernelConfig() // WithDefaults: RetryMax=4, RetryWaitMin=1s, RetryWaitMax=30s
		r := kernelRetryConfig(c)
		if r == nil {
			t.Fatal("kernelRetryConfig returned nil for the default (positive) range")
		}
		if r.MinWait != time.Second || r.MaxWait != 30*time.Second || r.MaxRetries != 4 {
			t.Errorf("resolved retry = %+v, want {1s, 30s, 4}", r)
		}
		if r.OverallTimeout != 0 {
			t.Errorf("OverallTimeout = %v, want 0 (keep kernel default) when unset", r.OverallTimeout)
		}
	})

	t.Run("disable form maps to zero retries", func(t *testing.T) {
		c := baseKernelConfig()
		c.RetryMax = -1 // WithRetries(-1) disable
		r := kernelRetryConfig(c)
		if r == nil {
			t.Fatal("disable form should still forward a config (0 retries), got nil")
		}
		if r.MaxRetries != 0 {
			t.Errorf("MaxRetries = %d, want 0 (disable maps to zero kernel retries)", r.MaxRetries)
		}
	})

	t.Run("idiomatic disable WithRetries(-1,0,0) honored despite zero waits", func(t *testing.T) {
		// The idiomatic disable zeroes the waits too. The resolver must still honor
		// the disable (MaxRetries=0) and substitute a valid placeholder range so the
		// kernel setter accepts it (it rejects min==0), rather than returning nil
		// (which would leave the kernel's DEFAULT retry policy in place — not disabled).
		c := baseKernelConfig()
		c.RetryMax = -1
		c.RetryWaitMin = 0
		c.RetryWaitMax = 0
		r := kernelRetryConfig(c)
		if r == nil {
			t.Fatal("WithRetries(-1,0,0) must forward a disable config, got nil (kernel default would apply — not disabled)")
		}
		if r.MaxRetries != 0 {
			t.Errorf("MaxRetries = %d, want 0", r.MaxRetries)
		}
		if r.MinWait <= 0 || r.MaxWait < r.MinWait {
			t.Errorf("placeholder waits = {%v, %v}, want a valid range the kernel setter accepts", r.MinWait, r.MaxWait)
		}
	})

	t.Run("WithRetries(n,0,0) honors the attempt count despite zero waits", func(t *testing.T) {
		// The regression this guards: WithDefaults() runs before options, so
		// WithRetries(10, 0, 0) — valid per its godoc, which promises sane wait
		// defaults — overwrites the waits to zero. The resolver must still forward the
		// caller's RetryMax (with placeholder waits), not return nil (which would drop
		// to the kernel's default policy and silently ignore the requested attempts).
		c := baseKernelConfig()
		WithRetries(10, 0, 0)(c)
		r := kernelRetryConfig(c)
		if r == nil {
			t.Fatal("WithRetries(10,0,0) must forward the caller's RetryMax, got nil (kernel default would apply)")
		}
		if r.MaxRetries != 10 {
			t.Errorf("MaxRetries = %d, want 10 (caller's attempt count honored)", r.MaxRetries)
		}
		if r.MinWait <= 0 || r.MaxWait < r.MinWait {
			t.Errorf("placeholder waits = {%v, %v}, want a valid range the kernel setter accepts", r.MinWait, r.MaxWait)
		}
	})

	t.Run("overall timeout forwarded from KernelExperimental", func(t *testing.T) {
		c := baseKernelConfig()
		WithKernelRetryOverallTimeout(5 * time.Minute)(c)
		r := kernelRetryConfig(c)
		if r == nil || r.OverallTimeout != 5*time.Minute {
			t.Errorf("OverallTimeout not forwarded: %+v", r)
		}
	})

	t.Run("zero-value range with no attempt count returns nil (keep kernel default)", func(t *testing.T) {
		// A Config assembled without WithDefaults and no RetryMax: zero waits are a
		// nonsense range the kernel setter would reject and there is no caller attempt
		// count to preserve, so resolve to nil rather than fail connect.
		c := &config.Config{UserConfig: config.UserConfig{RetryWaitMin: 0, RetryWaitMax: 0}}
		if r := kernelRetryConfig(c); r != nil {
			t.Errorf("zero-value range with RetryMax 0 should return nil, got %+v", r)
		}
	})

	t.Run("overall budget forwarded even when retries are zeroed", func(t *testing.T) {
		// The regression this guards: WithRetries(0,0,0) leaves RetryMax==0 and a
		// degenerate wait range, but an explicit WithKernelRetryOverallTimeout must
		// still reach the kernel. Returning nil here (the old behavior) discarded the
		// caller's overall budget and left the kernel's 900s default — the exact
		// "silently ignored option" failure the kernel gate was built to prevent.
		c := baseKernelConfig()
		WithRetries(0, 0, 0)(c)
		WithKernelRetryOverallTimeout(5 * time.Minute)(c)
		r := kernelRetryConfig(c)
		if r == nil {
			t.Fatal("overall budget with zeroed retries must forward a config, got nil (5m budget dropped, kernel default would apply)")
		}
		if r.OverallTimeout != 5*time.Minute {
			t.Errorf("OverallTimeout = %v, want 5m (forwarded despite zero retries)", r.OverallTimeout)
		}
		if r.MaxRetries != 0 {
			t.Errorf("MaxRetries = %d, want 0", r.MaxRetries)
		}
		if r.MinWait <= 0 || r.MaxWait < r.MinWait {
			t.Errorf("placeholder waits = {%v, %v}, want a valid range the kernel setter accepts", r.MinWait, r.MaxWait)
		}
	})

	t.Run("sub-millisecond waits are clamped up to a 1ms floor", func(t *testing.T) {
		// The regression this guards: kernelRetryConfig validates waits in Duration
		// space, but applyRetry forwards them via time.Duration.Milliseconds(). A valid
		// wait in (0, 1ms) passes the guard yet truncates to min_wait_ms == 0, which the
		// kernel setter rejects (InvalidArgument) — a connect failure the Thrift path,
		// which accepts any Duration, does not have. The resolver must clamp up so the
		// forwarded millisecond value stays > 0.
		c := baseKernelConfig()
		WithRetries(5, 999*time.Microsecond, 30*time.Second)(c)
		r := kernelRetryConfig(c)
		if r == nil {
			t.Fatal("sub-ms MinWait should still resolve a config, got nil")
		}
		if r.MinWait.Milliseconds() < 1 {
			t.Errorf("MinWait = %v (%d ms), want clamped to >= 1ms so the kernel setter accepts it", r.MinWait, r.MinWait.Milliseconds())
		}
		if r.MaxWait < r.MinWait {
			t.Errorf("MaxWait = %v < MinWait = %v after clamp", r.MaxWait, r.MinWait)
		}
		if r.MaxRetries != 5 {
			t.Errorf("MaxRetries = %d, want 5 (attempt count preserved)", r.MaxRetries)
		}
	})
}

// TestKernelPortPassThrough checks that the host and port reach kernel.Config unchanged. The
// driver neither folds the port nor validates the pair or the range; the kernel does that at
// session open (see TestOpenSessionPortRejection and the tagged port_test.go).
func TestKernelPortPassThrough(t *testing.T) {
	cases := []struct {
		host string
		port int
	}{
		{"h.databricks.com", 0},
		{"h.databricks.com", 443},
		{"h.databricks.com:8443", 8443},
		{"::1", 8443},
		{"h.databricks.com", 70000},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("host %q port %d", tc.host, tc.port), func(t *testing.T) {
			c := baseKernelConfig()
			c.Host = tc.host
			c.Port = tc.port
			kauth, err := validateKernelConfig(c)
			if err != nil {
				t.Fatalf("validateKernelConfig: %v", err)
			}
			kc := buildKernelConfig(c, kauth)
			if kc.Host != tc.host || kc.Port != tc.port {
				t.Errorf("kernel Host=%q Port=%d, want %q and %d", kc.Host, kc.Port, tc.host, tc.port)
			}
		})
	}
}

// TestKernelPortFromOptions checks the connector options that set the host and port: WithServerHostname
// and WithPort reach the kernel config as given, and a port embedded in the host is left for the kernel.
func TestKernelPortFromOptions(t *testing.T) {
	t.Run("WithServerHostname with a trailing slash plus WithPort", func(t *testing.T) {
		c := baseKernelConfig()
		WithServerHostname("https://h.databricks.com/")(c)
		WithPort(8443)(c)
		kauth, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("unexpected err %v", err)
		}
		kc := buildKernelConfig(c, kauth)
		if kc.Host != "h.databricks.com/" || kc.Port != 8443 {
			t.Errorf("kernel Host=%q Port=%d, want h.databricks.com/ and 8443", kc.Host, kc.Port)
		}
	})

	t.Run("embedded port with WithPort(443) is passed through for the kernel to resolve", func(t *testing.T) {
		c := baseKernelConfig()
		c.Host = "h.databricks.com:8443"
		WithPort(443)(c)
		kauth, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("unexpected err %v", err)
		}
		kc := buildKernelConfig(c, kauth)
		if kc.Host != "h.databricks.com:8443" || kc.Port != 443 {
			t.Errorf("kernel Host=%q Port=%d, want h.databricks.com:8443 and 443", kc.Host, kc.Port)
		}
	})
}

// TestKernelDSNHostAndPort checks that a DSN IPv6 host reaches the kernel as the bare address with
// the port alongside it. ParseDSN strips the brackets (url.Hostname); the kernel validates the pair.
func TestKernelDSNHostAndPort(t *testing.T) {
	cases := []struct {
		name     string
		dsn      string
		wantHost string
		wantPort int
	}{
		{"bracketed IPv6 with custom port", "token:x@[::1]:8443/sql/1.0/warehouses/abc", "::1", 8443},
		{"bracketed IPv6 with default port", "token:x@[::1]:443/sql/1.0/warehouses/abc", "::1", 443},
		{"IPv4 with custom port", "token:x@10.0.0.1:8443/sql/1.0/warehouses/abc", "10.0.0.1", 8443},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ucfg, err := config.ParseDSN(tc.dsn)
			if err != nil {
				t.Fatalf("ParseDSN: %v", err)
			}
			con, err := NewConnector(withUserConfig(ucfg))
			if err != nil {
				t.Fatalf("NewConnector: %v", err)
			}
			coni, ok := con.(*connector)
			if !ok {
				t.Fatalf("connector type = %T", con)
			}
			kauth, err := validateKernelConfig(coni.cfg)
			if err != nil {
				t.Fatalf("validateKernelConfig: %v", err)
			}
			kc := buildKernelConfig(coni.cfg, kauth)
			if kc.Host != tc.wantHost || kc.Port != tc.wantPort {
				t.Errorf("kernel Host=%q Port=%d, want %q and %d", kc.Host, kc.Port, tc.wantHost, tc.wantPort)
			}
		})
	}
}

// WithTransport on the kernel path: accepted and forwarded as the kernel's host
// HTTP callback; the kernel-only TLS and proxy options conflict with it, and the
// TLSConfig.InsecureSkipVerify mapping is not applied (the env proxy case is in
// TestResolveKernelProxyEnvironment). Pure Go, default CGO_ENABLED=0 build.
func TestKernelTransportConfig(t *testing.T) {
	transport := http.DefaultTransport

	t.Run("accepted and forwarded", func(t *testing.T) {
		c := baseKernelConfig()
		WithTransport(transport)(c)
		kauth, err := validateKernelConfig(c)
		if err != nil {
			t.Fatalf("WithTransport should validate on the kernel path, got %v", err)
		}
		if kc := buildKernelConfig(c, kauth); kc.HTTPTransport != transport {
			t.Errorf("HTTPTransport = %v, want the WithTransport value", kc.HTTPTransport)
		}
	})

	t.Run("no transport leaves the kernel client", func(t *testing.T) {
		kc := buildKernelConfig(baseKernelConfig(), kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"})
		if kc.HTTPTransport != nil {
			t.Errorf("HTTPTransport = %v, want nil", kc.HTTPTransport)
		}
	})

	conflicts := []struct {
		option string
		set    ConnOption
	}{
		{"WithKernelTrustedCerts", WithKernelTrustedCerts([]byte("ca-bundle"))},
		{"WithKernelClientCertificate", WithKernelClientCertificate([]byte("cert"), []byte("key"))},
		{"WithKernelSkipHostnameVerify", WithKernelSkipHostnameVerify()},
		{"WithKernelProxy", WithKernelProxy(KernelProxy{URL: "http://proxy.internal:3128"})},
	}
	for _, tc := range conflicts {
		t.Run(tc.option+" conflicts", func(t *testing.T) {
			c := baseKernelConfig()
			tc.set(c)
			if _, err := validateKernelConfig(c); err != nil {
				t.Fatalf("%s alone should validate, got %v", tc.option, err)
			}
			WithTransport(transport)(c)
			_, err := validateKernelConfig(c)
			if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
				t.Fatalf("%s + WithTransport: err = %v, want ErrInvalidKernelConfig", tc.option, err)
			}
			if errors.Is(err, dbsqlerr.ErrNotSupportedByKernel) {
				t.Errorf("a conflict is a configuration error, not ErrNotSupportedByKernel: %v", err)
			}
			if !strings.Contains(err.Error(), tc.option) {
				t.Errorf("error %q does not name %s", err, tc.option)
			}
		})
	}

	t.Run("no-op kernel options do not conflict", func(t *testing.T) {
		c := baseKernelConfig()
		WithKernelTrustedCerts(nil)(c)
		WithKernelProxy(KernelProxy{})(c)
		WithKernelMaxConnections(4)(c)
		WithTransport(transport)(c)
		if _, err := validateKernelConfig(c); err != nil {
			t.Errorf("empty WithKernelTrustedCerts / WithKernelProxy are no-ops, got %v", err)
		}
	})

	t.Run("InsecureSkipVerify is not forwarded with a transport", func(t *testing.T) {
		c := baseKernelConfig()
		c.TLSConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // test asserts the mapping, not a real connection
		WithTransport(transport)(c)
		if kc := buildKernelConfig(c, kernel.Auth{Mode: kernel.AuthPAT, Token: "dapi-x"}); kc.TLSSkipVerify {
			t.Error("TLSSkipVerify = true, want false: the transport owns TLS, as on Thrift")
		}
	})
}
