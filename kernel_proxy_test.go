package dbsql

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
)

// loopbackBypass is the bypass-list prefix the env path always sends: Go never
// proxies localhost or a loopback address.
const loopbackBypass = "localhost,127.0.0.0/8,::1"

// proxyForEndpointFunc maps the injected resolver's warehouse decision and the
// injected proxy environment to the kernel's proxy URL and bypass list ("" for no
// proxy). The production path uses http.ProxyFromEnvironment, whose env is
// snapshotted once per process (sync.Once) and so can't be re-driven mid-test;
// the resolver seam lets us assert every branch deterministically. Each case
// mirrors an httpproxy-style outcome: proxy set for this host, host excluded by
// NO_PROXY (the proxy still goes to the kernel for other hosts), no proxy
// configured, and an unbuildable endpoint. SOCKS schemes keep the Thrift path's
// behavior: socks5 becomes socks5h (net/http resolves socks5 targets at the
// proxy), and socks4/socks4a fail closed when the warehouse selects them because
// net/http cannot use them; with the warehouse bypassed they pass through as is.
// Pure Go, so it runs in the default CGO_ENABLED=0 build (no kernel lib required).
func TestProxyForEndpoint(t *testing.T) {
	validCfg := func() *config.Config {
		c := config.WithDefaults()
		c.Host = "my-workspace.databricks.com"
		c.Port = 443
		c.HTTPPath = "/sql/1.0/warehouses/abc"
		return c
	}
	proxyURL, _ := url.Parse("http://corp-proxy:3128")
	resolveTo := func(raw string) func(*http.Request) (*url.URL, error) {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", raw, err)
		}
		return func(*http.Request) (*url.URL, error) { return u, nil }
	}

	bypassed := func(*http.Request) (*url.URL, error) { return nil, nil }

	cases := []struct {
		name       string
		cfg        *config.Config
		resolve    func(*http.Request) (*url.URL, error)
		env        proxyEnv
		want       string
		wantBypass string
		wantErr    bool
	}{
		{
			name:       "proxy set for host",
			cfg:        validCfg(),
			resolve:    func(*http.Request) (*url.URL, error) { return proxyURL, nil },
			want:       "http://corp-proxy:3128",
			wantBypass: loopbackBypass,
		},
		{
			// Warehouse-id addressing mode (HTTPPath == "") is what the kernel
			// prefers; the proxy must still resolve. Previously ToEndpointURL errored
			// on the empty path and the proxy was silently dropped to "" (direct).
			name: "warehouse-id mode (no HTTPPath) still resolves proxy",
			cfg: func() *config.Config {
				c := config.WithDefaults()
				c.Host = "my-workspace.databricks.com"
				c.Port = 443
				c.WarehouseID = "abc" // no HTTPPath
				return c
			}(),
			resolve:    func(*http.Request) (*url.URL, error) { return proxyURL, nil },
			want:       "http://corp-proxy:3128",
			wantBypass: loopbackBypass,
		},
		{
			// A port in the host wins over cfg.Port, so the endpoint stays parsable.
			name: "host with its own port still resolves proxy",
			cfg: func() *config.Config {
				c := validCfg()
				c.Host = "my-workspace.databricks.com:8443"
				return c
			}(),
			resolve: func(r *http.Request) (*url.URL, error) {
				if r.URL.Host != "my-workspace.databricks.com:8443" {
					t.Errorf("endpoint host = %q, want the host's own port", r.URL.Host)
				}
				return proxyURL, nil
			},
			want:       "http://corp-proxy:3128",
			wantBypass: loopbackBypass,
		},
		{
			name:    "host excluded by NO_PROXY and no env proxy -> direct",
			cfg:     validCfg(),
			resolve: bypassed,
			want:    "",
		},
		{
			// The warehouse connects directly, but the proxy still goes to the kernel
			// for storage/OAuth hosts, with proxy-side DNS kept by socks5 -> socks5h.
			name:       "warehouse bypassed still passes the proxy",
			cfg:        validCfg(),
			resolve:    bypassed,
			env:        proxyEnv{HTTPSProxy: "socks5://127.0.0.1:1080", NoProxy: "my-workspace.databricks.com"},
			want:       "socks5h://127.0.0.1:1080",
			wantBypass: loopbackBypass + ",my-workspace.databricks.com",
		},
		{
			name:    "NO_PROXY=* -> direct",
			cfg:     validCfg(),
			resolve: bypassed,
			env:     proxyEnv{HTTPSProxy: "socks5://127.0.0.1:1080", NoProxy: "*"},
			want:    "",
		},
		{
			// No request may select the proxy, so it isn't rejected up front.
			name:       "warehouse bypassed passes a socks4 env proxy as is",
			cfg:        validCfg(),
			resolve:    bypassed,
			env:        proxyEnv{HTTPSProxy: "socks4://proxy.internal:1080", NoProxy: "my-workspace.databricks.com"},
			want:       "socks4://proxy.internal:1080",
			wantBypass: loopbackBypass + ",my-workspace.databricks.com",
		},
		{
			name:       "warehouse bypassed passes a socks4a env proxy as is",
			cfg:        validCfg(),
			resolve:    bypassed,
			env:        proxyEnv{HTTPSProxy: "socks4a://proxy.internal:1080", NoProxy: "my-workspace.databricks.com"},
			want:       "socks4a://proxy.internal:1080",
			wantBypass: loopbackBypass + ",my-workspace.databricks.com",
		},
		{
			name:       "storage and OAuth NO_PROXY entries reach the kernel",
			cfg:        validCfg(),
			resolve:    resolveTo("socks5h://127.0.0.1:1080"),
			env:        proxyEnv{HTTPSProxy: "socks5h://127.0.0.1:1080", NoProxy: "storage.example.net, login.example.com:443"},
			want:       "socks5h://127.0.0.1:1080",
			wantBypass: loopbackBypass + ",storage.example.net,login.example.com",
		},
		{
			// Storage and OAuth are https, so they get HTTPS_PROXY, as on Thrift.
			name: "http endpoint with the warehouse bypassed passes HTTPS_PROXY",
			cfg: func() *config.Config {
				c := validCfg()
				c.Protocol = "http"
				return c
			}(),
			resolve:    bypassed,
			env:        proxyEnv{HTTPProxy: "corp-proxy:3128", HTTPSProxy: "socks5://127.0.0.1:1080"},
			want:       "socks5h://127.0.0.1:1080",
			wantBypass: loopbackBypass + ",my-workspace.databricks.com",
		},
		{
			name: "http endpoint with the warehouse bypassed and no HTTPS_PROXY -> direct",
			cfg: func() *config.Config {
				c := validCfg()
				c.Protocol = "http"
				return c
			}(),
			resolve: bypassed,
			env:     proxyEnv{HTTPProxy: "corp-proxy:3128"},
			want:    "",
		},
		{
			name:    "resolver error -> direct",
			cfg:     validCfg(),
			resolve: func(*http.Request) (*url.URL, error) { return nil, errors.New("bad proxy url") },
			want:    "",
		},
		{
			name: "unbuildable endpoint -> direct (resolver never consulted)",
			cfg: func() *config.Config {
				c := config.WithDefaults()
				c.Host = ""
				return c
			}(),
			resolve: func(*http.Request) (*url.URL, error) {
				t.Error("resolver must not be called for an unbuildable endpoint")
				return proxyURL, nil
			},
			want: "",
		},
		{name: "socks5 -> socks5h", cfg: validCfg(), resolve: resolveTo("socks5://127.0.0.1:1080"), want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass},
		{name: "socks5 userinfo kept", cfg: validCfg(), resolve: resolveTo("socks5://user:secret@proxy.internal:1080"), want: "socks5h://user:secret@proxy.internal:1080", wantBypass: loopbackBypass},
		{name: "socks5h verbatim", cfg: validCfg(), resolve: resolveTo("socks5h://user:secret@proxy.internal:1080"), want: "socks5h://user:secret@proxy.internal:1080", wantBypass: loopbackBypass},
		{name: "https verbatim", cfg: validCfg(), resolve: resolveTo("https://user:secret@proxy.internal:3128"), want: "https://user:secret@proxy.internal:3128", wantBypass: loopbackBypass}, //nolint:gosec // G101: test literals, not real credentials
		{name: "socks4 rejected", cfg: validCfg(), resolve: resolveTo("socks4://user:secret@proxy.internal:1080"), wantErr: true},
		{name: "socks4a rejected", cfg: validCfg(), resolve: resolveTo("socks4a://user:secret@proxy.internal:1080"), wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, gotBypass, err := proxyForEndpointFunc(tc.cfg, tc.resolve, tc.env)
			if got != tc.want || gotBypass != tc.wantBypass {
				t.Errorf("proxyForEndpointFunc = (%q, %q), want (%q, %q)", got, gotBypass, tc.want, tc.wantBypass)
			}
			if !tc.wantErr {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
				t.Fatalf("err = %v, want ErrInvalidKernelConfig", err)
			}
			if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "user") ||
				strings.Contains(err.Error(), "proxy.internal") {
				t.Errorf("error must not include the proxy URL: %v", err)
			}
		})
	}

	// The production wrapper wires http.ProxyFromEnvironment and must not panic.
	if _, _, err := proxyForEndpoint(validCfg()); err != nil {
		t.Logf("proxyForEndpoint with this process's environment: %v", err)
	}
}

// kernelBypassHosts translates NO_PROXY into the kernel's host-only matcher and
// keeps the warehouse on Go's exact decision.
func TestKernelBypassHosts(t *testing.T) {
	cases := []struct {
		name      string
		noProxy   string
		warehouse string
		bypassed  bool
		want      string
	}{
		{name: "empty", warehouse: "w.example.com", want: loopbackBypass},
		{name: "port 443 kept as bare host, other ports dropped", noProxy: "storage.example.net:443, other.example.net:8443", warehouse: "w.example.com", want: loopbackBypass + ",storage.example.net"},
		{name: "leading dot and wildcard stay subdomain entries", noProxy: ".blob.core.windows.net,*.dfs.core.windows.net", warehouse: "w.example.com", want: loopbackBypass + ",.blob.core.windows.net,.dfs.core.windows.net"},
		{name: "IP, IPv6 and CIDR entries", noProxy: "10.1.2.3, fd00::1, 10.1.2.3/8, [fd00::2]:443, 192.0.2.1:8443", warehouse: "w.example.com", want: loopbackBypass + ",10.1.2.3,fd00::1,10.0.0.0/8,fd00::2"},
		{name: "entries that would bypass a proxied warehouse are dropped", noProxy: ".w.example.com,example.com:443,storage.example.net", warehouse: "w.example.com", want: loopbackBypass + ",storage.example.net"},
		{name: "bypassed warehouse added once, lowercased", noProxy: "W.Example.com", warehouse: "w.example.com", bypassed: true, want: loopbackBypass + ",w.example.com"},
		{name: "localhost entry dropped for a proxied warehouse under localhost", noProxy: "storage.example.net", warehouse: "warehouse.localhost", want: "127.0.0.0/8,::1,storage.example.net"},
		{name: "non-ASCII and malformed entries dropped", noProxy: "bücher.example, :443, *., ,", warehouse: "w.example.com", want: loopbackBypass},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := kernelBypassHosts(tc.noProxy, tc.warehouse, tc.bypassed); got != tc.want {
				t.Errorf("kernelBypassHosts(%q) = %q, want %q", tc.noProxy, got, tc.want)
			}
		})
	}
}

// resolveKernelProxy: an explicit WithKernelProxy (KernelExperimental.ProxyURL
// set) wins verbatim — url + credentials + bypass list — over the environment;
// with no explicit proxy it falls back to the env-derived URL and bypass list and
// leaves credentials empty. Pure Go, default CGO_ENABLED=0 build.
func TestResolveKernelProxy(t *testing.T) {
	t.Run("explicit WithKernelProxy wins verbatim over env", func(t *testing.T) {
		c := config.WithDefaults()
		c.Host = "my-workspace.databricks.com"
		c.Port = 443
		c.WarehouseID = "abc"
		c.KernelExperimental = &config.KernelExperimentalConfig{ //nolint:gosec // G101: test literals (ProxyPassword), not real credentials
			ProxyURL:         "http://explicit-proxy:8080",
			ProxyUsername:    "user",
			ProxyPassword:    "pass",
			ProxyBypassHosts: "localhost,*.internal",
		}
		var kc kernel.Config
		if err := resolveKernelProxy(c, &kc); err != nil {
			t.Fatal(err)
		}
		if kc.ProxyURL != "http://explicit-proxy:8080" {
			t.Errorf("ProxyURL = %q, want the explicit WithKernelProxy URL", kc.ProxyURL)
		}
		if kc.ProxyUsername != "user" || kc.ProxyPassword != "pass" || kc.ProxyBypassHosts != "localhost,*.internal" {
			t.Errorf("explicit proxy credentials/bypass not forwarded: %+v", kc)
		}
	})

	t.Run("no explicit proxy falls back to env (no separate creds)", func(t *testing.T) {
		c := config.WithDefaults()
		c.Host = "my-workspace.databricks.com"
		c.Port = 443
		c.WarehouseID = "abc"
		// No KernelExperimental proxy → env resolution (exact env cases run in
		// TestResolveKernelProxyEnvironment). The env path keeps credentials in the
		// URL userinfo, and a bypass list only accompanies a proxy URL.
		var kc kernel.Config
		if err := resolveKernelProxy(c, &kc); err != nil {
			t.Fatal(err)
		}
		if kc.ProxyUsername != "" || kc.ProxyPassword != "" {
			t.Errorf("env path must not populate credentials: %+v", kc)
		}
		if kc.ProxyURL == "" && kc.ProxyBypassHosts != "" {
			t.Errorf("bypass list without a proxy URL: %+v", kc)
		}
	})
}

// kernelProxyEnvChild is set in the child processes TestResolveKernelProxyEnvironment
// starts, each with one case's proxy environment.
const kernelProxyEnvChild = "DBSQL_TEST_KERNEL_PROXY_ENV_CHILD"

// kernelProxyEnvTransport makes the child set WithTransport.
const kernelProxyEnvTransport = "DBSQL_TEST_KERNEL_PROXY_ENV_TRANSPORT"

type kernelProxyEnvResult struct {
	URL          string `json:"url"`
	Bypass       string `json:"bypass"`
	Err          string `json:"err"`
	InvalidCfg   bool   `json:"invalid_cfg"`
	ExplicitUser string `json:"explicit_user"`
}

// TestResolveKernelProxyEnvironment drives resolveKernelProxy through the real
// http.ProxyFromEnvironment. That function reads the environment once per process,
// so each case runs in a child test process with its own HTTPS_PROXY / ALL_PROXY /
// NO_PROXY. ALL_PROXY is not read here (as on the Thrift path); with no
// HTTPS_PROXY the driver passes no proxy and the kernel reads ALL_PROXY itself.
// A bypassed warehouse still sends the proxy, so other hosts keep it.
func TestResolveKernelProxyEnvironment(t *testing.T) {
	if explicit, ok := os.LookupEnv(kernelProxyEnvChild); ok {
		c := config.WithDefaults()
		c.Host = "my-workspace.cloud.databricks.com"
		c.WarehouseID = "abc"
		if explicit != "" {
			WithKernelProxy(KernelProxy{URL: explicit, Username: "explicit-user"})(c)
		}
		if os.Getenv(kernelProxyEnvTransport) != "" {
			WithTransport(http.DefaultTransport)(c)
		}
		var kc kernel.Config
		err := resolveKernelProxy(c, &kc)
		res := kernelProxyEnvResult{URL: kc.ProxyURL, Bypass: kc.ProxyBypassHosts, ExplicitUser: kc.ProxyUsername}
		if err != nil {
			res.Err = err.Error()
			res.InvalidCfg = errors.Is(err, dbsqlerr.ErrInvalidKernelConfig)
		}
		out, _ := json.Marshal(res)
		_, _ = os.Stdout.WriteString("KERNEL_PROXY_RESULT " + string(out) + "\n")
		return
	}

	const warehouse = "my-workspace.cloud.databricks.com"
	cases := []struct {
		name       string
		env        map[string]string
		explicit   string
		transport  bool
		want       string
		wantBypass string
		wantErr    bool
	}{
		// With WithTransport the transport owns proxying, as on Thrift: the env proxy
		// is not passed, and an env socks4 proxy is not rejected.
		{name: "transport: env proxy not forwarded", env: map[string]string{"HTTPS_PROXY": "http://127.0.0.1:3128"}, transport: true, want: ""},
		{name: "transport: env socks4 not rejected", env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080"}, transport: true, want: ""},
		{name: "no proxy env is direct", want: ""},
		{name: "http proxy unchanged", env: map[string]string{"HTTPS_PROXY": "http://user:secret@127.0.0.1:3128"}, want: "http://user:secret@127.0.0.1:3128", wantBypass: loopbackBypass}, //nolint:gosec // G101: test literals, not real credentials
		{name: "socks5 rewritten to socks5h", env: map[string]string{"HTTPS_PROXY": "socks5://user:secret@127.0.0.1:1080"}, want: "socks5h://user:secret@127.0.0.1:1080", wantBypass: loopbackBypass},
		{name: "lowercase https_proxy socks5", env: map[string]string{"https_proxy": "socks5://127.0.0.1:1080"}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass},
		{name: "socks5h verbatim", env: map[string]string{"HTTPS_PROXY": "socks5h://127.0.0.1:1080"}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass},
		{name: "socks4 rejected", env: map[string]string{"HTTPS_PROXY": "socks4://user:secret@127.0.0.1:1080"}, wantErr: true},
		{name: "socks4a rejected", env: map[string]string{"HTTPS_PROXY": "socks4a://user:secret@127.0.0.1:1080"}, wantErr: true},
		{name: "NO_PROXY warehouse keeps the proxy for other hosts", env: map[string]string{"HTTPS_PROXY": "socks5://127.0.0.1:1080", "NO_PROXY": warehouse}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass + "," + warehouse},
		{name: "NO_PROXY suffix bypasses the warehouse", env: map[string]string{"HTTPS_PROXY": "socks5://127.0.0.1:1080", "NO_PROXY": ".databricks.com"}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass + ",.databricks.com," + warehouse},
		{name: "NO_PROXY warehouse passes a socks4 proxy as is", env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080", "NO_PROXY": warehouse}, want: "socks4://127.0.0.1:1080", wantBypass: loopbackBypass + "," + warehouse},
		{name: "NO_PROXY storage and OAuth hosts reach the kernel", env: map[string]string{"HTTPS_PROXY": "socks5h://127.0.0.1:1080", "NO_PROXY": "storage.example.net, login.example.com:443, other.example.net:8443"}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass + ",storage.example.net,login.example.com"},
		{name: "port-specific warehouse entry for another port keeps it proxied", env: map[string]string{"HTTPS_PROXY": "socks5h://127.0.0.1:1080", "NO_PROXY": warehouse + ":8443"}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass},
		{name: "leading-dot entry for the warehouse apex keeps it proxied", env: map[string]string{"HTTPS_PROXY": "socks5h://127.0.0.1:1080", "NO_PROXY": "." + warehouse}, want: "socks5h://127.0.0.1:1080", wantBypass: loopbackBypass},
		{name: "NO_PROXY=* is direct", env: map[string]string{"HTTPS_PROXY": "socks5://127.0.0.1:1080", "NO_PROXY": "*"}, want: ""},
		{name: "ALL_PROXY alone is left to the kernel", env: map[string]string{"ALL_PROXY": "socks5://127.0.0.1:1080"}, want: ""},
		{name: "explicit socks5 beats env and stays verbatim", env: map[string]string{"HTTPS_PROXY": "socks5h://127.0.0.1:1080", "NO_PROXY": "storage.example.net"}, explicit: "socks5://127.0.0.1:2080", want: "socks5://127.0.0.1:2080"},
		{name: "explicit socks4 is not rejected", env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080"}, explicit: "socks4://127.0.0.1:2080", want: "socks4://127.0.0.1:2080"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestResolveKernelProxyEnvironment$", "-test.count=1") //nolint:gosec // G204: re-runs this test binary
			for _, kv := range os.Environ() {
				key := strings.ToUpper(strings.SplitN(kv, "=", 2)[0])
				if key != "HTTPS_PROXY" && key != "HTTP_PROXY" && key != "ALL_PROXY" && key != "NO_PROXY" && key != "REQUEST_METHOD" {
					cmd.Env = append(cmd.Env, kv)
				}
			}
			for k, v := range tc.env {
				cmd.Env = append(cmd.Env, k+"="+v)
			}
			cmd.Env = append(cmd.Env, kernelProxyEnvChild+"="+tc.explicit)
			if tc.transport {
				cmd.Env = append(cmd.Env, kernelProxyEnvTransport+"=1")
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child failed: %v\n%s", err, out)
			}
			var res kernelProxyEnvResult
			found := false
			for _, line := range strings.Split(string(out), "\n") {
				if rest, ok := strings.CutPrefix(line, "KERNEL_PROXY_RESULT "); ok {
					found = json.Unmarshal([]byte(rest), &res) == nil
				}
			}
			if !found {
				t.Fatalf("no child result in output:\n%s", out)
			}
			if res.URL != tc.want || res.Bypass != tc.wantBypass {
				t.Errorf("ProxyURL, ProxyBypassHosts = %q, %q, want %q, %q", res.URL, res.Bypass, tc.want, tc.wantBypass)
			}
			if tc.wantErr != res.InvalidCfg || (!tc.wantErr && res.Err != "") {
				t.Errorf("err = %q (ErrInvalidKernelConfig=%v), wantErr %v", res.Err, res.InvalidCfg, tc.wantErr)
			}
			if strings.Contains(res.Err, "secret") || strings.Contains(res.Err, "127.0.0.1") {
				t.Errorf("error must not include the proxy URL: %q", res.Err)
			}
			if tc.explicit != "" && res.ExplicitUser != "explicit-user" {
				t.Errorf("explicit credentials not forwarded: %+v", res)
			}
		})
	}
}
