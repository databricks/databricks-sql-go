package dbsql

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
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

// proxyEnvVars are the variables http.ProxyFromEnvironment (and the kernel, when
// it reads the environment) look at; child processes get exactly a case's set.
// An unparsable HTTP_PROXY is flagged for http destinations, except in a CGI
// process, where Go ignores HTTP_PROXY and connects directly either way.
func TestUnparsableProxyEnvCGI(t *testing.T) {
	for _, name := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "REQUEST_METHOD"} {
		t.Setenv(name, "")
	}
	t.Setenv("HTTP_PROXY", "http://user:p%zz@proxy.test:3128")
	t.Setenv("HTTPS_PROXY", "http://user:p%zz@proxy.test:3128")
	if got := unparsableProxyEnv(); !got["http"] || !got["https"] {
		t.Fatalf("flags = %v, want both schemes flagged", got)
	}
	t.Setenv("REQUEST_METHOD", "GET")
	if got := unparsableProxyEnv(); got["http"] || !got["https"] {
		t.Fatalf("CGI flags = %v, want only https flagged", got)
	}
}

var proxyEnvVars = map[string]bool{"HTTPS_PROXY": true, "HTTP_PROXY": true, "ALL_PROXY": true, "NO_PROXY": true, "REQUEST_METHOD": true}

// runProxyEnvChild re-runs this test binary for one test with only env as its
// proxy environment (http.ProxyFromEnvironment reads it once per process) and
// returns the payload of the child's `<marker> ` line.
func runProxyEnvChild(t *testing.T, test, marker string, env map[string]string, extra ...string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$", "-test.count=1") //nolint:gosec // G204: re-runs this test binary
	for _, kv := range os.Environ() {
		if !proxyEnvVars[strings.ToUpper(strings.SplitN(kv, "=", 2)[0])] {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Env = append(cmd.Env, extra...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child failed: %v\n%s", err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if rest, ok := strings.CutPrefix(line, marker+" "); ok {
			return rest
		}
	}
	t.Fatalf("no %s line in child output:\n%s", marker, out)
	return ""
}

// unparsableProxy is a proxy variable value Go's parser drops (an unescaped %
// in the password), so net/http uses no proxy at all. Fake credentials.
const unparsableProxy = "http://user:p%zz@127.0.0.1:3128" //nolint:gosec // G101: test literal

// TestKernelProxyAnswer covers the mapping from Go's decision to the kernel's
// answer with an injected decision. Pure Go, default CGO_ENABLED=0 build.
func TestKernelProxyAnswer(t *testing.T) {
	to := func(raw string) func(*http.Request) (*url.URL, error) {
		return func(*http.Request) (*url.URL, error) { return url.Parse(raw) }
	}
	cases := []struct {
		name       string
		proxy      func(*http.Request) (*url.URL, error)
		route      kernel.ProxyRoute
		wantURL    string
		wantReason string
	}{
		{name: "nil is direct", proxy: func(*http.Request) (*url.URL, error) { return nil, nil }, route: kernel.ProxyDirect},
		{name: "http gets port 80", proxy: to("http://proxy.internal"), route: kernel.ProxyVia, wantURL: "http://proxy.internal:80"},
		{name: "https gets port 443", proxy: to("https://proxy.internal"), route: kernel.ProxyVia, wantURL: "https://proxy.internal:443"},
		{name: "explicit port, userinfo kept, path dropped", proxy: to("http://user:fake-pass@proxy.internal:3128/ignored?q=1"), route: kernel.ProxyVia, wantURL: "http://user:fake-pass@proxy.internal:3128"}, //nolint:gosec // G101: test literals
		{name: "socks5 becomes socks5h", proxy: to("socks5://proxy.internal"), route: kernel.ProxyVia, wantURL: "socks5h://proxy.internal:1080"},
		{name: "socks5h kept", proxy: to("socks5h://u:p@proxy.internal:2080"), route: kernel.ProxyVia, wantURL: "socks5h://u:p@proxy.internal:2080"},
		{name: "upper-case scheme", proxy: func(*http.Request) (*url.URL, error) {
			return &url.URL{Scheme: "SOCKS5", Host: "proxy.internal:1"}, nil
		}, route: kernel.ProxyVia, wantURL: "socks5h://proxy.internal:1"},
		{name: "IPv6 proxy", proxy: to("http://[fd00::1]"), route: kernel.ProxyVia, wantURL: "http://[fd00::1]:80"},
		{name: "socks4 refused", proxy: to("socks4://user:fake-pass@proxy.internal:1080"), route: kernel.ProxyRefused, wantReason: "socks4://"},
		{name: "socks4a refused", proxy: to("socks4a://proxy.internal:1080"), route: kernel.ProxyRefused, wantReason: "socks4a://"},
		{name: "unknown scheme refused", proxy: to("ftp://user:fake-pass@proxy.internal:21"), route: kernel.ProxyRefused, wantReason: `"ftp"`},
		{name: "no host refused", proxy: func(*http.Request) (*url.URL, error) { return &url.URL{Scheme: "http"}, nil }, route: kernel.ProxyRefused, wantReason: "no host"},
		{name: "env error refused", proxy: func(*http.Request) (*url.URL, error) {
			return nil, errors.New(`invalid proxy address "http://user:fake-pass@bad host"`)
		}, route: kernel.ProxyRefused, wantReason: "not a valid proxy URL"},
		{name: "panic refused", proxy: func(*http.Request) (*url.URL, error) { panic("boom http://user:fake-pass@proxy.internal") }, route: kernel.ProxyRefused, wantReason: "panicked (panic value of type string)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := kernelProxyAnswer("https://acct.store.test/", tc.proxy)
			if a.Route != tc.route || a.URL != tc.wantURL {
				t.Fatalf("answer = %+v, want route %v URL %q", a, tc.route, tc.wantURL)
			}
			if tc.route == kernel.ProxyRefused {
				if !strings.Contains(a.Reason, tc.wantReason) {
					t.Errorf("reason %q does not contain %q", a.Reason, tc.wantReason)
				}
				for _, secret := range []string{"fake-pass", "user", "proxy.internal", "boom"} {
					if strings.Contains(a.Reason, secret) {
						t.Errorf("reason %q leaks %q", a.Reason, secret)
					}
				}
			}
		})
	}
	t.Run("the decision sees the destination", func(t *testing.T) {
		var seen string
		kernelProxyAnswer("https://w.dbx.test:8443/", func(r *http.Request) (*url.URL, error) {
			seen = r.URL.Scheme + "://" + r.URL.Host
			return nil, nil
		})
		if seen != "https://w.dbx.test:8443" {
			t.Errorf("decision saw %q", seen)
		}
	})
	t.Run("a destination that is not a URL is refused", func(t *testing.T) {
		for _, d := range []string{"", "://x", "not a url"} {
			if a := kernelProxyAnswer(d, http.ProxyFromEnvironment); a.Route != kernel.ProxyRefused {
				t.Errorf("kernelProxyAnswer(%q) = %+v, want a refusal", d, a)
			}
		}
	})
}

// TestResolveKernelProxy: precedence WithTransport > WithKernelProxy > the
// resolver, which is registered even with no proxy variable, and the warehouse
// pre-check. Pure Go, default CGO_ENABLED=0 build.
func TestResolveKernelProxy(t *testing.T) {
	base := func() *config.Config {
		c := config.WithDefaults()
		c.Host = "my-workspace.cloud.databricks.com"
		c.Port = 443
		c.WarehouseID = "abc"
		return c
	}
	called := 0
	envProxy := func(*http.Request) (*url.URL, error) {
		called++
		return url.Parse("http://127.0.0.1:3128")
	}

	t.Run("WithTransport: no resolver, no set_proxy, environment not consulted", func(t *testing.T) {
		c := base()
		WithTransport(http.DefaultTransport)(c)
		called = 0
		var kc kernel.Config
		if err := resolveKernelProxyWith(c, &kc, envProxy); err != nil {
			t.Fatal(err)
		}
		if kc.ProxyResolver != nil || kc.ProxyURL != "" || called != 0 {
			t.Errorf("resolver set=%v ProxyURL=%q env calls=%d, want none", kc.ProxyResolver != nil, kc.ProxyURL, called)
		}
	})

	t.Run("WithKernelProxy: verbatim set_proxy, no resolver", func(t *testing.T) {
		c := base()
		WithKernelProxy(KernelProxy{URL: "socks4://explicit-proxy:1080", Username: "user", Password: "pass", BypassHosts: "localhost,*.internal"})(c) //nolint:gosec // G101: test literals
		called = 0
		var kc kernel.Config
		if err := resolveKernelProxyWith(c, &kc, envProxy); err != nil {
			t.Fatal(err)
		}
		if kc.ProxyURL != "socks4://explicit-proxy:1080" || kc.ProxyUsername != "user" || kc.ProxyPassword != "pass" ||
			kc.ProxyBypassHosts != "localhost,*.internal" {
			t.Errorf("explicit proxy not forwarded verbatim: %+v", kc)
		}
		if kc.ProxyResolver != nil || called != 0 {
			t.Errorf("resolver set=%v env calls=%d, want none", kc.ProxyResolver != nil, called)
		}
	})

	t.Run("WithKernelProxy and WithTransport stay rejected", func(t *testing.T) {
		c := base()
		WithAccessToken("dapi-fake")(c)
		WithKernelProxy(KernelProxy{URL: "http://explicit-proxy:8080"})(c)
		WithTransport(http.DefaultTransport)(c)
		if _, err := validateKernelConfig(c); !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
			t.Errorf("err = %v, want ErrInvalidKernelConfig", err)
		}
	})

	t.Run("neither: resolver registered and answers with the environment decision", func(t *testing.T) {
		var kc kernel.Config
		if err := resolveKernelProxyWith(base(), &kc, envProxy); err != nil {
			t.Fatal(err)
		}
		if kc.ProxyResolver == nil || kc.ProxyURL != "" || kc.ProxyBypassHosts != "" {
			t.Fatalf("want only the resolver: %+v", kc)
		}
		if a := kc.ProxyResolver("https://acct.store.test/"); a.Route != kernel.ProxyVia || a.URL != "http://127.0.0.1:3128" {
			t.Errorf("answer = %+v", a)
		}
	})

	t.Run("neither, with no proxy at all: resolver still registered", func(t *testing.T) {
		var kc kernel.Config
		if err := resolveKernelProxyWith(base(), &kc, func(*http.Request) (*url.URL, error) { return nil, nil }); err != nil {
			t.Fatal(err)
		}
		if kc.ProxyResolver == nil {
			t.Fatal("the resolver must be registered with no proxy variables, or the kernel reads ALL_PROXY")
		}
		if a := kc.ProxyResolver("https://my-workspace.cloud.databricks.com/"); a.Route != kernel.ProxyDirect {
			t.Errorf("answer = %+v, want direct", a)
		}
	})

	t.Run("warehouse pre-check: a refusal fails the connect, without the URL", func(t *testing.T) {
		var seen string
		var kc kernel.Config
		err := resolveKernelProxyWith(base(), &kc, func(r *http.Request) (*url.URL, error) {
			seen = r.URL.String()
			return url.Parse("socks4://user:fake-pass@proxy.internal:1080")
		})
		if !errors.Is(err, dbsqlerr.ErrInvalidKernelConfig) {
			t.Fatalf("err = %v, want ErrInvalidKernelConfig", err)
		}
		if seen != "https://my-workspace.cloud.databricks.com:443/" {
			t.Errorf("pre-check asked about %q", seen)
		}
		for _, secret := range []string{"fake-pass", "user", "proxy.internal"} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("error %q leaks %q", err, secret)
			}
		}
		if kc.ProxyResolver != nil {
			t.Error("no resolver after a failed pre-check")
		}
	})

	t.Run("the warehouse is decided with its host as written in the DSN", func(t *testing.T) {
		// The kernel asks in lower case; Go's localhost exemption is case-sensitive,
		// so the warehouse must be decided with the DSN's spelling, as on Thrift
		// and in the pre-check. Other destinations keep the kernel's spelling.
		var seen []string
		record := func(r *http.Request) (*url.URL, error) {
			seen = append(seen, r.URL.Scheme+"://"+r.URL.Host)
			return nil, nil
		}
		c := base()
		c.Host = "LOCALHOST"
		var kc kernel.Config
		if err := resolveKernelProxyWith(c, &kc, record); err != nil {
			t.Fatal(err)
		}
		for _, d := range []string{"https://localhost/", "https://localhost:443/", "https://LocalHost/",
			"https://localhost:8443/", "http://localhost/", "https://svc.localhost/"} {
			kc.ProxyResolver(d)
		}
		want := []string{"https://LOCALHOST:443", // pre-check
			"https://LOCALHOST:443", "https://LOCALHOST:443", "https://LOCALHOST:443",
			"https://localhost:8443", "http://localhost", "https://svc.localhost"}
		if strings.Join(seen, " ") != strings.Join(want, " ") {
			t.Errorf("decisions asked about\n %v\nwant\n %v", seen, want)
		}
	})

	t.Run("same destination", func(t *testing.T) {
		for _, tc := range []struct {
			a, b string
			want bool
		}{
			{"https://localhost/", "https://LOCALHOST:443/", true},
			{"HTTPS://W.dbx.test:0443/", "https://w.DBX.test:443/", true},
			{"https://[fd00::1]/", "https://[FD00::1]:443/", true},
			{"https://localhost:8443/", "https://LOCALHOST:443/", false},
			{"http://localhost/", "https://LOCALHOST:443/", false},
			{"http://localhost:443/", "https://LOCALHOST:443/", false},
			{"https://localhost./", "https://LOCALHOST:443/", false},
			{"https://localhost/", "", false},
			{"", "", false},
		} {
			if got := kernelSameDestination(tc.a, tc.b); got != tc.want {
				t.Errorf("kernelSameDestination(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		}
	})

	t.Run("warehouse destination", func(t *testing.T) {
		// The kernel's fold of WithPort into the host (src/config.rs
		// host_with_port_accepts_and_folds): 0 or the scheme default keeps the
		// host's port; otherwise a missing or default host port is replaced.
		for _, tc := range []struct {
			host string
			port int
			want string
		}{
			{"w.dbx.test", 443, "https://w.dbx.test:443/"},
			{"w.dbx.test", 0, "https://w.dbx.test:443/"},
			{"w.dbx.test", 8443, "https://w.dbx.test:8443/"},
			{"w.dbx.test:8443", 443, "https://w.dbx.test:8443/"},
			{"w.dbx.test:8443", 0, "https://w.dbx.test:8443/"},
			{"w.dbx.test:9000", 8443, "https://w.dbx.test:9000/"},
			{"w.dbx.test:443", 8443, "https://w.dbx.test:8443/"},
			{"w.dbx.test:", 8443, "https://w.dbx.test:8443/"},
			{"https://w.dbx.test/", 443, "https://w.dbx.test:443/"},
			{"HTTPS://w.dbx.test:443/", 8443, "https://w.dbx.test:8443/"},
			{"http://w.dbx.test", 0, "http://w.dbx.test:80/"},
			{"http://w.dbx.test", 443, "http://w.dbx.test:443/"},
			{"[fd00::1]", 443, "https://[fd00::1]:443/"},
			{"[fd00::1]:443", 8443, "https://[fd00::1]:8443/"},
			// Ports compare as numbers, as the kernel's URL parser reads them.
			{"w.dbx.test:0443", 8443, "https://w.dbx.test:8443/"},
			{"w.dbx.test:0443", 0, "https://w.dbx.test:443/"},
			{"w.dbx.test:08443", 443, "https://w.dbx.test:8443/"},
			{"http://w.dbx.test:080", 8080, "http://w.dbx.test:8080/"},
			{"w.dbx.test:0", 8443, ""},    // the kernel rejects port 0
			{"w.dbx.test:70000", 443, ""}, // out of range
			{"", 443, ""},
		} {
			c := base()
			c.Host, c.Port = tc.host, tc.port
			if got := kernelWarehouseDestination(c); got != tc.want {
				t.Errorf("kernelWarehouseDestination(%q, port %d) = %q, want %q", tc.host, tc.port, got, tc.want)
			}
		}
	})

	t.Run("an unparsable proxy variable is detected as Go's parser drops it", func(t *testing.T) {
		for _, tc := range []struct {
			value string
			drops bool
		}{
			{"", false},
			{"http://127.0.0.1:3128", false},
			{"127.0.0.1:3128", false},
			{"http://bad host:3128", false}, // Go re-parses it with http:// prepended (R28)
			{unparsableProxy, true},         // invalid escape in the password
			{"%zz", true},
			{"http://127.0.0.1:3128\n", true},            // control character
			{"socks4://user:fake-pass@127.0.0.1", false}, //nolint:gosec // G101: test literal
		} {
			if got := goDropsProxyValue(tc.value); got != tc.drops {
				t.Errorf("goDropsProxyValue(%q) = %v, want %v", tc.value, got, tc.drops)
			}
		}
	})

	// The real environment, in a child process per row.
	const marker = "KERNEL_PROXY_RESULT"
	if os.Getenv("DBSQL_TEST_RESOLVE_PROXY_CHILD") != "" {
		c := base()
		WithAccessToken("dapi-fake")(c)
		if h := os.Getenv("DBSQL_TEST_RESOLVE_PROXY_HOST"); h != "" {
			c.Host = h
		}
		if p := os.Getenv("DBSQL_TEST_RESOLVE_PROXY_PORT"); p != "" {
			_, _ = fmt.Sscan(p, &c.Port)
		}
		var kc kernel.Config
		err := resolveKernelProxy(c, &kc)
		res := map[string]any{"resolver": kc.ProxyResolver != nil, "proxy_url": kc.ProxyURL}
		if err != nil {
			res["err"] = err.Error()
			res["invalid_cfg"] = errors.Is(err, dbsqlerr.ErrInvalidKernelConfig)
		}
		if kc.ProxyResolver != nil {
			for role, d := range map[string]string{"warehouse": kernelWarehouseDestination(c), "storage": "https://acct.store.test/"} {
				a := kc.ProxyResolver(d)
				res[role] = map[string]any{"route": a.Route, "url": a.URL, "reason": a.Reason}
			}
		}
		out, _ := json.Marshal(res)
		_, _ = os.Stdout.WriteString(marker + " " + string(out) + "\n")
		return
	}
	for _, tc := range []struct {
		name       string
		env        map[string]string
		host, port string // overrides of base()'s Host and Port
		wantErr    bool
		warehouse  kernel.ProxyRoute
		storage    kernel.ProxyRoute
	}{
		{name: "no proxy variables: resolver, direct", env: nil, warehouse: kernel.ProxyDirect, storage: kernel.ProxyDirect},
		{name: "ALL_PROXY only is ignored, as on Thrift (R26)", env: map[string]string{"ALL_PROXY": "socks5://127.0.0.1:1080"}, warehouse: kernel.ProxyDirect, storage: kernel.ProxyDirect},
		{name: "HTTPS_PROXY", env: map[string]string{"HTTPS_PROXY": "http://127.0.0.1:3128"}, warehouse: kernel.ProxyVia, storage: kernel.ProxyVia},
		{name: "socks4 the warehouse selects fails at connect (R29)", env: map[string]string{"HTTPS_PROXY": "socks4://user:fake-pass@127.0.0.1:1080"}, wantErr: true},
		{name: "socks4 with the warehouse bypassed refuses storage (R30)", env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080", "NO_PROXY": "my-workspace.cloud.databricks.com"}, warehouse: kernel.ProxyDirect, storage: kernel.ProxyRefused},
		// Go drops an unparsable value and connects directly; the kernel path fails
		// closed, at connect for the warehouse.
		{name: "unparsable HTTPS_PROXY fails the connect", env: map[string]string{"HTTPS_PROXY": unparsableProxy}, wantErr: true},
		{name: "unparsable https_proxy (lower case) fails the connect", env: map[string]string{"https_proxy": unparsableProxy}, wantErr: true},
		{name: "unparsable HTTPS_PROXY fails even a NO_PROXY warehouse", env: map[string]string{"HTTPS_PROXY": unparsableProxy, "NO_PROXY": "my-workspace.cloud.databricks.com"}, wantErr: true},
		{name: "a valid HTTPS_PROXY wins over an unparsable https_proxy", env: map[string]string{"HTTPS_PROXY": "http://127.0.0.1:3128", "https_proxy": unparsableProxy}, warehouse: kernel.ProxyVia, storage: kernel.ProxyVia},
		{name: "an unparsable HTTP_PROXY does not affect https destinations", env: map[string]string{"HTTP_PROXY": unparsableProxy}, warehouse: kernel.ProxyDirect, storage: kernel.ProxyDirect},
		// The pre-check uses the port the kernel connects to: an embedded default
		// port is replaced by a non-default WithPort (kernel fold_host_port).
		{name: "embedded :443 with WithPort 8443: a :8443 NO_PROXY entry bypasses the warehouse", host: "my-workspace.cloud.databricks.com:443", port: "8443",
			env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080", "NO_PROXY": "my-workspace.cloud.databricks.com:8443"}, warehouse: kernel.ProxyDirect, storage: kernel.ProxyRefused},
		{name: "embedded :443 with WithPort 8443: a :443 NO_PROXY entry does not, so the connect fails", host: "my-workspace.cloud.databricks.com:443", port: "8443",
			env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080", "NO_PROXY": "my-workspace.cloud.databricks.com:443"}, wantErr: true},
		{name: "embedded :0443 with WithPort 8443: a :8443 NO_PROXY entry bypasses the warehouse", host: "my-workspace.cloud.databricks.com:0443", port: "8443",
			env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080", "NO_PROXY": "my-workspace.cloud.databricks.com:8443"}, warehouse: kernel.ProxyDirect, storage: kernel.ProxyRefused},
		{name: "embedded :9000 wins over WithPort 8443", host: "my-workspace.cloud.databricks.com:9000", port: "8443",
			env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:1080", "NO_PROXY": "my-workspace.cloud.databricks.com:9000"}, warehouse: kernel.ProxyDirect, storage: kernel.ProxyRefused},
	} {
		t.Run("env: "+tc.name, func(t *testing.T) {
			var res struct {
				Resolver   bool        `json:"resolver"`
				ProxyURL   string      `json:"proxy_url"`
				Err        string      `json:"err"`
				InvalidCfg bool        `json:"invalid_cfg"`
				Warehouse  childAnswer `json:"warehouse"`
				Storage    childAnswer `json:"storage"`
			}
			extra := []string{"DBSQL_TEST_RESOLVE_PROXY_CHILD=1", "DBSQL_TEST_RESOLVE_PROXY_HOST=" + tc.host, "DBSQL_TEST_RESOLVE_PROXY_PORT=" + tc.port}
			raw := runProxyEnvChild(t, "TestResolveKernelProxy", marker, tc.env, extra...)
			if err := json.Unmarshal([]byte(raw), &res); err != nil {
				t.Fatalf("bad child result %q: %v", raw, err)
			}
			if tc.wantErr {
				if !res.InvalidCfg || res.Resolver {
					t.Fatalf("want ErrInvalidKernelConfig and no resolver: %+v", res)
				}
				if strings.Contains(res.Err, "fake-pass") || strings.Contains(res.Err, "p%zz") || strings.Contains(res.Err, "127.0.0.1") {
					t.Errorf("error leaks the proxy URL: %q", res.Err)
				}
				return
			}
			if res.Err != "" || !res.Resolver || res.ProxyURL != "" {
				t.Fatalf("want only the resolver: %+v", res)
			}
			if res.Warehouse.Route != tc.warehouse {
				t.Errorf("warehouse route = %v (%s), want %v", res.Warehouse.Route, res.Warehouse.Reason, tc.warehouse)
			}
			if res.Storage.Route != tc.storage {
				t.Errorf("storage route = %v (%s), want %v", res.Storage.Route, res.Storage.Reason, tc.storage)
			}
		})
	}
}

// TestKernelProxyEnvSnapshotSkew: net/http caches the proxy environment on its
// first use. When that snapshot held an unparsable variable (so Go uses no
// proxy) and the variable is cleared or corrected before the first kernel
// connection, the kernel path still refuses instead of connecting directly. In a
// child process per case, since both reads happen once per process.
func TestKernelProxyEnvSnapshotSkew(t *testing.T) {
	const marker = "PROXY_SKEW_RESULT"
	if mode := os.Getenv("DBSQL_TEST_PROXY_SKEW_CHILD"); mode != "" {
		if mode == "set-in-process" {
			_ = os.Setenv("HTTPS_PROXY", unparsableProxy)
		}
		// The Thrift path's first decision takes net/http's snapshot.
		u, _ := url.Parse("https://acct.store.test/")
		_, _ = http.ProxyFromEnvironment(&http.Request{URL: u, Header: http.Header{}})
		switch mode {
		case "cleared":
			_ = os.Unsetenv("HTTPS_PROXY")
		case "corrected":
			_ = os.Setenv("HTTPS_PROXY", "http://127.0.0.1:3128")
		}
		res := map[string]any{}
		for role, d := range map[string]string{"storage": "https://acct.store.test/", "bypassed": "https://login.idp.test/"} { //nolint:gosec // G101: test URLs, no credentials
			pu, _ := url.Parse(d)
			p, _ := http.ProxyFromEnvironment(&http.Request{URL: pu, Header: http.Header{}})
			a := kernelProxyAnswer(d, kernelEnvironmentProxy)
			res[role] = map[string]any{"route": a.Route, "reason": a.Reason, "thrift_direct": p == nil}
		}
		c := config.WithDefaults()
		c.Host, c.Port, c.WarehouseID = "w.dbx.test", 443, "abc"
		var kc kernel.Config
		err := resolveKernelProxy(c, &kc)
		res["connect_invalid_cfg"] = errors.Is(err, dbsqlerr.ErrInvalidKernelConfig)
		out, _ := json.Marshal(res)
		_, _ = os.Stdout.WriteString(marker + " " + string(out) + "\n")
		return
	}
	for _, tc := range []struct {
		mode string
		env  map[string]string
	}{
		{"cleared", map[string]string{"HTTPS_PROXY": unparsableProxy, "NO_PROXY": "login.idp.test"}},
		{"corrected", map[string]string{"HTTPS_PROXY": unparsableProxy, "NO_PROXY": "login.idp.test"}},
		// The process starts clean and writes the unparsable value itself before
		// the Thrift snapshot: the kernel's first-use read sees it.
		{"set-in-process", map[string]string{"NO_PROXY": "login.idp.test"}},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			raw := runProxyEnvChild(t, "TestKernelProxyEnvSnapshotSkew", marker, tc.env, "DBSQL_TEST_PROXY_SKEW_CHILD="+tc.mode)
			type skewAnswer struct {
				childAnswer
				ThriftDirect bool `json:"thrift_direct"`
			}
			var res struct {
				Storage           skewAnswer `json:"storage"`
				Bypassed          skewAnswer `json:"bypassed"`
				ConnectInvalidCfg bool       `json:"connect_invalid_cfg"`
			}
			if err := json.Unmarshal([]byte(raw), &res); err != nil {
				t.Fatalf("bad child result %q: %v", raw, err)
			}
			for role, a := range map[string]skewAnswer{"storage": res.Storage, "bypassed": res.Bypassed} {
				if !a.ThriftDirect {
					t.Errorf("%s: Thrift's cached decision is not direct; the case does not set up the skew", role)
				}
				if a.Route != kernel.ProxyRefused {
					t.Errorf("%s: kernel route %v, want refused (the cached parse failure must not become direct)", role, a.Route)
				}
				if strings.Contains(a.Reason, "p%zz") || strings.Contains(a.Reason, "127.0.0.1") {
					t.Errorf("%s: reason %q leaks the proxy variable", role, a.Reason)
				}
			}
			if !res.ConnectInvalidCfg {
				t.Error("the warehouse pre-check must fail the connect with ErrInvalidKernelConfig")
			}
		})
	}
}

// childAnswer is a resolver answer as a child process reports it.
type childAnswer struct {
	Route  kernel.ProxyRoute `json:"route"`
	Reason string            `json:"reason"`
}

// proxyMatchDest is one destination of a TestKernelProxyResolverMatchesThrift row.
type proxyMatchDest struct {
	Role string `json:"role"`
	URL  string `json:"url"`
	// Thrift is the route recorded for this destination by the first-pass loopback
	// harness (evidence/routing-harness/routing_results.json, Thrift column):
	// "proxy" (including proxy-attempt: Go chose a proxy that then failed) or
	// "direct". Empty for the rows this feature adds.
	Thrift string `json:"thrift,omitempty"`
}

type proxyMatchRow struct {
	Name  string
	Env   map[string]string
	Dests []proxyMatchDest
	// Refused: destinations Go proxies but the kernel path refuses (accepted
	// differences: socks4/socks4a and unknown schemes fail closed).
	Refused map[string]bool
	// RefusedThriftDirect: destinations Go connects to directly because it drops
	// an unparsable proxy variable, which the kernel path refuses (fail closed).
	RefusedThriftDirect map[string]bool
}

type proxyMatchResult struct {
	URL           string `json:"url"`
	KernelDst     string `json:"kernel_dst"`
	ThriftRoute   string `json:"thrift_route"`
	ThriftProxy   string `json:"thrift_proxy"`
	ThriftScheme  string `json:"thrift_scheme"`
	ThriftHasUser bool   `json:"thrift_has_user"`
	Route         string `json:"route"`
	ProxyHostPort string `json:"proxy_host_port"`
	ProxyScheme   string `json:"proxy_scheme"`
	ProxyHasUser  bool   `json:"proxy_has_user"`
	Reason        string `json:"reason"`
	// PrecheckRoute is the connect-time warehouse pre-check's route (warehouse
	// destinations only); it must equal Route.
	PrecheckRoute string `json:"precheck_route,omitempty"`
}

// kernelDestinationOf is the string the kernel passes the resolver for a request
// URL: scheme://host[:port]/ with the host lower-cased (a trailing dot kept) and
// the port only when it is not the scheme's default (reqwest's Url form).
func kernelDestinationOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	host := strings.ToLower(u.Hostname())
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	defaultPort := map[string]string{"https": "443", "http": "80"}[u.Scheme]
	if p := u.Port(); p != "" && p != defaultPort {
		host += ":" + p
	}
	return u.Scheme + "://" + host + "/"
}

func routeName(r kernel.ProxyRoute) string {
	switch r {
	case kernel.ProxyDirect:
		return "direct"
	case kernel.ProxyVia:
		return "proxy"
	default:
		return "refused"
	}
}

// withDefaultPort is u's host:port with Go's default proxy port filled in.
func withDefaultPort(u *url.URL) string {
	if u.Port() != "" {
		return u.Host
	}
	port := map[string]string{"http": "80", "https": "443", "socks5": "1080", "socks5h": "1080"}[u.Scheme]
	return net.JoinHostPort(u.Hostname(), port)
}

// TestKernelProxyResolverMatchesThrift is the per-destination table (issue
// databricks-sql-go#611 item 3): for every first-pass harness row (R01-R31), the
// rows this feature adds (R32-R40, X1-X3) and each destination role, the kernel
// resolver's answer routes like http.ProxyFromEnvironment, the Thrift path's
// decision, and that decision equals the one the first-pass harness recorded.
// Each row runs in a child process, since Go reads the environment once.
func TestKernelProxyResolverMatchesThrift(t *testing.T) {
	const marker = "PROXY_MATCH_RESULT"
	if raw := os.Getenv("DBSQL_TEST_PROXY_MATCH_CHILD"); raw != "" {
		var dests []proxyMatchDest
		if err := json.Unmarshal([]byte(raw), &dests); err != nil {
			t.Fatal(err)
		}
		// The resolver the connector registers for the row's warehouse (the first
		// warehouse destination, its host as written; w.dbx.test without one).
		c := config.WithDefaults()
		c.Host, c.Port = "w.dbx.test", 443
		for _, d := range dests {
			if d.Role == "warehouse" {
				u, err := url.Parse(d.URL)
				if err != nil {
					t.Fatal(err)
				}
				c.Host, c.Port = u.Scheme+"://"+u.Host, 0
				break
			}
		}
		warehouse := kernelWarehouseDestination(c)
		resolver := kernelProxyResolverFor(warehouse, kernelEnvironmentProxy) // the production decision
		var out []proxyMatchResult
		for _, d := range dests {
			r := proxyMatchResult{URL: d.URL, KernelDst: kernelDestinationOf(d.URL)}
			u, err := url.Parse(d.URL)
			if err != nil {
				t.Fatal(err)
			}
			if d.Role == "warehouse" {
				r.PrecheckRoute = routeName(resolver(warehouse).Route)
			}
			p, err := http.ProxyFromEnvironment(&http.Request{URL: u, Header: http.Header{}})
			switch {
			case err != nil:
				r.ThriftRoute = "error"
			case p == nil:
				r.ThriftRoute = "direct"
			default:
				r.ThriftRoute, r.ThriftProxy, r.ThriftScheme, r.ThriftHasUser = "proxy", withDefaultPort(p), p.Scheme, p.User != nil
			}
			a := resolver(r.KernelDst)
			r.Route, r.Reason = routeName(a.Route), a.Reason
			if a.Route == kernel.ProxyVia {
				pu, err := url.Parse(a.URL)
				if err != nil {
					t.Fatalf("answer URL does not parse: %v", err)
				}
				r.ProxyHostPort, r.ProxyScheme, r.ProxyHasUser = pu.Host, pu.Scheme, pu.User != nil
			}
			out = append(out, r)
		}
		b, _ := json.Marshal(out)
		_, _ = os.Stdout.WriteString(marker + " " + string(b) + "\n")
		return
	}

	const p = "http://127.0.0.1:3128"
	d := func(role, u, thrift string) proxyMatchDest { return proxyMatchDest{Role: role, URL: u, Thrift: thrift} }
	rows := []proxyMatchRow{
		{Name: "R01-no-no-proxy", Env: map[string]string{"HTTPS_PROXY": p}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "proxy"), d("oauth", "https://login.idp.test/", "proxy")}},
		{Name: "R02-bare-domain", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "store.test,login.idp.test"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "direct"), d("storage", "https://store.test/", "direct"), d("oauth", "https://login.idp.test/", "direct")}},
		{Name: "R03-leading-dot", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".store.test"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "direct"), d("storage", "https://store.test/", "proxy")}},
		{Name: "R04-star-dot", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "*.store.test"}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test/", "direct"), d("storage", "https://store.test/", "proxy")}},
		{Name: "R05-gcs-path-style-leading-dot", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".storage.googleapis.test"}, Dests: []proxyMatchDest{d("storage", "https://storage.googleapis.test/bucket/obj", "proxy")}},
		{Name: "R06-gcs-path-style-parent-dot", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".googleapis.test"}, Dests: []proxyMatchDest{d("storage", "https://storage.googleapis.test/bucket/obj", "direct")}},
		{Name: "R07-azure-shaped", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".blob.core.windows.test,.dfs.core.windows.test,login.microsoftonline.test"}, Dests: []proxyMatchDest{d("warehouse", "https://adb-1.11.azuredatabricks.test/", "proxy"), d("storage", "https://acct.blob.core.windows.test/c/f", "direct"), d("storage", "https://acct.dfs.core.windows.test/c/f", "direct"), d("oauth", "https://login.microsoftonline.test/t/oauth2/token", "direct")}},
		{Name: "R08-s3-virtual-hosted", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".amazonaws.test"}, Dests: []proxyMatchDest{d("warehouse", "https://dbc-1.cloud.databricks.test/", "proxy"), d("storage", "https://bucket.s3.us-west-2.amazonaws.test/k", "direct")}},
		{Name: "R09-warehouse-domain-dot", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".cloud.databricks.test"}, Dests: []proxyMatchDest{d("warehouse", "https://dbc-1.cloud.databricks.test/", "direct"), d("storage", "https://bucket.s3.us-west-2.amazonaws.test/k", "proxy")}},
		{Name: "R10-host-port-443", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "acct.store.test:443"}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test/", "direct"), d("storage", "https://acct.store.test:8443/", "proxy")}},
		{Name: "R11-host-port-other", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "acct.store.test:8443"}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test/", "proxy"), d("storage", "https://acct.store.test:8443/", "direct")}},
		{Name: "R12-warehouse-port-entry", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "w.dbx.test:443"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test:8443/", "proxy"), d("oauth", "https://w.dbx.test/oidc", "direct")}},
		{Name: "R13-warehouse-subdomain-entry", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": ".w.dbx.test"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://sub.w.dbx.test/", "direct")}},
		{Name: "R14-http-warehouse-http-proxy", Env: map[string]string{"HTTP_PROXY": p}, Dests: []proxyMatchDest{d("warehouse", "http://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "direct")}},
		{Name: "R15-cidr-and-ip", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "192.0.2.0/24,198.51.100.7"}, Dests: []proxyMatchDest{d("storage", "https://192.0.2.10/", "direct"), d("storage", "https://198.51.100.7/", "direct"), d("storage", "https://198.51.100.8/", "proxy"), d("storage", "https://acct.store.test/", "proxy")}},
		{Name: "R16-ip-port", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "198.51.100.7:443,198.51.100.9:8443"}, Dests: []proxyMatchDest{d("storage", "https://198.51.100.7/", "direct"), d("storage", "https://198.51.100.9/", "proxy")}},
		{Name: "R17-ipv6", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "2001:db8::/32,[2001:db9::1]:443"}, Dests: []proxyMatchDest{d("storage", "https://[2001:db8::10]/", "direct"), d("storage", "https://[2001:db9::1]/", "direct"), d("storage", "https://[3fff::1]/", "proxy")}},
		{Name: "R18-star", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "*"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "direct")}},
		{Name: "R19-star-in-list", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "other.test, *"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "direct")}},
		{Name: "R20-case", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "ACCT.Store.TEST"}, Dests: []proxyMatchDest{d("warehouse", "https://W.DBX.test/", "proxy"), d("storage", "https://acct.store.test/", "direct")}},
		{Name: "R21-trailing-dot-entry", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "store.test."}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test/", "proxy"), d("storage", "https://store.test/", "proxy")}},
		{Name: "R22-trailing-dot-host", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "store.test"}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test./", "proxy")}},
		{Name: "R23-localhost-subdomain", Env: map[string]string{"HTTPS_PROXY": p}, Dests: []proxyMatchDest{d("storage", "https://svc.localhost/", "proxy"), d("storage", "https://localhost/", "direct")}},
		{Name: "R24-idna-entry", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "bücher.store.test"}, Dests: []proxyMatchDest{d("storage", "https://xn--bcher-kva.store.test/", "direct")}},
		{Name: "R25-warehouse-bypassed-https-proxy", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "w.dbx.test"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "proxy"), d("oauth", "https://login.idp.test/", "proxy")}},
		{Name: "R26-all-proxy-only", Env: map[string]string{"ALL_PROXY": p}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "direct")}},
		{Name: "R27-http-proxy-only-https-warehouse", Env: map[string]string{"HTTP_PROXY": p}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "direct")}},
		{Name: "R28-malformed-https-proxy", Env: map[string]string{"HTTPS_PROXY": "http://bad host:3128"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "proxy")}},
		{Name: "R29-socks4-warehouse-selects", Env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:9"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "proxy")},
			Refused: map[string]bool{"https://w.dbx.test/": true, "https://acct.store.test/": true}},
		{Name: "R30-socks4-warehouse-bypassed", Env: map[string]string{"HTTPS_PROXY": "socks4://127.0.0.1:9", "NO_PROXY": "w.dbx.test"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "proxy")},
			Refused: map[string]bool{"https://acct.store.test/": true}},
		{Name: "R31-spaces-and-empty-entries", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": " store.test , , login.idp.test "}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test/", "direct"), d("oauth", "https://login.idp.test/", "direct")}},
		// Rows added by this feature (decisions D3 edge cases).
		{Name: "R32-proxy-credentials", Env: map[string]string{"HTTPS_PROXY": "http://user:fake-pass@127.0.0.1:3128"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "proxy")}}, //nolint:gosec // G101: test literals
		{Name: "R33-socks5", Env: map[string]string{"HTTPS_PROXY": "socks5://127.0.0.1:1080", "NO_PROXY": "login.idp.test"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "proxy"), d("oauth", "https://login.idp.test/", "direct")}},
		{Name: "R34-socks5h", Env: map[string]string{"HTTPS_PROXY": "socks5h://u:p@127.0.0.1:1080"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "https://acct.store.test/", "proxy")}},
		{Name: "R35-redirect-targets", Env: map[string]string{"HTTP_PROXY": p, "HTTPS_PROXY": p, "NO_PROXY": "bypass.store.test"}, Dests: []proxyMatchDest{d("storage", "http://bypass.store.test/start", "direct"), d("redirect", "http://acct.store.test/next", "proxy"), d("storage", "https://acct.store.test/start", "proxy"), d("redirect", "https://bypass.store.test/back", "direct")}},
		{Name: "R36-same-ip-port-different-decisions", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "a.store.test"}, Dests: []proxyMatchDest{d("storage", "https://a.store.test:8443/", "direct"), d("storage", "https://b.store.test:8443/", "proxy"), d("storage", "https://a.store.test:8443/x", "direct"), d("storage", "https://b.store.test:8443/x", "proxy")}},
		{Name: "R37-upper-case", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "ACCT.STORE.TEST"}, Dests: []proxyMatchDest{d("storage", "https://ACCT.Store.TEST/", "direct"), d("warehouse", "https://W.DBX.TEST/", "proxy")}},
		{Name: "R38-trailing-dot", Env: map[string]string{"HTTPS_PROXY": p, "NO_PROXY": "acct.store.test."}, Dests: []proxyMatchDest{d("storage", "https://acct.store.test./", ""), d("storage", "https://acct.store.test/", "")}},
		// Decisions D7: Go exempts only the literal lower-case localhost, and the
		// kernel asks in lower case; the warehouse is decided as written in the DSN.
		{Name: "R39-upper-case-localhost-warehouse", Env: map[string]string{"HTTPS_PROXY": p}, Dests: []proxyMatchDest{d("warehouse", "https://LOCALHOST/", "proxy")}},
		{Name: "R40-lower-case-localhost-warehouse", Env: map[string]string{"HTTPS_PROXY": p}, Dests: []proxyMatchDest{d("warehouse", "https://localhost/", "direct")}},
		// An unknown proxy scheme: Thrift sends an HTTP CONNECT to it; the kernel
		// path refuses (documented difference, safe direction).
		{Name: "X1-unknown-scheme", Env: map[string]string{"HTTPS_PROXY": "ftp://127.0.0.1:21"}, Dests: []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy")},
			Refused: map[string]bool{"https://w.dbx.test/": true}},
		// A proxy variable Go's parser drops (an unescaped % in the password): Go
		// uses no proxy and connects directly; the kernel path refuses every
		// destination of that scheme. An unparsable HTTP_PROXY leaves https alone.
		{Name: "X2-unparsable-https-proxy", Env: map[string]string{"HTTPS_PROXY": unparsableProxy, "NO_PROXY": "login.idp.test"},
			Dests:               []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "direct"), d("storage", "https://acct.store.test/", "direct"), d("oauth", "https://login.idp.test/", "direct"), d("storage", "http://acct.store.test/", "direct")},
			RefusedThriftDirect: map[string]bool{"https://w.dbx.test/": true, "https://acct.store.test/": true, "https://login.idp.test/": true}},
		{Name: "X3-unparsable-http-proxy", Env: map[string]string{"HTTP_PROXY": unparsableProxy, "HTTPS_PROXY": p},
			Dests:               []proxyMatchDest{d("warehouse", "https://w.dbx.test/", "proxy"), d("storage", "http://acct.store.test/", "direct")},
			RefusedThriftDirect: map[string]bool{"http://acct.store.test/": true}},
	}
	for _, row := range rows {
		t.Run(row.Name, func(t *testing.T) {
			spec, _ := json.Marshal(row.Dests)
			raw := runProxyEnvChild(t, "TestKernelProxyResolverMatchesThrift", marker, row.Env, "DBSQL_TEST_PROXY_MATCH_CHILD="+string(spec))
			var results []proxyMatchResult
			if err := json.Unmarshal([]byte(raw), &results); err != nil {
				t.Fatalf("bad child result %q: %v", raw, err)
			}
			if len(results) != len(row.Dests) {
				t.Fatalf("got %d results for %d destinations", len(results), len(row.Dests))
			}
			for i, r := range results {
				dst := row.Dests[i]
				if dst.Role == "warehouse" && r.PrecheckRoute != r.Route {
					t.Errorf("%s %s: connect-time pre-check %q, but the kernel's request is routed %q", dst.Role, dst.URL, r.PrecheckRoute, r.Route)
				}
				if dst.Thrift != "" && r.ThriftRoute != dst.Thrift {
					t.Errorf("%s %s: Thrift decision %q, but the first-pass harness recorded %q", dst.Role, dst.URL, r.ThriftRoute, dst.Thrift)
				}
				if row.Refused[dst.URL] {
					if r.ThriftRoute != "proxy" || r.Route != "refused" {
						t.Errorf("%s %s: Thrift %q / kernel %q, want proxy / refused", dst.Role, dst.URL, r.ThriftRoute, r.Route)
					}
					continue
				}
				if row.RefusedThriftDirect[dst.URL] {
					if r.ThriftRoute != "direct" || r.Route != "refused" {
						t.Errorf("%s %s: Thrift %q / kernel %q, want direct / refused", dst.Role, dst.URL, r.ThriftRoute, r.Route)
					}
					if strings.Contains(r.Reason, "p%zz") || strings.Contains(r.Reason, "127.0.0.1") {
						t.Errorf("%s %s: reason %q leaks the proxy variable", dst.Role, dst.URL, r.Reason)
					}
					continue
				}
				if r.Route != r.ThriftRoute {
					t.Errorf("%s %s (kernel asks %s): kernel %q (%s), Thrift %q", dst.Role, dst.URL, r.KernelDst, r.Route, r.Reason, r.ThriftRoute)
					continue
				}
				if r.Route != "proxy" {
					continue
				}
				wantScheme := r.ThriftScheme
				if wantScheme == "socks5" {
					wantScheme = "socks5h"
				}
				if r.ProxyScheme != wantScheme || r.ProxyHostPort != r.ThriftProxy || r.ProxyHasUser != r.ThriftHasUser {
					t.Errorf("%s %s: kernel proxy %s://%s (user %v), Thrift %s://%s (user %v)", dst.Role, dst.URL,
						r.ProxyScheme, r.ProxyHostPort, r.ProxyHasUser, r.ThriftScheme, r.ThriftProxy, r.ThriftHasUser)
				}
			}
		})
	}
}
