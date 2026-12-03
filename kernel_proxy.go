package dbsql

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
)

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// proxy resolution is pure Go (no kernel C symbol), so keeping it in the default
// build lets its test run under CGO_ENABLED=0 rather than being dead behind the
// tag. newKernelBackend (tagged) calls proxyForEndpoint.

// proxyForEndpoint resolves the environment proxy for the kernel: one proxy URL
// that the kernel uses for every destination (warehouse, CloudFetch storage,
// OAuth), plus a bypass list the kernel matches per destination. It reads the
// same HTTP(S)_PROXY / NO_PROXY variables as the Thrift transport's
// http.ProxyFromEnvironment, and decides the warehouse itself with that function.
// It returns "" (no proxy) when no proxy applies, which leaves the environment to
// the kernel as before.
func proxyForEndpoint(cfg *config.Config) (proxyURL, bypassHosts string, err error) {
	return proxyForEndpointFunc(cfg, http.ProxyFromEnvironment, proxyEnvSnapshot())
}

var (
	proxyEnvOnce sync.Once
	proxyEnvOS   proxyEnv
)

// proxyEnvSnapshot reads the proxy environment once per process, like
// http.ProxyFromEnvironment, so the warehouse decision and the other destinations
// come from the same values: later changes to the environment don't apply, as on
// the Thrift path. It triggers ProxyFromEnvironment's own one-time read first, so
// both snapshots are taken together unless net/http already read the environment
// earlier in the process.
func proxyEnvSnapshot() proxyEnv {
	proxyEnvOnce.Do(func() {
		_, _ = http.ProxyFromEnvironment(&http.Request{URL: &url.URL{Scheme: "https", Host: "proxy-env.invalid"}})
		proxyEnvOS = proxyEnvFromOS()
	})
	return proxyEnvOS
}

// proxyEnv is the proxy environment as golang.org/x/net/http/httpproxy (behind
// http.ProxyFromEnvironment) reads it. The stdlib copy of that package is not
// importable, so the few rules the kernel path needs are mirrored here.
type proxyEnv struct {
	HTTPProxy, HTTPSProxy, NoProxy string
	CGI                            bool
}

func proxyEnvFromOS() proxyEnv {
	return proxyEnv{
		HTTPProxy:  getEnvAny("HTTP_PROXY", "http_proxy"),
		HTTPSProxy: getEnvAny("HTTPS_PROXY", "https_proxy"),
		NoProxy:    getEnvAny("NO_PROXY", "no_proxy"),
		CGI:        os.Getenv("REQUEST_METHOD") != "",
	}
}

func getEnvAny(names ...string) string {
	for _, n := range names {
		if v := os.Getenv(n); v != "" {
			return v
		}
	}
	return ""
}

// proxyFor returns the proxy Go uses for a request with this scheme, ignoring
// NO_PROXY, or nil when there is none. Like httpproxy, an unparsable value counts
// as unset and HTTP_PROXY is ignored in a CGI process.
func (e proxyEnv) proxyFor(scheme string) *url.URL {
	var raw string
	switch scheme {
	case "https":
		raw = e.HTTPSProxy
	case "http":
		if e.CGI {
			return nil
		}
		raw = e.HTTPProxy
	}
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		if u, err := url.Parse("http://" + raw); err == nil {
			return u
		}
		return nil
	}
	return u
}

// proxyForEndpointFunc is the testable core. resolve decides the warehouse
// (http.ProxyFromEnvironment in production; tests inject a deterministic
// resolver because that function snapshots the environment once per process), and
// env supplies the proxy and NO_PROXY for the other destinations.
//
//   - Warehouse proxied: its proxy URL goes to the kernel with the NO_PROXY bypass
//     list, so storage and OAuth hosts in NO_PROXY connect directly. The kernel
//     path is https-only (validateKernelConfigContext), so that proxy is the
//     HTTPS_PROXY that storage and OAuth hosts would use on Thrift too.
//   - Warehouse not proxied (NO_PROXY, loopback, or no proxy for its scheme) while
//     HTTPS_PROXY is set: HTTPS_PROXY goes to the kernel, since storage and OAuth
//     use https, with the warehouse host added to the bypass list. Otherwise the
//     kernel would read the raw environment, and a socks5:// value would resolve
//     other hosts locally instead of at the proxy. A socks4 or socks4a proxy is
//     passed as is here, since no request may select it.
//   - Warehouse not proxied and no HTTPS_PROXY, NO_PROXY=*, a resolver error or an
//     unbuildable endpoint: "" (the kernel applies its own environment handling).
//
// A SOCKS proxy is mapped to the Thrift path's behavior (see kernelEnvProxyURL).
func proxyForEndpointFunc(cfg *config.Config, resolve func(*http.Request) (*url.URL, error), env proxyEnv) (proxyURL, bypassHosts string, err error) {
	// Build the endpoint from scheme/host/port directly rather than via
	// cfg.ToEndpointURL(): that requires a non-empty HTTPPath and errors in the
	// warehouse-id addressing mode the kernel prefers (HTTPPath == ""), which would
	// swallow the error and silently return "" (direct) — ignoring HTTPS_PROXY.
	// Only scheme+host matter for the proxy/NO_PROXY decision; the path is
	// irrelevant, so omitting it is correct here.
	if cfg.Host == "" {
		return "", "", nil
	}
	scheme := cfg.Protocol
	if scheme == "" {
		scheme = "https"
	}
	endpoint, err := url.Parse(fmt.Sprintf("%s://%s", scheme, cfg.Host))
	if err != nil {
		return "", "", nil
	}
	// A port already in the host wins, as in the kernel; appending cfg.Port too
	// would build an unparsable `h:8443:443` and silently skip the proxy.
	if endpoint.Port() == "" && cfg.Port != 0 {
		endpoint.Host = net.JoinHostPort(endpoint.Hostname(), strconv.Itoa(cfg.Port))
	}
	req, err := http.NewRequest(http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return "", "", nil
	}
	warehouseProxy, err := resolve(req)
	if err != nil {
		return "", "", nil
	}
	proxy := warehouseProxy
	if proxy == nil {
		// Only storage and OAuth hosts can use the proxy now, and they are https.
		proxy = env.proxyFor("https")
		if proxy == nil || noProxyAll(env.NoProxy) {
			return "", "", nil
		}
	}
	proxyURL, err = kernelEnvProxyURL(proxy, warehouseProxy != nil)
	if err != nil {
		return "", "", err
	}
	return proxyURL, kernelBypassHosts(env.NoProxy, strings.ToLower(endpoint.Hostname()), warehouseProxy == nil), nil
}

// kernelEnvProxyURL keeps the Thrift path's SOCKS behavior for an
// environment-derived proxy. net/http dials socks5:// by sending the target host
// name to the proxy, so the proxy resolves DNS; the kernel resolves socks5://
// targets locally and socks5h:// at the proxy, so socks5 is rewritten to socks5h.
// net/http cannot use a socks4/socks4a proxy, so when the warehouse selects one
// (warehouseSelects) the connection fails closed here rather than connect on the
// kernel path only. When the warehouse bypasses it, a request may never select
// it, so the URL is passed as is: hosts the kernel does route through it use the
// configured socks4 proxy (never a direct connection), where the Thrift path
// would fail. The error names the scheme and never the URL, which may carry
// credentials. Explicit WithKernelProxy URLs skip this.
func kernelEnvProxyURL(u *url.URL, warehouseSelects bool) (string, error) {
	switch u.Scheme {
	case "socks5":
		rewritten := *u
		rewritten.Scheme = "socks5h"
		return rewritten.String(), nil
	case "socks4", "socks4a":
		if !warehouseSelects {
			return u.String(), nil
		}
		return "", fmt.Errorf("databricks: a %s:// proxy from the HTTP(S)_PROXY environment variable is %w: "+
			"the default backend cannot use it either; use socks5:// or socks5h://, or set it with WithKernelProxy",
			u.Scheme, dbsqlerr.ErrInvalidKernelConfig)
	}
	return u.String(), nil
}

// kernelLoopbackBypass mirrors Go never proxying localhost or a loopback address.
// Go exempts only the exact name localhost, while the kernel's entry also matches
// its subdomains, so these entries go through the same warehouse filter as
// NO_PROXY entries.
var kernelLoopbackBypass = []string{"localhost", "127.0.0.0/8", "::1"}

// kernelBypassHosts translates NO_PROXY into the kernel's bypass list. The kernel
// (reqwest/hyper-util) matches hosts only: `*`, IP and CIDR entries, and domain
// entries that match the domain and its subdomains, with or without a leading dot.
// Go's rules (httpproxy) differ in two ways, handled like this:
//
//   - Port-specific entries (`host:port`): kept as the bare host when the port is
//     443, the port the kernel uses for CloudFetch storage and OAuth hosts, and
//     dropped otherwise. A dropped entry stays proxied on the kernel path.
//   - `.example.com` (and `*.example.com`) match only subdomains in Go, but also
//     example.com itself in the kernel.
//
// The warehouse always gets Go's exact decision: when Go bypasses it, its host is
// added; when Go proxies it, entries that would bypass it in the kernel
// (including the loopback entries) are dropped. Non-ASCII entries are dropped: Go
// converts them with IDNA, which needs golang.org/x/net, and the kernel only sees
// ASCII host names, so they could not match.
func kernelBypassHosts(noProxy, warehouseHost string, warehouseBypassed bool) string {
	candidates := append([]string(nil), kernelLoopbackBypass...)
	for _, p := range strings.Split(noProxy, ",") {
		if entry, ok := kernelBypassEntry(p); ok {
			candidates = append(candidates, entry)
		}
	}
	entries := make([]string, 0, len(candidates)+1)
	for _, entry := range candidates {
		if !warehouseBypassed && kernelBypassMatches(entry, warehouseHost) {
			continue
		}
		entries = append(entries, entry)
	}
	if warehouseBypassed {
		entries = append(entries, warehouseHost)
	}
	seen := make(map[string]bool, len(entries))
	out := entries[:0]
	for _, e := range entries {
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}
	return strings.Join(out, ",")
}

// kernelBypassEntry converts one NO_PROXY entry, parsed as httpproxy does.
func kernelBypassEntry(p string) (string, bool) {
	p = strings.ToLower(strings.TrimSpace(p))
	if p == "" {
		return "", false
	}
	for i := 0; i < len(p); i++ {
		if p[i] >= 0x80 {
			return "", false
		}
	}
	if p == "*" {
		return "*", true
	}
	if _, cidr, err := net.ParseCIDR(p); err == nil {
		return cidr.String(), true
	}
	host, port, err := net.SplitHostPort(p)
	if err != nil {
		host, port = p, ""
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	if host == "" || (port != "" && port != "443") {
		return "", false
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.String(), true
	}
	if strings.HasPrefix(host, "*.") {
		host = host[1:]
	}
	if host == "." {
		return "", false
	}
	return host, true
}

// kernelBypassMatches reports whether the kernel's matcher bypasses host for entry.
func kernelBypassMatches(entry, host string) bool {
	if entry == "*" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		if _, cidr, err := net.ParseCIDR(entry); err == nil {
			return cidr.Contains(ip)
		}
		eip := net.ParseIP(entry)
		return eip != nil && eip.Equal(ip)
	}
	d := strings.TrimPrefix(entry, ".")
	return host == d || strings.HasSuffix(host, "."+d)
}

// noProxyAll reports whether NO_PROXY contains `*`, which bypasses every host.
func noProxyAll(noProxy string) bool {
	for _, p := range strings.Split(noProxy, ",") {
		if strings.TrimSpace(p) == "*" {
			return true
		}
	}
	return false
}
