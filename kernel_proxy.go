package dbsql

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
)

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// the proxy decision is pure Go (no kernel C symbol), so keeping it in the default
// build lets its tests run under CGO_ENABLED=0. The tagged kernel backend hands
// the resolver to the kernel (internal/backend/kernel/proxy_callback.go).

// resolveKernelProxy fills the kernel Config's proxy fields. Precedence:
//
//   - WithTransport: nothing. The transport owns proxying, as on Thrift (an
//     explicit WithKernelProxy is rejected by validateKernelConfig).
//   - WithKernelProxy (KernelExperimental.ProxyURL non-empty): its URL,
//     credentials and bypass list verbatim, and no resolver.
//   - Otherwise the per-destination resolver: the kernel asks Go about each
//     destination and Go answers with http.ProxyFromEnvironment, as on the Thrift
//     path. It is registered even when no proxy variable is set, so the kernel
//     never reads the proxy environment itself (it would also use ALL_PROXY).
//
// The warehouse is decided once here first: a refusal (for example a socks4://
// HTTPS_PROXY that the warehouse selects) fails the connect with
// ErrInvalidKernelConfig. Refusals for other hosts fail their requests in the
// kernel, with Go's reason.
// Kept untagged so the precedence is asserted under CGO_ENABLED=0 (see
// TestResolveKernelProxy).
func resolveKernelProxy(cfg *config.Config, kc *kernel.Config) error {
	return resolveKernelProxyWith(cfg, kc, kernelEnvironmentProxy)
}

// errUnparsableProxyEnv: the proxy variable Go selects for a destination is set
// but cannot be parsed. Its text is never repeated (it may carry credentials).
var errUnparsableProxyEnv = errors.New("the selected proxy environment variable cannot be parsed")

// kernelEnvironmentProxy is the resolver's production decision:
// http.ProxyFromEnvironment, except that a set but unparsable variable for the
// destination's scheme (HTTPS_PROXY/https_proxy for https, HTTP_PROXY/http_proxy
// for http, the upper-case name first, as in Go) is an error. Go drops such a
// value without an error and connects directly; the kernel path fails closed.
// This applies to every destination of that scheme, NO_PROXY entries included,
// because Go keeps no bypass decision for a value it dropped.
func kernelEnvironmentProxy(req *http.Request) (*url.URL, error) {
	p, err := http.ProxyFromEnvironment(req)
	if err != nil || p != nil {
		return p, err
	}
	if kernelUnparsableProxyEnv()[req.URL.Scheme] {
		return nil, errUnparsableProxyEnv
	}
	return nil, nil
}

// kernelProxyEnvAtStart is unparsableProxyEnv for the environment the process
// started with, read at package initialization: before main can change it and,
// normally, before net/http's own once-per-process read.
var kernelProxyEnvAtStart = unparsableProxyEnv()

// kernelUnparsableProxyEnv reports, per destination scheme, whether a proxy
// variable Go selects was set but unparsable either when the process started or
// at the kernel path's first nil decision (read once, right after
// http.ProxyFromEnvironment has taken its snapshot). net/http exposes no way to
// read the snapshot it decides with, and a dropped value looks like an unset one,
// so the flag is sticky: a value that was unparsable in either read is never
// treated as direct, even if it is cleared or corrected later. A value that is
// set and cleared again between these reads is not seen: changing the proxy
// environment while the process runs is out of scope (documented in
// CONNECTION_PARAMETERS.md, Proxy).
var kernelUnparsableProxyEnv = sync.OnceValue(func() map[string]bool {
	flags := unparsableProxyEnv()
	for scheme, dropped := range kernelProxyEnvAtStart {
		flags[scheme] = flags[scheme] || dropped
	}
	return flags
})

// unparsableProxyEnv reads the live environment: per destination scheme, whether
// the proxy variable Go selects (upper-case name first, as in Go) is set but
// dropped by Go's parser. In a CGI process (REQUEST_METHOD set) Go never uses
// HTTP_PROXY, so an unparsable one changes nothing there and is not flagged.
func unparsableProxyEnv() map[string]bool {
	envAny := func(names ...string) string {
		for _, n := range names {
			if v := os.Getenv(n); v != "" {
				return v
			}
		}
		return ""
	}
	return map[string]bool{
		"https": goDropsProxyValue(envAny("HTTPS_PROXY", "https_proxy")),
		"http":  os.Getenv("REQUEST_METHOD") == "" && goDropsProxyValue(envAny("HTTP_PROXY", "http_proxy")),
	}
}

// goDropsProxyValue reports whether Go's proxy-variable parser (net/http's
// vendored httpproxy parseProxy) rejects a non-empty value: url.Parse fails on
// it as written and with "http://" prepended. Go then uses no proxy at all.
func goDropsProxyValue(v string) bool {
	if v == "" {
		return false
	}
	if _, err := url.Parse(v); err == nil {
		return false
	}
	_, err := url.Parse("http://" + v)
	return err != nil
}

// resolveKernelProxyWith is resolveKernelProxy with the environment decision
// injected (kernelEnvironmentProxy reads the environment once per process).
func resolveKernelProxyWith(cfg *config.Config, kc *kernel.Config, proxy func(*http.Request) (*url.URL, error)) error {
	if cfg.Transport != nil {
		return nil
	}
	if ke := cfg.KernelExperimental; ke != nil && ke.ProxyURL != "" {
		kc.ProxyURL = ke.ProxyURL
		kc.ProxyUsername = ke.ProxyUsername
		kc.ProxyPassword = ke.ProxyPassword
		kc.ProxyBypassHosts = ke.ProxyBypassHosts
		return nil
	}
	warehouse := kernelWarehouseDestination(cfg)
	resolver := kernelProxyResolverFor(warehouse, proxy)
	if warehouse != "" {
		if a := resolver(warehouse); a.Route == kernel.ProxyRefused {
			return fmt.Errorf("databricks: the warehouse's proxy is %w: %s", dbsqlerr.ErrInvalidKernelConfig, a.Reason)
		}
	}
	kc.ProxyResolver = resolver
	return nil
}

// kernelProxyResolverFor is the resolver registered for a session whose
// warehouse destination is warehouse (kernelWarehouseDestination, "" for none).
// The kernel hands the resolver host names in lower case, but the Thrift path
// decides the warehouse with the host as written in the DSN, and
// http.ProxyFromEnvironment's localhost exemption matches only the lower-case
// name (Thrift proxies https://LOCALHOST/ when HTTPS_PROXY is set). So the
// warehouse's own destination is decided as written, which is also what the
// connect-time pre-check decides. Other hosts (CloudFetch storage, identity
// providers) are decided as the kernel hands them over.
func kernelProxyResolverFor(warehouse string, proxy func(*http.Request) (*url.URL, error)) kernel.ProxyResolver {
	return func(destination string) kernel.ProxyAnswer {
		if kernelSameDestination(destination, warehouse) {
			destination = warehouse
		}
		return kernelProxyAnswer(destination, proxy)
	}
}

// kernelSameDestination reports whether a and b are the same scheme, host and
// port, ignoring the case of the scheme and host and comparing ports as numbers
// with the scheme's default filled in.
func kernelSameDestination(a, b string) bool {
	ua, err := url.Parse(a)
	if err != nil {
		return false
	}
	ub, err := url.Parse(b)
	if err != nil {
		return false
	}
	port := func(u *url.URL) int {
		if p := u.Port(); p != "" {
			n, err := strconv.Atoi(p)
			if err != nil {
				return -1
			}
			return n
		}
		return map[string]int{"https": 443, "http": 80}[strings.ToLower(u.Scheme)]
	}
	return ua.Hostname() != "" && strings.EqualFold(ua.Scheme, ub.Scheme) &&
		strings.EqualFold(ua.Hostname(), ub.Hostname()) && port(ua) == port(ub) && port(ua) > 0
}

// kernelWarehouseDestination is the warehouse as the kernel connects to it,
// scheme://host:port/, or "" without a host. The scheme is the host's http or
// https (default https), and the port follows the kernel's fold of cfg.Port into
// the host (databricks-sql-kernel src/config.rs fold_host_port): a cfg.Port of 0
// or the scheme's default keeps the host's own port; any other cfg.Port replaces
// a missing or default port in the host, and a non-default port in the host wins.
func kernelWarehouseDestination(cfg *config.Config) string {
	scheme, host := "https", cfg.Host
	if i := strings.Index(host, "://"); i >= 0 {
		if strings.EqualFold(host[:i], "http") {
			scheme = "http"
		}
		host = host[i+3:]
	}
	host = strings.TrimRight(host, "/")
	if host == "" {
		return ""
	}
	u, err := url.Parse(scheme + "://" + host + "/")
	if err != nil || u.Hostname() == "" {
		return ""
	}
	// Ports compare as numbers, as the kernel parses them (":0443" is 443).
	defaultPort := map[string]int{"https": 443, "http": 80}[scheme]
	port := defaultPort
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return "" // the kernel rejects the host itself
		}
		port = n
	}
	if cfg.Port != 0 && cfg.Port != defaultPort && port == defaultPort {
		port = cfg.Port
	}
	u.Host = net.JoinHostPort(u.Hostname(), strconv.Itoa(port))
	return u.String()
}

// kernelProxySchemePorts are Go's default proxy ports (net/http's schemePort).
var kernelProxySchemePorts = map[string]string{"http": "80", "https": "443", "socks5h": "1080"}

// kernelProxyAnswer is the route for one kernel destination: proxy decides it
// exactly as the Thrift path does (http.ProxyFromEnvironment in production), and
// the result is mapped to what the kernel can use:
//
//   - no proxy: direct (this includes NO_PROXY matches, localhost and loopback).
//   - http:// or https:// proxy: that URL with an explicit port.
//   - socks5:// or socks5h://: socks5h://, because net/http sends the host name
//     to a SOCKS5 proxy, which then resolves it.
//   - socks4:// or socks4a://: refused. net/http cannot use them either.
//   - any other scheme, a decision error (in production, an unparsable proxy
//     variable; see kernelEnvironmentProxy) or a panic: refused, so the request
//     fails without connecting. (net/http sends an HTTP CONNECT to an unknown
//     scheme and ignores an unparsable variable; refusing is the documented,
//     safe-direction difference.)
//
// A refusal's reason names the scheme at most, never the proxy URL, which may
// carry credentials.
func kernelProxyAnswer(destination string, proxy func(*http.Request) (*url.URL, error)) (answer kernel.ProxyAnswer) {
	refuse := func(reason string) kernel.ProxyAnswer {
		return kernel.ProxyAnswer{Route: kernel.ProxyRefused, Reason: reason}
	}
	defer func() {
		if r := recover(); r != nil {
			answer = refuse(fmt.Sprintf("the proxy decision panicked (panic value of type %T)", r))
		}
	}()
	dst, err := url.Parse(destination)
	if err != nil || dst.Host == "" {
		return refuse("the destination is not a URL with a host")
	}
	p, err := proxy(&http.Request{Method: http.MethodGet, URL: dst, Host: dst.Host, Header: http.Header{}})
	if err != nil {
		return refuse("the HTTP(S)_PROXY environment variable is not a valid proxy URL")
	}
	if p == nil {
		return kernel.ProxyAnswer{Route: kernel.ProxyDirect}
	}
	scheme := strings.ToLower(p.Scheme)
	switch scheme {
	case "http", "https":
	case "socks5", "socks5h":
		scheme = "socks5h"
	case "socks4", "socks4a":
		return refuse(fmt.Sprintf("a %s:// proxy from the HTTP(S)_PROXY environment variable is not supported "+
			"(the default backend cannot use it either); use socks5:// or socks5h://, or set it with WithKernelProxy", scheme))
	default:
		return refuse(fmt.Sprintf("a %q proxy from the HTTP(S)_PROXY environment variable is not supported on the "+
			"kernel backend; use http, https, socks5 or socks5h", scheme))
	}
	if p.Hostname() == "" {
		return refuse("the proxy from the HTTP(S)_PROXY environment variable has no host")
	}
	port := p.Port()
	if port == "" {
		port = kernelProxySchemePorts[scheme]
	}
	out := url.URL{Scheme: scheme, User: p.User, Host: net.JoinHostPort(p.Hostname(), port)}
	return kernel.ProxyAnswer{Route: kernel.ProxyVia, URL: out.String()}
}
