package kernel

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// the resolver types and the panic guard are plain Go, so the connector's
// decision function (package dbsql) can return them and be tested under
// CGO_ENABLED=0. The cgo trampoline that hands answers to the kernel is in
// proxy_callback.go.

import (
	"fmt"
	"strings"
)

// ProxyRoute is the route a ProxyResolver picks for one destination.
type ProxyRoute int

const (
	// ProxyDirect connects to the destination itself.
	ProxyDirect ProxyRoute = iota
	// ProxyVia connects only to ProxyAnswer.URL.
	ProxyVia
	// ProxyRefused fails the request without connecting anywhere.
	ProxyRefused
)

// ProxyAnswer is a ProxyResolver's decision for one destination.
type ProxyAnswer struct {
	Route ProxyRoute
	// URL is the proxy for ProxyVia. It may carry credentials as userinfo, so
	// it is never logged or put in an error.
	URL string
	// Reason explains ProxyRefused. The kernel puts it in the request's error,
	// so it must not contain a proxy URL or credentials.
	Reason string
}

// ProxyResolver decides the route for a kernel destination, given as
// scheme://host[:port]/ (host lower-cased, port only when not the default).
// The kernel calls it on its async workers the first time the session connects
// to a destination and keeps that answer for the session: it must be fast,
// must not block and must not call into the kernel.
type ProxyResolver func(destination string) ProxyAnswer

// resolveProxy runs r and turns a panic into a refusal, so a panic never
// reaches the C ABI and never becomes a direct connection.
func resolveProxy(r ProxyResolver, destination string) (answer ProxyAnswer) {
	defer func() {
		if p := recover(); p != nil {
			// Only the type is reported: the panic value is arbitrary text.
			answer = ProxyAnswer{Route: ProxyRefused,
				Reason: fmt.Sprintf("the proxy resolver panicked (panic value of type %T)", p)}
		}
	}()
	return r(destination)
}

// proxyRefusalReason is reason with control characters replaced by spaces: the
// kernel rejects CR and LF, and a C string ends at NUL.
func proxyRefusalReason(reason string) string {
	if reason == "" {
		return "refused by the proxy resolver"
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, reason)
}
