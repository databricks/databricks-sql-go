package kernel

import (
	"strings"
	"testing"
)

// Untagged: the panic guard and the reason clean-up run in the default build.
func TestProxyResolverPanicGuard(t *testing.T) {
	a := resolveProxy(func(string) ProxyAnswer { panic("boom with http://user:fake-pass@proxy.internal") }, "https://x.test/")
	if a.Route != ProxyRefused || !strings.Contains(a.Reason, "panicked (panic value of type string)") {
		t.Fatalf("answer = %+v, want a refusal naming the panic", a)
	}
	if strings.Contains(a.Reason, "fake-pass") || strings.Contains(a.Reason, "boom") {
		t.Errorf("reason leaks the panic value: %q", a.Reason)
	}
	direct := resolveProxy(func(d string) ProxyAnswer {
		if d != "https://x.test/" {
			t.Errorf("destination = %q", d)
		}
		return ProxyAnswer{Route: ProxyDirect}
	}, "https://x.test/")
	if direct.Route != ProxyDirect {
		t.Errorf("answer = %+v, want direct", direct)
	}
}

func TestProxyResolverRefusalReason(t *testing.T) {
	for in, want := range map[string]string{
		"":                 "refused by the proxy resolver",
		"plain":            "plain",
		"a\r\nb\x00c\x7fd": "a  b c d",
	} {
		if got := proxyRefusalReason(in); got != want {
			t.Errorf("proxyRefusalReason(%q) = %q, want %q", in, got, want)
		}
	}
}
