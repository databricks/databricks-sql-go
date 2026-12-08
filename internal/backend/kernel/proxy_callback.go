//go:build cgo && databricks_kernel

package kernel

/*
#include <stdint.h>
#include <stdlib.h>
#include "databricks_kernel.h"

// The Go exports below take the cgo.Handle as an integer. These adapters have
// the exact KernelProxyResolverCallback / KernelProxyResolverReleaseCallback
// signatures and cast user_data back to that integer, so no Go pointer crosses
// into C and Go never builds an unsafe.Pointer from an integer.
int32_t kernelProxyTrampoline(uintptr_t handle, char* url, KernelProxyAnswer* answer);
void kernelProxyRelease(uintptr_t handle);
static int32_t kernelProxyAdapter(void* user_data, const char* url, KernelProxyAnswer* answer) {
    return kernelProxyTrampoline((uintptr_t)user_data, (char*)url, answer);
}
static void kernelProxyReleaseAdapter(void* user_data) {
    kernelProxyRelease((uintptr_t)user_data);
}
static inline KernelStatusCode go_kernel_set_proxy_resolver(KernelSessionConfig* config,
                                                            uintptr_t handle) {
    return kernel_session_config_set_proxy_resolver(config, kernelProxyAdapter,
                                                    kernelProxyReleaseAdapter, (void*)handle);
}
*/
import "C"

import (
	"fmt"
	"runtime/cgo"
	"sync/atomic"
)

// liveProxyResolvers counts resolvers registered with the kernel and not yet
// released, so tests can prove the kernel's release deletes every handle.
var liveProxyResolvers atomic.Int64

// applyProxyResolver registers the session's proxy resolver. From here the
// kernel releases the handle exactly once (session dropped, failed open, or
// config freed unopened); only a rejected call leaves it to us.
func (k *KernelBackend) applyProxyResolver(cfg *C.KernelSessionConfig) error {
	handle := cgo.NewHandle(k.cfg.ProxyResolver)
	liveProxyResolvers.Add(1)
	if err := call(func() C.KernelStatusCode {
		return C.go_kernel_set_proxy_resolver(cfg, C.uintptr_t(handle))
	}); err != nil {
		handle.Delete()
		liveProxyResolvers.Add(-1)
		return fmt.Errorf("kernel: set_proxy_resolver: %w", toConnError(err))
	}
	return nil
}

//export kernelProxyTrampoline
func kernelProxyTrampoline(handle C.uintptr_t, url *C.char, answer *C.KernelProxyAnswer) (status C.int32_t) {
	// A panic must never cross the C ABI. resolveProxy recovers the resolver's
	// own panics as a refusal; a non-zero return is a refusal too.
	defer func() {
		if r := recover(); r != nil {
			status = 1
		}
	}()
	resolver := cgo.Handle(handle).Value().(ProxyResolver)
	a := resolveProxy(resolver, C.GoString(url))
	// Exactly one setter is called. Each copies its input; one that rejects its
	// input makes the kernel refuse the destination, so its status needs no
	// handling here.
	switch a.Route {
	case ProxyDirect:
		C.kernel_proxy_answer_set_direct(answer)
	case ProxyVia:
		proxy := newCStr(a.URL)
		defer proxy.free()
		C.kernel_proxy_answer_set_proxy(answer, proxy.c)
	default:
		reason := newCStr(proxyRefusalReason(a.Reason))
		defer reason.free()
		C.kernel_proxy_answer_set_refusal(answer, reason.c)
	}
	return 0
}

//export kernelProxyRelease
func kernelProxyRelease(handle C.uintptr_t) {
	defer func() { _ = recover() }()
	cgo.Handle(handle).Delete()
	liveProxyResolvers.Add(-1)
}
