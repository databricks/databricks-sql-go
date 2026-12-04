//go:build cgo && databricks_kernel

package kernel

/*
#include <stdint.h>
#include <stdlib.h>
#include "databricks_kernel.h"

// Adapters with the exact KernelAuthHeadersCallback / KernelAuthReleaseCallback
// signatures that forward to the Go exports below, so no function-pointer cast
// is needed (same pattern as the log callback).
int32_t kernelAuthHeadersTrampoline(void* user_data, uint64_t call_context, KernelAuthHeaders* headers);
void kernelAuthReleaseTrampoline(void* user_data);
static int32_t kernelAuthHeadersAdapter(void* user_data, uint64_t call_context, KernelAuthHeaders* headers) {
    return kernelAuthHeadersTrampoline(user_data, call_context, headers);
}
static void kernelAuthReleaseAdapter(void* user_data) { kernelAuthReleaseTrampoline(user_data); }
static KernelAuthHeadersCallback kernel_auth_headers_cb(void) { return kernelAuthHeadersAdapter; }
static KernelAuthReleaseCallback kernel_auth_release_cb(void) { return kernelAuthReleaseAdapter; }
*/
import "C"

import (
	"context"
	"fmt"
	"net/http"
	"runtime/cgo"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/databricks/databricks-sql-go/v2/auth"
)

// externalAuth is what the kernel's per-request auth callback reaches through
// its user_data: the driver authenticator and the URL of the throwaway request.
type externalAuth struct {
	authr   auth.Authenticator
	url     string
	timeout time.Duration
	lastErr atomic.Pointer[authError]
}

type authError struct{ err error }

func (e *externalAuth) requestContext(id uint64) (context.Context, context.CancelFunc) {
	ctx := lookupCallContext(id)
	if e.timeout > 0 {
		return context.WithTimeout(ctx, e.timeout)
	}
	return ctx, func() {}
}

// Authenticate records only failures from the authenticator, not header validation
// failures. Callbacks for a statement and a detached cancel can run concurrently.
func (e *externalAuth) Authenticate(req *http.Request) error {
	err := e.authr.Authenticate(req)
	if err != nil {
		e.lastErr.Store(&authError{err: err})
	}
	return err
}

func (e *externalAuth) wrapProviderFailure(err error) error {
	if e == nil {
		return err
	}
	if last := e.lastErr.Load(); last != nil {
		return wrapProviderFailure(err, last.err)
	}
	return err
}

// setAuthExternal registers ext as the session's credentials callback. The
// cgo.Handle lives in C memory (never in a C pointer slot itself); the kernel's
// release callback deletes it and frees that memory exactly once, after the
// session is closed or the config is freed. If the setter fails, the kernel
// does not call release, so this function cleans up instead.
func setAuthExternal(cfg *C.KernelSessionConfig, ext *externalAuth) error {
	h := cgo.NewHandle(ext)
	slot := (*C.uintptr_t)(C.malloc(C.size_t(unsafe.Sizeof(C.uintptr_t(0)))))
	*slot = C.uintptr_t(h)
	err := call(func() C.KernelStatusCode {
		return C.kernel_session_config_set_auth_external(
			cfg, C.kernel_auth_headers_cb(), C.kernel_auth_release_cb(), unsafe.Pointer(slot))
	})
	if err != nil {
		h.Delete()
		C.free(unsafe.Pointer(slot))
	}
	return err
}

//export kernelAuthHeadersTrampoline
func kernelAuthHeadersTrampoline(userData unsafe.Pointer, callContext C.uint64_t, headers *C.KernelAuthHeaders) (status C.int32_t) {
	// A panic must never cross the C ABI: fail this request instead.
	defer func() {
		if r := recover(); r != nil {
			setAuthHeadersError(headers, "databricks: the authenticator panicked")
			status = 1
		}
	}()
	ext := cgo.Handle(*(*C.uintptr_t)(userData)).Value().(*externalAuth)
	ctx, cancel := ext.requestContext(uint64(callContext))
	defer cancel()
	pairs, err := externalHeaders(ctx, ext, ext.url)
	if err != nil {
		setAuthHeadersError(headers, err.Error())
		return 1
	}
	for _, p := range pairs {
		name, value := newCStr(p[0]), newCStr(p[1])
		st := C.kernel_auth_headers_add(headers, name.c, value.c)
		name.free()
		value.free()
		if st != C.KernelStatusCode_Success {
			setAuthHeadersError(headers, fmt.Sprintf("databricks: the kernel rejected header %q", p[0]))
			return 1
		}
	}
	return 0
}

//export kernelAuthReleaseTrampoline
func kernelAuthReleaseTrampoline(userData unsafe.Pointer) {
	defer func() { _ = recover() }()
	cgo.Handle(*(*C.uintptr_t)(userData)).Delete()
	C.free(userData)
}

func setAuthHeadersError(headers *C.KernelAuthHeaders, msg string) {
	m := newCStr(msg)
	defer m.free()
	C.kernel_auth_headers_set_error(headers, m.c)
}
