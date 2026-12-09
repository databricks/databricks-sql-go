//go:build cgo && databricks_kernel

package kernel

/*
#include <stdint.h>
#include <stdlib.h>
#include "databricks_kernel.h"

// The Go exports below take the cgo.Handle as an integer. These adapters have
// the exact KernelHttpCallback / KernelHttpReleaseCallback signatures and cast
// user_data back to that integer, so no Go pointer crosses into C and Go never
// builds an unsafe.Pointer from an integer.
int32_t kernelHTTPTrampoline(uintptr_t handle, KernelHttpRequest* request, KernelHttpResponse* response);
void kernelHTTPRelease(uintptr_t handle);
static int32_t kernelHTTPAdapter(void* user_data, const KernelHttpRequest* request,
                                 KernelHttpResponse* response) {
    return kernelHTTPTrampoline((uintptr_t)user_data, (KernelHttpRequest*)request, response);
}
static void kernelHTTPReleaseAdapter(void* user_data) {
    kernelHTTPRelease((uintptr_t)user_data);
}
static inline KernelStatusCode go_kernel_set_http_callback(KernelSessionConfig* config,
                                                           uintptr_t handle) {
    return kernel_session_config_set_http_callback(config, kernelHTTPAdapter,
                                                   kernelHTTPReleaseAdapter, (void*)handle);
}
*/
import "C"

import (
	"fmt"
	"math"
	"runtime/cgo"
	"sync/atomic"
	"time"
	"unsafe"
)

// The error kinds must match the C enum; a drift is a compile error (see the
// status-code assertions in cgo.go for the technique).
const (
	_ = uint(int(hostErrorOther)-int(C.KernelHttpErrorKind_Other)) | uint(int(C.KernelHttpErrorKind_Other)-int(hostErrorOther))
	_ = uint(int(hostErrorConnect)-int(C.KernelHttpErrorKind_Connect)) | uint(int(C.KernelHttpErrorKind_Connect)-int(hostErrorConnect))
	_ = uint(int(hostErrorTimeout)-int(C.KernelHttpErrorKind_Timeout)) | uint(int(C.KernelHttpErrorKind_Timeout)-int(hostErrorTimeout))
	_ = uint(int(hostErrorTLS)-int(C.KernelHttpErrorKind_Tls)) | uint(int(C.KernelHttpErrorKind_Tls)-int(hostErrorTLS))
	_ = uint(int(hostErrorPermanent)-int(C.KernelHttpErrorKind_Permanent)) | uint(int(C.KernelHttpErrorKind_Permanent)-int(hostErrorPermanent))
)

// liveHTTPBridges counts bridges registered with the kernel and not yet
// released, so tests can prove the kernel's release deletes every handle.
var liveHTTPBridges atomic.Int64

// applyHTTPTransport registers the caller's WithTransport as the session's host
// HTTP callback. From here the kernel releases the handle exactly once (session
// dropped, or config freed unopened); only a rejected call leaves it to us.
func (k *KernelBackend) applyHTTPTransport(cfg *C.KernelSessionConfig) error {
	if k.cfg.HTTPTransport == nil {
		return nil
	}
	handle := cgo.NewHandle(newHTTPBridge(k.cfg.HTTPTransport))
	liveHTTPBridges.Add(1)
	if err := call(func() C.KernelStatusCode {
		return C.go_kernel_set_http_callback(cfg, C.uintptr_t(handle))
	}); err != nil {
		handle.Delete()
		liveHTTPBridges.Add(-1)
		return fmt.Errorf("kernel: set_http_callback: %w", toConnError(err))
	}
	return nil
}

//export kernelHTTPTrampoline
func kernelHTTPTrampoline(handle C.uintptr_t, request *C.KernelHttpRequest, response *C.KernelHttpResponse) (status C.int32_t) {
	// A panic must never cross the C ABI. httpBridge.do recovers transport panics
	// itself; this also covers the copy-in and copy-out below.
	defer func() {
		if r := recover(); r != nil {
			// Only the panic value's type is reported: the value is arbitrary text.
			setHostError(response, &hostError{Kind: hostErrorOther, Message: fmt.Sprintf("HTTP callback panicked (panic value of type %T)", r)})
			status = 1
		}
	}()
	bridge := cgo.Handle(handle).Value().(*httpBridge)
	resp, herr := bridge.do(copyHostRequest(request))
	if herr != nil {
		setHostError(response, herr)
		return 1
	}
	// The setters copy their input. An invalid status or header (a NUL arrives
	// here as DEL, see cHeaderString) is kept by the kernel, which then fails the
	// request without a retry, so their status codes need no handling here.
	C.kernel_http_response_set_status(response, C.int32_t(resp.Status))
	for _, h := range resp.Header {
		name, value := newCStr(h[0]), newCStr(h[1])
		C.kernel_http_response_add_header(response, name.c, value.c)
		name.free()
		value.free()
	}
	if len(resp.Body) > 0 {
		// A byte slice holds no Go pointers, so it may be lent to C for the call.
		C.kernel_http_response_write_body(response, (*C.uint8_t)(unsafe.Pointer(&resp.Body[0])), C.size_t(len(resp.Body)))
	}
	return 0
}

//export kernelHTTPRelease
func kernelHTTPRelease(handle C.uintptr_t) {
	defer func() { _ = recover() }()
	cgo.Handle(handle).Delete()
	liveHTTPBridges.Add(-1)
}

// copyHostRequest copies the kernel's request into Go memory; its pointers are
// valid only during the callback.
func copyHostRequest(request *C.KernelHttpRequest) hostRequest {
	req := hostRequest{
		Method: C.GoString(C.kernel_http_request_method(request)),
		URL:    C.GoString(C.kernel_http_request_url(request)),
	}
	count := int(C.kernel_http_request_header_count(request))
	req.Header = make([][2]string, 0, count)
	for i := 0; i < count; i++ {
		req.Header = append(req.Header, [2]string{
			C.GoString(C.kernel_http_request_header_name(request, C.size_t(i))),
			C.GoString(C.kernel_http_request_header_value(request, C.size_t(i))),
		})
	}
	var n C.size_t
	if p := C.kernel_http_request_body(request, &n); p != nil && n > 0 {
		req.Body = append([]byte(nil), unsafe.Slice((*byte)(unsafe.Pointer(p)), int(n))...)
	}
	ms := uint64(C.kernel_http_request_timeout_ms(request))
	if ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
		ms = uint64(math.MaxInt64 / int64(time.Millisecond))
	}
	req.Timeout = time.Duration(ms) * time.Millisecond //nolint:gosec // clamped above
	return req
}

// setHostError reports a failed attempt. The message is sanitized once more
// here, the last point before it crosses the C ABI.
func setHostError(response *C.KernelHttpResponse, herr *hostError) {
	message := newCStr(sanitizeDiagnostic(herr.Message))
	defer message.free()
	C.kernel_http_response_set_error(response, C.int32_t(herr.Kind), message.c)
}
