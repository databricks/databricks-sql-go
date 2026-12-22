//go:build cgo && databricks_kernel

package kernel

/*
#include <stdint.h>
#include <stdlib.h>
#include "databricks_kernel.h"

// Adapters with the exact KernelTokenStore*Callback signatures that forward to the
// Go exports below. The exports take the non-const pointer types cgo generates, so
// the const qualifiers are cast away here (same pattern as auth_callback.go).
int32_t kernelTokenStoreLoadTrampoline(void* user_data, char* host, char* client_id, char** scopes, size_t scopes_len, KernelTokenStoreResult* result);
int32_t kernelTokenStoreSaveTrampoline(void* user_data, char* host, char* client_id, char** scopes, size_t scopes_len, char* token_json, KernelTokenStoreResult* result);
void kernelTokenStoreReleaseTrampoline(void* user_data);
static int32_t kernelTokenStoreLoadAdapter(void* user_data, const char* host, const char* client_id, const char* const* scopes, size_t scopes_len, KernelTokenStoreResult* result) {
	return kernelTokenStoreLoadTrampoline(user_data, (char*)host, (char*)client_id, (char**)scopes, scopes_len, result);
}
static int32_t kernelTokenStoreSaveAdapter(void* user_data, const char* host, const char* client_id, const char* const* scopes, size_t scopes_len, const char* token_json, KernelTokenStoreResult* result) {
	return kernelTokenStoreSaveTrampoline(user_data, (char*)host, (char*)client_id, (char**)scopes, scopes_len, (char*)token_json, result);
}
static KernelTokenStoreLoadCallback kernel_token_store_load_cb(void) { return kernelTokenStoreLoadAdapter; }
static KernelTokenStoreSaveCallback kernel_token_store_save_cb(void) { return kernelTokenStoreSaveAdapter; }
static KernelAuthReleaseCallback kernel_token_store_release_cb(void) { return kernelTokenStoreReleaseTrampoline; }
*/
import "C"

import (
	"context"
	"runtime/cgo"
	"sync/atomic"
	"unsafe"

	"github.com/databricks/databricks-sql-go/v2/auth/tokenstore"
)

// tokenStoreHandles counts cgo.Handles for token stores that the kernel has not
// released yet. Tests read it to prove each handle is freed exactly once.
var tokenStoreHandles atomic.Int64

// setU2MTokenStore registers store as the U2M token store. The cgo.Handle lives in
// C memory and is released exactly once by kernelTokenStoreReleaseTrampoline. If
// the setter fails, the kernel does not call release, so this function cleans up.
func setU2MTokenStore(cfg *C.KernelSessionConfig, store tokenstore.TokenStore) error {
	h := cgo.NewHandle(store)
	slot := (*C.uintptr_t)(C.malloc(C.size_t(unsafe.Sizeof(C.uintptr_t(0)))))
	*slot = C.uintptr_t(h)
	err := call(func() C.KernelStatusCode {
		return C.kernel_session_config_set_u2m_token_store(
			cfg, unsafe.Pointer(slot),
			C.kernel_token_store_load_cb(), C.kernel_token_store_save_cb(), C.kernel_token_store_release_cb())
	})
	if err != nil {
		h.Delete()
		C.free(unsafe.Pointer(slot))
		return err
	}
	tokenStoreHandles.Add(1)
	return nil
}

// tokenStoreFromUserData recovers the TokenStore a session registered.
func tokenStoreFromUserData(userData unsafe.Pointer) tokenstore.TokenStore {
	return cgo.Handle(*(*C.uintptr_t)(userData)).Value().(tokenstore.TokenStore)
}

// tokenKeyFromC copies the key the kernel passed. Its strings are only valid for
// the duration of the callback, so they are copied here. The scopes pointer is
// NULL when there are none.
func tokenKeyFromC(host, clientID *C.char, scopes **C.char, scopesLen C.size_t) tokenstore.TokenKey {
	key := tokenstore.TokenKey{Host: C.GoString(host), ClientID: C.GoString(clientID)}
	for _, s := range unsafe.Slice(scopes, int(scopesLen)) {
		key.Scopes = append(key.Scopes, C.GoString(s))
	}
	return key
}

// The callbacks run on kernel threads that the kernel may stop waiting for. A
// panic in the store is converted to an error by safeLoad/safeSave, and each
// export also recovers, so a panic elsewhere (for example in an error's Error
// method) never crosses the C ABI.

// recoverTokenStoreCallback fails the store call instead of letting a panic
// unwind into the kernel. Deferred by each export.
func recoverTokenStoreCallback(call string, result *C.KernelTokenStoreResult, status *C.int32_t) {
	if r := recover(); r != nil {
		setTokenStoreError(result, "databricks: the token store "+call+" callback panicked")
		*status = 1
	}
}

//export kernelTokenStoreLoadTrampoline
func kernelTokenStoreLoadTrampoline(userData unsafe.Pointer, host, clientID *C.char, scopes **C.char, scopesLen C.size_t, result *C.KernelTokenStoreResult) (status C.int32_t) {
	defer recoverTokenStoreCallback("load", result, &status)
	key := tokenKeyFromC(host, clientID, scopes, scopesLen)
	tok, err := safeLoad(context.Background(), tokenStoreFromUserData(userData), key)
	if err != nil {
		setTokenStoreError(result, err.Error())
		return 1
	}
	if tok == nil {
		return 0
	}
	js, err := tokenToStoreJSON(tok, key.Scopes)
	if err != nil {
		setTokenStoreError(result, err.Error())
		return 1
	}
	setTokenStoreJSON(result, js)
	return 0
}

//export kernelTokenStoreSaveTrampoline
func kernelTokenStoreSaveTrampoline(userData unsafe.Pointer, host, clientID *C.char, scopes **C.char, scopesLen C.size_t, tokenJSON *C.char, result *C.KernelTokenStoreResult) (status C.int32_t) {
	defer recoverTokenStoreCallback("save", result, &status)
	key := tokenKeyFromC(host, clientID, scopes, scopesLen)
	tok, err := tokenFromStoreJSON(C.GoString(tokenJSON))
	if err != nil {
		setTokenStoreError(result, err.Error())
		return 1
	}
	if err := safeSave(context.Background(), tokenStoreFromUserData(userData), key, tok); err != nil {
		setTokenStoreError(result, err.Error())
		return 1
	}
	return 0
}

// kernelTokenStoreReleaseTrampoline deletes the handle and frees its slot, the
// same as the external-auth release, and keeps the live count in step.
//
//export kernelTokenStoreReleaseTrampoline
func kernelTokenStoreReleaseTrampoline(userData unsafe.Pointer) {
	cgo.Handle(*(*C.uintptr_t)(userData)).Delete()
	C.free(userData)
	tokenStoreHandles.Add(-1)
}

func setTokenStoreJSON(result *C.KernelTokenStoreResult, token string) {
	t := newCStr(token)
	defer t.free()
	C.kernel_token_store_set_token(result, t.c)
}

func setTokenStoreError(result *C.KernelTokenStoreResult, msg string) {
	m := newCStr(msg)
	defer m.free()
	C.kernel_token_store_set_error(result, m.c)
}
