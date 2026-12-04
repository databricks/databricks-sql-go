//go:build cgo && databricks_kernel

package kernel

import (
	"context"
	"sync"
	"sync/atomic"
)

// callContexts holds contexts only while their initiating C calls are in flight.
// The kernel can invoke an already-queued callback after a call has returned.
var callContexts sync.Map
var callContextSequence atomic.Uint64

func registerCallContext(ctx context.Context) uint64 {
	for {
		prev := callContextSequence.Load()
		if prev == ^uint64(0) {
			panic("kernel: call context ID space exhausted")
		}
		if callContextSequence.CompareAndSwap(prev, prev+1) {
			id := prev + 1
			callContexts.Store(id, ctx)
			return id
		}
	}
}

func removeCallContext(id uint64) { callContexts.Delete(id) }

func lookupCallContext(id uint64) context.Context {
	if id != 0 {
		if ctx, ok := callContexts.Load(id); ok {
			return ctx.(context.Context)
		}
	}
	return context.Background()
}
