//go:build cgo && databricks_kernel

package kernel

import (
	"context"
	"sync"
	"sync/atomic"
)

// callContexts holds contexts for live calls and, for queries, until their
// operation closes. The kernel can invoke callbacks after a call has returned.
var callContexts sync.Map
var callContextSequence atomic.Uint64

func registerCallContext(ctx context.Context) uint64 {
	id := callContextSequence.Add(1)
	if id == 0 {
		panic("kernel: call context ID space exhausted")
	}
	callContexts.Store(id, ctx)
	return id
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
