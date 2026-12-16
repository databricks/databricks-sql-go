//go:build cgo && databricks_kernel

package kernel

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCallContextRemovedAndUnknown(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "first")
	id := registerCallContext(ctx)
	require.NotZero(t, id)
	require.Equal(t, "first", lookupCallContext(id).Value(key{}))
	removeCallContext(id)
	other := registerCallContext(context.WithValue(context.Background(), key{}, "second"))
	defer removeCallContext(other)
	require.NotEqual(t, id, other)
	require.Equal(t, context.Background(), lookupCallContext(id))
	require.Equal(t, context.Background(), lookupCallContext(0))
	require.Nil(t, lookupCallContext(id).Value(key{}))
	require.Equal(t, "second", lookupCallContext(other).Value(key{}))
}
