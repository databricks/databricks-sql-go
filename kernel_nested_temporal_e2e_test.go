//go:build cgo && databricks_kernel && e2e

package dbsql

import (
	"testing"
	"time"
)

func TestKernelE2ENestedTemporal(t *testing.T) {
	options := []ConnOption{WithUseKernel(true)}
	if isReydenLeg() {
		options = append(options, WithHTTPPath(reydenHTTPPath()))
	}
	assertNestedTemporal(t, func(testState *testing.T, location *time.Location) {
		assertNestedTemporalInLocation(testState, location, options...)
		testState.Run("TIME_and_TIMESTAMP", func(testState *testing.T) {
			skipOnReyden(testState, "TIME beta and zoned TIMESTAMP literals diverge on Reyden")
			assertNestedZonedTemporalInLocation(testState, location, options...)
		})
	})
}
