package arrowscan

import (
	"database/sql/driver"
	"math/big"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

var highPrecisionScanSink driver.Value

func BenchmarkScanHighPrecisionDecimal(b *testing.B) {
	dt := &arrow.Decimal128Type{Precision: 38, Scale: 18}
	builder := array.NewDecimal128Builder(memory.NewGoAllocator(), dt)
	defer builder.Release()
	for _, s := range []string{"99999999999999999999999999999999999999", "-100000000000000000001", "12345678901234567890123456789012345678", "-98765432101234567890123456789012345678"} {
		n, ok := new(big.Int).SetString(s, 10)
		if !ok {
			b.Fatal("invalid fixture")
		}
		builder.Append(decimal128.FromBigInt(n))
	}
	arr := builder.NewArray()
	defer arr.Release()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := ScanCell(arr, i%arr.Len(), nil)
		if err != nil {
			b.Fatal(err)
		}
		highPrecisionScanSink = result
	}
}
