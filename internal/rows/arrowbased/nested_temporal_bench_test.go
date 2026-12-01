package arrowbased

import (
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/databricks/databricks-sql-go/v2/internal/arrowscan"
)

func BenchmarkNestedTemporalRendering(b *testing.B) {
	for _, leaf := range []struct {
		name     string
		dataType arrow.DataType
		input    string
		key      string
	}{
		{"ntz", &arrow.TimestampType{Unit: arrow.Microsecond}, `[1718442900123456,0,-1]`, "1718442900123456"},
		{"date", arrow.FixedWidthTypes.Date32, `["2026-11-26","1970-01-01","1969-12-31"]`, `"2026-11-26"`},
		{"timestamp", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, `[1718442900123456,0,-1]`, "1718442900123456"},
		{"integer", arrow.PrimitiveTypes.Int64, `[1718442900123456,0,-1]`, "1718442900123456"},
	} {
		for _, shape := range []struct {
			name     string
			dataType arrow.DataType
			input    string
		}{
			{"array", arrow.ListOf(leaf.dataType), "[" + leaf.input + "]"},
			{"map_key", arrow.MapOf(leaf.dataType, arrow.PrimitiveTypes.Int64), `[[{"key":` + leaf.key + `,"value":1}]]`},
		} {
			b.Run(leaf.name+"/"+shape.name, func(b *testing.B) {
				values, _, err := array.FromJSON(memory.DefaultAllocator, shape.dataType, strings.NewReader(shape.input))
				if err != nil {
					b.Fatal(err)
				}
				defer values.Release()
				b.Run("Thrift", func(b *testing.B) {
					holder, err := (&arrowValueContainerMaker{}).makeColumnValueContainer(shape.dataType, time.UTC, func(value arrow.Timestamp) time.Time {
						return value.ToTime(arrow.Microsecond)
					}, nil)
					if err != nil {
						b.Fatal(err)
					}
					defer holder.Release()
					if err := holder.SetValueArray(values.Data()); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						if _, err := holder.Value(0); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run("Kernel", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := arrowscan.ScanCell(values, 0, time.UTC); err != nil {
							b.Fatal(err)
						}
					}
				})
			})
		}
	}
}

func BenchmarkReview604(benchmark *testing.B) {
	location, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		benchmark.Fatal(err)
	}
	ntz := &arrow.TimestampType{Unit: arrow.Microsecond}
	date := arrow.FixedWidthTypes.Date32
	structure := arrow.StructOf(arrow.Field{Name: "date", Type: date}, arrow.Field{Name: "ntz", Type: ntz})
	for _, testCase := range []struct {
		name     string
		dataType arrow.DataType
		input    string
	}{
		{"struct_nontemporal_control", arrow.StructOf(arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int64}, arrow.Field{Name: "s", Type: arrow.BinaryTypes.String}, arrow.Field{Name: "b", Type: arrow.FixedWidthTypes.Boolean}), `[{"i":42,"s":"hello","b":true}]`},
		{"array_ts_control", arrow.ListOf(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}), `[[1718442900123456,0,-1]]`},
		{"map_date_ntz", arrow.MapOf(date, ntz), `[[{"key":"2026-11-26","value":1718442900123456},{"key":"1969-12-31","value":-1}]]`},
		{"array_struct_date_ntz", arrow.ListOf(structure), `[[{"date":"2026-11-26","ntz":1718442900123456},{"date":"1969-12-31","ntz":-1}]]`},
	} {
		benchmark.Run(testCase.name, func(benchmark *testing.B) {
			values, _, err := array.FromJSON(memory.DefaultAllocator, testCase.dataType, strings.NewReader(testCase.input))
			if err != nil {
				benchmark.Fatal(err)
			}
			defer values.Release()
			benchmark.Run("Kernel", func(benchmark *testing.B) {
				keys := arrowscan.NewStructKeyCache()
				benchmark.ReportAllocs()
				for benchmark.Loop() {
					if _, err := arrowscan.ScanCellCached(values, 0, location, keys); err != nil {
						benchmark.Fatal(err)
					}
				}
			})
			benchmark.Run("Thrift", func(benchmark *testing.B) {
				holder, err := (&arrowValueContainerMaker{}).makeColumnValueContainer(testCase.dataType, location, func(value arrow.Timestamp) time.Time {
					return value.ToTime(arrow.Microsecond)
				}, nil)
				if err != nil {
					benchmark.Fatal(err)
				}
				defer holder.Release()
				if err := holder.SetValueArray(values.Data()); err != nil {
					benchmark.Fatal(err)
				}
				benchmark.ReportAllocs()
				for benchmark.Loop() {
					if _, err := holder.Value(0); err != nil {
						benchmark.Fatal(err)
					}
				}
			})
		})
	}
}
