package arrowbased

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/databricks/databricks-sql-go/v2/internal/arrowscan"
)

func TestArrowbasedKernelNestedTemporalText(t *testing.T) {
	zoned := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	zoneless := &arrow.TimestampType{Unit: arrow.Microsecond}
	ntzText := `"2024-06-15 09:15:00.123456"`
	tsText := `"2024-06-15 09:15:00.123456 +0000 UTC"`
	wallClock := time.Date(2024, 6, 15, 9, 15, 0, 123456000, time.UTC)
	ntzInput := fmt.Sprint(wallClock.UnixMicro())
	for _, leaf := range []struct {
		name        string
		field       arrow.Field
		input, want string
	}{
		{"ntz", arrow.Field{Type: zoneless}, ntzInput, ntzText},
		{"ntz_whole_second", arrow.Field{Type: zoneless}, "0", `"1970-01-01 00:00:00"`},
		{"ntz_trim_fraction", arrow.Field{Type: zoneless}, "123400", `"1970-01-01 00:00:00.1234"`},
		{"ntz_spark_metadata", arrow.Field{Type: zoned, Metadata: arrow.NewMetadata([]string{"Spark:DataType:SqlName"}, []string{"TIMESTAMP_NTZ"})}, ntzInput, ntzText},
		{"ntz_kernel_metadata", arrow.Field{Type: zoned, Metadata: arrow.NewMetadata([]string{"databricks.type_name"}, []string{"TIMESTAMP_NTZ"})}, ntzInput, ntzText},
		{"timestamp", arrow.Field{Type: zoned}, ntzInput, tsText},
		{"timestamp_metadata", arrow.Field{Type: zoneless, Metadata: arrow.NewMetadata([]string{"Spark:DataType:SqlName"}, []string{"TIMESTAMP"})}, ntzInput, tsText},
		{"date32", arrow.Field{Type: arrow.FixedWidthTypes.Date32}, `"2026-11-26"`, `"2026-11-26"`},
		{"date32_pre_epoch", arrow.Field{Type: arrow.FixedWidthTypes.Date32}, `"1969-12-31"`, `"1969-12-31"`},
		{"date32_bc", arrow.Field{Type: arrow.FixedWidthTypes.Date32}, fmt.Sprint(arrow.Date32FromTime(time.Date(-2015, 1, 1, 0, 0, 0, 0, time.UTC))), `"-2015-01-01"`},
		{"date32_five_digit", arrow.Field{Type: arrow.FixedWidthTypes.Date32}, fmt.Sprint(arrow.Date32FromTime(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))), `"10000-01-01"`},
		{"date64", arrow.Field{Type: arrow.FixedWidthTypes.Date64}, `"2026-11-26"`, `"2026-11-26"`},
		{"date64_pre_epoch", arrow.Field{Type: arrow.FixedWidthTypes.Date64}, `"1969-12-31"`, `"1969-12-31"`},
		{"time", arrow.Field{Type: arrow.FixedWidthTypes.Time64ns}, `"09:15:00.123456789"`, `"09:15:00.123456789"`},
	} {
		t.Run(leaf.name, func(t *testing.T) {
			field := leaf.field
			field.Name = "value"
			structType := arrow.StructOf(field)
			keyStructType := arrow.StructOf(field, arrow.Field{Name: "date", Type: arrow.FixedWidthTypes.Date32})
			structKeyInput := `{"value":` + leaf.input + `,"date":"1969-12-31"}`
			structKeyWant := `{"value":` + leaf.want + `,"date":"1969-12-31"}`
			for _, shape := range []struct {
				name        string
				dataType    arrow.DataType
				input, want string
			}{
				{"array", arrow.ListOfField(field), "[" + leaf.input + "]", "[" + leaf.want + "]"},
				{"struct", structType, `{"value":` + leaf.input + `}`, `{"value":` + leaf.want + `}`},
				{"map_value", arrow.MapOfFields(arrow.Field{Type: arrow.PrimitiveTypes.Int64}, field), `[{"key":1,"value":` + leaf.input + `}]`, `{"1":` + leaf.want + `}`},
				{"map_key", arrow.MapOfFields(field, arrow.Field{Type: arrow.PrimitiveTypes.Int64}), `[{"key":` + leaf.input + `,"value":1}]`, `{` + leaf.want + `:1}`},
				{"array_struct", arrow.ListOf(structType), `[{"value":` + leaf.input + `}]`, `[{"value":` + leaf.want + `}]`},
				{"map_struct_key", arrow.MapOf(keyStructType, arrow.PrimitiveTypes.Int64), `[{"key":` + structKeyInput + `,"value":1}]`, fmt.Sprintf(`{%q:1}`, structKeyWant)},
				{"map_array_key", arrow.MapOf(arrow.ListOfField(field), arrow.PrimitiveTypes.Int64), `[{"key":[` + leaf.input + `],"value":1}]`, fmt.Sprintf(`{%q:1}`, "["+leaf.want+"]")},
				{"null_leaf", structType, `{"value":null}`, `{"value":null}`},
			} {
				t.Run(shape.name, func(t *testing.T) {
					values, _, err := array.FromJSON(memory.DefaultAllocator, shape.dataType, strings.NewReader("["+shape.input+"]"))
					require.NoError(t, err)
					defer values.Release()
					for _, zone := range []string{"UTC", "America/Los_Angeles", "Asia/Tokyo"} {
						t.Run(zone, func(t *testing.T) {
							location, err := time.LoadLocation(zone)
							require.NoError(t, err)
							kernel, err := arrowscan.ScanCell(values, 0, location)
							require.NoError(t, err)
							results := map[string]any{"kernel": kernel}
							if leaf.field.Type.ID() != arrow.DATE64 {
								results["Thrift"] = renderViaArrowbased(t, values, 0, location)
							}
							want := strings.ReplaceAll(shape.want, strings.Trim(tsText, `"`), wallClock.In(location).String())
							for name, got := range results {
								t.Run(name, func(t *testing.T) { require.Equal(t, want, got) })
							}
						})
					}
				})
			}
		})
	}
}

func TestArrowbasedKernelTopLevelDateUnchanged(t *testing.T) {
	for _, dataType := range []arrow.DataType{arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64} {
		for _, date := range []string{"2026-11-26", "1969-12-31"} {
			for _, zone := range []string{"UTC", "America/Los_Angeles", "Asia/Tokyo"} {
				t.Run(dataType.Name()+"/"+date+"/"+zone, func(t *testing.T) {
					location, err := time.LoadLocation(zone)
					require.NoError(t, err)
					values, _, err := array.FromJSON(memory.DefaultAllocator, dataType, strings.NewReader(fmt.Sprintf(`[%q]`, date)))
					require.NoError(t, err)
					defer values.Release()
					want, err := time.Parse("2006-01-02", date)
					require.NoError(t, err)
					kernel, err := arrowscan.ScanCell(values, 0, location)
					require.NoError(t, err)
					require.Equal(t, want.In(location), kernel)
					if dataType.ID() != arrow.DATE64 {
						require.Equal(t, want.In(location), renderViaArrowbased(t, values, 0, location))
					}
				})
			}
		}
	}
}

// The kernel backend (internal/arrowscan) and the Thrift backend (this package)
// each render Arrow cells to driver.Values — nested types to a JSON string — and
// the "identical results across backends" contract requires byte-for-byte
// agreement. That contract used to be guarded only by TestKernelThriftParity,
// which is build-tagged AND needs a live warehouse, so it never runs in CI. This
// test feeds the same arrow.Array through both renderers with no cgo and no
// warehouse, so a divergence (e.g. struct-key JSON escaping) fails a default
// CGO_ENABLED=0 run.
//
// It lives in package arrowbased because the container factory
// (makeColumnValueContainer) is package-private; arrowscan is a pure leaf import
// (no cycle).
func renderViaArrowbased(t *testing.T, arr arrow.Array, row int, loc *time.Location) any {
	t.Helper()
	maker := &arrowValueContainerMaker{}
	holder, err := maker.makeColumnValueContainer(arr.DataType(), loc, func(ts arrow.Timestamp) time.Time {
		return ts.ToTime(arrow.Microsecond)
	}, nil)
	if err != nil {
		t.Fatalf("makeColumnValueContainer(%s): %v", arr.DataType(), err)
	}
	defer holder.Release()
	if err := holder.SetValueArray(arr.Data()); err != nil {
		t.Fatalf("SetValueArray(%s): %v", arr.DataType(), err)
	}
	if holder.IsNull(row) {
		return nil
	}
	v, err := holder.Value(row)
	if err != nil {
		t.Fatalf("Value(%s): %v", arr.DataType(), err)
	}
	return v
}

func TestArrowbasedKernelRenderParity(t *testing.T) {
	pool := memory.NewGoAllocator()

	// structWithKey builds a single-row STRUCT<name:INT> whose field is `name`.
	structWithKey := func(name string) arrow.Array {
		dt := arrow.StructOf(arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64})
		b := array.NewStructBuilder(pool, dt)
		b.Append(true)
		b.FieldBuilder(0).(*array.Int64Builder).Append(1)
		return b.NewArray()
	}

	cases := []struct {
		name  string
		build func() arrow.Array
	}{
		{"list_int", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int64)
			vb := b.ValueBuilder().(*array.Int64Builder)
			b.Append(true)
			vb.Append(1)
			vb.Append(2)
			return b.NewArray()
		}},
		{"struct_simple", func() arrow.Array { return structWithKey("a") }},
		// The escaping divergence: a field name with a quote must render as valid,
		// identically-escaped JSON on both backends.
		{"struct_key_with_quote", func() arrow.Array { return structWithKey(`a"b`) }},
		{"struct_key_with_backslash", func() arrow.Array { return structWithKey(`a\b`) }},
		{"struct_key_with_newline", func() arrow.Array { return structWithKey("a\nb") }},
		{"map_string_key", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
			b.Append(true) // open row 0's map
			b.KeyBuilder().(*array.StringBuilder).Append("k")
			b.ItemBuilder().(*array.Int64Builder).Append(9)
			return b.NewArray()
		}},
		{"map_special_string_key", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
			b.Append(true)
			b.KeyBuilder().(*array.StringBuilder).Append(`k"x`)
			b.ItemBuilder().(*array.Int64Builder).Append(9)
			return b.NewArray()
		}},
		{"map_int_key", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, false)
			b.Append(true)
			b.KeyBuilder().(*array.Int64Builder).Append(7)
			b.ItemBuilder().(*array.Int64Builder).Append(9)
			return b.NewArray()
		}},
		{"map_binary_key", func() arrow.Array {
			// []byte key: json.Marshal → base64 "YWJj", NOT fmt "%v" [97 98 99].
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.Binary, arrow.PrimitiveTypes.Int64, false)
			b.Append(true)
			b.KeyBuilder().(*array.BinaryBuilder).Append([]byte("abc"))
			b.ItemBuilder().(*array.Int64Builder).Append(9)
			return b.NewArray()
		}},
		{"map_date_key", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.FixedWidthTypes.Date32, arrow.PrimitiveTypes.Int64, false)
			b.Append(true)
			b.KeyBuilder().(*array.Date32Builder).Append(arrow.Date32FromTime(time.Date(2026, time.July, 9, 0, 0, 0, 0, time.UTC)))
			b.ItemBuilder().(*array.Int64Builder).Append(9)
			return b.NewArray()
		}},
		{"nested_float32", func() arrow.Array {
			dt := arrow.StructOf(arrow.Field{Name: "f", Type: arrow.PrimitiveTypes.Float32})
			b := array.NewStructBuilder(pool, dt)
			b.Append(true)
			b.FieldBuilder(0).(*array.Float32Builder).Append(0.1)
			return b.NewArray()
		}},
		{"list_double", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.PrimitiveTypes.Float64)
			b.Append(true)
			b.ValueBuilder().(*array.Float64Builder).AppendValues([]float64{0.1, -2.5, 1e-7, 1e21, 123456789.125, 0.30000000000000004}, nil)
			return b.NewArray()
		}},
		// String leaves and map keys with UTF-8, HTML-escaped characters, U+2028
		// and invalid UTF-8.
		{"list_string_utf8_html", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.BinaryTypes.String)
			b.Append(true)
			b.ValueBuilder().(*array.StringBuilder).AppendValues([]string{
				"café", "日本語", "😀", "<b>&amp;</b>", "a" + string(rune(0x2028)) + "b", "bad\xffutf8", "del\x7f",
			}, nil)
			return b.NewArray()
		}},
		{"map_utf8_key", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, arrow.BinaryTypes.String, false)
			b.Append(true)
			kb := b.KeyBuilder().(*array.StringBuilder)
			ib := b.ItemBuilder().(*array.StringBuilder)
			kb.Append("clé")
			ib.Append("naïve")
			kb.Append("a<b")
			ib.Append("Größe & Ελληνικά")
			return b.NewArray()
		}},
		{"nested_decimal", func() arrow.Array {
			dt := arrow.StructOf(arrow.Field{Name: "d", Type: &arrow.Decimal128Type{Precision: 5, Scale: 2}})
			b := array.NewStructBuilder(pool, dt)
			b.Append(true)
			b.FieldBuilder(0).(*array.Decimal128Builder).Append(decimal128.FromU64(1999))
			return b.NewArray()
		}},
		// Highest-drift shapes: recursive nesting, a nested timestamp leaf (the
		// time.Time → quoted .String() special-case), and a null leaf inside a
		// container (vs a null container, which is already covered).
		{"array_of_struct", func() arrow.Array {
			elem := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64})
			b := array.NewListBuilder(pool, elem)
			sb := b.ValueBuilder().(*array.StructBuilder)
			b.Append(true)
			sb.Append(true)
			sb.FieldBuilder(0).(*array.Int64Builder).Append(1)
			sb.Append(true)
			sb.FieldBuilder(0).(*array.Int64Builder).Append(2)
			return b.NewArray()
		}},
		{"struct_of_list", func() arrow.Array {
			dt := arrow.StructOf(arrow.Field{Name: "xs", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)})
			b := array.NewStructBuilder(pool, dt)
			b.Append(true)
			lb := b.FieldBuilder(0).(*array.ListBuilder)
			lb.Append(true)
			vb := lb.ValueBuilder().(*array.Int64Builder)
			vb.Append(1)
			vb.Append(2)
			return b.NewArray()
		}},
		{"map_of_struct_value", func() arrow.Array {
			valT := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64})
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, valT, false)
			b.Append(true)
			b.KeyBuilder().(*array.StringBuilder).Append("k")
			sb := b.ItemBuilder().(*array.StructBuilder)
			sb.Append(true)
			sb.FieldBuilder(0).(*array.Int64Builder).Append(5)
			return b.NewArray()
		}},
		{"nested_timestamp", func() arrow.Array {
			dt := arrow.StructOf(arrow.Field{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond}})
			b := array.NewStructBuilder(pool, dt)
			b.Append(true)
			ts := time.Date(2026, time.July, 9, 12, 34, 56, 0, time.UTC)
			b.FieldBuilder(0).(*array.TimestampBuilder).Append(arrow.Timestamp(ts.UnixMicro()))
			return b.NewArray()
		}},
		// VARIANT and GEOMETRY arrive over Arrow as plain STRING columns (verified
		// live: a top-level VARIANT is the JSON *string* "{\"a\":1}", GEOMETRY is the
		// WKT string "POINT(1 2)"). Nested inside a container they are string leaves,
		// so they must render as a quoted, JSON-escaped string on both backends — the
		// variant's own JSON is NOT re-parsed, it is escaped as text.
		{"variant_string_leaf_in_array", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.BinaryTypes.String)
			vb := b.ValueBuilder().(*array.StringBuilder)
			b.Append(true)
			vb.Append(`{"a":1,"b":[2,3]}`) // a VARIANT element, delivered as a string
			return b.NewArray()
		}},
		{"geometry_wkt_leaf_in_array", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.BinaryTypes.String)
			vb := b.ValueBuilder().(*array.StringBuilder)
			b.Append(true)
			vb.Append("POINT(1 2)") // GEOMETRY delivered as a WKT string
			return b.NewArray()
		}},
		{"null_leaf_in_struct", func() arrow.Array {
			dt := arrow.StructOf(
				arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64},
				arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int64},
			)
			b := array.NewStructBuilder(pool, dt)
			b.Append(true)
			b.FieldBuilder(0).(*array.Int64Builder).Append(1)
			b.FieldBuilder(1).(*array.Int64Builder).AppendNull()
			return b.NewArray()
		}},
		// Multi-entry map: with only one entry the leading-comma (kernel) and
		// trailing-comma (Thrift) separators coincide by accident; 2+ entries is what
		// actually exercises the separator, and the per-row loop covers rows 1+.
		{"map_multi_entry", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
			b.Append(true)
			kb := b.KeyBuilder().(*array.StringBuilder)
			ib := b.ItemBuilder().(*array.Int64Builder)
			kb.Append("a")
			ib.Append(1)
			kb.Append("b")
			ib.Append(2)
			kb.Append("c")
			ib.Append(3)
			return b.NewArray()
		}},
		// Multi-row list: rows 1+ must be indexed via the per-row value offsets, not
		// offsets[0]. Different lengths per row so a wrong index is visible.
		{"list_multi_row", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int64)
			vb := b.ValueBuilder().(*array.Int64Builder)
			b.Append(true)
			vb.Append(1)
			vb.Append(2)
			b.Append(true)
			vb.Append(3)
			b.Append(true)
			vb.Append(4)
			vb.Append(5)
			vb.Append(6)
			return b.NewArray()
		}},
		// Empty-but-non-null collections: the row is present with zero elements, so
		// both backends must render [] / {} (not null). Distinct from a null parent.
		{"empty_list", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int64)
			b.Append(true) // present, no element appends
			return b.NewArray()
		}},
		{"empty_map", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
			b.Append(true) // present, no entries
			return b.NewArray()
		}},
	}

	// Sliced-array cases: a slice sets a non-zero logical offset, so an
	// offset-unaware Offsets()[row] reads the wrong element range or panics. Build a
	// 3-row array, then slice off the head so row 0 of the slice sits at a non-zero
	// underlying offset — the direct regression guard for the ValueOffsets fix.
	slicedCases := []struct {
		name  string
		build func() arrow.Array
	}{
		{"sliced_struct_scalar_leaves", func() arrow.Array {
			dt := arrow.StructOf(
				arrow.Field{Name: "flag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
				arrow.Field{Name: "tiny", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
				arrow.Field{Name: "small", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
				arrow.Field{Name: "int", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
				arrow.Field{Name: "big", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			)
			input := `[
				{"flag":true,"tiny":1,"small":2,"int":3,"big":4},
				{"flag":true,"tiny":-128,"small":-32768,"int":-2147483648,"big":-9223372036854775808},
				{"flag":false,"tiny":127,"small":32767,"int":2147483647,"big":9223372036854775807},
				{"flag":true,"tiny":-1,"small":-1,"int":-1,"big":-1},
				{"flag":false,"tiny":0,"small":0,"int":0,"big":0},
				{"flag":null,"tiny":null,"small":null,"int":null,"big":null},
				null
			]`
			full, _, err := array.FromJSON(pool, dt, strings.NewReader(input))
			if err != nil {
				t.Fatal(err)
			}
			defer full.Release()
			return array.NewSlice(full, 1, int64(full.Len()))
		}},
		{"sliced_list", func() arrow.Array {
			b := array.NewListBuilder(pool, arrow.PrimitiveTypes.Int64)
			vb := b.ValueBuilder().(*array.Int64Builder)
			for r := 0; r < 3; r++ {
				b.Append(true)
				vb.Append(int64(r * 10))
				vb.Append(int64(r*10 + 1))
			}
			full := b.NewArray()
			defer full.Release()
			return array.NewSlice(full, 1, 3) // drop row 0 → offset != 0
		}},
		{"sliced_map", func() arrow.Array {
			b := array.NewMapBuilder(pool, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
			kb := b.KeyBuilder().(*array.StringBuilder)
			ib := b.ItemBuilder().(*array.Int64Builder)
			for r := 0; r < 3; r++ {
				b.Append(true)
				kb.Append("k")
				ib.Append(int64(r))
				kb.Append("j")
				ib.Append(int64(r + 100))
			}
			full := b.NewArray()
			defer full.Release()
			return array.NewSlice(full, 1, 3)
		}},
		{"sliced_struct_of_list", func() arrow.Array {
			dt := arrow.StructOf(arrow.Field{Name: "xs", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)})
			b := array.NewStructBuilder(pool, dt)
			for r := 0; r < 3; r++ {
				b.Append(true)
				lb := b.FieldBuilder(0).(*array.ListBuilder)
				lb.Append(true)
				vb := lb.ValueBuilder().(*array.Int64Builder)
				vb.Append(int64(r))
				vb.Append(int64(r + 1))
			}
			full := b.NewArray()
			defer full.Release()
			return array.NewSlice(full, 1, 3) // struct offset propagates to the list field
		}},
	}
	cases = append(cases, slicedCases...)

	// A non-UTC location, so the timestamp/date rendering path (both backends
	// apply .In(loc)) is actually exercised rather than a UTC no-op.
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("tz database unavailable: %v", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arr := tc.build()
			defer arr.Release()

			// Render EVERY row, not just row 0: multi-row cases exercise per-row
			// offset indexing (rows 1+), which a single-row check can't reach — the
			// exact gap that let the un-offset List/Map indexing bug through.
			for row := 0; row < arr.Len(); row++ {
				kernel, err := arrowscan.ScanCell(arr, row, loc)
				if err != nil {
					t.Fatalf("arrowscan.ScanCell row %d: %v", row, err)
				}
				thrift := renderViaArrowbased(t, arr, row, loc)

				if kernel != thrift {
					t.Errorf("backend divergence for %s row %d:\n  kernel  = %#v\n  thrift  = %#v", tc.name, row, kernel, thrift)
				}
			}
		})
	}
}

// Top-level (non-nested) scalars: assert the kernel ScanCell and the Thrift
// container render the same Go value. DECIMAL is deliberately excluded here — see
// TestTopLevelDecimalRendering for why the two *container-level* paths differ by
// arrow type while the actual driver results agree.
func TestArrowbasedKernelTopLevelScalarParity(t *testing.T) {
	pool := memory.NewGoAllocator()
	loc := time.UTC

	cases := []struct {
		name  string
		build func() arrow.Array
	}{
		{"tinyint", func() arrow.Array {
			b := array.NewInt8Builder(pool)
			b.Append(1)
			return b.NewArray()
		}},
		{"smallint", func() arrow.Array {
			b := array.NewInt16Builder(pool)
			b.Append(2)
			return b.NewArray()
		}},
		{"int", func() arrow.Array {
			b := array.NewInt32Builder(pool)
			b.Append(3)
			return b.NewArray()
		}},
		{"int64", func() arrow.Array {
			b := array.NewInt64Builder(pool)
			b.Append(42)
			return b.NewArray()
		}},
		{"float32", func() arrow.Array {
			b := array.NewFloat32Builder(pool)
			b.Append(0.1)
			return b.NewArray()
		}},
		{"float64", func() arrow.Array {
			b := array.NewFloat64Builder(pool)
			b.Append(3.5)
			return b.NewArray()
		}},
		{"string", func() arrow.Array {
			b := array.NewStringBuilder(pool)
			b.Append("hi")
			return b.NewArray()
		}},
		{"timestamp", func() arrow.Array {
			b := array.NewTimestampBuilder(pool, &arrow.TimestampType{Unit: arrow.Microsecond})
			b.Append(arrow.Timestamp(time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC).UnixMicro()))
			return b.NewArray()
		}},
		{"date32", func() arrow.Array {
			b := array.NewDate32Builder(pool)
			b.Append(arrow.Date32FromTime(time.Date(2026, 7, 9, 0, 0, 0, 0, time.UTC)))
			return b.NewArray()
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arr := tc.build()
			defer arr.Release()
			kernel, err := arrowscan.ScanCell(arr, 0, loc)
			if err != nil {
				t.Fatalf("arrowscan.ScanCell: %v", err)
			}
			thrift := renderViaArrowbased(t, arr, 0, loc)
			if kernel != thrift {
				t.Errorf("top-level %s divergence:\n  kernel = %#v (%T)\n  thrift = %#v (%T)", tc.name, kernel, kernel, thrift, thrift)
			}
		})
	}
}

// TestArrowbasedKernelTimestampTZParity pins the CROSS-BACKEND parity of the
// TIMESTAMP vs TIMESTAMP_NTZ rendering contract: over Arrow, a TIMESTAMP arrives
// with TimeZone "UTC" and a TIMESTAMP_NTZ with an empty TimeZone (kernel
// json.rs:171 — "TIMESTAMP carries a tz on the Arrow side; TIMESTAMP_NTZ does
// not"). Per the TIMESTAMP_NTZ spec and issue #506, a zone-less column is a wall
// clock and must NOT be shifted into the session location, while a zoned
// TIMESTAMP is an instant rendered via ToTime + .In(loc). Both backends now read
// the tz field and agree on that split, so the kernel and Thrift paths stay
// byte-for-byte identical for both types.
//
// This test locks the two backends together: a change that alters the NTZ /
// zoned handling on only one of them (making the kernel diverge from the Thrift
// path, or vice versa) fails CI.
func TestArrowbasedKernelTimestampTZParity(t *testing.T) {
	pool := memory.NewGoAllocator()
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("tz database unavailable: %v", err)
	}
	// Same instant for both; only the arrow TimeZone field differs (UTC vs "").
	instant := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	build := func(tz string) arrow.Array {
		b := array.NewTimestampBuilder(pool, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: tz})
		b.Append(arrow.Timestamp(instant.UnixMicro()))
		return b.NewArray()
	}
	for _, tc := range []struct {
		name string
		tz   string
	}{
		{"timestamp_ltz_utc_zone", "UTC"},
		{"timestamp_ntz_empty_zone", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arr := build(tc.tz)
			defer arr.Release()
			kernel, err := arrowscan.ScanCell(arr, 0, loc)
			if err != nil {
				t.Fatalf("arrowscan.ScanCell: %v", err)
			}
			thrift := renderViaArrowbased(t, arr, 0, loc)
			if kernel != thrift {
				t.Errorf("TimeZone=%q divergence:\n  kernel = %#v\n  thrift = %#v", tc.tz, kernel, thrift)
			}
		})
	}
}

// TestArrowbasedKernelVariantGeometryParity documents that VARIANT, GEOMETRY, and
// GEOGRAPHY need no special rendering: over Arrow all three arrive as plain STRING
// columns (a top-level VARIANT is its JSON text "{\"a\":1}", GEOMETRY/GEOGRAPHY are
// their WKT "POINT(1 2)"), so the existing string arm on both backends already
// produces identical output. The kernel maps GEOMETRY and GEOGRAPHY to the same
// Arrow Utf8 shape (distinguished only by the databricks.type_name field-metadata
// hint, which does not change the scanned value — see the kernel post-processor,
// where both hit the same WKT arm), so both render identically to the Thrift path.
// Verified live on both backends.
func TestArrowbasedKernelVariantGeometryParity(t *testing.T) {
	pool := memory.NewGoAllocator()
	loc := time.UTC
	cases := []struct {
		name, val string
	}{
		{"variant_object", `{"a":1,"b":[2,3]}`},
		{"variant_scalar", "42"},
		{"geometry_wkt", "POINT(1 2)"},
		// GEOGRAPHY is the sibling geospatial type; like GEOMETRY it comes back as
		// WKT text in a Utf8 column, so the string arm renders it identically.
		{"geography_wkt", "POINT(1 2)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := array.NewStringBuilder(pool)
			b.Append(tc.val)
			arr := b.NewArray()
			defer arr.Release()
			kernel, err := arrowscan.ScanCell(arr, 0, loc)
			if err != nil {
				t.Fatalf("arrowscan.ScanCell: %v", err)
			}
			thrift := renderViaArrowbased(t, arr, 0, loc)
			if kernel != thrift || kernel != tc.val {
				t.Errorf("%s divergence:\n  kernel = %#v\n  thrift = %#v\n  want   = %#v", tc.name, kernel, thrift, tc.val)
			}
		})
	}
}

// TestTopLevelDecimalRendering documents the top-level DECIMAL story, which is
// subtler than "kernel string vs Thrift float64":
//
//   - The kernel path always delivers DECIMAL as a native arrow decimal128 and
//     renders it as an exact scale-applied string (arrowscan.ScanCell).
//   - The Thrift *container* (decimal128Container.Value) converts a decimal128 to
//     a lossy float64 — but that path is only reached when UseArrowNativeDecimal
//     is on AND the value is read as a nested leaf. For a top-level column the
//     scan uses DecimalStringValue (exact string) when the flag is on.
//   - In the DEFAULT config the flag is off, so the server sends DECIMAL as a
//     string column (DecimalAsArrow=false) — no decimal128 arrives at all, and the
//     user gets the exact string.
//
// So across every DEFAULT driver configuration a top-level DECIMAL comes back as the
// exact string on both backends (verified live). The one opt-in exception is the
// kernel's WithKernelDecimalAsFloat, which deliberately yields a lossy float64 for a
// top-level DECIMAL (mirroring Thrift's pre-UseArrowNativeDecimal float default); it
// is off by default, so it does not affect this invariant. This test pins the kernel
// side (exact string) and the two Thrift container behaviors so the distinction can't
// silently drift into an actual result divergence.
func TestTopLevelDecimalRendering(t *testing.T) {
	pool := memory.NewGoAllocator()
	dt := &arrow.Decimal128Type{Precision: 38, Scale: 4}
	b := array.NewDecimal128Builder(pool, dt)
	defer b.Release()
	n, _ := decimal128.FromString("1234567890123456.7890", dt.Precision, dt.Scale)
	b.Append(n)
	arr := b.NewArray()
	defer arr.Release()

	// Kernel: exact string.
	got, err := arrowscan.ScanCell(arr, 0, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	if got != "1234567890123456.7890" {
		t.Errorf("kernel top-level decimal = %#v, want exact string", got)
	}

	// Thrift container Value() is the lossy-float64 path (reached only with native
	// decimal + nested read); DecimalStringValue is the exact top-level scan path.
	// Assert both so a change to either is caught.
	holder := &decimal128Container{scale: dt.Scale}
	if err := holder.SetValueArray(arr.Data()); err != nil {
		t.Fatal(err)
	}
	if s := holder.ValueString(0); s != "1234567890123456.7890" {
		t.Errorf("Thrift DecimalStringValue = %q, want exact string", s)
	}
	// Value() is the lossy path: it returns a float64, and a 20-digit decimal
	// cannot survive it — assert the actual rounded value, not just the type.
	v, err := holder.Value(0)
	if err != nil {
		t.Fatal(err)
	}
	f, ok := v.(float64)
	if !ok {
		t.Fatalf("Thrift container Value() = %T, want the documented lossy float64", v)
	}
	if f != 1234567890123456.7890 {
		t.Errorf("Thrift container Value() = %v, want the float64 rounding of the decimal", f)
	}
}
