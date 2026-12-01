// Package arrowscan converts Arrow array cells to database/sql driver.Values,
// with nested types (List/Map/Struct) rendered to a JSON string byte-identical
// to the Thrift arrow path (internal/rows/arrowbased). VARIANT arrives as a
// string column of JSON text and scans as that string; only its field metadata
// marks it as VARIANT (see IsVariantField). It is pure Go (no cgo), so it is
// shared by the kernel backend and testable in the default CGO_ENABLED=0 build —
// the tests here are the regression guard for the exact rendering rules (native
// float32, exact decimals, time.Time formatting, JSON grammar) both backends must
// agree on.
//
// Rendering to JSON (not a Go map/slice) is deliberate: it is what the Thrift
// path returns, so a query's result is identical across backends.
//   - list        → [v0,v1,...]
//   - map         → {"k0":v0,"k1":v1,...}   (keys stringified)
//   - struct      → {"field0":v0,...}
//   - nested NULL → null
//   - DATE → "2006-01-02", without a zone
//   - TIMESTAMP_NTZ → "2006-01-02 15:04:05.999999999", without a zone
//   - TIMESTAMP → quoted time.Time.String() (matches Thrift)
//   - TIME → quoted clock-only text, with trailing fractional zeros omitted
//   - nested decimal → exact scale-applied JSON number literal (never a lossy
//     float64), matching Thrift's marshalScalar → ValueString
//   - float32     → native float32 (not widened to float64), so JSON renders
//     3.14, not 3.140000104904175
//   - non-finite float (values and map keys) → quoted "NaN", "Infinity" or
//     "-Infinity", so it stays distinct from a nested NULL
package arrowscan

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/databricks/databricks-sql-go/v2/internal/decimalfmt"
	"github.com/databricks/databricks-sql-go/v2/internal/jsonfmt"
	"github.com/databricks/databricks-sql-go/v2/internal/temporalfmt"
)

// ScanCell extracts one cell as a driver.Value. Scalars map to their Go value:
// bool, all int/uint widths, float (native float32/float64), string, binary,
// date, time, timestamp, and top-level decimal (as an exact fixed-point string,
// matching the Thrift path — a float64 would lose precision beyond ~17 digits).
// Nested types (List/Map/Struct) render to a JSON string byte-identical to the
// Thrift path. VARIANT arrives as a string column and scans as its JSON text.
// Top-level binary GEOMETRY / GEOGRAPHY is selected explicitly through
// ScanOptions and combines its SRID and WKB children into EWKB []byte; string
// mode is handled by the regular string arm. INTERVAL
// day-time/year-month arrive as native arrow duration/month-interval and format to
// the same string the Thrift path receives pre-formatted from the server. NULLs
// map to nil. A genuinely unhandled type returns an error rather than a silently
// wrong value. For top-level values, loc renders DATE / TIMESTAMP in the session
// time zone (nil = UTC, arrow's ToTime default).
func ScanCell(col arrow.Array, row int, loc *time.Location) (driver.Value, error) {
	return ScanCellCached(col, row, loc, nil)
}

// StructKeyCache memoizes the JSON-escaped `"name":` prefixes for a struct type,
// so writeStructJSON doesn't re-marshal constant field names on every row. It is
// caller-owned and must be scoped to a single result set (e.g. one driver.Rows)
// and discarded with it — NOT a process-global, which would leak.
//
// The Arrow C Data import allocates a fresh *StructType per batch, so a key is
// only ever hit within the batch that created it: across a multi-batch result the
// map would otherwise accrue one never-evicted entry per batch for the whole Rows
// lifetime. Callers should therefore Reset() the cache at each batch boundary —
// all rows of a batch share one imported Record, so the intra-batch win (escape
// each field name once per batch, not once per row) is fully preserved while the
// map stays bounded to a single batch's struct types. A nil cache is valid:
// rendering just recomputes the keys inline.
type StructKeyCache struct {
	m map[*arrow.StructType][]string
}

// NewStructKeyCache returns a cache ready to pass to ScanCellCached.
func NewStructKeyCache() *StructKeyCache {
	return &StructKeyCache{m: make(map[*arrow.StructType][]string)}
}

// Reset drops all memoized prefixes. Callers scope the cache to one batch by
// calling this when a new batch is imported (see StructKeyCache): the prior
// batch's *StructType keys can never be hit again, so keeping them only grows the
// map. Safe on a nil receiver.
func (c *StructKeyCache) Reset() {
	if c == nil {
		return
	}
	for k := range c.m {
		delete(c.m, k)
	}
}

// keyPrefixes returns the escaped `"name":` prefix for each field of st,
// memoized. Safe on a nil receiver (computes without caching).
func (c *StructKeyCache) keyPrefixes(st *arrow.StructType) []string {
	if c != nil {
		if p, ok := c.m[st]; ok {
			return p
		}
	}
	fields := st.Fields()
	prefixes := make([]string, len(fields))
	for i := range fields {
		name, _ := json.Marshal(fields[i].Name) // JSON-escapes the field name
		prefixes[i] = string(name) + ":"
	}
	if c != nil {
		c.m[st] = prefixes
	}
	return prefixes
}

// ScanCellCached is ScanCell with a caller-owned StructKeyCache (see
// StructKeyCache) so struct field-name keys are escaped once per result set
// rather than once per row. Pass nil for the un-memoized one-shot behavior.
func ScanCellCached(col arrow.Array, row int, loc *time.Location, keys *StructKeyCache) (driver.Value, error) {
	return scanCell(col, row, fieldlessLocation(col, loc), keys, ScanOptions{})
}

// fieldlessLocation applies IsTimestampNTZField's zone-less fallback for the
// entry points that receive only an array, not its schema Field: a top-level
// timestamp with an empty TimeZone is treated as TIMESTAMP_NTZ and scanned in
// UTC. Callers that know the Field (the kernel rows via
// ScanCellCachedWithOptions) decide NTZ from its metadata and pass loc directly.
func fieldlessLocation(col arrow.Array, loc *time.Location) *time.Location {
	if IsTimestampNTZField(arrow.Field{Type: col.DataType()}) {
		return time.UTC
	}
	return loc
}

// ScanCellCachedDecimalFloat is ScanCellCached that, when decimalAsFloat is true,
// scans a TOP-LEVEL Decimal128 to a lossy float64 instead of the exact string
// (nested decimals still render exactly). Opt in via WithKernelDecimalAsFloat.
func ScanCellCachedDecimalFloat(col arrow.Array, row int, loc *time.Location, keys *StructKeyCache, decimalAsFloat bool) (driver.Value, error) {
	return scanCell(col, row, fieldlessLocation(col, loc), keys, ScanOptions{DecimalAsFloat: decimalAsFloat})
}

// ScanOptions controls top-level result adaptations that cannot be inferred from
// an Arrow array alone. Logical GEOMETRY / GEOGRAPHY identity lives on the
// enclosing schema Field, so kernelRows sets GeospatialBinary only for a field
// carrying that metadata and a physical struct value.
type ScanOptions struct {
	DecimalAsFloat   bool
	GeospatialBinary bool
}

// ScanCellCachedWithOptions is the full scanner entry point used by the kernel
// rows implementation. Callers that do not need result-specific adaptations
// should continue to use ScanCellCached. Unlike the field-less entry points, loc
// is authoritative here: the caller decides TIMESTAMP_NTZ from the schema Field
// (IsTimestampNTZField) and passes time.UTC for an NTZ column.
func ScanCellCachedWithOptions(col arrow.Array, row int, loc *time.Location, keys *StructKeyCache, options ScanOptions) (driver.Value, error) {
	return scanCell(col, row, loc, keys, options)
}

func scanCell(col arrow.Array, row int, loc *time.Location, keys *StructKeyCache, options ScanOptions) (driver.Value, error) {
	if col.IsNull(row) {
		return nil, nil
	}
	if options.GeospatialBinary {
		return scanGeospatialEWKB(col, row)
	}
	switch c := col.(type) {
	case *array.Null:
		return nil, nil
	case *array.Boolean:
		return c.Value(row), nil
	case *array.Int8:
		// Return the native width (int8/16/32), NOT a widened int64, to match the
		// Thrift path — its columnValuesTyped[*array.Int8, int8] returns a raw int8,
		// so a top-level TINYINT scanned into `any` is int8 on both backends.
		// (database/sql's convertAssign still coerces these into a typed *int64.)
		// NOTE: the driver.Value spec names only int64 for integers, so both
		// backends are technically off-spec here; unifying on int64 across Thrift +
		// kernel is a deliberate driver-wide follow-up (needs maintainer sign-off,
		// as it changes the prod Thrift path's observable type) — matching Thrift is
		// the correct choice until then, so the two backends stay identical.
		return c.Value(row), nil
	case *array.Int16:
		return c.Value(row), nil
	case *array.Int32:
		return c.Value(row), nil
	case *array.Int64:
		return c.Value(row), nil
	case *array.Uint8:
		return int64(c.Value(row)), nil
	case *array.Uint16:
		return int64(c.Value(row)), nil
	case *array.Uint32:
		return int64(c.Value(row)), nil
	case *array.Uint64:
		// Databricks SQL has no unsigned types, so a Uint64 column does not occur
		// in practice; this arm is defensive. driver.Value has no uint64 and the
		// driver convention is int64 for integers, so a value above MaxInt64 would
		// wrap — acceptable for an unreachable path.
		return int64(c.Value(row)), nil // #nosec G115 -- see above; unreachable for Databricks types
	case *array.Float32:
		// Return the native float32, NOT a widened float64: the Thrift path returns
		// a float32 driver.Value for a bare FLOAT column, and database/sql's
		// asString formats it at bit-size 32 — so widening here would render
		// CAST(0.1 AS FLOAT) as "0.10000000149011612" vs Thrift's "0.1".
		return c.Value(row), nil
	case *array.Float64:
		return c.Value(row), nil
	case *array.String:
		// database/sql strings must survive releasing the Arrow batch.
		return strings.Clone(c.Value(row)), nil
	case *array.LargeString:
		return strings.Clone(c.Value(row)), nil
	case *array.Binary:
		return c.Value(row), nil
	case *array.Date32:
		return inLocation(c.Value(row).ToTime(), loc), nil
	case *array.Date64:
		return inLocation(c.Value(row).ToTime(), loc), nil
	case *array.Time32:
		return timeOfDayValue(int64(c.Value(row)), c.DataType().(*arrow.Time32Type).Unit), nil
	case *array.Time64:
		return timeOfDayValue(int64(c.Value(row)), c.DataType().(*arrow.Time64Type).Unit), nil
	case *array.Timestamp:
		dt, ok := col.DataType().(*arrow.TimestampType)
		if !ok {
			return nil, fmt.Errorf("timestamp column has unexpected datatype %s", col.DataType())
		}
		// Honor the schema's declared unit. This is intentionally stricter than the
		// Thrift path (arrowRows hardcodes Timestamp_us): Databricks TIMESTAMP is
		// always microseconds, so both agree in practice — but if a non-µs TIMESTAMP
		// ever arrived, this renders the correct instant while Thrift would misread
		// it. The cross-backend parity test pins both sides to µs (matching the wire
		// reality), so it can't exercise a non-µs value; TestScanCellTimestampUnits
		// covers this arm's unit-correctness directly instead.
		//
		// Convert via the unit-specific time.Unix* constructors rather than arrow's
		// ToTime: ToTime forms an int64-nanosecond intermediate (value*multiplier),
		// which overflows for TIMESTAMPs outside ~1678–2262 and silently wraps a valid
		// instant to a wrong one (e.g. TIMESTAMP '0001-01-01' → 1754). time.UnixMicro/
		// UnixMilli/Unix split into (sec, nsec) internally, so the full 0001–9999 range
		// round-trips. The Thrift renderer still uses Arrow's ToTime conversion.
		//
		// A TIMESTAMP_NTZ is a wall clock with no zone, so it must NOT be shifted
		// into the session location the way a zoned TIMESTAMP instant is
		// (databricks/databricks-sql-go#506). That decision needs the enclosing
		// Field's metadata (IsTimestampNTZField), which this arm cannot see, so the
		// caller's loc is authoritative: NTZ fields arrive with loc = UTC (the
		// kernel's top-level ntz flag, childLocation for nested children, and
		// fieldlessLocation for the field-less ScanCell entry points). A UTC value
		// rendered in UTC is a no-op, so the NTZ wall clock is preserved, while a
		// zone-less field the metadata labels TIMESTAMP is still rendered in loc.
		return inLocation(timestampToTime(int64(c.Value(row)), dt.Unit), loc), nil
	case *array.Decimal128:
		dt := col.DataType().(*arrow.Decimal128Type)
		if options.DecimalAsFloat {
			// Lossy fast path: float64, no per-cell string. Opt-in only.
			return c.Value(row).ToFloat64(dt.Scale), nil
		}
		return decimalfmt.ExactString(c.Value(row), dt.Scale), nil
	case *array.Duration:
		// INTERVAL DAY TO SECOND arrives as an arrow duration. The kernel returns the
		// native arrow value, so we format it Go-side to the same "D HH:MM:SS.nnnnnnnnn"
		// string the Thrift path gets pre-formatted from the server (its native-interval
		// config is off in prod, so it never scans a duration array — hence there is no
		// shared renderer to reuse, and this stays kernel-side).
		dt := col.DataType().(*arrow.DurationType)
		return formatDayTimeInterval(int64(c.Value(row)), dt.Unit), nil
	case *array.DayTimeInterval:
		// INTERVAL DAY TO SECOND can also arrive as arrow's DayTimeInterval ({Days,
		// Milliseconds}) rather than a Duration. Fold it to total milliseconds and reuse
		// the same renderer. int32 days × 86_400_000 stays well within int64, so the
		// day→ms scaling cannot overflow.
		v := c.Value(row)
		return formatDayTimeInterval(int64(v.Days)*86_400_000+int64(v.Milliseconds), arrow.Millisecond), nil
	case *array.MonthInterval:
		// INTERVAL YEAR TO MONTH arrives as a month count; Thrift's server string is
		// "years-months".
		return formatYearMonthInterval(int32(c.Value(row))), nil
	case *array.List, *array.LargeList, *array.FixedSizeList, *array.Map, *array.Struct:
		// Nested types render to a JSON string matching the Thrift path. VARIANT is
		// not among them: it arrives as a string column and takes the string arm.
		return renderJSONString(col, row, loc, keys)
	default:
		return nil, fmt.Errorf("scanning arrow type %s is not supported", col.DataType())
	}
}

// scanGeospatialEWKB validates Reyden's canonical top-level
// struct<srid:int32,wkb:binary> value and embeds the sibling SRID into EWKB.
// database/sql cannot return the two-child Arrow struct as a driver.Value, and
// returning bare OGC WKB would lose the per-row SRID for GEOMETRY(ANY).
func scanGeospatialEWKB(col arrow.Array, row int) (driver.Value, error) {
	values, ok := col.(*array.Struct)
	if !ok {
		return nil, fmt.Errorf("binary geospatial column has arrow type %s, want struct<srid:int32,wkb:binary>", col.DataType())
	}
	fields := values.DataType().(*arrow.StructType).Fields()
	if len(fields) != 2 || fields[0].Name != "srid" || fields[1].Name != "wkb" ||
		fields[0].Type.ID() != arrow.INT32 || fields[1].Type.ID() != arrow.BINARY {
		return nil, fmt.Errorf("binary geospatial column has arrow type %s, want struct<srid:int32,wkb:binary>", col.DataType())
	}
	srids, ok := values.Field(0).(*array.Int32)
	if !ok {
		return nil, fmt.Errorf("binary geospatial srid child has arrow type %s, want int32", values.Field(0).DataType())
	}
	wkbs, ok := values.Field(1).(*array.Binary)
	if !ok {
		return nil, fmt.Errorf("binary geospatial wkb child has arrow type %s, want binary", values.Field(1).DataType())
	}
	if srids.IsNull(row) {
		return nil, fmt.Errorf("binary geospatial value at row %d has a null srid child", row)
	}
	if wkbs.IsNull(row) {
		return nil, fmt.Errorf("binary geospatial value at row %d has a null wkb child", row)
	}
	ewkb, err := wkbToEWKB(wkbs.Value(row), srids.Value(row))
	if err != nil {
		return nil, fmt.Errorf("binary geospatial value at row %d: %w", row, err)
	}
	return ewkb, nil
}

// formatDayTimeInterval renders an arrow duration (in the given time unit) as the
// Thrift path's "D HH:MM:SS.nnnnnnnnn" — days, then zero-padded hours:minutes:seconds
// with 9 fractional digits, negated with a leading '-'.
func formatDayTimeInterval(v int64, unit arrow.TimeUnit) string {
	neg := v < 0
	// Derive every component from the SIGNED value (Go integer division/modulo
	// truncate toward zero, so each component simply carries v's sign), then take
	// the magnitude of each bounded component when formatting. We deliberately do
	// NOT negate the full magnitude up front (`v = -v`): at math.MinInt64 that
	// wraps back to a negative value, so the components would come out negative
	// *and* a '-' would be prepended — a doubly-negated garbage string — and
	// math.MinInt64 μs is a representable Spark day-time bound.
	//
	// We also must NOT scale the full magnitude up to nanoseconds first: Spark
	// day-time intervals run up to ~Long.MaxValue microseconds (~292 years), so
	// v*1e3 (or *1e6/*1e9) would overflow int64 and silently produce a wrong
	// string. Deriving seconds by dividing keeps every intermediate in range; only
	// the bounded sub-second remainder is scaled up.
	var secs, frac int64
	switch unit {
	case arrow.Second:
		secs = v
	case arrow.Millisecond:
		secs = v / 1e3
		frac = (v % 1e3) * 1e6
	case arrow.Microsecond:
		secs = v / 1e6
		frac = (v % 1e6) * 1e3
	default: // Nanosecond
		secs = v / 1e9
		frac = v % 1e9
	}
	days := secs / 86400
	rem := secs % 86400
	h := rem / 3600
	rem %= 3600
	m := rem / 60
	s := rem % 60
	sign := ""
	if neg {
		sign = "-"
	}
	// Every component is bounded well within int64 (days ≤ ~1.07e8, h < 24, m/s <
	// 60, frac < 1e9), so abs64 here can never hit the math.MinInt64 abs overflow.
	return fmt.Sprintf("%s%d %02d:%02d:%02d.%09d", sign, abs64(days), abs64(h), abs64(m), abs64(s), abs64(frac))
}

// formatYearMonthInterval renders a month count as the Thrift path's "years-months",
// negated with a leading '-'.
func formatYearMonthInterval(months int32) string {
	neg := months < 0
	// Widen to int64 BEFORE negating: negating math.MinInt32 as an int32 overflows
	// (wraps back negative → doubly-negated garbage), but math.MinInt32 fits in
	// int64 where the negation is exact. math.MinInt32 months is a representable
	// Spark year-month bound.
	m := int64(months)
	if neg {
		m = -m
	}
	y := m / 12
	mo := m % 12
	sign := ""
	if neg {
		sign = "-"
	}
	return fmt.Sprintf("%s%d-%d", sign, y, mo)
}

// abs64 returns the absolute value of x. It is only ever called on components
// already bounded well within int64 (see formatDayTimeInterval), so the classic
// abs(math.MinInt64) overflow can't arise; the trivial form is intentional.
func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// timestampToTime converts an arrow timestamp value in the given unit to a UTC
// time.Time without arrow's ToTime int64-nanosecond overflow (see the *array.Timestamp
// scan arm). Each constructor takes its argument in native units and splits into
// (seconds, nanoseconds) internally, so the whole 0001–9999 range is representable;
// only the nanosecond arm passes ns directly (already the finest unit, cannot overflow).
func timestampToTime(v int64, unit arrow.TimeUnit) time.Time {
	switch unit {
	case arrow.Second:
		return time.Unix(v, 0).UTC()
	case arrow.Millisecond:
		return time.UnixMilli(v).UTC()
	case arrow.Microsecond:
		return time.UnixMicro(v).UTC()
	default: // arrow.Nanosecond
		return time.Unix(0, v).UTC()
	}
}

// inLocation renders t in loc, matching the Thrift path's .In(location); a nil
// loc leaves the value in UTC (arrow's ToTime default).
func inLocation(t time.Time, loc *time.Location) time.Time {
	if loc == nil {
		return t
	}
	return t.In(loc)
}

// renderJSONString renders one nested cell as a JSON string (nil for a NULL
// cell). loc is applied to zoned timestamp leaves, matching the Thrift path.
func renderJSONString(col arrow.Array, row int, loc *time.Location, keys *StructKeyCache) (driver.Value, error) {
	if col.IsNull(row) {
		return nil, nil
	}
	var b strings.Builder
	if err := writeJSON(&b, col, row, loc, false, keys); err != nil {
		return nil, err
	}
	return b.String(), nil
}

// writeJSON writes the JSON form of col[row] into b, recursing for nested types.
func writeJSON(b *strings.Builder, col arrow.Array, row int, loc *time.Location, ntz bool, keys *StructKeyCache) error {
	if col.IsNull(row) {
		b.WriteString("null")
		return nil
	}
	switch c := col.(type) {
	case *array.Boolean:
		if c.Value(row) {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
		return nil
	case *array.Int8:
		return writeIntJSON(b, int64(c.Value(row)))
	case *array.Int16:
		return writeIntJSON(b, int64(c.Value(row)))
	case *array.Int32:
		return writeIntJSON(b, int64(c.Value(row)))
	case *array.Int64:
		return writeIntJSON(b, c.Value(row))
	case *array.Date32:
		var scratch [32]byte
		b.Write(temporalfmt.AppendDate(scratch[:0], c.Value(row).ToTime()))
		return nil
	case *array.Date64:
		var scratch [32]byte
		b.Write(temporalfmt.AppendDate(scratch[:0], c.Value(row).ToTime()))
		return nil
	case *array.List:
		// Use the offset-aware ValueOffsets, NOT Offsets()[row]: arrow-go's
		// Offsets() returns the full un-sliced buffer, so a List with a non-zero
		// logical offset (a sliced array, or a List field of a struct — Struct.Field
		// re-slices preserving data.offset) must index offsets[row+data.offset].
		// ValueOffsets does that; this mirrors the Thrift path's ValueOffsets use.
		s, e := c.ValueOffsets(row)
		elemLoc, elemNTZ := childLocation(c.DataType().(*arrow.ListType).ElemField(), loc)
		return writeListJSON(b, c.ListValues(), int(s), int(e), elemLoc, elemNTZ, keys)
	case *array.LargeList:
		// arrow-go's LargeList.ValueOffsets (unlike List's) does NOT add data.offset,
		// so add it by hand to stay offset-correct.
		off := c.Data().Offset()
		elemLoc, elemNTZ := childLocation(c.DataType().(*arrow.LargeListType).ElemField(), loc)
		return writeListJSON(b, c.ListValues(), int(c.Offsets()[row+off]), int(c.Offsets()[row+off+1]), elemLoc, elemNTZ, keys)
	case *array.FixedSizeList:
		fdt := c.DataType().(*arrow.FixedSizeListType)
		n := int(fdt.Len())
		base := (row + c.Data().Offset()) * n
		elemLoc, elemNTZ := childLocation(fdt.ElemField(), loc)
		return writeListJSON(b, c.ListValues(), base, base+n, elemLoc, elemNTZ, keys)
	case *array.Map:
		return writeMapJSON(b, c, row, loc, keys)
	case *array.Struct:
		return writeStructJSON(b, c, row, loc, keys)
	case *array.Decimal128:
		// Emit the exact scale-applied decimal as a raw JSON number literal, not a
		// float64 — a float64 would render DECIMAL(5,2) 19.99 as 19.990000000000002
		// and corrupt high-precision values. Matches the Thrift path's marshalScalar
		// → ValueString.
		b.WriteString(decimalfmt.ExactString(c.Value(row), col.DataType().(*arrow.Decimal128Type).Scale))
		return nil
	case *array.Float32:
		// Marshal the native float32, NOT a widened float64: json.Marshal(float32
		// (3.14)) is "3.14" but json.Marshal(float64(float32(3.14))) is
		// "3.140000104904175". The Thrift nested path marshals the native float32,
		// so widening here would break byte-parity for ARRAY/MAP/STRUCT<…FLOAT…>.
		return writeScalarJSON(b, c.Value(row), false)
	default:
		v, err := scalarForJSON(col, row, loc)
		if err != nil {
			return err
		}
		return writeScalarJSON(b, v, ntz)
	}
}

func writeIntJSON(b *strings.Builder, v int64) error {
	var scratch [20]byte // Sign and decimal digits of math.MinInt64 fit.
	b.Write(strconv.AppendInt(scratch[:0], v, 10))
	return nil
}

func writeListJSON(b *strings.Builder, values arrow.Array, start, end int, loc *time.Location, ntz bool, keys *StructKeyCache) error {
	b.WriteByte('[')
	for i := start; i < end; i++ {
		if i > start {
			b.WriteByte(',')
		}
		if err := writeJSON(b, values, i, loc, ntz, keys); err != nil {
			return err
		}
	}
	b.WriteByte(']')
	return nil
}

func writeMapJSON(b *strings.Builder, m *array.Map, row int, loc *time.Location, keys *StructKeyCache) error {
	// Deferred (tracked): every entry key is written unconditionally in Arrow
	// order, so an Arrow-legal MAP with duplicate keys renders non-unique JSON
	// object keys (e.g. {"1":"a","1":"b"}). This mirrors the Thrift path exactly
	// (parity holds), so it is intentionally NOT changed here — deciding dedup-last
	// vs. error is a cross-backend contract change that belongs in its own PR so
	// both renderers stay byte-identical.
	//
	// Map embeds *List, so ValueOffsets is offset-aware (adds data.offset); use it
	// rather than Offsets()[row] for the same reason as writeJSON's List case.
	s, e := m.ValueOffsets(row)
	start, end := int(s), int(e)
	mapKeys := m.Keys()
	items := m.Items()
	mdt := m.DataType().(*arrow.MapType)
	keyLoc, keyNTZ := childLocation(mdt.KeyField(), loc)
	itemLoc, itemNTZ := childLocation(mdt.ItemField(), loc)
	b.WriteByte('{')
	for i := start; i < end; i++ {
		if i > start {
			b.WriteByte(',')
		}
		// JSON object keys must be strings; stringify the key value.
		kv, err := scalarForJSON(mapKeys, i, keyLoc)
		if err != nil {
			return err
		}
		if err := writeJSONKey(b, kv, keyNTZ); err != nil {
			return err
		}
		b.WriteByte(':')
		if err := writeJSON(b, items, i, itemLoc, itemNTZ, keys); err != nil {
			return err
		}
	}
	b.WriteByte('}')
	return nil
}

func writeStructJSON(b *strings.Builder, s *array.Struct, row int, loc *time.Location, keys *StructKeyCache) error {
	// Field-name keys are constant across rows; keys.keyPrefixes memoizes them per
	// result set so this per-row/per-cell path doesn't re-marshal them (a nil cache
	// recomputes inline — correct, just not memoized).
	st := s.DataType().(*arrow.StructType)
	prefixes := keys.keyPrefixes(st)
	b.WriteByte('{')
	for f := 0; f < s.NumField(); f++ {
		if f > 0 {
			b.WriteByte(',')
		}
		b.WriteString(prefixes[f]) // pre-escaped `"name":`
		// A TIMESTAMP_NTZ child (IsTimestampNTZField) may carry a physical
		// TimeZone; keep its wall clock unshifted, like the top-level NTZ column.
		fieldLoc, fieldNTZ := childLocation(st.Field(f), loc)
		if err := writeJSON(b, s.Field(f), row, fieldLoc, fieldNTZ, keys); err != nil {
			return err
		}
	}
	b.WriteByte('}')
	return nil
}

// writeJSONKey writes a value as a JSON object key (always a quoted string),
// matching the Thrift path's mapValueContainer: marshal the value the same way a
// leaf is marshaled (marshalScalar → jsonfmt.Append, so a []byte key renders as
// base64 "YWJj" and a non-finite float as "NaN" / "Infinity" / "-Infinity"),
// then quote-wrap the result if it is not already a JSON string (numbers/bools
// become "7"/"true" keys). A marshal error is returned, as Thrift does.
func writeJSONKey(b *strings.Builder, v any, ntz bool) error {
	if date, ok := v.(jsonDate); ok {
		var scratch [32]byte
		b.Write(temporalfmt.AppendDate(scratch[:0], time.Time(date)))
		return nil
	}
	// Temporal keys use the same text as leaves, not RFC3339.
	if timestamp, ok := v.(time.Time); ok {
		if ntz {
			return writeScalarJSON(b, v, ntz)
		}
		kb, _ := json.Marshal(timestamp.String())
		b.Write(kb)
		return nil
	}
	var scratch [32]byte
	kb, err := jsonfmt.Append(scratch[:0], v)
	if err != nil {
		return err
	}
	if len(kb) > 0 && kb[0] == '"' {
		b.Write(kb) // already a JSON string (string / []byte / non-finite float)
		return nil
	}
	b.WriteByte('"')
	b.Write(kb)
	b.WriteByte('"')
	return nil
}

// writeScalarJSON writes a scalar leaf, mirroring the Thrift marshalScalar: a
// time.Time becomes a quoted .String() without a zone for NTZ leaves.
func writeScalarJSON(b *strings.Builder, v any, ntz bool) error {
	if v == nil {
		b.WriteString("null")
		return nil
	}
	if t, ok := v.(time.Time); ok {
		if ntz {
			var scratch [64]byte
			b.Write(temporalfmt.AppendNTZ(scratch[:0], t))
			return nil
		}
		b.WriteByte('"')
		b.WriteString(t.String())
		b.WriteByte('"')
		return nil
	}
	var scratch [32]byte
	vb, err := jsonfmt.Append(scratch[:0], v)
	if err != nil {
		return err
	}
	b.Write(vb)
	return nil
}

type jsonDate time.Time

// scalarForJSON converts nested scalar values and map keys. TIME uses clock-only
// text; decimals use ScanCell's exact-string path, never a lossy float64.
func scalarForJSON(col arrow.Array, row int, loc *time.Location) (any, error) {
	if col.IsNull(row) {
		return nil, nil
	}
	// JSON rendering consumes these strings before the Arrow batch is released.
	switch c := col.(type) {
	case *array.String:
		return c.Value(row), nil
	case *array.LargeString:
		return c.Value(row), nil
	case *array.Date32:
		return jsonDate(c.Value(row).ToTime()), nil
	case *array.Date64:
		return jsonDate(c.Value(row).ToTime()), nil
	case *array.Time32:
		return timeOfDay(int64(c.Value(row)), c.DataType().(*arrow.Time32Type).Unit).Format("15:04:05.999999999"), nil
	case *array.Time64:
		return timeOfDay(int64(c.Value(row)), c.DataType().(*arrow.Time64Type).Unit).Format("15:04:05.999999999"), nil
	}
	// scanCell, not ScanCell: keyLoc already came from childLocation on the key
	// Field, so the field-less zone-less fallback must not override it.
	return scanCell(col, row, loc, nil, ScanOptions{})
}
