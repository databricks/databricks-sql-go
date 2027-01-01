package arrowscan

import (
	"database/sql"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
)

const databricksTypeNameMetadataKey = "databricks.type_name"

// ColumnTypeInfo is the per-column metadata database/sql surfaces through
// sql.ColumnType. The kernel derives it from the result's Arrow schema via
// ColumnTypeInfoFor — the mapping the value scanner and type reporter share, kept
// byte-identical to the Thrift backend (guarded by the coltype parity tests).
type ColumnTypeInfo struct {
	// DatabaseTypeName is the Databricks type name (e.g. "BIGINT", "DECIMAL"),
	// matching the Thrift path; "" for a type with no Databricks name.
	DatabaseTypeName string
	// ScanType is the Go type database/sql recommends scanning the column into,
	// matching the Thrift path.
	ScanType reflect.Type
	// Length / HasLength report a variable-length column's unbounded length
	// (math.MaxInt64), matching Thrift; fixed-width types report (0, false).
	Length    int64
	HasLength bool
	// Precision / Scale report a DECIMAL column's declared qualifiers.
	Precision         int64
	Scale             int64
	HasPrecisionScale bool
}

// Scan types, matching the Thrift path's vars in internal/rows/rows.go so both
// backends recommend the identical Go destination type per column.
var (
	scanTypeBool     = reflect.TypeOf(true)
	scanTypeInt8     = reflect.TypeOf(int8(0))
	scanTypeInt16    = reflect.TypeOf(int16(0))
	scanTypeInt32    = reflect.TypeOf(int32(0))
	scanTypeInt64    = reflect.TypeOf(int64(0))
	scanTypeFloat32  = reflect.TypeOf(float32(0))
	scanTypeFloat64  = reflect.TypeOf(float64(0))
	scanTypeString   = reflect.TypeOf("")
	scanTypeDateTime = reflect.TypeOf(time.Time{})
	scanTypeTime     = reflect.TypeOf(timeOfDayValue(0, arrow.Nanosecond))
	scanTypeRawBytes = reflect.TypeOf(sql.RawBytes{})
	scanTypeUnknown  = reflect.TypeOf(new(any)) // *interface{}, as on the Thrift path
)

// ColumnTypeInfoFor maps an Arrow column type to the metadata database/sql
// exposes, matching the Thrift backend for every Databricks type. The Arrow types
// here are exactly those ScanCellCached scans, so a column's reported type and its
// scanned value stay in lockstep.
func ColumnTypeInfoFor(dt arrow.DataType) ColumnTypeInfo {
	switch dt.ID() {
	case arrow.BOOL:
		return ColumnTypeInfo{DatabaseTypeName: "BOOLEAN", ScanType: scanTypeBool}
	case arrow.INT8:
		return ColumnTypeInfo{DatabaseTypeName: "TINYINT", ScanType: scanTypeInt8}
	case arrow.INT16:
		return ColumnTypeInfo{DatabaseTypeName: "SMALLINT", ScanType: scanTypeInt16}
	case arrow.INT32:
		return ColumnTypeInfo{DatabaseTypeName: "INT", ScanType: scanTypeInt32}
	case arrow.INT64:
		return ColumnTypeInfo{DatabaseTypeName: "BIGINT", ScanType: scanTypeInt64}
	case arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
		// Databricks SQL has no unsigned types; defensive arm matching ScanCellCached,
		// which widens unsigned ints to int64 (driver.Value has no uint64).
		return ColumnTypeInfo{DatabaseTypeName: "BIGINT", ScanType: scanTypeInt64}
	case arrow.FLOAT32:
		return ColumnTypeInfo{DatabaseTypeName: "FLOAT", ScanType: scanTypeFloat32}
	case arrow.FLOAT64:
		return ColumnTypeInfo{DatabaseTypeName: "DOUBLE", ScanType: scanTypeFloat64}
	case arrow.STRING, arrow.LARGE_STRING:
		// ColumnTypeInfoForField uses field metadata to distinguish VARIANT and
		// geospatial SQL names from physical Arrow strings on both backends.
		return varLen("STRING", scanTypeString)
	case arrow.BINARY:
		return varLen("BINARY", scanTypeRawBytes)
	case arrow.DATE32, arrow.DATE64:
		return ColumnTypeInfo{DatabaseTypeName: "DATE", ScanType: scanTypeDateTime}
	case arrow.TIME32, arrow.TIME64:
		return ColumnTypeInfo{DatabaseTypeName: "TIME", ScanType: scanTypeTime}
	case arrow.TIMESTAMP:
		// TIMESTAMP and TIMESTAMP_NTZ both arrive as Arrow timestamp[us]. NTZ is
		// decided by IsTimestampNTZField: the field's logical-type metadata first
		// (which may mark a UTC-zoned field as NTZ, as the kernel does), then an
		// empty TimeZone as the fallback. The database/sql type name must reflect
		// that distinction so a wall clock is not mistaken for an instant
		// (databricks/databricks-sql-go#506). Only the DataType is available here,
		// so with no field metadata this resolves via the empty-TimeZone fallback.
		return timestampColumnTypeInfo(arrow.Field{Type: dt})
	case arrow.DECIMAL128:
		// Match Thrift's sql.RawBytes scan type even though the kernel renders the
		// value as an exact string — both convert cleanly to a caller's *string/*[]byte.
		// Under WithKernelDecimalAsFloat the value is a float64 instead of a string;
		// the scan type stays RawBytes, a deliberate Thrift-matching exception to the
		// scan-type/value lockstep (Thrift does the same under UseArrowNativeDecimal).
		decimalType := dt.(*arrow.Decimal128Type)
		return ColumnTypeInfo{
			DatabaseTypeName:  "DECIMAL",
			ScanType:          scanTypeRawBytes,
			Precision:         int64(decimalType.Precision),
			Scale:             int64(decimalType.Scale),
			HasPrecisionScale: true,
		}
	case arrow.LIST, arrow.LARGE_LIST, arrow.FIXED_SIZE_LIST:
		return varLen("ARRAY", scanTypeRawBytes)
	case arrow.MAP:
		return varLen("MAP", scanTypeRawBytes)
	case arrow.STRUCT:
		return varLen("STRUCT", scanTypeRawBytes)
	case arrow.DURATION, arrow.INTERVAL_DAY_TIME:
		// INTERVAL DAY TO SECOND: Thrift's prod default pre-formats intervals to text
		// and declares STRING_TYPE (verified live), so match STRING; the kernel returns
		// it as either arrow.DURATION or arrow.INTERVAL_DAY_TIME, both formatted Go-side
		// to the identical string (see ScanCellCached). Without INTERVAL_DAY_TIME here
		// its metadata fell through to the default ""/interface{} (comparator diff).
		return varLen("STRING", scanTypeString)
	case arrow.INTERVAL_MONTHS:
		// INTERVAL YEAR TO MONTH — same server-config reasoning as arrow.DURATION.
		return varLen("STRING", scanTypeString)
	case arrow.NULL:
		// VOID/NULL columns: the server stringifies them over Thrift (verified live:
		// even bare SELECT NULL reports STRING), same as intervals — so match STRING.
		return varLen("STRING", scanTypeString)
	default:
		// A type ScanCellCached does not handle: report the Thrift default scan type
		// (*interface{}) and no database name, rather than inventing one.
		return ColumnTypeInfo{DatabaseTypeName: "", ScanType: scanTypeUnknown}
	}
}

// LogicalGeospatialType returns the top-level Databricks geospatial SQL name,
// including its declared SRID, from Spark:DataType:SqlName. Thrift sends only
// that key, and the kernel copies the manifest's type_text into it, so both
// backends report the same name. The value is UTF-8 in string mode and a struct
// in binary mode, so DataType alone cannot preserve this database type name.
func LogicalGeospatialType(field arrow.Field) (string, bool) {
	name, _ := field.Metadata.GetValue(sparkSQLNameMetadataKey)
	name = strings.TrimSpace(name)
	family, _, _ := strings.Cut(name, "(")
	if strings.EqualFold(family, "GEOMETRY") || strings.EqualFold(family, "GEOGRAPHY") {
		return strings.ToUpper(name), true
	}
	return "", false
}

// IsBinaryGeospatialField reports whether field is a logical top-level
// GEOMETRY / GEOGRAPHY using the kernel's struct representation. The scanner
// performs the detailed child-shape validation when it reads a non-null value.
func IsBinaryGeospatialField(field arrow.Field) bool {
	if field.Type == nil || field.Type.ID() != arrow.STRUCT {
		return false
	}
	name, _ := field.Metadata.GetValue(databricksTypeNameMetadataKey)
	name = strings.TrimSpace(name)
	return strings.EqualFold(name, "GEOMETRY") || strings.EqualFold(name, "GEOGRAPHY")
}

// ColumnTypeInfoForField preserves logical time, timestamp, VARIANT and geospatial
// types that the kernel's physical Arrow representation alone cannot distinguish.
func ColumnTypeInfoForField(field arrow.Field) ColumnTypeInfo {
	if field.Type != nil && field.Type.ID() == arrow.TIMESTAMP {
		return timestampColumnTypeInfo(field)
	}
	if field.Type != nil && (field.Type.ID() == arrow.STRING || field.Type.ID() == arrow.LARGE_STRING) {
		switch strings.ToUpper(logicalTypeName(field)) {
		case "TIME", "TIME(0)", "TIME(1)", "TIME(2)", "TIME(3)", "TIME(4)", "TIME(5)", "TIME(6)":
			return ColumnTypeInfoFor(arrow.FixedWidthTypes.Time64ns)
		}
	}
	if IsVariantField(field) {
		// Only the name changes: the value is scanned as the same string.
		info := ColumnTypeInfoFor(field.Type)
		info.DatabaseTypeName = "VARIANT"
		return info
	}
	name, geospatial := LogicalGeospatialType(field)
	if !geospatial {
		return ColumnTypeInfoFor(field.Type)
	}
	if field.Type.ID() == arrow.STRUCT {
		return varLen(name, scanTypeRawBytes)
	}
	if field.Type.ID() == arrow.STRING || field.Type.ID() == arrow.LARGE_STRING {
		return varLen(name, scanTypeString)
	}
	info := ColumnTypeInfoFor(field.Type)
	info.DatabaseTypeName = name
	return info
}

// sparkSQLNameMetadataKey is the Arrow field-metadata key the Thrift server sets
// on its serialized result schema with the Spark SQL type name (e.g.
// "TIMESTAMP_NTZ"). The kernel copies it too.
const sparkSQLNameMetadataKey = "Spark:DataType:SqlName"

// IsTimestampNTZField reports whether field is an Arrow timestamp carrying a
// TIMESTAMP_NTZ wall clock. Every backend uses this one check, for both the
// reported type name and value handling, so the two always agree.
//
// Explicit logical-type metadata wins: databricks.type_name (kernel) first, then
// Spark:DataType:SqlName (Thrift server schema; the kernel copies it). Metadata
// is authoritative because the kernel may give an NTZ field a physical TimeZone
// such as "UTC". Without either key, a zone-less timestamp (empty TimeZone) is
// treated as NTZ and a zoned one as TIMESTAMP.
func IsTimestampNTZField(field arrow.Field) bool {
	ts, ok := field.Type.(*arrow.TimestampType)
	if !ok {
		return false
	}
	if name := logicalTypeName(field); name != "" {
		return strings.EqualFold(name, "TIMESTAMP_NTZ")
	}
	return ts.TimeZone == ""
}

// logicalTypeName returns the trimmed value of the first non-blank logical type key
// (databricks.type_name, then Spark:DataType:SqlName), or "" when neither is set.
// Callers that switch on a logical type name share this so the precedence is defined once.
func logicalTypeName(field arrow.Field) string {
	for _, key := range [...]string{databricksTypeNameMetadataKey, sparkSQLNameMetadataKey} {
		if name, ok := field.Metadata.GetValue(key); ok && strings.TrimSpace(name) != "" {
			return strings.TrimSpace(name)
		}
	}
	return ""
}

// childLocation returns the location and NTZ identity of a nested child field.
// A TIMESTAMP_NTZ child (see IsTimestampNTZField) is a wall clock and must
// not be shifted into the session location, so it renders in UTC (the stored
// wall clock); every other child inherits loc.
func childLocation(field arrow.Field, loc *time.Location) (*time.Location, bool) {
	if IsTimestampNTZField(field) {
		return time.UTC, true
	}
	return loc, false
}

// timestampColumnTypeInfo reports TIMESTAMP_NTZ or TIMESTAMP for an Arrow
// timestamp field, using the same IsTimestampNTZField check as value scanning.
func timestampColumnTypeInfo(field arrow.Field) ColumnTypeInfo {
	if IsTimestampNTZField(field) {
		return ColumnTypeInfo{DatabaseTypeName: "TIMESTAMP_NTZ", ScanType: scanTypeDateTime}
	}
	return ColumnTypeInfo{DatabaseTypeName: "TIMESTAMP", ScanType: scanTypeDateTime}
}

// IsVariantField reports whether field is a top-level VARIANT column. The server sends
// VARIANT as a string field whose logical type name is in field metadata, so the
// physical type alone cannot tell it from STRING. Only string physical types qualify,
// so a reported VARIANT name never describes a value the scanner would not produce.
// The logical type name decides, as in IsTimestampNTZField.
func IsVariantField(field arrow.Field) bool {
	if field.Type == nil {
		return false
	}
	if id := field.Type.ID(); id != arrow.STRING && id != arrow.LARGE_STRING {
		return false
	}
	return strings.EqualFold(logicalTypeName(field), "VARIANT")
}

// varLen builds a ColumnTypeInfo for a variable-length type, reporting the
// unbounded length (math.MaxInt64) the Thrift path uses for such columns.
func varLen(name string, scan reflect.Type) ColumnTypeInfo {
	return ColumnTypeInfo{DatabaseTypeName: name, ScanType: scan, Length: math.MaxInt64, HasLength: true}
}
