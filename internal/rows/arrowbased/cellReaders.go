package arrowbased

import (
	"errors"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
)

type columnReader func(int) (any, error)

var errNativeInterval = errors.New("unsupported native interval")

// arrays must be the arrays assigned to the holders by setRecord: the bitmap
// shortcut must read validity from the same data as the value reader.
// Known holders trust a zero null count without reading the bitmap.
func (rv *rowValues) bindReaders(columns []colInfo, cfg config.ArrowConfig, arrays []arrow.Array) {
	if len(rv.readers) != len(rv.columnValueHolders) {
		rv.readers = make([]columnReader, len(rv.columnValueHolders))
	}
	for column, holder := range rv.columnValueHolders {
		if holder == nil {
			rv.readers = nil
			return
		}
		read, topLevelValidity := scalarColumnReader(holder)
		var values arrow.Array
		if column < len(arrays) {
			values = arrays[column]
		}
		if cfg.UseArrowNativeDecimal && columns[column].dbType == cli_service.TTypeId_DECIMAL_TYPE {
			if decimal, ok := holder.(*decimal128Container); ok {
				read = func(row int) (any, error) { return decimal.ValueString(row), nil }
			}
		}
		if cfg.UseArrowNativeIntervalTypes && isIntervalType(columns[column].dbType) {
			read = func(int) (any, error) { return nil, errNativeInterval }
		}
		var bitmap []byte
		if topLevelValidity && values != nil && values.Data().NullN() != 0 {
			bitmap = values.NullBitmapBytes()
		}
		// Only known holders use the top-level bitmap; other holders own
		// their NULL semantics. NullN may infer unknown counts only with a bitmap.
		switch {
		case !topLevelValidity || values == nil || values.Data().NullN() != 0 && len(bitmap) == 0:
			rv.readers[column] = func(row int) (any, error) {
				if holder.IsNull(row) {
					return nil, nil
				}
				return read(row)
			}
		case values.Data().NullN() == 0 || values.NullN() == 0:
			rv.readers[column] = read
		default:
			offset := values.Data().Offset()
			rv.readers[column] = func(row int) (any, error) {
				if bitutil.BitIsNotSet(bitmap, offset+row) {
					return nil, nil
				}
				return read(row)
			}
		}
	}
}

// Concrete reads avoid generic/interface dispatch (catalog benchmark: 24.8 to 14.0 ns/cell).
func scalarColumnReader(holder columnValues) (columnReader, bool) {
	switch column := holder.(type) {
	case *columnValuesTyped[*array.Boolean, bool]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Int8, int8]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Int16, int16]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Int32, int32]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Int64, int64]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Float32, float32]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Float64, float64]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.String, string]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *columnValuesTyped[*array.Binary, []byte]:
		values := column.holder
		return func(row int) (any, error) { return values.Value(row), nil }, true
	case *listValueContainer, *mapValueContainer, *structValueContainer,
		*dateValueContainer, *timeValueContainer, *timestampValueContainer,
		*timestampStringValueContainer, *decimal128Container:
		return holder.Value, true
	default:
		return holder.Value, false
	}
}
