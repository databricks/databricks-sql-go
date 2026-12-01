package arrowbased

import (
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/databricks/databricks-sql-go/v2/internal/arrowscan"
	"github.com/databricks/databricks-sql-go/v2/internal/decimalfmt"
	"github.com/databricks/databricks-sql-go/v2/internal/jsonfmt"
	"github.com/databricks/databricks-sql-go/v2/internal/rows/rowscanner"
	"github.com/databricks/databricks-sql-go/v2/internal/temporalfmt"
	dbsqllog "github.com/databricks/databricks-sql-go/v2/logger"
	"github.com/pkg/errors"
)

// Abstraction for holding the values for a set of rows
type RowValues interface {
	rowscanner.Delimiter
	Close()
	NColumns() int
	SetColumnValues(columnIndex int, values arrow.ArrayData) error
	IsNull(columnIndex int, rowNumber int64) bool
	Value(columnIndex int, rowNumber int64) (any, error)
	// DecimalStringValue returns a native-Arrow DECIMAL column value as a
	// lossless, scale-applied string. ok is false when the column is not backed
	// by a decimal128 holder, in which case the caller should fall back to
	// Value. Used only for top-level DECIMAL columns when native decimal is
	// enabled; see databricks/databricks-sql-go#274.
	DecimalStringValue(columnIndex int, rowNumber int64) (value string, ok bool)
	SetDelimiter(d rowscanner.Delimiter)
}

func NewRowValues(d rowscanner.Delimiter, holders []columnValues) RowValues {
	return &rowValues{Delimiter: d, columnValueHolders: holders}
}

type rowValues struct {
	rowscanner.Delimiter
	columnValueHolders []columnValues
}

var _ RowValues = (*rowValues)(nil)

func (rv *rowValues) Close() {
	// release any retained arrow arrays
	for i := range rv.columnValueHolders {
		if rv.columnValueHolders[i] != nil {
			rv.columnValueHolders[i].Release()
		}
	}
}

func (rv *rowValues) SetColumnValues(columnIndex int, values arrow.ArrayData) error {
	var err error
	if columnIndex < len(rv.columnValueHolders) && rv.columnValueHolders[columnIndex] != nil {
		rv.columnValueHolders[columnIndex].Release()
		err = rv.columnValueHolders[columnIndex].SetValueArray(values)
	}
	return err
}

func (rv *rowValues) IsNull(columnIndex int, rowNumber int64) bool {
	b := true
	if columnIndex < len(rv.columnValueHolders) {
		b = rv.columnValueHolders[columnIndex].IsNull(int(rowNumber - rv.Start()))
	}
	return b
}

func (rv *rowValues) Value(columnIndex int, rowNumber int64) (any, error) {
	var err error
	var value any
	if columnIndex < len(rv.columnValueHolders) {
		value, err = rv.columnValueHolders[columnIndex].Value(int(rowNumber - rv.Start()))
	}
	return value, err
}

func (rv *rowValues) DecimalStringValue(columnIndex int, rowNumber int64) (string, bool) {
	if columnIndex < len(rv.columnValueHolders) {
		if d, ok := rv.columnValueHolders[columnIndex].(*decimal128Container); ok {
			return d.ValueString(int(rowNumber - rv.Start())), true
		}
	}
	return "", false
}

func (rv *rowValues) NColumns() int { return len(rv.columnValueHolders) }

func (rv *rowValues) SetDelimiter(d rowscanner.Delimiter) { rv.Delimiter = d }

type valueContainerMaker interface {
	makeColumnValuesContainers(ars *arrowRowScanner, d rowscanner.Delimiter) error
}

// columnValues is the interface for accessing the values for a column
type columnValues interface {
	Value(int) (any, error)
	IsNull(int) bool
	Release()
	SetValueArray(colData arrow.ArrayData) error
}

// a type constraint for the simple value types which can be handled by the generic
// implementation of columnValues
type valueTypes interface {
	bool |
		int8 |
		int16 |
		int32 |
		int64 |
		float32 |
		float64 |
		string |
		[]byte
}

// a type constraint for the arrow array types which can be handled by the generic
// implementation of columnValues
type arrowArrayTypes interface {
	*array.Boolean |
		*array.Int8 |
		*array.Int16 |
		*array.Int32 |
		*array.Int64 |
		*array.Float32 |
		*array.Float64 |
		*array.String |
		*array.Binary
}

// type constraint for wrapping arrow arrays
type columnValuesHolder[T valueTypes] interface {
	arrowArrayTypes
	Value(int) T
	IsNull(int) bool
	Release()
}

// a generic container for the arrow arrays/value types we handle
type columnValuesTyped[ValueHolderType columnValuesHolder[ValueType], ValueType valueTypes] struct {
	holder ValueHolderType
	foo    ValueType
}

// return the value for the specified row
func (cv *columnValuesTyped[X, T]) Value(rowNum int) (any, error) {
	return cv.holder.Value(rowNum), nil
}

// return true if the value at rowNum is null
func (cv *columnValuesTyped[X, T]) IsNull(rowNum int) bool {
	return cv.holder.IsNull(rowNum)
}

// release the the contained arrow array
func (cv *columnValuesTyped[X, T]) Release() {
	if cv.holder != nil {
		cv.holder.Release()
	}
}

func (cv *columnValuesTyped[X, T]) SetValueArray(colData arrow.ArrayData) error {
	var colValsHolder columnValues = cv
	switch t := any(cv.foo).(type) {
	case bool:
		colValsHolder.(*columnValuesTyped[*array.Boolean, bool]).holder = array.NewBooleanData(colData)

	case int8:
		colValsHolder.(*columnValuesTyped[*array.Int8, int8]).holder = array.NewInt8Data(colData)

	case int16:
		colValsHolder.(*columnValuesTyped[*array.Int16, int16]).holder = array.NewInt16Data(colData)

	case int32:
		colValsHolder.(*columnValuesTyped[*array.Int32, int32]).holder = array.NewInt32Data(colData)

	case int64:
		colValsHolder.(*columnValuesTyped[*array.Int64, int64]).holder = array.NewInt64Data(colData)

	case float32:
		colValsHolder.(*columnValuesTyped[*array.Float32, float32]).holder = array.NewFloat32Data(colData)

	case float64:
		colValsHolder.(*columnValuesTyped[*array.Float64, float64]).holder = array.NewFloat64Data(colData)

	case string:
		colValsHolder.(*columnValuesTyped[*array.String, string]).holder = array.NewStringData(colData)

	case []byte:
		colValsHolder.(*columnValuesTyped[*array.Binary, []byte]).holder = array.NewBinaryData(colData)

	default:
		return errors.New(errArrowRowsUnhandledArrowType(t))
	}

	return nil
}

// ensure the columnValuesTyped implements columnValues
var _ columnValues = (*columnValuesTyped[*array.Int16, int16])(nil)

type listValueContainer struct {
	scratch       []byte
	listArray     array.ListLike
	values        columnValues
	complexValue  bool
	listArrayType *arrow.ListType
}

var _ columnValues = (*listValueContainer)(nil)

type complexValueAppender interface {
	appendValue([]byte, int) ([]byte, error)
}

// maxRetainedScratch bounds the render buffer a container keeps between values.
const maxRetainedScratch = 64 << 10

func renderComplexValue(container complexValueAppender, scratch *[]byte, row int) (any, error) {
	value, err := container.appendValue((*scratch)[:0], row)
	if err != nil {
		return nil, err
	}
	if cap(value) <= maxRetainedScratch {
		*scratch = value
	}
	return string(value), nil
}

func appendColumnValue(dst []byte, holder columnValues, complex bool, row int) ([]byte, error) {
	if holder.IsNull(row) {
		return append(dst, "null"...), nil
	}
	if complex {
		return holder.(complexValueAppender).appendValue(dst, row)
	}
	if date, ok := holder.(*dateValueContainer); ok {
		return appendDate(dst, date, row), nil
	}
	value, err := holder.Value(row)
	if err != nil {
		return nil, err
	}
	return marshalScalar(dst, holder, row, value)
}

func appendDate(dst []byte, date *dateValueContainer, row int) []byte {
	return temporalfmt.AppendDate(dst, date.dateArray.Value(row).ToTime())
}

func (lvc *listValueContainer) Value(i int) (any, error) {
	if i < lvc.listArray.Len() {
		return renderComplexValue(lvc, &lvc.scratch, i)
	}
	return nil, nil
}

func (lvc *listValueContainer) appendValue(dst []byte, row int) ([]byte, error) {
	dst = append(dst, '[')
	start, end := lvc.listArray.ValueOffsets(row)
	for index := start; index < end; index++ {
		if index > start {
			dst = append(dst, ',')
		}
		var err error
		dst, err = appendColumnValue(dst, lvc.values, lvc.complexValue, int(index))
		if err != nil {
			return nil, err
		}
	}
	return append(dst, ']'), nil
}

func (lvc *listValueContainer) IsNull(i int) bool {
	return lvc.listArray.IsNull(i)
}

func (lvc *listValueContainer) Release() {
	lvc.scratch = nil
	if lvc.listArray != nil {
		lvc.listArray.Release()
	}

	if lvc.values != nil {
		lvc.values.Release()
	}
}

func (lvc *listValueContainer) SetValueArray(colData arrow.ArrayData) error {
	lvc.scratch = nil
	lvc.listArray = array.NewListData(colData)
	lvs := lvc.listArray.ListValues()
	err := lvc.values.SetValueArray(lvs.Data())

	return err
}

type mapValueContainer struct {
	scratch      []byte
	mapArray     *array.Map
	keys         columnValues
	values       columnValues
	complexKey   bool
	complexValue bool
	mapArrayType *arrow.MapType
}

var _ columnValues = (*mapValueContainer)(nil)

func (mvc *mapValueContainer) Value(i int) (any, error) {
	if i < mvc.mapArray.Len() {
		return renderComplexValue(mvc, &mvc.scratch, i)
	}
	return nil, nil
}

func (mvc *mapValueContainer) appendValue(dst []byte, row int) ([]byte, error) {
	dst = append(dst, '{')
	start, end := mvc.mapArray.ValueOffsets(row)
	var keyScratch [64]byte
	for index := start; index < end; index++ {
		if index > start {
			dst = append(dst, ',')
		}
		var err error
		if mvc.complexKey {
			// Render the key in place, then quote it as marshalScalar quotes a string.
			mark := len(dst)
			if dst, err = mvc.keys.(complexValueAppender).appendValue(dst, int(index)); err != nil {
				return nil, err
			}
			if dst, err = jsonfmt.Append(dst[:mark], string(dst[mark:])); err != nil {
				return nil, err
			}
		} else if date, ok := mvc.keys.(*dateValueContainer); ok {
			dst = appendDate(dst, date, int(index))
		} else {
			var value any
			if value, err = mvc.keys.Value(int(index)); err != nil {
				return nil, err
			}
			var key []byte
			if key, err = marshalScalar(keyScratch[:0], mvc.keys, int(index), value); err != nil {
				return nil, err
			}
			quoted := len(key) > 0 && key[0] == '"'
			if !quoted {
				dst = append(dst, '"')
			}
			dst = append(dst, key...)
			if !quoted {
				dst = append(dst, '"')
			}
		}
		dst = append(dst, ':')
		dst, err = appendColumnValue(dst, mvc.values, mvc.complexValue, int(index))
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func (mvc *mapValueContainer) IsNull(i int) bool {
	return mvc.mapArray.IsNull(i)
}

func (mvc *mapValueContainer) Release() {
	mvc.scratch = nil
	if mvc.mapArray != nil {
		mvc.mapArray.Release()
	}

	if mvc.values != nil {
		mvc.values.Release()
	}

	if mvc.keys != nil {
		mvc.keys.Release()
	}
}

func (mvc *mapValueContainer) SetValueArray(colData arrow.ArrayData) error {
	mvc.scratch = nil
	_, mvc.complexKey = mvc.keys.(complexValueAppender)
	mvc.mapArray = array.NewMapData(colData)
	err := mvc.values.SetValueArray(mvc.mapArray.Items().Data())
	if err != nil {
		return err
	}
	err = mvc.keys.SetValueArray(mvc.mapArray.Keys().Data())

	return err
}

type structValueContainer struct {
	scratch         []byte
	structArray     *array.Struct
	fieldKeys       []string // precomputed JSON-escaped `"name":` prefixes, one per field
	complexValue    []bool
	fieldValues     []columnValues
	structArrayType *arrow.StructType
}

var _ columnValues = (*structValueContainer)(nil)

// Value renders the struct at row i as a JSON object string. This grammar is
// mirrored by internal/arrowscan (the kernel backend); the two must render
// byte-identically — internal/rows/arrowbased/arrowscan_parity_test.go guards it.
func (svc *structValueContainer) Value(i int) (any, error) {
	if i < svc.structArray.Len() {
		return renderComplexValue(svc, &svc.scratch, i)
	}
	return nil, nil
}

func (svc *structValueContainer) appendValue(dst []byte, row int) ([]byte, error) {
	dst = append(dst, '{')
	for index, holder := range svc.fieldValues {
		if index > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, svc.fieldKeys[index]...)
		var err error
		dst, err = appendColumnValue(dst, holder, svc.complexValue[index], row)
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func (svc *structValueContainer) IsNull(i int) bool {
	return svc.structArray.IsNull(i)
}

func (svc *structValueContainer) Release() {
	svc.scratch = nil
	if svc.structArray != nil {
		svc.structArray.Release()
	}

	for i := range svc.fieldValues {
		if svc.fieldValues[i] != nil {
			svc.fieldValues[i].Release()
		}
	}
}

func (svc *structValueContainer) SetValueArray(colData arrow.ArrayData) error {
	svc.scratch = nil
	svc.structArray = array.NewStructData(colData)
	for i := range svc.fieldValues {
		err := svc.fieldValues[i].SetValueArray(svc.structArray.Field(i).Data())
		if err != nil {
			return err
		}
	}

	return nil
}

type dateValueContainer struct {
	dateArray *array.Date32
	location  *time.Location
}

var _ columnValues = (*dateValueContainer)(nil)

func (dvc *dateValueContainer) Value(i int) (any, error) {
	d32 := dvc.dateArray.Value(i)

	val := d32.ToTime().In(dvc.location)
	return val, nil
}

func (dvc *dateValueContainer) IsNull(i int) bool {
	return dvc.dateArray.IsNull(i)
}

func (dvc *dateValueContainer) Release() {
	if dvc.dateArray != nil {
		dvc.dateArray.Release()
	}
}

func (dvc *dateValueContainer) SetValueArray(colData arrow.ArrayData) error {
	dvc.dateArray = array.NewDate32Data(colData)
	return nil
}

type timeValueContainer struct {
	timeArray arrow.Array
}

func (container *timeValueContainer) Value(row int) (any, error) {
	return arrowscan.ScanCell(container.timeArray, row, nil)
}

func (container *timeValueContainer) IsNull(row int) bool {
	return container.timeArray.IsNull(row)
}

func (container *timeValueContainer) Release() {
	if container.timeArray != nil {
		container.timeArray.Release()
	}
}

func (container *timeValueContainer) SetValueArray(data arrow.ArrayData) error {
	container.timeArray = array.MakeFromData(data)
	return nil
}

type timestampValueContainer struct {
	timeArray     *array.Timestamp
	location      *time.Location
	toTimestampFn func(arrow.Timestamp) time.Time
	// wallClock is true for a TIMESTAMP_NTZ column, as decided by
	// arrowscan.IsTimestampNTZField (logical-type metadata first, then an empty
	// Arrow TimeZone; a UTC-zoned field may still be NTZ by metadata): its
	// value is a wall clock with no zone and must be returned
	// with the exact fields the server sent, WITHOUT the session .In(location)
	// shift that is correct only for a zoned TIMESTAMP instant
	// (databricks/databricks-sql-go#506).
	wallClock bool
}

var _ columnValues = (*timestampValueContainer)(nil)

func (tvc *timestampValueContainer) Value(i int) (any, error) {
	ats := tvc.timeArray.Value(i)
	val := tvc.toTimestampFn(ats)
	if !tvc.wallClock {
		val = val.In(tvc.location)
	}

	return val, nil
}

func (tvc *timestampValueContainer) IsNull(i int) bool {
	return tvc.timeArray.IsNull(i)
}

func (tvc *timestampValueContainer) Release() {
	if tvc.timeArray != nil {
		tvc.timeArray.Release()
	}
}

func (tvc *timestampValueContainer) SetValueArray(colData arrow.ArrayData) error {
	tvc.timeArray = array.NewTimestampData(colData)
	return nil
}

type timestampStringValueContainer struct {
	timeStringArray *array.String
	location        *time.Location
	fieldName       string
	*dbsqllog.DBSQLLogger
}

var _ columnValues = (*timestampStringValueContainer)(nil)

func (tvc *timestampStringValueContainer) Value(i int) (any, error) {
	sv := tvc.timeStringArray.Value(i)
	val, err := rowscanner.HandleDateTime(sv, "TIMESTAMP", tvc.fieldName, tvc.location)
	if err != nil {
		tvc.Err(err).Msg(errArrowRowsDateTimeParse)
	}

	return val, nil
}

func (tvc *timestampStringValueContainer) IsNull(i int) bool {
	return tvc.timeStringArray.IsNull(i)
}

func (tvc *timestampStringValueContainer) Release() {
	if tvc.timeStringArray != nil {
		tvc.timeStringArray.Release()
	}
}

func (tvc *timestampStringValueContainer) SetValueArray(colData arrow.ArrayData) error {
	tvc.timeStringArray = array.NewStringData(colData)
	return nil
}

type decimal128Container struct {
	decimalArray *array.Decimal128
	scale        int32
}

var _ columnValues = (*decimal128Container)(nil)

func (tvc *decimal128Container) Value(i int) (any, error) {
	dv := tvc.decimalArray.Value(i)
	fv := dv.ToFloat64(tvc.scale)
	return fv, nil
}

// ValueString returns the decimal as a lossless, scale-applied string.
// Databricks DECIMAL values can exceed float64 precision, so a caller that
// needs the exact value (e.g. a top-level DECIMAL column scanned into
// sql.Rows) should use this instead of Value, which returns a lossy float64
// for backwards-compatible JSON rendering inside complex types.
// See databricks/databricks-sql-go#274.
func (tvc *decimal128Container) ValueString(i int) string {
	// Exact fixed-point rendering lives in internal/decimalfmt, shared with the
	// kernel backend so both paths render DECIMAL identically. See #274.
	return decimalfmt.ExactString(tvc.decimalArray.Value(i), tvc.scale)
}

func (tvc *decimal128Container) IsNull(i int) bool {
	return tvc.decimalArray.IsNull(i)
}

func (tvc *decimal128Container) Release() {
	if tvc.decimalArray != nil {
		tvc.decimalArray.Release()
	}
}

func (tvc *decimal128Container) SetValueArray(colData arrow.ArrayData) error {
	tvc.decimalArray = array.NewDecimal128Data(colData)
	return nil
}

// marshalScalar appends a non-complex nested value (a struct field, list
// element, or map value/key) to dst as its JSON fragment. TIME and NTZ use
// zone-free text; other temporal values use time.Time.String(). When the holder is a
// native decimal128, it emits the exact scale-applied decimal string as a JSON
// number literal rather than marshaling the lossy float64 returned by
// holder.Value — otherwise a DECIMAL(5,2) 19.99 would render as
// 19.990000000000002 (and high-precision decimals would be corrupted at the
// integer level). See databricks/databricks-sql-go#253 and #274.
func marshalScalar(dst []byte, holder columnValues, i int, val any) ([]byte, error) {
	if d, ok := holder.(*decimal128Container); ok {
		return append(dst, d.ValueString(i)...), nil
	}
	if t, ok := val.(time.Time); ok {
		if _, clock := holder.(*timeValueContainer); clock {
			return jsonfmt.Append(dst, t.Format("15:04:05.999999999"))
		}
		if timestamp, ok := holder.(*timestampValueContainer); ok && timestamp.wallClock {
			return temporalfmt.AppendNTZ(dst, t), nil
		}
		dst = append(dst, '"')
		dst = append(dst, t.String()...)
		return append(dst, '"'), nil
	}
	return jsonfmt.Append(dst, val)
}

var nullContainer *nullContainer_ = &nullContainer_{}

type nullContainer_ struct {
}

var _ columnValues = (*nullContainer_)(nil)

func (tvc *nullContainer_) Value(i int) (any, error) {
	return nil, nil
}

func (tvc *nullContainer_) IsNull(i int) bool {
	return true
}

func (tvc *nullContainer_) Release() {
}

func (tvc *nullContainer_) SetValueArray(colData arrow.ArrayData) error {
	return nil
}
