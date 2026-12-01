// Package temporalfmt shares nested DATE and TIMESTAMP_NTZ JSON text between
// the Thrift and kernel result paths.
package temporalfmt

import "time"

// AppendDate appends t's UTC calendar date as a quoted JSON string.
func AppendDate(dst []byte, t time.Time) []byte {
	dst = append(dst, '"')
	dst = t.UTC().AppendFormat(dst, "2006-01-02")
	return append(dst, '"')
}

// AppendNTZ appends t's UTC wall-clock timestamp as a quoted JSON string.
func AppendNTZ(dst []byte, t time.Time) []byte {
	dst = append(dst, '"')
	dst = t.UTC().AppendFormat(dst, "2006-01-02 15:04:05.999999999")
	return append(dst, '"')
}
