package dbsql

import (
	"database/sql/driver"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExplicitTypeParameterValues(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	text, number := "x", 5

	for _, tc := range []struct {
		param Parameter
		typ   string
		value string
	}{
		{Parameter{Type: SqlDate, Value: ts}, "DATE", "2026-01-02"},
		{Parameter{Type: SqlDate, Value: &ts}, "DATE", "2026-01-02"},
		{Parameter{Type: SqlTimestamp, Value: ts}, "TIMESTAMP", "2026-01-02T03:04:05.000006Z"},
		{Parameter{Type: SqlString, Value: &text}, "STRING", "x"},
		{Parameter{Type: SqlInteger, Value: &number}, "INTEGER", "5"},
	} {
		got, err := convertNamedValuesToParams([]driver.NamedValue{{Ordinal: 1, Value: tc.param}})
		require.NoError(t, err)
		require.NotNil(t, got[0].Value)
		assert.Equal(t, tc.typ, got[0].Type)
		assert.Equal(t, tc.value, *got[0].Value)
	}

	var nilText *string
	got, err := convertNamedValuesToParams([]driver.NamedValue{{Ordinal: 1, Value: Parameter{Type: SqlString, Value: nilText}}})
	require.NoError(t, err)
	assert.Equal(t, "VOID", got[0].Type)
	assert.Nil(t, got[0].Value)
}
