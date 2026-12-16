package dbsql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLz4CompressionOptions(t *testing.T) {
	for _, test := range []struct {
		name    string
		options []ConnOption
		want    bool
	}{
		{name: "default"},
		{name: "enabled", options: []ConnOption{WithLz4Compression(true)}, want: true},
		{name: "disabled", options: []ConnOption{WithLz4Compression(true), WithLz4Compression(false)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			conn, err := NewConnector(test.options...)
			require.NoError(t, err)
			cfg := conn.(*connector).cfg
			require.Equal(t, test.want, cfg.UseLz4Compression)
			require.Equal(t, test.want, cfg.DeepCopy().UseLz4Compression)
		})
	}
}

func TestLz4CompressionDSN(t *testing.T) {
	for _, test := range []struct {
		query string
		want  bool
	}{
		{"", false},
		{"&useLz4Compression=true", true},
		{"&useLz4Compression=false", false},
		{"&useLz4Compression=", false},
		{"&useLz4Compression=1", true},
	} {
		t.Run(test.query, func(t *testing.T) {
			conn, err := (&databricksDriver{}).OpenConnector("token:test-token@example.com:443/sql/1.0/warehouses/test?ansi_mode=true" + test.query)
			require.NoError(t, err)
			cfg := conn.(*connector).cfg
			require.Equal(t, test.want, cfg.UseLz4Compression)
			require.Equal(t, test.want, cfg.DeepCopy().UseLz4Compression)
			require.NotContains(t, cfg.SessionParams, "useLz4Compression")
			require.Equal(t, "true", cfg.SessionParams["ansi_mode"])
		})
	}
	_, err := (&databricksDriver{}).OpenConnector("token:test-token@example.com:443/sql/1.0/warehouses/test?useLz4Compression=invalid")
	require.ErrorContains(t, err, "useLz4Compression")
}
