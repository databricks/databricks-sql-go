package dbsql

import (
	"fmt"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth/pat"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOOpenConnector(t *testing.T) {
	t.Run("Should work with valid dsn", func(t *testing.T) {
		host := "databricks-host"
		port := 443
		accessToken := "token"
		httpPath := "http-path"
		expectedUserConfig := config.UserConfig{
			Host:          host,
			Port:          port,
			Protocol:      "https",
			AccessToken:   accessToken,
			HTTPPath:      "/" + httpPath,
			Authenticator: &pat.PATAuth{AccessToken: accessToken},
		}
		expectedCfg := config.WithDefaults()
		expectedCfg.UserConfig = expectedUserConfig.WithDefaults()
		expectedCfg.DriverVersion = DriverVersion
		d := &databricksDriver{}
		c, err := d.OpenConnector(fmt.Sprintf("token:%s@%s:%d/%s", accessToken, host, port, httpPath))
		require.NoError(t, err)
		coni, ok := c.(*connector)
		require.True(t, ok)
		assert.Equal(t, expectedCfg, coni.cfg)
		assert.NotNil(t, coni.client)
	})

	t.Run("Should reject a timeout that overflows time.Duration", func(t *testing.T) {
		d := &databricksDriver{}
		// 32-bit platforms reject this value in strconv.Atoi, before the range check.
		_, err := d.OpenConnector("token:token@databricks-host:443/http-path?timeout=9223372037")
		require.Error(t, err)
		assert.ErrorIs(t, err, dbsqlerr.RequestError)
		assert.ErrorContains(t, err, "param timeout with value 9223372037")

		c, err := d.OpenConnector("token:token@databricks-host:443/http-path?timeout=-1")
		require.NoError(t, err)
		assert.Equal(t, -time.Second, c.(*connector).cfg.QueryTimeout)
	})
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
