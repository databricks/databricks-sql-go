package dbsql

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/databricks/databricks-sql-go/v2/driverctx"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	thriftbackend "github.com/databricks/databricks-sql-go/v2/internal/backend/thrift"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
	"github.com/databricks/databricks-sql-go/v2/internal/client"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/databricks/databricks-sql-go/v2/logger"
	dbsqlrows "github.com/databricks/databricks-sql-go/v2/rows"
	"github.com/databricks/databricks-sql-go/v2/telemetry"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestE2EComplexRendering(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	connector, err := NewConnector(WithServerHostname(host), WithHTTPPath(httpPath), WithAccessToken(token))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	result, err := db.QueryContext(ctx, `SELECT
		transform(sequence(0, 1535), x -> CAST(x AS DOUBLE) / 7 - 0.5D),
		map(1, array(1.25D, NULL), 2, array()),
		named_struct('items', array(named_struct('id', 1, 'text', 'a"<>&')),
		             'lookup', map('key', array(1, NULL, 3)))`)
	require.NoError(t, err)
	defer func() { require.NoError(t, result.Close()) }()
	require.True(t, result.Next(), "%v", result.Err())
	var wide, mapping, nested string
	require.NoError(t, result.Scan(&wide, &mapping, &nested))
	values := make([]float64, 1536)
	for index := range values {
		values[index] = float64(index)/7 - 0.5
	}
	expected, err := json.Marshal(values)
	require.NoError(t, err)
	require.Equal(t, string(expected), wide)
	require.Equal(t, `{"1":[1.25,null],"2":[]}`, mapping)
	require.Equal(t, `{"items":[{"id":1,"text":"a\"\u003c\u003e\u0026"}],"lookup":{"key":[1,null,3]}}`, nested)
	require.False(t, result.Next())
	require.NoError(t, result.Err())
}

func TestExecContextReportUnknownRowsAffected(t *testing.T) {
	zero, count := int64(0), int64(5)
	for _, report := range []bool{false, true} {
		for _, direct := range []bool{false, true} {
			for _, modified := range []*int64{nil, &zero, &count} {
				name := "unset"
				if modified != nil {
					name = strconv.FormatInt(*modified, 10)
				}
				t.Run(fmt.Sprintf("report=%t/direct=%t/count=%s", report, direct, name), func(t *testing.T) {
					state := &callState{}
					loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
					loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
					loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)
					loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
					loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)
					loadTestData(t, "GetOperationStatusFinished.json", &state.getOperationStatusResp)
					state.getOperationStatusResp.NumModifiedRows = modified
					if direct {
						state.executeStatementResp.DirectResults.OperationStatus = &state.getOperationStatusResp
					} else {
						state.executeStatementResp.DirectResults = nil
					}
					server := getServer(state)
					t.Cleanup(server.Close)
					address, err := url.Parse(server.URL)
					require.NoError(t, err)
					port, err := strconv.Atoi(address.Port())
					require.NoError(t, err)
					connector, err := NewConnector(WithServerHostname("localhost"), WithPort(port), WithHTTPPath(""), WithAccessToken(""), WithReportUnknownRowsAffected(report), func(cfg *config.Config) {
						cfg.EnableTelemetry = config.NewConfigValue(false)
					})
					require.NoError(t, err)
					db := sql.OpenDB(connector)
					t.Cleanup(func() { require.NoError(t, db.Close()) })
					res, err := db.ExecContext(context.Background(), "SELECT 1")
					require.NoError(t, err)
					got, err := res.RowsAffected()
					if modified == nil {
						require.Zero(t, got)
					} else {
						require.Equal(t, *modified, got)
					}
					if report && modified == nil {
						require.ErrorIs(t, err, dbsqlerr.ErrRowsAffectedUnknown)
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, 1, state.executeStatementCalls)
				})
			}
		}
	}
}

func TestE2EReportUnknownRowsAffected(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	for _, report := range []bool{false, true} {
		t.Run(fmt.Sprintf("report=%t", report), func(t *testing.T) {
			connector, err := NewConnector(WithServerHostname(host), WithHTTPPath(httpPath), WithAccessToken(token), WithReportUnknownRowsAffected(report), WithInitialNamespace("peco", "default"))
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			testRowsAffectedMatrix(t, db, report)
		})
	}
}

func testRowsAffectedMatrix(t *testing.T, db *sql.DB, report bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	table := fmt.Sprintf("issue588_go588_%d", time.Now().UnixNano())
	view := table + "_view"
	for _, query := range []string{"DROP TABLE IF EXISTS " + table, "DROP VIEW IF EXISTS " + view} {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			_, err := db.ExecContext(cleanupCtx, query)
			require.NoError(t, err)
		})
	}
	for _, test := range []struct {
		name, query string
		want        int64
		unknown     bool
	}{
		{"create_table", "CREATE TABLE " + table + " (id BIGINT) USING DELTA", 0, true},
		{"create_view", "CREATE VIEW " + view + " AS SELECT 1 AS id", 0, true},
		{"drop_view", "DROP VIEW " + view, 0, true},
		{"set", "SET TIME ZONE 'UTC'", 0, true},
		{"select", "SELECT 1", 0, true},
		{"update_zero", "UPDATE " + table + " SET id = 2 WHERE id = 999", 0, false},
		{"insert_three", "INSERT INTO " + table + " VALUES (1), (2), (3)", 3, false},
		{"merge", "MERGE INTO " + table + " t USING (SELECT 4 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)", 1, false},
		{"merge_zero", "MERGE INTO " + table + " t USING (SELECT 999 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET id = s.id", 0, false},
	} {
		res, err := db.ExecContext(ctx, test.query)
		require.NoError(t, err, test.name)
		count, err := res.RowsAffected()
		t.Logf("%s report=%t: (%d, %v)", test.name, report, count, err)
		require.Equal(t, test.want, count, test.name)
		if report && test.unknown {
			require.ErrorIs(t, err, dbsqlerr.ErrRowsAffectedUnknown, test.name)
		} else {
			require.NoError(t, err, test.name)
		}
		insertID, err := res.LastInsertId()
		require.NoError(t, err)
		require.Zero(t, insertID)
	}
}

func TestE2EDecimalMetadata(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	for _, native := range []bool{false, true} {
		t.Run(fmt.Sprintf("native=%t", native), func(t *testing.T) {
			connector, err := NewConnector(
				WithServerHostname(host), WithHTTPPath(httpPath), WithAccessToken(token),
				WithArrowNativeDecimal(native),
			)
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			testDecimalResultMetadata(t, db)
		})
	}
}

func testDecimalResultMetadata(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	const projection = "SELECT CAST(3.5 AS DECIMAL(10, 2)) AS amount, " +
		"CAST(1 AS DECIMAL(38, 0)) AS whole, CAST(0.1 AS DECIMAL(38, 38)) AS all_fraction"
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%t", empty), func(t *testing.T) {
			query := projection
			if empty {
				query += " WHERE 1 = 0"
			}
			result, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, result.Close()) })
			columns, err := result.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, columns, 3)
			for index, pair := range [][2]int64{{10, 2}, {38, 0}, {38, 38}} {
				precision, scale, ok := columns[index].DecimalSize()
				require.True(t, ok, "%s must report DECIMAL qualifiers", columns[index].Name())
				require.Equal(t, pair[0], precision)
				require.Equal(t, pair[1], scale)
			}
			count := 0
			for result.Next() {
				var amount float64
				var whole, fraction any
				require.NoError(t, result.Scan(&amount, &whole, &fraction))
				require.Equal(t, 3.5, amount)
				count++
			}
			require.NoError(t, result.Err())
			if empty {
				require.Zero(t, count)
			} else {
				require.Equal(t, 1, count)
			}
			require.NoError(t, result.Close())
		})
	}
	result, err := db.QueryContext(ctx, "SELECT CAST(1 AS DEC(10, 2)), CAST(1 AS NUMERIC(38, 0)), 1, 'text', 1.5D")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, result.Close()) })
	columns, err := result.ColumnTypes()
	require.NoError(t, err)
	require.Len(t, columns, 5)
	for index, column := range columns {
		precision, scale, ok := column.DecimalSize()
		if index < 2 {
			require.True(t, ok)
			require.Equal(t, [][2]int64{{10, 2}, {38, 0}}[index], [2]int64{precision, scale})
		} else {
			require.False(t, ok, "%s is not DECIMAL", column.DatabaseTypeName())
		}
	}
	require.NoError(t, result.Close())
}

func TestWorkflowExample(t *testing.T) {

	// these are global variables that get changed depending on the the expected response
	var (
		catalog = "hive_metastore"
		schema  = "default"
	)
	state := &callState{}
	// load basic responses
	loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
	loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
	loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
	loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

	ts := getServer(state)

	defer ts.Close()

	r, err := url.Parse(ts.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(r.Port())
	require.NoError(t, err)

	connector, err := NewConnector(
		WithServerHostname("localhost"),
		WithPort(port),
		WithHTTPPath(""),
		WithAccessToken(""),
		WithSessionParams(map[string]string{"timezone": "America/Sao_Paulo", "ansi_mode": "true"}),
		WithUserAgentEntry("workflow-example"),
		WithInitialNamespace(catalog, schema),
		WithTimeout(time.Minute),
		WithMaxRows(10),
	)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	defer db.Close() //nolint:errcheck

	ogCtx := driverctx.NewContextWithCorrelationId(context.Background(), "workflow-example")

	ctx1, cancel := context.WithTimeout(ogCtx, 30*time.Second)
	defer cancel()

	// set up basic responses for ping
	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)
	if err := db.PingContext(ctx1); err != nil {
		require.NoError(t, err)
	}
	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement4.json", &state.executeStatementResp)
	if _, err := db.ExecContext(ogCtx, `CREATE TABLE IF NOT EXISTS diamonds USING CSV LOCATION '/databricks-datasets/Rdatasets/data-001/csv/ggplot2/diamonds.csv' options (header = true, inferSchema = true)`); err != nil {
		require.NoError(t, err)
	}
	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement5.json", &state.executeStatementResp)
	var max float64
	if err := db.QueryRowContext(ogCtx, `select max(carat) from diamonds`).Scan(&max); err != nil {
		require.NoError(t, err)
	} else {
		require.Equal(t, 5.01, max)
	}
	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement7.json", &state.executeStatementResp)
	state.fetchResultsResp = cli_service.TFetchResultsResp{}
	loadTestData(t, "FetchResults8.json", &state.fetchResultsResp)

	ctx2, cancel := context.WithTimeout(ogCtx, 30*time.Second)
	defer cancel()

	if rows, err := db.QueryContext(ctx2, "select * from diamonds limit 19"); err != nil {
		require.NoError(t, err)
	} else {

		expectedColumnNames := []string{"_c0", "carat", "cut", "color", "clarity", "depth", "table", "price", "x", "y", "z"}
		expectedDatabaseType := []string{"INT", "DOUBLE", "STRING", "STRING", "STRING", "DOUBLE", "DOUBLE", "INT", "DOUBLE", "DOUBLE", "DOUBLE"}
		expectedNullable := []bool{false, false, false, false, false, false, false, false, false, false, false}

		cols, err := rows.Columns()
		require.NoError(t, err)
		require.Equal(t, expectedColumnNames, cols)

		types, err := rows.ColumnTypes()
		require.NoError(t, err)

		for i, v := range types {
			assert.Equal(t, expectedColumnNames[i], v.Name())
			assert.Equal(t, expectedDatabaseType[i], v.DatabaseTypeName())
			nullable, ok := v.Nullable()
			assert.False(t, ok)
			assert.Equal(t, expectedNullable[i], nullable)
		}

		type row struct {
			_c0     int
			carat   float64
			cut     string
			color   string
			clarity string
			depth   sql.NullFloat64
			table   sql.NullInt64
			price   int
			x       float64
			y       float64
			z       float64
		}
		expectedRows := []row{
			{_c0: 1, carat: 0.23, cut: "Ideal", color: "E", clarity: "SI2", depth: sql.NullFloat64{Float64: 61.5, Valid: true}, table: sql.NullInt64{Int64: 55, Valid: true}, price: 326, x: 3.95, y: 3.98, z: 2.43},
			{_c0: 2, carat: 0.21, cut: "Premium", color: "E", clarity: "SI1", depth: sql.NullFloat64{Float64: 59.8, Valid: true}, table: sql.NullInt64{Int64: 61, Valid: true}, price: 326, x: 3.89, y: 3.84, z: 2.31},
			{_c0: 3, carat: 0.23, cut: "Good", color: "E", clarity: "VS1", depth: sql.NullFloat64{Float64: 56.9, Valid: true}, table: sql.NullInt64{Int64: 65, Valid: true}, price: 327, x: 4.05, y: 4.07, z: 2.31},
			{_c0: 4, carat: 0.29, cut: "Premium", color: "I", clarity: "VS2", depth: sql.NullFloat64{Float64: 62.4, Valid: true}, table: sql.NullInt64{Int64: 58, Valid: true}, price: 334, x: 4.2, y: 4.23, z: 2.63},
			{_c0: 5, carat: 0.31, cut: "Good", color: "J", clarity: "SI2", depth: sql.NullFloat64{Float64: 63.3, Valid: true}, table: sql.NullInt64{Int64: 58, Valid: true}, price: 335, x: 4.34, y: 4.35, z: 2.75},
			{_c0: 6, carat: 0.24, cut: "Very Good", color: "J", clarity: "VVS2", depth: sql.NullFloat64{Float64: 62.8, Valid: true}, table: sql.NullInt64{Int64: 57, Valid: true}, price: 336, x: 3.94, y: 3.96, z: 2.48},
			{_c0: 7, carat: 0.24, cut: "Very Good", color: "I", clarity: "VVS1", depth: sql.NullFloat64{Float64: 62.3, Valid: true}, table: sql.NullInt64{Int64: 57, Valid: true}, price: 336, x: 3.95, y: 3.98, z: 2.47},
			{_c0: 8, carat: 0.26, cut: "Very Good", color: "H", clarity: "SI1", depth: sql.NullFloat64{Float64: 61.9, Valid: true}, table: sql.NullInt64{Int64: 55, Valid: true}, price: 337, x: 4.07, y: 4.11, z: 2.53},
			{_c0: 9, carat: 0.22, cut: "Fair", color: "E", clarity: "VS2", depth: sql.NullFloat64{Float64: 65.1, Valid: true}, table: sql.NullInt64{Int64: 61, Valid: true}, price: 337, x: 3.87, y: 3.78, z: 2.49},
			{_c0: 10, carat: 0.23, cut: "Very Good", color: "H", clarity: "VS1", depth: sql.NullFloat64{Float64: 59.4, Valid: true}, table: sql.NullInt64{Int64: 61, Valid: true}, price: 338, x: 4, y: 4.05, z: 2.39},
			{_c0: 11, carat: 0.3, cut: "Good", color: "J", clarity: "SI1", depth: sql.NullFloat64{Float64: 64, Valid: true}, table: sql.NullInt64{Int64: 55, Valid: true}, price: 339, x: 4.25, y: 4.28, z: 2.73},
			{_c0: 12, carat: 0.23, cut: "Ideal", color: "J", clarity: "VS1", depth: sql.NullFloat64{Float64: 62.8, Valid: true}, table: sql.NullInt64{Int64: 56, Valid: true}, price: 340, x: 3.93, y: 3.9, z: 2.46},
			{_c0: 13, carat: 0.22, cut: "Premium", color: "F", clarity: "SI1", depth: sql.NullFloat64{Float64: 60.4, Valid: true}, table: sql.NullInt64{Int64: 61, Valid: true}, price: 342, x: 3.88, y: 3.84, z: 2.33},
			{_c0: 14, carat: 0.31, cut: "Ideal", color: "J", clarity: "SI2", depth: sql.NullFloat64{Float64: 62.2, Valid: true}, table: sql.NullInt64{Int64: 54, Valid: true}, price: 344, x: 4.35, y: 4.37, z: 2.71},
			{_c0: 15, carat: 0.2, cut: "Premium", color: "E", clarity: "SI2", depth: sql.NullFloat64{Float64: 60.2, Valid: true}, table: sql.NullInt64{Int64: 62, Valid: true}, price: 345, x: 3.79, y: 3.75, z: 2.27},
			{_c0: 16, carat: 0.32, cut: "Premium", color: "E", clarity: "I1", depth: sql.NullFloat64{Float64: 60.9, Valid: true}, table: sql.NullInt64{Int64: 58, Valid: true}, price: 345, x: 4.38, y: 4.42, z: 2.68},
			{_c0: 17, carat: 0.3, cut: "Ideal", color: "I", clarity: "SI2", depth: sql.NullFloat64{Float64: 62, Valid: true}, table: sql.NullInt64{Int64: 54, Valid: true}, price: 348, x: 4.31, y: 4.34, z: 2.68},
			{_c0: 18, carat: 0.3, cut: "Good", color: "J", clarity: "SI1", depth: sql.NullFloat64{Float64: 63.4, Valid: true}, table: sql.NullInt64{Int64: 54, Valid: true}, price: 351, x: 4.23, y: 4.29, z: 2.7},
			{_c0: 19, carat: 0.3, cut: "Good", color: "J", clarity: "SI1", depth: sql.NullFloat64{Float64: 63.8, Valid: true}, table: sql.NullInt64{Int64: 56, Valid: true}, price: 351, x: 4.23, y: 4.26, z: 2.71},
		}
		rowIdx := 0
		for rows.Next() {
			// After row 10 this will cause one fetch call, as 10 rows (maxRows config) will come from the first execute statement call.
			r := row{}
			if err := rows.Scan(&r._c0, &r.carat, &r.cut, &r.color, &r.clarity, &r.depth, &r.table, &r.price, &r.x, &r.y, &r.z); err != nil {
				require.NoError(t, err)
			} else {
				assert.Equal(t, expectedRows[rowIdx], r)
			}
			rowIdx++
		}
	}

	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement10.json", &state.executeStatementResp)

	// // timezones are also supported
	var curTimestamp time.Time
	var curDate time.Time
	var curTimezone string
	loc, err := time.LoadLocation("America/Sao_Paulo")
	require.NoError(t, err)

	if err := db.QueryRowContext(ogCtx, `select current_date(), current_timestamp(), current_timezone()`).Scan(&curDate, &curTimestamp, &curTimezone); err != nil {
		require.NoError(t, err)
	} else {
		assert.Equal(t, "America/Sao_Paulo", curTimezone)
		assert.Equal(t, time.Date(2022, time.Month(11), 17, 14, 33, 15, 771000000, loc), curTimestamp)
		assert.Equal(t, time.Date(2022, time.Month(11), 17, 0, 0, 0, 0, loc), curDate)
	}

	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement14.json", &state.executeStatementResp)
	state.getOperationStatusResp = cli_service.TGetOperationStatusResp{}
	loadTestData(t, "GetOperationStatusFinished.json", &state.getOperationStatusResp)
	// // we can also create and query a table with complex data types
	if _, err := db.ExecContext(
		ogCtx,
		`create table if not exists array_map_struct (
			array_col array < int >,
			map_col map < string, int >,
			struct_col struct < string_field string, array_field array < int > >)`); err != nil {
		require.NoError(t, err)
	}

	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement19.json", &state.executeStatementResp)
	if res, err := db.ExecContext(
		context.Background(),
		`insert into table array_map_struct (array_col, map_col, struct_col) VALUES (
				array(1, 2, 3),
				map('key1', 1),
				struct('string_val', array(4, 5, 6)))`); err != nil {
		require.NoError(t, err)
	} else {
		iRows, err := res.RowsAffected()
		if err != nil {
			require.NoError(t, err)
		}
		assert.Equal(t, int64(1), iRows)
	}

	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement20.json", &state.executeStatementResp)
	if rows, err := db.QueryContext(ogCtx, "select * from array_map_struct"); err != nil {
		require.NoError(t, err)
	} else {
		// complex data types are returned as string
		type row struct {
			arrayVal  string
			mapVal    string
			structVal string
		}
		expectedColumnNames := []string{"array_col", "map_col", "struct_col"}
		expectedDatabaseType := []string{"ARRAY", "MAP", "STRUCT"}
		expectedNullable := []bool{false, false, false}

		cols, err := rows.Columns()
		require.NoError(t, err)
		require.Equal(t, expectedColumnNames, cols)

		types, err := rows.ColumnTypes()
		require.NoError(t, err)

		for i, v := range types {
			assert.Equal(t, expectedColumnNames[i], v.Name())
			assert.Equal(t, expectedDatabaseType[i], v.DatabaseTypeName())
			nullable, ok := v.Nullable()
			assert.False(t, ok)
			assert.Equal(t, expectedNullable[i], nullable)
		}

		expectedRows := []row{{arrayVal: "[1,2,3]", mapVal: "{\"key1\":1}", structVal: "{\"string_field\":\"string_val\",\"array_field\":[4,5,6]}"}}
		rowIdx := 0
		for rows.Next() {
			r := row{}
			if err := rows.Scan(&r.arrayVal, &r.mapVal, &r.structVal); err != nil {
				require.NoError(t, err)
			} else {
				assert.Equal(t, expectedRows[rowIdx], r)
			}
			rowIdx++
		}
	}
}

type schemaMetadataClient struct {
	cli_service.TCLIService
	noDirectResults   bool
	hadDirectResults  bool
	hadDirectMetadata bool
	metadataCalls     int
	metadataLatency   time.Duration
	metadataHasArrow  bool
	fetchCalls        int
	hadCloudFetch     bool
}

func (c *schemaMetadataClient) ExecuteStatement(ctx context.Context, request *cli_service.TExecuteStatementReq) (*cli_service.TExecuteStatementResp, error) {
	if c.noDirectResults {
		request.GetDirectResults = nil
	}
	response, err := c.TCLIService.ExecuteStatement(ctx, request)
	c.hadDirectResults = response != nil && response.DirectResults != nil
	c.hadDirectMetadata = c.hadDirectResults && response.DirectResults.ResultSetMetadata != nil
	return response, err
}

func (c *schemaMetadataClient) GetResultSetMetadata(ctx context.Context, request *cli_service.TGetResultSetMetadataReq) (*cli_service.TGetResultSetMetadataResp, error) {
	c.metadataCalls++
	started := time.Now()
	response, err := c.TCLIService.GetResultSetMetadata(ctx, request)
	c.metadataLatency += time.Since(started)
	c.metadataHasArrow = response != nil && len(response.ArrowSchema) > 0
	return response, err
}

func (c *schemaMetadataClient) FetchResults(ctx context.Context, request *cli_service.TFetchResultsReq) (*cli_service.TFetchResultsResp, error) {
	c.fetchCalls++
	response, err := c.TCLIService.FetchResults(ctx, request)
	c.hadCloudFetch = c.hadCloudFetch || (response != nil && response.Results != nil && len(response.Results.ResultLinks) > 0)
	return response, err
}

func TestE2EArrowSchemaBeforeFetching(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	type schemaCase struct {
		accessor string
		direct   bool
		rows     int64
	}
	var cases []schemaCase
	for _, accessor := range []string{"ipc", "batches"} {
		for _, direct := range []bool{false, true} {
			for _, count := range []int64{0, 1} {
				cases = append(cases, schemaCase{accessor, direct, count})
			}
		}
	}
	cases = append(cases, schemaCase{"batches", false, 100000})
	for _, scenario := range cases {
		t.Run(fmt.Sprintf("%s/direct=%t/rows=%d", scenario.accessor, scenario.direct, scenario.rows), func(t *testing.T) {
			cloudFetch := scenario.rows > 1
			driverConnector, err := NewConnector(WithServerHostname(host), WithHTTPPath(httpPath), WithAccessToken(token), WithCloudFetch(cloudFetch))
			require.NoError(t, err)
			var capture *schemaMetadataClient
			driverConnector.(*connector).thriftBackendFactory = func(ctx context.Context, cfg *config.Config, httpClient *http.Client) (backend.Backend, error) {
				wireClient, err := client.InitThriftClient(cfg, httpClient)
				if err != nil {
					return nil, err
				}
				capture = &schemaMetadataClient{TCLIService: wireClient, noDirectResults: !scenario.direct}
				return thriftbackend.NewForTest(capture, nil, cfg), nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			connection, err := driverConnector.Connect(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, connection.Close()) }()
			query := fmt.Sprintf("SELECT CAST(9007199254740993 AS BIGINT) AS value, array(1, 2) AS items, TIMESTAMP'2024-01-01 12:34:56' AS ts, repeat(sha2(CAST(id AS STRING), 256), 4) AS pad FROM range(%d)", scenario.rows)
			result, err := connection.(driver.QueryerContext).QueryContext(ctx, query, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, result.Close()) }()
			wantCalls := 1
			if capture.hadDirectMetadata {
				wantCalls = 0
			}
			schema, count := readArrowE2EResult(t, result.(dbsqlrows.Rows), scenario.accessor, func() {
				require.Equal(t, wantCalls, capture.metadataCalls)
				require.Zero(t, capture.fetchCalls)
			})
			require.Equal(t, scenario.direct, capture.hadDirectResults)
			require.Equal(t, wantCalls, capture.metadataCalls)
			require.Equal(t, scenario.rows, count)
			require.Equal(t, arrow.LIST, schema.Field(1).Type.ID())
			require.Equal(t, cloudFetch, capture.hadCloudFetch)
			t.Logf("direct=%t directMetadata=%t metadataCalls=%d", capture.hadDirectResults, capture.hadDirectMetadata, capture.metadataCalls)
			if wantCalls > 0 {
				require.True(t, capture.metadataHasArrow)
				t.Logf("GetResultSetMetadata latency: %s", capture.metadataLatency)
			}
		})
	}
}

func readArrowE2EResult(t *testing.T, result dbsqlrows.Rows, accessor string, ready func()) (*arrow.Schema, int64) {
	t.Helper()
	var schema *arrow.Schema
	var count int64
	checkRecord := func(record arrow.RecordBatch) {
		require.True(t, schema.Equal(record.Schema()), "metadata=%s record=%s", schema, record.Schema())
		count += record.NumRows()
	}
	if accessor == "ipc" {
		iterator, err := result.GetArrowIPCStreams(context.Background())
		require.NoError(t, err)
		defer iterator.Close()
		schemaBytes, err := iterator.SchemaBytes()
		require.NoError(t, err)
		reader, err := ipc.NewReader(bytes.NewReader(schemaBytes))
		require.NoError(t, err)
		schema = reader.Schema()
		reader.Release()
		ready()
		for {
			stream, err := iterator.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			reader, err := ipc.NewReader(stream)
			require.NoError(t, err)
			for reader.Next() {
				checkRecord(reader.RecordBatch())
			}
			require.NoError(t, reader.Err())
			reader.Release()
		}
	} else {
		iterator, err := result.GetArrowBatches(context.Background())
		require.NoError(t, err)
		defer iterator.Close()
		schema, err = iterator.Schema()
		require.NoError(t, err)
		ready()
		for {
			record, err := iterator.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			checkRecord(record)
			record.Release()
		}
	}
	return schema, count
}

func TestE2EArrowBatchesSurviveQueryContextCancellation(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)

	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken(token),
		WithMaxRows(1),
	)
	require.NoError(t, err)

	db := sql.OpenDB(connector)
	defer db.Close() //nolint:errcheck

	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close() //nolint:errcheck

	queryCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var driverRows driver.Rows
	err = conn.Raw(func(d any) error {
		var queryErr error
		driverRows, queryErr = d.(driver.QueryerContext).QueryContext(queryCtx, "SELECT id FROM range(3)", nil)
		return queryErr
	})
	require.NoError(t, err)
	defer driverRows.Close() //nolint:errcheck

	cancel()

	// Pass the already-cancelled queryCtx (not context.Background()) so the test
	// exercises the detached-iterator path: result paging AND CloudFetch
	// downloads must survive cancellation of the ctx handed to GetArrowBatches.
	batches, err := driverRows.(dbsqlrows.Rows).GetArrowBatches(queryCtx)
	require.NoError(t, err)
	defer batches.Close()

	var rowCount int64
	for {
		record, nextErr := batches.Next()
		if nextErr == io.EOF {
			break
		}
		require.NoError(t, nextErr)
		rowCount += record.NumRows()
		record.Release()
	}

	require.Equal(t, int64(3), rowCount)
}

func TestContextTimeoutExample(t *testing.T) {

	_ = logger.SetLogLevel("debug")
	state := &callState{}
	// load basic responses
	loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
	loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
	loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
	loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

	ts := getServer(state)

	defer ts.Close()

	db, err := sql.Open("databricks", ts.URL+"/path")
	require.NoError(t, err)
	defer db.Close() //nolint:errcheck

	ogCtx := driverctx.NewContextWithCorrelationId(context.Background(), "context-timeout-example")

	state.executeStatementResp = cli_service.TExecuteStatementResp{}
	loadTestData(t, "ExecuteStatement21.json", &state.executeStatementResp)
	state.getOperationStatusResp = cli_service.TGetOperationStatusResp{}
	loadTestData(t, "GetOperationStatusRunning.json", &state.getOperationStatusResp)
	loadTestData(t, "CancelOperationSuccess.json", &state.cancelOperationResp)

	ctx1, cancel := context.WithTimeout(ogCtx, 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx1, `SELECT id FROM RANGE(100000000) ORDER BY RANDOM() + 2 asc`)
	if err, ok := err.(interface{ StackTrace() errors.StackTrace }); ok {
		fmt.Printf("Stack trace: %v", err.StackTrace())
	}
	require.True(t, errors.Is(err, context.DeadlineExceeded))
	require.True(t, errors.Is(err, dbsqlerr.ExecutionError))
	var ee dbsqlerr.DBExecutionError
	require.True(t, errors.As(err, &ee))
	require.Equal(t, "context-timeout-example", ee.CorrelationId())
	require.Nil(t, rows)

	_, ok := err.(interface{ Cause() error })
	assert.True(t, ok)
	_, ok = err.(interface{ StackTrace() errors.StackTrace })
	assert.True(t, ok)
	assert.Equal(t, 1, state.executeStatementCalls)
	assert.GreaterOrEqual(t, state.getOperationStatusCalls, 1)
	assert.Equal(t, 1, state.cancelOperationCalls)

}

func TestRetries(t *testing.T) {
	t.Run("it should retry on 503 and respect retry-after", func(t *testing.T) {

		_ = logger.SetLogLevel("debug")
		state := &callState{}
		// load basic responses
		loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
		loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
		loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
		loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

		ts := getServer(state)

		defer ts.Close()

		db, err := sql.Open("databricks", fmt.Sprintf("%s/503-2-retries", ts.URL))
		require.NoError(t, err)
		defer db.Close() //nolint:errcheck

		state.executeStatementResp = cli_service.TExecuteStatementResp{}
		loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

		err = db.Ping()
		require.NoError(t, err)
		assert.Equal(t, 1, state.executeStatementCalls)
	})

	t.Run("it should retry on 429 and respect retry-after", func(t *testing.T) {

		_ = logger.SetLogLevel("debug")
		state := &callState{}
		// load basic responses
		loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
		loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
		loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
		loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

		ts := getServer(state)

		defer ts.Close()

		db, err := sql.Open("databricks", fmt.Sprintf("%s/429-2-retries", ts.URL))
		require.NoError(t, err)
		defer db.Close() //nolint:errcheck

		state.executeStatementResp = cli_service.TExecuteStatementResp{}
		loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

		err = db.Ping()
		require.NoError(t, err)
		assert.Equal(t, 1, state.executeStatementCalls)
	})

	t.Run("it should fail after maxRetries", func(t *testing.T) {

		_ = logger.SetLogLevel("debug")
		state := &callState{}
		// load basic responses
		loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
		loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
		loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
		loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

		ts := getServer(state)

		defer ts.Close()
		r, err := url.Parse(ts.URL)
		require.NoError(t, err)
		port, err := strconv.Atoi(r.Port())
		require.NoError(t, err)

		connector, err := NewConnector(
			WithServerHostname("localhost"),
			WithHTTPPath("/503-5-retries"),
			WithPort(port),
			WithRetries(2, 10*time.Millisecond, 1*time.Second),
		)
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		defer db.Close() //nolint:errcheck

		state.executeStatementResp = cli_service.TExecuteStatementResp{}
		loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

		err = db.Ping()
		require.ErrorContains(t, err, "after 3 attempt(s)")
	})

	t.Run("it should be able to turn off retries", func(t *testing.T) {

		_ = logger.SetLogLevel("debug")
		state := &callState{}
		// load basic responses
		loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
		loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
		loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
		loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

		ts := getServer(state)

		defer ts.Close()
		r, err := url.Parse(ts.URL)
		require.NoError(t, err)
		port, err := strconv.Atoi(r.Port())
		require.NoError(t, err)

		connector, err := NewConnector(
			WithServerHostname("localhost"),
			WithHTTPPath("/429-2-retries"),
			WithPort(port),
			WithRetries(-1, 0, 0),
		)
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		defer db.Close() //nolint:errcheck

		state.executeStatementResp = cli_service.TExecuteStatementResp{}
		loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

		err = db.Ping()
		require.ErrorContains(t, err, "after 1 attempt(s)")
	})

	t.Run("a 429 or 503 should result in a retryable error", func(t *testing.T) {

		_ = logger.SetLogLevel("debug")
		state := &callState{}
		// load basic responses
		loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
		loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
		loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
		loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)

		ts := getServer(state)

		defer ts.Close()
		r, err := url.Parse(ts.URL)
		require.NoError(t, err)
		port, err := strconv.Atoi(r.Port())
		require.NoError(t, err)

		connector, err := NewConnector(
			WithServerHostname("localhost"),
			WithHTTPPath("/429-5-retries"),
			WithPort(port),
			WithRetries(2, 10*time.Millisecond, 1*time.Second),
		)
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		defer db.Close() //nolint:errcheck

		state.executeStatementResp = cli_service.TExecuteStatementResp{}
		loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

		err = db.Ping()
		require.ErrorContains(t, err, "after 3 attempt(s)")

		// The error chain should contain a databricks request error
		b := errors.Is(err, dbsqlerr.RequestError)
		require.True(t, b)
		var re dbsqlerr.DBRequestError
		b = errors.As(err, &re)
		require.True(t, b)
		require.NotNil(t, re)
		require.True(t, re.IsRetryable())
		require.Equal(t, 12*time.Second, re.RetryAfter())

		connector2, err := NewConnector(
			WithServerHostname("localhost"),
			WithHTTPPath("/503-5-retries"),
			WithPort(port),
			WithRetries(2, 10*time.Millisecond, 1*time.Second),
		)
		require.NoError(t, err)
		db2 := sql.OpenDB(connector2)
		defer db.Close() //nolint:errcheck

		state.executeStatementResp = cli_service.TExecuteStatementResp{}
		loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

		err = db2.Ping()
		require.ErrorContains(t, err, "after 3 attempt(s)")

		// The error chain should contain a databricks request error
		b = errors.Is(err, dbsqlerr.RequestError)
		require.True(t, b)
		b = errors.As(err, &re)
		require.True(t, b)
		require.NotNil(t, re)
		require.True(t, re.IsRetryable())
	})

}

// TODO: add tests for x-databricks headers

func strPtr(s string) *string {
	return &s
}

func float64Ptr(f float64) *float64 {
	return &f
}

func loadTestData(t *testing.T, name string, v any) {
	if f, err := os.ReadFile(fmt.Sprintf("testdata/%s", name)); err != nil {
		t.Errorf("could not read data from: %s", name)
	} else {
		if err := json.Unmarshal(f, v); err != nil {
			t.Errorf("could not load data from: %s", name)
		}
	}
}

// assertClosedConnRejected checks SESSION-021 through connector: after Close,
// Prepare, PrepareContext and direct execution fail with the closed-connection
// error, and a new conn from the same connector still returns one row.
func assertClosedConnRejected(t *testing.T, connector driver.Connector) {
	t.Helper()
	ctx := context.Background()

	a, err := connector.Connect(ctx)
	require.NoError(t, err)
	queryOneRow(t, a)
	require.NoError(t, a.Close())

	requireClosed := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, driver.ErrBadConn)
		require.ErrorContains(t, err, "connection is closed")
	}
	_, err = a.Prepare("SELECT 1")
	requireClosed(err)
	_, err = a.(driver.ConnPrepareContext).PrepareContext(ctx, "SELECT 1")
	requireClosed(err)
	_, err = a.(driver.QueryerContext).QueryContext(ctx, "SELECT 1", nil)
	requireClosed(err)
	_, err = a.(driver.ExecerContext).ExecContext(ctx, "SELECT 1", nil)
	requireClosed(err)

	b, err := connector.Connect(ctx)
	require.NoError(t, err, "a connection opened after the rejected calls must still open")
	defer b.Close() //nolint:errcheck
	queryOneRow(t, b)
}

func queryOneRow(t *testing.T, c driver.Conn) {
	t.Helper()
	s, err := c.Prepare("SELECT 1")
	require.NoError(t, err)
	defer s.Close() //nolint:errcheck
	rows, err := s.(driver.StmtQueryContext).QueryContext(context.Background(), nil)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	dest := make([]driver.Value, len(rows.Columns()))
	require.NoError(t, rows.Next(dest))
	require.Equal(t, io.EOF, rows.Next(dest))
}

// TestClosedConnRejectsStatementsWithoutRequests runs the SESSION-021 check
// against the fake Thrift server and asserts the rejected calls sent nothing:
// only conn A and conn B each open a session and execute one query.
func TestClosedConnRejectsStatementsWithoutRequests(t *testing.T) {
	state := &callState{}
	loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
	loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
	loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)
	loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
	loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)
	ts := getServer(state)
	defer ts.Close()

	r, err := url.Parse(ts.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(r.Port())
	require.NoError(t, err)
	connector, err := NewConnector(
		WithServerHostname("localhost"),
		WithPort(port),
		WithHTTPPath(""),
		WithAccessToken(""),
	)
	require.NoError(t, err)

	assertClosedConnRejected(t, connector)

	assert.Equal(t, 2, state.openSessionCalls)
	assert.Equal(t, 2, state.executeStatementCalls)
	assert.Equal(t, 2, state.closeSessionCalls)
}

// TestE2EClosedConnRejectsStatements is the live Thrift leg of SESSION-021.
func TestE2EClosedConnRejectsStatements(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken(token),
	)
	require.NoError(t, err)
	assertClosedConnRejected(t, connector)
}

type callState struct {
	openSessionCalls int
	openSessionResp  cli_service.TOpenSessionResp
	openSessionError error

	closeSessionCalls int
	closeSessionResp  cli_service.TCloseSessionResp
	closeSessionError error

	executeStatementCalls int
	executeStatementSleep time.Duration
	executeStatementResp  cli_service.TExecuteStatementResp
	executeStatementError error

	cancelOperationCalls int
	cancelOperationResp  cli_service.TCancelOperationResp
	cancelOperationError error

	closeOperationCalls int
	closeOperationResp  cli_service.TCloseOperationResp
	closeOperationError error

	fetchResultsCalls int
	fetchResultsResp  cli_service.TFetchResultsResp
	fetchResultsError error

	getResultSetMetadataCalls int
	getResultSetMetadataResp  cli_service.TGetResultSetMetadataResp
	getResultSetMetadataError error

	getOperationStatusCalls int
	getOperationStatusResp  cli_service.TGetOperationStatusResp
	getOperationStatusError error
}

func getServer(state *callState) *httptest.Server {
	return initThriftTestServer(&client.TestClient{
		FnOpenSession: func(ctx context.Context, req *cli_service.TOpenSessionReq) (*cli_service.TOpenSessionResp, error) {
			state.openSessionCalls++
			return &state.openSessionResp, state.openSessionError
		},
		FnCloseSession: func(ctx context.Context, req *cli_service.TCloseSessionReq) (*cli_service.TCloseSessionResp, error) {
			state.closeSessionCalls++
			return &state.closeSessionResp, state.closeSessionError
		},
		FnExecuteStatement: func(ctx context.Context, req *cli_service.TExecuteStatementReq) (*cli_service.TExecuteStatementResp, error) {
			state.executeStatementCalls++
			if state.executeStatementSleep != 0 {
				time.Sleep(state.executeStatementSleep)
			}
			return &state.executeStatementResp, state.executeStatementError
		},
		FnGetOperationStatus: func(ctx context.Context, req *cli_service.TGetOperationStatusReq) (*cli_service.TGetOperationStatusResp, error) {
			state.getOperationStatusCalls++
			return &state.getOperationStatusResp, state.getOperationStatusError
		},
		FnCloseOperation: func(ctx context.Context, req *cli_service.TCloseOperationReq) (*cli_service.TCloseOperationResp, error) {
			state.closeOperationCalls++
			return &state.closeOperationResp, state.closeOperationError
		},
		FnCancelOperation: func(ctx context.Context, req *cli_service.TCancelOperationReq) (*cli_service.TCancelOperationResp, error) {
			state.cancelOperationCalls++
			return &state.cancelOperationResp, state.cancelOperationError
		},
		FnFetchResults: func(ctx context.Context, req *cli_service.TFetchResultsReq) (*cli_service.TFetchResultsResp, error) {
			state.fetchResultsCalls++
			return &state.fetchResultsResp, state.fetchResultsError
		},
		FnGetResultSetMetadata: func(ctx context.Context, req *cli_service.TGetResultSetMetadataReq) (*cli_service.TGetResultSetMetadataResp, error) {
			state.getResultSetMetadataCalls++
			return &state.getResultSetMetadataResp, state.getResultSetMetadataError
		},
	})
}

// TestE2ECloudFetchExactRowCount validates that a large CloudFetch result drains
// the EXACT number of rows requested. CloudFetch Arrow IPC files can carry padding
// rows beyond a link's server-declared RowCount; without capping to RowCount the
// driver over-reports (e.g. 301,407 rows for a LIMIT 300000). This is the
// regression guard for the row-count cap. Skipped in -short mode because it
// drains a multi-million-row result over several CloudFetch link pages.
func TestE2ECloudFetchExactRowCount(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large CloudFetch drain in -short mode")
	}
	host, httpPath, token := pecoTestingCreds(t)

	const wantRows = 2000000

	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken(token),
		WithMaxRows(500000),
	)
	require.NoError(t, err)

	db := sql.OpenDB(connector)
	defer db.Close() //nolint:errcheck

	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close() //nolint:errcheck

	// A wide-ish row (id + 64-byte pad) over 2M rows forces a multi-page
	// CloudFetch (URL-based) result rather than inline Arrow.
	query := fmt.Sprintf("SELECT id, repeat('x', 64) AS pad FROM range(%d)", wantRows)
	var driverRows driver.Rows
	err = conn.Raw(func(d any) error {
		var queryErr error
		driverRows, queryErr = d.(driver.QueryerContext).QueryContext(context.Background(), query, nil)
		return queryErr
	})
	require.NoError(t, err)
	defer driverRows.Close() //nolint:errcheck

	batches, err := driverRows.(dbsqlrows.Rows).GetArrowBatches(context.Background())
	require.NoError(t, err)
	defer batches.Close()

	var rowCount int64
	for {
		record, nextErr := batches.Next()
		if nextErr == io.EOF {
			break
		}
		require.NoError(t, nextErr)
		rowCount += record.NumRows()
		record.Release()
	}

	require.Equal(t, int64(wantRows), rowCount, "CloudFetch must surface exactly the requested rows, with no Arrow padding")
}

// cloudDownloadCounter counts CloudFetch GETs and detects LZ4 frame headers
// without consuming bytes from the response body.
type cloudDownloadCounter struct {
	warehouseHost string
	downloads     atomic.Int64
	lz4Downloads  atomic.Int64
}

// newCloudDownloadCounter accepts the hostname forms WithServerHostname does
// (optional scheme, optional port).
func newCloudDownloadCounter(serverHostname string) *cloudDownloadCounter {
	_, host := parseHostName(serverHostname)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return &cloudDownloadCounter{warehouseHost: host}
}

func (c *cloudDownloadCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	cloud := req.Method == http.MethodGet && !strings.EqualFold(req.URL.Hostname(), c.warehouseHost)
	if cloud {
		c.downloads.Add(1)
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || !cloud || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	reader := bufio.NewReader(resp.Body)
	prefix, _ := reader.Peek(4)
	if bytes.Equal(prefix, []byte{0x04, 0x22, 0x4d, 0x18}) {
		c.lz4Downloads.Add(1)
	}
	resp.Body = struct {
		io.Reader
		io.Closer
	}{reader, resp.Body}
	return resp, nil
}

func TestCloudDownloadCounterPreservesBody(t *testing.T) {
	for name, payload := range map[string][]byte{
		"lz4":   {0x04, 0x22, 0x4d, 0x18, 1, 2, 3},
		"arrow": []byte("ARROW1"),
		"short": {1, 2},
		"empty": {},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(payload)
			}))
			defer server.Close()
			counter := newCloudDownloadCounter("warehouse.example.com")
			resp, err := (&http.Client{Transport: counter}).Get(server.URL)
			require.NoError(t, err)
			defer resp.Body.Close() //nolint:errcheck
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, payload, body)
			require.Equal(t, int64(1), counter.downloads.Load())
			if name == "lz4" {
				require.Equal(t, int64(1), counter.lz4Downloads.Load())
			} else {
				require.Zero(t, counter.lz4Downloads.Load())
			}
		})
	}
}

func TestE2ECloudFetchLz4Compression(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	const wantRows = 300000
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			transport := newCloudDownloadCounter(host)
			connector, err := NewConnector(
				WithServerHostname(host), WithPort(443), WithHTTPPath(httpPath), WithAccessToken(token),
				WithTransport(transport), WithLz4Compression(enabled),
			)
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			defer db.Close() //nolint:errcheck
			rows, err := db.QueryContext(ctx, fmt.Sprintf("SELECT id, sha2(CAST(id AS STRING), 256) AS pad FROM range(%d)", wantRows))
			require.NoError(t, err)
			defer rows.Close() //nolint:errcheck
			var count int
			var sum int64
			for rows.Next() {
				var id int64
				var text string
				require.NoError(t, rows.Scan(&id, &text))
				wantText := fmt.Sprintf("%x", sha256.Sum256([]byte(strconv.FormatInt(id, 10))))
				require.Equal(t, wantText, text)
				count++
				sum += id
			}
			require.NoError(t, rows.Err())
			require.Equal(t, wantRows, count)
			require.Equal(t, int64(wantRows)*(wantRows-1)/2, sum)
			require.Positive(t, transport.downloads.Load(), "expected CloudFetch downloads")
			if enabled {
				require.Equal(t, transport.downloads.Load(), transport.lz4Downloads.Load(), "expected LZ4-framed response bodies")
			} else {
				require.Zero(t, transport.lz4Downloads.Load())
			}
			t.Logf("downloads=%d LZ4-framed=%d rows=%d", transport.downloads.Load(), transport.lz4Downloads.Load(), count)
		})
	}
}

func TestCloudDownloadCounterIgnoresWarehouseHost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	u, err := url.Parse(server.URL)
	require.NoError(t, err)

	cases := []struct {
		serverHostname string
		wantDownloads  int64
	}{
		{"127.0.0.1", 0},
		{"http://127.0.0.1", 0},
		{"HTTP://127.0.0.1", 0},
		{"http://" + u.Host, 0},
		{u.Host, 0},
		{"https://example.cloud.databricks.com", 1},
	}
	for _, tc := range cases {
		t.Run(tc.serverHostname, func(t *testing.T) {
			counter := newCloudDownloadCounter(tc.serverHostname)
			resp, err := (&http.Client{Transport: counter}).Get(server.URL)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, tc.wantDownloads, counter.downloads.Load())
		})
	}
}

// TestE2ECloudFetchNonPositiveMaxDownloadThreads is the live regression guard for
// issue #439: a non-positive download-thread count must degrade to the default
// instead of failing the first CloudFetch read with "... not contained in any
// arrow batch: EOF".
func TestE2ECloudFetchNonPositiveMaxDownloadThreads(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)

	const wantRows = 300000
	transport := newCloudDownloadCounter(host)
	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken(token),
		WithTransport(transport),
		WithMaxDownloadThreads(-1),
	)
	require.NoError(t, err)

	db := sql.OpenDB(connector)
	defer db.Close() //nolint:errcheck

	rows, err := db.QueryContext(context.Background(),
		fmt.Sprintf("SELECT id, repeat('x', 64) AS pad FROM range(%d)", wantRows))
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck

	var n int
	for rows.Next() {
		n++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, wantRows, n)
	require.Positive(t, transport.downloads.Load(), "expected the result to be fetched over CloudFetch")
}

// testDSNQueryTimeout runs SELECT 1 through a DSN with each accepted timeout and
// checks that a timeout overflowing time.Duration fails sql.Open (#490).
func testDSNQueryTimeout(t *testing.T, host, httpPath, token, params string, accepted ...string) {
	_, hostname := parseHostName(host)
	dsn := func(timeout string) string {
		u := url.URL{
			Scheme:   "https",
			User:     url.UserPassword("token", token),
			Host:     hostname + ":443",
			Path:     httpPath,
			RawQuery: params + "timeout=" + timeout,
		}
		return u.String()
	}

	for _, timeout := range accepted {
		t.Run("timeout="+timeout, func(t *testing.T) {
			db, err := sql.Open("databricks", dsn(timeout))
			require.NoError(t, err)
			defer db.Close() //nolint:errcheck
			var one int
			require.NoError(t, db.QueryRowContext(context.Background(), "SELECT 1").Scan(&one))
			require.Equal(t, 1, one)
		})
	}

	// 32-bit platforms reject this value in strconv.Atoi, before the range check.
	_, err := sql.Open("databricks", dsn("9223372037"))
	require.ErrorIs(t, err, dbsqlerr.RequestError)
	require.ErrorContains(t, err, "param timeout with value 9223372037")
}

func TestE2EDSNQueryTimeout(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)
	testDSNQueryTimeout(t, host, httpPath, token, "", "60", "-1")
}

// TestE2ETimestampNTZTypeName asserts that a zoned TIMESTAMP and a TIMESTAMP_NTZ
// in the same result set report distinct database type names. The Databricks
// TIMESTAMP_NTZ type is a wall-clock value with no zone; it must be reported as
// "TIMESTAMP_NTZ", distinct from the zoned "TIMESTAMP" instant type.
// See https://github.com/databricks/databricks-sql-go/issues/506 and
// https://docs.databricks.com/aws/en/sql/language-manual/data-types/timestamp-ntz-type.
func TestE2ETimestampNTZTypeName(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)

	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken(token),
	)
	require.NoError(t, err)

	db := sql.OpenDB(connector)
	defer db.Close() //nolint:errcheck

	rows, err := db.QueryContext(context.Background(),
		"SELECT TIMESTAMP '2024-06-15 09:15:00.123456' AS zoned, "+
			"TIMESTAMP_NTZ '2024-06-15 09:15:00.123456' AS ntz")
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck

	cts, err := rows.ColumnTypes()
	require.NoError(t, err)
	require.Len(t, cts, 2)

	assert.Equal(t, "TIMESTAMP", cts[0].DatabaseTypeName(), "zoned column should report TIMESTAMP")
	assert.Equal(t, "TIMESTAMP_NTZ", cts[1].DatabaseTypeName(), "zone-less column should report TIMESTAMP_NTZ")
}

// TestE2ETimestampNTZPreservesWallClock asserts that at a non-UTC session
// timezone a TIMESTAMP_NTZ value keeps the exact wall clock it was given, with
// no location shift, while a zoned TIMESTAMP remains the correct instant.
// TIMESTAMP_NTZ carries no zone, so applying a session-tz conversion to it is a
// bug. See https://github.com/databricks/databricks-sql-go/issues/506.
func TestE2ETimestampNTZPreservesWallClock(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)

	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken(token),
		WithSessionParams(map[string]string{"timezone": "America/New_York"}),
	)
	require.NoError(t, err)

	db := sql.OpenDB(connector)
	defer db.Close() //nolint:errcheck

	rows, err := db.QueryContext(context.Background(),
		"SELECT TIMESTAMP '2024-06-15 09:15:00.123456' AS zoned, "+
			"TIMESTAMP_NTZ '2024-06-15 09:15:00.123456' AS ntz")
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck

	require.True(t, rows.Next(), "expected one row")
	var zoned, ntz time.Time
	require.NoError(t, rows.Scan(&zoned, &ntz))

	// The NTZ value must preserve the wall clock it was given, with no shift
	// from the session timezone. We check the wall-clock fields directly, and
	// separately pin the location: returning zone-less TIMESTAMP_NTZ values
	// tagged with time.UTC is part of the documented contract (see CHANGELOG
	// and README), not an incidental detail, so do not loosen that check.
	assert.Equal(t, 2024, ntz.Year())
	assert.Equal(t, time.June, ntz.Month())
	assert.Equal(t, 15, ntz.Day())
	assert.Equal(t, 9, ntz.Hour(), "TIMESTAMP_NTZ wall-clock hour must not be shifted by the session timezone")
	assert.Equal(t, 15, ntz.Minute())
	assert.Equal(t, 0, ntz.Second())
	assert.Equal(t, 123456000, ntz.Nanosecond())
	assert.Same(t, time.UTC, ntz.Location())

	// The zoned TIMESTAMP is an instant: the literal is interpreted in the
	// session timezone (America/New_York), so its UTC instant is 13:15:00.123456Z.
	assert.Equal(t, time.Date(2024, time.June, 15, 13, 15, 0, 123456000, time.UTC), zoned.UTC(),
		"zoned TIMESTAMP must remain the correct instant")
}

// thriftTelemetryCapture forwards every request and records the statement
// events the driver exports to /telemetry-ext.
type thriftTelemetryCapture struct {
	base   http.RoundTripper
	mu     sync.Mutex
	events []*telemetry.TelemetryEvent
}

func (c *thriftTelemetryCapture) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.Contains(req.URL.Path, "/telemetry-ext") && req.Body != nil {
		body, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(body))
		var r telemetry.TelemetryRequest
		if json.Unmarshal(body, &r) == nil {
			c.mu.Lock()
			for _, pl := range r.ProtoLogs {
				var fl telemetry.TelemetryFrontendLog
				if json.Unmarshal([]byte(pl), &fl) == nil && fl.Entry != nil && fl.Entry.SQLDriverLog != nil {
					c.events = append(c.events, fl.Entry.SQLDriverLog)
				}
			}
			c.mu.Unlock()
		}
	}
	return c.base.RoundTrip(req)
}

func (c *thriftTelemetryCapture) executeEvents(statementID string) []*telemetry.TelemetryEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*telemetry.TelemetryEvent
	for _, ev := range c.events {
		if ev.SQLStatementID == statementID && ev.SQLOperation != nil && ev.SQLOperation.OperationDetail != nil &&
			ev.SQLOperation.OperationDetail.OperationType == telemetry.OperationTypeExecuteStatement {
			out = append(out, ev)
		}
	}
	return out
}

// TestE2ETelemetryReportsExecutionResult checks the exported Thrift statement
// event reports how the result was delivered and the SQL statement type
// (issue #454).
func TestE2ETelemetryReportsExecutionResult(t *testing.T) {
	host, httpPath, token := pecoTestingCreds(t)

	for _, tc := range []struct{ name, query, want string }{
		{"inline Arrow", "SELECT 1 AS n", "INLINE_ARROW"},
		{"CloudFetch", "SELECT id, repeat('x', 64) AS pad FROM range(2000000)", "EXTERNAL_LINKS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dc, err := NewConnector(
				WithServerHostname(host),
				WithPort(443),
				WithHTTPPath(httpPath),
				WithAccessToken(token),
				func(cfg *config.Config) { cfg.EnableTelemetry = config.NewConfigValue(true) },
			)
			require.NoError(t, err)
			c := dc.(*connector)
			capture := &thriftTelemetryCapture{base: c.client.Transport}
			if capture.base == nil {
				capture.base = http.DefaultTransport
			}
			c.client.Transport = capture

			db := sql.OpenDB(dc)
			var statementID string
			ctx := driverctx.NewContextWithQueryIdCallback(context.Background(), func(id string) { statementID = id })
			rows, err := db.QueryContext(ctx, tc.query)
			require.NoError(t, err)
			require.True(t, rows.Next(), "expected a first row")
			require.NoError(t, rows.Close())
			require.NoError(t, db.Close()) // flushes telemetry

			require.NotEmpty(t, statementID)
			require.Eventually(t, func() bool { return len(capture.executeEvents(statementID)) > 0 },
				30*time.Second, 100*time.Millisecond, "EXECUTE_STATEMENT event exported")
			events := capture.executeEvents(statementID)
			require.Len(t, events, 1)
			assert.Equal(t, tc.want, events[0].SQLOperation.ExecutionResult)
			assert.Equal(t, "SQL", events[0].SQLOperation.StatementType)
		})
	}
}

type unclosedBodyCounter struct {
	base      http.RoundTripper
	responses atomic.Int32
	forbidden atomic.Int32
	open      atomic.Int32
}

func (counter *unclosedBodyCounter) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := counter.base.RoundTrip(request)
	if response != nil && response.Body != nil {
		counter.responses.Add(1)
		counter.open.Add(1)
		if response.StatusCode == http.StatusForbidden {
			counter.forbidden.Add(1)
		}
		response.Body = &countedBody{ReadCloser: response.Body, counter: counter}
	}
	return response, err
}

type countedBody struct {
	io.ReadCloser
	counter *unclosedBodyCounter
	once    sync.Once
}

func (body *countedBody) Close() error {
	body.once.Do(func() { body.counter.open.Add(-1) })
	return body.ReadCloser.Close()
}

func TestE2ERejectedRequestClosesResponse(t *testing.T) {
	host, httpPath, _ := pecoTestingCreds(t)
	counter := &unclosedBodyCounter{base: client.PooledTransport(config.WithDefaults())}
	connector, err := NewConnector(
		WithServerHostname(host),
		WithPort(443),
		WithHTTPPath(httpPath),
		WithAccessToken("dapi-invalid-token-for-e2e"),
		WithTransport(counter),
		WithRetries(1, 10*time.Millisecond, 20*time.Millisecond),
	)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	for attempt := 0; attempt < 3; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err := db.PingContext(ctx)
		cancel()
		require.ErrorContains(t, err, "open session request error")
	}
	require.Positive(t, counter.responses.Load())
	require.Equal(t, counter.responses.Load(), counter.forbidden.Load())
	assert.Zero(t, counter.open.Load(), "rejected responses left unclosed")
}
