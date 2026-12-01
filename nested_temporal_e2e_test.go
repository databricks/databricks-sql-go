//go:build e2e

package dbsql

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestE2ENestedTemporal(t *testing.T) {
	for _, cloudFetch := range []bool{false, true} {
		t.Run(fmt.Sprintf("CloudFetch=%t", cloudFetch), func(t *testing.T) {
			assertNestedTemporal(t, func(testState *testing.T, location *time.Location) {
				host, _, _ := pecoTestingCreds(testState)
				transport := newCloudDownloadCounter(host)
				options := []ConnOption{WithCloudFetch(cloudFetch), WithTransport(transport)}
				assertNestedTemporalInLocation(testState, location, options...)
				if cloudFetch {
					require.Positive(testState, transport.downloads.Load(), "expected an actual CloudFetch download in this zone")
				} else {
					require.Zero(testState, transport.downloads.Load())
				}
				testState.Logf("CloudFetch=%t downloads=%d", cloudFetch, transport.downloads.Load())
				testState.Run("TIME_and_TIMESTAMP", func(testState *testing.T) {
					assertNestedZonedTemporalInLocation(testState, location, options...)
				})
			})
		})
	}
}

func assertNestedTemporal(t *testing.T, check func(*testing.T, *time.Location)) {
	t.Helper()
	for _, zone := range []string{"UTC", "America/Los_Angeles"} {
		t.Run(zone, func(t *testing.T) {
			location, err := time.LoadLocation(zone)
			require.NoError(t, err)
			check(t, location)
		})
	}
}

func nestedTemporalDB(t *testing.T, location *time.Location, options ...ConnOption) *sql.DB {
	t.Helper()
	options = append(options, WithSessionParams(map[string]string{"timezone": location.String()}))
	db := timeTestDB(t, options...)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func assertNestedTemporalInLocation(t *testing.T, location *time.Location, options ...ConnOption) {
	t.Helper()
	db := nestedTemporalDB(t, location, options...)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	rows, err := db.QueryContext(ctx, `SELECT
		named_struct('ntz', TIMESTAMP_NTZ'2024-06-15 09:15:00.123456') AS s,
		map(TIMESTAMP_NTZ'2024-06-15 09:15:00.123456', 1) AS keyed,
		array(named_struct('ntz', TIMESTAMP_NTZ'2024-06-15 09:15:00.123456')) AS nested,
		array(TIMESTAMP_NTZ'2024-06-15 09:15:00.123456') AS items,
		map('ntz', TIMESTAMP_NTZ'2024-06-15 09:15:00.123456') AS mapped,
		TIMESTAMP_NTZ'2024-06-15 09:15:00.123456' AS top_level,
		array(DATE'2026-11-26', DATE'1969-12-31') AS dates,
		map(DATE'2026-11-26', 1, DATE'1969-12-31', 2) AS date_keys,
		named_struct('d', DATE'2026-11-26', 'old', DATE'1969-12-31') AS date_struct,
		map(named_struct('d', DATE'2026-11-26', 'ntz', TIMESTAMP_NTZ'2024-06-15 09:15:00.123456'), 1) AS struct_keyed,
		DATE'2026-11-26' AS top_date,
		repeat(sha2(CAST(id AS STRING), 256), 4) AS pad FROM range(20000)`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	want := []string{
		`{"ntz":"2024-06-15 09:15:00.123456"}`,
		`{"2024-06-15 09:15:00.123456":1}`,
		`[{"ntz":"2024-06-15 09:15:00.123456"}]`,
		`["2024-06-15 09:15:00.123456"]`,
		`{"ntz":"2024-06-15 09:15:00.123456"}`,
		`["2026-11-26","1969-12-31"]`,
		`{"2026-11-26":1,"1969-12-31":2}`,
		`{"d":"2026-11-26","old":"1969-12-31"}`,
		`{"{\"d\":\"2026-11-26\",\"ntz\":\"2024-06-15 09:15:00.123456\"}":1}`,
	}
	count := 0
	for rows.Next() {
		var structure, keyed, nested, items, mapped, dates, dateKeys, dateStruct, structKeyed, pad string
		var topLevel, topDate time.Time
		require.NoError(t, rows.Scan(&structure, &keyed, &nested, &items, &mapped, &topLevel, &dates, &dateKeys, &dateStruct, &structKeyed, &topDate, &pad))
		got := []string{structure, keyed, nested, items, mapped, dates, dateKeys, dateStruct, structKeyed}
		if count == 0 {
			t.Logf("nested text: %q", got)
		}
		require.Equal(t, want, got)
		require.Equal(t, time.Date(2024, 6, 15, 9, 15, 0, 123456000, time.UTC), topLevel)
		require.Equal(t, time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC).In(location), topDate)
		count++
	}
	require.NoError(t, rows.Err())
	require.Equal(t, 20000, count)
	t.Logf("verified %d rows", count)
}

func assertNestedZonedTemporalInLocation(t *testing.T, location *time.Location, options ...ConnOption) {
	t.Helper()
	db := nestedTemporalDB(t, location, options...)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var got string
	err := db.QueryRowContext(ctx, `SELECT named_struct('t', CAST('09:15:00.123456' AS TIME), 'ts', TIMESTAMP'2024-06-15 09:15:00.123456')`).Scan(&got)
	require.NoError(t, err)
	want := fmt.Sprintf(`{"t":"09:15:00.123456","ts":%q}`, time.Date(2024, 6, 15, 9, 15, 0, 123456000, location).String())
	require.Equal(t, want, got)
	t.Logf("TIME/TIMESTAMP text: %s", got)
}
