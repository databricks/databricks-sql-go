//go:build cgo && databricks_kernel

package dbsql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
	"github.com/databricks/databricks-sql-go/v2/internal/client"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/databricks/databricks-sql-go/v2/internal/warehouse_cache"
	"github.com/stretchr/testify/require"
)

func TestKernelCloudFetchDisabledPreservesUnsupportedServerError(t *testing.T) {
	for _, automaticRecovery := range []bool{false, true} {
		for _, rejectSession := range []bool{false, true} {
			t.Run(fmt.Sprintf("recovery=%t/session_rejected=%t", automaticRecovery, rejectSession), func(t *testing.T) {
				testKernelCloudFetchDisabledUnsupportedServer(t, automaticRecovery, rejectSession)
			})
		}
	}
}

// Test plan: omitted and explicit compression choices reach the SEA wire through
// both direct kernel connections and automatic backend recovery.
func TestKernelLz4Compression(t *testing.T) {
	for _, automaticRecovery := range []bool{false, true} {
		for _, tc := range []struct {
			name       string
			options    []ConnOption
			compressed bool
		}{
			{"omitted", nil, true},
			{"disabled", []ConnOption{WithLz4Compression(false), WithSessionParams(map[string]string{"LZ4_COMPRESSION_ENABLED": "true"})}, false},
			{"enabled", []ConnOption{WithSessionParams(map[string]string{"lz4_compression_enabled": "false", "LZ4_COMPRESSION_ENABLED": "false"}), WithLz4Compression(true)}, true},
		} {
			t.Run(fmt.Sprintf("%s/recovery=%t", tc.name, automaticRecovery), func(t *testing.T) {
				defer warehouse_cache.ClearCache()
				sessions := make(chan map[string]any, 1)
				executions := make(chan map[string]any, 1)
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					switch {
					case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
						var body struct {
							SessionConfs map[string]any `json:"session_confs"`
						}
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						select {
						case sessions <- body.SessionConfs:
						default:
							t.Error("unexpected extra session request")
						}
						_, _ = io.WriteString(w, `{"session_id":"test-session"}`)
					case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
						var body map[string]any
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						select {
						case executions <- body:
						default:
							t.Error("unexpected extra execution request")
						}
						_, _ = io.WriteString(w, `{"statement_id":"test-statement","status":{"state":"FAILED","sql_state":"42000","error":{"error_code":"INVALID_PARAMETER_VALUE","message":"fixture statement rejected"}}}`)
					default:
						_, _ = io.WriteString(w, `{}`)
					}
				}))
				defer server.Close()
				options := []ConnOption{
					WithServerHostname(server.URL), WithHTTPPath("/sql/1.0/warehouses/test"),
					WithAccessToken("test-token"), WithUseKernel(true),
					WithSkipTLSHostVerify(), WithRetries(-1, time.Millisecond, time.Millisecond),
				}
				dbConnector, err := NewConnector(append(options, tc.options...)...)
				require.NoError(t, err)
				if automaticRecovery {
					c := dbConnector.(*connector)
					c.cfg.UseKernel = false
					c.thriftBackendFactory = func(context.Context, *config.Config, *http.Client) (backend.Backend, error) {
						sqlState := "KP001"
						return &fakeThriftBackend{openSessionErr: client.CheckOpenSessionStatus(&cli_service.TOpenSessionResp{
							Status: &cli_service.TStatus{StatusCode: cli_service.TStatusCode_ERROR_STATUS, SqlState: &sqlState},
						})}, nil
					}
				}
				db := sql.OpenDB(dbConnector)
				defer db.Close() //nolint:errcheck
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				_, err = db.ExecContext(ctx, "SELECT 1")
				require.ErrorContains(t, err, "fixture statement rejected")
				select {
				case body := <-executions:
					if tc.compressed {
						require.Equal(t, "LZ4_FRAME", body["result_compression"])
					} else {
						require.Contains(t, []any{nil, "NONE"}, body["result_compression"])
					}
				default:
					t.Fatal("no execution request observed")
				}
				select {
				case body := <-sessions:
					for key := range body {
						require.False(t, strings.EqualFold(key, "lz4_compression_enabled"), "client setting reached the server")
					}
				default:
					t.Fatal("no session request observed")
				}
			})
		}
	}
}

func testKernelCloudFetchDisabledUnsupportedServer(t *testing.T, automaticRecovery, rejectSession bool) {
	t.Helper()
	defer warehouse_cache.ClearCache()
	var sessions atomic.Int64
	var executions atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			sessions.Add(1)
			var body struct {
				SessionConfs map[string]string `json:"session_confs"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.SessionConfs["can_cloud_download"] != "false" {
				http.Error(w, "missing disabled download capability", http.StatusBadRequest)
				return
			}
			for key := range body.SessionConfs {
				if strings.EqualFold(key, "cloudfetch_enabled") || (strings.EqualFold(key, "can_cloud_download") && key != "can_cloud_download") {
					http.Error(w, "conflicting download parameter", http.StatusBadRequest)
					return
				}
			}
			if rejectSession {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error_code":"CONFIG_NOT_AVAILABLE","message":"Configuration can_cloud_download is not available. SQLSTATE: 42K0I"}`)
				return
			}
			_, _ = io.WriteString(w, `{"session_id":"test-session"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
			executions.Add(1)
			_, _ = io.WriteString(w, `{"statement_id":"unsupported-inline","status":{"state":"FAILED","sql_state":"42K0I","error":{"error_code":"CONFIG_NOT_AVAILABLE","message":"Configuration can_cloud_download is not available"}}}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer server.Close()
	dbConnector, err := NewConnector(
		WithServerHostname(server.URL), WithHTTPPath("/sql/1.0/warehouses/test"),
		WithAccessToken("test-token"), WithUseKernel(true), WithCloudFetch(false),
		WithSessionParams(map[string]string{"CAN_CLOUD_DOWNLOAD": "true"}),
		WithSkipTLSHostVerify(), WithRetries(-1, time.Millisecond, time.Millisecond),
	)
	require.NoError(t, err)
	var thriftAttempts atomic.Int64
	if automaticRecovery {
		c := dbConnector.(*connector)
		c.cfg.UseKernel = false
		c.thriftBackendFactory = func(context.Context, *config.Config, *http.Client) (backend.Backend, error) {
			thriftAttempts.Add(1)
			sqlState := "KP001"
			return &fakeThriftBackend{openSessionErr: client.CheckOpenSessionStatus(&cli_service.TOpenSessionResp{
				Status: &cli_service.TStatus{StatusCode: cli_service.TStatusCode_ERROR_STATUS, SqlState: &sqlState},
			})}, nil
		}
	}
	db := sql.OpenDB(dbConnector)
	defer db.Close() //nolint:errcheck
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	connection, err := db.Conn(ctx)
	if rejectSession {
		require.Error(t, err)
		require.Contains(t, err.Error(), "CONFIG_NOT_AVAILABLE")
		require.Contains(t, err.Error(), "42K0I")
		require.Equal(t, int64(0), executions.Load())
	} else {
		require.NoError(t, err)
		defer connection.Close() //nolint:errcheck
		_, err = connection.ExecContext(ctx, "SELECT 1")
		require.Error(t, err)
		var executionError dbsqlerr.DBExecutionError
		require.ErrorAs(t, err, &executionError)
		require.Equal(t, "42K0I", executionError.SqlState())
		require.Contains(t, err.Error(), "CONFIG_NOT_AVAILABLE")
		require.Equal(t, int64(1), executions.Load(), "unsupported delivery must not fall back")
	}
	require.Equal(t, int64(1), sessions.Load(), "unsupported delivery must not reopen the session")
	if automaticRecovery {
		require.Equal(t, int64(1), thriftAttempts.Load(), "backend recovery must not repeat")
	}
}
