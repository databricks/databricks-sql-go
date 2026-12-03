//go:build cgo && databricks_kernel

package dbsql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/databricks-sql-go/v2/driverctx"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend/kernel"
	"github.com/stretchr/testify/require"
)

func TestKernelVolumeTransfer(t *testing.T) {
	for _, tc := range []struct {
		name, operation, local, errorCode, message                            string
		status                                                                int
		inFlight, success, noStagingContext, missingLocal, outsideRoot, query bool
	}{
		{name: "storage401", status: 401, errorCode: "VOLUME_STORAGE_HTTP_ERROR"},
		{name: "storageBody", errorCode: "VOLUME_STORAGE_NETWORK_ERROR"},
		{name: "getSuccess", success: true},
		{name: "getQuery", success: true, query: true},
		{name: "putSuccess", operation: "PUT", success: true},
		{name: "queryNoStagingContext", noStagingContext: true, query: true},
		{name: "removeNotFound", operation: "REMOVE", status: 404, success: true},
		{name: "inFlightCancel", inFlight: true},
		{name: "streamPut", operation: "PUT", local: "__input_stream__", message: "needs input bytes"},
		{name: "noStagingContext", noStagingContext: true, message: "staging ctx must be provided"},
		{name: "putMissingFile", operation: "PUT", missingLocal: true, errorCode: "VOLUME_LOCAL_FILE_ERROR"},
		{name: "putOutsideRoot", operation: "PUT", outsideRoot: true, errorCode: "VOLUME_PATH_NOT_ALLOWED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			destination := filepath.Join(directory, "download.bin")
			var result map[string]any
			var storageRequests atomic.Int64
			storageStarted := make(chan struct{})
			type storageRequest struct {
				method string
				body   []byte
			}
			stored := make(chan storageRequest, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/sessions"):
					_, _ = io.WriteString(w, `{"session_id":"volume-session"}`)
				case r.Method == "POST" && r.URL.Path == "/api/2.0/sql/statements":
					_ = json.NewEncoder(w).Encode(result)
				case r.URL.Path == "/object":
					storageRequests.Add(1)
					select {
					case stored <- storageRequest{r.Method, body}:
					default:
					}
					if tc.inFlight {
						close(storageStarted)
						<-r.Context().Done()
					} else if tc.status != 0 {
						w.WriteHeader(tc.status)
					} else if tc.success {
						_, _ = io.WriteString(w, "downloaded")
					} else {
						w.Header().Set("Content-Length", "20")
						_, _ = io.WriteString(w, "short")
					}
				default:
					_, _ = io.WriteString(w, `{}`)
				}
			}))
			defer server.Close()
			names := []string{"operation", "presignedUrl", "headers", "localFile"}
			operation, local := tc.operation, destination
			if operation == "" {
				operation = "GET"
			}
			if tc.local != "" {
				local = tc.local
			}
			if tc.missingLocal {
				local = filepath.Join(directory, "missing.bin")
			}
			if tc.outsideRoot || (operation == "PUT" && tc.success) {
				root := directory
				if tc.outsideRoot {
					root = t.TempDir()
				}
				local = filepath.Join(root, "source.bin")
				require.NoError(t, os.WriteFile(local, []byte("payload"), 0600))
			}
			values := []string{operation, server.URL + "/object", "{}", local}
			fields, columns := make([]arrow.Field, 4), make([]arrow.Array, 4)
			manifestColumns := make([]map[string]any, 4)
			for i, name := range names {
				fields[i] = arrow.Field{Name: name, Type: arrow.BinaryTypes.String, Nullable: true}
				builder := array.NewStringBuilder(memory.DefaultAllocator)
				builder.Append(values[i])
				columns[i] = builder.NewStringArray()
				builder.Release()
				defer columns[i].Release()
				manifestColumns[i] = map[string]any{"name": name, "type_name": "STRING", "type_text": "STRING", "position": i}
			}
			schema := arrow.NewSchema(fields, nil)
			record := array.NewRecordBatch(schema, columns, 1)
			defer record.Release()
			var attachment bytes.Buffer
			writer := ipc.NewWriter(&attachment, ipc.WithSchema(schema))
			require.NoError(t, writer.Write(record))
			require.NoError(t, writer.Close())
			chunk := map[string]any{"chunk_index": 0, "row_offset": 0, "row_count": 1, "attachment": base64.StdEncoding.EncodeToString(attachment.Bytes())}
			result = map[string]any{
				"statement_id": "volume-stmt", "status": map[string]any{"state": "CLOSED"},
				"manifest": map[string]any{"format": "ARROW_STREAM", "is_volume_operation": true, "schema": map[string]any{"column_count": 4, "columns": manifestColumns}, "total_row_count": 1, "total_chunk_count": 1},
				"result":   chunk,
			}
			connector, err := NewConnector(WithServerHostname(server.URL), WithHTTPPath("/sql/1.0/warehouses/test"),
				WithAccessToken("test-token"), WithUseKernel(true), WithSkipTLSHostVerify(), WithRetries(-1, time.Millisecond, time.Millisecond))
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			defer db.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			connection, err := db.Conn(ctx)
			require.NoError(t, err)
			defer func() {
				cancel()
				closed := make(chan struct{})
				go func() {
					defer close(closed)
					_ = connection.Close()
					_ = db.Close()
				}()
				select {
				case <-closed:
				case <-time.After(5 * time.Second):
					t.Error("connection and database close did not return")
				}
				server.CloseClientConnections()
			}()
			var execResult sql.Result
			execCtx := driverctx.NewContextWithStagingInfo(ctx, []string{directory})
			if tc.noStagingContext {
				execCtx = ctx
			}
			if tc.inFlight {
				go func() {
					select {
					case <-storageStarted:
						cancel()
					case <-ctx.Done():
					}
				}()
			}
			type executionResult struct {
				result     sql.Result
				operations []string
				err        error
			}
			done := make(chan executionResult, 1)
			go func() {
				if !tc.query {
					result, err := connection.ExecContext(execCtx, "Volume instruction")
					done <- executionResult{result: result, err: err}
					return
				}
				rows, err := connection.QueryContext(execCtx, "Volume instruction")
				if err != nil {
					done <- executionResult{err: err}
					return
				}
				defer rows.Close()
				var operations []string
				for rows.Next() {
					var operation, url, headers, localFile string
					if err := rows.Scan(&operation, &url, &headers, &localFile); err != nil {
						done <- executionResult{err: err}
						return
					}
					operations = append(operations, operation)
				}
				done <- executionResult{operations: operations, err: rows.Err()}
			}()
			var operations []string
			select {
			case completed := <-done:
				execResult, operations, err = completed.result, completed.operations, completed.err
			case <-time.After(10 * time.Second):
				cancel()
				t.Fatal("ExecContext did not return")
			}
			if tc.query {
				// QueryContext returns the instruction row, with or without the transfer.
				require.NoError(t, err)
				require.Equal(t, []string{operation}, operations)
			}
			if tc.query && tc.noStagingContext {
				require.Zero(t, storageRequests.Load())
			} else if tc.success {
				require.NoError(t, err)
				if !tc.query && operation != "REMOVE" {
					n, _ := execResult.RowsAffected()
					require.Zero(t, n)
				}
				switch operation {
				case "GET":
					content, readErr := fs.ReadFile(os.DirFS(directory), "download.bin")
					require.NoError(t, readErr)
					require.Equal(t, "downloaded", string(content))
				case "PUT":
					upload := <-stored
					require.Equal(t, http.MethodPut, upload.method)
					require.Equal(t, "payload", string(upload.body))
				}
			} else if tc.errorCode == "" {
				if tc.noStagingContext {
					require.ErrorIs(t, err, dbsqlerr.DriverError)
				} else {
					require.ErrorIs(t, err, dbsqlerr.ExecutionError)
				}
				if tc.message != "" {
					require.ErrorContains(t, err, tc.message)
				}
				if tc.inFlight {
					require.ErrorIs(t, err, context.Canceled)
				}
			} else {
				require.Error(t, err)
				require.NotErrorIs(t, err, driver.ErrBadConn)
				var detail *kernel.KernelError
				require.ErrorAs(t, err, &detail)
				require.Equal(t, tc.errorCode, detail.ErrorCode)
				if tc.missingLocal {
					require.ErrorIs(t, err, fs.ErrNotExist)
				}
			}
			if tc.outsideRoot {
				require.Zero(t, storageRequests.Load())
			}
			require.NoError(t, connection.Raw(func(raw any) error {
				require.True(t, raw.(driver.Validator).IsValid())
				return nil
			}))
		})
	}
}
