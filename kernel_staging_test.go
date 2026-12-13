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
	"github.com/stretchr/testify/require"
)

// volumeServer answers every statement with one Volume instruction row and serves
// the object it names at /object, answering storage requests with storageStatus.
// With stalledStorage, storage holds each request until the client drops it, for
// at most five seconds.
type volumeServer struct {
	*httptest.Server
	statement       atomic.Value
	storageRequests atomic.Int64
}

const stalledStorage = 0

func newVolumeServer(t *testing.T, storageStatus int) *volumeServer {
	s := &volumeServer{}
	s.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			_, _ = io.WriteString(w, `{"session_id":"volume-session"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/2.0/sql/statements":
			_, _ = w.Write(s.statement.Load().([]byte))
		case r.URL.Path == "/object":
			s.storageRequests.Add(1)
			if storageStatus == stalledStorage {
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
				}
				return
			}
			w.WriteHeader(storageStatus)
			_, _ = io.WriteString(w, "downloaded")
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

// instruct sets the instruction row of the next statements.
func (s *volumeServer) instruct(t *testing.T, operation, localFile string) {
	names := []string{"operation", "presignedUrl", "headers", "localFile"}
	values := []string{operation, s.URL + "/object", "{}", localFile}
	fields := make([]arrow.Field, len(names))
	columns := make([]arrow.Array, len(names))
	manifestColumns := make([]map[string]any, len(names))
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
	statement, err := json.Marshal(map[string]any{
		"statement_id": "volume-stmt",
		"status":       map[string]any{"state": "CLOSED"},
		"manifest": map[string]any{
			"format": "ARROW_STREAM", "is_volume_operation": true, "total_row_count": 1, "total_chunk_count": 1,
			"schema": map[string]any{"column_count": len(names), "columns": manifestColumns},
		},
		"result": map[string]any{
			"chunk_index": 0, "row_offset": 0, "row_count": 1,
			"attachment": base64.StdEncoding.EncodeToString(attachment.Bytes()),
		},
	})
	require.NoError(t, err)
	s.statement.Store(statement)
}

func (s *volumeServer) conn(t *testing.T) *sql.Conn {
	connector, err := NewConnector(WithServerHostname(s.URL), WithHTTPPath("/sql/1.0/warehouses/test"),
		WithAccessToken("test-token"), WithUseKernel(true), WithSkipTLSHostVerify(),
		WithRetries(-1, time.Millisecond, time.Millisecond))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestKernelVolumeStatements(t *testing.T) {
	ctx := context.Background()

	t.Run("ExecContext with the staging context runs the transfer", func(t *testing.T) {
		directory := t.TempDir()
		s := newVolumeServer(t, http.StatusOK)
		s.instruct(t, "GET", filepath.Join(directory, "download.bin"))
		_, err := s.conn(t).ExecContext(driverctx.NewContextWithStagingInfo(ctx, []string{directory}), "GET")
		require.NoError(t, err)
		content, err := fs.ReadFile(os.DirFS(directory), "download.bin")
		require.NoError(t, err)
		require.Equal(t, "downloaded", string(content))
		require.EqualValues(t, 1, s.storageRequests.Load())
	})

	t.Run("ExecContext without the staging context fails", func(t *testing.T) {
		s := newVolumeServer(t, http.StatusOK)
		s.instruct(t, "GET", filepath.Join(t.TempDir(), "download.bin"))
		_, err := s.conn(t).ExecContext(ctx, "GET")
		require.ErrorContains(t, err, "staging ctx must be provided")
		require.Zero(t, s.storageRequests.Load())
	})

	t.Run("QueryContext without the staging context returns the instruction row", func(t *testing.T) {
		s := newVolumeServer(t, http.StatusOK)
		s.instruct(t, "GET", filepath.Join(t.TempDir(), "download.bin"))
		rows, err := s.conn(t).QueryContext(ctx, "GET")
		require.NoError(t, err)
		defer rows.Close()
		require.True(t, rows.Next())
		var operation, url, headers, localFile string
		require.NoError(t, rows.Scan(&operation, &url, &headers, &localFile))
		require.Equal(t, "GET", operation)
		require.Zero(t, s.storageRequests.Load())
	})

	t.Run("QueryContext with the staging context runs the transfer and returns the instruction row", func(t *testing.T) {
		directory := t.TempDir()
		download := filepath.Join(directory, "download.bin")
		s := newVolumeServer(t, http.StatusOK)
		s.instruct(t, "GET", download)
		rows, err := s.conn(t).QueryContext(driverctx.NewContextWithStagingInfo(ctx, []string{directory}), "GET")
		require.NoError(t, err)
		defer rows.Close()
		content, err := fs.ReadFile(os.DirFS(directory), "download.bin")
		require.NoError(t, err)
		require.Equal(t, "downloaded", string(content))
		require.True(t, rows.Next())
		var operation, url, headers, localFile string
		require.NoError(t, rows.Scan(&operation, &url, &headers, &localFile))
		require.Equal(t, "GET", operation)
		require.Equal(t, download, localFile)
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.EqualValues(t, 1, s.storageRequests.Load())
	})

	t.Run("a storage failure keeps the connection", func(t *testing.T) {
		directory := t.TempDir()
		s := newVolumeServer(t, http.StatusUnauthorized)
		s.instruct(t, "GET", filepath.Join(directory, "download.bin"))
		conn := s.conn(t)
		_, err := conn.ExecContext(driverctx.NewContextWithStagingInfo(ctx, []string{directory}), "GET")
		require.Error(t, err)
		require.NotErrorIs(t, err, driver.ErrBadConn)
		require.NoError(t, conn.Raw(func(raw any) error {
			require.True(t, raw.(driver.Validator).IsValid())
			return nil
		}))
	})

	t.Run("a missing local file matches fs.ErrNotExist", func(t *testing.T) {
		directory := t.TempDir()
		s := newVolumeServer(t, http.StatusOK)
		s.instruct(t, "PUT", filepath.Join(directory, "missing.bin"))
		_, err := s.conn(t).ExecContext(driverctx.NewContextWithStagingInfo(ctx, []string{directory}), "PUT")
		require.ErrorIs(t, err, fs.ErrNotExist)
		require.Zero(t, s.storageRequests.Load())
	})

	t.Run("a context deadline stops a stalled transfer", func(t *testing.T) {
		directory := t.TempDir()
		s := newVolumeServer(t, stalledStorage)
		s.instruct(t, "GET", filepath.Join(directory, "download.bin"))
		conn := s.conn(t)
		deadline, cancel := context.WithTimeout(driverctx.NewContextWithStagingInfo(ctx, []string{directory}), 200*time.Millisecond)
		defer cancel()
		started := time.Now()
		_, err := conn.ExecContext(deadline, "GET")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(started), 3*time.Second)
		require.EqualValues(t, 1, s.storageRequests.Load())
	})
}
