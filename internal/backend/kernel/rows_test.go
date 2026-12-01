//go:build cgo && databricks_kernel

package kernel

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	dbsqlrows "github.com/databricks/databricks-sql-go/v2/internal/rows"
	"github.com/stretchr/testify/require"
)

func batchTestIPC(test testing.TB, batches int) []byte {
	test.Helper()
	return batchTestChunkIPC(test, batches, 0)
}

func batchTestChunkIPC(test testing.TB, batches, chunk int) []byte {
	test.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "boolean", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "float", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "double", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	builder := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer builder.Release()
	builder.Field(0).(*array.BooleanBuilder).AppendValues([]bool{true, false, false}, []bool{true, true, false})
	builder.Field(1).(*array.Float32Builder).AppendValues([]float32{float32(chunk) + 1.25, -2.5, 0}, []bool{true, true, false})
	builder.Field(2).(*array.Float64Builder).AppendValues([]float64{math.Inf(1), math.SmallestNonzeroFloat64, 0}, []bool{true, true, false})
	record := builder.NewRecordBatch()
	defer record.Release()
	var buffer bytes.Buffer
	writer := ipc.NewWriter(&buffer, ipc.WithSchema(schema))
	for batch := 0; batch < batches; batch++ {
		require.NoError(test, writer.Write(record))
	}
	require.NoError(test, writer.Close())
	return buffer.Bytes()
}

func openBatchTestRows(test testing.TB, payload []byte, nextChunk http.HandlerFunc, callbacks *dbsqlrows.TelemetryCallbacks) *kernelRows {
	test.Helper()
	return newBatchTestRows(test, payload, nextChunk, nil, callbacks, test.Cleanup)
}

type batchTestCloudFetch struct {
	chunks     [][]byte
	downloads  atomic.Int32
	downloaded chan struct{}
}

type batchTestConnections struct {
	mu       sync.Mutex
	states   map[net.Conn]http.ConnState
	accepted uint64
}

func (connections *batchTestConnections) update(connection net.Conn, state http.ConnState) {
	connections.mu.Lock()
	defer connections.mu.Unlock()
	if connections.states == nil {
		connections.states = make(map[net.Conn]http.ConnState)
	}
	if state == http.StateNew {
		connections.accepted++
	}
	if state == http.StateClosed || state == http.StateHijacked {
		delete(connections.states, connection)
	} else {
		connections.states[connection] = state
	}
}

func (connections *batchTestConnections) idle() (bool, uint64) {
	connections.mu.Lock()
	defer connections.mu.Unlock()
	for _, state := range connections.states {
		if state == http.StateNew || state == http.StateActive {
			return false, connections.accepted
		}
	}
	return true, connections.accepted
}

func newBatchTestRows(test testing.TB, payload []byte, nextChunk http.HandlerFunc, cloudFetch *batchTestCloudFetch, callbacks *dbsqlrows.TelemetryCallbacks, registerCleanup func(func())) *kernelRows {
	test.Helper()
	reader, err := ipc.NewReader(bytes.NewReader(payload))
	require.NoError(test, err)
	rowCount := int64(0)
	for reader.Next() {
		rowCount += reader.RecordBatch().NumRows()
	}
	require.NoError(test, reader.Err())
	reader.Release()
	statementClosed := make(chan struct{})
	closeStatement := sync.OnceFunc(func() { close(statementClosed) })
	statementCreated := false
	var connections batchTestConnections
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/sessions"):
			_, _ = io.WriteString(writer, `{"session_id":"batch-session"}`)
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/statements"):
			chunks := 1
			result := map[string]any{"chunk_index": 0, "row_offset": 0, "row_count": rowCount, "attachment": base64.StdEncoding.EncodeToString(payload)}
			if nextChunk != nil {
				chunks = 2
				result["next_chunk_index"] = 1
			}
			if cloudFetch != nil {
				chunks = len(cloudFetch.chunks)
				links := make([]map[string]any, chunks)
				for chunk, body := range cloudFetch.chunks {
					links[chunk] = map[string]any{
						"chunk_index": chunk, "row_offset": int64(chunk) * rowCount, "row_count": rowCount,
						"byte_count": len(body), "expiration": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
						"external_link": fmt.Sprintf("https://%s/cloudfetch/%d", request.Host, chunk),
					}
					if chunk+1 < chunks {
						links[chunk]["next_chunk_index"] = chunk + 1
					}
				}
				result = map[string]any{"external_links": links}
			}
			_ = json.NewEncoder(writer).Encode(map[string]any{
				"statement_id": "batch-statement", "status": map[string]any{"state": "SUCCEEDED"},
				"manifest": map[string]any{
					"format": "ARROW_STREAM", "total_chunk_count": chunks, "total_row_count": rowCount * int64(chunks),
					"schema": map[string]any{"column_count": 3, "columns": []map[string]any{
						{"name": "boolean", "type_name": "BOOLEAN", "type_text": "BOOLEAN", "position": 0},
						{"name": "float", "type_name": "FLOAT", "type_text": "FLOAT", "position": 1},
						{"name": "double", "type_name": "DOUBLE", "type_text": "DOUBLE", "position": 2},
					}},
				}, "result": result,
			})
		case request.Method == http.MethodGet && strings.HasSuffix(request.URL.Path, "/result/chunks/1") && nextChunk != nil:
			nextChunk(writer, request)
		case request.Method == http.MethodGet && strings.HasPrefix(request.URL.Path, "/cloudfetch/") && cloudFetch != nil:
			chunk, parseErr := strconv.Atoi(strings.TrimPrefix(request.URL.Path, "/cloudfetch/"))
			if parseErr != nil || chunk < 0 || chunk >= len(cloudFetch.chunks) {
				http.NotFound(writer, request)
				return
			}
			writer.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
			writer.Header().Set("Content-Length", strconv.Itoa(len(cloudFetch.chunks[chunk])))
			if _, writeErr := writer.Write(cloudFetch.chunks[chunk]); writeErr == nil {
				if flushErr := http.NewResponseController(writer).Flush(); flushErr != nil {
					test.Errorf("flush CloudFetch chunk %d: %v", chunk, flushErr)
					return
				}
				if cloudFetch.downloads.Add(1) == int32(len(cloudFetch.chunks)) {
					close(cloudFetch.downloaded)
				}
			}
		case request.Method == http.MethodDelete && strings.HasSuffix(request.URL.Path, "/statements/batch-statement"):
			defer closeStatement()
			_, _ = io.WriteString(writer, `{}`)
		default:
			_, _ = io.WriteString(writer, `{}`)
		}
	}))
	server.Config.ConnState = connections.update
	server.StartTLS()
	registerCleanup(func() {
		defer server.Close()
		if statementCreated {
			select {
			case <-statementClosed:
			case <-time.After(5 * time.Second):
				test.Error("CloseStatement DELETE did not arrive before server shutdown")
			}
		}
		deadline := time.Now().Add(2 * time.Second)
		var quietSince time.Time
		var seenAccepted uint64
		for {
			idle, accepted := connections.idle()
			now := time.Now()
			if !now.Before(deadline) {
				test.Error("TLS server connections did not become idle and quiet before shutdown")
				break
			}
			if !idle {
				quietSince = time.Time{}
			} else if quietSince.IsZero() || accepted != seenAccepted {
				quietSince = now
			} else if now.Sub(quietSince) >= 20*time.Millisecond {
				break
			}
			seenAccepted = accepted
			time.Sleep(time.Millisecond)
		}
	})
	enabled := false
	kernelBackend := New(Config{
		Host: server.URL, HTTPPath: "/sql/1.0/warehouses/batches", Auth: Auth{Mode: AuthPAT, Token: "batch-test-token"},
		TLSSkipVerify: true, Retry: &RetryConfig{MinWait: time.Millisecond, MaxWait: time.Millisecond}, RequestTimeout: 5 * time.Second,
		Telemetry: &TelemetryConfig{Enabled: &enabled},
	})
	require.NoError(test, kernelBackend.OpenSession(context.Background()))
	registerCleanup(func() { require.NoError(test, kernelBackend.CloseSession(context.Background())) })
	operation, err := kernelBackend.Execute(context.Background(), backend.ExecRequest{Query: "SELECT boolean, float, double FROM batches"})
	require.NoError(test, err)
	statementCreated = true
	registerCleanup(func() { _, closeErr := operation.Close(context.Background()); require.NoError(test, closeErr) })
	rows, err := operation.Results(context.Background(), callbacks)
	require.NoError(test, err)
	registerCleanup(func() { require.NoError(test, rows.Close()) })
	return rows.(*kernelRows)
}

func countBlockingFetches(rows *kernelRows) (*atomic.Int32, <-chan struct{}) {
	var count atomic.Int32
	blocking := make(chan struct{})
	var once sync.Once
	rows.beforeBlockingFetch = func() bool {
		count.Add(1)
		once.Do(func() { close(blocking) })
		return true
	}
	return &count, blocking
}

func guardedBatchTestCleanup(test *testing.T) (func(func()), *bool) {
	skip := new(bool)
	return func(cleanup func()) {
		test.Cleanup(func() {
			if !*skip {
				cleanup()
			}
		})
	}, skip
}

func TestKernelRowsBufferedBatches(test *testing.T) {
	var chunks []int
	var closedChunks int
	rows := openBatchTestRows(test, batchTestIPC(test, 3), nil, &dbsqlrows.TelemetryCallbacks{
		OnChunkFetched: func(count int, _ int64, _ int, _ int64, _ int32) { chunks = append(chunks, count) },
		OnClose: func(_ int64, count int, iterationErr, closeErr error) {
			closedChunks = count
			require.NoError(test, iterationErr)
			require.NoError(test, closeErr)
		},
	})
	blockingFetches, _ := countBlockingFetches(rows)
	want := [][]driver.Value{{true, float32(1.25), math.Inf(1)}, {false, float32(-2.5), math.SmallestNonzeroFloat64}, {nil, nil, nil}}
	values := make([]driver.Value, 3)
	for batch := 0; batch < 3; batch++ {
		for _, expected := range want {
			require.NoError(test, rows.Next(values))
			require.Equal(test, expected, values)
		}
	}
	require.ErrorIs(test, rows.Next(values), io.EOF)
	require.True(test, rows.eof)
	require.Nil(test, rows.cur)
	require.ErrorIs(test, rows.Next(values), io.EOF)
	require.Zero(test, blockingFetches.Load(), "buffered batches and EOF must come from try_next_batch")
	require.Equal(test, []int{1, 2, 3}, chunks)
	require.NoError(test, rows.Close())
	require.NoError(test, rows.Close())
	require.Equal(test, 3, closedChunks)
}

func TestKernelRowsCloudFetchBufferedChunks(test *testing.T) {
	// All eight fit in ResultConfig::default's 16-chunk window (kernel src/config.rs:1161 at c8113e4 and v1.5.0).
	const chunks = 8
	cloudFetch := &batchTestCloudFetch{chunks: make([][]byte, chunks), downloaded: make(chan struct{})}
	for chunk := range cloudFetch.chunks {
		cloudFetch.chunks[chunk] = batchTestChunkIPC(test, 1, chunk)
	}
	rows := newBatchTestRows(test, cloudFetch.chunks[0], nil, cloudFetch, nil, test.Cleanup)
	select {
	case <-cloudFetch.downloaded:
	case <-time.After(5 * time.Second):
		test.Fatal("CloudFetch downloads did not complete")
	}
	pendingProbes := 0
	rows.beforeBlockingFetch = func() bool {
		pendingProbes++
		return false
	}
	pollBatch := func() error {
		deadline := time.Now().Add(5 * time.Second)
		for {
			before := pendingProbes
			err := rows.nextBatch()
			if pendingProbes != before {
				require.ErrorIs(test, err, io.ErrNoProgress, "a pending probe must not block")
			}
			if !errors.Is(err, io.ErrNoProgress) || time.Now().After(deadline) {
				return err
			}
			time.Sleep(time.Millisecond)
		}
	}
	values := make([]driver.Value, 3)
	for chunk := 0; chunk < chunks; chunk++ {
		require.NoError(test, pollBatch(), "CloudFetch try must become ready for chunk %d", chunk)
		want := [][]driver.Value{
			{true, float32(chunk) + 1.25, math.Inf(1)},
			{false, float32(-2.5), math.SmallestNonzeroFloat64},
			{nil, nil, nil},
		}
		for _, expected := range want {
			require.NoError(test, rows.Next(values))
			require.Equal(test, expected, values)
		}
	}
	require.ErrorIs(test, pollBatch(), io.EOF)
	require.ErrorIs(test, rows.Next(values), io.EOF)
	require.EqualValues(test, chunks, cloudFetch.downloads.Load())
	require.Equal(test, chunks, rows.chunkCount)
	test.Logf("CloudFetch: %d chunks, %d rows, 0 blocking fetches; %d pending probes", chunks, chunks*3, pendingProbes)
}

func TestKernelRowsPendingBatch(test *testing.T) {
	for _, scenario := range []struct {
		name   string
		fail   bool
		cancel bool
	}{{name: "batch"}, {name: "error", fail: true}, {name: "cancel", cancel: true}} {
		test.Run(scenario.name, func(test *testing.T) {
			payload := batchTestIPC(test, 1)
			release := make(chan struct{})
			releaseChunk := sync.OnceFunc(func() { close(release) })
			done := make(chan struct{})
			started := false
			registerCleanup, skipCleanup := guardedBatchTestCleanup(test)
			defer func() {
				releaseChunk()
				if started {
					select {
					case <-done:
					case <-time.After(6 * time.Second):
						*skipCleanup = true
						test.Fatal("fetch goroutine did not exit")
					}
				}
			}()
			rows := newBatchTestRows(test, payload, func(writer http.ResponseWriter, request *http.Request) {
				select {
				case <-release:
				case <-request.Context().Done():
					return
				}
				if scenario.fail {
					writer.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(writer, `{"error_code":"BAD_REQUEST","message":"Invalid SessionHandle: batch-session"}`)
					return
				}
				_ = json.NewEncoder(writer).Encode(map[string]any{"chunk_index": 1, "row_offset": 3, "row_count": 3, "attachment": base64.StdEncoding.EncodeToString(payload)})
			}, nil, nil, registerCleanup)
			blockingFetches, blocking := countBlockingFetches(rows)
			for row := 0; row < 3; row++ {
				require.NoError(test, rows.Next(make([]driver.Value, 3)))
			}
			require.Zero(test, blockingFetches.Load())
			finished := make(chan error, 1)
			started = true
			// Chunk 1 remains blocked until release, so consuming the first batch reaches the fallback.
			go func() {
				defer close(done)
				finished <- rows.nextBatch()
			}()
			select {
			case <-blocking:
			case <-time.After(5 * time.Second):
				test.Fatal("nextBatch did not fall back to the blocking fetch")
			}
			select {
			case err := <-finished:
				test.Fatalf("pending fetch returned before provider progress: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			if scenario.cancel {
				rows.cancel()
			}
			releaseChunk()
			select {
			case err := <-finished:
				if scenario.fail {
					var kernelErr *KernelError
					require.ErrorAs(test, err, &kernelErr)
					require.Equal(test, statusInvalidArgument, kernelErr.Code)
					require.NotErrorIs(test, err, driver.ErrBadConn)
					require.False(test, rows.op.backend.SessionValid())
				} else {
					require.NoError(test, err)
					require.EqualValues(test, 3, rows.cur.NumRows())
				}
			case <-time.After(5 * time.Second):
				test.Fatal("blocking fallback did not finish")
			}
			require.EqualValues(test, 1, blockingFetches.Load())
			if scenario.cancel {
				require.ErrorIs(test, rows.nextBatch(), context.Canceled)
			}
		})
	}
}

func TestKernelRowsTryNextError(test *testing.T) {
	rows := &kernelRows{op: &kernelOp{backend: &KernelBackend{}}}
	err := rows.nextBatch()
	var kernelErr *KernelError
	require.ErrorAs(test, err, &kernelErr)
	require.Equal(test, statusInvalidArgument, kernelErr.Code)
	require.ErrorContains(test, err, "try_next_batch: pointers must not be null")
	require.NotErrorIs(test, err, driver.ErrBadConn)
	require.False(test, rows.eof)
}

func TestKernelRowsPrefetchErrorOnEitherPath(test *testing.T) {
	rows := openBatchTestRows(test, batchTestIPC(test, 1), func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(writer, `{"error_code":"BAD_REQUEST","message":"Invalid SessionHandle: batch-session"}`)
	}, nil)
	blockingFetches, _ := countBlockingFetches(rows)
	for row := 0; row < 3; row++ {
		require.NoError(test, rows.Next(make([]driver.Value, 3)))
	}
	err := rows.nextBatch()
	var kernelErr *KernelError
	require.ErrorAs(test, err, &kernelErr)
	require.Equal(test, statusInvalidArgument, kernelErr.Code)
	require.NotErrorIs(test, err, driver.ErrBadConn)
	require.False(test, rows.op.backend.SessionValid())
	require.LessOrEqual(test, blockingFetches.Load(), int32(1))
}

type batchTestConnection struct{ rows *kernelRows }

func (connection batchTestConnection) Driver() driver.Driver { return connection }
func (connection batchTestConnection) Open(string) (driver.Conn, error) {
	return connection, nil
}
func (connection batchTestConnection) Connect(context.Context) (driver.Conn, error) {
	return connection, nil
}
func (connection batchTestConnection) Close() error { return nil }
func (connection batchTestConnection) Prepare(string) (driver.Stmt, error) {
	return nil, errors.ErrUnsupported
}
func (connection batchTestConnection) Begin() (driver.Tx, error) {
	return nil, errors.ErrUnsupported
}
func (connection batchTestConnection) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return connection.rows, nil
}

func TestKernelRowsCloseDuringFallback(test *testing.T) {
	payload := batchTestIPC(test, 1)
	release := make(chan struct{})
	releaseChunk := sync.OnceFunc(func() { close(release) })
	var workers []<-chan struct{}
	registerCleanup, skipCleanup := guardedBatchTestCleanup(test)
	defer func() {
		releaseChunk()
		for _, worker := range workers {
			select {
			case <-worker:
			case <-time.After(6 * time.Second):
				*skipCleanup = true
				test.Fatal("rows worker did not exit")
			}
		}
	}()
	rows := newBatchTestRows(test, payload, func(writer http.ResponseWriter, request *http.Request) {
		select {
		case <-release:
		case <-request.Context().Done():
			return
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"chunk_index": 1, "row_offset": 3, "row_count": 3, "attachment": base64.StdEncoding.EncodeToString(payload)})
	}, nil, nil, registerCleanup)
	blockingFetches, blocking := countBlockingFetches(rows)
	database := sql.OpenDB(batchTestConnection{rows: rows})
	registerCleanup(func() { require.NoError(test, database.Close()) })
	result, err := database.QueryContext(context.Background(), "SELECT buffered")
	require.NoError(test, err)
	registerCleanup(func() { require.NoError(test, result.Close()) })
	for row := 0; row < 3; row++ {
		require.True(test, result.Next())
	}
	require.Zero(test, blockingFetches.Load())
	fetched := make(chan struct{})
	workers = append(workers, fetched)
	// Chunk 1 remains blocked until release, so Next must use the blocking fallback.
	go func() {
		defer close(fetched)
		result.Next()
	}()
	select {
	case <-blocking:
	case <-time.After(5 * time.Second):
		test.Fatal("Next did not fall back to the blocking fetch")
	}
	closed := make(chan struct{})
	closeError := make(chan error, 1)
	workers = append(workers, closed)
	go func() {
		defer close(closed)
		closeError <- result.Close()
	}()
	select {
	case err := <-closeError:
		test.Fatalf("Close returned while native fetch was pending: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	releaseChunk()
	select {
	case err := <-closeError:
		require.NoError(test, err)
	case <-time.After(5 * time.Second):
		test.Fatal("Close did not finish after provider progress")
	}
	select {
	case <-fetched:
	case <-time.After(5 * time.Second):
		test.Fatal("Next did not finish after provider progress")
	}
	require.EqualValues(test, 1, blockingFetches.Load())
	require.True(test, rows.closed)
	require.Nil(test, rows.cur)
	require.False(test, result.Next())
	require.NoError(test, result.Err())
}

func TestKernelRowsCancelBeforeBufferedBatch(test *testing.T) {
	rows := openBatchTestRows(test, batchTestIPC(test, 3), nil, nil)
	require.NoError(test, rows.nextBatch())
	current := rows.cur
	rows.cancel()
	require.ErrorIs(test, rows.nextBatch(), context.Canceled)
	require.Same(test, current, rows.cur)
	require.Equal(test, 1, rows.chunkCount)
	require.NoError(test, rows.Close())
	require.Nil(test, rows.cur)
	require.ErrorIs(test, rows.Next(make([]driver.Value, 3)), io.EOF)
}

func BenchmarkKernelRowsBuffered(benchmark *testing.B) {
	const batches = 4096
	payload := batchTestIPC(benchmark, batches)
	var cleanups []func()
	cleanup := func() {
		for len(cleanups) > 0 {
			index := len(cleanups) - 1
			closeResource := cleanups[index]
			cleanups[index] = nil
			cleanups = cleanups[:index]
			closeResource()
		}
	}
	defer cleanup()
	benchmark.ReportAllocs()
	benchmark.ResetTimer()
	for iteration := 0; iteration < benchmark.N; iteration++ {
		benchmark.StopTimer()
		rows := newBatchTestRows(benchmark, payload, nil, nil, nil, func(closeResource func()) {
			cleanups = append(cleanups, closeResource)
		})
		benchmark.StartTimer()
		for batch := 0; batch < batches; batch++ {
			require.NoError(benchmark, rows.nextBatch())
		}
		require.ErrorIs(benchmark, rows.nextBatch(), io.EOF)
		benchmark.StopTimer()
		cleanup()
	}
	benchmark.ReportMetric(float64(benchmark.Elapsed().Nanoseconds())/float64(benchmark.N*batches), "ns/batch")
}
