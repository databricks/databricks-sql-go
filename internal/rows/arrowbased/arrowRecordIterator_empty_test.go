package arrowbased

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	"github.com/stretchr/testify/require"
)

// An IPC stream containing a schema and EOS, but no record batches, is valid.
// It must not terminate a multi-file result before later files are consumed.
func TestArrowRecordIteratorSchemaOnlyCloudFetch(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	makeIPC := func(start, count int64) []byte {
		var buf bytes.Buffer
		writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
		if count >= 0 {
			b := array.NewInt64Builder(memory.DefaultAllocator)
			defer b.Release()
			for i := int64(0); i < count; i++ {
				b.Append(start + i)
			}
			col := b.NewArray()
			defer col.Release()
			record := array.NewRecordBatch(schema, []arrow.Array{col}, count)
			defer record.Release()
			require.NoError(t, writer.Write(record))
		}
		require.NoError(t, writer.Close())
		return buf.Bytes()
	}
	for _, tc := range []struct {
		name   string
		counts []int64 // -1: schema-only IPC, -2: HTTP failure, 0: zero-row record
	}{
		{"leading", []int64{-1, 1024}},
		{"middle", []int64{1024, -1, 1024}},
		{"consecutive", []int64{-1, -1, 1024, -1, 1024}},
		{"trailing", []int64{1024, -1}},
		{"all_empty", []int64{-1, -1}},
		{"zero_row_record_is_preserved", []int64{-1, 0, 1024}},
		{"ordinary", []int64{1024, 1024}},
		{"failure_after_empty", []int64{1024, -1, -2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := make(map[string][]byte)
			var wantRows, wantRecords int64
			wantFailure := false
			for i, count := range tc.counts {
				if count == -2 {
					wantFailure = true
					continue
				}
				files[fmt.Sprintf("/%d", i)] = makeIPC(wantRows, count)
				if count >= 0 {
					wantRows += count
					wantRecords++
				}
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if data, ok := files[r.URL.Path]; ok {
					_, _ = w.Write(data)
				} else {
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := config.WithDefaults()
			cfg.MaxDownloadThreads = 3
			cfg.UseLz4Compression = false
			cfg.HTTPClient = server.Client()
			var links []*cli_service.TSparkArrowResultLink
			var offset int64
			for i, count := range tc.counts {
				rows := max(count, 0)
				links = append(links, &cli_service.TSparkArrowResultLink{
					FileLink:       server.URL + fmt.Sprintf("/%d", i),
					ExpiryTime:     time.Now().Add(time.Hour).Unix(),
					StartRowOffset: offset,
					RowCount:       rows,
				})
				offset += rows
			}
			batches, err := NewCloudBatchIterator(ctx, links, 0, nil, cfg, nil)
			require.Nil(t, err)
			iterator := NewArrowRecordIterator(ctx, nil, batches, nil, *cfg)
			defer iterator.Close()

			var gotRows, gotRecords int64
			var terminalErr error
			for i := 0; i <= len(tc.counts); i++ {
				rec, nextErr := iterator.Next()
				if nextErr != nil {
					require.Nil(t, rec)
					terminalErr = nextErr
					break
				}
				require.NotNil(t, rec)
				col := rec.Column(0).(*array.Int64)
				for i := 0; i < col.Len(); i++ {
					require.Equal(t, gotRows+int64(i), col.Value(i))
				}
				gotRows += rec.NumRows()
				gotRecords++
				rec.Release()
			}
			require.Equal(t, wantRows, gotRows, "row count")
			require.Equal(t, wantRecords, gotRecords, "record batch count")
			if wantFailure {
				require.ErrorContains(t, terminalErr, "HTTP error 404")
			} else {
				require.Equal(t, io.EOF, terminalErr)
				require.False(t, iterator.HasNext(), "EOF must mean exhausted")
			}
		})
	}
}
