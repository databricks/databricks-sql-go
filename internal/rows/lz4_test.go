package rows

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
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
	"github.com/databricks/databricks-sql-go/v2/internal/client"
	"github.com/databricks/databricks-sql-go/v2/internal/config"
	dbsqlrows "github.com/databricks/databricks-sql-go/v2/rows"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"
)

func TestRowsResultCompression(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues([]int64{7, 0, 9}, []bool{true, false, true})
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 3)
	column.Release()
	var full bytes.Buffer
	writer := ipc.NewWriter(&full, ipc.WithSchema(schema))
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	record.Release()
	// A stream starts with the continuation token and padded schema metadata.
	require.Equal(t, []byte{0xff, 0xff, 0xff, 0xff}, full.Bytes()[:4])
	schemaEnd := 8 + int(binary.LittleEndian.Uint32(full.Bytes()[4:8]))
	schemaBytes := full.Bytes()[:schemaEnd]
	compressed, uncompressed := true, false

	for name, flag := range map[string]*bool{
		"compressed": &compressed, "uncompressed": &uncompressed, "omitted flag": nil,
	} {
		for _, cloud := range []bool{false, true} {
			payload := full.Bytes()[schemaEnd:]
			format := cli_service.TSparkRowSetType_ARROW_BASED_SET
			if cloud {
				payload = full.Bytes()
				format = cli_service.TSparkRowSetType_URL_BASED_SET
			}
			if flag != nil && *flag {
				var encoded bytes.Buffer
				compressor := lz4.NewWriter(&encoded)
				_, err := compressor.Write(payload)
				require.NoError(t, err)
				require.NoError(t, compressor.Close())
				payload = encoded.Bytes()
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(payload)
			}))
			metadata := &cli_service.TGetResultSetMetadataResp{
				ResultFormat: &format, ArrowSchema: schemaBytes, Lz4Compressed: flag,
				Schema: &cli_service.TTableSchema{Columns: []*cli_service.TColumnDesc{{
					ColumnName: "value", TypeDesc: &cli_service.TTypeDesc{Types: []*cli_service.TTypeEntry{{
						PrimitiveEntry: &cli_service.TPrimitiveTypeEntry{Type: cli_service.TTypeId_BIGINT_TYPE},
					}}},
				}}},
			}
			page := func(offset int64) *cli_service.TFetchResultsResp {
				rowSet := &cli_service.TRowSet{StartRowOffset: offset}
				if cloud {
					rowSet.ResultLinks = []*cli_service.TSparkArrowResultLink{{
						FileLink: server.URL, StartRowOffset: offset, RowCount: 3,
						ExpiryTime: time.Now().Add(time.Hour).UnixMilli(),
					}}
				} else {
					rowSet.ArrowBatches = []*cli_service.TSparkArrowBatch{{Batch: payload, RowCount: 3}}
				}
				more := offset == 0
				return &cli_service.TFetchResultsResp{ResultSetMetadata: metadata, Results: rowSet, HasMoreRows: &more}
			}
			for _, direct := range []bool{false, true} {
				for _, api := range []string{"rows", "batches", "ipc"} {
					t.Run(fmt.Sprintf("%s/cloud=%t/direct=%t/%s", name, cloud, direct, api), func(t *testing.T) {
						ctx := context.Background()
						cfg := config.WithDefaults()
						cfg.UseLz4Compression = true
						var directResults *cli_service.TSparkDirectResults
						offset := int64(0)
						if direct {
							directResults = &cli_service.TSparkDirectResults{ResultSetMetadata: metadata, ResultSet: page(0)}
							offset = 3
						}
						service := &client.TestClient{
							FnGetResultSetMetadata: func(context.Context, *cli_service.TGetResultSetMetadataReq) (*cli_service.TGetResultSetMetadataResp, error) {
								return metadata, nil
							},
							FnFetchResults: func(context.Context, *cli_service.TFetchResultsReq) (*cli_service.TFetchResultsResp, error) {
								if offset >= 6 {
									return nil, fmt.Errorf("unexpected fetch at offset %d", offset)
								}
								response := page(offset)
								offset += 3
								return response, nil
							},
							FnCloseOperation: func(context.Context, *cli_service.TCloseOperationReq) (*cli_service.TCloseOperationResp, error) {
								return &cli_service.TCloseOperationResp{}, nil
							},
						}
						result, err := NewRows(ctx, nil, service, cfg, directResults, nil)
						require.NoError(t, err)
						defer func() { require.NoError(t, result.Close()) }()
						var values []driver.Value
						appendBatch := func(batch arrow.RecordBatch) {
							col := batch.Column(0).(*array.Int64)
							for row := 0; row < col.Len(); row++ {
								if col.IsNull(row) {
									values = append(values, nil)
								} else {
									values = append(values, col.Value(row))
								}
							}
						}
						switch api {
						case "rows":
							dest := make([]driver.Value, 1)
							for err := result.Next(dest); err != io.EOF; err = result.Next(dest) {
								require.NoError(t, err)
								values = append(values, dest[0])
							}
						case "batches":
							iter, err := result.(dbsqlrows.Rows).GetArrowBatches(ctx)
							require.NoError(t, err)
							defer iter.Close()
							for iter.HasNext() {
								batch, err := iter.Next()
								require.NoError(t, err)
								appendBatch(batch)
								batch.Release()
							}
						case "ipc":
							iter, err := result.(dbsqlrows.Rows).GetArrowIPCStreams(ctx)
							require.NoError(t, err)
							defer iter.Close()
							for iter.HasNext() {
								stream, err := iter.Next()
								require.NoError(t, err)
								reader, err := ipc.NewReader(stream)
								require.NoError(t, err)
								for reader.Next() {
									appendBatch(reader.RecordBatch())
								}
								require.NoError(t, reader.Err())
								reader.Release()
							}
						}
						require.Equal(t, []driver.Value{int64(7), nil, int64(9), int64(7), nil, int64(9)}, values)
						require.True(t, cfg.UseLz4Compression, "decoding must not change connection capability")
					})
				}
			}
			server.Close()
		}
	}
}
