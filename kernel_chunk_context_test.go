//go:build cgo && databricks_kernel

package dbsql

import (
	"context"
	"crypto/tls"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestKernelResultChunkRetainsQueryContext(t *testing.T) {
	t.Run("inline chunk", func(t *testing.T) { testKernelResultFetchContext(t, false) })
	t.Run("CloudFetch link page", func(t *testing.T) { testKernelResultFetchContext(t, true) })
}

func testKernelResultFetchContext(t *testing.T, cloud bool) {
	t.Helper()
	type contextKey struct{}
	_, first := cloudFetchArrowFixture(t, []int64{1, 2})
	_, second := cloudFetchArrowFixture(t, []int64{3, 4})
	ca, caKey, caPEM := makeMTLSTestCA(t)
	serverCert := makeMTLSTestLeaf(t, ca, caKey, "127.0.0.1", net.ParseIP("127.0.0.1"))
	var submitted atomic.Bool
	allowFetch := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(allowFetch) })
	chunkValues := make(chan string, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
			_, _ = io.WriteString(w, `{"session_id":"chunk-context"}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/statements"):
			submitted.Store(true)
			result := map[string]any{"chunk_index": 0, "row_offset": 0, "row_count": 2, "next_chunk_index": 1, "attachment": base64.StdEncoding.EncodeToString(first)}
			if cloud {
				result = map[string]any{"external_links": []map[string]any{{"external_link": "https://" + r.Host + "/cloud/0", "expiration": "2099-01-01T00:00:00Z", "chunk_index": 0, "row_offset": 0, "row_count": 2, "byte_count": len(first), "next_chunk_index": 1}}}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"statement_id": "s", "status": map[string]any{"state": "SUCCEEDED"},
				"manifest": map[string]any{"format": "ARROW_STREAM", "total_chunk_count": 2, "total_row_count": 4,
					"schema": map[string]any{"column_count": 1, "columns": []map[string]any{{"name": "id", "type_name": "BIGINT", "type_text": "BIGINT", "position": 0}}}},
				"result": result,
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/result/chunks/1"):
			select {
			case chunkValues <- r.Header.Get("X-Context-Value"):
			default:
			}
			if cloud {
				_ = json.NewEncoder(w).Encode(map[string]any{"external_links": []map[string]any{{"external_link": "https://" + r.Host + "/cloud/1", "expiration": "2099-01-01T00:00:00Z", "chunk_index": 1, "row_offset": 2, "row_count": 2, "byte_count": len(second)}}})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{"chunk_index": 1, "row_offset": 2, "row_count": 2, "attachment": base64.StdEncoding.EncodeToString(second)})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/cloud/0":
			w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
			_, _ = w.Write(first)
		case r.Method == http.MethodGet && r.URL.Path == "/cloud/1":
			w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
			_, _ = w.Write(second)
		case r.Method == http.MethodDelete:
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert.tlsCert}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	defer srv.Close()
	provider := kernelContextAuthenticator(func(r *http.Request) error {
		if submitted.Load() && !cloud {
			select {
			case <-allowFetch:
			case <-time.After(5 * time.Second):
				return context.DeadlineExceeded
			}
		}
		value, _ := r.Context().Value(contextKey{}).(string)
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("X-Context-Value", value)
		return nil
	})
	connector, err := NewConnector(WithServerHostname(srv.Listener.Addr().String()),
		WithHTTPPath("/sql/1.0/warehouses/hermetic"), WithAuthenticator(provider),
		WithUseKernel(true), WithRetries(-1, 0, 0), WithKernelTrustedCerts(caPEM))
	require.NoError(t, err)
	conn, err := connector.Connect(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "query-value"))
	rows, err := conn.(driver.QueryerContext).QueryContext(ctx, "SELECT id", nil)
	require.NoError(t, err)
	defer rows.Close()
	cancel()
	release.Do(func() { close(allowFetch) })
	var got []int64
	for {
		dest := make([]driver.Value, 1)
		err := rows.Next(dest)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		got = append(got, dest[0].(int64))
	}
	require.Equal(t, []int64{1, 2, 3, 4}, got)
	select {
	case value := <-chunkValues:
		require.Equal(t, "query-value", value, "chunk GET must authenticate with the query's context")
	case <-time.After(2 * time.Second):
		t.Fatal("chunk GET did not arrive")
	}
}
