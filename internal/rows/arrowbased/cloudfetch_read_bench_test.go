package arrowbased

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
)

func BenchmarkCloudFetchKnownLength(b *testing.B) {
	for _, size := range []int{1 << 20, 8 << 20, 16 << 20, 20 << 20, 21 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			benchmarkCloudFetch(b, size, false)
		})
	}
}

func BenchmarkCloudFetchSmall(b *testing.B) {
	for _, size := range []int{64 << 10, (64 << 10) + 1, 128 << 10, (256 << 10) - 1, 256 << 10, (256 << 10) + 1, 512 << 10} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			benchmarkCloudFetch(b, size, false)
		})
	}
}

func BenchmarkCloudFetchConcurrent(b *testing.B) {
	for _, size := range []int{8 << 20, 20 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			benchmarkCloudFetch(b, size, true)
		})
	}
}

func benchmarkCloudFetch(b *testing.B, size int, parallel bool) {
	payload := bytes.Repeat([]byte{0x7f}, size)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(size))
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	link := &cli_service.TSparkArrowResultLink{FileLink: server.URL, ExpiryTime: time.Now().Add(time.Hour).Unix()}
	client := server.Client()
	download := func() {
		result, err := fetchBatchBytes(context.Background(), link, 0, 0, client, 0, 0, 0)
		if err != nil || len(result) != size || result[0] != 0x7f || result[len(result)-1] != 0x7f {
			b.Errorf("bad response: len=%d err=%v", len(result), err)
		}
	}
	b.ReportAllocs()
	b.SetBytes(int64(size))
	b.ResetTimer()
	if parallel {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				download()
			}
		})
	} else {
		for i := 0; i < b.N; i++ {
			download()
		}
	}
}

// The actual downloader must preserve chunked, truncated, and exact-body semantics.
func TestCloudFetchReadResponseSized(t *testing.T) {
	const probe = 64 << 10
	const cap = 20 << 20
	for _, tc := range []struct {
		name    string
		size    int
		length  int64
		wantErr bool
	}{
		{"small", 7, 7, false},
		{"unknown", 100000, -1, false},
		{"empty", 0, 0, false},
		{"probe-boundary", probe, probe, false},
		{"above-probe", probe + 1, probe + 1, false},
		{"below-min", (256 << 10) - 1, (256 << 10) - 1, false},
		{"at-min", 256 << 10, 256 << 10, false},
		{"above-min", (256 << 10) + 1, (256 << 10) + 1, false},
		{"below-cap", cap - 1, cap - 1, false},
		{"at-cap", cap, cap, false},
		{"above-cap", cap + 1, cap + 1, false},
		{"truncated-small", 7, 100, true},
		{"truncated-empty-max-hint", 0, cap, true},
		{"truncated-before-probe", probe - 1, cap, true},
		{"truncated-at-probe", probe, cap, true},
		{"truncated-after-probe", probe + 1, cap, true},
		{"truncated-above-cap", 7, cap + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := bytes.Repeat([]byte{0x7f}, tc.size)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.length >= 0 {
					w.Header().Set("Content-Length", fmt.Sprint(tc.length))
				} else {
					w.(http.Flusher).Flush()
				}
				_, _ = w.Write(payload)
			}))
			defer server.Close()
			link := &cli_service.TSparkArrowResultLink{FileLink: server.URL, ExpiryTime: time.Now().Add(time.Hour).Unix()}
			result, err := fetchBatchBytes(context.Background(), link, 0, 0, server.Client(), 0, 0, 0)
			if tc.wantErr {
				if err == nil || result != nil {
					t.Fatalf("truncated body reported success: len=%d err=%v", len(result), err)
				}
				return
			}
			if err != nil || !bytes.Equal(result, payload) {
				t.Fatalf("got len=%d err=%v, want %d bytes", len(result), err, len(payload))
			}
		})
	}
}

func TestCloudFetchReadConcurrent(t *testing.T) {
	const workers = 8
	const size = 1 << 20
	// Require all handlers to be active before any responds. Distinct
	// payloads detect accidental sharing or corruption across downloads.
	var arrived atomic.Int32
	ready := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if arrived.Add(1) == workers {
			close(ready)
		}
		select {
		case <-ready:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(size))
		_, _ = w.Write(bytes.Repeat([]byte{r.URL.Path[1]}, size))
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			link := &cli_service.TSparkArrowResultLink{FileLink: fmt.Sprintf("%s/%d", server.URL, i), ExpiryTime: time.Now().Add(time.Hour).Unix()}
			got, err := fetchBatchBytes(ctx, link, 0, 0, server.Client(), 0, 0, 0)
			if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{byte('0' + i)}, size)) {
				t.Errorf("worker %d: len=%d err=%v", i, len(got), err)
			}
		}(i)
	}
	wg.Wait()
}

func TestCloudFetchReadRetryAfterTruncation(t *testing.T) {
	for _, truncated := range []int{7, (64 << 10) + 1} {
		t.Run(fmt.Sprint(truncated), func(t *testing.T) {
			payload := bytes.Repeat([]byte{0x7f}, 1<<20)
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
				if attempts.Add(1) == 1 {
					_, _ = w.Write(payload[:truncated])
					return
				}
				_, _ = w.Write(payload)
			}))
			defer server.Close()
			link := &cli_service.TSparkArrowResultLink{FileLink: server.URL, ExpiryTime: time.Now().Add(time.Hour).Unix()}
			result, err := fetchBatchBytes(context.Background(), link, 0, 0, server.Client(), 1, time.Millisecond, time.Millisecond)
			if err != nil || !bytes.Equal(result, payload) || attempts.Load() != 2 {
				t.Fatalf("len=%d attempts=%d err=%v", len(result), attempts.Load(), err)
			}
		})
	}
}

// Benchmark the error path separately: a short response must not trigger
// a full advertised-size allocation before data arrives.
func BenchmarkCloudFetchTruncatedHint(b *testing.B) {
	const hint = 20 << 20
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(hint))
		_, _ = io.WriteString(w, "short")
	}))
	defer server.Close()
	link := &cli_service.TSparkArrowResultLink{FileLink: server.URL, ExpiryTime: time.Now().Add(time.Hour).Unix()}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := fetchBatchBytes(context.Background(), link, 0, 0, server.Client(), 0, 0, 0); err == nil {
			b.Fatal("expected truncated-body error")
		}
	}
}

// A custom HTTP transport can supply a length hint that disagrees with the
// body. The hint must not impose a limit or change the reader's EOF semantics.
type cloudFetchReadTransport func(*http.Request) (*http.Response, error)

func (f cloudFetchReadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestCloudFetchReadLengthHintOnly(t *testing.T) {
	const probe = 64 << 10
	for _, size := range []int{7, probe, (256 << 10) + 1024} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			payload := bytes.Repeat([]byte{0x42}, size)
			client := &http.Client{Transport: cloudFetchReadTransport(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        make(http.Header),
					ContentLength: 256 << 10,
					Body:          io.NopCloser(bytes.NewReader(payload)),
					Request:       req,
				}, nil
			})}
			link := &cli_service.TSparkArrowResultLink{FileLink: "https://example.invalid/result", ExpiryTime: time.Now().Add(time.Hour).Unix()}
			got, err := fetchBatchBytes(context.Background(), link, 0, 0, client, 0, 0, 0)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("len=%d err=%v, want %d bytes", len(got), err, len(payload))
			}
		})
	}
}
