//go:build cgo && databricks_kernel && e2e

package dbsql

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/driverctx"
	"github.com/stretchr/testify/require"
)

func TestKernelE2EVolumePutGetRemove(t *testing.T) {
	volume := os.Getenv("DATABRICKS_PECOTESTING_VOLUME_PATH")
	if volume == "" {
		t.Skip("set DATABRICKS_PECOTESTING_VOLUME_PATH, such as /Volumes/main/default/e2etests, to run")
	}
	db := kernelTestDB(t)
	t.Cleanup(func() { _ = db.Close() })
	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, "source.csv"), []byte("id\n1\n"), 0o600))
	object := fmt.Sprintf("%s/kernel_go_%d.csv", volume, time.Now().UnixNano())
	ctx := driverctx.NewContextWithStagingInfo(context.Background(), []string{directory})

	_, err := db.ExecContext(ctx, fmt.Sprintf("PUT '%s' INTO '%s' OVERWRITE", filepath.Join(directory, "source.csv"), object))
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = db.ExecContext(ctx, fmt.Sprintf("REMOVE '%s'", object)) })
	_, err = db.ExecContext(ctx, fmt.Sprintf("GET '%s' TO '%s'", object, filepath.Join(directory, "target.csv")))
	require.NoError(t, err)
	content, err := fs.ReadFile(os.DirFS(directory), "target.csv")
	require.NoError(t, err)
	require.Equal(t, "id\n1\n", string(content))
	_, err = db.ExecContext(ctx, fmt.Sprintf("REMOVE '%s'", object))
	require.NoError(t, err)
}
