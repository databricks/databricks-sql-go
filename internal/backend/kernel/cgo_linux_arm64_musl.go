//go:build cgo && databricks_kernel && databricks_kernel_musl && linux && arm64

package kernel

// linux/arm64 musl link wiring: blank-import the external per-platform module
// github.com/databricks/databricks-sql-kernel-bindings/lib/linux_arm64_musl (databricks-sql-kernel-bindings) so cgo collects its
// `#cgo LDFLAGS` at link time and pulls the musl libdatabricks_sql_kernel.a into
// the binary. Same build constraint as that module's prebuilt.go.
import _ "github.com/databricks/databricks-sql-kernel-bindings/lib/linux_arm64_musl"
