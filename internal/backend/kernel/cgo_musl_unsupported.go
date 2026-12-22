//go:build cgo && databricks_kernel && databricks_kernel_musl && !linux

package kernel

// The musl archives exist only for Linux. On any other GOOS the tag would be
// ignored and that platform's archive linked; fail at compile time instead.
const _ = databricks_kernel_musl_is_linux_only
