//go:build cgo && databricks_kernel && databricks_kernel_musl && linux

package kernel

// The musl archives link only with a musl C toolchain. Fail at compile time with
// the fix instead of at link time with a glibc toolchain.

/*
#include <features.h>
#ifdef __GLIBC__
#error "databricks_kernel_musl needs a musl C toolchain, such as Alpine gcc or zig cc -target <arch>-linux-musl; without the tag, the glibc kernel archive is linked"
#endif
*/
import "C"
