//go:build cgo && databricks_kernel && !databricks_kernel_musl && linux

package kernel

// Without databricks_kernel_musl, the Linux archives are built against glibc and
// do not link with a musl C toolchain. Fail at compile time with the fix instead
// of at link time with undefined glibc symbols.

/*
#include <features.h>
#ifndef __GLIBC__
#error "the C toolchain is not glibc; to link the musl kernel archive, build with -tags databricks_kernel,databricks_kernel_musl"
#endif
*/
import "C"
