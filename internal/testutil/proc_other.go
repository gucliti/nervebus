//go:build !linux

package testutil

import "syscall"

// ChildAttr is nil where the kernel has no parent-death signal.
func ChildAttr() *syscall.SysProcAttr { return nil }
