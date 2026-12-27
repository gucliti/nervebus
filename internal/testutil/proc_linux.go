package testutil

import "syscall"

// ChildAttr returns the attributes for a test's helper process (nats-server, bridge): it
// gets its own process group and is killed by the kernel if the test binary dies, so an
// interrupted run leaves no orphans.
func ChildAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}
