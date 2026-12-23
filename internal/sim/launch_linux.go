// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"os"
	"syscall"
)

// dieWithParent has the kernel kill this process when the thread that
// started it ends. The simulator locks no goroutine to a thread, so its
// threads live as long as it does.
func dieWithParent() error {
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, syscall.PR_SET_PDEATHSIG, uintptr(syscall.SIGKILL), 0); errno != 0 {
		return os.NewSyscallError("prctl", errno)
	}
	return nil
}
