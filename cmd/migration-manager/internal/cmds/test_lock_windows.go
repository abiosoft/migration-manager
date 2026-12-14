//go:build windows

package cmds

import (
	"os"

	"golang.org/x/sys/windows"
)

func lockMigrationTestFile(file *os.File) error {
	return windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &windows.Overlapped{})
}

func syncMigrationTestDirectory(path string) error {
	return nil
}
