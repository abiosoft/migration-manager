//go:build linux || darwin

package cmds

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func lockMigrationTestFile(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}

func syncMigrationTestDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}

	return errors.Join(directory.Sync(), directory.Close())
}
