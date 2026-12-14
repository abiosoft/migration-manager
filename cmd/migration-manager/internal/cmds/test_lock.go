package cmds

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

type migrationTestLock struct {
	file *os.File
}

func acquireMigrationTestLock(directory string) (*migrationTestLock, error) {
	path := filepath.Join(directory, ".run.lock")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}

	err = lockMigrationTestFile(file)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("Cannot lock %q; another test or recovery may be active: %w", path, err)
	}

	return &migrationTestLock{file: file}, nil
}

func (l *migrationTestLock) runID() (string, error) {
	content, err := io.ReadAll(io.NewSectionReader(l.file, 0, 128))
	if err != nil {
		return "", err
	}

	id := strings.TrimSpace(string(content))
	if id == "" {
		return "", nil
	}

	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return "", fmt.Errorf("Invalid run ID in %q", l.file.Name())
	}

	return id, nil
}

func (l *migrationTestLock) setRunID(id string) error {
	content := []byte(id)
	if id != "" {
		content = append(content, '\n')
	}

	_, err := l.file.WriteAt(content, 0)
	if err != nil {
		return err
	}

	err = l.file.Truncate(int64(len(content)))
	if err != nil {
		return err
	}

	err = l.file.Sync()
	if err != nil {
		return err
	}

	return syncMigrationTestDirectory(filepath.Dir(l.file.Name()))
}

func (l *migrationTestLock) checkPending(directory string) error {
	id, err := l.runID()
	if err != nil || id == "" {
		return err
	}

	record, err := readMigrationTestRecord(directory, id)
	if err == nil && len(record.PendingCleanup) == 0 && migrationTestTerminal(record.Status) && !record.CompletedAt.IsZero() {
		return l.setRunID("")
	}

	return fmt.Errorf("Run %s requires recovery; use migration-manager test recover %s --results-dir %q", id, id, directory)
}
