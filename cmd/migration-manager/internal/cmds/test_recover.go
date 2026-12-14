package cmds

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/FuturFusion/migration-manager/shared/api"
)

type migrationTestRecovery struct {
	StartedAt      time.Time `json:"started_at"`
	CompletedAt    time.Time `json:"completed_at"`
	PreviousStatus string    `json:"previous_status"`
	Error          string    `json:"error,omitempty"`
}

type cmdTestRecover struct {
	global         *CmdGlobal
	flagResultsDir string
	flagTimeout    time.Duration
}

func migrationTestTerminal(status string) bool {
	switch status {
	case "prepared", "migration_complete", "checks_passed", "failed", "timed_out", "interrupted", "recovered", "recovery_failed":
		return true
	default:
		return false
	}
}

func (c *cmdTestRecover) Command() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "recover <run-id>",
		Short: "Clean up an interrupted run using its saved journal",
		Args:  cobra.ExactArgs(1),
		RunE:  c.Run,
	}

	cmd.Flags().StringVar(&c.flagResultsDir, "results-dir", "migration-test-results", "Directory containing the interrupted run")
	cmd.Flags().DurationVar(&c.flagTimeout, "timeout", 5*time.Minute, "Maximum recovery duration")
	return cmd
}

func readMigrationTestRecord(directory string, id string) (*migrationTestRecord, error) {
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return nil, fmt.Errorf("Run ID must be a canonical UUID")
	}

	content, err := os.ReadFile(filepath.Join(directory, id, "record.json"))
	if err != nil {
		return nil, err
	}

	var record migrationTestRecord
	err = json.Unmarshal(content, &record)
	if err != nil {
		return nil, err
	}

	if record.SchemaVersion != migrationTestSchemaVersion || record.ID != id {
		return nil, fmt.Errorf("Record identity or schema does not support automated recovery")
	}

	if len(record.PendingCleanup) > 0 && slices.Contains([]string{"prepared", "checks_passed", "migration_complete", "recovered"}, record.Status) {
		return nil, fmt.Errorf("Successful record has an inconsistent cleanup journal")
	}

	pending := map[string]bool{}
	for _, name := range record.PendingCleanup {
		if name == "" || pending[name] || !slices.Contains(record.BatchNames, name) {
			return nil, fmt.Errorf("Invalid cleanup journal for batch %q", name)
		}

		pending[name] = true
	}

	return &record, nil
}

func (c *cmdTestPrepare) serverEndpoint() (string, error) {
	remote := c.global.GetDefaultRemote()
	if !c.global.FlagForceLocal && strings.HasPrefix(remote.Addr, "https://") {
		endpoint, err := url.Parse(remote.Addr)
		if err != nil {
			return "", err
		}

		return endpoint.Scheme + "://" + endpoint.Host, nil
	}

	return "unix:" + filepath.Clean(c.global.os.GetUnixSocket()), nil
}

func (c *cmdTestRecover) Run(cmd *cobra.Command, args []string) (runErr error) {
	if c.flagTimeout <= 0 || strings.TrimSpace(c.flagResultsDir) == "" {
		return fmt.Errorf("Recovery timeout must be positive and results directory must not be empty")
	}

	lock, err := acquireMigrationTestLock(c.flagResultsDir)
	if err != nil {
		return err
	}

	defer func() { runErr = errors.Join(runErr, lock.file.Close()) }()
	activeID, err := lock.runID()
	if err != nil {
		return err
	}

	if activeID != "" && activeID != args[0] {
		return fmt.Errorf("Run %q is pending; cannot recover %q", activeID, args[0])
	}

	record, err := readMigrationTestRecord(c.flagResultsDir, args[0])
	if err != nil {
		return err
	}

	if len(record.PendingCleanup) == 0 && migrationTestTerminal(record.Status) && !record.CompletedAt.IsZero() {
		record.logf(cmd.OutOrStderr(), "Run %s has no pending cleanup", record.ID)
		err = writeMigrationTestRecord(filepath.Join(c.flagResultsDir, record.ID, "record.json"), record)
		if err != nil {
			return err
		}

		if record.ReportError != "" {
			record.logf(cmd.ErrOrStderr(), "Warning: %s", record.ReportError)
		}

		return lock.setRunID("")
	}

	if activeID != record.ID {
		return fmt.Errorf("Run %q does not own the pending-run marker", record.ID)
	}

	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, c.flagTimeout)
	defer cancel()

	file := filepath.Join(c.flagResultsDir, record.ID, "record.json")
	attempt := migrationTestRecovery{StartedAt: time.Now().UTC(), PreviousStatus: record.Status}
	record.RecoveryAttempts = append(record.RecoveryAttempts, attempt)
	index := len(record.RecoveryAttempts) - 1
	defer func() {
		attempt.CompletedAt = time.Now().UTC()
		record.Status = "recovered"
		if runErr != nil {
			attempt.Error = runErr.Error()
			record.Status = "recovery_failed"
		}

		if record.CompletedAt.IsZero() {
			record.CompletedAt = attempt.CompletedAt
		}

		record.RecoveryAttempts[index] = attempt
		record.logf(cmd.OutOrStderr(), "Migration test %s: %s", record.ID, record.Status)
		err := writeMigrationTestRecord(file, record)
		runErr = errors.Join(runErr, err)
		if record.ReportError != "" {
			record.logf(cmd.ErrOrStderr(), "Warning: %s; inspect %s", record.ReportError, file)
		}

		if runErr == nil && len(record.PendingCleanup) == 0 {
			runErr = lock.setRunID("")
		}
	}()

	record.logf(cmd.OutOrStderr(), "Recovering migration test %s", record.ID)
	record.Status = "recovering"
	err = writeMigrationTestRecord(file, record)
	if err != nil {
		return err
	}

	client := cmdTestPrepare{global: c.global}
	err = client.checkRecovery(ctx, record)
	if err != nil {
		return err
	}

	err = writeMigrationTestRecord(file, record)
	if err != nil {
		return err
	}

	return client.cleanupPending(ctx, cmd, record, file)
}

func (c *cmdTestPrepare) checkRecovery(ctx context.Context, record *migrationTestRecord) error {
	if len(record.PendingCleanup) == 0 {
		return nil
	}

	endpoint, err := c.serverEndpoint()
	if err != nil {
		return err
	}

	var server api.ServerUntrusted
	err = c.get(ctx, "", "", &server)
	if err != nil {
		return err
	}

	if record.ServerEndpoint != endpoint || record.ServerFingerprint == "" || record.ServerFingerprint != server.ServerFingerprint {
		return fmt.Errorf("Recovery server endpoint or certificate differs from the recorded server")
	}

	if !slices.Contains(server.APIExtensions, api.APIExtensionTestRunGuard) {
		return fmt.Errorf("Daemon does not support guarded test recovery")
	}

	snapshots := map[string]migrationTestBatchSnapshot{}
	allowed := map[string]map[uuid.UUID]bool{}
	for _, batch := range record.Batches {
		snapshots[batch.Batch.Name] = batch
		allowed[batch.Batch.Name] = map[uuid.UUID]bool{}
		for _, instance := range batch.Instances {
			allowed[batch.Batch.Name][instance.UUID] = true
		}
	}

	for _, entry := range record.InitialQueue {
		if allowed[entry.BatchName] != nil {
			allowed[entry.BatchName][entry.InstanceUUID] = true
		}
	}

	for _, name := range record.PendingCleanup {
		baseline, found := snapshots[name]
		if !found {
			return fmt.Errorf("Recovery has no baseline for batch %q", name)
		}

		var current api.Batch
		err = c.get(ctx, "/batches/"+url.PathEscape(name), "", &current)
		if err != nil {
			return err
		}

		expected, err := json.Marshal(baseline.Batch.BatchPut)
		if err != nil {
			return err
		}

		observed, err := json.Marshal(current.BatchPut)
		if err != nil {
			return err
		}

		if !bytes.Equal(expected, observed) {
			return fmt.Errorf("Batch %q definition changed since the recorded run", name)
		}
	}

	var entries []api.QueueEntry
	err = c.get(ctx, "/queue", "recursion=1", &entries)
	if err != nil {
		return err
	}

	selected := map[string]bool{}
	for _, name := range record.PendingCleanup {
		selected[name] = true
	}

	for _, entry := range entries {
		if selected[entry.BatchName] && !allowed[entry.BatchName][entry.InstanceUUID] {
			return fmt.Errorf("Batch %q contains an instance outside this run: %s", entry.BatchName, entry.InstanceUUID)
		}
	}

	record.Observations = append(record.Observations, migrationTestObservation{At: time.Now().UTC(), Entries: selectMigrationTestQueue(entries, selected)})
	return nil
}

func (c *cmdTestPrepare) cleanupPending(ctx context.Context, cmd *cobra.Command, record *migrationTestRecord, file string) error {
	var cleanupErr error
	for _, name := range slices.Clone(record.PendingCleanup) {
		record.logf(cmd.OutOrStderr(), "Cleaning up batch %q", name)
		err := c.resetTestBatch(ctx, record, name)
		if err != nil {
			err = fmt.Errorf("Failed to clean up batch %q: %w", name, err)
			record.CleanupErrors = append(record.CleanupErrors, err.Error())
			cleanupErr = errors.Join(cleanupErr, err)
		} else {
			record.PendingCleanup = slices.DeleteFunc(record.PendingCleanup, func(batch string) bool { return batch == name })
		}

		err = writeMigrationTestRecord(file, record)
		if err != nil {
			return errors.Join(cleanupErr, err)
		}
	}

	return errors.Join(cleanupErr, ctx.Err())
}

func (c *cmdTestPrepare) resetTestBatch(ctx context.Context, record *migrationTestRecord, name string) error {
	guard := api.BatchResetGuard{RunID: record.ID}
	found := false
	for _, snapshot := range record.Batches {
		if snapshot.Batch.Name == name {
			found = true
			guard.Definition = snapshot.Batch.BatchPut
			for _, instance := range snapshot.Instances {
				guard.AllowedInstances = append(guard.AllowedInstances, instance.UUID)
			}
		}
	}

	if !found {
		return fmt.Errorf("No recorded definition for batch %q", name)
	}

	initial, exists := record.InitialStartDates[name]
	if exists {
		guard.InitialStartDate = &initial
	}

	for _, entry := range record.InitialQueue {
		if entry.BatchName == name {
			guard.InitialQueue = append(guard.InitialQueue, entry)
			if !slices.Contains(guard.AllowedInstances, entry.InstanceUUID) {
				guard.AllowedInstances = append(guard.AllowedInstances, entry.InstanceUUID)
			}
		}
	}

	content, err := json.Marshal(guard)
	if err != nil {
		return err
	}

	_, _, err = c.global.makeHTTPRequestContext(ctx, "/batches/"+url.PathEscape(name)+"/:reset-full", http.MethodPost, "", bytes.NewReader(content))
	return err
}
