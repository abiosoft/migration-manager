package cmds

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func migrationTestOwners(batches []migrationTestBatchSnapshot) (map[uuid.UUID]string, error) {
	owners := map[uuid.UUID]string{}
	for _, batch := range batches {
		for _, instance := range batch.Instances {
			if instance.UUID == uuid.Nil || instance.Source == "" {
				return nil, fmt.Errorf("Batch %q contains an instance without a UUID or source", batch.Batch.Name)
			}

			previous, found := owners[instance.UUID]
			if found {
				return nil, fmt.Errorf("Instance %q is selected by both %q and %q", instance.UUID, previous, batch.Batch.Name)
			}

			owners[instance.UUID] = batch.Batch.Name
		}
	}

	return owners, nil
}

func (c *cmdTestPrepare) runMigrations(ctx context.Context, cmd *cobra.Command, record *migrationTestRecord, file string) (runErr error) {
	owners, err := migrationTestOwners(record.Batches)
	if err != nil {
		return err
	}

	selected := map[string]bool{}
	record.InitialStartDates = map[string]time.Time{}
	for _, batch := range record.Batches {
		record.InitialStartDates[batch.Batch.Name] = batch.Batch.StartDate
	}

	for _, name := range record.BatchNames {
		selected[name] = true
	}

	var queue []api.QueueEntry
	err = c.get(ctx, "/queue", "recursion=1", &queue)
	if err != nil {
		return err
	}

	for _, entry := range queue {
		if selected[entry.BatchName] {
			record.InitialQueue = append(record.InitialQueue, entry)
		} else if owners[entry.InstanceUUID] != "" {
			return fmt.Errorf("Instance %q is queued in unselected batch %q", entry.InstanceUUID, entry.BatchName)
		}
	}

	defer func() {
		if runErr == nil || len(record.PendingCleanup) == 0 {
			return
		}

		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.flagCleanupTimeout)
		defer cancel()

		record.logf(cmd.OutOrStderr(), "Collecting diagnostics before cleanup")
		record.Status = "cleaning_up"
		record.Error = runErr.Error()
		c.captureRunDiagnostics(cleanupCtx, record)
		snapshotCtx, stopSnapshot := context.WithTimeout(cleanupCtx, min(2*time.Second, c.flagCleanupTimeout/4))
		var snapshot []api.QueueEntry
		err := c.get(snapshotCtx, "/queue", "recursion=1", &snapshot)
		stopSnapshot()
		if err == nil {
			record.Observations = append(record.Observations, migrationTestObservation{At: time.Now().UTC(), Entries: selectMigrationTestQueue(snapshot, selected)})
		}

		runErr = errors.Join(runErr, writeMigrationTestRecord(file, record))
		runErr = errors.Join(runErr, c.cleanupPending(cleanupCtx, cmd, record, file))
	}()

	record.Status = "resetting"
	err = writeMigrationTestRecord(file, record)
	if err != nil {
		return err
	}

	for _, name := range record.BatchNames {
		journal := *record
		journal.PendingCleanup = append(slices.Clone(record.PendingCleanup), name)
		err = writeMigrationTestRecord(file, &journal)
		if err != nil {
			return err
		}

		record.PendingCleanup = journal.PendingCleanup
		record.logf(cmd.OutOrStderr(), "Resetting batch %q", name)
		err = c.resetTestBatch(ctx, record, name)
		if err != nil {
			return fmt.Errorf("Failed to fully reset batch %q: %w", name, err)
		}
	}

	record.Status = "syncing"
	err = writeMigrationTestRecord(file, record)
	if err != nil {
		return err
	}

	sources := map[string]bool{}
	for _, batch := range record.Batches {
		for _, instance := range batch.Instances {
			if sources[instance.Source] {
				continue
			}

			record.logf(cmd.OutOrStderr(), "Syncing source %q", instance.Source)
			err = c.post(ctx, "/sources/"+url.PathEscape(instance.Source)+"/:sync")
			if err != nil {
				return fmt.Errorf("Failed to sync source %q: %w", instance.Source, err)
			}

			sources[instance.Source] = true
		}
	}

	refreshed := make([]migrationTestBatchSnapshot, 0, len(record.BatchNames))
	for _, name := range record.BatchNames {
		endpoint := "/batches/" + url.PathEscape(name)
		var snapshot migrationTestBatchSnapshot
		err = c.get(ctx, endpoint, "", &snapshot.Batch)
		if err != nil {
			return err
		}

		err = c.get(ctx, endpoint+"/instances", "recursion=1", &snapshot.Instances)
		if err != nil {
			return err
		}

		refreshed = append(refreshed, snapshot)
	}

	refreshedOwners, err := migrationTestOwners(refreshed)
	if err != nil {
		return err
	}

	if !maps.Equal(owners, refreshedOwners) {
		return fmt.Errorf("Batch instance selection changed during source sync; prepare the batches before retrying")
	}

	for index, snapshot := range refreshed {
		before, err := json.Marshal(record.Batches[index].Batch.BatchPut)
		if err != nil {
			return err
		}

		after, err := json.Marshal(snapshot.Batch.BatchPut)
		if err != nil {
			return err
		}

		if string(before) != string(after) {
			return fmt.Errorf("Batch %q definition changed during preparation", snapshot.Batch.Name)
		}
	}

	record.Batches = refreshed
	record.Status = "running"
	err = writeMigrationTestRecord(file, record)
	if err != nil {
		return err
	}

	for _, name := range record.BatchNames {
		_, _, err = c.global.makeHTTPRequestContext(ctx, "/batches/"+url.PathEscape(name)+"/:start", http.MethodPost, "test_run_id="+url.QueryEscape(record.ID), nil)
		if err != nil {
			return fmt.Errorf("Failed to start batch %q: %w", name, err)
		}
	}

	return c.monitorMigrations(ctx, cmd, record, file, owners, selected)
}

func (c *cmdTestPrepare) monitorMigrations(ctx context.Context, cmd *cobra.Command, record *migrationTestRecord, file string, owners map[uuid.UUID]string, selected map[string]bool) error {
	instances := make(map[uuid.UUID]api.Instance, len(owners))
	for _, batch := range record.Batches {
		for _, instance := range batch.Instances {
			instances[instance.UUID] = instance
		}
	}

	// Only the polling loop writes results. Stop target reads before failure cleanup.
	verifyCtx, cancelVerification := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancelVerification()
		workers.Wait()
	}()

	slots := make(chan struct{}, 4)
	updates := make(chan migrationTestVerification)
	verificationIndex := make(map[uuid.UUID]int)
	pending, failed := 0, 0
	lastFinished := -1
	record.BatchStates = make(map[string]api.BatchStatusType, len(record.BatchNames))
	instanceStates := make(map[uuid.UUID]api.MigrationStatusType, len(owners))
	ticker := time.NewTicker(c.flagPollInterval)
	defer ticker.Stop()

poll:
	for {
		var queue []api.QueueEntry
		err := c.get(ctx, "/queue", "recursion=1", &queue)
		if err != nil {
			return err
		}

		entries := selectMigrationTestQueue(queue, selected)
		record.Observations = append(record.Observations, migrationTestObservation{At: time.Now().UTC(), Entries: entries})
		for _, entry := range entries {
			if entry.Placement.TestRunID != record.ID {
				return fmt.Errorf("Instance %q belongs to a different migration attempt", entry.InstanceUUID)
			}
		}

		finished, err := migrationTestProgress(entries, owners)
		if err != nil {
			return err
		}

		for _, entry := range entries {
			if instanceStates[entry.InstanceUUID] == entry.MigrationStatus {
				continue
			}

			if instanceStates[entry.InstanceUUID] == api.MIGRATIONSTATUS_FINISHED {
				return fmt.Errorf("Instance %q left the finished state during the test", entry.InstanceUUID)
			}

			name := entry.InstanceName
			if name == "" {
				name = entry.InstanceUUID.String()
			}

			record.logf(cmd.OutOrStderr(), "Instance %q in batch %q state: %s", name, entry.BatchName, entry.MigrationStatus)
			instanceStates[entry.InstanceUUID] = entry.MigrationStatus
			switch entry.MigrationStatus {
			case api.MIGRATIONSTATUS_FINISHED:
				if record.VerifyProperties {
					pending++
					workers.Go(func() {
						c.verifyMigration(verifyCtx, instances[entry.InstanceUUID], entry.Placement, slots, updates)
					})
				}
			case api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_CANCELED:
				return fmt.Errorf("Instance %q is %s: %s", entry.InstanceUUID, entry.MigrationStatus, entry.MigrationStatusMessage)
			}
		}

		if finished != lastFinished {
			record.logf(cmd.OutOrStderr(), "Completed migrations: %d/%d", finished, len(owners))
			lastFinished = finished
		}

		allBatchesFinished := true
		for _, name := range record.BatchNames {
			var batch api.Batch
			err = c.get(ctx, "/batches/"+url.PathEscape(name), "", &batch)
			if err != nil {
				return err
			}

			if record.BatchStates[name] != batch.Status {
				record.logf(cmd.OutOrStderr(), "Batch %q state: %s", name, batch.Status)
				record.BatchStates[name] = batch.Status
			}

			if batch.Status == api.BATCHSTATUS_ERROR || batch.Status == api.BATCHSTATUS_STOPPED {
				return fmt.Errorf("Batch %q is %s: %s", name, batch.Status, batch.StatusMessage)
			}

			allBatchesFinished = allBatchesFinished && batch.Status == api.BATCHSTATUS_FINISHED
		}

		migrationsDone := finished == len(owners) && allBatchesFinished
		if migrationsDone && pending > 0 {
			record.Status = "verifying"
		}

		err = writeMigrationTestRecord(file, record)
		if err != nil {
			return err
		}

		for !migrationsDone || pending > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
				if !migrationsDone {
					continue poll
				}
			case result := <-updates:
				record.updateVerification(cmd, instances[result.InstanceUUID], verificationIndex, result)
				if !result.waitingForAgent() {
					pending--
					failed += failedMigrationChecks(result.Checks)
				}

				err = writeMigrationTestRecord(file, record)
				if err != nil {
					return err
				}
			}
		}

		if failed > 0 {
			return fmt.Errorf("Target verification failed: %d checks did not pass", failed)
		}

		c.captureRunDiagnostics(ctx, record)
		return ctx.Err()
	}
}

func selectMigrationTestQueue(queue []api.QueueEntry, selected map[string]bool) []api.QueueEntry {
	entries := []api.QueueEntry{}
	for _, entry := range queue {
		if selected[entry.BatchName] {
			entries = append(entries, entry)
		}
	}

	return entries
}

func migrationTestProgress(entries []api.QueueEntry, owners map[uuid.UUID]string) (int, error) {
	seen := map[uuid.UUID]bool{}
	finished := 0
	for _, entry := range entries {
		err := entry.MigrationStatus.Validate()
		if err != nil {
			return 0, fmt.Errorf("Invalid queue state for instance %q: %w", entry.InstanceUUID, err)
		}

		if owners[entry.InstanceUUID] != entry.BatchName || seen[entry.InstanceUUID] {
			return 0, fmt.Errorf("Unexpected queue entry %q in batch %q", entry.InstanceUUID, entry.BatchName)
		}

		seen[entry.InstanceUUID] = true
		if entry.MigrationStatus == api.MIGRATIONSTATUS_FINISHED {
			finished++
		}
	}

	if len(seen) != len(owners) {
		return 0, fmt.Errorf("Expected %d queued instances, found %d", len(owners), len(seen))
	}

	return finished, nil
}

func (c *cmdTestPrepare) post(ctx context.Context, endpoint string) error {
	_, _, err := c.global.makeHTTPRequestContext(ctx, endpoint, http.MethodPost, "", nil)
	return err
}
