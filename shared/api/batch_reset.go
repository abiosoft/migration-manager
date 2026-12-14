package api

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

const (
	APIExtensionTestRunGuard      = "migration_test_guarded_reset"
	APIExtensionTargetObservation = "migration_target_observation"
)

// BatchResetGuard limits an automated reset to its recorded definition and migration attempts.
//
// swagger:model
type BatchResetGuard struct {
	RunID            string       `json:"run_id"`
	Definition       BatchPut     `json:"definition"`
	AllowedInstances []uuid.UUID  `json:"allowed_instances"`
	InitialStartDate *time.Time   `json:"initial_start_date,omitempty"`
	InitialQueue     []QueueEntry `json:"initial_queue,omitempty"`
}

func (g BatchResetGuard) Check(batch Batch, entries []QueueEntry) error {
	id, err := uuid.Parse(g.RunID)
	if err != nil || id == uuid.Nil || id.String() != g.RunID {
		return fmt.Errorf("Invalid test run ID")
	}

	expected, err := json.Marshal(g.Definition)
	if err != nil {
		return err
	}

	current, err := json.Marshal(batch.BatchPut)
	if err != nil {
		return err
	}

	if string(expected) != string(current) {
		return fmt.Errorf("Batch definition changed")
	}

	for _, entry := range entries {
		if !slices.Contains(g.AllowedInstances, entry.InstanceUUID) {
			return fmt.Errorf("Instance %q is outside the recorded run", entry.InstanceUUID)
		}

		if entry.Placement.TestRunID == g.RunID {
			continue
		}

		initial := false
		if g.InitialStartDate != nil && batch.StartDate.Equal(*g.InitialStartDate) {
			for _, previous := range g.InitialQueue {
				initial = initial || (previous.InstanceUUID == entry.InstanceUUID && previous.BatchName == entry.BatchName && previous.Placement.TestRunID == entry.Placement.TestRunID)
			}
		}

		if !initial {
			return fmt.Errorf("Instance %q belongs to a different migration attempt", entry.InstanceUUID)
		}
	}

	return nil
}
