package cmds

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/shared/api"
)

type migrationTestWorkerLog struct {
	InstanceUUID uuid.UUID            `json:"instance_uuid"`
	Session      api.WorkerLogSession `json:"session"`
	Preview      api.WorkerLogContent `json:"preview"`
}

func (c *cmdTestPrepare) captureWorkerLogs(ctx context.Context, record *migrationTestRecord) {
	for _, batch := range record.Batches {
		for _, instance := range batch.Instances {
			endpoint := "/instances/" + instance.UUID.String() + "/logs"
			var sessions []api.WorkerLogSession
			err := c.get(ctx, endpoint, "", &sessions)
			if err != nil {
				record.DiagnosticErrors = append(record.DiagnosticErrors, fmt.Sprintf("Worker logs for %s: %v", instance.UUID, err))
				if ctx.Err() != nil {
					return
				}

				continue
			}

			for _, session := range sessions {
				if session.Modified.Before(record.StartedAt) {
					continue
				}

				var preview api.WorkerLogContent
				err = c.get(ctx, endpoint+"/"+url.PathEscape(session.Session), "lines="+strconv.Itoa(api.WorkerLogMaxLines), &preview)
				if err != nil {
					record.DiagnosticErrors = append(record.DiagnosticErrors, fmt.Sprintf("Worker log %s/%s: %v", instance.UUID, session.Session, err))
				} else {
					record.WorkerLogs = append(record.WorkerLogs, migrationTestWorkerLog{InstanceUUID: instance.UUID, Session: session, Preview: preview})
				}

				if ctx.Err() != nil {
					return
				}
			}
		}
	}
}

func (c *cmdTestPrepare) captureRunDiagnostics(ctx context.Context, record *migrationTestRecord) {
	diagnosticCtx, cancel := context.WithTimeout(ctx, min(10*time.Second, c.flagCleanupTimeout/4))
	defer cancel()
	c.captureWorkerLogs(diagnosticCtx, record)
}
