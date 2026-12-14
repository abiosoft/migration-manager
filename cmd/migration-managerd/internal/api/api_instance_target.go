package api

import (
	"context"
	"fmt"
	"net/http"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
)

var instanceTargetCmd = APIEndpoint{
	Path: "instances/{uuid}/target",

	Get: APIEndpointAction{Handler: instanceTargetGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
}

// swagger:operation GET /1.0/instances/{uuid}/target instances instance_target_get
//
//	Observe a completed migration on its target
//
//	Reads effective configuration and volume sizes directly from Incus, with optional guest-state observation.
//
//	---
//	parameters:
//	  - in: path
//	    name: uuid
//	    type: string
//	    required: true
//	  - in: query
//	    name: guest
//	    type: string
//	    description: Set to 1 to also read guest state without starting the VM.
//	responses:
//	  "200":
//	    description: Independent target observation
//	    schema:
//	      type: object
//	      properties:
//	        metadata:
//	          $ref: "#/definitions/InstanceTarget"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func instanceTargetGet(d *Daemon, r *http.Request) response.Response {
	id, err := uuid.Parse(r.PathValue("uuid"))
	if err != nil {
		return response.BadRequest(err)
	}

	workerLock.RLock()
	defer workerLock.RUnlock()

	var instance *migration.Instance
	var entry *migration.QueueEntry
	var destination *migration.Target
	err = transaction.Do(r.Context(), func(ctx context.Context) error {
		var err error
		entry, err = d.queue.GetByInstanceUUID(ctx, id)
		if err != nil {
			return err
		}

		if entry.MigrationStatus != api.MIGRATIONSTATUS_FINISHED {
			return fmt.Errorf("Instance %q has not finished migration: %w", id, migration.ErrOperationNotPermitted)
		}

		instance, err = d.instance.GetByUUID(ctx, id)
		if err != nil {
			return err
		}

		destination, err = d.target.GetByName(ctx, entry.Placement.TargetName)
		return err
	})
	if err != nil {
		return response.SmartError(err)
	}

	endpoint, err := target.NewTarget(destination.ToAPI())
	if err != nil {
		return response.SmartError(err)
	}

	ctx, cancel := context.WithTimeout(r.Context(), endpoint.Timeout())
	defer cancel()

	err = endpoint.Connect(ctx)
	if err != nil {
		return response.SmartError(err)
	}

	defer func() { _ = endpoint.Disconnect(ctx) }()
	err = endpoint.SetProject(entry.Placement.TargetProject)
	if err != nil {
		return response.SmartError(err)
	}

	observation, err := endpoint.ObserveVM(ctx, instance.GetName(), r.FormValue("guest") == "1")
	if err != nil {
		return response.SmartError(err)
	}

	return response.SyncResponse(true, observation)
}
