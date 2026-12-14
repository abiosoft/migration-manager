package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/server/auth"
	"github.com/FuturFusion/migration-manager/internal/server/response"
	"github.com/FuturFusion/migration-manager/internal/server/util"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/transaction"
	"github.com/FuturFusion/migration-manager/shared/api"
	"github.com/FuturFusion/migration-manager/shared/api/event"
)

var batchesCmd = APIEndpoint{
	Path: "batches",

	Get:  APIEndpointAction{Handler: batchesGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Post: APIEndpointAction{Handler: batchesPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanCreate)},
}

var batchCmd = APIEndpoint{
	Path: "batches/{name}",

	Delete: APIEndpointAction{Handler: batchDelete, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
	Get:    APIEndpointAction{Handler: batchGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
	Put:    APIEndpointAction{Handler: batchPut, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanEdit)},
}

var batchInstancesCmd = APIEndpoint{
	Path: "batches/{name}/instances",

	Get: APIEndpointAction{Handler: batchInstancesGet, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanView)},
}

var batchStartCmd = APIEndpoint{
	Path: "batches/{name}/:start",

	Post: APIEndpointAction{Handler: batchStartPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanCreate)},
}

var batchStopCmd = APIEndpoint{
	Path: "batches/{name}/:stop",

	Post: APIEndpointAction{Handler: batchStopPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

var batchResetCmd = APIEndpoint{
	Path: "batches/{name}/:reset",

	Post: APIEndpointAction{Handler: batchResetPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

var batchResetFullCmd = APIEndpoint{
	Path: "batches/{name}/:reset-full",

	Post: APIEndpointAction{Handler: batchResetFullPost, AccessHandler: allowPermission(auth.ObjectTypeServer, auth.EntitlementCanDelete)},
}

// swagger:operation GET /1.0/batches batches batches_get
//
//	Get the batches
//
//	Returns a list of batches (URLs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API batches
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of batches
//	          items:
//	            type: string
//	          example:
//	            - /1.0/batches/foo
//	            - /1.0/batches/bar
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/batches?recursion=1 batches batches_get_recursion
//
//	Get the batches
//
//	Returns a list of batches (structs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API batches
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of batches
//	          items:
//	            $ref: "#/definitions/Batch"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchesGet(d *Daemon, r *http.Request) response.Response {
	var err error

	// Parse the recursion field.
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	if recursion == 1 {
		ctx, trans := transaction.Begin(r.Context())
		defer func() {
			rollbackErr := trans.Rollback()
			if rollbackErr != nil {
				response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
			}
		}()

		batches, err := d.batch.GetAll(ctx)
		if err != nil {
			return response.SmartError(err)
		}

		result := make([]api.Batch, 0, len(batches))

		for _, batch := range batches {
			windows, err := d.window.GetAllByBatch(ctx, batch.Name)
			if err != nil {
				return response.SmartError(err)
			}

			result = append(result, batch.ToAPI(windows))
		}

		return response.SyncResponse(true, result)
	}

	batchNames, err := d.batch.GetAllNames(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	result := make([]string, 0, len(batchNames))
	for _, name := range batchNames {
		result = append(result, fmt.Sprintf("/%s/batches/%s", api.APIVersion, name))
	}

	return response.SyncResponse(true, result)
}

// swagger:operation POST /1.0/batches batches batches_post
//
//	Add a batch
//
//	Creates a new batch.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: body
//	    name: batch
//	    description: Batch configuration
//	    required: true
//	    schema:
//	      $ref: "#/definitions/Batch"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchesPost(d *Daemon, r *http.Request) response.Response {
	var apiBatch api.Batch

	// Decode into the new batch.
	err := json.NewDecoder(r.Body).Decode(&apiBatch)
	if err != nil {
		return response.BadRequest(err)
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	if apiBatch.Defaults.Placement.Target == "" {
		apiBatch.Defaults.Placement.Target = api.DefaultTarget
	}

	if apiBatch.Defaults.Placement.TargetProject == "" {
		apiBatch.Defaults.Placement.TargetProject = api.DefaultTargetProject
	}

	if apiBatch.Defaults.Placement.StoragePool == "" {
		apiBatch.Defaults.Placement.StoragePool = api.DefaultStoragePool
	}

	if apiBatch.Config.BackgroundSyncInterval == (api.Duration{}) {
		apiBatch.Config.BackgroundSyncInterval = api.AsDuration(10 * time.Minute)
	}

	if apiBatch.Config.FinalBackgroundSyncLimit == (api.Duration{}) {
		apiBatch.Config.FinalBackgroundSyncLimit = api.AsDuration(10 * time.Minute)
	}

	batch := migration.Batch{
		Name:              apiBatch.Name,
		Status:            api.BATCHSTATUS_DEFINED,
		StatusMessage:     string(api.BATCHSTATUS_DEFINED),
		IncludeExpression: apiBatch.IncludeExpression,
		Defaults:          apiBatch.Defaults,
		Constraints:       apiBatch.Constraints,
		Config:            apiBatch.Config,
	}

	_, err = d.batch.Create(ctx, batch)
	if err != nil {
		return response.SmartError(err)
	}

	windows := make(migration.Windows, len(apiBatch.MigrationWindows))
	for i, w := range apiBatch.MigrationWindows {
		windows[i] = migration.Window{
			Name:    w.Name,
			Start:   w.Start,
			End:     w.End,
			Lockout: w.Lockout,
			Batch:   apiBatch.Name,
			Config:  w.Config,
		}

		_, err = d.window.Create(ctx, windows[i])
		if err != nil {
			return response.SmartError(err)
		}
	}

	err = trans.Commit()
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed commit transaction: %w", err))
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchCreated, r, batch.ToAPI(windows), batch.Name))

	return response.SyncResponseLocation(true, nil, "/"+api.APIVersion+"/batches/"+batch.Name)
}

// swagger:operation DELETE /1.0/batches/{name} batches batch_delete
//
//	Delete the batch
//
//	Removes the batch.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchDelete(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	var batch api.Batch
	err := transaction.Do(r.Context(), func(ctx context.Context) error {
		b, err := d.batch.GetByName(ctx, name)
		if err != nil {
			return err
		}

		windows, err := d.window.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		batch = b.ToAPI(windows)

		return d.batch.DeleteByName(ctx, name)
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchRemoved, r, batch, batch.Name))
	return response.EmptySyncResponse
}

// swagger:operation GET /1.0/batches/{name} batches batch_get
//
//	Get the batch
//
//	Gets a specific batch.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: Batch
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          $ref: "#/definitions/Batch"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchGet(d *Daemon, r *http.Request) response.Response {
	var err error

	name := r.PathValue("name")

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	batch, err := d.batch.GetByName(ctx, name)
	if err != nil {
		return response.SmartError(err)
	}

	windows, err := d.window.GetAllByBatch(ctx, name)
	if err != nil {
		return response.SmartError(err)
	}

	return response.SyncResponseETag(
		true,
		batch.ToAPI(windows),
		[]any{batch, windows},
	)
}

// swagger:operation PUT /1.0/batches/{name} batches batch_put
//
//	Update the batch
//
//	Updates the batch definition.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	  - in: body
//	    name: batch
//	    description: Batch definition
//	    required: true
//	    schema:
//	      $ref: "#/definitions/BatchPut"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "412":
//	    $ref: "#/responses/PreconditionFailed"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchPut(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	var batch api.BatchPut

	// Decode into the existing batch.
	err := json.NewDecoder(r.Body).Decode(&batch)
	if err != nil {
		return response.BadRequest(err)
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	// Get the existing batch.
	currentBatch, err := d.batch.GetByName(ctx, name)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed to get batch %q: %w", name, err))
	}

	currentWindows, err := d.window.GetAllByBatch(ctx, name)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed to get migration windows for batch %q: %w", name, err))
	}

	// Validate ETag
	err = util.EtagCheck(r, []any{currentBatch, currentWindows})
	if err != nil {
		return response.PreconditionFailed(err)
	}

	newBatch := &migration.Batch{
		ID:                currentBatch.ID,
		Name:              batch.Name,
		Status:            currentBatch.Status,
		StatusMessage:     currentBatch.StatusMessage,
		IncludeExpression: batch.IncludeExpression,
		StartDate:         currentBatch.StartDate,
		Constraints:       batch.Constraints,
		Config:            batch.Config,
		Defaults:          batch.Defaults,
	}

	err = d.batch.Update(ctx, d.queue, name, newBatch)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed updating batch %q: %w", batch.Name, err))
	}

	windows := make(migration.Windows, 0, len(batch.MigrationWindows))
	for _, w := range batch.MigrationWindows {
		windows = append(windows, migration.Window{
			Name:    w.Name,
			Start:   w.Start,
			End:     w.End,
			Lockout: w.Lockout,
			Batch:   batch.Name,
			Config:  w.Config,
		})
	}

	err = d.window.ReplaceByBatch(ctx, d.queue, batch.Name, windows)
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed to update migration windows for batch %q: %w", batch.Name, err))
	}

	err = trans.Commit()
	if err != nil {
		return response.SmartError(fmt.Errorf("Failed commit transaction: %w", err))
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchModified, r, newBatch.ToAPI(windows), newBatch.Name))

	return response.SyncResponseLocation(true, nil, "/"+api.APIVersion+"/batches/"+batch.Name)
}

// swagger:operation GET /1.0/batches/{name}/instances batches batches_instances_get
//
//	Get instances for the batch
//
//	Returns a list of instances assigned to this batch (URLs).
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: API instances
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of instances
//	          items:
//	            type: string
//	          example:
//	            - /1.0/instances/foo
//	            - /1.0/instances/bar
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"

// swagger:operation GET /1.0/batches/{name}/instances?recursion=1 batches batches_instances_get_recursion
//
//	Get instances for the batch
//
//	Returns a list of instances assigned to this batch (structs).
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    description: API instances
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of instances
//	          items:
//	            $ref: "#/definitions/Instance"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchInstancesGet(d *Daemon, r *http.Request) response.Response {
	name := r.PathValue("name")

	// Parse the recursion field.
	recursion, err := strconv.Atoi(r.FormValue("recursion"))
	if err != nil {
		recursion = 0
	}

	ctx, trans := transaction.Begin(r.Context())
	defer func() {
		rollbackErr := trans.Rollback()
		if rollbackErr != nil {
			response.SmartError(fmt.Errorf("Transaction rollback failed: %v, reason: %w", rollbackErr, err))
		}
	}()

	batch, err := d.batch.GetByName(ctx, name)
	if err != nil {
		return response.SmartError(err)
	}

	instances, err := d.instance.GetAllByBatch(ctx, batch.Name)
	if err != nil {
		return response.SmartError(err)
	}

	if recursion == 1 {
		result := make([]api.Instance, 0, len(instances))

		for _, instance := range instances {
			result = append(result, instance.ToAPI())
		}

		return response.SyncResponse(true, result)
	}

	result := make([]string, 0, len(instances))
	for _, instance := range instances {
		result = append(result, fmt.Sprintf("/%s/instances/%s", api.APIVersion, instance.UUID))
	}

	return response.SyncResponse(true, result)
}

// swagger:operation POST /1.0/batches/{name}/start batches batches_start_post
//
//	Start a batch
//
//	Starts a batch and begins the migration process for its instances.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	  - in: query
//	    name: test_run_id
//	    description: Optional UUID identifying an autonomous migration test attempt
//	    type: string
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
var batchStartLock sync.Mutex

func batchStartPost(d *Daemon, r *http.Request) response.Response {
	ctx := r.Context()
	if r.FormValue("test_run_id") != "" {
		id, err := uuid.Parse(r.FormValue("test_run_id"))
		if err != nil || id == uuid.Nil {
			return response.BadRequest(fmt.Errorf("Invalid test run ID"))
		}

		ctx = migration.WithTestRunID(ctx, id)
	}

	batchStartLock.Lock()
	defer batchStartLock.Unlock()

	err := d.WaitForSchemaUpdate(r.Context())
	if err != nil {
		return response.SmartError(err)
	}

	batchName := r.PathValue("name")

	// Check the worker endpoint is valid before starting the batch.
	workerURL, err := url.ParseRequestURI(d.getWorkerEndpoint())
	if err != nil {
		return response.SmartError(fmt.Errorf("Cannot start batch, worker endpoint %q is invalid: %w", d.getWorkerEndpoint(), err))
	}

	if workerURL.Hostname() == "" || workerURL.Hostname() == "0.0.0.0" || workerURL.Hostname() == "::" {
		return response.SmartError(fmt.Errorf("Worker endpoint cannot use a wildcard address: %q", d.getWorkerEndpoint()))
	}

	var batch api.Batch
	err = transaction.Do(ctx, func(ctx context.Context) error {
		b, err := d.batch.StartBatchByName(ctx, batchName, d.window, d.network, d.queue)
		if err != nil {
			return err
		}

		windows, err := d.window.GetAllByBatch(ctx, batchName)
		if err != nil {
			return err
		}

		batch = b.ToAPI(windows)

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchStarted, r, batch, batch.Name))

	return response.SyncResponse(true, nil)
}

// swagger:operation POST /1.0/batches/{name}/stop batches batches_stop_post
//
//	Stop a batch
//
//	Stops a batch and suspends the migration process for its instances.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchStopPost(d *Daemon, r *http.Request) response.Response {
	// Exclusively grab the worker lock so migration actions don't interfere.
	workerLock.Lock()
	defer workerLock.Unlock()

	name := r.PathValue("name")

	var batch api.Batch
	err := transaction.Do(r.Context(), func(ctx context.Context) error {
		b, err := d.batch.StopBatchByName(ctx, name)
		if err != nil {
			return err
		}

		windows, err := d.window.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		batch = b.ToAPI(windows)

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchStopped, r, batch, batch.Name))

	return response.SyncResponse(true, nil)
}

// swagger:operation POST /1.0/batches/{name}/reset batches batches_reset_post
//
//	Reset a batch
//
//	Resets a batch, removes all queue entries, and cleans up incomplete target VMs and volumes.
//
//	---
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Batch name
//	    required: true
//	    type: string
//	  - in: query
//	    name: force
//	    description: Reset all queue entries, even finished ones. Finished instances will not be cleaned up from the target.
//	    type: string
//	    x-example: "1"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchResetPost(d *Daemon, r *http.Request) response.Response {
	return batchReset(d, r, false)
}

// swagger:operation POST /1.0/batches/{name}/:reset-full batches batches_reset_full_post
//
//	Fully reset a batch, including completed target instances
//
//	Removes queued target VMs and their migration volumes, restores previously running source VMs, and resets the batch.
//
//	---
//	consumes:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    required: true
//	    type: string
//	  - in: body
//	    name: guard
//	    description: Optional guard restricting cleanup to a recorded test attempt
//	    schema:
//	      $ref: "#/definitions/BatchResetGuard"
//	responses:
//	  "200":
//	    $ref: "#/responses/EmptySyncResponse"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "412":
//	    description: The batch definition or migration attempt changed
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func batchResetFullPost(d *Daemon, r *http.Request) response.Response {
	return batchReset(d, r, true)
}

func batchReset(d *Daemon, r *http.Request, cleanupCompleted bool) response.Response {
	var guard *api.BatchResetGuard
	if cleanupCompleted && r.Body != nil {
		decoder := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024))
		err := decoder.Decode(&guard)
		if err != nil && err != io.EOF {
			return response.BadRequest(err)
		}
	}

	batchStartLock.Lock()
	defer batchStartLock.Unlock()

	workerLock.Lock()
	defer workerLock.Unlock()

	name := r.PathValue("name")
	force := cleanupCompleted || r.FormValue("force") == "1"
	cleanupStarted := false
	var apiBatch api.Batch
	err := transaction.Do(r.Context(), func(ctx context.Context) error {
		// Get a record of all queue entries before we wipe the records.
		entries, err := d.queue.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		var batch *migration.Batch
		if cleanupCompleted {
			batch, err = d.batch.GetByName(ctx, name)
		} else {
			batch, err = d.batch.ResetBatchByName(ctx, name, d.queue, d.source, d.target, force)
		}

		if err != nil {
			return err
		}

		windows, err := d.window.GetAllByBatch(ctx, name)
		if err != nil {
			return err
		}

		apiBatch = batch.ToAPI(windows)
		if guard != nil {
			queued := make([]api.QueueEntry, 0, len(entries))
			for _, entry := range entries {
				queued = append(queued, api.QueueEntry{InstanceUUID: entry.InstanceUUID, BatchName: entry.BatchName, Placement: entry.Placement})
			}

			err = guard.Check(apiBatch, queued)
			if err != nil {
				return incusAPI.StatusErrorf(http.StatusPreconditionFailed, "Reset refused: %v", err)
			}
		}
		cleanupStarted = cleanupCompleted

		// Get the list of VMs to to clean up.
		instances, err := d.instance.GetAllQueued(ctx, entries)
		if err != nil {
			return err
		}

		instMap := make(map[uuid.UUID]migration.Instance, len(instances))
		for _, inst := range instances {
			instMap[inst.UUID] = inst
		}

		// Get the list of targets for the VMs to clean up according to the queue entry placement.
		targets, err := d.target.GetAll(ctx)
		if err != nil {
			return err
		}

		sources, err := d.source.GetAll(ctx)
		if err != nil {
			return err
		}

		targetMap := make(map[string]migration.Target, len(targets))
		for _, t := range targets {
			targetMap[t.Name] = t
		}

		sourceMap := make(map[string]migration.Source, len(sources))
		for _, s := range sources {
			sourceMap[s.Name] = s
		}

		for _, q := range entries {
			inst, found := instMap[q.InstanceUUID]
			if cleanupCompleted && !found {
				return fmt.Errorf("Cannot clean up queue entry %q without its instance record", q.InstanceUUID)
			}

			t, ok := targetMap[q.Placement.TargetName]
			if cleanupCompleted && !ok && q.Placement.TargetName != "" {
				return fmt.Errorf("Cannot clean up missing target %q", q.Placement.TargetName)
			}

			if ok {
				it, err := target.NewTarget(t.ToAPI())
				if err != nil {
					return err
				}

				ctx, cancel := context.WithTimeout(ctx, it.Timeout())
				err = it.Connect(ctx)
				if err != nil {
					cancel()
					return err
				}

				err = it.SetProject(q.Placement.TargetProject)
				if err != nil {
					cancel()
					return err
				}

				// Full reset includes completed target VMs.
				if cleanupCompleted || q.MigrationStatus != api.MIGRATIONSTATUS_FINISHED {
					if cleanupCompleted {
						info, _, err := it.GetInstance(inst.GetName())
						if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
							cancel()
							return err
						}

						if err == nil && (info.Config["user.migration_source"] != inst.Source ||
							(info.Config["user.migration.uuid"] != inst.UUID.String() && info.Config["volatile.uuid"] != inst.UUID.String())) {
							cancel()
							return fmt.Errorf("Target instance %q does not belong to source instance %q", inst.GetName(), inst.UUID)
						}
					}

					err = it.CleanupVM(ctx, inst.GetName(), !force)
					cancel()
					if err != nil && !incusAPI.StatusErrorCheck(err, http.StatusNotFound) {
						return err
					}
				}

				cancel()
			}

			// Restore source power for reset entries.
			s, ok := sourceMap[inst.Source]
			if cleanupCompleted && !ok {
				return fmt.Errorf("Cannot restore missing source %q", inst.Source)
			}

			restorePower := q.Placement.Running
			if cleanupCompleted && q.Placement.SourceWasRunning != nil {
				restorePower = *q.Placement.SourceWasRunning
			}

			if ok && (restorePower || (cleanupCompleted && q.Placement.SourceWasRunning != nil)) && (cleanupCompleted || q.MigrationStatus != api.MIGRATIONSTATUS_FINISHED) {
				is, err := source.NewVMSource(s.ToAPI())
				if err != nil {
					return err
				}

				ctx, cancel := context.WithTimeout(ctx, is.Timeout())
				err = is.Connect(ctx)
				if err != nil {
					cancel()
					return err
				}

				if restorePower {
					err = is.PowerOnVM(ctx, inst.Properties.Location)
				} else {
					err = is.PowerOffVM(ctx, inst.Properties.Location)
				}

				cancel()
				if err != nil && (cleanupCompleted || !source.IsVMwareNotFoundErr(err)) {
					return err
				}
			}
		}

		if cleanupCompleted {
			batch, err = d.batch.ResetBatchByName(ctx, name, d.queue, d.source, d.target, true)
			if err != nil {
				return err
			}

			apiBatch = batch.ToAPI(windows)
		}

		return nil
	})
	if err != nil {
		if cleanupStarted {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
			defer cancel()
			stopErr := transaction.Do(stopCtx, func(ctx context.Context) error {
				batch, err := d.batch.GetByName(ctx, name)
				if err != nil {
					return err
				}

				if batch.Status == api.BATCHSTATUS_RUNNING {
					_, err = d.batch.StopBatchByName(ctx, name)
				}

				return err
			})
			err = errors.Join(err, stopErr)
		}

		return response.SmartError(err)
	}

	d.logHandler.SendLifecycle(r.Context(), event.NewBatchEvent(event.BatchReset, r, apiBatch, apiBatch.Name))

	return response.SyncResponse(true, nil)
}
