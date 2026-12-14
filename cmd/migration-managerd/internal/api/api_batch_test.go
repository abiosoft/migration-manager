package api

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/source"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/internal/testing/boom"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestBatchAPI_reset(t *testing.T) {
	// instance names keyed by running state.
	type vms map[bool][]string

	// list of vm names of queue entries keyed by migration state.
	type queue map[api.MigrationStatusType][]string

	cases := []struct {
		name          string
		force         bool
		full          bool
		cleanupErr    error
		wrongIdentity bool
		originalPower map[string]bool
		targetPower   map[string]bool
		guardKind     string

		status api.BatchStatusType

		vms            vms
		queue          queue
		wantHTTPStatus int

		wantStatus       api.BatchStatusType
		cleanupVMs       []string
		powerOnVMs       []string
		powerOffVMs      []string
		wantQueueEntries int
	}{
		{
			name: "guarded reset rejects a replacement attempt of the same instance",
			full: true, guardKind: "replacement", vms: vms{true: {"vm1"}},
			queue:          queue{api.MIGRATIONSTATUS_FINISHED: {"vm1"}},
			wantHTTPStatus: http.StatusPreconditionFailed, wantStatus: api.BATCHSTATUS_RUNNING, wantQueueEntries: 1,
		},
		{
			name: "guarded reset rejects a changed definition atomically",
			full: true, guardKind: "definition", vms: vms{true: {"vm1"}},
			queue:          queue{api.MIGRATIONSTATUS_FINISHED: {"vm1"}},
			wantHTTPStatus: http.StatusPreconditionFailed, wantStatus: api.BATCHSTATUS_RUNNING, wantQueueEntries: 1,
		},
		{
			name: "guarded reset accepts its own attempt",
			full: true, guardKind: "own", vms: vms{true: {"vm1"}},
			queue:          queue{api.MIGRATIONSTATUS_FINISHED: {"vm1"}},
			wantHTTPStatus: http.StatusOK, wantStatus: api.BATCHSTATUS_DEFINED,
			cleanupVMs: []string{"vm1"}, powerOnVMs: []string{"vm1"},
		},
		{
			name:           "full reset restores source power independently of target overrides",
			full:           true,
			vms:            vms{true: {"vm1"}, false: {"vm2"}},
			queue:          queue{api.MIGRATIONSTATUS_FINISHED: {"vm1", "vm2"}},
			originalPower:  map[string]bool{"vm1": true, "vm2": false},
			targetPower:    map[string]bool{"vm1": false, "vm2": true},
			wantHTTPStatus: http.StatusOK,
			wantStatus:     api.BATCHSTATUS_DEFINED,
			cleanupVMs:     []string{"vm1", "vm2"},
			powerOnVMs:     []string{"vm1"},
			powerOffVMs:    []string{"vm2"},
		},
		{
			name:             "full reset refuses a target belonging to another source instance",
			full:             true,
			wrongIdentity:    true,
			vms:              vms{true: {"vm1"}},
			queue:            queue{api.MIGRATIONSTATUS_FINISHED: {"vm1"}},
			wantHTTPStatus:   http.StatusInternalServerError,
			wantStatus:       api.BATCHSTATUS_STOPPED,
			wantQueueEntries: 1,
		},
		{
			name:             "full reset removes completed VMs and restores previously running sources",
			full:             true,
			vms:              vms{true: {"vm1"}, false: {"vm2"}},
			queue:            queue{api.MIGRATIONSTATUS_FINISHED: {"vm1", "vm2"}},
			wantHTTPStatus:   http.StatusOK,
			wantStatus:       api.BATCHSTATUS_DEFINED,
			cleanupVMs:       []string{"vm1", "vm2"},
			powerOnVMs:       []string{"vm1"},
			wantQueueEntries: 0,
		},
		{
			name:             "full reset retains queue records on cleanup failure",
			full:             true,
			cleanupErr:       boom.Error,
			vms:              vms{true: {"vm1"}},
			queue:            queue{api.MIGRATIONSTATUS_FINISHED: {"vm1"}},
			wantHTTPStatus:   http.StatusInternalServerError,
			wantStatus:       api.BATCHSTATUS_STOPPED,
			cleanupVMs:       []string{"vm1"},
			wantQueueEntries: 1,
		},
		{
			name:   "success - clear all queue entries with force flag",
			status: api.BATCHSTATUS_RUNNING,
			force:  true,
			vms: vms{true: func() (v []string) {
				for i := range 12 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}()},

			queue: queue{
				api.MIGRATIONSTATUS_BLOCKED:           {"vm1"},
				api.MIGRATIONSTATUS_WAITING:           {"vm2"},
				api.MIGRATIONSTATUS_CREATING:          {"vm3"},
				api.MIGRATIONSTATUS_BACKGROUND_IMPORT: {"vm4"},
				api.MIGRATIONSTATUS_IDLE:              {"vm5"},
				api.MIGRATIONSTATUS_FINAL_IMPORT:      {"vm6"},
				api.MIGRATIONSTATUS_POST_IMPORT:       {"vm7"},
				api.MIGRATIONSTATUS_WORKER_DONE:       {"vm8"},
				api.MIGRATIONSTATUS_ERROR:             {"vm9"},
				api.MIGRATIONSTATUS_CANCELED:          {"vm10"},
				api.MIGRATIONSTATUS_CONFLICT:          {"vm11"},
				api.MIGRATIONSTATUS_FINISHED:          {"vm12"}, // Should not be cleaned up.
			},

			wantHTTPStatus: http.StatusOK,
			wantStatus:     api.BATCHSTATUS_DEFINED,
			cleanupVMs: func() (v []string) {
				for i := range 11 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}(),

			powerOnVMs: func() (v []string) {
				for i := range 11 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}(),

			wantQueueEntries: 0,
		},
		{
			name:   "success - clear all queue entries with force flag, but only power on half",
			status: api.BATCHSTATUS_RUNNING,
			force:  true,
			vms: vms{
				false: func() (v []string) {
					for i := range 6 {
						v = append(v, "vm"+strconv.Itoa(i+1))
					}

					return v
				}(),

				true: func() (v []string) {
					for i := range 6 {
						v = append(v, "vm"+strconv.Itoa(i+1+6))
					}

					return v
				}(),
			},

			queue: queue{
				api.MIGRATIONSTATUS_BLOCKED:           {"vm1"},
				api.MIGRATIONSTATUS_WAITING:           {"vm2"},
				api.MIGRATIONSTATUS_CREATING:          {"vm3"},
				api.MIGRATIONSTATUS_BACKGROUND_IMPORT: {"vm4"},
				api.MIGRATIONSTATUS_IDLE:              {"vm5"},
				api.MIGRATIONSTATUS_FINAL_IMPORT:      {"vm6"},
				api.MIGRATIONSTATUS_POST_IMPORT:       {"vm7"},
				api.MIGRATIONSTATUS_WORKER_DONE:       {"vm8"},
				api.MIGRATIONSTATUS_ERROR:             {"vm9"},
				api.MIGRATIONSTATUS_CANCELED:          {"vm10"},
				api.MIGRATIONSTATUS_CONFLICT:          {"vm11"},
				api.MIGRATIONSTATUS_FINISHED:          {"vm12"}, // Should not be cleaned up.
			},

			wantHTTPStatus: http.StatusOK,
			wantStatus:     api.BATCHSTATUS_DEFINED,
			cleanupVMs: func() (v []string) {
				for i := range 11 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}(),

			powerOnVMs: func() (v []string) {
				for i := range 5 {
					v = append(v, "vm"+strconv.Itoa(i+1+6))
				}

				return v
			}(),

			wantQueueEntries: 0,
		},
		{
			name:   "success - clear queue entries without force flag",
			status: api.BATCHSTATUS_RUNNING,
			vms: vms{true: func() (v []string) {
				for i := range 8 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}()},

			queue: queue{
				api.MIGRATIONSTATUS_BLOCKED:           {"vm1"},
				api.MIGRATIONSTATUS_WAITING:           {"vm2"},
				api.MIGRATIONSTATUS_CREATING:          {"vm3"},
				api.MIGRATIONSTATUS_BACKGROUND_IMPORT: {"vm4"},
				api.MIGRATIONSTATUS_IDLE:              {"vm5"},
				api.MIGRATIONSTATUS_ERROR:             {"vm6"},
				api.MIGRATIONSTATUS_CANCELED:          {"vm7"},
				api.MIGRATIONSTATUS_CONFLICT:          {"vm8"},
			},

			wantHTTPStatus: http.StatusOK,
			wantStatus:     api.BATCHSTATUS_DEFINED,
			cleanupVMs: func() (v []string) {
				for i := range 8 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}(),

			powerOnVMs: func() (v []string) {
				for i := range 8 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}(),

			wantQueueEntries: 0,
		},
		{
			name:   "error - late-stage queue entries without force flag",
			status: api.BATCHSTATUS_RUNNING,
			vms: vms{true: func() (v []string) {
				for i := range 9 {
					v = append(v, "vm"+strconv.Itoa(i+1))
				}

				return v
			}()},

			queue: queue{
				api.MIGRATIONSTATUS_BLOCKED:           {"vm1"},
				api.MIGRATIONSTATUS_WAITING:           {"vm2"},
				api.MIGRATIONSTATUS_CREATING:          {"vm3"},
				api.MIGRATIONSTATUS_BACKGROUND_IMPORT: {"vm4"},
				api.MIGRATIONSTATUS_IDLE:              {"vm5"},
				api.MIGRATIONSTATUS_ERROR:             {"vm6"},
				api.MIGRATIONSTATUS_CANCELED:          {"vm7"},
				api.MIGRATIONSTATUS_CONFLICT:          {"vm8"},
				api.MIGRATIONSTATUS_FINAL_IMPORT:      {"vm9"},
			},

			wantHTTPStatus:   http.StatusBadRequest,
			wantStatus:       api.BATCHSTATUS_RUNNING,
			cleanupVMs:       []string{},
			powerOnVMs:       []string{},
			wantQueueEntries: 9,
		},
	}

	require.NoError(t, properties.InitDefinitions())

	defaultTargetEndpoint := func(api.Target) (migration.TargetEndpoint, error) {
		return &mock.TargetEndpointMock{
			ConnectFunc:                func(ctx context.Context) error { return nil },
			IsWaitingForOIDCTokensFunc: func() bool { return false },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	defaultSourceEndpointFunc := func(api.Source) (migration.SourceEndpoint, error) {
		return &mock.SourceEndpointMock{
			ConnectFunc: func(ctx context.Context) error { return nil },
			DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
				return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
			},
		}, nil
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Logf("\n\nTEST %02d: %s\n\n", i, tc.name)

			d := daemonSetup(t)
			client, srvURL := startTestDaemon(t, d, []APIEndpoint{batchResetCmd, batchResetFullCmd}, nil)
			path := srvURL + "/1.0/batches/b1/:reset"
			if tc.full {
				path += "-full"
			}

			if tc.force {
				path = path + "?force=1"
			}

			batch := migration.Batch{
				Name: "b1",
				Defaults: api.BatchDefaults{
					Placement: api.BatchPlacement{Target: "default", TargetProject: "default", StoragePool: "default"},
				},
				Status:            api.BATCHSTATUS_DEFINED,
				IncludeExpression: "true",
				Config: api.BatchConfig{
					BackgroundSyncInterval:   api.AsDuration(10 * time.Minute),
					FinalBackgroundSyncLimit: api.AsDuration(10 * time.Minute),
				},
			}

			_, err := d.batch.Create(d.ShutdownCtx, batch)
			require.NoError(t, err)
			batch.Status = api.BATCHSTATUS_RUNNING
			_, err = d.batch.UpdateStatusByName(d.ShutdownCtx, batch.Name, batch.Status, batch.StatusMessage)
			require.NoError(t, err)

			src := migration.Source{Name: "src", SourceType: api.SOURCETYPE_VMWARE, Properties: json.RawMessage(`{"endpoint": "bar", "username":"u", "password":"p"}`), EndpointFunc: defaultSourceEndpointFunc}
			_, err = d.source.Create(d.ShutdownCtx, src)
			require.NoError(t, err)

			tgt := migration.Target{Name: "tgt", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint": "bar", "create_limit": 5, "connection_timeout": "30s"}`), EndpointFunc: defaultTargetEndpoint}
			_, err = d.target.Create(d.ShutdownCtx, tgt)
			require.NoError(t, err)

			uuidsByName := map[string]uuid.UUID{}
			runningByName := map[string]bool{}
			for running, vms := range tc.vms {
				for _, vm := range vms {
					require.Equal(t, uuid.Nil, uuidsByName[vm])
					inst := migration.Instance{
						UUID:                 uuid.New(),
						Source:               src.Name,
						SourceType:           src.SourceType,
						LastUpdateFromSource: time.Now(),
						Overrides:            api.InstanceOverride{},
						Properties:           api.InstanceProperties{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: vm}, Location: vm, Running: running},
					}

					_, err = d.instance.Create(t.Context(), inst)
					require.NoError(t, err)
					uuidsByName[vm] = inst.UUID
					runningByName[vm] = running
				}
			}

			statesByName := map[string]api.MigrationStatusType{}
			runID := uuid.NewString()
			for state, vms := range tc.queue {
				for _, vm := range vms {
					q := migration.QueueEntry{
						InstanceUUID:    uuidsByName[vm],
						BatchName:       "b1",
						MigrationStatus: state,
						SecretToken:     uuid.New(),
						Placement:       api.Placement{TargetName: "tgt", TargetProject: "default", StoragePools: map[string]string{"root": "default"}, Networks: map[string]api.NetworkPlacement{}, Running: runningByName[vm]},
					}

					originalPower, found := tc.originalPower[vm]
					if tc.guardKind != "" {
						q.Placement.TestRunID = runID
						if tc.guardKind == "replacement" {
							q.Placement.TestRunID = uuid.NewString()
						}
					}

					if found {
						q.Placement.SourceWasRunning = &originalPower
					}

					targetPower, found := tc.targetPower[vm]
					if found {
						q.Placement.Running = targetPower
					}

					_, err = d.queue.CreateEntry(t.Context(), q)
					require.NoError(t, err)
					statesByName[vm] = q.MigrationStatus
				}
			}

			origTarget := target.NewTarget
			origSource := source.NewVMSource
			defer func() {
				target.NewTarget = origTarget
				source.NewVMSource = origSource
			}()

			var cleaned []string
			var poweredOn []string
			var poweredOff []string
			target.NewTarget = func(tgt api.Target) (target.Target, error) {
				return &target.TargetMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					GetNameFunc:    func() string { return tgt.Name },
					ConnectFunc:    func(ctx context.Context) error { return nil },
					SetProjectFunc: func(project string) error { return nil },
					GetInstanceFunc: func(name string) (*incusAPI.Instance, string, error) {
						id := uuidsByName[name]
						if tc.wrongIdentity {
							id = uuid.New()
						}

						return &incusAPI.Instance{InstancePut: incusAPI.InstancePut{Config: map[string]string{
							"user.migration_source": "src", "volatile.uuid": id.String(),
						}}}, "", nil
					},
					CleanupVMFunc: func(ctx context.Context, name string, requireWorkerVolume bool) error {
						status, ok := statesByName[name]
						require.True(t, ok)
						if !tc.full {
							require.NotEqual(t, api.MIGRATIONSTATUS_FINISHED, status)
						}

						require.Equal(t, !tc.force && !tc.full, requireWorkerVolume)
						require.Contains(t, tc.cleanupVMs, name)
						cleaned = append(cleaned, name)
						return tc.cleanupErr
					},
				}, nil
			}

			source.NewVMSource = func(s api.Source) (source.Source, error) {
				return &source.SourceMock{
					TimeoutFunc: func() time.Duration { return time.Second },
					GetNameFunc: func() string { return s.Name },
					ConnectFunc: func(ctx context.Context) error { return nil },
					PowerOnVMFunc: func(ctx context.Context, name string) error {
						status, ok := statesByName[name]
						require.True(t, ok)
						if !tc.full {
							require.NotEqual(t, api.MIGRATIONSTATUS_FINISHED, status)
						}

						require.Contains(t, tc.powerOnVMs, name)
						poweredOn = append(poweredOn, name)
						return nil
					},
					PowerOffVMFunc: func(ctx context.Context, name string) error {
						require.Contains(t, tc.powerOffVMs, name)
						poweredOff = append(poweredOff, name)
						return nil
					},
				}, nil
			}

			var content []byte
			if tc.guardKind != "" {
				guard := api.BatchResetGuard{RunID: runID, Definition: batch.ToAPI(nil).BatchPut}
				for _, id := range uuidsByName {
					guard.AllowedInstances = append(guard.AllowedInstances, id)
				}

				if tc.guardKind == "definition" {
					guard.Definition.IncludeExpression = "false"
				}

				content, err = json.Marshal(guard)
				require.NoError(t, err)
			}

			statusCode, _ := probeAPI(t, client, http.MethodPost, path, bytes.NewReader(content), nil)
			require.Equal(t, tc.wantHTTPStatus, statusCode)
			require.ElementsMatch(t, tc.cleanupVMs, cleaned)
			require.ElementsMatch(t, tc.powerOnVMs, poweredOn)
			require.ElementsMatch(t, tc.powerOffVMs, poweredOff)
			resultBatch, err := d.batch.GetByName(t.Context(), "b1")
			require.NoError(t, err)
			require.Equal(t, tc.wantStatus, resultBatch.Status)

			resultQueue, err := d.queue.GetAllByBatch(t.Context(), "b1")
			require.NoError(t, err)
			require.Len(t, resultQueue, tc.wantQueueEntries)
		})
	}
}
