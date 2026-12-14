package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/internal/migration"
	"github.com/FuturFusion/migration-manager/internal/migration/endpoint/mock"
	"github.com/FuturFusion/migration-manager/internal/properties"
	"github.com/FuturFusion/migration-manager/internal/target"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestInstanceTargetGet(t *testing.T) {
	require.NoError(t, properties.InitDefinitions())
	original := target.NewTarget
	defer func() { target.NewTarget = original }()

	for _, status := range []api.MigrationStatusType{api.MIGRATIONSTATUS_FINISHED, api.MIGRATIONSTATUS_BACKGROUND_IMPORT} {
		t.Run(string(status), func(t *testing.T) {
			d := daemonSetup(t)
			_, err := d.source.Create(t.Context(), migration.Source{
				Name: "src", SourceType: api.SOURCETYPE_VMWARE,
				Properties: json.RawMessage(`{"endpoint":"https://source","username":"u","password":"p"}`),
				EndpointFunc: func(api.Source) (migration.SourceEndpoint, error) {
					return &mock.SourceEndpointMock{
						ConnectFunc: func(ctx context.Context) error { return nil },
						DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
							return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
						},
					}, nil
				},
			})
			require.NoError(t, err)
			_, err = d.target.Create(t.Context(), migration.Target{
				Name: "target", TargetType: api.TARGETTYPE_INCUS, Properties: json.RawMessage(`{"endpoint":"https://target","connection_timeout":"30s"}`),
				EndpointFunc: func(api.Target) (migration.TargetEndpoint, error) {
					return &mock.TargetEndpointMock{
						ConnectFunc:                func(ctx context.Context) error { return nil },
						IsWaitingForOIDCTokensFunc: func() bool { return false },
						DoBasicConnectivityCheckFunc: func() (api.ExternalConnectivityStatus, *x509.Certificate) {
							return api.EXTERNALCONNECTIVITYSTATUS_OK, nil
						},
					}, nil
				},
			})
			require.NoError(t, err)
			_, err = d.batch.Create(t.Context(), migration.Batch{
				Name: "batch", IncludeExpression: "true", Status: api.BATCHSTATUS_DEFINED,
				Defaults: api.BatchDefaults{Placement: api.BatchPlacement{Target: "target", TargetProject: "project", StoragePool: "pool"}},
				Config:   api.BatchConfig{BackgroundSyncInterval: api.AsDuration(time.Minute), FinalBackgroundSyncLimit: api.AsDuration(time.Minute)},
			})
			require.NoError(t, err)
			id := uuid.New()
			_, err = d.instance.Create(t.Context(), migration.Instance{
				UUID: id, Source: "src", SourceType: api.SOURCETYPE_VMWARE,
				Properties: api.InstanceProperties{UUID: id, Location: "/path/to/vm", InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "vm"}},
			})
			require.NoError(t, err)
			_, err = d.queue.CreateEntry(t.Context(), migration.QueueEntry{
				InstanceUUID: id, BatchName: "batch", SecretToken: uuid.New(), MigrationStatus: status,
				Placement: api.Placement{TargetName: "target", TargetProject: "project", StoragePools: map[string]string{"root": "pool"}, Networks: map[string]api.NetworkPlacement{}},
			})
			require.NoError(t, err)

			observed := false
			target.NewTarget = func(destination api.Target) (target.Target, error) {
				require.Equal(t, "target", destination.Name)
				return &target.TargetMock{
					TimeoutFunc:    func() time.Duration { return time.Second },
					ConnectFunc:    func(ctx context.Context) error { return nil },
					DisconnectFunc: func(ctx context.Context) error { return nil },
					SetProjectFunc: func(project string) error {
						require.Equal(t, "project", project)
						return nil
					},
					ObserveVMFunc: func(ctx context.Context, name string, guest bool) (*api.InstanceTarget, error) {
						require.Equal(t, "vm", name)
						require.True(t, guest)
						observed = true
						return &api.InstanceTarget{Name: "independent-target", GuestProcesses: 10}, nil
					},
				}, nil
			}

			client, baseURL := startTestDaemon(t, d, []APIEndpoint{api10Cmd, instanceTargetCmd}, nil)
			code, body := probeAPI(t, client, http.MethodGet, baseURL+"/1.0", nil, nil)
			require.Equal(t, http.StatusOK, code)
			var serverResponse struct {
				Metadata api.ServerUntrusted `json:"metadata"`
			}

			require.NoError(t, json.Unmarshal([]byte(body), &serverResponse))
			require.Equal(t, d.ServerCert().Fingerprint(), serverResponse.Metadata.ServerFingerprint)
			code, body = probeAPI(t, client, http.MethodGet, baseURL+"/1.0/instances/"+id.String()+"/target?guest=1", nil, nil)
			if status == api.MIGRATIONSTATUS_FINISHED {
				require.Equal(t, http.StatusOK, code, body)
				require.True(t, observed)
				var response struct {
					Metadata api.InstanceTarget `json:"metadata"`
				}

				require.NoError(t, json.Unmarshal([]byte(body), &response))
				require.Equal(t, "independent-target", response.Metadata.Name)
			} else {
				require.Equal(t, http.StatusBadRequest, code, body)
				require.False(t, observed)
			}
		})
	}
}
