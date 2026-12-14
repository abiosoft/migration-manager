package target

import (
	"context"
	"fmt"
	"testing"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"
)

func TestCleanupCompletedVM(t *testing.T) {
	for _, requireWorker := range []bool{true, false} {
		t.Run(map[bool]string{true: "retain without worker", false: "delete completed VM"}[requireWorker], func(t *testing.T) {
			client := &cleanupIncusClient{}
			target := &InternalIncusTarget{incusClient: client}
			require.NoError(t, target.CleanupVM(t.Context(), "vm", requireWorker))
			require.Equal(t, !requireWorker, client.deletedVM)
			if requireWorker {
				require.Empty(t, client.deletedVolumes)
			} else {
				require.Equal(t, []string{"pool/custom/data"}, client.deletedVolumes)
			}
		})
	}
}

type cleanupIncusClient struct {
	incus.InstanceServer
	deletedVM      bool
	deletedVolumes []string
	instance       *incusAPI.Instance
	failOnce       bool
}

func (c *cleanupIncusClient) GetInstanceNames(instanceType incusAPI.InstanceType) ([]string, error) {
	if c.deletedVM {
		return nil, nil
	}

	return []string{"vm"}, nil
}

func (c *cleanupIncusClient) GetInstance(name string) (*incusAPI.Instance, string, error) {
	if c.instance != nil {
		return c.instance, "", nil
	}

	c.instance = &incusAPI.Instance{InstancePut: incusAPI.InstancePut{
		Config: map[string]string{"user.migration_source": "src"},
		Devices: map[string]map[string]string{
			"data":   {"type": "disk", "pool": "pool", "source": "data", "user.migration_source": "source-disk"},
			"worker": {"type": "disk", "pool": "pool", "source": "migration-worker"},
		},
	}}
	return c.instance, "", nil
}

func (c *cleanupIncusClient) UpdateInstance(name string, value incusAPI.InstancePut, etag string) (incus.Operation, error) {
	c.instance.InstancePut = value
	return cleanupOperation{}, nil
}

func (c *cleanupIncusClient) DeleteInstance(name string) (incus.Operation, error) {
	if len(c.deletedVolumes) == 0 {
		return nil, fmt.Errorf("Data volume must be deleted before VM")
	}

	c.deletedVM = true
	return cleanupOperation{}, nil
}

func (c *cleanupIncusClient) UseTarget(name string) incus.InstanceServer {
	return c
}

func (c *cleanupIncusClient) GetStoragePoolVolumeNames(pool string) ([]string, error) {
	return []string{"custom/data", "custom/migration-worker", "custom/unrelated"}, nil
}

func (c *cleanupIncusClient) DeleteStoragePoolVolume(pool string, volumeType string, name string) error {
	if c.failOnce {
		c.failOnce = false
		return fmt.Errorf("Temporary volume deletion failure")
	}

	c.deletedVolumes = append(c.deletedVolumes, pool+"/"+volumeType+"/"+name)
	return nil
}

func TestCleanupVMRetry(t *testing.T) {
	client := &cleanupIncusClient{failOnce: true}
	target := &InternalIncusTarget{incusClient: client}
	require.Error(t, target.CleanupVM(t.Context(), "vm", false))
	require.False(t, client.deletedVM)
	require.NotEmpty(t, client.instance.Config["user.migration.cleanup"])
	require.NotContains(t, client.instance.Devices, "data")
	require.NoError(t, target.CleanupVM(t.Context(), "vm", false))
	require.True(t, client.deletedVM)
	require.Equal(t, []string{"pool/custom/data"}, client.deletedVolumes)
}

type cleanupOperation struct {
	incus.Operation
}

func (c cleanupOperation) WaitContext(ctx context.Context) error {
	return ctx.Err()
}
