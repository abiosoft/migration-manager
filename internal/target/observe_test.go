package target

import (
	"fmt"
	"testing"

	incus "github.com/lxc/incus/v7/client"
	incusAPI "github.com/lxc/incus/v7/shared/api"
	"github.com/stretchr/testify/require"
)

func TestObserveVM(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		client := &observeIncusClient{unavailable: unavailable}
		target := &InternalIncusTarget{incusClient: client}
		observation, err := target.ObserveVM(t.Context(), "vm", true)
		require.NoError(t, err)
		require.Equal(t, "4", observation.Config["limits.cpu"])
		require.NotContains(t, observation.Config, "user.secret")
		require.NotContains(t, observation.Devices["root"], "secret")
		require.Equal(t, "project", observation.Project)
		require.Equal(t, "bridge", observation.Devices["eth0"]["network.type"])
		require.Equal(t, "192.0.2.10", observation.Devices["eth0"]["ipv4.address"])
		require.Equal(t, "member", client.member)
		if unavailable {
			require.Equal(t, "2GiB", observation.Volumes["root"].Capacity)
			require.Equal(t, "config", observation.Volumes["root"].CapacitySource)
			require.NotEmpty(t, observation.Volumes["data"].Error)
			require.NotEmpty(t, observation.GuestError)
			require.False(t, observation.GuestStateObserved)
		} else {
			require.Equal(t, "2147483648B", observation.Volumes["root"].Capacity)
			require.Equal(t, "state", observation.Volumes["root"].CapacitySource)
			require.Equal(t, "1073741824B", observation.Volumes["data"].Capacity)
			require.True(t, observation.GuestStateObserved)
			require.EqualValues(t, 25, observation.GuestProcesses)
		}
	}
}

type observeIncusClient struct {
	incus.InstanceServer
	unavailable bool
	member      string
}

func (c *observeIncusClient) GetInstance(name string) (*incusAPI.Instance, string, error) {
	return &incusAPI.Instance{
		Name: name, Project: "project", Location: "member", Status: "Running",
		InstancePut:    incusAPI.InstancePut{Config: map[string]string{"limits.cpu": "2"}},
		ExpandedConfig: map[string]string{"limits.cpu": "4", "user.secret": "private"},
		ExpandedDevices: map[string]map[string]string{
			"eth0": {"type": "nic", "network": "test", "ipv4.address": "192.0.2.10"},
			"root": {"type": "disk", "pool": "pool", "path": "/", "secret": "private"},
			"data": {"type": "disk", "pool": "pool", "source": "vm-disk1"},
		},
	}, "", nil
}

func (c *observeIncusClient) GetNetwork(name string) (*incusAPI.Network, string, error) {
	return &incusAPI.Network{Type: "bridge"}, "", nil
}

func (c *observeIncusClient) UseTarget(name string) incus.InstanceServer {
	c.member = name
	return c
}

func (c *observeIncusClient) GetStoragePoolVolume(pool string, volumeType string, name string) (*incusAPI.StorageVolume, string, error) {
	size := "2GiB"
	if volumeType == "custom" {
		if c.unavailable {
			return nil, "", fmt.Errorf("Volume unavailable")
		}

		size = "1GiB"
	}

	return &incusAPI.StorageVolume{StorageVolumePut: incusAPI.StorageVolumePut{Config: map[string]string{"size": size}}}, "", nil
}

func (c *observeIncusClient) GetInstanceState(name string) (*incusAPI.InstanceState, string, error) {
	if c.unavailable {
		return nil, "", fmt.Errorf("Guest state unavailable")
	}

	return &incusAPI.InstanceState{Processes: 25}, "", nil
}

func (c *observeIncusClient) GetStoragePoolVolumeState(pool string, volumeType string, name string) (*incusAPI.StorageVolumeState, error) {
	if c.unavailable {
		return nil, fmt.Errorf("Volume state unavailable")
	}

	size := int64(2 * 1024 * 1024 * 1024)
	if volumeType == "custom" {
		size /= 2
	}

	return &incusAPI.StorageVolumeState{Usage: &incusAPI.StorageVolumeStateUsage{Total: size}}, nil
}
