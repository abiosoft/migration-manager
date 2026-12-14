package cmds

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func migrationVerificationFixture() (api.Instance, api.Placement, api.InstanceTarget) {
	id := uuid.New()
	instance := api.Instance{
		Source: "src",
		InstanceProperties: api.InstanceProperties{
			UUID: id, LegacyBoot: true, SecureBoot: true,
			InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "original", CPUs: 2, Memory: 1024 * 1024 * 1024, Architecture: "x86_64"},
			NICs:                           []api.InstancePropertiesNIC{{HardwareAddress: "AA:BB:CC:DD:EE:FF"}},
			Disks:                          []api.InstancePropertiesDisk{{Name: "root.vmdk", Capacity: 1024 * 1024 * 1024, Supported: true}, {Name: "skip.vmdk", Supported: false}},
		},
		Overrides: api.InstanceOverride{InstancePropertiesConfigurable: api.InstancePropertiesConfigurable{Name: "renamed", CPUs: 4}},
	}

	placement := api.Placement{
		TargetName: "target", TargetProject: "project", Running: true,
		StoragePools: map[string]string{"root.vmdk": "pool"},
		Networks:     map[string]api.NetworkPlacement{"AA:BB:CC:DD:EE:FF": {NICType: api.INCUSNICTYPE_BRIDGED, Network: "bridge", VlanID: "2,1"}},
	}

	observation := api.InstanceTarget{
		Name: "renamed", Type: "virtual-machine", Project: "project", Architecture: "x86_64", Status: "Running",
		Config: map[string]string{"limits.cpu": "4", "limits.memory": "1GiB", "security.csm": "true", "security.secureboot": "false", "volatile.uuid": id.String(), "user.migration_source": "src"},
		Devices: map[string]map[string]string{
			"root": {"type": "disk", "path": "/", "pool": "pool", "user.migration_source": "root.vmdk"},
			"eth0": {"type": "nic", "hwaddr": "aa:bb:cc:dd:ee:ff", "nictype": "bridged", "parent": "bridge", "vlan.tagged": "1,2"},
		},
		Volumes: map[string]api.InstanceTargetVolume{"root": {Capacity: "2GiB"}},
	}

	return instance, placement, observation
}

func TestCompareMigrationTarget(t *testing.T) {
	instance, placement, observation := migrationVerificationFixture()
	require.Zero(t, failedMigrationChecks(compareMigrationTarget(instance, placement, observation)))
	require.Equal(t, "original", instance.Name)

	nic := &instance.NICs[0]
	nic.Location = "/datacenter/network/original"
	nic.IPv4Address = "192.0.2.10"
	placement.Networks[nic.HardwareAddress] = api.NetworkPlacement{NICType: api.INCUSNICTYPE_MANAGED, Network: "custom"}
	device := observation.Devices["eth0"]
	device["network"] = "custom"
	device["network.type"] = "ovn"
	device["ipv4.address"] = "192.0.2.11"
	byName := map[string]migrationTestCheck{}
	for _, check := range compareMigrationTarget(instance, placement, observation) {
		byName[check.Name] = check
	}

	require.Equal(t, "2", byName["cpus"].Source)
	require.Equal(t, "4", byName["cpus"].Expected)
	require.Equal(t, "Override", byName["cpus"].Note)
	require.Equal(t, "Network override", byName["nic.aa:bb:cc:dd:ee:ff.network"].Note)
	require.Equal(t, "failed", byName["nic.aa:bb:cc:dd:ee:ff.ipv4.address"].Status)
	require.Equal(t, "passed", byName["nic_macs"].Status)
	require.Empty(t, byName["project"].Source)
	device["ipv4.address"] = nic.IPv4Address
	require.Zero(t, failedMigrationChecks(compareMigrationTarget(instance, placement, observation)))

	observation.Config["limits.memory"] = "not a size"
	observation.Config["volatile.uuid"] = uuid.NewString()
	observation.Volumes["root"] = api.InstanceTargetVolume{Error: "Storage read failed"}
	observation.Devices["extra"] = map[string]string{"type": "nic", "hwaddr": "00:11:22:33:44:55"}
	checks := compareMigrationTarget(instance, placement, observation)
	failed := map[string]bool{}
	for _, check := range checks {
		if check.Status == "failed" {
			failed[check.Name] = true
		}
	}

	require.Equal(t, map[string]bool{"memory_bytes": true, "uuid": true, "disk.root.vmdk.capacity_at_least_bytes": true, "nic_macs": true, "nic_count": true}, failed)

	instance, placement, observation = migrationVerificationFixture()
	instance.NICs = append(instance.NICs, instance.NICs[0])
	observation.Devices["eth1"] = observation.Devices["eth0"]
	instance.Disks = append(instance.Disks, instance.Disks[0])
	observation.Devices["duplicate"] = map[string]string{"type": "disk", "pool": "pool", "user.migration_source": "root.vmdk"}
	checks = compareMigrationTarget(instance, placement, observation)
	for _, check := range checks {
		if check.Name == "nic_macs" || check.Name == "disk_sources" {
			require.Equal(t, "failed", check.Status, "Ambiguous identities must not pass comparison")
		}
	}
}
