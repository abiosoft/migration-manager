package target

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func (t *InternalIncusTarget) ObserveVM(ctx context.Context, name string, includeGuestState bool) (*api.InstanceTarget, error) {
	instance, _, err := t.GetInstance(name)
	if err != nil {
		return nil, err
	}

	observation := &api.InstanceTarget{
		ObservedAt:   time.Now().UTC(),
		Name:         instance.Name,
		Type:         instance.Type,
		Project:      instance.Project,
		Architecture: instance.Architecture,
		Status:       instance.Status,
		Config:       map[string]string{},
		Devices:      map[string]map[string]string{},
		Volumes:      map[string]api.InstanceTargetVolume{},
	}

	config := instance.ExpandedConfig
	if config == nil {
		config = instance.Config
	}

	for _, key := range []string{"limits.cpu", "limits.memory", "security.csm", "security.secureboot", "volatile.uuid", "user.migration_source"} {
		value, found := config[key]
		if found {
			observation.Config[key] = value
		}
	}

	devices := instance.ExpandedDevices
	if devices == nil {
		devices = instance.Devices
	}

	client := t.incusClient.UseTarget(instance.Location)
	for deviceName, device := range devices {
		filtered := map[string]string{}
		for key, value := range device {
			if slices.Contains([]string{"type", "name", "path", "pool", "source", "network", "nictype", "parent", "hwaddr", "ipv4.address", "vlan", "vlan.tagged", "user.migration_source"}, key) {
				filtered[key] = value
			}
		}

		if device["type"] == "nic" && device["network"] != "" {
			network, _, err := t.incusClient.GetNetwork(device["network"])
			if err != nil {
				return nil, err
			}

			filtered["network.type"] = network.Type
		}

		observation.Devices[deviceName] = filtered
		if device["type"] != "disk" || device["pool"] == "" {
			continue
		}

		volumeType := "custom"
		volumeName := device["source"]
		if device["path"] == "/" {
			volumeType = "virtual-machine"
			volumeName = instance.Name
		}

		volume, _, err := client.GetStoragePoolVolume(device["pool"], volumeType, volumeName)
		if err != nil {
			observation.Volumes[deviceName] = api.InstanceTargetVolume{Error: err.Error()}
			continue
		}

		observedVolume := api.InstanceTargetVolume{Capacity: volume.Config["size"], CapacitySource: "config"}
		state, stateErr := client.GetStoragePoolVolumeState(device["pool"], volumeType, volumeName)
		if stateErr == nil && state != nil && state.Usage != nil && state.Usage.Total > 0 {
			observedVolume.Capacity = strconv.FormatInt(state.Usage.Total, 10) + "B"
			observedVolume.CapacitySource = "state"
		} else if observedVolume.Capacity == "" {
			observedVolume.Error = "Target volume capacity is unavailable"
			if stateErr != nil {
				observedVolume.Error += ": " + stateErr.Error()
			}
		}

		observation.Volumes[deviceName] = observedVolume
	}

	if includeGuestState {
		state, _, err := t.incusClient.GetInstanceState(name)
		if err != nil {
			observation.GuestError = err.Error()
		} else {
			observation.GuestStateObserved = true
			observation.GuestProcesses = state.Processes
		}
	}

	return observation, ctx.Err()
}
