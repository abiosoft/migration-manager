package cmds

import (
	"context"
	"maps"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lxc/incus/v7/shared/units"
	"github.com/spf13/cobra"

	"github.com/FuturFusion/migration-manager/shared/api"
)

type migrationTestCheck struct {
	Name     string `json:"name"`
	Status   string `json:"status"`
	Source   string `json:"source,omitempty"`
	Note     string `json:"note,omitempty"`
	Expected string `json:"expected"`
	Observed string `json:"observed"`
}

type migrationTestVerification struct {
	InstanceUUID uuid.UUID            `json:"instance_uuid"`
	Placement    api.Placement        `json:"placement"`
	Observation  *api.InstanceTarget  `json:"observation,omitempty"`
	Checks       []migrationTestCheck `json:"checks"`
}

func (v migrationTestVerification) waitingForAgent() bool {
	if len(v.Checks) == 0 {
		return false
	}

	agent := v.Checks[len(v.Checks)-1]
	return agent.Name == "guest_agent" && agent.Status == "failed" && failedMigrationChecks(v.Checks) == 1
}

func (r *migrationTestRecord) updateVerification(cmd *cobra.Command, instance api.Instance, indexes map[uuid.UUID]int, result migrationTestVerification) {
	index, exists := indexes[instance.UUID]
	if exists {
		r.Verifications[index] = result
	} else {
		indexes[instance.UUID] = len(r.Verifications)
		r.Verifications = append(r.Verifications, result)
	}

	if result.waitingForAgent() {
		if !exists {
			r.logf(cmd.OutOrStderr(), "Waiting for guest agent on %q (%s)", instance.GetName(), instance.UUID)
		}

		return
	}

	for _, check := range result.Checks {
		if check.Name == "guest_agent" && check.Status == "skipped" {
			r.logf(cmd.OutOrStderr(), "Guest agent check skipped for %q (%s): %s", instance.GetName(), instance.UUID, check.Observed)
		}
	}

	r.logf(cmd.OutOrStderr(), "Verified instance %q (%s): %d failed checks", instance.GetName(), instance.UUID, failedMigrationChecks(result.Checks))
}

func (c *cmdTestPrepare) verifyMigration(ctx context.Context, instance api.Instance, placement api.Placement, slots chan struct{}, updates chan<- migrationTestVerification) {
	query := ""
	if c.flagCheckAgent && placement.Running {
		query = "guest=1"
	}

	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}

		var observation api.InstanceTarget
		err := c.get(ctx, "/instances/"+instance.UUID.String()+"/target", query, &observation)
		<-slots
		if ctx.Err() != nil {
			return
		}

		result := migrationTestVerification{InstanceUUID: instance.UUID, Placement: placement}
		if err != nil {
			result.Checks = []migrationTestCheck{{Name: "target_observation", Status: "failed", Expected: "readable target VM", Observed: err.Error()}}
		} else {
			result.Observation = &observation
			result.Checks = compareMigrationTarget(instance, placement, observation)
			if c.flagCheckAgent {
				result.Checks = append(result.Checks, migrationGuestAgentCheck(placement, observation))
			}
		}

		select {
		case updates <- result:
		case <-ctx.Done():
			return
		}

		if !result.waitingForAgent() {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(c.flagPollInterval):
		}
	}
}

func migrationGuestAgentCheck(placement api.Placement, observation api.InstanceTarget) migrationTestCheck {
	check := migrationTestCheck{Name: "guest_agent", Expected: "agent-reported processes"}
	if !placement.Running {
		check.Status = "skipped"
		check.Observed = "VM is configured to remain stopped after migration"
		return check
	}

	check.Status = "passed"
	check.Observed = strconv.FormatInt(observation.GuestProcesses, 10)
	if !observation.GuestStateObserved || observation.GuestProcesses <= 0 {
		check.Status = "failed"
		if observation.GuestError != "" {
			check.Observed = observation.GuestError
		}
	}

	return check
}

func failedMigrationChecks(checks []migrationTestCheck) int {
	failed := 0
	for _, check := range checks {
		if check.Status == "failed" {
			failed++
		}
	}

	return failed
}

func compareMigrationTarget(instance api.Instance, placement api.Placement, actual api.InstanceTarget) []migrationTestCheck {
	props := instance.InstanceProperties
	props.Apply(instance.Overrides.InstancePropertiesConfigurable)
	checks := []migrationTestCheck{}
	check := func(name string, source string, expected string, observed string, passed bool, note string) {
		status := "failed"
		if passed {
			status = "passed"
		}

		if source == expected {
			note = ""
		}

		checks = append(checks, migrationTestCheck{Name: name, Status: status, Source: source, Expected: expected, Observed: observed, Note: note})
	}

	preserved := func(name string, source string, observed string, passed bool) {
		check(name, source, source, observed, passed, "")
	}

	check("name", instance.Name, props.Name, actual.Name, props.Name != "" && actual.Name == props.Name, "Override")
	check("type", "", "virtual-machine", actual.Type, actual.Type == "virtual-machine", "")
	check("project", "", placement.TargetProject, actual.Project, actual.Project != "" && actual.Project == placement.TargetProject, "")
	check("architecture", instance.Architecture, props.Architecture, actual.Architecture, props.Architecture != "" && actual.Architecture == props.Architecture, "Override")
	id, err := uuid.Parse(actual.Config["volatile.uuid"])
	preserved("uuid", instance.UUID.String(), actual.Config["volatile.uuid"], err == nil && id == instance.UUID)
	check("source", "", instance.Source, actual.Config["user.migration_source"], actual.Config["user.migration_source"] == instance.Source, "")
	cpus, err := strconv.ParseInt(actual.Config["limits.cpu"], 10, 64)
	check("cpus", strconv.FormatInt(instance.CPUs, 10), strconv.FormatInt(props.CPUs, 10), actual.Config["limits.cpu"], err == nil && props.CPUs > 0 && cpus == props.CPUs, "Override")
	memory, err := units.ParseByteSizeString(actual.Config["limits.memory"])
	check("memory_bytes", strconv.FormatInt(instance.Memory, 10), strconv.FormatInt(props.Memory, 10), actual.Config["limits.memory"], err == nil && props.Memory > 0 && memory == props.Memory, "Override")
	legacyBoot, err := strconv.ParseBool(actual.Config["security.csm"])
	preserved("legacy_boot", strconv.FormatBool(instance.LegacyBoot), actual.Config["security.csm"], err == nil && legacyBoot == props.LegacyBoot)
	secureBoot, err := strconv.ParseBool(actual.Config["security.secureboot"])
	expectedSecureBoot := props.SecureBoot && !props.LegacyBoot
	check("secure_boot", strconv.FormatBool(instance.SecureBoot), strconv.FormatBool(expectedSecureBoot), actual.Config["security.secureboot"], err == nil && secureBoot == expectedSecureBoot, "Legacy boot requires secure boot off")
	sourceStatus := "Stopped"
	if instance.Running {
		sourceStatus = "Running"
	}

	status := "Stopped"
	if placement.Running {
		status = "Running"
	}

	check("power_state", sourceStatus, status, actual.Status, actual.Status == status, "Power policy")
	macs := []string{}
	nics := map[string]map[string]string{}
	disks := map[string]string{}
	actualDisks := []string{}
	tpms := 0
	rootDisk := ""
	rootCount := 0
	for _, name := range slices.Sorted(maps.Keys(actual.Devices)) {
		device := actual.Devices[name]
		switch device["type"] {
		case "nic":
			mac := normalizedMigrationMAC(device["hwaddr"])
			macs = append(macs, mac)
			nics[mac] = device
		case "disk":
			if device["pool"] == "" {
				continue
			}

			sourceDisk := device["user.migration_source"]
			actualDisks = append(actualDisks, sourceDisk)
			disks[sourceDisk] = name
			if device["path"] == "/" {
				rootDisk = sourceDisk
				rootCount++
			}

		case "tpm":
			tpms++
		}
	}

	expectedTPMs := 0
	if props.TPM {
		expectedTPMs = 1
	}

	preserved("tpm_count", strconv.Itoa(expectedTPMs), strconv.Itoa(tpms), tpms == expectedTPMs)
	expectedMACs := make([]string, 0, len(props.NICs))
	for _, nic := range props.NICs {
		mac := normalizedMigrationMAC(nic.HardwareAddress)
		expectedMACs = append(expectedMACs, mac)
		device := nics[mac]
		network, found := placement.Networks[nic.HardwareAddress]
		validNetwork := found && api.ValidNICType(string(network.NICType)) == nil && network.Network != ""
		sourceNetwork := nic.Location
		if sourceNetwork == "" {
			sourceNetwork = nic.SourceSpecificID
		}

		networkNote := "Network mapping"
		if nic.Location != "" && network.Network != "" && network.Network != strings.ReplaceAll(path.Base(nic.Location), " ", "-") {
			networkNote = "Network override"
		}

		name := "nic." + mac + ".network"
		if network.NICType == api.INCUSNICTYPE_MANAGED || (network.NICType == api.INCUSNICTYPE_PHYSICAL && device["network"] != "") {
			check(name, sourceNetwork, network.Network, device["network"], validNetwork && device["network"] == network.Network, networkNote)

			if network.NICType == api.INCUSNICTYPE_MANAGED && nic.IPv4Address != "" && (device["network.type"] == "bridge" || device["network.type"] == "ovn") {
				preserved("nic."+mac+".ipv4.address", nic.IPv4Address, device["ipv4.address"], device["ipv4.address"] == nic.IPv4Address)
			}
		} else {
			check(name, sourceNetwork, string(network.NICType)+":"+network.Network, device["nictype"]+":"+device["parent"], validNetwork && device["nictype"] == string(network.NICType) && device["parent"] == network.Network, networkNote)
			vlan := device["vlan"]
			if device["vlan.tagged"] != "" {
				vlan = device["vlan.tagged"]
			}

			check("nic."+mac+".vlan", "", network.VlanID, vlan, normalizedMigrationVLANs(vlan) == normalizedMigrationVLANs(network.VlanID), "Network placement")
		}
	}

	slices.Sort(macs)
	slices.Sort(expectedMACs)
	validMACs := true
	for index, mac := range expectedMACs {
		validMACs = validMACs && !strings.HasPrefix(mac, "invalid:") && (index == 0 || mac != expectedMACs[index-1])
	}

	preserved("nic_macs", strings.Join(expectedMACs, ","), strings.Join(macs, ","), validMACs && slices.Equal(macs, expectedMACs))
	preserved("nic_count", strconv.Itoa(len(instance.NICs)), strconv.Itoa(len(macs)), len(macs) == len(expectedMACs))
	sourceDisks := []string{}
	expectedDisks := []string{}
	for index, disk := range props.Disks {
		sourceDisks = append(sourceDisks, disk.Name)
		if index != 0 && !disk.Supported {
			continue
		}

		expectedDisks = append(expectedDisks, disk.Name)
		deviceName, found := disks[disk.Name]
		device := actual.Devices[deviceName]
		pool := placement.StoragePools[disk.Name]
		check("disk."+disk.Name+".pool", "", pool, device["pool"], found && pool != "" && device["pool"] == pool, "Storage placement")
		volume := actual.Volumes[deviceName]
		capacity, err := units.ParseByteSizeString(volume.Capacity)
		observed := volume.Capacity
		if volume.Error != "" {
			observed = volume.Error
		}

		preserved("disk."+disk.Name+".capacity_at_least_bytes", strconv.FormatInt(disk.Capacity, 10), observed, found && err == nil && volume.Error == "" && disk.Capacity > 0 && capacity >= disk.Capacity)
		if index == 0 {
			preserved("root_disk", disk.Name, rootDisk, rootDisk == disk.Name)
		}
	}

	slices.Sort(sourceDisks)
	slices.Sort(expectedDisks)
	slices.Sort(actualDisks)
	validDisks := len(expectedDisks) > 0
	for index, name := range expectedDisks {
		validDisks = validDisks && name != "" && (index == 0 || name != expectedDisks[index-1])
	}

	check("disk_sources", strings.Join(sourceDisks, ","), strings.Join(expectedDisks, ","), strings.Join(actualDisks, ","), validDisks && slices.Equal(expectedDisks, actualDisks), "Unsupported disks excluded")
	check("disk_count", strconv.Itoa(len(sourceDisks)), strconv.Itoa(len(expectedDisks)), strconv.Itoa(len(actualDisks)), len(actualDisks) == len(expectedDisks), "Unsupported disks excluded")
	check("root_disk_count", "", "1", strconv.Itoa(rootCount), rootCount == 1, "")
	return checks
}

func normalizedMigrationMAC(value string) string {
	mac, err := net.ParseMAC(value)
	if err != nil {
		return "invalid:" + value
	}

	return mac.String()
}

func normalizedMigrationVLANs(value string) string {
	parts := strings.Split(value, ",")
	for index := range parts {
		parts[index] = strings.TrimSpace(parts[index])
	}

	slices.Sort(parts)
	return strings.Join(parts, ",")
}
