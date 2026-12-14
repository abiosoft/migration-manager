package api

import "time"

// InstanceTarget is an independent, filtered observation of a migrated Incus VM.
//
// swagger:model
type InstanceTarget struct {
	ObservedAt         time.Time                       `json:"observed_at"`
	Name               string                          `json:"name"`
	Type               string                          `json:"type"`
	Project            string                          `json:"project"`
	Architecture       string                          `json:"architecture"`
	Status             string                          `json:"status"`
	Config             map[string]string               `json:"config"`
	Devices            map[string]map[string]string    `json:"devices"`
	Volumes            map[string]InstanceTargetVolume `json:"volumes"`
	GuestStateObserved bool                            `json:"guest_state_observed"`
	GuestProcesses     int64                           `json:"guest_processes"`
	GuestError         string                          `json:"guest_error,omitempty"`
}

// InstanceTargetVolume describes a volume read from the target storage API.
//
// swagger:model
type InstanceTargetVolume struct {
	Capacity       string `json:"capacity"`
	CapacitySource string `json:"capacity_source"`
	Error          string `json:"error,omitempty"`
}
