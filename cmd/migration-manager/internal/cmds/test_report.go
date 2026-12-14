package cmds

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"html/template"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/FuturFusion/migration-manager/shared/api"
)

//go:embed test_report.html
var migrationTestReportTemplate string

var migrationTestReport = template.Must(template.New("result").Funcs(template.FuncMap{
	"time": func(value time.Time) string {
		if value.IsZero() {
			return "—"
		}

		return value.UTC().Format("2006-01-02 15:04:05 UTC")
	},
	"tone": migrationTestReportTone,
	"percent": func(count int, total int) int {
		if total == 0 {
			return 0
		}

		return 100 * count / total
	},
	"label": func(value string) string {
		return strings.ReplaceAll(value, "_", " ")
	},
}).Parse(migrationTestReportTemplate))

type migrationTestReportView struct {
	Record           migrationTestRecord
	Instances        []migrationTestReportInstance
	Completed        int
	Verified         int
	Passed           int
	Failed           int
	Skipped          int
	Incomplete       int
	TotalChecks      int
	Duration         string
	Active           bool
	ShowCleanupCount bool
	WaitingForChecks bool
	ChecksInProgress bool
	Summary          string
	LinksAvailable   bool
	BatchLinks       []migrationTestReportBatch
	Events           []migrationTestReportEvent
}

type migrationTestReportLink struct {
	Name string
	URL  string
}

type migrationTestReportBatch struct {
	migrationTestReportLink
	State   string
	Running bool
}

type migrationTestReportInstance struct {
	Running    bool
	Name       string
	UUID       string
	Batch      migrationTestReportLink
	Source     migrationTestReportLink
	Target     migrationTestReportLink
	URL        string
	QueueURL   string
	LogsURL    string
	State      string
	Message    string
	CheckState string
	Checks     []migrationTestCheck
	Logs       []migrationTestWorkerLog
}

type migrationTestReportEvent struct {
	Count    int
	At       time.Time
	Finished int
	Total    int
}

func migrationTestUIURL(value string) (string, error) {
	if value == "" {
		return "", nil
	}

	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return "", fmt.Errorf("UI URL must be an absolute HTTP(S) base URL without credentials, query, or fragment")
	}

	host, _, _ := strings.Cut(parsed.Hostname(), "%")
	ip := net.ParseIP(host)
	if strings.Contains(host, "*") || (ip != nil && ip.IsUnspecified()) {
		return "", fmt.Errorf("UI URL must use a reachable hostname or IP, rather than a wildcard address")
	}

	if parsed.Port() != "" {
		port, err := strconv.Atoi(parsed.Port())
		if err != nil || port < 1 || port > 65535 {
			return "", fmt.Errorf("UI URL port must be between 1 and 65535")
		}
	}

	return strings.TrimRight(parsed.String(), "/"), nil
}

func (c *cmdTestPrepare) discoverReportURL(ctx context.Context, record *migrationTestRecord) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var network api.SystemNetwork
	err := c.get(ctx, "/system/network", "", &network)
	if err != nil {
		record.DiagnosticErrors = append(record.DiagnosticErrors, "Report links unavailable: "+err.Error())
		return
	}

	for _, candidate := range []string{network.WorkerEndpoint, "https://" + network.Address} {
		value, err := migrationTestUIURL(candidate)
		if err == nil && value != "" {
			record.UIURL = value
			return
		}
	}

	record.DiagnosticErrors = append(record.DiagnosticErrors, "Report links unavailable: set --ui-url to the public Migration Manager base URL")
}

func migrationTestReportTone(status string) string {
	switch status {
	case "checks_passed", "passed", "Finished":
		return "good"
	case "failed", "timed_out", "interrupted", "recovery_failed", "Error", "Canceled":
		return "bad"
	case "recovered", "migration_complete", "skipped", "incomplete", "not checked", "Blocked", "Conflict":
		return "warning"
	default:
		return "neutral"
	}
}

func renderMigrationTestReport(record migrationTestRecord) ([]byte, error) {
	candidate := record.UIURL
	if candidate == "" {
		candidate = record.ServerEndpoint
	}

	base, err := migrationTestUIURL(candidate)
	if err != nil {
		base = ""
	}

	record.UIURL = base
	view := migrationTestReportView{Record: record, Active: !migrationTestTerminal(record.Status)}
	view.Record.Log = slices.Clone(record.Log)
	slices.Reverse(view.Record.Log)
	view.LinksAvailable = base != ""
	view.ShowCleanupCount = record.Status == "resetting" || record.Status == "syncing"
	pending := view.Active && record.Status != "cleaning_up" && record.Status != "recovering"
	view.ChecksInProgress = pending && record.VerifyProperties
	view.WaitingForChecks = view.ChecksInProgress && len(record.Verifications) == 0
	resource := func(kind string, name string) migrationTestReportLink {
		link := migrationTestReportLink{Name: name}
		if base != "" && name != "" {
			link.URL = base + "/ui/" + kind + "/" + url.PathEscape(name)
		}

		return link
	}

	latest := map[uuid.UUID]api.QueueEntry{}
	owners := map[uuid.UUID]string{}
	for _, batch := range record.Batches {
		for _, instance := range batch.Instances {
			owners[instance.UUID] = batch.Batch.Name
		}
	}

	// Older records only have queue snapshots for the observation history.
	var owned map[uuid.UUID]api.QueueEntry
	if len(record.Log) == 0 {
		owned = make(map[uuid.UUID]api.QueueEntry)
	}

	for _, observation := range record.Observations {
		clear(owned)
		for _, entry := range observation.Entries {
			batch, found := owners[entry.InstanceUUID]
			if found && batch == entry.BatchName && entry.Placement.TestRunID == record.ID {
				if owned != nil {
					owned[entry.InstanceUUID] = entry
				}

				latest[entry.InstanceUUID] = entry
			}
		}

		if owned == nil {
			continue
		}

		event := migrationTestReportEvent{Count: 1, At: observation.At, Total: len(owned)}
		for _, entry := range owned {
			if entry.MigrationStatus == api.MIGRATIONSTATUS_FINISHED {
				event.Finished++
			}
		}

		last := len(view.Events) - 1
		if last >= 0 && view.Events[last].Finished == event.Finished && view.Events[last].Total == event.Total {
			event.Count += view.Events[last].Count
			view.Events[last] = event
			continue
		}

		view.Events = append(view.Events, event)
	}

	slices.Reverse(view.Events)

	verifications := map[uuid.UUID]migrationTestVerification{}
	for _, result := range record.Verifications {
		verifications[result.InstanceUUID] = result
	}

	for _, name := range record.BatchNames {
		state := record.BatchStates[name]
		batch := migrationTestReportBatch{
			migrationTestReportLink: resource("batches", name),
			State:                   string(state),
			Running:                 record.Status == "running" && state == api.BATCHSTATUS_RUNNING,
		}

		if pending && state == "" {
			batch.State = "Waiting"
		}

		view.BatchLinks = append(view.BatchLinks, batch)
	}

	for _, batch := range record.Batches {
		for _, instance := range batch.Instances {
			props := instance.InstanceProperties
			props.Apply(instance.Overrides.InstancePropertiesConfigurable)
			row := migrationTestReportInstance{
				Name: props.Name, UUID: instance.UUID.String(),
				Batch: resource("batches", batch.Batch.Name), Source: resource("sources", instance.Source),
				URL:   resource("instances", instance.UUID.String()).URL,
				State: "Not observed", CheckState: "not checked",
			}

			if pending {
				row.State = "Waiting"
			}

			if view.ChecksInProgress {
				row.CheckState = "waiting"
			}

			if row.Name == "" {
				row.Name = row.UUID
			}

			if row.URL != "" {
				row.LogsURL = row.URL + "/logs"
			}

			entry, found := latest[instance.UUID]
			if found {
				row.State = string(entry.MigrationStatus)
				row.Message = entry.MigrationStatusMessage
				row.QueueURL = resource("queue", row.UUID).URL
				row.Target = resource("targets", entry.Placement.TargetName)
				if entry.Placement.TargetProject != "" {
					row.Target.Name += " / " + entry.Placement.TargetProject
				}

				switch entry.MigrationStatus {
				case api.MIGRATIONSTATUS_FINISHED:
					view.Completed++
				case api.MIGRATIONSTATUS_CANCELED, api.MIGRATIONSTATUS_ERROR, api.MIGRATIONSTATUS_BLOCKED, api.MIGRATIONSTATUS_CONFLICT:
				default:
					row.Running = record.Status == "running" && record.BatchStates[entry.BatchName] == api.BATCHSTATUS_RUNNING
				}
			}

			if pending && row.Target.Name == "" {
				row.Target.Name = "Waiting"
			}

			verification := verifications[instance.UUID]
			if len(verification.Checks) > 0 {
				row.Checks = verification.Checks
				if view.ChecksInProgress && verification.waitingForAgent() {
					row.Checks = slices.Clone(row.Checks)
					row.Checks[len(row.Checks)-1].Status = "waiting"
				}

				row.CheckState = "skipped"
				passed := 0
				for _, check := range row.Checks {
					switch check.Status {
					case "passed":
						view.Passed++
						passed++
					case "failed":
						view.Failed++
						row.CheckState = "failed"
					case "skipped":
						view.Skipped++
					case "waiting":
						view.Incomplete++
						row.CheckState = "waiting"
					default:
						view.Incomplete++
						if row.CheckState != "failed" {
							row.CheckState = "incomplete"
						}
					}
				}

				if row.CheckState == "skipped" && passed > 0 {
					row.CheckState = "passed"
					view.Verified++
				}
			}

			for _, log := range record.WorkerLogs {
				if log.InstanceUUID == instance.UUID {
					row.Logs = append(row.Logs, log)
				}
			}

			view.Instances = append(view.Instances, row)
		}
	}

	slices.SortStableFunc(view.Instances, func(a migrationTestReportInstance, b migrationTestReportInstance) int {
		aFailed := a.CheckState == "failed" || migrationTestReportTone(a.State) == "bad"
		bFailed := b.CheckState == "failed" || migrationTestReportTone(b.State) == "bad"
		if aFailed != bFailed {
			if aFailed {
				return -1
			}

			return 1
		}

		return strings.Compare(a.Batch.Name+"/"+a.Name, b.Batch.Name+"/"+b.Name)
	})
	view.TotalChecks = view.Passed + view.Failed + view.Skipped + view.Incomplete

	end := record.CompletedAt
	if view.Active || end.IsZero() {
		end = record.UpdatedAt
	}

	if !record.StartedAt.IsZero() && !end.Before(record.StartedAt) {
		view.Duration = end.Sub(record.StartedAt).Round(time.Second).String()
	}

	switch record.Status {
	case "checks_passed":
		view.Summary = "All configured target checks passed. Targets are retained for inspection."
	case "migration_complete":
		view.Summary = "Migration workflow completed. Target property verification was disabled."
	case "prepared":
		view.Summary = "Inventory captured. No migrations were started by this preparation."
	case "recovered":
		view.Summary = "Recovery cleanup completed. This does not mean the original test passed."
	default:
		if view.Active {
			view.Summary = "Run in progress at the last saved checkpoint."
		} else {
			view.Summary = "The run did not pass. Review the errors and individual checks below."
		}
	}

	var output bytes.Buffer
	err = migrationTestReport.Execute(&output, view)
	return output.Bytes(), err
}
