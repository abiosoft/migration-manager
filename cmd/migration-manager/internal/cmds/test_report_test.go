package cmds

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/html"

	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestMigrationTestReport(t *testing.T) {
	instance, placement, _ := migrationVerificationFixture()
	instance.Name = `<script>alert("name")</script>`
	instance.Overrides.Name = instance.Name
	batch := `batch / & "quoted"`
	now := time.Now().UTC()
	runID := uuid.NewString()
	placement.TestRunID = runID
	record := migrationTestRecord{
		ID: runID, Status: "failed", StartedAt: now.Add(-time.Minute), CompletedAt: now,
		UIURL: "https://manager.example/prefix", BatchNames: []string{batch},
		Batches:        []migrationTestBatchSnapshot{{Batch: api.Batch{BatchPut: api.BatchPut{Name: batch}}, Instances: []api.Instance{instance}}},
		Observations:   []migrationTestObservation{{At: now, Entries: []api.QueueEntry{{InstanceUUID: instance.UUID, BatchName: batch, Placement: placement, MigrationStatus: api.MIGRATIONSTATUS_FINISHED}}}},
		Verifications:  []migrationTestVerification{{InstanceUUID: instance.UUID, Checks: []migrationTestCheck{{Name: "cpus", Status: "failed", Source: "2", Expected: "4", Note: "Override", Observed: `<img src=x onerror=alert(1)>`}}}},
		PendingCleanup: []string{batch}, Error: `<script>alert("error")</script>`,
		Log:        []string{"[2026-12-15T13:00:01Z] Batch <test> state: Running", "[2026-12-15T13:01:02Z] Completed migrations: 1/1"},
		WorkerLogs: []migrationTestWorkerLog{{InstanceUUID: instance.UUID, Preview: api.WorkerLogContent{Content: `</pre><script>alert("logs")</script>`, Truncated: true}}},
	}

	file := filepath.Join(t.TempDir(), "record.json")
	require.NoError(t, writeMigrationTestRecord(file, &record))
	reportPath := filepath.Join(filepath.Dir(file), "result.html")
	content, err := os.ReadFile(reportPath)
	require.NoError(t, err)
	page := string(content)
	require.Contains(t, page, "<h1>Migration batch test suite</h1><small>Run <code>"+runID+"</code></small>")
	require.NotContains(t, page, `role="progressbar"`)
	require.Contains(t, page, "1 / 1</div><div>Migration workflows finished")
	require.Contains(t, page, "0 passed</span>")
	require.Contains(t, page, "1 failed</span>")
	require.Equal(t, 4, strings.Count(page, `<details class="section"`))
	require.NotContains(t, page, `class="spinner"`)
	require.Contains(t, page, "Preview truncated")
	require.Contains(t, page, "<summary>Activity Log (2)</summary>")
	require.Contains(t, page, "<footer>\n<ul>")
	require.Contains(t, page, "<pre>[2026-12-15T13:01:02Z] Completed migrations: 1/1\n[2026-12-15T13:00:01Z] Batch &lt;test&gt; state: Running")
	require.NotContains(t, page, "<th>Finished workflows</th>")
	require.Contains(t, page, "&lt;script&gt;")
	require.NotContains(t, page, "#ZgotmplZ")

	document, err := html.Parse(strings.NewReader(page))
	require.NoError(t, err)
	require.Contains(t, page, "<td>2</td><td>4<small")
	require.Contains(t, page, "Batch: batch")
	require.Contains(t, page, `aria-label="Refresh report"`)
	require.Contains(t, page, `aria-label="Switch to dark mode"`)
	require.NotContains(t, page, "Batches awaiting cleanup")
	require.Contains(t, page, "Recovery required")
	require.Contains(t, page, "migration-manager test recover "+runID)
	require.Contains(t, page, `Checks passed</span><div class="bar"><span style="width:0%"></span></div><b>0 / 1</b>`)
	require.NotContains(t, page, `id="stale"`)
	require.NotContains(t, page, "location.reload()")
	var scripts int
	var links []string
	var walk func(*html.Node)
	walk = func(node *html.Node) {
		if node.Type == html.ElementNode {
			if node.Data == "script" {
				scripts++
				require.Empty(t, node.Attr)
				require.NotContains(t, node.FirstChild.Data, "alert(")
			}

			require.NotContains(t, []string{"img", "iframe", "link"}, node.Data, "Report must not execute captured content or load external assets")
			for _, attr := range node.Attr {
				if node.Data == "a" && attr.Key == "href" {
					links = append(links, attr.Val)
				}
			}
		}

		for child := node.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(document)
	require.Equal(t, 1, scripts)
	require.Contains(t, links, record.UIURL+"/ui/batches/"+url.PathEscape(batch))
	require.Contains(t, links, record.UIURL+"/ui/instances/"+instance.UUID.String()+"/logs")
	require.Contains(t, links, record.UIURL+"/ui/queue/"+instance.UUID.String())
	require.Contains(t, links, record.UIURL+"/ui/targets/"+placement.TargetName)

	record.Status = "recovered"
	record.PendingCleanup = nil
	record.UIURL = "javascript:alert(1)"
	require.NoError(t, writeMigrationTestRecord(file, &record))
	content, err = os.ReadFile(reportPath)
	require.NoError(t, err)
	require.Contains(t, string(content), "Recovery cleanup completed. This does not mean the original test passed.")
	require.NotContains(t, string(content), `href="javascript:`)
	require.NotContains(t, string(content), record.UIURL+"/ui/")
}

func TestMigrationTestReportHistory(t *testing.T) {
	instance, placement, _ := migrationVerificationFixture()
	runID := uuid.NewString()
	placement.TestRunID = runID
	entry := api.QueueEntry{InstanceUUID: instance.UUID, BatchName: "batch", Placement: placement, MigrationStatus: api.MIGRATIONSTATUS_FINISHED}
	foreign := entry
	foreign.Placement.TestRunID = uuid.NewString()
	foreign.MigrationStatus = api.MIGRATIONSTATUS_ERROR
	record := migrationTestRecord{
		ID: runID, Status: "recovered",
		Batches:      []migrationTestBatchSnapshot{{Batch: api.Batch{BatchPut: api.BatchPut{Name: "batch"}}, Instances: []api.Instance{instance}}},
		Observations: []migrationTestObservation{{Entries: []api.QueueEntry{entry, entry}}, {Entries: []api.QueueEntry{foreign}}, {}},
	}

	for i := range record.Observations {
		record.Observations[i].At = time.Unix(int64(i), 0)
	}

	content, err := renderMigrationTestReport(record)
	require.NoError(t, err)
	require.Contains(t, string(content), "1 / 1</div><div>Migration workflows finished")
	require.Contains(t, string(content), `class="badge good">Finished`)
	require.NotContains(t, string(content), `class="badge bad">Error`)

	require.Contains(t, string(content), "1970-01-01 00:00:02 UTC</td><td>0 / 0 (2)</td></tr><tr><td>1970-01-01 00:00:00 UTC")
	record.Observations = record.Observations[1:]
	content, err = renderMigrationTestReport(record)
	require.NoError(t, err)
	require.Contains(t, string(content), "0 / 1</div><div>Migration workflows finished")
	for _, status := range []string{"skipped", "pending"} {
		record.Verifications = []migrationTestVerification{{InstanceUUID: instance.UUID, Checks: []migrationTestCheck{{Name: "agent", Status: status}}}}
		content, err = renderMigrationTestReport(record)
		require.NoError(t, err)
		require.Contains(t, string(content), `VMs with passing checks</span><div class="bar good"><span style="width:0%"></span></div><b>0 / 1</b>`)
		if status == "pending" {
			require.Contains(t, string(content), "1 incomplete</span>")
		}
	}
}

func TestMigrationTestReportCleanupCount(t *testing.T) {
	record := migrationTestRecord{BatchNames: []string{"batch"}, PendingCleanup: []string{"batch"}}
	for _, status := range []string{"resetting", "syncing"} {
		record.Status = status
		content, err := renderMigrationTestReport(record)
		require.NoError(t, err)
		require.Contains(t, string(content), "Batches tracked for cleanup", status)
	}

	for _, status := range []string{"running", "verifying", "cleaning_up", "recovering", "failed", "checks_passed"} {
		record.Status = status
		if status == "checks_passed" {
			record.PendingCleanup = nil
		}

		content, err := renderMigrationTestReport(record)
		require.NoError(t, err)
		require.NotContains(t, string(content), "Batches tracked for cleanup", status)
	}
}

func TestMigrationTestReportRunning(t *testing.T) {
	instance, placement, _ := migrationVerificationFixture()
	placement.TestRunID = uuid.NewString()
	entry := api.QueueEntry{InstanceUUID: instance.UUID, BatchName: "batch", Placement: placement, MigrationStatus: api.MIGRATIONSTATUS_FINAL_IMPORT}
	record := migrationTestRecord{
		ID: placement.TestRunID, Status: "running", VerifyProperties: true,
		BatchNames:   []string{"batch"},
		BatchStates:  map[string]api.BatchStatusType{"batch": api.BATCHSTATUS_RUNNING},
		Batches:      []migrationTestBatchSnapshot{{Batch: api.Batch{BatchPut: api.BatchPut{Name: "batch"}}, Instances: []api.Instance{instance}}},
		Observations: []migrationTestObservation{{Entries: []api.QueueEntry{entry}}},
	}

	content, err := renderMigrationTestReport(record)
	require.NoError(t, err)
	require.Contains(t, string(content), `Batch: batch<span class="spinner"`)
	require.Equal(t, 1, strings.Count(string(content), instance.GetName()+`<span class="spinner"`))
	require.Contains(t, string(content), "<summary>"+instance.GetName()+` <span class="badge`)
	require.Contains(t, string(content), "Waiting for verification")
	require.Contains(t, string(content), "<b>Completed</b>Waiting")
	require.NotContains(t, string(content), "0 passed")

	record.Observations[0].Entries[0].MigrationStatus = api.MIGRATIONSTATUS_FINISHED
	content, err = renderMigrationTestReport(record)
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(string(content), `class="spinner"`))

	record.Verifications = []migrationTestVerification{{InstanceUUID: instance.UUID, Checks: []migrationTestCheck{{Name: "guest_agent", Status: "failed"}}}}
	content, err = renderMigrationTestReport(record)
	require.NoError(t, err)
	require.Contains(t, string(content), `<tr class="waiting"><td>guest_agent</td>`)
	require.Contains(t, string(content), "1 incomplete</span>")

	record.Status = "timed_out"
	content, err = renderMigrationTestReport(record)
	require.NoError(t, err)
	require.Contains(t, string(content), `<tr class="failed"><td>guest_agent</td>`)
	require.NotContains(t, string(content), `class="spinner"`)
	require.NotContains(t, string(content), "Waiting for verification")
}

func TestMigrationTestReportExportFailure(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "record.json")
	reportPath := filepath.Join(dir, "result.html")
	require.NoError(t, os.Mkdir(reportPath, 0o700))
	record := migrationTestRecord{ID: uuid.NewString(), Status: "running", PendingCleanup: []string{"batch"}}
	require.NoError(t, writeMigrationTestRecord(file, &record))
	content, err := os.ReadFile(file)
	require.NoError(t, err)
	var saved migrationTestRecord
	require.NoError(t, json.Unmarshal(content, &saved))
	require.Equal(t, record.PendingCleanup, saved.PendingCleanup)
	require.Contains(t, saved.ReportError, "HTML report could not be updated")

	require.NoError(t, os.Remove(reportPath))
	require.NoError(t, writeMigrationTestRecord(file, &record))
	require.Empty(t, record.ReportError)
	content, err = os.ReadFile(reportPath)
	require.NoError(t, err)
	require.Contains(t, string(content), "<title>Migration batch test suite · running")

	require.NotContains(t, string(content), "Batches tracked for cleanup")
	require.NotContains(t, string(content), "Recovery required")
	require.Contains(t, string(content), `id="stale"`)
	require.Contains(t, string(content), `data-generated="`+strconv.FormatInt(record.UpdatedAt.UnixMilli(), 10)+`"`)
	require.Contains(t, string(content), "location.reload()")
	require.Contains(t, string(content), "}, 5000)")

	require.NoError(t, os.Mkdir(file+".tmp", 0o700))
	require.Error(t, writeMigrationTestRecord(file, &record), "A failed journal write must still stop mutations")
}

func TestMigrationTestReportURLDiscovery(t *testing.T) {
	for _, network := range []api.SystemNetwork{
		{WorkerEndpoint: "https://public.example:6443", Address: "0.0.0.0:6443"},
		{Address: "manager.example:6443"},
		{Address: "[2001:db8::1]:6443"},
		{Address: "[::]:6443"},
	} {
		t.Run(network.Address, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/1.0/system/network", r.URL.Path)
				_ = json.NewEncoder(w).Encode(map[string]any{"metadata": network})
			}))
			defer server.Close()
			client := cmdTestPrepare{global: recoveryTestGlobal(server)}
			record := migrationTestRecord{}
			client.discoverReportURL(context.Background(), &record)
			if network.Address == "[::]:6443" {
				require.Empty(t, record.UIURL)
				require.NotEmpty(t, record.DiagnosticErrors)
			} else if network.WorkerEndpoint != "" {
				require.Equal(t, network.WorkerEndpoint, record.UIURL)
			} else {
				require.Equal(t, "https://"+network.Address, record.UIURL)
			}
		})
	}

	for _, value := range []string{"javascript:alert(1)", "https://user:secret@example.com", "https://example.com/?token=secret", "https://example.com/#fragment", "https://0.0.0.0:6443", "https://[::%25eth0]:6443", "https://*.example.com", "https://example.com:65536", "https://example.com:0", "/ui", "https://"} {
		_, err := migrationTestUIURL(value)
		require.Error(t, err, value)
	}

	for _, value := range []string{"https://example.com:65535", "https://[fe80::1%25eth0]:6443", "https://example.com/prefix/"} {
		base, err := migrationTestUIURL(value)
		require.NoError(t, err, value)
		require.Equal(t, strings.TrimRight(value, "/"), base)
	}

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	client := cmdTestPrepare{global: recoveryTestGlobal(server)}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	record := migrationTestRecord{}
	client.discoverReportURL(ctx, &record)
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.Empty(t, record.UIURL)
	require.NotEmpty(t, record.DiagnosticErrors)
}
