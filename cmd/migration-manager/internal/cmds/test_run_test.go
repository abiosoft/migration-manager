package cmds

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/cmd/migration-manager/internal/config"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func TestMigrationTestRun(t *testing.T) {
	for _, scenario := range []string{"repeat", "start failure", "timeout", "interrupted", "cleanup failure", "selection changed", "unselected queue", "overlap", "old server", "properties match", "properties mismatch", "target missing", "agent ready", "agent timeout", "agent stopped", "version mismatch", "definition changed", "replacement attempt", "missing capability", "report failure"} {
		t.Run(scenario, func(t *testing.T) {
			verify := scenario == "properties match" || scenario == "properties mismatch" || scenario == "target missing" || strings.HasPrefix(scenario, "agent ")
			succeed := scenario == "repeat" || scenario == "properties match" || scenario == "agent ready" || scenario == "agent stopped"
			ids := map[string]uuid.UUID{"a": uuid.New(), "b": uuid.New()}
			instances := map[string]api.Instance{}
			observations := map[string]api.InstanceTarget{}
			var placement api.Placement
			for name, id := range ids {
				instance, fixturePlacement, observation := migrationVerificationFixture()
				if scenario == "agent stopped" {
					fixturePlacement.Running = false
					observation.Status = "Stopped"
				}

				instance.UUID = id
				instance.Overrides.Name += "-" + name
				observation.Name = instance.Overrides.Name
				observation.Config["volatile.uuid"] = id.String()
				instances[name] = instance
				observations[id.String()] = observation
				placement = fixturePlacement
			}

			states := map[string]api.BatchStatusType{"a": api.BATCHSTATUS_FINISHED, "b": api.BATCHSTATUS_FINISHED}
			startDates := map[string]time.Time{"a": time.Now().UTC().Add(-time.Hour), "b": time.Now().UTC().Add(-time.Hour)}
			entries := map[string]api.QueueEntry{}
			for name, id := range ids {
				entries[name] = api.QueueEntry{InstanceUUID: id, BatchName: name, MigrationStatus: api.MIGRATIONSTATUS_FINISHED}
			}

			var actions []string
			synced := false
			started := false
			polls := 0
			var firstAgentPolled atomic.Bool
			var secondAgentPolled atomic.Bool
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dir := t.TempDir()

			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var metadata any
				parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/1.0"), "/")
				if r.Method == http.MethodPost {
					actions = append(actions, r.URL.Path)
					if len(parts) > 3 && parts[1] == "batches" {
						files, err := filepath.Glob(filepath.Join(dir, "*", "record.json"))
						if !assert.NoError(t, err) {
							http.Error(w, "Missing record", http.StatusInternalServerError)
							return
						}

						journaled := false
						for _, file := range files {
							record, err := readMigrationTestRecord(dir, filepath.Base(filepath.Dir(file)))
							if !assert.NoError(t, err) {
								http.Error(w, "Invalid journal", http.StatusInternalServerError)
								return
							}

							if slices.Contains(record.PendingCleanup, parts[2]) {
								assert.NotEmpty(t, record.ServerEndpoint)
								journaled = true
							}
						}

						assert.True(t, journaled, "Batch must be journaled before the API mutation")
					}
				}

				switch {
				case r.URL.Path == "/1.0":
					metadata = api.ServerUntrusted{ServerVersion: "test-release", ServerFingerprint: strings.Repeat("a", 64), APIExtensions: []string{api.APIExtensionTestRunGuard, api.APIExtensionTargetObservation}}
					if scenario == "missing capability" {
						metadata = api.ServerUntrusted{ServerVersion: "old-release"}
					}

				case r.URL.Path == "/1.0/batches":
					metadata = []string{"/1.0/batches/a", "/1.0/batches/b"}
				case len(parts) >= 4 && parts[1] == "instances" && parts[3] == "logs":
					if len(parts) == 4 {
						metadata = []api.WorkerLogSession{{Session: "boot", Modified: time.Now().UTC(), Size: 100}}
					} else {
						metadata = api.WorkerLogContent{Content: "migration log", Size: 100, Truncated: true}
					}

				case len(parts) == 4 && parts[1] == "instances" && parts[3] == "target":
					if scenario == "target missing" {
						_, _ = w.Write([]byte(`{"error_code":404,"error":"Target VM missing"}`))
						return
					}

					observation := observations[parts[2]]
					if scenario == "properties mismatch" && parts[2] == ids["b"].String() {
						observation.Config["limits.cpu"] = "8"
					}

					if scenario == "agent ready" || scenario == "agent timeout" {
						assert.Equal(t, "1", r.URL.Query().Get("guest"))
						observation.GuestStateObserved = true
						if scenario == "agent ready" {
							if parts[2] == ids["a"].String() {
								if secondAgentPolled.Load() {
									observation.GuestProcesses = 10
								}

								firstAgentPolled.Store(true)
							} else {
								assert.False(t, secondAgentPolled.Swap(true), "Completed checks should not be repeated")
								observation.GuestProcesses = 10
							}
						}
					}

					metadata = observation
				case r.URL.Path == "/1.0/queue":
					if states["a"] == api.BATCHSTATUS_RUNNING && states["b"] == api.BATCHSTATUS_RUNNING {
						if scenario == "replacement attempt" {
							entry := entries["b"]
							entry.Placement.TestRunID = uuid.NewString()
							entries["b"] = entry
						}

						polls++
						if (scenario == "repeat" || verify) && polls >= 3 {
							// Keep both batches running until the first VM has been checked.
							waitForFirst := scenario == "agent ready" && !firstAgentPolled.Load()
							for name, id := range ids {
								if waitForFirst && name == "b" {
									continue
								}

								if !waitForFirst {
									states[name] = api.BATCHSTATUS_FINISHED
								}

								finalPlacement := placement
								finalPlacement.TestRunID = entries[name].Placement.TestRunID
								entries[name] = api.QueueEntry{InstanceUUID: id, InstanceName: "vm-" + name, BatchName: name, MigrationStatus: api.MIGRATIONSTATUS_FINISHED, Placement: finalPlacement}
							}
						}
					}

					queue := []api.QueueEntry{}
					for _, entry := range entries {
						queue = append(queue, entry)
					}

					if scenario == "unselected queue" {
						queue = append(queue, api.QueueEntry{InstanceUUID: ids["a"], BatchName: "other"})
					}

					metadata = queue
				case r.URL.Path == "/1.0/sources/src/:sync":
					synced = true
				case len(parts) >= 3 && parts[1] == "batches":
					name := parts[2]
					switch {
					case len(parts) == 3:
						batch := api.Batch{BatchPut: api.BatchPut{Name: name}, Status: states[name], StartDate: startDates[name]}
						if scenario == "definition changed" && synced {
							batch.IncludeExpression = "false"
						}

						metadata = batch
					case parts[3] == "instances":
						id := ids[name]
						if scenario == "selection changed" && synced {
							id = uuid.New()
						} else if scenario == "overlap" {
							id = ids["a"]
						}

						metadata = []api.Instance{{InstanceProperties: api.InstanceProperties{UUID: id}, Source: "src"}}
						if verify {
							metadata = []api.Instance{instances[name]}
						}

					case parts[3] == ":reset-full":
						if scenario == "old server" || (scenario == "cleanup failure" && started) {
							_, _ = w.Write([]byte(`{"error_code":500,"error":"Reset unavailable"}`))
							return
						}

						var guard api.BatchResetGuard
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&guard))
						batch := api.Batch{BatchPut: api.BatchPut{Name: name}, StartDate: startDates[name]}
						if scenario == "definition changed" && synced {
							batch.IncludeExpression = "false"
						}

						queued := []api.QueueEntry{}
						entry, exists := entries[name]
						if exists {
							queued = append(queued, entry)
						}

						if guard.Check(batch, queued) != nil {
							_, _ = w.Write([]byte(`{"error_code":412,"error":"Reset guard rejected"}`))
							return
						}

						states[name] = api.BATCHSTATUS_DEFINED
						startDates[name] = time.Time{}
						delete(entries, name)
						polls = 0
					case parts[3] == ":start":
						started = true
						if name == "b" && scenario == "report failure" {
							files, err := filepath.Glob(filepath.Join(dir, "*", "result.html"))
							assert.NoError(t, err)
							for _, file := range files {
								assert.NoError(t, os.Remove(file))
								assert.NoError(t, os.Mkdir(file, 0o700))
							}
						}

						if name == "b" && (scenario == "start failure" || scenario == "cleanup failure" || scenario == "report failure") {
							_, _ = w.Write([]byte(`{"error_code":500,"error":"Start failed"}`))
							return
						}

						states[name] = api.BATCHSTATUS_RUNNING
						startDates[name] = time.Now().UTC()
						entries[name] = api.QueueEntry{InstanceUUID: ids[name], InstanceName: "vm-" + name, BatchName: name, MigrationStatus: api.MIGRATIONSTATUS_WAITING, Placement: api.Placement{TestRunID: r.FormValue("test_run_id")}}
						if name == "b" && scenario == "interrupted" {
							cancel()
						}

					default:
						t.Errorf("Unexpected batch action: %s", r.URL)
					}

				default:
					t.Errorf("Unexpected request: %s", r.URL)
				}

				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"metadata": metadata, "status_code": 200}))
			}))
			defer server.Close()

			global := &CmdGlobal{config: &config.Config{
				DefaultRemote: "default",
				Remotes: map[string]config.Remote{"default": {
					Addr: server.URL, AuthType: config.AuthTypeTLS,
					ServerCert: api.Certificate{Certificate: server.Certificate()},
				}},
			}}
			runs := 1
			if scenario == "repeat" {
				runs = 2
			}

			for range runs {
				testCmd := CmdTest{Global: global}
				cmd := testCmd.Command()
				var output bytes.Buffer
				cmd.SetOut(&output)
				cmd.SetErr(&output)
				timeout := "5s"
				if scenario == "timeout" || scenario == "agent timeout" {
					timeout = "500ms"
				}

				args := []string{"run", "--batch", "A", "--batch", "b", "--results-dir", dir, "--timeout", timeout, "--poll-interval", "10ms", "--cleanup-timeout", "2s"}
				if !verify {
					args = append(args, "--verify=false")
				}

				if scenario == "version mismatch" {
					args = append(args, "--expected-version", "different-release")
				}

				if scenario == "properties match" {
					args = append(args, "--ui-url", "https://public.example/manager")
				}

				if strings.HasPrefix(scenario, "properties ") {
					args = append(args, "--check-agent=false")
				}

				cmd.SetArgs(args)
				err := cmd.ExecuteContext(ctx)
				if scenario == "report failure" {
					require.Contains(t, output.String(), "Warning: HTML report could not be updated")
				}

				if scenario == "agent stopped" {
					require.Equal(t, 2, strings.Count(output.String(), "VM is configured to remain stopped after migration"))
				} else {
					require.NotContains(t, output.String(), "Guest agent check skipped")
				}

				if succeed {
					require.NoError(t, err)
					if scenario == "agent ready" {
						require.Contains(t, output.String(), "Completed migrations: 1/2")
						require.Equal(t, 1, strings.Count(output.String(), "Waiting for guest agent"))
						require.Equal(t, 2, strings.Count(output.String(), "Verified instance"))
					}

					lines := strings.Split(strings.TrimSpace(output.String()), "\n")
					if scenario == "agent ready" {
						files, err := filepath.Glob(filepath.Join(dir, "*", "record.json"))
						require.NoError(t, err)
						require.Len(t, files, 1)
						saved, err := readMigrationTestRecord(dir, filepath.Base(filepath.Dir(files[0])))
						require.NoError(t, err)
						require.Equal(t, lines, saved.Log)
					}

					for _, line := range lines {
						prefix, _, _ := strings.Cut(line, " ")
						_, err := time.Parse("[2006-01-02T15:04:05Z]", prefix)
						require.NoError(t, err, line)
					}

					for _, message := range []string{
						"Completed migrations: 0/2", "Completed migrations: 2/2",
						`Batch "a" state: Running`, `Batch "a" state: Finished`,
						`Batch "b" state: Running`, `Batch "b" state: Finished`,
						`Instance "vm-a" in batch "a" state: Waiting`, `Instance "vm-a" in batch "a" state: Finished`,
					} {
						require.Equal(t, 1, strings.Count(output.String(), message), output.String())
					}
				} else {
					require.Error(t, err)
				}
			}

			files, err := filepath.Glob(filepath.Join(dir, "*", "record.json"))
			require.NoError(t, err)
			require.Len(t, files, runs)
			for _, file := range files {
				content, err := os.ReadFile(file)
				require.NoError(t, err)
				var record migrationTestRecord
				require.NoError(t, json.Unmarshal(content, &record))
				report, err := os.ReadFile(filepath.Join(filepath.Dir(file), "result.html"))
				if scenario == "report failure" {
					require.Error(t, err)
					require.Contains(t, record.ReportError, "HTML report could not be updated")
					require.Empty(t, record.CleanupErrors)
					require.Empty(t, record.PendingCleanup)
				} else {
					require.NoError(t, err)
					require.Contains(t, string(report), "<title>Migration batch test suite · "+record.Status)
					require.Empty(t, record.ReportError)
				}

				require.False(t, record.UpdatedAt.IsZero())
				if scenario == "properties match" {
					require.Equal(t, "https://public.example/manager", record.UIURL)
					require.Contains(t, string(report), "https://public.example/manager/ui/instances/"+ids["a"].String())
				} else {
					require.Equal(t, server.URL, record.UIURL)
				}

				if started {
					require.Len(t, record.WorkerLogs, 2)
					require.Equal(t, "migration log", record.WorkerLogs[0].Preview.Content)
					require.True(t, record.WorkerLogs[0].Preview.Truncated)
				}

				switch scenario {
				case "properties match", "agent ready", "agent stopped":
					require.Equal(t, "checks_passed", record.Status)
					require.True(t, record.VerifyProperties)
					require.Equal(t, strings.HasPrefix(scenario, "agent "), record.CheckAgent)
					require.Len(t, record.Verifications, 2)
					if scenario == "agent stopped" {
						beforeDiagnostics, _, _ := strings.Cut(string(report), `<details class="section" id="diagnostics"`)
						reason := "VM is configured to remain stopped after migration"
						require.Equal(t, len(record.Verifications), strings.Count(beforeDiagnostics, reason))
						require.Equal(t, len(record.Verifications), strings.Count(beforeDiagnostics, "skipped</span><br><small>"+reason+"</small>"))
					}

					for _, result := range record.Verifications {
						require.Zero(t, failedMigrationChecks(result.Checks))
						if scenario == "agent stopped" {
							require.Equal(t, "skipped", result.Checks[len(result.Checks)-1].Status)
						}
					}
				case "properties mismatch", "target missing":
					require.Equal(t, "failed", record.Status)
					require.Len(t, record.Verifications, 2)
					require.Contains(t, record.Error, "Target verification failed")
				case "repeat":
					require.Equal(t, "migration_complete", record.Status)
					require.False(t, record.CheckAgent)
					require.Len(t, record.InitialQueue, 2)
					require.GreaterOrEqual(t, len(record.Observations), 3)
					require.Equal(t, []string{"a", "b"}, record.BatchNames)
				case "timeout", "agent timeout":
					require.Equal(t, "timed_out", record.Status)
				case "interrupted":
					require.Equal(t, "interrupted", record.Status)
				case "cleanup failure", "old server":
					require.Equal(t, "failed", record.Status)
					require.NotEmpty(t, record.CleanupErrors)
				default:
					require.Equal(t, "failed", record.Status)
				}
			}

			marker, err := os.ReadFile(filepath.Join(dir, ".run.lock"))
			require.NoError(t, err)
			if scenario == "cleanup failure" || scenario == "old server" || scenario == "definition changed" || scenario == "replacement attempt" {
				require.NotEmpty(t, strings.TrimSpace(string(marker)))
			} else {
				require.Empty(t, marker)
			}

			if scenario == "overlap" || scenario == "unselected queue" || scenario == "version mismatch" || scenario == "missing capability" {
				require.Empty(t, actions)
			} else if scenario == "replacement attempt" {
				require.Len(t, entries, 1)
				require.Contains(t, entries, "b")
			} else if !succeed && scenario != "cleanup failure" && scenario != "old server" {
				require.Empty(t, entries)
				require.Equal(t, api.BATCHSTATUS_DEFINED, states["a"])
				require.Equal(t, api.BATCHSTATUS_DEFINED, states["b"])
			}
		})
	}
}
