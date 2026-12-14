package cmds

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/FuturFusion/migration-manager/cmd/migration-manager/internal/config"
	"github.com/FuturFusion/migration-manager/shared/api"
)

func recoveryTestGlobal(server *httptest.Server) *CmdGlobal {
	return &CmdGlobal{config: &config.Config{
		DefaultRemote: "default",
		Remotes: map[string]config.Remote{"default": {
			Addr: server.URL, AuthType: config.AuthTypeTLS,
			ServerCert: api.Certificate{Certificate: server.Certificate()},
		}},
	}}
}

func recoveryTestRecord(t *testing.T, directory string, endpoint string) *migrationTestRecord {
	t.Helper()
	record := &migrationTestRecord{
		SchemaVersion: migrationTestSchemaVersion, ID: uuid.NewString(), Status: "running", StartedAt: time.Now().UTC(),
		ServerEndpoint: endpoint, ServerFingerprint: strings.Repeat("a", 64),
		BatchNames: []string{"a", "b"}, PendingCleanup: []string{"a", "b"},
		Error:         "original failure",
		Verifications: []migrationTestVerification{{Checks: []migrationTestCheck{{Name: "cpus", Status: "failed"}}}},
	}

	for _, name := range record.BatchNames {
		record.Batches = append(record.Batches, migrationTestBatchSnapshot{
			Batch:     api.Batch{BatchPut: api.BatchPut{Name: name, IncludeExpression: "true"}},
			Instances: []api.Instance{{InstanceProperties: api.InstanceProperties{UUID: uuid.New()}, Source: "src"}},
		})
	}

	require.NoError(t, os.Mkdir(filepath.Join(directory, record.ID), 0o700))
	require.NoError(t, writeMigrationTestRecord(filepath.Join(directory, record.ID, "record.json"), record))
	return record
}

func TestMigrationTestRecover(t *testing.T) {
	for _, scenario := range []string{"clean", "partial", "wrong certificate", "wrong endpoint", "changed batch", "foreign queue", "active", "legacy", "corrupt", "empty journal", "unfinished recovery", "timeout", "report failure"} {
		t.Run(scenario, func(t *testing.T) {
			directory := t.TempDir()
			var record *migrationTestRecord
			var mu sync.Mutex
			var calls []string
			block := true
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				var metadata any
				parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/1.0"), "/")
				switch {
				case r.URL.Path == "/1.0":
					fingerprint := strings.Repeat("a", 64)
					if scenario == "wrong certificate" {
						fingerprint = strings.Repeat("b", 64)
					}

					metadata = api.ServerUntrusted{ServerFingerprint: fingerprint, APIExtensions: []string{api.APIExtensionTestRunGuard}}
				case r.URL.Path == "/1.0/queue":
					entries := []api.QueueEntry{}
					for _, batch := range record.Batches {
						entries = append(entries, api.QueueEntry{BatchName: batch.Batch.Name, InstanceUUID: batch.Instances[0].UUID})
					}

					if scenario == "foreign queue" {
						entries = append(entries, api.QueueEntry{BatchName: "a", InstanceUUID: uuid.New()})
					}

					metadata = entries
				case len(parts) >= 3 && parts[1] == "batches":
					name := parts[2]
					if r.Method == http.MethodGet {
						batch := api.Batch{BatchPut: api.BatchPut{Name: name, IncludeExpression: "true"}}
						if scenario == "changed batch" {
							batch.IncludeExpression = "false"
						}

						metadata = batch
					} else {
						assert.Equal(t, ":reset-full", parts[3])
						journal, err := readMigrationTestRecord(directory, record.ID)
						if !assert.NoError(t, err) {
							http.Error(w, "Missing journal", http.StatusInternalServerError)
							return
						}

						assert.Contains(t, journal.PendingCleanup, name)
						calls = append(calls, name)
						if name == "b" && scenario == "partial" && block {
							_, _ = w.Write([]byte(`{"error_code":500,"error":"Cleanup failed"}`))
							return
						}

						if name == "b" && scenario == "timeout" {
							var guard api.BatchResetGuard
							assert.NoError(t, json.NewDecoder(r.Body).Decode(&guard))
							assert.Equal(t, record.ID, guard.RunID)
							<-r.Context().Done()
							return
						}
					}
				default:
					t.Errorf("Unexpected recovery request: %s", r.URL)
				}

				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"metadata": metadata}))
			}))
			defer server.Close()

			record = recoveryTestRecord(t, directory, server.URL)
			switch scenario {
			case "clean":
				record.Observations = []migrationTestObservation{{At: record.StartedAt}}
			case "wrong endpoint":
				record.ServerEndpoint += "/different"
			case "legacy":
				record.SchemaVersion = 2
			case "empty journal", "unfinished recovery":
				record.PendingCleanup = nil
				if scenario == "unfinished recovery" {
					record.Status = "recovering"
					record.CompletedAt = time.Now().UTC()
				}
			}

			file := filepath.Join(directory, record.ID, "record.json")
			require.NoError(t, writeMigrationTestRecord(file, record))
			if scenario == "corrupt" {
				require.NoError(t, os.WriteFile(file, []byte(`{"id":`), 0o600))
			}

			if scenario == "report failure" {
				reportPath := filepath.Join(directory, record.ID, "result.html")
				require.NoError(t, os.Remove(reportPath))
				require.NoError(t, os.Mkdir(reportPath, 0o700))
			}

			lock, err := acquireMigrationTestLock(directory)
			require.NoError(t, err)
			require.NoError(t, lock.setRunID(record.ID))
			if scenario == "active" {
				defer lock.file.Close()
			} else {
				require.NoError(t, lock.file.Close())
				guard, err := acquireMigrationTestLock(directory)
				require.NoError(t, err)
				require.Error(t, guard.checkPending(directory))
				require.NoError(t, guard.file.Close())
			}

			run := func() error {
				recoverCmd := cmdTestRecover{global: recoveryTestGlobal(server)}
				cmd := recoverCmd.Command()
				var output bytes.Buffer
				cmd.SetOut(&output)
				cmd.SetErr(&output)
				timeout := "5s"
				if scenario == "timeout" {
					timeout = "1s"
				}

				cmd.SetArgs([]string{record.ID, "--results-dir", directory, "--timeout", timeout})
				err := cmd.Execute()
				if scenario == "report failure" {
					require.Contains(t, output.String(), "Warning: HTML report could not be updated")
				}

				return err
			}

			err = run()
			if scenario == "clean" || scenario == "empty journal" || scenario == "unfinished recovery" || scenario == "report failure" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}

			if scenario == "legacy" || scenario == "corrupt" || scenario == "active" {
				mu.Lock()
				require.Empty(t, calls)
				mu.Unlock()
				return
			}

			saved, err := readMigrationTestRecord(directory, record.ID)
			require.NoError(t, err)
			report, err := os.ReadFile(filepath.Join(directory, record.ID, "result.html"))
			if scenario == "report failure" {
				require.Error(t, err)
				require.NotEmpty(t, saved.ReportError)
				mu.Lock()
				require.ElementsMatch(t, []string{"a", "b"}, calls)
				mu.Unlock()
			} else {
				require.NoError(t, err)
				require.Contains(t, string(report), "<title>Migration batch test suite · "+saved.Status)
			}

			if scenario == "clean" {
				require.Contains(t, string(report), "<th>Finished workflows</th>")
			}

			require.Equal(t, record.Verifications, saved.Verifications)
			require.Equal(t, record.Error, saved.Error)
			require.Len(t, saved.RecoveryAttempts, 1)
			if scenario == "clean" || scenario == "empty journal" || scenario == "unfinished recovery" || scenario == "report failure" {
				require.Equal(t, "recovered", saved.Status)
				require.Empty(t, saved.PendingCleanup)
			} else {
				require.Equal(t, "recovery_failed", saved.Status)
				require.NotEmpty(t, saved.PendingCleanup)
			}

			if scenario == "partial" {
				require.Equal(t, []string{"b"}, saved.PendingCleanup)
				mu.Lock()
				block = false
				mu.Unlock()
				require.NoError(t, run())
				require.NoError(t, run())
				mu.Lock()
				require.Equal(t, []string{"a", "b", "b"}, calls)
				mu.Unlock()
				saved, err = readMigrationTestRecord(directory, record.ID)
				require.NoError(t, err)
				require.Equal(t, "recovered", saved.Status)
				require.Len(t, saved.RecoveryAttempts, 2)
			} else if !slices.Contains([]string{"clean", "timeout", "report failure"}, scenario) {
				mu.Lock()
				require.Empty(t, calls)
				mu.Unlock()
			}
		})
	}
}

func TestMigrationTestLockCrash(t *testing.T) {
	if os.Getenv("MIGRATION_MANAGER_TEST_LOCK_CHILD") == "1" {
		lock, err := acquireMigrationTestLock(os.Getenv("MIGRATION_MANAGER_TEST_RESULTS"))
		require.NoError(t, err)
		require.NoError(t, lock.setRunID(os.Getenv("MIGRATION_MANAGER_TEST_RUN_ID")))
		fmt.Println("ready")
		time.Sleep(time.Hour)
		return
	}

	directory := t.TempDir()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var metadata any
		switch r.URL.Path {
		case "/1.0":
			metadata = api.ServerUntrusted{ServerFingerprint: strings.Repeat("a", 64), APIExtensions: []string{api.APIExtensionTestRunGuard}}
		case "/1.0/queue":
			metadata = []api.QueueEntry{}
		case "/1.0/batches/a", "/1.0/batches/b":
			metadata = api.Batch{BatchPut: api.BatchPut{Name: filepath.Base(r.URL.Path), IncludeExpression: "true"}}
		case "/1.0/batches/a/:reset-full", "/1.0/batches/b/:reset-full":
			assert.Equal(t, http.MethodPost, r.Method)
		default:
			t.Errorf("Unexpected request: %s", r.URL)
		}

		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"metadata": metadata}))
	}))
	defer server.Close()
	record := recoveryTestRecord(t, directory, server.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMigrationTestLockCrash$")
	child.Env = append(os.Environ(), "MIGRATION_MANAGER_TEST_LOCK_CHILD=1", "MIGRATION_MANAGER_TEST_RESULTS="+directory, "MIGRATION_MANAGER_TEST_RUN_ID="+record.ID)
	child.Stderr = os.Stderr
	stdout, err := child.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	defer func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	}()
	ready, err := bufio.NewReader(stdout).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "ready\n", ready)
	_, err = acquireMigrationTestLock(directory)
	require.Error(t, err)
	require.NoError(t, child.Process.Kill())
	require.Error(t, child.Wait())
	recoverCmd := cmdTestRecover{global: recoveryTestGlobal(server)}
	cmd := recoverCmd.Command()
	cmd.SetArgs([]string{record.ID, "--results-dir", directory})
	require.NoError(t, cmd.Execute())
	saved, err := readMigrationTestRecord(directory, record.ID)
	require.NoError(t, err)
	require.Equal(t, "recovered", saved.Status)
	require.Empty(t, saved.PendingCleanup)
}
